use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use async_nats::{ClientError, ConnectErrorKind, Event, ServerError};
use cortexkit_bus_nats::NatsConnectionEvent;
use tokio::time::Instant;

const OUTAGE_ERROR_AFTER: Duration = Duration::from_secs(5 * 60);
const OUTAGE_DEGRADED_AFTER: Duration = Duration::from_secs(60);
/// What async-nats says when the login couldn't be signed.
const NO_SIGNATURE: &str = "failed signing nonce";
/// What the broker says, in lower case, before it closes a connection whose login ran out.
const LOGIN_ENDED: &str = "user authentication expired";

/// Tracks one outage across credential issue, automatic retries, and explicit redials.
#[derive(Default)]
pub(super) struct ReconnectLog(Mutex<State>);

#[derive(Default)]
struct State {
    dial: u64,
    outage: Option<Outage>,
    /// The broker said that this connection's login ran out, so it closes the connection next.
    login_ended: bool,
}

#[derive(Default)]
struct Outage {
    // A disconnect can start the transport log before the first failed connect.
    failed_since: Option<Instant>,
    transport: Option<TransportOutage>,
}

struct TransportOutage {
    started: Instant,
    failed_attempts: u64,
    /// The login ran out, as it does every ten minutes, and no attempt to connect with a new
    /// one has failed.
    planned: bool,
    alarm: tokio::task::AbortHandle,
}

impl Drop for TransportOutage {
    fn drop(&mut self) {
        self.alarm.abort();
    }
}

impl State {
    fn note_connect_failure(&mut self) {
        self.outage
            .get_or_insert_with(Outage::default)
            .failed_since
            .get_or_insert_with(Instant::now);
    }
}

impl ReconnectLog {
    // A failed credential issue prevents the dial itself. Its existing diagnostics are separate
    // from the transport outage lines, but only a successful broker connection clears health.
    pub(super) fn credential_issue_failed(&self) {
        self.0.lock().unwrap().note_connect_failure();
    }

    pub(super) fn bus_unreachable(&self) -> bool {
        self.0
            .lock()
            .unwrap()
            .outage
            .as_ref()
            .and_then(|outage| outage.failed_since)
            .is_some_and(|since| since.elapsed() >= OUTAGE_DEGRADED_AFTER)
    }

    pub(super) fn observe_dial(
        self: &Arc<Self>,
    ) -> impl Fn(NatsConnectionEvent<'_>) + Send + Sync + 'static {
        let dial = {
            let mut state = self.0.lock().unwrap();
            state.dial += 1;
            state.dial
        };
        let log = Arc::downgrade(self);
        move |event| {
            if let Some(log) = log.upgrade() {
                log.observe(dial, event);
            }
        }
    }

    fn observe(self: &Arc<Self>, dial: u64, event: NatsConnectionEvent<'_>) {
        let mut state = self.0.lock().unwrap();
        match event {
            NatsConnectionEvent::ConnectFailed(error) => {
                let kind = error.kind();
                if dial == state.dial {
                    state.note_connect_failure();
                }
                if is_transport_failure(kind) {
                    if dial == state.dial {
                        self.failed_attempt(&mut state, &kind.to_string());
                    }
                } else {
                    tracing::error!(target: "bus", %kind, "ck-bus connection attempt refused or failed");
                }
            }
            NatsConnectionEvent::Event(Event::ClientError(ClientError::Other(reason))) => {
                if dial == state.dial {
                    state.note_connect_failure();
                }
                // async-nats sends ConnectErrorKind's Display text, not the source error,
                // for failures inside its automatic reconnect loop.
                let kind = [
                    ConnectErrorKind::Io,
                    ConnectErrorKind::TimedOut,
                    ConnectErrorKind::Dns,
                ]
                .into_iter()
                .find(|kind| kind.to_string() == *reason);
                // Credential Vault signs the login. While it restarts there is no signature, and
                // nothing was refused.
                if kind.is_some() || reason.contains(NO_SIGNATURE) {
                    if dial == state.dial {
                        self.failed_attempt(&mut state, reason);
                    }
                } else {
                    if dial == state.dial {
                        if let Some(outage) = state
                            .outage
                            .as_mut()
                            .and_then(|outage| outage.transport.as_mut())
                        {
                            outage.failed_attempts += 1;
                            outage.planned = false;
                        }
                    }
                    tracing::error!(target: "bus", %reason, "ck-bus reconnect attempt refused or failed");
                }
            }
            NatsConnectionEvent::Event(Event::ServerError(ServerError::Other(reason)))
                if reason.to_ascii_lowercase().contains(LOGIN_ENDED) =>
            {
                if dial == state.dial {
                    state.login_ended = true;
                }
                tracing::debug!(target: "bus", %reason, "ck-bus login ran out; connecting with a new one");
            }
            NatsConnectionEvent::Event(Event::Disconnected) if dial == state.dial => {
                let planned = std::mem::take(&mut state.login_ended);
                let outage = state.outage.get_or_insert_with(Outage::default);
                if outage.transport.is_none() {
                    if !planned {
                        tracing::warn!(target: "bus", "ck-bus connection lost; reconnecting");
                    }
                    outage.transport = Some(self.start_transport_outage(0, planned));
                }
            }
            NatsConnectionEvent::Event(Event::Connected) if dial == state.dial => {
                state.login_ended = false;
                if let Some(outage) = state.outage.take().and_then(|outage| outage.transport) {
                    let downtime_ms = outage.started.elapsed().as_millis() as u64;
                    if outage.planned {
                        tracing::debug!(target: "bus", downtime_ms, "ck-bus connected with its new login");
                    } else {
                        tracing::info!(target: "bus", downtime_ms,
                            attempts = outage.failed_attempts + 1, "ck-bus connection restored");
                    }
                }
            }
            // Preserve other client diagnostics hidden by the async-nats log ceiling.
            NatsConnectionEvent::Event(
                event @ (Event::ServerError(_)
                | Event::ClientError(_)
                | Event::SlowConsumer(_)
                | Event::LameDuckMode),
            ) => {
                tracing::info!(target: "bus", %event, "ck-bus client event");
            }
            _ => {}
        }
    }

    fn failed_attempt(self: &Arc<Self>, state: &mut State, reason: &str) {
        let outage = state.outage.get_or_insert_with(Outage::default);
        if let Some(transport) = &mut outage.transport {
            transport.failed_attempts += 1;
            if std::mem::take(&mut transport.planned) {
                tracing::warn!(target: "bus", reason, "ck-bus connection attempt failed; reconnecting");
                return;
            }
            tracing::debug!(target: "bus", reason, attempts = transport.failed_attempts,
                "ck-bus connection retry failed");
        } else {
            tracing::warn!(target: "bus", reason, "ck-bus connection attempt failed; reconnecting");
            outage.transport = Some(self.start_transport_outage(1, false));
        }
    }

    fn start_transport_outage(
        self: &Arc<Self>,
        failed_attempts: u64,
        planned: bool,
    ) -> TransportOutage {
        let started = Instant::now();
        let log = Arc::downgrade(self);
        // A quiet publisher may have no more callers to check the outage deadline.
        let alarm = tokio::spawn(async move {
            tokio::time::sleep_until(started + OUTAGE_ERROR_AFTER).await;
            if let Some(log) = log.upgrade() {
                let state = log.0.lock().unwrap();
                if let Some(outage) = state.outage.as_ref()
                    .and_then(|outage| outage.transport.as_ref())
                    .filter(|outage| outage.started == started) {
                    tracing::error!(target: "bus", downtime_ms = started.elapsed().as_millis() as u64,
                        attempts = outage.failed_attempts, "ck-bus connection is still down");
                }
            }
        }).abort_handle();
        TransportOutage {
            started,
            failed_attempts,
            planned,
            alarm,
        }
    }
}

fn is_transport_failure(kind: ConnectErrorKind) -> bool {
    matches!(
        kind,
        ConnectErrorKind::Io | ConnectErrorKind::TimedOut | ConnectErrorKind::Dns
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use tracing::{
        field::{Field, Visit},
        Level, Subscriber,
    };
    use tracing_subscriber::{layer::Context, prelude::*, Layer};

    #[derive(Default)]
    struct Fields(BTreeMap<String, String>);

    impl Visit for Fields {
        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            self.0.insert(field.name().into(), format!("{value:?}"));
        }
    }

    #[derive(Clone, Default)]
    struct Capture(Arc<Mutex<Vec<(Level, Fields)>>>);

    impl<S: Subscriber> Layer<S> for Capture {
        fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
            if event.metadata().target() == "bus" {
                let mut fields = Fields::default();
                event.record(&mut fields);
                self.0
                    .lock()
                    .unwrap()
                    .push((*event.metadata().level(), fields));
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn broker_restart_logs_one_warning_and_one_recovery() {
        let capture = Capture::default();
        broca_test_support::keep_log_interest();
        let _subscriber =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
        let log = Arc::new(ReconnectLog::default());
        let observe = log.observe_dial();
        observe(NatsConnectionEvent::Event(&Event::Connected));
        observe(NatsConnectionEvent::Event(&Event::Disconnected));
        for kind in [ConnectErrorKind::Io, ConnectErrorKind::TimedOut] {
            tokio::time::advance(Duration::from_secs(10)).await;
            observe(NatsConnectionEvent::Event(&Event::ClientError(
                ClientError::Other(kind.to_string()),
            )));
        }
        observe(NatsConnectionEvent::Event(&Event::Connected));
        tokio::time::advance(OUTAGE_ERROR_AFTER).await;
        let captured = capture.0.lock().unwrap();
        let levels: Vec<_> = captured.iter().map(|(level, _)| *level).collect();
        assert_eq!(
            levels,
            [Level::WARN, Level::DEBUG, Level::DEBUG, Level::INFO]
        );
        let (_, fields) = captured.last().unwrap();
        assert_eq!(fields.0["message"], "ck-bus connection restored");
        assert_eq!(fields.0["attempts"], "3");
        assert_eq!(fields.0["downtime_ms"], "20000");
    }

    /// The bus login lasts about ten minutes. Connecting again with a new one is no news, but a
    /// new login that doesn't get through is an outage like any other.
    #[tokio::test(start_paused = true)]
    async fn a_login_that_ran_out_is_logged_only_when_the_new_one_fails() {
        let capture = Capture::default();
        broca_test_support::keep_log_interest();
        let _subscriber =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
        let log = Arc::new(ReconnectLog::default());
        let observe = log.observe_dial();
        let ended = Event::ServerError(ServerError::Other(
            "nats: User Authentication Expired".into(),
        ));
        let failed = Event::ClientError(ClientError::Other(ConnectErrorKind::Io.to_string()));
        let logged = || -> Vec<Level> {
            let mut captured = capture.0.lock().unwrap();
            let levels = captured.drain(..).map(|(level, _)| level);
            levels.filter(|level| *level != Level::DEBUG).collect()
        };

        observe(NatsConnectionEvent::Event(&ended));
        observe(NatsConnectionEvent::Event(&Event::Disconnected));
        observe(NatsConnectionEvent::Event(&Event::Connected));
        assert!(logged().is_empty());

        observe(NatsConnectionEvent::Event(&ended));
        observe(NatsConnectionEvent::Event(&Event::Disconnected));
        observe(NatsConnectionEvent::Event(&failed));
        observe(NatsConnectionEvent::Event(&failed));
        assert_eq!(logged(), [Level::WARN]);
        observe(NatsConnectionEvent::Event(&Event::Connected));
        assert_eq!(logged(), [Level::INFO]);

        // The next loss has nothing to do with the login. The vault restarts with the service,
        // so it can't sign the first new logins.
        observe(NatsConnectionEvent::Event(&Event::Disconnected));
        let unsigned = Event::ClientError(ClientError::Other("failed signing nonce".into()));
        observe(NatsConnectionEvent::Event(&unsigned));
        observe(NatsConnectionEvent::Event(&unsigned));
        assert_eq!(logged(), [Level::WARN]);
    }

    #[tokio::test(start_paused = true)]
    async fn broker_dial_failure_keeps_the_outage_across_redials_and_reports_auth() {
        let capture = Capture::default();
        broca_test_support::keep_log_interest();
        let _subscriber =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
        let log = Arc::new(ReconnectLog::default());
        let initial = log.observe_dial();
        let io = async_nats::ConnectError::new(ConnectErrorKind::Io);
        initial(NatsConnectionEvent::ConnectFailed(&io));
        let replacement = log.observe_dial();
        replacement(NatsConnectionEvent::ConnectFailed(&io));
        // A superseded link may still report Connected while it shuts down; only the current
        // dial's events can end the publisher's outage.
        initial(NatsConnectionEvent::Event(&Event::Connected));
        let refused = Event::ClientError(ClientError::Other(
            ConnectErrorKind::AuthorizationViolation.to_string(),
        ));
        replacement(NatsConnectionEvent::Event(&refused));
        tokio::time::advance(OUTAGE_ERROR_AFTER).await;
        tokio::task::yield_now().await;
        {
            let captured = capture.0.lock().unwrap();
            let levels: Vec<_> = captured.iter().map(|(level, _)| *level).collect();
            assert_eq!(
                levels,
                [Level::WARN, Level::DEBUG, Level::ERROR, Level::ERROR]
            );
            assert_eq!(captured[2].1 .0["reason"], "authorization violation");
            assert_eq!(
                captured[3].1 .0["message"],
                "ck-bus connection is still down"
            );
        }
        log.observe_dial()(NatsConnectionEvent::Event(&Event::Connected));
        let captured = capture.0.lock().unwrap();
        let (level, fields) = captured.last().unwrap();
        assert_eq!(*level, Level::INFO);
        assert_eq!(fields.0["attempts"], "4");
    }
}
