use std::time::Duration;

use broca_core::tool_plane::{CallYieldLog, DispatchSignals};
use cortexkit_role_tool_provider::{
    call_yield::{YieldAnswer, YieldArguments},
    CALL_YIELD_DEADLINE_MS,
};
use tokio::time::Instant;

use super::{decode_error_body, ConnError, ConnResult, RouteHandle, SubcConnection, YieldWatch};

/// How long to wait before asking a provider again that could not hand a call back for a restart.
const ASK_AGAIN: Duration = Duration::from_secs(5);

impl SubcConnection {
    /// Ask a running call's provider to hand it back once a restart or a steer needs it. Asking
    /// while the routes are still open lets even a short call hand back and finish by a late
    /// result after the restart; a normal result still settles the call.
    ///
    /// `not_yieldable` speaks for this moment only, and one call that stays holds a restart up
    /// for its whole drain. So a restart asks again until the provider agrees or the call ends.
    /// A refused steer is not repeated, but the call is still asked when a restart comes.
    pub(super) async fn ask_to_yield(
        &self,
        route: &RouteHandle,
        signals: &DispatchSignals,
        yielding: &mut YieldWatch<'_>,
    ) {
        let mut steer = match yielding.steers_seen {
            Some(seen) => tokio::select! {
                _ = signals.restart_yield_requested() => None,
                cause = signals.live_steer_yield_after(seen, yielding.waiter) => Some(cause),
            },
            None => {
                signals.restart_yield_requested().await;
                None
            }
        };
        let mut refused = false;
        loop {
            let reason = steer.map_or("runner_restart", |cause| cause.as_str());
            // Noted before asking, not on the answer: the provider's yielded final frame and its
            // answer to this request are separate frames, and the final frame may arrive first,
            // which ends this wait before the answer is read. A held reply saying `yielded` is
            // the provider's own word that it honoured the request, so the note only has to say
            // which reason it was asked for.
            {
                let mut steers = self.shared.steer_yields.lock().expect("person yields");
                if steer.is_some() {
                    steers.insert(yielding.call_key.to_owned());
                } else {
                    steers.remove(yielding.call_key);
                }
            }
            if let (None, Some(waiter)) = (steer, yielding.waiter) {
                waiter.requested(None);
            }
            let mut log = YieldReplyLog::new(yielding.log, "live_yield", reason);
            log.repeated = refused;
            let answer = self
                .yield_call_noted(route, yielding.call_key, reason, || log.enqueued())
                .await;
            log.finish(&answer);
            yielding.accepted = matches!(answer, Ok(YieldAnswer::Accepted));
            tracing::debug!(
                provider = yielding.provider,
                tool = yielding.tool,
                call_key = yielding.call_key,
                reason,
                ?answer,
                "tool yield requested"
            );
            if !matches!(answer, Ok(YieldAnswer::NotYieldable { .. })) {
                return;
            }
            if steer.take().is_some() {
                signals.restart_yield_requested().await;
            } else {
                refused = true;
                tokio::time::sleep(ASK_AGAIN).await;
            }
        }
    }

    /// Ask on the call's own route, with the same runner identity and scope. Acknowledgement never
    /// replaces the original call's terminal frame; its waiter remains the only result path.
    pub async fn yield_call(
        &self,
        route: &RouteHandle,
        call_key: &str,
        reason: &str,
    ) -> ConnResult<YieldAnswer> {
        self.yield_call_noted(route, call_key, reason, || {}).await
    }

    pub(super) async fn yield_call_noted(
        &self,
        route: &RouteHandle,
        call_key: &str,
        reason: &str,
        dispatched: impl FnOnce() + Send,
    ) -> ConnResult<YieldAnswer> {
        let request = YieldArguments::new(call_key, reason).into_request();
        let body =
            serde_json::to_vec(&request).map_err(|error| ConnError::Protocol(error.to_string()))?;
        let response = self
            .route_request_terminal_noted(
                route,
                body,
                Duration::from_millis(CALL_YIELD_DEADLINE_MS),
                None,
                dispatched,
            )
            .await?
            .map_err(|error| ConnError::Rejected(decode_error_body(&error)))?;
        serde_json::from_slice(&response)
            .map_err(|error| ConnError::Protocol(format!("decode tool.yield answer: {error}")))
    }
}

/// A separate yield request can be enqueued even if its answer is never polled: a live tool's
/// own terminal frame still wins that race. Observe the enqueue without keeping the route alive.
pub(crate) struct YieldReplyLog<'a> {
    call: Option<&'a CallYieldLog>,
    mechanism: &'static str,
    reason: &'static str,
    sent_at: Option<Instant>,
    /// Asked again after a refusal, which is already logged. The same answer is then not logged
    /// a second time.
    pub(crate) repeated: bool,
}

impl<'a> YieldReplyLog<'a> {
    pub(crate) fn new(
        call: Option<&'a CallYieldLog>,
        mechanism: &'static str,
        reason: &'static str,
    ) -> Self {
        Self {
            call,
            mechanism,
            reason,
            sent_at: None,
            repeated: false,
        }
    }

    pub(crate) fn enqueued(&mut self) {
        self.sent_at = Some(Instant::now());
    }

    pub(crate) fn was_enqueued(&self) -> bool {
        self.sent_at.is_some()
    }

    pub(crate) fn finish(&mut self, answer: &Result<YieldAnswer, ConnError>) {
        let outcome = match answer {
            Ok(YieldAnswer::Accepted) => "accepted",
            Ok(YieldAnswer::NotYieldable { .. }) => "not_yieldable",
            Ok(YieldAnswer::UnknownCall) => "unknown_call",
            Ok(_) => "unrecognized_answer",
            Err(ConnError::Transport(text)) if text.starts_with("timed out after ") => "timeout",
            Err(ConnError::Transport(_)) => "transport_error",
            Err(ConnError::Protocol(_)) => "protocol_error",
            Err(error) => error
                .code()
                .filter(|code| {
                    !code.is_empty()
                        && code
                            .bytes()
                            .all(|byte| byte.is_ascii_alphanumeric() || b"_.-".contains(&byte))
                })
                .unwrap_or("request_error"),
        };
        let refusal = match answer {
            Ok(YieldAnswer::NotYieldable { reason }) => reason.as_deref().filter(|reason| {
                reason.len() <= 64 && reason.bytes().all(|byte| byte.is_ascii_graphic())
            }),
            _ => None,
        };
        let known_refusal = self.repeated && outcome == "not_yieldable";
        if self.was_enqueued() && !known_refusal {
            self.write(outcome, refusal);
        } else if !known_refusal {
            self.log_live_not_enqueued();
        }
        self.call = None;
    }

    fn log_live_not_enqueued(&self) {
        if let Some(call) = self
            .call
            .filter(|_| self.mechanism == "live_yield" && self.reason != "runner_restart")
        {
            call.skipped(self.mechanism, self.reason, "yield_not_enqueued");
        }
    }

    fn write(&mut self, outcome: &str, refusal: Option<&str>) {
        if let Some((sent_at, call)) = self.sent_at.take().zip(self.call) {
            let elapsed_ms = u64::try_from(sent_at.elapsed().as_millis()).unwrap_or(u64::MAX);
            call.answered(self.mechanism, self.reason, outcome, refusal, elapsed_ms);
        }
    }
}

impl Drop for YieldReplyLog<'_> {
    fn drop(&mut self) {
        if self.was_enqueued() {
            self.write("answer_unobserved", None);
        } else {
            self.log_live_not_enqueued();
        }
    }
}
