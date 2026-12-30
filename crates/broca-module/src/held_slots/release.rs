//! Process-local delivery fence for held release requests.

use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

use broca_core::tool_plane::{HeldRelease, HeldReleaseDelivery, HeldReleaseGuard};

use super::HeldWithdrawal;

#[async_trait::async_trait]
pub trait HeldReleaseTransport: Send + Sync {
    async fn release(&self, release: &HeldRelease, guard: &HeldReleaseGuard)
        -> HeldReleaseDelivery;
}

type Claim = (String, String, String);
type WakeFeed = dyn Fn(&str) + Send + Sync;

/// The longest wait between two attempts of a release nothing has delivered yet, and of a withdrawal
/// ([`crate::held_withdrawals`]).
pub(crate) const RETRY_CAP: Duration = Duration::from_secs(30);
/// How long one claim keeps retrying before it is given up. The claim is then free again, so a
/// later steer may ask once more. A withdrawal nothing delivers is given up after as long, until
/// the next start.
pub(crate) const RETRY_BUDGET: Duration = Duration::from_secs(600);

struct Claimed {
    release: HeldRelease,
    guard: HeldReleaseGuard,
}

pub struct HeldReleases {
    carrier: String,
    claims: Mutex<HashMap<Claim, Arc<Claimed>>>,
    transport: Arc<dyn HeldReleaseTransport>,
    wake_feed: Box<WakeFeed>,
    /// Set once this process shuts down: nothing may detach a call while broca drains.
    stopped: AtomicBool,
}

impl HeldReleases {
    #[cfg(test)]
    pub(crate) fn claim_count(&self) -> usize {
        self.claims.lock().unwrap().len()
    }

    pub fn new(
        carrier: String,
        transport: Arc<dyn HeldReleaseTransport>,
        wake_feed: impl Fn(&str) + Send + Sync + 'static,
    ) -> Arc<Self> {
        Arc::new(Self {
            carrier,
            claims: Mutex::default(),
            transport,
            wake_feed: Box::new(wake_feed),
            stopped: AtomicBool::new(false),
        })
    }

    /// Close every release and refuse new ones, for the rest of this process.
    pub fn stop(&self) {
        self.stopped.store(true, Ordering::SeqCst);
        self.settle(|_| true);
    }

    pub(super) fn request(
        self: &Arc<Self>,
        release: HeldRelease,
        withdrawals: Option<Arc<dyn HeldWithdrawal>>,
    ) {
        let claim = (
            broca_protocol::canonical_module(&release.call.module).to_owned(),
            self.carrier.clone(),
            release.call.call_key.clone(),
        );
        // The actor scan and the just-synced hold can race each other. Only one may open a route.
        let held = {
            let mut claims = self.claims.lock().unwrap();
            // Checked under the claims lock, which `stop` settles under, so no claim outlives it.
            if self.stopped.load(Ordering::SeqCst) {
                release.log_skipped("held_release_stopped");
                return;
            }
            let std::collections::hash_map::Entry::Vacant(slot) = claims.entry(claim.clone())
            else {
                release
                    .yield_log()
                    .already_requested("held_release", release.reason.as_str());
                return;
            };
            let (module, key) = (release.call.module.clone(), release.call.call_key.clone());
            let guard = HeldReleaseGuard::new(move || {
                withdrawals
                    .as_ref()
                    .is_none_or(|withdrawals| withdrawals.release_allowed(&module, &key))
            });
            let held = Arc::new(Claimed { release, guard });
            slot.insert(held.clone());
            held
        };
        let this = Arc::clone(self);
        tokio::spawn(async move { this.drive(claim, held).await });
    }

    async fn drive(&self, claim: Claim, held: Arc<Claimed>) {
        let give_up = tokio::time::Instant::now() + RETRY_BUDGET;
        let mut backoff = Duration::from_millis(100);
        loop {
            if !held.guard.is_open() {
                held.release.log_skipped("release_claim_closed");
                break;
            }
            match self.transport.release(&held.release, &held.guard).await {
                HeldReleaseDelivery::Retryable => {
                    let now = tokio::time::Instant::now();
                    if now >= give_up {
                        held.release.log_skipped("release_retry_budget_exhausted");
                        break;
                    }
                    tokio::select! {
                        biased;
                        _ = held.guard.cancel.cancelled() => {
                            held.release.log_skipped("release_claim_closed");
                            break;
                        }
                        _ = tokio::time::sleep(backoff.min(give_up - now)) => {}
                    }
                    backoff = (2 * backoff).min(RETRY_CAP);
                }
                HeldReleaseDelivery::Undelivered => break,
                HeldReleaseDelivery::Sent => return,
                HeldReleaseDelivery::Accepted => {
                    let module = &held.release.call.module;
                    (self.wake_feed)(module);
                    // Acceptance can precede the provider's durable write. A hold that settled
                    // meanwhile needs no second read.
                    tokio::select! {
                        biased;
                        _ = held.guard.cancel.cancelled() => {}
                        _ = tokio::time::sleep(Duration::from_millis(
                            cortexkit_role_tool_provider::CALL_YIELD_DEADLINE_MS,
                        )) => (self.wake_feed)(module),
                    }
                    return;
                }
            }
        }
        let mut claims = self.claims.lock().unwrap();
        if claims
            .get(&claim)
            .is_some_and(|current| Arc::ptr_eq(current, &held))
        {
            claims.remove(&claim);
        }
    }

    pub(super) fn settle(&self, settled: impl Fn(&HeldRelease) -> bool) {
        self.claims.lock().unwrap().retain(|_, held| {
            if settled(&held.release) {
                held.guard.cancel.cancel();
                false
            } else {
                true
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use broca_core::tool_plane::{LateResultRegistration, SteerYield};
    use tokio::sync::{mpsc, oneshot};

    struct Transport(mpsc::UnboundedSender<(String, oneshot::Sender<HeldReleaseDelivery>)>);

    #[async_trait::async_trait]
    impl HeldReleaseTransport for Transport {
        async fn release(
            &self,
            release: &HeldRelease,
            _: &HeldReleaseGuard,
        ) -> HeldReleaseDelivery {
            let (answer, response) = oneshot::channel();
            self.0
                .send((release.call.call_key.clone(), answer))
                .unwrap();
            response.await.unwrap()
        }
    }

    fn call(key: &str, reason: SteerYield) -> HeldRelease {
        HeldRelease {
            run_id: broca_protocol::RunId("run".into()),
            call: LateResultRegistration {
                lineage: "l".into(),
                call_key: key.into(),
                module: "tools".into(),
                bind: broca_protocol::BindIdentity::new("/project", "broca", "test"),
                scope: None,
                routed: false,
            },
            tool_call_id: broca_protocol::ToolCallId(key.into()),
            session_identity: false,
            reason,
        }
    }

    #[tokio::test]
    async fn duplicate_held_release_while_the_winner_is_in_flight_is_not_logged_as_skipped() {
        let (asked, mut requests) = mpsc::unbounded_channel();
        let (woke, mut wakes) = mpsc::unbounded_channel();
        let releases =
            HeldReleases::new("broca".into(), Arc::new(Transport(asked)), move |module| {
                woke.send(module.to_owned()).unwrap();
            });
        let ask = || releases.request(call("l:1", SteerYield::PersonMessage), None);

        // A steer can trigger both the actor's scan and the callback that runs after recording
        // the hold. Let the first request reach the transport, but keep its answer pending.
        ask();
        let (key, answer) =
            broca_test_support::wait_for("first held release in flight", requests.recv(), || {
                "the transport did not receive the first release".into()
            })
            .await
            .unwrap();
        assert_eq!(key, "l:1");
        let capture = broca_test_support::LogCapture::new();
        capture.in_scope(ask);

        let events = capture.events();
        let events = events
            .iter()
            .filter(|event| event.target == "tool_yield")
            .collect::<Vec<_>>();
        let [event] = events.as_slice() else {
            panic!("expected one duplicate event, got {events:?}");
        };
        assert_eq!(event.level, tracing::Level::INFO);
        assert_eq!(event.message(), "tool yield already requested");
        assert_eq!(event.fields["cause"], "already_asked_for_this_call");
        assert_eq!(event.fields["run_id"], "run");
        assert_eq!(event.fields["call_id"], "l:1");
        assert_eq!(event.fields["mechanism"], "held_release");
        assert_eq!(event.fields["reason"], "person_message");

        answer.send(HeldReleaseDelivery::Accepted).unwrap();
        assert_eq!(
            broca_test_support::wait_for("winning release accepted", wakes.recv(), || {
                "the accepted release did not wake the feed".into()
            })
            .await
            .as_deref(),
            Some("tools")
        );
        assert!(
            requests.try_recv().is_err(),
            "duplicate reached the transport"
        );
        releases.stop();
    }

    #[tokio::test(start_paused = true)]
    async fn held_release_claim_retries_an_undelivered_request_but_not_a_lost_reply() {
        let (asked, mut requests) = mpsc::unbounded_channel();
        let (woke, mut wakes) = mpsc::unbounded_channel();
        let releases =
            HeldReleases::new("broca".into(), Arc::new(Transport(asked)), move |module| {
                woke.send(module.to_owned()).unwrap();
            });
        let ask = |key| releases.request(call(key, SteerYield::PersonMessage), None);
        ask("l:1");
        releases.request(call("l:1", SteerYield::UrgentNotice), None);
        ask("l:2");
        let receive =
            |received: Option<(String, oneshot::Sender<HeldReleaseDelivery>)>| received.unwrap();
        let (one, two) = broca_test_support::wait_for(
            "distinct release requests in parallel",
            async {
                let a = receive(requests.recv().await);
                let b = receive(requests.recv().await);
                assert_ne!(a.0, b.0, "the second steer did not ask for l:1 again");
                if a.0 == "l:1" {
                    (a.1, b.1)
                } else {
                    (b.1, a.1)
                }
            },
            || "both release requests must start while their replies are withheld".into(),
        )
        .await;
        one.send(HeldReleaseDelivery::Retryable).unwrap();
        two.send(HeldReleaseDelivery::Sent).unwrap();
        let key = |id: &str| ("tools".into(), "broca".into(), id.into());
        assert!(
            wakes.try_recv().is_err(),
            "an unconfirmed release cannot wake the feed"
        );
        assert!(releases.claims.lock().unwrap().contains_key(&key("l:2")));
        ask("l:2");
        let (retried, accept) = broca_test_support::wait_for(
            "retry only the undelivered release",
            requests.recv(),
            || "the undelivered request was not retried".into(),
        )
        .await
        .unwrap();
        assert_eq!(retried, "l:1");
        accept.send(HeldReleaseDelivery::Accepted).unwrap();
        assert_eq!(
            broca_test_support::wait_for(
                "accepted release wakes its provider feed",
                wakes.recv(),
                || { "no feed wake".into() }
            )
            .await
            .as_deref(),
            Some("tools")
        );
        assert!(releases.claims.lock().unwrap().contains_key(&key("l:1")));
        assert!(requests.try_recv().is_err());
        let accepted_at = tokio::time::Instant::now();
        assert_eq!(
            broca_test_support::wait_for(
                "a second feed wake after the provider's write budget",
                wakes.recv(),
                || { "no second feed wake".into() }
            )
            .await
            .as_deref(),
            Some("tools")
        );
        assert_eq!(accepted_at.elapsed(), Duration::from_secs(5));
    }

    #[tokio::test(start_paused = true)]
    async fn a_permanent_refusal_frees_the_claim_and_a_settled_call_stops_retrying() {
        let (asked, mut requests) = mpsc::unbounded_channel();
        let releases = HeldReleases::new("broca".into(), Arc::new(Transport(asked)), |_| {});
        let key = ("tools".to_owned(), "broca".to_owned(), "l:1".to_owned());
        async fn next(
            requests: &mut mpsc::UnboundedReceiver<(String, oneshot::Sender<HeldReleaseDelivery>)>,
        ) -> oneshot::Sender<HeldReleaseDelivery> {
            broca_test_support::wait_for("release asked", requests.recv(), || {
                "the provider was not asked".into()
            })
            .await
            .unwrap()
            .1
        }
        releases.request(call("l:1", SteerYield::PersonMessage), None);
        next(&mut requests)
            .await
            .send(HeldReleaseDelivery::Undelivered)
            .unwrap();
        broca_test_support::wait_until("an undeliverable release frees its claim", || async {
            if releases.claims.lock().unwrap().contains_key(&key) {
                Err("claim still held".into())
            } else {
                Ok(())
            }
        })
        .await;
        // A later steer may ask again, for example once the provider declares the capability.
        releases.request(call("l:1", SteerYield::PersonMessage), None);
        next(&mut requests)
            .await
            .send(HeldReleaseDelivery::Retryable)
            .unwrap();
        tokio::task::yield_now().await;
        // The result arrives while the retry backs off: the next attempt never starts.
        releases.settle(|release| release.call.call_key == "l:1");
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert!(
            requests.try_recv().is_err(),
            "a settled call was asked again"
        );
        assert!(releases.claims.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn depositing_or_closing_a_held_call_retires_its_release_claim() {
        use broca_core::tool_plane::{BatchCtx, ProviderHeldLifecycle};
        use broca_protocol::{BatchId, ToolOutput, ToolResult};

        let (asked, mut requests) = mpsc::unbounded_channel();
        let releases = HeldReleases::new("broca".into(), Arc::new(Transport(asked)), |_| {});
        let slots = super::super::HeldSlots::new();
        slots.with_releases(releases.clone());
        for (key, deposit) in [("l:1", true), ("l:2", false)] {
            let release = call(key, SteerYield::PersonMessage);
            let bind = release.call.bind.clone();
            let run_id = release.run_id.clone();
            let tool_call_id = release.tool_call_id.clone();
            slots.release_held(release);
            let (_, answer) =
                broca_test_support::wait_for("release claim acquired", requests.recv(), || {
                    "the provider was not asked".into()
                })
                .await
                .unwrap();
            answer.send(HeldReleaseDelivery::Sent).unwrap();
            assert_eq!(releases.claims.lock().unwrap().len(), 1);
            if deposit {
                let result = ToolResult {
                    tool_call_id: tool_call_id.clone(),
                    output: ToolOutput::Text {
                        text: "done".into(),
                    },
                    cut: None,
                    provider_error_code: None,
                    refused: false,
                    is_error: false,
                };
                drop(slots.deposit(&bind, &tool_call_id, key, result));
            } else {
                slots
                    .terminal_synced(
                        &BatchCtx {
                            batch_id: BatchId("batch".into()),
                            bind,
                            run_id,
                            scope: None,
                            media_capture: None,
                        },
                        &tool_call_id,
                    )
                    .await;
            }
            assert!(releases.claims.lock().unwrap().is_empty());
        }
    }

    /// A release nothing has delivered backs off to 30 seconds between attempts and gives its
    /// claim up after ten minutes, so a later steer may ask again.
    #[tokio::test(start_paused = true)]
    async fn an_undeliverable_release_backs_off_to_its_cap_and_gives_up_after_its_budget() {
        let (asked, mut requests) = mpsc::unbounded_channel();
        let releases = HeldReleases::new("broca".into(), Arc::new(Transport(asked)), |_| {});
        releases.request(call("l:1", SteerYield::PersonMessage), None);
        let started = tokio::time::Instant::now();
        let mut last = started;
        let mut gaps = Vec::new();
        // Past the budget no attempt may start; a schedule still running then has none. This
        // loop stops a minute past the budget on its own, so a schedule that never gives up still
        // ends the test instead of hanging it.
        let (cap, budget) = (Duration::from_secs(30), Duration::from_secs(600));
        while started.elapsed() < budget + Duration::from_secs(60) {
            match tokio::time::timeout(cap + Duration::from_secs(1), requests.recv()).await {
                Ok(Some((_, answer))) => {
                    gaps.push(last.elapsed());
                    last = tokio::time::Instant::now();
                    answer.send(HeldReleaseDelivery::Retryable).unwrap();
                }
                _ => break,
            }
        }
        assert!(
            last - started <= budget,
            "an attempt started after the ten-minute budget"
        );
        assert!(gaps.iter().all(|gap| *gap <= cap), "{gaps:?}");
        assert!(
            gaps.iter().filter(|gap| **gap == cap).count() >= 10,
            "the backoff never reached its 30-second cap: {gaps:?}"
        );
        broca_test_support::wait_until("the spent budget frees the claim", || async {
            if releases.claims.lock().unwrap().is_empty() {
                Ok(())
            } else {
                Err("claim still held".into())
            }
        })
        .await;
        releases.request(call("l:1", SteerYield::PersonMessage), None);
        assert!(
            broca_test_support::wait_for("a later steer asks again", requests.recv(), || {
                "the freed claim was not asked again".into()
            })
            .await
            .is_some()
        );
    }

    /// A hold that settles right after the provider accepted needs no second read of its feed.
    #[tokio::test(start_paused = true)]
    async fn a_hold_settled_after_acceptance_is_not_read_again() {
        let (asked, mut requests) = mpsc::unbounded_channel();
        let (woke, mut wakes) = mpsc::unbounded_channel();
        let releases =
            HeldReleases::new("broca".into(), Arc::new(Transport(asked)), move |module| {
                woke.send(module.to_owned()).unwrap();
            });
        releases.request(call("l:1", SteerYield::PersonMessage), None);
        let (_, answer) = broca_test_support::wait_for("release asked", requests.recv(), || {
            "the provider was not asked".into()
        })
        .await
        .unwrap();
        answer.send(HeldReleaseDelivery::Accepted).unwrap();
        broca_test_support::wait_for("first feed read", wakes.recv(), || "no wake".into()).await;
        releases.settle(|release| release.call.call_key == "l:1");
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert!(
            wakes.try_recv().is_err(),
            "a settled hold's feed was read again"
        );
    }

    /// Shutdown closes the releases in flight and refuses new ones, so nothing detaches a held
    /// call while broca drains.
    #[tokio::test(start_paused = true)]
    async fn stopping_closes_releases_in_flight_and_refuses_new_ones() {
        let (asked, mut requests) = mpsc::unbounded_channel();
        let releases = HeldReleases::new("broca".into(), Arc::new(Transport(asked)), |_| {});
        releases.request(call("l:1", SteerYield::PersonMessage), None);
        let (_, answer) = broca_test_support::wait_for("release asked", requests.recv(), || {
            "the provider was not asked".into()
        })
        .await
        .unwrap();
        let claimed = Arc::clone(releases.claims.lock().unwrap().values().next().unwrap());
        releases.stop();
        assert!(
            !claimed.guard.is_open(),
            "the release in flight was not closed"
        );
        answer.send(HeldReleaseDelivery::Retryable).unwrap();
        releases.request(call("l:2", SteerYield::PersonMessage), None);
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert!(
            requests.try_recv().is_err(),
            "a release was asked after shutdown"
        );
        assert!(releases.claims.lock().unwrap().is_empty());
    }
}
