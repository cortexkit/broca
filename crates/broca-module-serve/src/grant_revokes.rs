//! Durable revocation of Model Runner's consent grants.

use std::{future::Future, time::Duration};

use async_trait::async_trait;
use broca_store::grants::{GrantsStore, RevokeOutcome};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;

pub(crate) const DURABLE: &str = "m_broca_revokes";
const START_WAIT: Duration = Duration::from_secs(2);
const RETRY_FIRST: Duration = Duration::from_secs(1);
const RETRY_CAP: Duration = Duration::from_secs(60);

/// A process-local latch. Once the first drain succeeds, outages no longer gate grants.
#[derive(Default)]
pub struct InitialDrain(watch::Sender<bool>);

impl InitialDrain {
    fn complete(&self) {
        self.0.send_replace(true);
    }

    #[cfg(feature = "test-clock")]
    pub fn complete_for_test(&self) {
        self.complete();
    }

    pub(crate) fn is_complete(&self) -> bool {
        *self.0.borrow()
    }

    pub(crate) async fn wait(&self) -> bool {
        let mut ready = self.0.subscribe();
        tokio::time::timeout(START_WAIT, ready.wait_for(|ready| *ready))
            .await
            .is_ok_and(|ready| ready.is_ok())
    }
}

#[derive(Deserialize)]
struct Revoke {
    revoke_id: String,
    module: String,
    grant_id: String,
    // The two times are informational. The grant's id alone says what is taken back: no other
    // grant ever has it, and the clocks behind the times may have been wrong.
    #[serde(rename = "granted_at_ms")]
    _granted_at_ms: Option<i64>,
    #[serde(rename = "requested_at_ms")]
    _requested_at_ms: i64,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Applied {
    pub revoke_id: String,
    pub grant_id: String,
    pub outcome: RevokeOutcome,
    pub applied_at_ms: i64,
}

#[async_trait]
pub(crate) trait Delivery: Send + Sync {
    fn body(&self) -> &[u8];
    fn subject_and_sequence(&self) -> (&str, u64);
    async fn ack(&self) -> Result<(), String>;
    async fn term(&self) -> Result<(), String>;
}

#[async_trait]
pub(crate) trait Inbox: Send + Sync {
    async fn pull(&self, draining: bool) -> Result<Option<Box<dyn Delivery>>, String>;
    async fn is_empty(&self) -> Result<bool, String>;
    async fn confirm(&self, applied: &Applied) -> Result<(), String>;
}

async fn poll(
    inbox: &dyn Inbox,
    store: &GrantsStore,
    drain: &InitialDrain,
    clock: &impl Fn() -> i64,
) -> Result<(), String> {
    let draining = !drain.is_complete();
    let Some(message) = inbox.pull(draining).await? else {
        if draining {
            if inbox.is_empty().await? {
                drain.complete();
            } else {
                // A delivered but unacked message may not be eligible for redelivery yet.
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        }
        return Ok(());
    };
    let event = match serde_json::from_slice::<Revoke>(message.body()) {
        Ok(event) if event.module == "broca" => event,
        Ok(_) => {
            let (subject, sequence) = message.subject_and_sequence();
            tracing::warn!(
                subject,
                sequence,
                error = "revoke module is not broca",
                "terminating invalid grant revoke"
            );
            return message.term().await;
        }
        Err(error) => {
            let (subject, sequence) = message.subject_and_sequence();
            // A serde error's Display can quote the offending value. Log its category and
            // position instead so a malformed revoke cannot put its payload in the log.
            let reason = match error.classify() {
                serde_json::error::Category::Io => "could not read JSON",
                serde_json::error::Category::Syntax => "invalid JSON syntax",
                serde_json::error::Category::Data => "invalid revoke fields",
                serde_json::error::Category::Eof => "unexpected end of JSON",
            };
            tracing::warn!(
                subject,
                sequence,
                error = reason,
                line = error.line(),
                column = error.column(),
                "terminating invalid grant revoke"
            );
            return message.term().await;
        }
    };
    let outcome = store
        .apply_revoke(&event.grant_id, clock())
        .map_err(|error| error.to_string())?;
    inbox
        .confirm(&Applied {
            revoke_id: event.revoke_id,
            grant_id: event.grant_id,
            outcome,
            applied_at_ms: clock(),
        })
        .await?;
    message.ack().await
}

pub(crate) async fn run<F>(
    store: &GrantsStore,
    drain: &InitialDrain,
    clock: impl Fn() -> i64,
    connect: impl Fn() -> F,
) where
    F: Future<Output = Result<Box<dyn Inbox>, String>>,
{
    let mut backoff = RETRY_FIRST;
    loop {
        let error = match connect().await {
            Ok(inbox) => loop {
                match poll(inbox.as_ref(), store, drain, &clock).await {
                    Ok(()) => backoff = RETRY_FIRST,
                    Err(error) => break error,
                }
            },
            Err(error) => error,
        };
        tracing::warn!(%error, "grant revoke reader will retry");
        tokio::time::sleep(backoff).await;
        backoff = (2 * backoff).min(RETRY_CAP);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use broca_store::grants::{Card, CardAnswer, CardState, Decision, ScopeIdentity};
    use std::{
        collections::VecDeque,
        sync::{Arc, Mutex},
    };

    const REVOKE: &[u8] = br#"{"revoke_id":"rvk_42","module":"broca","grant_id":"grt_02","granted_at_ms":1000000,"requested_at_ms":1500000}"#;
    const CONFIRMED: &str =
        r#"{"revoke_id":"rvk_42","grant_id":"grt_02","outcome":"revoked","applied_at_ms":1500200}"#;

    #[test]
    fn grant_revoke_contract_decodes_literal_events() {
        let revoke: Revoke = serde_json::from_slice(REVOKE).unwrap();
        assert_eq!(revoke.revoke_id, "rvk_42");
        assert_eq!(revoke.module, "broca");
        assert_eq!(revoke.grant_id, "grt_02");
        assert_eq!(revoke._granted_at_ms, Some(1_000_000));
        assert_eq!(revoke._requested_at_ms, 1_500_000);
        let missing: Revoke = serde_json::from_str(
            r#"{"revoke_id":"rvk_42","module":"broca","grant_id":"grt_02","requested_at_ms":1500000}"#,
        ).unwrap();
        assert_eq!(missing._granted_at_ms, None);
        let applied: Applied = serde_json::from_str(CONFIRMED).unwrap();
        assert_eq!(applied.revoke_id, "rvk_42");
        assert_eq!(applied.grant_id, "grt_02");
        assert_eq!(applied.outcome, RevokeOutcome::Revoked);
        assert_eq!(applied.applied_at_ms, 1_500_200);
        assert_eq!(serde_json::to_string(&applied).unwrap(), CONFIRMED);
    }

    struct Broker {
        events: Vec<String>,
        waiting: VecDeque<&'static [u8]>,
        deliverable: bool,
        publishing: bool,
        online: bool,
    }

    struct FakeInbox(Arc<Mutex<Broker>>);
    struct FakeDelivery(Arc<Mutex<Broker>>, &'static [u8]);

    impl FakeDelivery {
        fn finish(&self, action: &str) {
            let mut broker = self.0.lock().unwrap();
            broker.events.push(action.into());
            assert_eq!(broker.waiting.pop_front(), Some(self.1));
            broker.deliverable = true;
        }
    }

    #[async_trait]
    impl Delivery for FakeDelivery {
        fn body(&self) -> &[u8] {
            self.1
        }

        fn subject_and_sequence(&self) -> (&str, u64) {
            ("ck.box_test.event.cingulate.grant_revoke.v1.broca", 1)
        }

        async fn ack(&self) -> Result<(), String> {
            self.finish("ack");
            Ok(())
        }

        async fn term(&self) -> Result<(), String> {
            self.finish("term");
            Ok(())
        }
    }

    #[async_trait]
    impl Inbox for FakeInbox {
        async fn pull(&self, _draining: bool) -> Result<Option<Box<dyn Delivery>>, String> {
            let mut broker = self.0.lock().unwrap();
            if !broker.online {
                return Err("bus unreachable".into());
            }
            if let Some(&body) = broker.waiting.front().filter(|_| broker.deliverable) {
                broker.events.push("deliver".into());
                broker.deliverable = false;
                return Ok(Some(Box::new(FakeDelivery(self.0.clone(), body))));
            }
            Ok(None)
        }

        async fn is_empty(&self) -> Result<bool, String> {
            Ok(self.0.lock().unwrap().waiting.is_empty())
        }

        async fn confirm(&self, applied: &Applied) -> Result<(), String> {
            let mut broker = self.0.lock().unwrap();
            let body = serde_json::to_string(applied).unwrap();
            broker.events.push(body);
            if broker.publishing {
                Ok(())
            } else {
                Err("publish failed".into())
            }
        }
    }

    fn store_with_grant() -> GrantsStore {
        // Later than granted_at_ms, but still before requested_at_ms.
        store_with_grant_at(1_200_000)
    }

    fn store_with_grant_at(answered_ms: i64) -> GrantsStore {
        let store = GrantsStore::open_in_memory().unwrap();
        let scope = ScopeIdentity {
            owner: "direct".into(),
            scope_ref: "run".into(),
            scope_epoch: 1,
        };
        store
            .put_card(&Card {
                dedup_key: "card".into(),
                scope: scope.clone(),
                agent_id: "agent".into(),
                project_id: Some("project".into()),
                provider: "provider".into(),
                content: "{}".into(),
                card_id: None,
                state: CardState::Filing,
            })
            .unwrap();
        store
            .apply_answer(
                &scope,
                CardAnswer {
                    dedup_key: "card".into(),
                    card_id: "grt_02".into(),
                    decision: Decision::AllowAlways,
                    run_live: true,
                    answered_at_ms: None,
                },
                answered_ms,
            )
            .unwrap();
        store
    }

    #[tokio::test]
    async fn grant_revoke_malformed_message_does_not_block_initial_drain() {
        assert_poison_does_not_block_drain(
            br#"{"revoke_id":"bad","module":"broca","grant_id":"grt_02","requested_at_ms":"PRIVATE_CONTENT"}"#,
            "invalid revoke fields",
        ).await;
    }

    #[tokio::test]
    async fn grant_revoke_wrong_module_does_not_block_initial_drain() {
        assert_poison_does_not_block_drain(
            br#"{"revoke_id":"wrong","module":"cerebellum","grant_id":"grt_02","requested_at_ms":1500000}"#,
            "revoke module is not broca",
        ).await;
    }

    async fn assert_poison_does_not_block_drain(poison: &'static [u8], reason: &str) {
        let store = store_with_grant();
        let broker = Arc::new(Mutex::new(Broker {
            events: vec![],
            waiting: [poison, REVOKE].into(),
            deliverable: true,
            publishing: true,
            online: true,
        }));
        let drain = InitialDrain::default();
        let inbox = FakeInbox(broker.clone());
        let clock = || 1_500_200;

        let (result, logs) =
            broca_test_support::capture_logs(poll(&inbox, &store, &drain, &clock)).await;
        result.expect("a poison message must not interrupt the drain");
        let [warning] = logs.as_slice() else {
            panic!("expected one warning, got {logs:?}");
        };
        assert_eq!(warning.level, tracing::Level::WARN);
        assert_eq!(
            warning.fields["subject"],
            "ck.box_test.event.cingulate.grant_revoke.v1.broca"
        );
        assert_eq!(warning.fields["sequence"], "1");
        assert_eq!(warning.fields["error"], reason);
        assert!(!warning
            .fields
            .values()
            .any(|value| value.contains("PRIVATE_CONTENT") || value.contains("cerebellum")));
        assert_eq!(broker.lock().unwrap().events, ["deliver", "term"]);
        assert_eq!(store.grants().unwrap().len(), 1);
        assert!(!drain.is_complete());

        poll(&inbox, &store, &drain, &clock).await.unwrap();
        assert_eq!(
            broker.lock().unwrap().events,
            ["deliver", "term", "deliver", CONFIRMED, "ack"]
        );
        assert!(store.grants().unwrap().is_empty());
        poll(&inbox, &store, &drain, &clock).await.unwrap();
        assert!(drain.is_complete());
    }

    /// The clock was ahead when the permission was given and right when the person took it back, so
    /// the permission looks newer than the request. It goes all the same.
    #[tokio::test]
    async fn a_permission_given_while_the_clock_was_ahead_can_be_taken_back() {
        let store = store_with_grant_at(1_000_000_000);
        let broker = Arc::new(Mutex::new(Broker {
            events: vec![],
            waiting: [REVOKE].into(),
            deliverable: true,
            publishing: true,
            online: true,
        }));
        let drain = InitialDrain::default();
        poll(&FakeInbox(broker.clone()), &store, &drain, &|| 1_500_200)
            .await
            .unwrap();
        assert!(store.grants().unwrap().is_empty());
        assert_eq!(broker.lock().unwrap().events, ["deliver", CONFIRMED, "ack"]);
    }

    #[tokio::test(start_paused = true)]
    async fn grant_revoke_failed_publish_redelivers_before_drain_and_outage_does_not_reset_it() {
        let store = store_with_grant();
        let broker = Arc::new(Mutex::new(Broker {
            events: vec![],
            waiting: [REVOKE].into(),
            deliverable: true,
            publishing: false,
            online: true,
        }));
        let drain = InitialDrain::default();
        let inbox = FakeInbox(broker.clone());
        let clock = || 1_500_200;

        assert_eq!(
            poll(&inbox, &store, &drain, &clock).await,
            Err("publish failed".into())
        );
        assert!(store.grants().unwrap().is_empty());
        assert_eq!(broker.lock().unwrap().events, ["deliver", CONFIRMED]);
        // A no-wait pull cannot see a delivery still waiting for its ack deadline.
        poll(&inbox, &store, &drain, &clock).await.unwrap();
        assert!(!drain.is_complete());
        {
            let mut broker = broker.lock().unwrap();
            broker.deliverable = true;
            broker.publishing = true;
        }
        poll(&FakeInbox(broker.clone()), &store, &drain, &clock)
            .await
            .unwrap();
        assert_eq!(
            broker.lock().unwrap().events,
            [
                "deliver",
                CONFIRMED,
                "deliver",
                r#"{"revoke_id":"rvk_42","grant_id":"grt_02","outcome":"not_found","applied_at_ms":1500200}"#,
                "ack",
            ]
        );
        assert!(!drain.is_complete());
        poll(&inbox, &store, &drain, &clock).await.unwrap();
        assert!(drain.is_complete());
        broker.lock().unwrap().online = false;
        assert_eq!(
            poll(&inbox, &store, &drain, &clock).await,
            Err("bus unreachable".into())
        );
        assert!(drain.wait().await);
    }
}
