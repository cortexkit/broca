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
    // Informational only: the decision uses requested_at_ms, not the last listed grant time.
    #[serde(rename = "granted_at_ms")]
    _granted_at_ms: Option<i64>,
    requested_at_ms: i64,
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
    async fn ack(&self) -> Result<(), String>;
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
    let event: Revoke = serde_json::from_slice(message.body())
        .map_err(|error| format!("invalid grant revoke payload: {error}"))?;
    if event.module != "broca" {
        return Err("grant revoke payload does not name broca".into());
    }
    let outcome = store
        .apply_revoke(&event.grant_id, event.requested_at_ms, clock())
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
    use std::sync::{Arc, Mutex};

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
        assert_eq!(revoke.requested_at_ms, 1_500_000);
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
        waiting: bool,
        deliverable: bool,
        publishing: bool,
        online: bool,
    }

    struct FakeInbox(Arc<Mutex<Broker>>);
    struct FakeDelivery(Arc<Mutex<Broker>>);

    #[async_trait]
    impl Delivery for FakeDelivery {
        fn body(&self) -> &[u8] {
            REVOKE
        }

        async fn ack(&self) -> Result<(), String> {
            let mut broker = self.0.lock().unwrap();
            broker.events.push("ack".into());
            broker.waiting = false;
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
            Ok(if broker.waiting && broker.deliverable {
                broker.events.push("deliver".into());
                broker.deliverable = false;
                Some(Box::new(FakeDelivery(self.0.clone())))
            } else {
                None
            })
        }

        async fn is_empty(&self) -> Result<bool, String> {
            Ok(!self.0.lock().unwrap().waiting)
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

    #[tokio::test(start_paused = true)]
    async fn grant_revoke_failed_publish_redelivers_before_drain_and_outage_does_not_reset_it() {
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
                },
                1_200_000,
            )
            .unwrap(); // Later than granted_at_ms, but still before requested_at_ms.
        let broker = Arc::new(Mutex::new(Broker {
            events: vec![],
            waiting: true,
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
