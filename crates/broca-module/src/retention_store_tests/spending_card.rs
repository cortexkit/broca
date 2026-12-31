use super::*;
use crate::retention::store::OperatorDeletion;
use broca_protocol::spend_budget::{Period, Scope, SpendLimit, SpendLimitReached};
use broca_session_store::record::{SpendLimitPause, SpendLimitQuestion};

struct Withdraws(tokio::sync::mpsc::UnboundedSender<SpendLimitPause>);

#[async_trait::async_trait]
impl RunExecutor for Withdraws {
    async fn withdraw_spend_limit(&self, pause: &SpendLimitPause) {
        self.0.send(pause.clone()).unwrap();
    }
}

#[tokio::test]
async fn spending_card_is_withdrawn_only_after_the_paused_session_is_deleted() {
    let (sent, mut seen) = tokio::sync::mpsc::unbounded_channel();
    let rig = Rig::with_executor(
        "withdraw-spend-card",
        Duration::from_secs(600),
        Arc::new(Withdraws(sent)),
    )
    .await;
    let key = rig.key("paused");
    let pause = SpendLimitPause {
        detail: SpendLimitReached::new(SpendLimit::new(
            Scope::Overall,
            Period::Day,
            1,
            1,
            DEADLINE_MS,
        )),
        question: SpendLimitQuestion::BudgetOwner,
        request_id: "r1:step-1".into(),
    };
    let Record::Pause(mut paused) = store_paused_for("r1", ENDED_MS, PauseReason::SpendLimit)
    else {
        unreachable!()
    };
    paused.spend_limit = Some(Box::new(pause.clone()));
    rig.seed_in(
        StorageClass::Durable,
        &key,
        &[store_start("r1", None, STARTED_MS), Record::Pause(paused)],
        false,
    )
    .await;

    let delete = |paused_run| {
        rig.service
            .delete_store_session_for_operator(&rig.runtime, &key, DEADLINE_MS, paused_run)
    };
    assert!(matches!(
        delete(false).await.unwrap(),
        OperatorDeletion::Busy(_)
    ));
    tokio::task::yield_now().await;
    assert!(seen.try_recv().is_err());
    assert_eq!(delete(true).await.unwrap(), OperatorDeletion::Deleted);
    assert!(rig.runtime.class_of(&key).unwrap().is_none());
    assert_eq!(
        broca_test_support::wait_for("withdrawal for the deleted session", seen.recv(), || key
            .session
            .clone())
        .await,
        Some(pause)
    );
    assert_eq!(delete(true).await.unwrap(), OperatorDeletion::Absent);
    tokio::task::yield_now().await;
    assert!(seen.try_recv().is_err());
}
