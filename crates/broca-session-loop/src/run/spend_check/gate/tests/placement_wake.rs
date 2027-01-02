use broca_core::StubProvider;
use broca_protocol::spend_budget::{Period, Scope, SpendLimit};
use broca_protocol::{PauseReason, SpendLimitReached};
use broca_session_store::record::{Pause, SpendLimitPause, SpendLimitQuestion};

use super::*;
use crate::account_move::{AccountContinue, Answer, Wall};
use crate::parts::MemoryParts;
use crate::payer_fence::PayerFence;
use crate::run::spend_limit::{wake, ApprovalTestRig, Wake};

struct LinkedAccount(RunBudget, PayerFence);

#[async_trait::async_trait]
impl AccountContinue<StubProvider> for LinkedAccount {
    async fn ask(&self, _: &Wall<'_>) -> Answer<StubProvider> {
        panic!("a recovered spending pause must keep its account")
    }

    fn adopted(&self, _: &AuthSelection) {
        panic!("a recovered spending pause must keep its account")
    }

    fn spend_budget(&self) -> Option<&RunBudget> {
        Some(&self.0)
    }

    fn payer_fence(&self) -> Option<&PayerFence> {
        Some(&self.1)
    }
}

#[tokio::test]
async fn linked_spend_limit_wake_recovers_the_extension_after_a_refused_lookup() {
    let store = MemoryBackend::default();
    let mut session = linked_session(&store, &scope(1)).await;
    let saved = save_extension(&mut session).await;
    assert_ne!(saved.placement_id(), saved.wire_request_id());

    // A refusal of the hold lookup pauses under the placement ID; the saved debit still
    // names its own extension ID. A later wake must recover the hold and repeat that debit.
    session
        .append(
            &[Record::Pause(Pause {
                run_id: RUN.into(),
                reason: PauseReason::SpendLimit,
                ts_ms: Some(SINCE),
                error: None,
                account_limit: None,
                spend_limit: Some(Box::new(SpendLimitPause {
                    detail: SpendLimitReached::new(SpendLimit::new(
                        Scope::Overall,
                        Period::Day,
                        20,
                        20,
                        SINCE,
                    )),
                    request_id: saved.placement_id().into(),
                    question: SpendLimitQuestion::BudgetOwner,
                })),
                routing_admission: None,
                unsettled: None,
            })],
            true,
        )
        .await
        .unwrap();

    let tracker = Arc::new(Tracker::default());
    let triple = triple();
    let bind = BindIdentity::new(&triple.project_root, triple.harness, triple.session);
    let account = LinkedAccount(
        RunBudget::new(tracker.clone(), bind.clone()),
        PayerFence::default(),
    );
    let rig = ApprovalTestRig::without_replies().await;
    let mut admission = rig.admission.clone();
    admission.run_id = RUN.into();
    let mut seams = rig.seams();
    seams.auth_selection = Some(
        serde_json::from_value(
            serde_json::json!({"credential_id": "key", "auth_method": "apikey"}),
        )
        .unwrap(),
    );
    seams.account_continue = Some(&account);
    seams.bind = bind;
    let (mut writer, mut link) = ActorWriter::new(&session, None);
    let checking = async {
        let result = wake(&mut writer, &MemoryParts::default(), &seams, &admission).await;
        drop(writer);
        result.unwrap()
    };
    let serving = async {
        while let Some(request) = link.next().await {
            link.serve(&mut session, request).await;
        }
    };
    let (result, ()) = broca_test_support::wait_for(
        "answer the linked spending wake with its writer",
        async { tokio::join!(checking, serving) },
        || "the spending wake or its writer did not finish".into(),
    )
    .await;
    assert!(matches!(result, Wake::Ready(None)));
    assert_eq!(tracker.observations.load(Ordering::SeqCst), 2);
    let questions = tracker.questions.lock().unwrap();
    assert_eq!(questions.len(), 2);
    assert_eq!(questions[0]["request_id"], saved.placement_id());
    assert_eq!(questions[0]["est_cost_nanos"], 0);
    assert_eq!(
        questions[1],
        crate::spend_limit::step_question_params(&saved)
    );
}
