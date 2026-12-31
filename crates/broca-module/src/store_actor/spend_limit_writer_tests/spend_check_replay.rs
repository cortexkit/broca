use super::*;
use broca_records::record::{AuthSelection, RunCancelAt};
use broca_session_store::record::{StepSpendPhase, StepSpendQuestion, StepSpendQuestionInput};

async fn cold_wait(
    name: &str,
    phase: Option<StepSpendPhase>,
    replies: Vec<BudgetReply>,
) -> Fixture {
    let mut f = Fixture::new(name, Lane::SpendCheck, replies).await;
    f.start().await;
    if let Some(phase) = phase {
        let run = f.actor.unfinished_run().unwrap();
        let auth: AuthSelection =
            serde_json::from_value(run.start.as_ref().unwrap().auth_selection.clone().unwrap())
                .unwrap();
        let mut terms = json!({"kind": "model", "est_cost_nanos": 0});
        if phase == StepSpendPhase::Extension {
            terms["hold_id"] = json!("saved-hold");
            terms["request_id"] = json!("saved-extension");
        }
        let question = StepSpendQuestion::new(
            StepSpendQuestionInput {
                run_id: RUN.into(),
                step_id: 1,
                placement_id: RUN.into(),
                issuer: "tracker".into(),
                started_at_ms: START,
                credential_id: auth.resolved_credential_id.unwrap_or(auth.credential_id),
                phase,
            },
            &terms.to_string(),
        )
        .unwrap();
        let (_, pause) = f.actor.session.newest_pause(RUN).await.unwrap().unwrap();
        f.actor
            .session
            .append(&[Record::StepSpendQuestion(Box::new(question))], true)
            .await
            .unwrap();
        f.actor
            .session
            .append(&[Record::Pause((*pause).clone())], true)
            .await
            .unwrap();
        f.actor.session.seal(None, START).await.unwrap();
    }
    f.executor
        .budget
        .require_answer
        .store(false, Ordering::SeqCst);
    let f = f.reopen().await;
    let run = f.actor.unfinished_run().unwrap();
    assert_eq!(run.paused, Some(PauseReason::SpendCheck));
    assert_eq!(
        run.step_spend_question().map(StepSpendQuestion::phase),
        phase
    );
    assert_eq!(f.count_sends(), 0);
    f
}

fn allow() -> BudgetReply {
    BudgetReply::answer(Verdict::allow())
}

async fn poll(f: &mut Fixture) {
    f.tick(
        f.actor
            .spend_deadline()
            .expect("the stored pause must stay armed"),
    )
    .await;
}

#[tokio::test]
async fn spend_check_without_saved_question_needs_an_answer_after_cold_open() {
    let mut f = cold_wait("cold-check", None, vec![BudgetReply::Unavailable, allow()]).await;
    let pause = f.actor.session.newest_pause(RUN).await.unwrap();
    poll(&mut f).await;
    assert_eq!(f.count_sends(), 0);
    assert_eq!(f.actor.session.newest_pause(RUN).await.unwrap(), pause);
    poll(&mut f).await;
    assert_eq!(f.count_sends(), 1);
    assert!(f.actor.unfinished_run().is_none());
    let f = f.reopen().await;
    assert!(f.actor.unfinished_run().is_none());
    assert_eq!(f.count_sends(), 1);
}

#[tokio::test]
async fn spend_check_saved_lookup_can_be_repeated_without_learned_facts() {
    let mut f = cold_wait(
        "saved-lookup",
        Some(StepSpendPhase::Lookup),
        vec![BudgetReply::Unavailable, allow()],
    )
    .await;
    poll(&mut f).await;
    assert_eq!(f.count_sends(), 0);
    poll(&mut f).await;
    assert_eq!(f.count_sends(), 1);
    assert!(f.actor.unfinished_run().is_none());
    let f = f.reopen().await;
    assert!(f
        .actor
        .session
        .operations()
        .run
        .as_ref()
        .unwrap()
        .step_spend_question()
        .is_none());
}

async fn holds_unanswered_phase(name: &str, phase: StepSpendPhase) {
    let mut f = cold_wait(name, Some(phase), vec![allow()]).await;
    // An Allow without a hold would incorrectly clear the pause if we rebuilt the lookup.
    let before = f.executor.budget.requests.lock().unwrap().len();
    poll(&mut f).await;
    assert_eq!(f.executor.budget.requests.lock().unwrap().len(), before);
    assert_eq!(f.count_sends(), 0);
    assert_eq!(
        f.actor.unfinished_run().unwrap().paused,
        Some(PauseReason::SpendCheck)
    );
    let mut f = f.reopen().await;
    f.tick(START + 60_000).await;
    assert!(f.actor.unfinished_run().is_none());
    assert_eq!(f.count_sends(), 0);
}

#[tokio::test]
async fn spend_check_saved_extension_is_not_approved_by_a_rebuilt_lookup() {
    holds_unanswered_phase("saved-extension", StepSpendPhase::Extension).await;
}

#[tokio::test]
async fn spend_check_saved_placement_is_not_approved_by_a_rebuilt_lookup() {
    holds_unanswered_phase("saved-placement", StepSpendPhase::Placement).await;
}

#[tokio::test]
async fn spend_check_saved_extension_can_continue_after_confirmed_removal() {
    let mut f = cold_wait(
        "removed-with-extension",
        Some(StepSpendPhase::Extension),
        vec![BudgetReply::Removed],
    )
    .await;
    f.executor.budget.removed.store(true, Ordering::SeqCst);
    poll(&mut f).await;
    assert_eq!(f.count_sends(), 1);
    assert!(f.actor.unfinished_run().is_none());
}

#[tokio::test]
async fn spend_check_refusal_on_cold_wake_does_not_send_to_the_model() {
    for (name, phase) in [
        ("refuse-check", None),
        ("refuse-saved-lookup", Some(StepSpendPhase::Lookup)),
    ] {
        let mut f = cold_wait(
            name,
            phase,
            vec![BudgetReply::answer(Verdict::Refuse { limit: limit(20) })],
        )
        .await;
        poll(&mut f).await;
        assert_eq!(f.count_sends(), 0);
        let (_, pause) = f.actor.session.newest_pause(RUN).await.unwrap().unwrap();
        assert_eq!(pause.reason, PauseReason::SpendLimit);
        assert_eq!(pause.ts_ms, Some(START));
        let f = f.reopen().await;
        assert_eq!(
            f.actor.unfinished_run().unwrap().paused,
            Some(PauseReason::SpendLimit)
        );
        assert_eq!(f.count_sends(), 0);
    }
}

#[tokio::test]
async fn spend_check_stop_clears_the_pause_after_cold_open() {
    for (name, phase) in [
        ("stop-check", None),
        ("stop-saved-extension", Some(StepSpendPhase::Extension)),
    ] {
        let mut f = cold_wait(name, phase, vec![]).await;
        assert_eq!(
            f.actor.cancel(&RunId(RUN.into()), RunCancelAt::Now).await,
            CancelOutcome::Ack
        );
        f.actor.run_current_to_end().await;
        let mut f = f.reopen().await;
        assert_eq!(f.actor.spend_deadline(), None);
        assert!(f.actor.unfinished_run().is_none());
        let run = f.actor.session.operations().run.as_ref().unwrap();
        assert_eq!(
            run.finished,
            Some(broca_protocol::RunFinishReason::Cancelled)
        );
        assert!(run.step_spend_question().is_none());
        f.tick(START + 60_000).await;
        assert_eq!(f.count_sends(), 0);
    }
}

#[tokio::test]
async fn spend_check_interrupt_clears_the_pause_and_sends_only_the_new_turn() {
    for (name, phase) in [
        ("interrupt-check", None),
        ("interrupt-saved-placement", Some(StepSpendPhase::Placement)),
    ] {
        let mut f = cold_wait(name, phase, vec![allow()]).await;
        let next = f
            .begin("replacement", broca_protocol::Delivery::Interrupt)
            .await;
        assert!(matches!(next.await.unwrap(), SendOutcome::Pending { .. }));
        f.actor.run_current_to_end().await;
        f.actor.run_current_to_end().await;
        let mut f = f.reopen().await;
        assert_eq!(f.actor.spend_deadline(), None);
        let run = f.actor.session.operations().run.as_ref().unwrap();
        assert_eq!(run.run_id, "replacement");
        assert_eq!(
            run.finished,
            Some(broca_protocol::RunFinishReason::Completed)
        );
        f.tick(START + 60_000).await;
        assert_eq!(f.count_sends(), 1);
    }
}
