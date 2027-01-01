use super::*;

const FAILED: &str = "The run could not write its error.";

async fn disputed_pause(label: &str) -> (Fixture, Cards) {
    let mut fixture = Fixture::new(label, Lane::Continuation, pending()).await;
    let cards = Cards::install(&fixture, true).await;
    fixture.start().await;
    assert!(crate::spend_card::current(&fixture.actor.session, RUN)
        .await
        .is_some());
    let run_id = RunId(RUN.into());
    fixture
        .actor
        .budget_for(&run_id, StoreRunMode::RecheckSpendLimit)
        .await
        .unwrap()
        .dispute_placement();
    assert!(fixture.actor.budget_disputed(&run_id));
    (fixture, cards)
}

async fn assert_spending_card_untouched(fixture: &Fixture, mut cards: Cards) {
    let run = fixture.actor.session.operations().run.as_ref().unwrap();
    assert_eq!(run.finished, Some(RunFinishReason::Error));
    let error = run.end_error.as_ref().unwrap();
    assert_eq!(error["provider_code"], "runner_error");
    assert!(error.get("cause").is_none());
    assert_eq!(hooks(fixture), 0);
    assert!(fixture.executor.budget.released.lock().unwrap().is_empty());
    cards.check_empty().await;
}

#[tokio::test]
async fn spending_dispute_direct_end_does_not_withdraw_the_previous_card() {
    let (mut fixture, cards) = disputed_pause("disputed-direct-end").await;
    let run_id = RunId(RUN.into());
    // The fallback end only records runner_error. The budget still knows that the old approval
    // may be in use, even though the end does not say why spending was disputed.
    fixture.actor.end_failed_run(&run_id, FAILED.into()).await;
    fixture.actor.release_finished_budget(&run_id).await;
    assert_spending_card_untouched(&fixture, cards).await;
}

#[tokio::test]
async fn spending_dispute_writer_end_does_not_withdraw_the_previous_card() {
    let (mut fixture, cards) = disputed_pause("disputed-writer-end").await;
    let mut end = end();
    end.reason = RunFinishReason::Error;
    end.interrupt_reason = None;
    end.error = Some(
        json!({
            "provider_code": "runner_error",
            "class": "permanent",
            "message": FAILED,
        })
        .into(),
    );
    *fixture.executor.terminal_script.lock().unwrap() = Some(Script {
        mode: StoreRunMode::RecheckSpendLimit,
        records: vec![Record::RunEnd(end)],
    });
    fixture.tick(RESET).await;
    assert_spending_card_untouched(&fixture, cards).await;
}
