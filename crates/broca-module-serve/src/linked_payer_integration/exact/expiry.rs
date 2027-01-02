use super::*;

#[tokio::test]
async fn linked_spend_check_timer_confirms_the_payer_before_ending_an_expired_pause() {
    if !run_catalog_drift_child_with(
        "linked_payer_integration::exact::expiry::linked_spend_check_timer_confirms_the_payer_before_ending_an_expired_pause",
        |child| {
            child.env("BROCA_TEST_HOOKS_BILLING_OWNER_V1", "1");
            child.env("BROCA_TEST_HOOKS_SPEND_WAIT_V1", "1");
        },
    ) {
        return;
    }
    assert!(broca_module::billing_owner::bills_linked_chats());
    let _catalog = install_queued_ultrafast_catalog();
    for changed in [false, true] {
        let fixture = PaidRun::new("linked-payer-at-spend-deadline", Cipher::None, vec![1]).await;
        let (mut serve, clock) = fixture.open().await;
        let run = PaidRun::send(&mut serve).await;
        let saved = pause(&mut serve, &run, broca_protocol::PauseReason::SpendCheck).await;
        assert_eq!(saved.step_id(), 1);
        assert_eq!(fixture.budget.verdicts().len(), 1);
        let before = fixture.service.seen.load(Ordering::SeqCst);
        if changed {
            let mut stamp = fixture.service.stamp.lock().unwrap();
            stamp.scope_epoch += 1;
            stamp.project_id = Some("changed-while-paused".into());
        }
        // Jump directly to expiry, so an earlier timer wake cannot confirm the payer for us.
        fixture.set_time(saved.started_at_ms() - fixture.now + 60_000);
        clock.refresh().unwrap();

        let result = tier_reply(&ended(&mut serve, &run).await);
        assert_eq!(
            result["result"]["error"]["provider_code"],
            if changed {
                "billing_owner_changed"
            } else {
                "spend_check_unavailable"
            },
            "{result}"
        );
        assert!(fixture.service.seen.load(Ordering::SeqCst) > before);
        assert_eq!(
            fixture.budget.verdicts().len(),
            1,
            "expiry cannot send another debit"
        );
        assert_eq!(fixture.model_calls(), 0);
        serve.close().await;
        fixture.budget.finish_without_known_hold().await;
    }
}
