use super::*;

#[tokio::test]
async fn key_search_does_not_replace_the_linked_payers_own_limit_check() {
    if !run_catalog_drift_child_with(
        "linked_payer_integration::exact::key_search::key_search_does_not_replace_the_linked_payers_own_limit_check",
        |child| {
            child.env("BROCA_TEST_HOOKS_BILLING_OWNER_V1", "1");
            child.env("BROCA_TEST_HOOKS_SPEND_WAIT_V1", "1");
            child.env("BROCA_TEST_HOOKS_KEY_SEARCH_V1", "1");
        },
    ) {
        return;
    }
    assert!(broca_session_loop::key_search::searches_another_key_at_a_limit());
    assert!(broca_module::billing_owner::bills_linked_chats());
    let _catalog = install_queued_ultrafast_catalog();
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        let fixture = PaidRun::new("linked-own-limit", cipher, vec![]).await;
        fixture.budget.refuse_steps.store(true, Ordering::SeqCst);
        fixture
            .budget
            .own_sign_in_limit
            .store(true, Ordering::SeqCst);
        fixture.routing.other_keys.store(true, Ordering::SeqCst);
        let (mut serve, _) = fixture.open().await;
        let run = PaidRun::send(&mut serve).await;
        let question = pause(&mut serve, &run, broca_protocol::PauseReason::SpendLimit).await;
        assert_eq!(question.step_id(), 2);
        assert_eq!(fixture.model_calls(), 1);
        let paid = fixture.budget.verdicts();
        assert_eq!(
            paid.len(),
            2,
            "one placement, then the existing fenced step question"
        );
        assert_eq!(paid[1].credential_id.as_deref(), Some(OPENAI_ALIAS_KEY));
        assert_paid_to_parent(&paid[1]);
        assert_eq!(
            fixture.routing.requests.lock().unwrap().len(),
            1,
            "only the original admission"
        );
        let records = serve.records().await;
        assert!(records.iter().any(|record| matches!(record,
            Record::RunStart(start) if start.run_choices.as_ref().is_some_and(|choices| choices["record"]["prepaid_continue"] == true))));
        assert!(!records
            .iter()
            .any(|record| matches!(record, Record::KeySearch(_))));
        serve.call("run.cancel", json!({"run_id": run})).await;
        fixture
            .release(&run, question.terms().hold_id().unwrap())
            .await;
        serve.close().await;
        fixture.budget.finish().await;
    }
}
