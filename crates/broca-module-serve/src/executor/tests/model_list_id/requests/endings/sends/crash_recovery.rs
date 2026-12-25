use super::*;

fn saved_trust(computer: &Computer) -> Value {
    let path = computer.root.join("trust/catalog-trust-state.json");
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}

fn legacy(trust: &TestTrust) {
    trust.answer_legacy();
    trust.forget_permission();
}

// Drain the in-process session actors before reopening the fixture. Do not shut down the
// trust reader: a crashed process never gets to clear its marker or flush a withdrawal.
async fn crash(broca: Broca) {
    assert!(broca.registry.stop_and_seal().await);
    drop(broca);
}

async fn refuses_live_and_offline(broca: &Broca, model: &mut Model) {
    legacy(&broca.trust);
    // Reopening acquires a new writer. Take the baseline after its own record is written.
    broca.registry.actor_for(&session()).await.unwrap();
    let before = broca.records().await;
    let expected = json!({
        "code": "catalog_withdrawn",
        "detail": {"cause": "trust_record_unreadable"},
    });
    assert_eq!(refused(ask(broca, "free", "live", QUEUE).await), expected);
    turn(&broca.trust, None);
    assert_eq!(
        refused(ask(broca, "free", "offline", QUEUE).await),
        expected
    );
    assert_eq!(broca.records().await, before);
    model.assert_no_request();
}

#[tokio::test]
async fn a_crash_after_refusing_an_unsaved_withdrawal_blocks_legacy_across_clean_restarts() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::crash_recovery::a_crash_after_refusing_an_unsaved_withdrawal_blocks_legacy_across_clean_restarts",
    ) {
        return;
    }
    let _list = install_catalog(list(None, 1111));
    let computer = Computer::new("legacy-crash-recovery").await;
    let mut model = Model::start().await;
    let current = record(CatalogTrustState::Verified, A, 0);

    let (broca, _) = start(&computer, &model.url, current.clone()).await;
    legacy(&broca.trust);
    assert!(is_active(
        &ask(&broca, "legacy", "hello", QUEUE).await,
        "legacy"
    ));
    assert_eq!(
        final_check::runs_to_its_end(&broca, &mut model, "legacy").await,
        1111
    );
    broca.trust.saved().await;
    let before = broca.records().await;
    let state = saved_trust(&computer);
    assert_eq!(state["legacy_confirmed"], true);
    assert_eq!(state["ever_observed"], false);
    assert_eq!(state["process_open"], true);
    assert_eq!(state["verification_required"], false);

    broca.trust.before_save(|kind| match kind {
        TestTrustSave::Withdrawal => {
            Err(std::io::Error::other("injected withdrawal write failure"))
        }
        _ => Ok(()),
    });
    let writes = broca.trust.writes();
    broca.trust.hold_clock();
    reread(&broca.trust, withdrawn());
    let mut withdrawal = Box::pin(ask(&broca, "free", "refuse before the crash", QUEUE));
    tokio::select! {
        biased;
        answer = &mut withdrawal => panic!("the send answered before its save budget: {answer:?}"),
        () = broca_test_support::wait_until("the failed withdrawal write", || async {
            (broca.trust.writes() > writes)
                .then_some(())
                .ok_or("no withdrawal write yet".into())
        }) => {},
    }
    assert!(
        futures::poll!(withdrawal.as_mut()).is_pending(),
        "the send answered before its save budget"
    );
    broca.trust.advance_past_save_budget();
    let withdrawal = broca_test_support::wait_for(
        "the send refused at its save budget",
        withdrawal,
        String::new,
    )
    .await;
    let wire = admission_refusal(withdrawal.as_ref().unwrap_err()).unwrap();
    capture_sample("withdrawn-new-send", &serde_json::to_value(wire).unwrap());
    assert_eq!(
        refused(withdrawal),
        json!({"code": "catalog_withdrawn", "detail": {}})
    );
    assert_eq!(
        saved_trust(&computer),
        state,
        "the withdrawal must not be durable"
    );
    assert_eq!(broca.records().await, before);
    model.assert_no_request();
    broca.trust.release_clock();
    crash(broca).await;

    for _ in 0..2 {
        let (broca, lists) = start(&computer, &model.url, current.clone()).await;
        refuses_live_and_offline(&broca, &mut model).await;
        assert_eq!(lists.reads(), 0);
        broca.stop().await;
        let state = saved_trust(&computer);
        assert_eq!(state["verification_required"], true);
        assert_eq!(state["process_open"], false);
    }

    let (broca, lists) = start(&computer, &model.url, current.clone()).await;
    broca.trust.follow_installed_list();
    assert!(is_active(
        &ask(&broca, "restored", "verified", QUEUE).await,
        "restored"
    ));
    assert_eq!(
        final_check::runs_to_its_end(&broca, &mut model, "restored").await,
        1111
    );
    broca.trust.saved().await;
    assert_eq!(lists.reads(), 0);
    let recovered = saved_trust(&computer);
    assert_eq!(recovered["verification_required"], false);
    assert_eq!(recovered["process_open"], true);
    crash(broca).await;

    let (broca, lists) = start(&computer, &model.url, current).await;
    refuses_live_and_offline(&broca, &mut model).await;
    assert_eq!(lists.reads(), 0);
    broca.stop().await;
    assert_eq!(saved_trust(&computer)["verification_required"], true);
}
