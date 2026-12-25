use super::*;
use std::sync::atomic::AtomicBool;

#[tokio::test]
async fn a_due_turn_ends_undelivered_while_the_withdrawal_write_is_stalled() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::withdrawal_wait::a_due_turn_ends_undelivered_while_the_withdrawal_write_is_stalled",
    ) {
        return;
    }
    let _list = install_catalog(list(Some(A), 1111));
    let computer = Computer::new("withdrawal-write-stalled-due").await;
    let mut model = Model::start().await;
    let (broca, lists) = start(&computer, &model.url, verified(A)).await;
    let answer = due_turns::behind_a_run(&broca, &mut model).await;
    let (staged, release) = hold_withdrawal(&broca.trust);
    broca.trust.hold_clock();
    reread(&broca.trust, withdrawn());
    due_turns::end_r1(&broca, answer).await;
    broca_test_support::wait_for(
        "the stalled withdrawal write",
        staged.notified(),
        String::new,
    )
    .await;
    assert_eq!(
        due_turns::send_status(&broca, "due").await["state"],
        "pending",
        "the due turn ended before its save budget"
    );
    broca.trust.advance_past_save_budget();
    broca_test_support::wait_for(
        "the due turn to end at its save budget",
        due_turns::undelivered(&broca, &mut model, None),
        String::new,
    )
    .await;
    assert_eq!(lists.reads(), 0);
    broca.trust.release_clock();
    release.send(()).unwrap();
    broca.trust.before_save(|_| Ok(()));
    broca.stop().await;
}

#[tokio::test]
async fn a_failed_withdrawal_write_refuses_a_send_and_keeps_retrying() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::withdrawal_wait::a_failed_withdrawal_write_refuses_a_send_and_keeps_retrying",
    ) {
        return;
    }
    let _list = install_catalog(list(Some(A), 1111));
    let computer = Computer::new("withdrawal-write-failed-send").await;
    let mut model = Model::start().await;
    let (broca, lists) = start(&computer, &model.url, verified(A)).await;
    broca.start_run("r1", "hello").await;
    final_check::runs_to_its_end(&broca, &mut model, "r1").await;
    broca_test_support::wait_for("initial verified save", broca.trust.saved(), String::new).await;
    let before = broca.records().await;
    broca.trust.hold_clock();
    let fail = Arc::new(AtomicBool::new(true));
    broca.trust.before_save({
        let fail = fail.clone();
        move |kind| {
            if kind == TestTrustSave::Withdrawal && fail.load(Ordering::SeqCst) {
                Err(std::io::Error::other("injected withdrawal write failure"))
            } else {
                Ok(())
            }
        }
    });
    let writes = broca.trust.writes();
    reread(&broca.trust, withdrawn());
    let mut sent = Box::pin(ask(&broca, "free", "nothing", QUEUE));
    tokio::select! {
        biased;
        answer = &mut sent => panic!("the send answered before its save budget: {answer:?}"),
        () = broca_test_support::wait_until("the withdrawal write to fail and retry", || async {
            (broca.trust.writes() > writes + 1)
                .then_some(())
                .ok_or("no retry yet".into())
        }) => {},
    }
    assert!(
        futures::poll!(sent.as_mut()).is_pending(),
        "the send answered before its save budget"
    );
    broca.trust.advance_past_save_budget();
    let answer =
        broca_test_support::wait_for("the send's refusal at its save budget", sent, String::new)
            .await;
    assert_eq!(
        refused(answer),
        json!({"code": "catalog_withdrawn", "detail": {}})
    );
    let tried = broca.trust.writes();
    assert!(
        tried > writes + 1,
        "the failure was not retried during the wait"
    );
    broca_test_support::wait_until("a retry after the caller was refused", || async {
        (broca.trust.writes() > tried)
            .then_some(())
            .ok_or("no retry".into())
    })
    .await;
    assert_eq!(broca.records().await, before);
    assert_eq!(lists.reads(), 0);
    model.assert_no_request();
    fail.store(false, Ordering::SeqCst);
    broca_test_support::wait_for("withdrawal to reach disk", broca.trust.saved(), String::new)
        .await;
    broca.trust.release_clock();
    reread(&broca.trust, verified(A));
    assert!(is_active(
        &ask(&broca, "free", "new content", QUEUE).await,
        "free"
    ));
    final_check::runs_to_its_end(&broca, &mut model, "free").await;
    broca.stop().await;
}

#[tokio::test]
async fn a_send_waiting_on_a_stalled_withdrawal_can_only_use_durable_verified_b() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::withdrawal_wait::a_send_waiting_on_a_stalled_withdrawal_can_only_use_durable_verified_b",
    ) {
        return;
    }
    for in_time in [false, true] {
        let _list = install_catalog(list(Some(A), 1111));
        let computer = Computer::new(&format!("withdrawal-write-stalled-send-{in_time}")).await;
        let mut model = Model::start().await;
        let (broca, lists) = start(&computer, &model.url, verified(A)).await;
        broca.start_run("r1", "hello").await;
        final_check::runs_to_its_end(&broca, &mut model, "r1").await;
        broca_test_support::wait_for("initial verified save", broca.trust.saved(), String::new)
            .await;
        let before = broca.records().await;

        broca.trust.hold_clock();
        let (hold_withdrawal, withdrawn_staged, release_withdrawal) = hold_write();
        let (hold_b, b_staged, release_b) = hold_write();
        broca.trust.before_save(move |kind| match kind {
            TestTrustSave::Withdrawal => hold_withdrawal(),
            TestTrustSave::Verified => hold_b(),
            _ => Ok(()),
        });
        reread(&broca.trust, withdrawn());
        let mut sent = Box::pin(ask(&broca, "free", "wait for B", QUEUE));
        tokio::select! {
            biased;
            result = &mut sent => panic!("the withdrawal write did not stall: {result:?}"),
            () = broca_test_support::wait_for("the withdrawal to be staged", withdrawn_staged.notified(), String::new) => {},
        }
        assert!(
            futures::poll!(sent.as_mut()).is_pending(),
            "the send answered while the withdrawal write was held"
        );
        let _b = install_catalog(list(Some(B), 2222));
        reread(&broca.trust, verified(B));
        tokio::select! {
            biased;
            result = &mut sent => panic!("the verified B write did not stall: {result:?}"),
            () = broca_test_support::wait_for("verified B to be staged", b_staged.notified(), String::new) => {},
        }
        assert!(
            futures::poll!(sent.as_mut()).is_pending(),
            "the send answered before verified B was saved"
        );
        assert_eq!(broca.records().await, before);
        model.assert_no_request();

        if in_time {
            // The clock has stood still since before the send, so B is saved within budget.
            release_b.send(()).unwrap();
            let result = broca_test_support::wait_for(
                "the send admitted under saved B",
                &mut sent,
                String::new,
            )
            .await;
            assert!(is_active(&result, "free"), "{result:?}");
        } else {
            broca.trust.advance_past_save_budget();
            let result = broca_test_support::wait_for(
                "the send refused at its save budget",
                &mut sent,
                String::new,
            )
            .await;
            assert_eq!(
                refused(result),
                json!({"code": "catalog_withdrawn", "detail": {}})
            );
            assert_eq!(broca.records().await, before);
            model.assert_no_request();
            release_b.send(()).unwrap();
            broca_test_support::wait_for(
                "verified B to reach disk",
                broca.trust.saved(),
                String::new,
            )
            .await;
            assert!(is_active(
                &ask(&broca, "free", "new content", QUEUE).await,
                "free"
            ));
        }
        broca.trust.release_clock();
        drop(sent);
        assert_eq!(
            final_check::runs_to_its_end(&broca, &mut model, "free").await,
            2222
        );
        assert_eq!(
            journal(&broca.records().await, "free").trust_id.as_deref(),
            Some(B)
        );
        assert_eq!(lists.reads(), 0);
        release_withdrawal.send(()).unwrap();
        broca.trust.before_save(|_| Ok(()));
        broca.stop().await;
    }
}
