use super::*;
use std::sync::atomic::AtomicBool;

const SEND_DEADLINE_WITH_ACTOR_OVERHEAD: Duration = Duration::from_millis(3_500);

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
    reread(&broca.trust, withdrawn());
    tokio::time::timeout(SEND_DEADLINE_WITH_ACTOR_OVERHEAD, async {
        due_turns::end_r1(&broca, answer).await;
        staged.notified().await;
        due_turns::undelivered(&broca, &mut model, None).await;
    })
    .await
    .unwrap();
    assert_eq!(lists.reads(), 0);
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
    let answer = tokio::time::timeout(
        SEND_DEADLINE_WITH_ACTOR_OVERHEAD,
        ask(&broca, "free", "nothing", QUEUE),
    )
    .await
    .unwrap();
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

        let (hold_withdrawal, withdrawn_staged, release_withdrawal) = hold_write();
        let (hold_b, b_staged, release_b) = hold_write();
        broca.trust.before_save(move |kind| match kind {
            TestTrustSave::Withdrawal => hold_withdrawal(),
            TestTrustSave::Verified => hold_b(),
            _ => Ok(()),
        });
        reread(&broca.trust, withdrawn());
        let deadline = tokio::time::Instant::now() + SEND_DEADLINE_WITH_ACTOR_OVERHEAD;
        let mut sent = Box::pin(ask(&broca, "free", "wait for B", QUEUE));
        tokio::select! {
            () = withdrawn_staged.notified() => {},
            result = &mut sent => panic!("the withdrawal write did not stall: {result:?}"),
            () = tokio::time::sleep_until(deadline) => panic!("the withdrawal was not staged"),
        }
        let _b = install_catalog(list(Some(B), 2222));
        reread(&broca.trust, verified(B));
        tokio::select! {
            () = b_staged.notified() => {},
            result = &mut sent => panic!("the verified B write did not stall: {result:?}"),
            () = tokio::time::sleep_until(deadline) => panic!("verified B was not staged"),
        }
        assert_eq!(broca.records().await, before);
        model.assert_no_request();

        if in_time {
            release_b.send(()).unwrap();
            let result = tokio::time::timeout_at(deadline, &mut sent).await.unwrap();
            assert!(is_active(&result, "free"), "{result:?}");
        } else {
            let result = tokio::time::timeout_at(deadline, &mut sent).await.unwrap();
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
