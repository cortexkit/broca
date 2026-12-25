//! A send that is sent again while the first one still waits in the queue.

use super::*;

const STEER_OR_START: How = How::Ordered(&["steer", "idle_start"]);

/// The model list is withdrawn while sends wait behind a running run. Sent again, each of them is
/// answered as the first time, and one with other words or another order is refused as another
/// send. Neither asks about the list or changes the queue: a queued send is asked about when its
/// turn comes.
#[tokio::test]
async fn a_send_that_still_waits_is_answered_from_the_queue_under_a_withdrawn_list() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::retries::a_send_that_still_waits_is_answered_from_the_queue_under_a_withdrawn_list",
    ) {
        return;
    }
    let _list = install_catalog(list(Some(A), 1111));
    let computer = Computer::new("retry-queued").await;
    let mut model = Model::start().await;
    let (broca, lists) = start(&computer, &model.url, verified(A)).await;
    let running = ask(&broca, "running", "hello", QUEUE).await;
    assert!(is_active(&running, "running"), "{running:?}");
    let answer = model.next().await.answering().await;

    let waiting = [("plain", QUEUE), ("ordered", IDLE_START)];
    let mut receipts = Vec::new();
    for (id, how) in waiting {
        let accepted = ask(&broca, id, id, how).await;
        assert!(is_pending(&accepted), "{id}: {accepted:?}");
        receipts.push(format!("{accepted:?}"));
    }

    turn(&broca.trust, Some(withdrawn()));
    let checks = broca.trust.count_checks();
    let before = log(&broca).await;
    for ((id, how), receipt) in waiting.into_iter().zip(&receipts) {
        let again = ask(&broca, id, id, how).await;
        assert_eq!(&format!("{again:?}"), receipt, "{id}");
        let changed = ask(&broca, id, "other words", how).await;
        assert!(
            matches!(changed, Err(ServeError::SendIdReuse { .. })),
            "{id}: {changed:?}"
        );
    }
    for (id, how) in [
        ("plain", IDLE_START),
        ("plain", INTERRUPT),
        ("ordered", QUEUE),
        ("ordered", STEER_OR_START),
    ] {
        let reordered = ask(&broca, id, id, how).await;
        assert!(
            matches!(&reordered, Err(ServeError::SendIdReuse { differing }) if differing == "delivery"),
            "{id}, {how:?}: {reordered:?}"
        );
    }
    assert_eq!(log(&broca).await, before);
    assert_eq!(checks.load(Ordering::SeqCst), 0);

    turn(&broca.trust, Some(verified(A)));
    answer.finish().await;
    assert_eq!(broca.ended("running").await["state"], "completed");
    for (id, _) in waiting {
        let request = model.next().await;
        assert_eq!(request.texts().last(), Some(&id));
        request.answering().await.finish().await;
        assert_eq!(broca.ended(id).await["state"], "completed");
    }
    assert!(checks.load(Ordering::SeqCst) > 0);
    model.assert_no_request();
    assert_eq!(lists.reads(), 0);
    broca.stop().await;
}

/// Under a current list an interrupt is in the queue before the running run is told to stop, and
/// the send that a withdrawn list refused before is accepted the same way.
#[tokio::test]
async fn a_refused_interrupt_leaves_the_run_and_an_accepted_one_is_queued_before_it_ends() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::retries::a_refused_interrupt_leaves_the_run_and_an_accepted_one_is_queued_before_it_ends",
    ) {
        return;
    }
    let _list = install_catalog(list(Some(A), 1111));
    let computer = Computer::new("retry-interrupt").await;
    let mut model = Model::start().await;
    let (broca, _lists) = start(&computer, &model.url, verified(A)).await;
    assert!(is_active(
        &ask(&broca, "running", "hello", QUEUE).await,
        "running"
    ));
    let _open = model.next().await.answering().await;

    turn(&broca.trust, Some(withdrawn()));
    let before = log(&broca).await;
    let answer = refused(ask(&broca, "stop", "stop", INTERRUPT).await);
    assert_eq!(answer, json!({"code": "catalog_withdrawn", "detail": {}}));
    assert_eq!(log(&broca).await, before);
    broca.status_in("running", &["active"]).await;

    turn(&broca.trust, Some(verified(A)));
    let accepted = ask(&broca, "stop", "stop", INTERRUPT).await;
    assert!(is_pending(&accepted), "{accepted:?}");
    broca.status_in("running", &["cancelled"]).await;
    let records = broca.records().await;
    let at = |found: fn(&Record) -> bool| records.iter().position(found).unwrap();
    let queued =
        at(|record| matches!(record, Record::QueuedSend(send) if send.submission_id == "sub-stop"));
    let ended = at(|record| matches!(record, Record::RunEnd(end) if end.run_id == "running"));
    assert!(queued < ended);
    model.next().await.answering().await.finish().await;
    assert_eq!(broca.ended("stop").await["state"], "completed");
    broca.stop().await;
}
