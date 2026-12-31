use super::*;
use broca_session_store::backend::before_next_log_sync_for_test;
use broca_session_store::session::StoredLedger;

fn store_root(side: &Side) -> std::path::PathBuf {
    let runtime = side.registry.store_runtime().unwrap();
    runtime
        .class_of(&side.key)
        .unwrap()
        .unwrap()
        .store_root(&side.dir)
}

async fn saved_seq_and_confirmation(side: &Side) -> (u64, u64) {
    let runtime = side.registry.store_runtime().unwrap();
    let class = runtime.class_of(&side.key).unwrap().unwrap();
    let ledger = StoredLedger::open_replayed(
        runtime.backend(class),
        SessionAddr(broca_core::session_addr(&side.key)),
        &crate::store_open::triple(&side.key),
        runtime.deployment(),
    )
    .await
    .unwrap()
    .unwrap();
    let view = runtime.current_view(&side.key).await.unwrap().unwrap();
    let records = view.records_from(0).await.unwrap();
    let seq = records
        .iter()
        .find_map(|(seq, record)| matches!(record, Record::HarnessHeldResult(_)).then_some(*seq))
        .expect("the read-only replay can see the saved record's bytes");
    (seq, ledger.confirmed_through())
}

#[tokio::test]
async fn crash_wake_record_sync_failure_pins_the_picture_until_writer_confirmation() {
    let initial = sequential_chat().await;
    let sleeping = initial.restarted().await;
    let side = &sleeping.side;
    seed(side, &[synthetic_session_hold(true)]).await;
    let offer = picture_feed(&sleeping, false).await;
    let competing = offer.feed.entries.lock().unwrap().pop().unwrap();
    let live = Live::of(side).await;
    assert!(side.registry.open_handle(&side.key).is_some());

    let dir = side.dir.clone();
    before_next_log_sync_for_test(store_root(side), move || {
        assert_eq!(
            media_object_count(&dir),
            1,
            "the object precedes the WAL barrier"
        );
        Err(std::io::Error::other(
            "synthetic saved picture WAL sync failure",
        ))
    });
    offer.tick().await;
    assert_eq!(offer.acks(), 0);
    assert_receipts(&offer, &[None]);
    drop(live);
    let saved = assert_pending(&sleeping).await;
    let (seq, confirmed) = saved_seq_and_confirmation(side).await;
    assert!(
        confirmed < seq,
        "readable bytes are not a successful barrier"
    );
    assert_eq!(sleeping.hook().count(), 1);
    assert!(side.executor.provider.inner.calls().is_empty());

    let reopened = sleeping.restarted().await;
    let side = &reopened.side;
    assert!(side.registry.open_handle(&side.key).is_none());
    assert_eq!(assert_pending(&reopened).await.as_ref(), saved.as_ref());
    assert_eq!(saved_seq_and_confirmation(side).await, (seq, confirmed));
    let replay = Intake::with_feed(
        side,
        reopened.registration("held").call_key,
        offer.store.clone(),
        offer.feed.clone(),
    );
    // The intake must get a writer's confirmation; if the writer cannot reopen and sync, even
    // the original event, whose bytes were read back, cannot get a receipt or acknowledgement.
    before_next_log_sync_for_test(store_root(side), || {
        Err(std::io::Error::other(
            "synthetic confirmation open sync failure",
        ))
    });
    replay.tick().await;
    assert_eq!(replay.acks(), 0);
    assert_receipts(&replay, &[None]);
    assert!(saved_seq_and_confirmation(side).await.1 < seq);
    assert_eq!(reopened.hook().count(), 1);

    replay.feed.entries.lock().unwrap().push(competing);
    replay.refuse_acks(true);
    assert!(replay.try_tick().await.is_err());
    assert_eq!(replay.acks(), 0);
    assert_receipts(
        &replay,
        &[Some(Disposition::Delivered), Some(Disposition::NoOp)],
    );
    replay.refuse_acks(false);
    replay.tick().await;
    assert_eq!(replay.acks(), 1);
    assert_receipts(&replay, &[None, None]);
    assert_eq!(assert_pending(&reopened).await.as_ref(), saved.as_ref());
    assert_eq!(reopened.hook().count(), 1);
    assert!(side.executor.provider.inner.calls().is_empty());

    let waking = reopened.restarted().await;
    let side = &waking.side;
    seed(side, &[synthetic_session_hold(false)]).await;
    side.registry.enable_restart_resumes();
    side.registry.actor_for(&side.key).await.unwrap();
    let reply = assert_published(&waking, false).await;
    assert_eq!(reply.result, saved.result);
    assert_eq!(reply.media, saved.media);
    assert_eq!(side.executor.provider.inner.calls().len(), 1);
    assert!(side.registry.stop_and_seal().await);
    assert!(reopened.side.registry.stop_and_seal().await);
    let _ = sleeping.side.registry.stop_and_seal().await;
    assert!(initial.side.registry.stop_and_seal().await);
}
