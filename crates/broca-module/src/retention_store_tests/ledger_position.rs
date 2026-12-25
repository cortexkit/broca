use super::*;
use crate::closed_view_load;

#[tokio::test]
async fn a_pause_anchors_seconds_when_the_run_end_has_no_timestamp() {
    let rig = Rig::new("deadline-after-pause", Duration::from_secs(600)).await;
    let key = rig.key("paused-and-ended");
    let Record::RunEnd(mut end) = store_end("r1", ENDED_MS) else {
        unreachable!("store_end builds a RunEnd");
    };
    end.ts_ms = None;
    rig.seed(
        &key,
        &[
            store_start("r1", Some(SECONDS), STARTED_MS),
            store_paused("r1", ENDED_MS),
            Record::RunEnd(end),
            store_billed("r1"),
        ],
        false,
    )
    .await;

    // The run has finished, but its pause still provides the last retention event's time.
    let read = rig
        .runtime
        .expiry_with_position(&key, None, DEADLINE_MS - 1, false, Some(&rig.service), None)
        .await
        .unwrap();
    assert_eq!(read.deadline, None, "the pause keeps the session alive");
    let at = read
        .unexpired_position
        .expect("the ledger proves it is live");
    assert_eq!(
        rig.service.kept_deadline(&addr(&key).0, &at),
        Some(Some(DEADLINE_MS))
    );
}

#[tokio::test]
async fn an_expiry_check_keeps_only_the_deadline_of_the_position_it_read() {
    let _capacity_test = closed_view_load::CAPACITY_TEST.lock().await;
    let rig = Rig::new("deadline-overtaken", Duration::from_secs(600)).await;
    let key = rig.key("appended-while-checking");
    let class = StorageClass::Ephemeral;
    let address = addr(&key);
    let mut writer = Session::create(
        rig.runtime.backend(class),
        address.clone(),
        triple(&key),
        &deployment(),
        false,
    )
    .await
    .unwrap();
    writer
        .append(
            &[
                store_start("r1", Some(SECONDS), STARTED_MS),
                store_end("r1", ENDED_MS),
                store_billed("r1"),
            ],
            true,
        )
        .await
        .unwrap();
    let before = writer.position();
    let mut slots = Vec::new();
    for _ in 0..closed_view_load::MAX_BUILDS {
        slots.push(closed_view_load::acquire("test", "test").await);
    }
    let check = |now_ms| {
        rig.runtime
            .expiry_with_position(&key, None, now_ms, false, Some(&rig.service), None)
    };
    let mut old_read = std::pin::pin!(check(DEADLINE_MS - 1));
    // The local position probe completes in the first poll, but the ledger must wait for a slot.
    assert!(futures::poll!(&mut old_read).is_pending());

    let later_ms = ENDED_MS + 10_000;
    writer
        .append(
            &[
                store_start("r2", Some(SECONDS), ENDED_MS),
                store_end("r2", later_ms),
                store_billed("r2"),
            ],
            true,
        )
        .await
        .unwrap();
    writer.close().await.unwrap();
    let after = Session::stored_position(&rig.runtime.backend(class), &address, &deployment())
        .await
        .unwrap()
        .unwrap();
    assert_eq!((after.version, after.log), (before.version, before.log));
    assert!(after.len > before.len);
    drop(slots);

    let reply = old_read.await.unwrap();
    assert_eq!(reply.unexpired_position, Some(before));
    assert_eq!(
        rig.service.kept_deadline(&address.0, &before),
        Some(Some(DEADLINE_MS))
    );
    assert_eq!(
        check(DEADLINE_MS).await.unwrap().unexpired_position,
        Some(after)
    );
    assert_eq!(
        rig.service.kept_deadline(&address.0, &after),
        Some(Some(later_ms + SECONDS * 1_000))
    );
}
