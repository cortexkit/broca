use super::*;

#[tokio::test]
async fn hold_notices_reach_both_senders_for_distinct_and_shared_keys() {
    let rig = Rig::new();
    let mut session = rig.create().await;
    let sink = rig.observe(&mut session).await;
    let sends = [
        ("sub-a", "occipital", "occipital-key"),
        ("sub-b", "aft", "aft-key"),
        ("sub-c", "occipital", "shared-key"),
        ("sub-d", "aft", "shared-key"),
    ];
    let first = session.next_seq();
    let records = sends.map(|(id, sender, key)| send(id, Some(key), module(sender), false, false));
    session.append(&records, true).await.unwrap();
    let mut seq = first..;
    rig.expect(
        &sink,
        &sends.map(|(_, sender, key)| (sender, key, seq.next().unwrap(), "pending")),
    );

    let applied = session.next_seq();
    session.append(&[hold(true, 1)], false).await.unwrap();
    assert!(session.unsynced());
    rig.expect(&sink, &[]);
    session.sync().await.unwrap();
    // Both senders of the shared key reach this sink at the same record position.
    rig.expect(
        &sink,
        &sends.map(|(_, sender, key)| (sender, key, applied, "pending")),
    );
    session.close().await.unwrap();

    let mut session = rig.load().await;
    let sink = rig.observe(&mut session).await;
    rig.expect(&sink, &[]);
    let lifted = session.next_seq();
    assert!(lifted > applied);
    session.append(&[hold(false, 2)], false).await.unwrap();
    assert!(session.unsynced());
    rig.expect(&sink, &[]);
    session.sync().await.unwrap();
    rig.expect(
        &sink,
        &sends.map(|(_, sender, key)| (sender, key, lifted, "pending")),
    );
}

#[tokio::test]
async fn wait_notices_address_only_the_first_entry_for_each_duplicate_submission() {
    let rig = Rig::new();
    let mut session = rig.create().await;
    let mut sink = rig.observe(&mut session).await;
    let addressed = "duplicate-with-module-first";
    let silent = "duplicate-with-person-first";
    let first = session.next_seq();
    session
        .append(
            &[
                send(addressed, Some("first-key"), module("aft"), true, false),
                send(
                    addressed,
                    Some("later-key"),
                    module("occipital"),
                    true,
                    false,
                ),
                send(
                    silent,
                    Some("person-key"),
                    json!({"kind":"direct"}),
                    true,
                    false,
                ),
                send(silent, Some("silent-key"), module("aft"), true, false),
            ],
            true,
        )
        .await
        .unwrap();
    rig.expect(
        &sink,
        &[
            ("aft", "first-key", first, "pending"),
            ("occipital", "later-key", first + 1, "pending"),
            ("aft", "silent-key", first + 3, "pending"),
        ],
    );

    for (reopen, reason) in [
        (false, AccountWaitReason::AccountLimit),
        (true, AccountWaitReason::AuthRequired),
    ] {
        if reopen {
            session.close().await.unwrap();
            session = rig.load().await;
            sink = rig.observe(&mut session).await;
            rig.expect(&sink, &[]);
        }
        let changed = session.next_seq();
        session
            .append(
                &[
                    account(addressed, reason, None),
                    account(silent, reason, None),
                ],
                false,
            )
            .await
            .unwrap();
        rig.expect(&sink, &[]);
        session.sync().await.unwrap();
        rig.expect(&sink, &[("aft", "first-key", changed, "pending")]);
        for id in [addressed, silent] {
            let entries: Vec<_> = session
                .operations
                .queue
                .iter()
                .filter(|pending| pending.submission_id == id)
                .map(|pending| pending.account_wait.as_ref().map(|wait| wait.reason))
                .collect();
            assert_eq!(entries, [Some(reason), None], "queue entries for {id}");
        }
    }
}

#[tokio::test]
async fn reopened_notice_keys_check_the_index_only_for_an_ambiguous_key() {
    let (id, distinct_key, sender) = IDS;
    for stored_key in [Some(id), None, Some(distinct_key)] {
        let rig = Rig::new();
        let mut session = rig.create().await;
        session
            .append(&[send(id, stored_key, module(sender), false, false)], true)
            .await
            .unwrap();
        // A lookup of a sealed record reaches the backend; an open-log lookup can stay in memory.
        session.seal(None, 100).await.unwrap();
        session.close().await.unwrap();

        let mut session = rig.load().await;
        let [pending] = session.operations.queue.as_slice() else {
            panic!("expected one queued send after reopening");
        };
        assert_eq!(pending.send_id.as_deref(), stored_key.or(Some(id)));
        assert!(!pending.ordered);
        let reads_before = rig.backend.object_reads();
        let sink = rig.observe(&mut session).await;
        let reads_after = rig.backend.object_reads();
        if stored_key == Some(distinct_key) {
            assert_eq!(reads_after, reads_before, "the folded key is unambiguous");
        } else {
            assert!(
                reads_after > reads_before,
                "the folded key matches the submission ID"
            );
        }
        rig.expect(&sink, &[]);

        let first = session.next_seq();
        session
            .append(
                &[
                    vault(id, true),
                    vault(id, false),
                    Record::SendEnded(SendEnded {
                        submission_id: id.into(),
                        reason: None,
                    }),
                ],
                false,
            )
            .await
            .unwrap();
        assert!(session.unsynced());
        rig.expect(&sink, &[]);
        session.sync().await.unwrap();
        assert!(session.operations.queue.is_empty());
        if let Some(key) = stored_key {
            rig.expect(
                &sink,
                &[
                    (sender, key, first, "pending"),
                    (sender, key, first + 1, "pending"),
                    (sender, key, first + 2, "not_delivered"),
                ],
            );
        } else {
            rig.expect(&sink, &[]);
        }
    }
}
