use super::*;
use crate::store_media::tests::{end, input, start};
use crate::store_open::replacement::tests::{
    original::copy,
    repairs::{
        settled::{hold_answer, store_run_setup},
        text, write_message,
    },
    sealed::checked_events,
    snapshot, USED_MARKER,
};
use crate::store_open::replacement::{Outcome, PrepareError, Progress};
use broca_records::floor::{self, FEATURE_FLOOR_FILENAME, ROUTING_ADMISSION_FEATURE};
use broca_session_store::backend::Version;
use broca_session_store::codec::hex;
use broca_session_store::record::{PartKind, PartRef, Placement, QueuedSend};
use broca_session_store::session::restore::{restore, Restored};
use broca_session_store::session::Carry;
use broca_session_store::setup::SetupStore;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;

fn stored_part(rig: &Rig, key: &DeploymentKey, part: &PartRef) -> PathBuf {
    rig.class
        .join("setup")
        .join(key.setup_key().name(&part.digest))
}

#[derive(Clone, Copy, Debug)]
enum Location {
    Open,
    Sealed,
    OlderOpen,
    OlderSealed,
}

fn version(rig: &Rig, chat: &ChatId) -> Version {
    backend(rig)
        .read_stored_head(&chat.addr)
        .unwrap()
        .unwrap()
        .1
}

async fn setup_fault_fixture(
    rig: &Rig,
    chat: &ChatId,
    part: PartRef,
    location: Location,
) -> Version {
    let mut writer = chat.create(rig, &key_a()).await;
    write_message(&mut writer, "safe", "an older complete transcript").await;
    let older = version(rig, chat);
    if matches!(location, Location::Sealed | Location::OlderSealed) {
        // Isolate the required setup in the next log so the older complete head does not name it.
        writer.seal(None, 1_000).await.unwrap();
    }
    writer
        .append(
            &[
                start("requires-setup", vec![part]),
                input(
                    "requires-setup",
                    Placement::RunInput,
                    None,
                    text("setup-dependent run"),
                ),
                end("requires-setup"),
            ],
            true,
        )
        .await
        .unwrap();
    let open = version(rig, chat);
    let mut missing_segment = None;
    if !matches!(location, Location::Open) {
        let seal = writer.seal(None, 2_000).await.unwrap();
        if matches!(location, Location::OlderOpen) {
            missing_segment = Some((seal.change, "l"));
        }
        if matches!(location, Location::OlderSealed) {
            write_message(
                &mut writer,
                "later",
                "this seal will lack a transcript segment",
            )
            .await;
            let cut = writer
                .seal_at_entry(3, &Carry::default(), 3_000)
                .await
                .unwrap()
                .unwrap();
            missing_segment = Some((cut.change, "t"));
        }
    }
    writer.close().await.unwrap();

    if matches!(location, Location::Sealed | Location::OlderSealed) {
        // Otherwise ordinary restore could select the intermediate version and truncate its log.
        let kept = rig.head_path(&chat.addr).with_file_name("v");
        for version in (older + 1)..=open {
            fs::remove_file(kept.join(version.to_string())).unwrap();
        }
    }
    if let Some((change, segment)) = missing_segment {
        // Remove a sealed segment the original view doesn't need. For the older sealed case it
        // must be a transcript segment, so the walk finds the loss before reaching the ledger.
        fs::remove_file(
            rig.class
                .join("objects")
                .join(&chat.addr.0)
                .join(hex(&change.0))
                .join(segment),
        )
        .unwrap();
    }
    match location {
        Location::Open | Location::OlderOpen => open,
        Location::Sealed | Location::OlderSealed => older,
    }
}

#[derive(Clone, Copy, Debug)]
enum Fault {
    Missing,
    Corrupt,
    NeverGranted,
}

#[tokio::test]
async fn required_setup_failure_cannot_cut_or_skip_any_considered_version() {
    for location in [
        Location::Open,
        Location::Sealed,
        Location::OlderOpen,
        Location::OlderSealed,
    ] {
        let backup = Rig::new();
        let chat = ChatId::new(&bind(&backup, "requires-setup"));
        let part = SetupStore::new(&backend(&backup), &key_b().setup_key())
            .put(
                PartKind::SystemText,
                b"setup exists only under the other key",
            )
            .await
            .unwrap()
            .0;
        let to = setup_fault_fixture(&backup, &chat, part.clone(), location).await;
        let from = version(&backup, &chat);
        if matches!(location, Location::OlderOpen | Location::OlderSealed) {
            let intact_setup = copy(&backup);
            assert_eq!(
                restore(&backend(&intact_setup), &chat.addr, &both_keys(), AT)
                    .await
                    .unwrap(),
                Restored::Repaired {
                    from,
                    to: from - 1,
                    written: Some(from + 1),
                    cut: None
                },
                "the immediately older version is complete with its setup: {location:?}",
            );
        }
        for fault in [Fault::Missing, Fault::Corrupt, Fault::NeverGranted] {
            let working = copy(&backup);
            let stored = stored_part(&working, &key_b(), &part);
            assert!(stored.is_file());
            let keys = match fault {
                Fault::Missing => {
                    fs::remove_file(stored).unwrap();
                    both_keys()
                }
                Fault::Corrupt => {
                    fs::write(stored, b"invalid stored setup").unwrap();
                    both_keys()
                }
                Fault::NeverGranted => key_a(),
            };
            drop(chat.view(&working, &keys).await);
            let control = copy(&working);
            let ordinary = restore(&backend(&control), &chat.addr, &keys, AT)
                .await
                .unwrap();
            let Restored::Repaired {
                from: control_from,
                to: control_to,
                cut,
                ..
            } = ordinary
            else {
                panic!("ordinary restore should repair {location:?}/{fault:?}: {ordinary:?}");
            };
            assert_eq!(
                (control_from, control_to),
                (from, to),
                "{location:?}/{fault:?}"
            );
            assert_eq!(
                cut.is_some(),
                matches!(location, Location::Open | Location::OlderOpen)
            );
            if let Some(cut) = cut {
                assert_eq!(cut.lacking, format!("setup part {}", hex(&part.digest.0)));
            }

            let before = snapshot(&working.root);
            let (result, events) = working.run(std::slice::from_ref(&chat.addr), keys).await;
            assert_eq!(
                result,
                Err(PrepareError::UnrestorableChat),
                "{location:?}/{fault:?}"
            );
            assert_eq!(events, checked_events(std::slice::from_ref(&chat.addr)));
            working.assert_only_marker_used(before);
        }
    }
}

#[tokio::test]
async fn missing_setup_named_only_by_a_queued_send_is_not_required() {
    let backup = Rig::new();
    let chat = ChatId::new(&bind(&backup, "queued-only"));
    let mut writer = chat.create(&backup, &key_a()).await;
    let part = SetupStore::new(&backend(&backup), &key_b().setup_key())
        .put(PartKind::SystemText, b"setup for the queued send only")
        .await
        .unwrap()
        .0;
    writer
        .append(
            &[Record::QueuedSend(QueuedSend {
                wait_for_account: None,
                replaces_send_id: None,
                refuse_spend_limit: None,
                media: vec![],
                named_speaker: None,
                kept_notice: None,
                message_marks: None,
                submission_id: "queued-only".into(),
                send_id: None,
                input: vec![text("never admitted")],
                setup: vec![part.clone()],
                written_at_ms: Some(6),
                ts_ms: None,
                request: None,
                receipt: None,
                delivery: None,
            })],
            true,
        )
        .await
        .unwrap();
    writer.close().await.unwrap();
    let working = copy(&backup);
    fs::remove_file(stored_part(&working, &key_b(), &part)).unwrap();
    assert_eq!(
        chat.view(&working, &key_a()).await.operations.queue.len(),
        1
    );

    let (result, _) = working
        .run(std::slice::from_ref(&chat.addr), both_keys())
        .await;
    assert!(matches!(
        result.unwrap().chats[&chat.addr].outcome,
        Outcome::Kept { .. }
    ));
    let view = chat.view(&working, &key_a()).await;
    assert!(view.operations.queue.is_empty());
    assert!(view.operations.run.is_none());
    assert_eq!(boundaries(&view).await.len(), 1);
}

#[tokio::test]
async fn cross_key_setup_refuses_pending_keys_and_io_then_settles_on_a_fresh_copy() {
    let backup = Rig::new();
    let mut chats = [
        ChatId::new(&bind(&backup, "one")),
        ChatId::new(&bind(&backup, "two")),
    ];
    chats.sort_by(|left, right| left.addr.cmp(&right.addr));
    let [first, last] = chats;
    let addresses = [first.addr.clone(), last.addr.clone()];
    first.create(&backup, &plain()).await.close().await.unwrap();
    backup.change_head(&first.addr, &plain(), |head, _| {
        head.features.push(ROUTING_ADMISSION_FEATURE.into());
        head.features.sort_unstable();
    });
    let store = backend(&backup);
    let setup = store_run_setup(&store, &key_b()).await;
    for part in &setup {
        assert!(stored_part(&backup, &key_b(), part).is_file());
        assert!(!stored_part(&backup, &key_a(), part).exists());
    }
    let damaged_part = setup[0].clone();
    let mut writer = Session::create(
        &store,
        last.addr.clone(),
        last.triple.clone(),
        &key_a(),
        false,
    )
    .await
    .unwrap();
    hold_answer(&mut writer, setup, false).await;
    writer.close().await.unwrap();
    drop(store);
    assert_eq!(
        last.view(&backup, &key_a())
            .await
            .head()
            .keys
            .iter()
            .map(|key| key.deployment)
            .collect::<Vec<_>>(),
        [1]
    );

    let backup_before = snapshot(&backup.root);
    let mut partial = checked_events(&addresses);
    partial.push(Progress::Completed {
        addr: first.addr.clone(),
    });
    let prior_last_head = fs::read(backup.head_path(&last.addr)).unwrap();
    for failure in [PrepareError::MissingKey, PrepareError::InterruptedProgress] {
        let working = copy(&backup);
        if failure == PrepareError::MissingKey {
            let pending = key_a();
            pending.set_granted([1, 2].into());
            let (result, events) = working.run(&addresses, pending).await;
            assert_eq!(result, Err(failure));
            assert_eq!(events, partial);
        } else {
            let mut events = Vec::new();
            let result = prepare(
                &working.root,
                &addresses,
                Arc::new(both_keys()),
                AT,
                |event| {
                    let completed = matches!(event, Progress::Completed { .. });
                    events.push(event);
                    if completed {
                        Err(())
                    } else {
                        Ok(())
                    }
                },
            )
            .await;
            assert_eq!(result, Err(failure));
            assert_eq!(events, partial);
        }
        assert_partial_and_single_use(&working, &addresses, &first, &last, &prior_last_head).await;
    }

    let working = copy(&backup);
    let file = stored_part(&working, &key_b(), &damaged_part);
    fs::remove_file(&file).unwrap();
    fs::create_dir(&file).unwrap();
    let kind = fs::read(file).unwrap_err().kind();
    let (result, events) = working.run(&addresses, both_keys()).await;
    assert_eq!(result, Err(PrepareError::Io(kind)));
    assert_eq!(events, partial);
    assert_partial_and_single_use(&working, &addresses, &first, &last, &prior_last_head).await;
    assert_eq!(snapshot(&backup.root), backup_before);

    let retry = copy(&backup);
    let floor_path = retry.root.join(FEATURE_FLOOR_FILENAME);
    if floor_path.exists() {
        fs::remove_file(&floor_path).unwrap();
    }
    let (result, events) = retry.run(&addresses, both_keys()).await;
    let prepared = result.unwrap();
    partial.push(Progress::Completed {
        addr: last.addr.clone(),
    });
    assert_eq!(events, partial);
    assert!(prepared
        .required_features
        .contains(ROUTING_ADMISSION_FEATURE));
    assert!(floor::read_floor(&floor_path)
        .unwrap()
        .contains(ROUTING_ADMISSION_FEATURE));
    for chat in [first, last] {
        let before = chat.view(&backup, &both_keys()).await;
        let after = chat.view(&retry, &both_keys()).await;
        assert!(boundaries(&before).await.is_empty());
        let records = boundaries(&after).await;
        assert_eq!(records.len(), 1);
        assert!(records[0].0 >= before.next_seq());
        assert_eq!(records[0].1, AT);
        assert!(after
            .operations
            .run
            .as_ref()
            .is_none_or(|run| run.finished.is_some()));
    }
    assert_eq!(snapshot(&backup.root), backup_before);
}

async fn assert_partial_and_single_use(
    working: &Rig,
    addresses: &[SessionAddr],
    first: &ChatId,
    last: &ChatId,
    prior_last_head: &[u8],
) {
    assert!(working.root.join(USED_MARKER).is_file());
    assert_eq!(
        boundaries(&first.view(working, &plain()).await).await.len(),
        1
    );
    assert_eq!(
        fs::read(working.head_path(&last.addr)).unwrap(),
        prior_last_head
    );
    assert!(working
        .expect(addresses, both_keys(), PrepareError::BadInput)
        .await
        .is_empty());
}
