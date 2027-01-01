use std::sync::atomic::Ordering;

use broca_records::session_storage::StorageClass;
use broca_session_store::backend::{LocalBackend, SessionAddr, SessionBackend, RESTORE_KEY_ABSENT};
use broca_session_store::codec::ByteBuf;
use broca_session_store::head;
use broca_session_store::keys::{wrap, DeploymentKey};
use tokio_util::sync::CancellationToken;

use crate::store_key::restore::ConfirmedAbsent;
use crate::store_replacement::sweep_exchanges;

use super::*;

const CIPHER: Cipher = Cipher::XChaCha20Poly1305;
const RETENTION_WINDOW: u64 = 30 * 24 * 60 * 60 * 1000;

#[test]
fn undo_of_chats_without_storage_key_guards_only_absent_addresses_for_thirty_days() {
    on_fixture_thread(|| runtime().block_on(undo_case()));
}

#[test]
fn undo_returns_the_original_chat_when_only_the_displaced_marker_remains() {
    on_fixture_thread(|| {
        runtime().block_on(async {
            let origin = Rig::new(false);
            let mut rig = Rig::new(false);
            rig.this_computer = true;
            set_clock(&rig.state, START);
            let script = Arc::new(Script::default());
            script.release_spend.store(true, Ordering::SeqCst);
            let mut target = Wire::start(&rig.state, CIPHER, &script).await;
            let original_run =
                completed_send(&mut target, "overlap", "own-id", "The computer's chat.").await;
            target.close().await;
            let original = snapshot(&rig.live());

            let lost = DeploymentKey::new(2, &[29; 32]);
            copy_overlap_under_lost_key(&origin, &original, &lost).await;
            prepare_backup(&rig, &origin.live());
            rig.place().await.unwrap();
            let available = || {
                Ok(PreparationKeys {
                    absent: ConfirmedAbsent::for_test([2]),
                    ..keys(CIPHER)
                })
            };
            rig.start_at(
                &Attempt {
                    keys: Some(&available),
                    ..Attempt::default()
                },
                START,
            )
            .await
            .unwrap();

            keep_marker_only(&rig, "overlap");
            assert_eq!(
                rig.undo(&Attempt::default()).await.unwrap(),
                UndoOutcome::Staged
            );
            rig.start_return(
                &Attempt {
                    keys: Some(&|| Ok(keys(CIPHER))),
                    ..Attempt::default()
                },
                START,
            )
            .await
            .unwrap();
            assert_eq!(snapshot(&rig.kept().join("original")), original);

            let mut target = Wire::start(&rig.state, CIPHER, &script).await;
            let channel = target.bind("overlap", true).await;
            let receipt = target
                .call(
                    channel,
                    OWNER,
                    "own receipt",
                    "session.send_status",
                    json!({"send_id":"own-id"}),
                )
                .await;
            assert_eq!(run(&receipt), original_run, "{receipt:?}");
            target.close().await;
        })
    });
}

#[test]
fn a_headless_restore_fence_keeps_its_address_closed_on_the_wire() {
    on_fixture_thread(|| {
        runtime().block_on(async {
            let rig = Rig::new(false);
            set_clock(&rig.state, START);
            let script = Arc::new(Script::default());
            let mut wire = Wire::start(&rig.state, CIPHER, &script).await;
            let channel = wire.bind("headless", true).await;
            let heads = StorageClass::Durable.store_root(&rig.state).join("heads");
            let address = SessionAddr(diagnose::address("headless"));
            fs::create_dir_all(heads.join(&address.0)).unwrap();
            LocalBackend::new(rig.live())
                .mark_restore_key_absent(&address)
                .unwrap();
            let mut request = send("unused", "This address has a permanent fence.", true);
            request.as_object_mut().unwrap().remove("send_id");
            let reply = wire
                .call(channel, OWNER, "headless fence", SEND, request)
                .await;
            assert_eq!(reply.frame, "error", "{reply:?}");
            assert_eq!(script.calls(), script::Calls::default());
            assert!(!heads.join(&address.0).join("head").exists());
            wire.close().await;
        })
    });
}

async fn completed_send(wire: &mut Wire, chat: &str, id: &str, message: &str) -> String {
    let channel = wire.bind(chat, true).await;
    let answer = wire
        .call(channel, OWNER, "setup", SEND, send(id, message, true))
        .await;
    let id = run(&answer);
    assert_eq!(
        finish(wire, channel, &id).await.result()["state"],
        "completed"
    );
    id
}

async fn copy_overlap_under_lost_key(
    origin: &Rig,
    original: &std::collections::BTreeMap<String, Vec<u8>>,
    lost: &DeploymentKey,
) {
    let address = SessionAddr(diagnose::address("overlap"));
    let class = origin.live();
    for (name, bytes) in original {
        if ["heads", "logs", "objects"]
            .iter()
            .any(|group| name.starts_with(&format!("{group}/{}/", address.0)))
        {
            let path = class.join(name);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, bytes).unwrap();
        }
    }
    // Replacement permits a same-address chat only when the backup names the same lineage.
    // Rewrap the copied head instead of making an unrelated chat with the same bind.
    let backend = LocalBackend::new(class);
    let (bytes, version) = backend.read_stored_head(&address).unwrap().unwrap();
    let (mut head, data_key) = head::open(&bytes, &wire::key(CIPHER)).unwrap();
    assert_eq!(head.keys.len(), 1);
    head.keys[0].deployment = 2;
    head.keys[0].wrapped = ByteBuf(wrap(lost, &head.session_id, &data_key).unwrap());
    backend
        .write_head(
            &address,
            &head::seal(&head, &data_key),
            Some(version),
            version + 1,
        )
        .await
        .unwrap();
}

async fn undo_case() {
    let origin = Rig::new(false);
    set_clock(&origin.state, START);
    let origin_script = Arc::new(Script::default());
    origin_script.release_spend.store(true, Ordering::SeqCst);
    let lost = || DeploymentKey::new(2, &[29; 32]);
    let mut source = Wire::start_with_key(&origin.state, lost(), &origin_script).await;
    completed_send(&mut source, "lost", "old-lost", "A copy we cannot read.").await;
    source.close().await;
    let lost_setup: Vec<_> = snapshot(&origin.live())
        .into_keys()
        .filter(|name| name.starts_with("setup/"))
        .collect();
    let mut source = Wire::start(&origin.state, CIPHER, &origin_script).await;
    let ordinary = source.bind_refusal("lost").await;
    assert_eq!(ordinary["code"], "transient", "{ordinary:?}");
    assert!(ordinary["message"]
        .as_str()
        .unwrap()
        .contains("key_unavailable"));
    completed_send(&mut source, "readable", "readable", "A copy we can read.").await;
    source.close().await;

    let mut rig = Rig::new(false);
    rig.this_computer = true;
    set_clock(&rig.state, START);
    let script = Arc::new(Script::default());
    script.release_spend.store(true, Ordering::SeqCst);
    let mut target = Wire::start(&rig.state, CIPHER, &script).await;
    let own = completed_send(&mut target, "overlap", "own-id", "The computer's own chat.").await;
    target.close().await;
    let original = snapshot(&rig.live());

    copy_overlap_under_lost_key(&origin, &original, &lost()).await;
    prepare_backup(&rig, &origin.live());
    rig.place().await.unwrap();
    let available = || {
        Ok(PreparationKeys {
            absent: ConfirmedAbsent::for_test([2]),
            ..keys(CIPHER)
        })
    };
    let start = || Attempt {
        keys: Some(&available),
        ..Attempt::default()
    };
    rig.start_at(&start(), START).await.unwrap();
    let installed = snapshot(&rig.live());
    assert!(!lost_setup.is_empty());
    assert!(lost_setup.iter().all(|name| !installed.contains_key(name)));
    assert_eq!(
        installed
            .keys()
            .filter(|name| name.ends_with(RESTORE_KEY_ABSENT))
            .count(),
        2
    );
    assert_eq!(
        LocalBackend::new(rig.live())
            .stored_sessions()
            .unwrap()
            .len(),
        3
    );

    let mut target = Wire::start(&rig.state, CIPHER, &script).await;
    let readable = target.bind("readable", true).await;
    accepted(
        &target
            .call(readable, OWNER, "restored", "session.read", json!({}))
            .await,
    );
    assert_eq!(target.bind_refusal("lost").await, ordinary);
    completed_send(&mut target, "fresh", "first", "A new chat can run.").await;
    target.close().await;

    let with_lost_key = wire::key(CIPHER);
    with_lost_key.set_granted([1, 2].into());
    assert!(with_lost_key.install(lost()));
    let calls = script.calls();
    let mut target = Wire::start_with_key(&rig.state, with_lost_key, &script).await;
    assert_eq!(target.bind_refusal("lost").await, ordinary);
    target.sweep(START).await;
    assert_eq!(script.calls(), calls);
    assert_eq!(
        snapshot(&rig.live())
            .keys()
            .filter(|name| name.ends_with(RESTORE_KEY_ABSENT))
            .count(),
        2
    );
    target.close().await;

    // The other marked chat keeps its head and takes the ordinary marked Undo path.
    keep_marker_only(&rig, "lost");
    assert_eq!(
        rig.undo(&Attempt::default()).await.unwrap(),
        UndoOutcome::Staged
    );
    let no_lost_key = || Ok(keys(CIPHER));
    rig.start_return(
        &Attempt {
            keys: Some(&no_lost_key),
            ..Attempt::default()
        },
        START,
    )
    .await
    .unwrap();
    assert_eq!(snapshot(&rig.kept().join("original")), original);
    assert!(snapshot(&rig.live())
        .keys()
        .all(|name| !name.ends_with(RESTORE_KEY_ABSENT)));
    assert_eq!(
        LocalBackend::new(rig.live())
            .stored_sessions()
            .unwrap()
            .len(),
        1
    );

    let calls = script.calls();
    let mut target = Wire::start(&rig.state, CIPHER, &script).await;
    let gone = target.bind("lost", true).await;
    let repeat = target
        .call(
            gone,
            OWNER,
            "undo repeat",
            SEND,
            send("old-lost", "A copy we cannot read.", true),
        )
        .await;
    assert!(repeat.has_error("outcome_unknown"), "{repeat:?}");
    let kept = target.bind("overlap", true).await;
    let receipt = target
        .call(
            kept,
            OWNER,
            "own receipt",
            "session.send_status",
            json!({"send_id":"own-id"}),
        )
        .await;
    assert_eq!(run(&receipt), own, "{receipt:?}");
    assert_eq!(script.calls(), calls);
    completed_send(
        &mut target,
        "overlap",
        "new-id",
        "The returned chat can still run.",
    )
    .await;
    target.close().await;

    let after = START + RETENTION_WINDOW;
    set_clock(&rig.state, after);
    {
        let lock = crate::state_root_lock::acquire(&rig.state).unwrap();
        sweep_exchanges(&lock, &wire::key(CIPHER), after, &CancellationToken::new());
    }
    let mut target = Wire::start(&rig.state, CIPHER, &script).await;
    completed_send(
        &mut target,
        "lost",
        "old-lost",
        "A new send after the evidence expired.",
    )
    .await;
    target.close().await;
}

/// Remove the unreadable log, object and head files, preserving the absent-key marker.
fn keep_marker_only(rig: &Rig, chat: &str) {
    let address = diagnose::address(chat);
    for group in ["logs", "objects"] {
        let directory = rig.live().join(group).join(&address);
        if directory.exists() {
            broca_test_support::remove_rig_dir(directory);
        }
    }
    let heads = rig.live().join("heads").join(&address);
    for file in fs::read_dir(heads).unwrap() {
        let file = file.unwrap();
        if file.file_name() == RESTORE_KEY_ABSENT {
            continue;
        }
        if file.file_type().unwrap().is_dir() {
            broca_test_support::remove_rig_dir(file.path());
        } else {
            fs::remove_file(file.path()).unwrap();
        }
    }
}
