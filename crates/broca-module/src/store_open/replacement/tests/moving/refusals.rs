use super::*;
use crate::store_media::tests::{end, start};
use broca_session_store::codec::hex;
use broca_session_store::record::{ChangeIntent, ChangeKind, Record, Retention, RetentionEvent};

use super::super::{original::write_import, repairs};
use super::settled::held_fixture;
use broca_session_store::backend::SessionBackend as _;
use broca_session_store::session::restore::trial_for_replacement;

#[derive(Clone, Copy, Debug)]
enum Damage {
    Released,
    AwaitingAdmission,
    UnfinishedSeed,
    Torn,
    UnfinishedSeal,
    MissingLog,
    LostObject,
    Occupied,
    OccupiedWithOtherHistory,
    OccupiedWithMovedHead,
    CurrentVersionSpace,
    KeptVersionSpace,
}

async fn damaged_chat(rig: &Rig, key: &DeploymentKey, damage: Damage) -> SessionAddr {
    let bind = bind(rig, "ineligible");
    let addr = SessionAddr(broca_core::session_addr(&bind));
    let mut writer = if matches!(damage, Damage::AwaitingAdmission | Damage::UnfinishedSeed) {
        Session::create_at_ordinal(backend(rig), addr.clone(), triple(&bind), key, false, 8, 0)
            .await
    } else {
        Session::create(backend(rig), addr.clone(), triple(&bind), key, false).await
    }
    .unwrap();
    let (log, complete) = writer.open_log();
    let log_file = rig.class.join("logs").join(&addr.0).join(hex(&log.0));
    let mut lost = None;
    match damage {
        Damage::Released => {
            writer.append(&[released()], true).await.unwrap();
        }
        Damage::AwaitingAdmission => {
            write_import(&mut writer, true).await;
            assert!(writer.operations.owner.awaiting_import_admission());
            assert!(writer.operations.run.as_ref().unwrap().finished.is_some());
        }
        Damage::UnfinishedSeed => {
            // An ordinary first run fixes admission before the next, seeded run begins.
            writer
                .append(&[start("admitted", Vec::new()), end("admitted")], true)
                .await
                .unwrap();
            write_import(&mut writer, false).await;
            assert!(writer.head().start.is_some());
            assert!(writer
                .operations
                .run
                .as_ref()
                .is_some_and(|run| run.seeded && run.finished.is_none()));
            assert!(!writer.operations.owner.awaiting_import_admission());
        }
        Damage::Torn => {
            writer.append(&[released()], false).await.unwrap();
            assert!(writer.open_log().1 > complete + 1);
        }
        Damage::UnfinishedSeal => {
            writer
                .append(
                    &[Record::ChangeIntent(ChangeIntent {
                        change: Id128([0x45; 16]),
                        kind: ChangeKind::LedgerSeal,
                        cut: None,
                    })],
                    true,
                )
                .await
                .unwrap();
        }
        Damage::LostObject => {
            repairs::write_message(&mut writer, "safe", "original message").await;
            lost = Some(
                repairs::append_missing_medium(rig, &mut writer, &[])
                    .await
                    .1,
            );
        }
        _ => {}
    }
    // Drop the log handle before replacing or cutting any file.
    drop(writer);
    freeze(rig, &addr, key, CUT).await;
    let path = rig.head_path(&addr);
    let (bytes, version) = backend(rig).read_stored_head(&addr).unwrap().unwrap();
    let kept = |version: Version| path.with_file_name("v").join(version.to_string());
    match damage {
        Damage::Torn => fs::File::options()
            .write(true)
            .open(log_file)
            .unwrap()
            .set_len(complete + 1)
            .unwrap(),
        Damage::MissingLog => fs::remove_file(log_file).unwrap(),
        Damage::LostObject => fs::remove_file(lost.unwrap()).unwrap(),
        Damage::Occupied => fs::write(kept(version + 1), b"not readable as a head").unwrap(),
        Damage::OccupiedWithOtherHistory | Damage::OccupiedWithMovedHead => {
            let (mut head, key) = head::open(&bytes, key).unwrap();
            if matches!(damage, Damage::OccupiedWithMovedHead) {
                head.residence = Residence::Moved(MoveResidence {
                    holder: "other-computer".into(),
                    cut_id: CUT.into(),
                    holder_box: None,
                });
            } else {
                head.residence = Residence::Local(());
                head.history_version += 40;
            }
            let mut occupied = (version + 1).to_le_bytes().to_vec();
            occupied.extend(head::seal(&head, &key));
            fs::write(kept(version + 1), occupied).unwrap();
        }
        Damage::CurrentVersionSpace => {
            let mut head = (Version::MAX - 2).to_le_bytes().to_vec();
            head.extend(bytes);
            fs::write(path, head).unwrap();
        }
        Damage::KeptVersionSpace => fs::write(kept(Version::MAX - 1), b"highest version").unwrap(),
        _ => {}
    }
    addr
}

fn released() -> Record {
    Record::Retention(Retention {
        event: RetentionEvent::Released,
        at_ms: 6,
        policy: None,
    })
}

async fn fences_ineligible_chats(key: impl Fn() -> DeploymentKey) {
    for damage in [
        Damage::Released,
        Damage::AwaitingAdmission,
        Damage::UnfinishedSeed,
        Damage::Torn,
        Damage::UnfinishedSeal,
        Damage::MissingLog,
        Damage::LostObject,
        Damage::Occupied,
        Damage::OccupiedWithOtherHistory,
        Damage::OccupiedWithMovedHead,
        Damage::CurrentVersionSpace,
        Damage::KeptVersionSpace,
    ] {
        let rig = Rig::new();
        let deployment = key();
        let fenced = damaged_chat(&rig, &deployment, damage).await;
        let before = snapshot(&rig.root);
        if matches!(
            damage,
            Damage::Released | Damage::AwaitingAdmission | Damage::UnfinishedSeed
        ) {
            let (head, at) = current(&rig, &fenced, &deployment);
            assert!(
                trial_for_replacement(&backend(&rig), &fenced, &head, at, &deployment)
                    .await
                    .unwrap()
                    .is_some(),
                "{damage:?} should pass the storage trial"
            );
        }
        assert!(
            trial(&rig, &fenced, Arc::new(key())).await.is_none(),
            "{damage:?}"
        );
        assert_eq!(snapshot(&rig.root), before, "{damage:?}");
        keep_one_fence(&rig, &fenced, deployment).await;
    }
}

#[tokio::test]
async fn plain_ineligible_chats_leave_only_their_own_fences() {
    fences_ineligible_chats(plain).await;
}

#[tokio::test]
async fn encrypted_ineligible_chats_leave_only_their_own_fences() {
    fences_ineligible_chats(|| DeploymentKey::new(1, &[7; 32])).await;
}

async fn setup_faults(deployment: impl Fn() -> DeploymentKey) {
    let rig = Rig::new();
    let key = deployment();
    let missing = held_fixture(&rig, &key, &key, false).await;
    freeze(&rig, &missing, &key, CUT).await;
    let setup = if key.new_sessions() == keys::Cipher::None {
        "setup-plain"
    } else {
        "setup"
    };
    fs::remove_dir_all(rig.class.join(setup)).unwrap();
    keep_one_fence(&rig, &missing, key).await;

    let rig = Rig::new();
    let key = Arc::new(deployment());
    let cannot_settle = held_fixture(&rig, &key, &key, true).await;
    freeze(&rig, &cannot_settle, &key, CUT).await;
    let before = snapshot(&rig.root);
    {
        // Offline settlement refuses to run the hook required by the fixture's tool result.
        let source = backend(&rig);
        let (head, at) = current(&rig, &cannot_settle, &key);
        let (trial, evidence) = trial_for_replacement(&source, &cannot_settle, &head, at, &key)
            .await
            .unwrap()
            .unwrap();
        let parts = RootParts::new(&rig.class, &rig.root, Arc::clone(&key));
        assert!(matches!(
            settlement::settle(&trial, &cannot_settle, &head, &key, &parts, AT).await,
            Err(PrepareError::UnrestorableChat)
        ));
        assert!(
            trial.read_head(&cannot_settle).await.unwrap().unwrap().1 > evidence.effective_version
        );
    }
    assert!(trial(&rig, &cannot_settle, Arc::clone(&key))
        .await
        .is_none());
    assert_eq!(snapshot(&rig.root), before);
    keep_one_fence(&rig, &cannot_settle, deployment()).await;
}

#[tokio::test]
async fn plain_missing_setup_and_failed_settlement_leave_only_their_own_fences() {
    setup_faults(plain).await;
}

#[tokio::test]
async fn encrypted_missing_setup_and_failed_settlement_leave_only_their_own_fences() {
    setup_faults(|| DeploymentKey::new(1, &[7; 32])).await;
}

#[tokio::test]
async fn granted_but_unloaded_setup_key_fences_only_its_chat() {
    let rig = Rig::new();
    let head_key = DeploymentKey::new(1, &[7; 32]);
    let setup_key = DeploymentKey::new(2, &[8; 32]);
    head_key.set_granted(BTreeSet::from([1, 2]));
    let addr = held_fixture(&rig, &head_key, &setup_key, false).await;
    freeze(&rig, &addr, &head_key, CUT).await;
    let loaded = Arc::new(head_key.duplicate_for_worker());
    assert!(loaded.install(setup_key));
    let before = snapshot(&rig.root);
    assert!(trial(&rig, &addr, loaded).await.is_some());
    assert_eq!(snapshot(&rig.root), before);
    keep_one_fence(&rig, &addr, head_key).await;
}

#[tokio::test]
async fn unavailable_published_head_key_and_progress_refuse_before_marker_consumption() {
    let rig = Rig::new();
    let undecryptable = DeploymentKey::new(2, &[8; 32]);
    let key = DeploymentKey::new(1, &[7; 32]);
    key.set_granted(BTreeSet::from([1, 2]));
    let first = rig.create(&bind(&rig, "can-settle"), &key).await;
    let second = rig
        .create(&bind(&rig, "cannot-read-head"), &undecryptable)
        .await;
    freeze(&rig, &first, &key, CUT).await;
    freeze(&rig, &second, &undecryptable, CUT).await;
    let mut addresses = [first, second];
    addresses.sort();
    let mut events = rig
        .expect(
            &addresses,
            key.duplicate_for_worker(),
            PrepareError::MissingKey,
        )
        .await;
    assert!(events
        .iter()
        .all(|event| matches!(event, Progress::HeadChecked { .. })));
    assert!(key.install(undecryptable));
    let before = snapshot(&rig.root);
    events.clear();
    let result = prepare(&rig.root, &addresses, Arc::new(key), AT, |event| {
        events.push(event);
        Err(())
    })
    .await;
    assert_eq!(result, Err(PrepareError::InterruptedProgress));
    assert_eq!(
        events,
        [Progress::HeadChecked {
            addr: addresses[0].clone()
        }]
    );
    assert_eq!(snapshot(&rig.root), before);
}
