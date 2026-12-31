use std::fs;
use std::path::Path;
use std::time::SystemTime;

use broca_records::floor::{
    FEATURE_FLOOR_FILENAME, RESTORE_BOUNDARY_FEATURE, ROUTING_ADMISSION_FEATURE,
    STEP_SPEND_QUESTION_FEATURE,
};
use broca_records::session_storage::StorageClass;
use futures::executor::block_on;

use super::super::tests::{
    addr, deployment, history, kept_head, publish_kept_as_current, snapshot, start, triple, Root,
};
use super::super::{restore_for_replacement, Restored};
use super::*;
use crate::codec::hex;
use crate::head::MoveResidence;
use crate::keys::{random_id, Cipher};
use crate::record::{
    ChangeIntent, ChangeKind, PartKind, Record, StepSpendPhase, StepSpendQuestion,
    StepSpendQuestionInput, StepStart,
};
use crate::session::{moves, Session, SessionError};
use crate::setup::{SetupReader, SetupStore};

cipher_tests!(
    publication_matches_restore,
    requires_current_moving_head_with_cut_and_readable_floor,
    occupied_abort_version_is_never_replaced,
    reserves_versions_above_current_and_highest_kept,
    refuses_torn_log_and_missing_object,
    load_refuses_to_undo_unfinished_seal,
    backend_simulates_writes_and_borrows_reads,
    backend_records_only_known_features_on_a_readable_floor,
    backend_refuses_other_mutations,
);

const CUT: &str = "held-cut";

fn class_root(root: &Root) -> std::path::PathBuf {
    root.0.join(StorageClass::Durable.store_dir())
}

fn store(root: &Root) -> LocalBackend {
    LocalBackend::for_state_root(class_root(root), &root.0)
}

fn published(backend: &impl SessionBackend, key: &DeploymentKey) -> (Head, Version) {
    block_on(read_published(backend, key))
}

async fn read_published(backend: &impl SessionBackend, key: &DeploymentKey) -> (Head, Version) {
    let (bytes, version) = backend.read_head(&addr()).await.unwrap().unwrap();
    (head::open(&bytes, key).unwrap().0, version)
}

async fn freeze(store: &LocalBackend, key: &DeploymentKey) -> (Head, Version) {
    let (_, version) = read_published(store, key).await;
    moves::freeze(store, &addr(), version, CUT, key)
        .await
        .unwrap();
    read_published(store, key).await
}

fn replace_head(
    store: &LocalBackend,
    key: &DeploymentKey,
    next: Version,
    edit: impl FnOnce(&mut Head),
) {
    let (bytes, version) = store.read_stored_head(&addr()).unwrap().unwrap();
    let (mut head, key) = head::open(&bytes, key).unwrap();
    edit(&mut head);
    block_on(store.write_head(&addr(), &head::seal(&head, &key), Some(version), next)).unwrap();
}

/// Records that only a build with `format` reads, on a run that waits because of spending.
async fn wait_for_spending(session: &mut Session<&LocalBackend>, format: &str) {
    if format == ROUTING_ADMISSION_FEATURE {
        let golden = crate::codec::routing_admission_tests::golden_bytes();
        let pause = Record::decode(77, &golden).unwrap();
        session
            .append(&[start("run", Vec::new()), pause], true)
            .await
            .unwrap();
        return;
    }
    assert_eq!(format, STEP_SPEND_QUESTION_FEATURE);
    let Record::RunStart(mut run) = start("run", Vec::new()) else {
        unreachable!()
    };
    run.auth_selection = Some(serde_json::json!({"credential_id": "payer"}));
    let step = Record::StepStart(StepStart {
        run_id: "run".into(),
        step_id: 1,
        mid: None,
        started_at_ms: None,
        account_ref: None,
        steers: Vec::new(),
        answer_check: None,
    });
    session
        .append(&[Record::RunStart(run), step], true)
        .await
        .unwrap();
    let question = StepSpendQuestion::new(
        StepSpendQuestionInput {
            run_id: "run".into(),
            step_id: 1,
            placement_id: "run".into(),
            issuer: "spending".into(),
            started_at_ms: 1,
            credential_id: "payer".into(),
            phase: StepSpendPhase::Lookup,
        },
        r#"{"kind":"model"}"#,
    )
    .unwrap();
    session
        .append(&[Record::StepSpendQuestion(Box::new(question))], true)
        .await
        .unwrap();
}

fn publication_matches_restore(cipher: Cipher) {
    for (name, root_only, missing_marker, higher_kept) in [
        ("clean", false, None, false),
        ("root-only", true, None, false),
        (
            "missing-head-marker",
            false,
            Some(ROUTING_ADMISSION_FEATURE),
            false,
        ),
        (
            "missing-question-marker",
            false,
            Some(STEP_SPEND_QUESTION_FEATURE),
            false,
        ),
        ("higher-kept", false, None, true),
    ] {
        let format = missing_marker.unwrap_or(ROUTING_ADMISSION_FEATURE);
        let missing_marker = missing_marker.is_some();
        let root = Root::new(name);
        let backend = store(&root);
        let key = deployment(cipher);
        block_on(async {
            let mut session = history(&backend, cipher).await;
            if missing_marker {
                wait_for_spending(&mut session, format).await;
            }
        });
        let (_, version) = published(&backend, &key);
        if root_only || missing_marker {
            replace_head(&backend, &key, version + 1, |head| {
                head.features.retain(|name| name != format);
                if root_only {
                    head.features.push(format.into());
                    head.features.sort_unstable();
                }
            });
        }
        let (moving, at) = block_on(freeze(&backend, &key));
        if higher_kept {
            replace_head(&backend, &key, at + 2, |head| {
                head.next_seq += 400;
                head.history_version += 40;
            });
            // Windows changes a file's times only through a handle that may write.
            fs::OpenOptions::new()
                .write(true)
                .open(kept_head(&class_root(&root), at + 2))
                .unwrap()
                .set_modified(SystemTime::UNIX_EPOCH)
                .unwrap();
            publish_kept_as_current(&class_root(&root), at);
        }

        let before = snapshot(&root.0);
        let source = store(&root);
        let (trial, evidence) =
            block_on(trial_for_replacement(&source, &addr(), &moving, at, &key))
                .unwrap()
                .expect(name);
        let expected_version = at
            + if higher_kept {
                3
            } else if missing_marker {
                2
            } else {
                1
            };
        assert_eq!(
            evidence,
            MoveTrialEvidence {
                addr: addr(),
                cut: CUT.into(),
                inventoried_version: at,
                abort_version: at + 1,
                effective_version: expected_version,
                added_formats: if missing_marker { vec![format] } else { vec![] },
            }
        );
        let mut expected = moving;
        expected.residence = Residence::Local(());
        if missing_marker {
            expected.features.push(format.into());
            expected.features.sort_unstable();
        }
        assert_eq!(
            published(&trial, &key),
            (expected.clone(), expected_version)
        );
        assert_eq!(snapshot(&root.0), before);
        drop(trial);
        drop(source);

        block_on(async {
            moves::abort(&backend, &addr(), CUT, &key).await.unwrap();
            let (restored, _) = restore_for_replacement(&backend, &addr(), &key, 42)
                .await
                .unwrap();
            if root_only || missing_marker || higher_kept {
                assert_eq!(
                    restored,
                    Restored::Repaired {
                        from: at + 1,
                        to: at + 1,
                        written: (expected_version > at + 1).then_some(expected_version),
                        cut: None,
                    }
                );
            } else {
                assert_eq!(restored, Restored::Kept { version: at + 1 });
            }
            assert_eq!(
                read_published(&backend, &key).await,
                (expected, expected_version)
            );
            assert_eq!(
                backend.has_feature(format).unwrap(),
                root_only || missing_marker
            );
        });
    }
}

fn requires_current_moving_head_with_cut_and_readable_floor(cipher: Cipher) {
    let root = Root::new("checked-current");
    let backend = store(&root);
    let key = deployment(cipher);
    drop(block_on(history(&backend, cipher)));
    let (local, version) = published(&backend, &key);
    assert!(block_on(trial_for_replacement(
        &backend,
        &addr(),
        &local,
        version,
        &key
    ))
    .unwrap()
    .is_none());
    let (moving, at) = block_on(freeze(&backend, &key));
    let before = snapshot(&root.0);
    for (head, version) in [(&moving, at - 1), (&local, at)] {
        assert!(block_on(trial_for_replacement(
            &backend,
            &addr(),
            head,
            version,
            &key
        ))
        .unwrap()
        .is_none());
    }
    let missing_floor = LocalBackend::new(class_root(&root));
    assert!(matches!(
        block_on(trial_for_replacement(
            &missing_floor,
            &addr(),
            &moving,
            at,
            &key
        )),
        Err(RestoreError::Backend(BackendError::Corrupt(_)))
    ));
    assert_eq!(snapshot(&root.0), before);

    replace_head(&backend, &key, at + 1, |head| {
        head.residence = Residence::Moving(String::new())
    });
    let (empty_cut, version) = published(&backend, &key);
    let before = snapshot(&root.0);
    assert!(block_on(trial_for_replacement(
        &backend,
        &addr(),
        &empty_cut,
        version,
        &key
    ))
    .unwrap()
    .is_none());
    assert_eq!(snapshot(&root.0), before);
}

fn occupied_abort_version_is_never_replaced(cipher: Cipher) {
    let root = Root::new("occupied-abort-version");
    let backend = store(&root);
    let key = deployment(cipher);
    drop(block_on(history(&backend, cipher)));
    let (moving, at) = block_on(freeze(&backend, &key));
    let class = class_root(&root);
    let occupied = kept_head(&class, at + 1);
    let refuse = || {
        let before = snapshot(&root.0);
        let source = store(&root);
        assert!(
            block_on(trial_for_replacement(&source, &addr(), &moving, at, &key))
                .unwrap()
                .is_none()
        );
        assert_eq!(snapshot(&root.0), before);
    };

    fs::write(&occupied, b"not an authentic head").unwrap();
    refuse();
    for moved in [false, true] {
        replace_head(&backend, &key, at + 1, |head| {
            head.residence = if moved {
                Residence::Moved(MoveResidence {
                    holder: "receiver".into(),
                    cut_id: CUT.into(),
                    holder_box: None,
                })
            } else {
                head.history_version += 50;
                Residence::Local(())
            };
        });
        publish_kept_as_current(&class, at);
        refuse();
    }
}

fn reserves_versions_above_current_and_highest_kept(cipher: Cipher) {
    let root = Root::new("version-budget");
    let backend = store(&root);
    let key = deployment(cipher);
    drop(block_on(history(&backend, cipher)));
    let (moving, at) = block_on(freeze(&backend, &key));
    let class = class_root(&root);
    let max_with_budget = Version::MAX - (1 + KNOWN_FEATURES.len() as u64);
    for (kept, eligible) in [
        (max_with_budget - 1, true),
        (max_with_budget, false),
        (Version::MAX, false),
    ] {
        let kept = kept_head(&class, kept);
        fs::write(&kept, b"only the kept version number matters").unwrap();
        let before = snapshot(&root.0);
        let source = store(&root);
        let result = block_on(trial_for_replacement(&source, &addr(), &moving, at, &key)).unwrap();
        assert_eq!(
            result.map(|(_, proof)| proof.effective_version),
            eligible.then_some(max_with_budget)
        );
        assert_eq!(snapshot(&root.0), before);
        fs::remove_file(kept).unwrap();
    }

    for (current, eligible) in [
        (max_with_budget - 2, true),
        (max_with_budget - 1, false),
        (Version::MAX, false),
    ] {
        replace_head(&backend, &key, current, |_| {});
        let before = snapshot(&root.0);
        let source = store(&root);
        let result = block_on(trial_for_replacement(
            &source,
            &addr(),
            &moving,
            current,
            &key,
        ))
        .unwrap();
        assert_eq!(
            result.map(|(_, proof)| proof.effective_version),
            eligible.then_some(max_with_budget - 1)
        );
        assert_eq!(snapshot(&root.0), before);
    }
}

fn refuses_torn_log_and_missing_object(cipher: Cipher) {
    for torn in [true, false] {
        let root = Root::new("incomplete-history");
        let backend = store(&root);
        let key = deployment(cipher);
        let (log, complete, end) = block_on(async {
            let mut session = history(&backend, cipher).await;
            let (log, complete) = session.open_log();
            session
                .append(&[start("torn", Vec::new())], false)
                .await
                .unwrap();
            (log, complete, session.open_log().1)
        });
        let (moving, at) = block_on(freeze(&backend, &key));
        drop(backend);
        let class = class_root(&root);
        if torn {
            fs::File::options()
                .write(true)
                .open(class.join("logs").join(addr().0).join(hex(&log.0)))
                .unwrap()
                .set_len(complete + (end - complete) / 2)
                .unwrap();
        } else {
            let files = snapshot(&class);
            let object = files
                .keys()
                .find(|path| path.starts_with("objects"))
                .unwrap();
            fs::remove_file(class.join(object)).unwrap();
        }
        let before = snapshot(&root.0);
        let source = store(&root);
        // A view loads both copies without requiring the last batch to be complete or
        // fetching the input media.
        assert!(block_on(Session::view(&source, addr(), &triple(), &key)).is_ok());
        assert!(
            block_on(trial_for_replacement(&source, &addr(), &moving, at, &key))
                .unwrap()
                .is_none()
        );
        assert_eq!(snapshot(&root.0), before);
    }
}

fn load_refuses_to_undo_unfinished_seal(cipher: Cipher) {
    block_on(async {
        let root = Root::new("unfinished-seal");
        let backend = store(&root);
        let key = deployment(cipher);
        let mut session = history(&backend, cipher).await;
        session
            .append(
                &[Record::ChangeIntent(ChangeIntent {
                    change: random_id(),
                    kind: ChangeKind::LedgerSeal,
                    cut: None,
                })],
                true,
            )
            .await
            .unwrap();
        drop(session);
        let (moving, at) = freeze(&backend, &key).await;
        let before = snapshot(&root.0);
        let source = store(&root);
        let (trial, evidence) = trial_for_replacement(&source, &addr(), &moving, at, &key)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            Session::load(&trial, addr(), &triple(), &key).await,
            Err(SessionError::Backend(BackendError::Corrupt(
                "the replacement trial cannot simulate this write"
            )))
        ));
        // Loading tried to open a writer before discovering that it had a seal to undo.
        assert_eq!(
            read_published(&trial, &key).await.1,
            evidence.effective_version + 1
        );
        assert_eq!(snapshot(&root.0), before);
    });
}

fn backend_simulates_writes_and_borrows_reads(cipher: Cipher) {
    block_on(async {
        let root = Root::new("trial-writes");
        let backend = store(&root);
        let key = deployment(cipher);
        history(&backend, cipher)
            .await
            .seal(None, 42)
            .await
            .unwrap();
        let setup_key = key.setup_key_for(cipher).unwrap();
        let (part, _) = SetupStore::new(&backend, &setup_key)
            .put(PartKind::SystemText, b"setup borrowed from the source")
            .await
            .unwrap();
        let (moving, at) = freeze(&backend, &key).await;
        let before = snapshot(&root.0);
        let source = store(&root);
        let (trial, evidence) = trial_for_replacement(&source, &addr(), &moving, at, &key)
            .await
            .unwrap()
            .unwrap();
        let log = moving.open_log.unwrap().change;
        let s = addr();
        let version = evidence.effective_version;
        let old_head = trial.read_head(&s).await.unwrap().unwrap();
        for (expected, next) in [
            (None, version + 1),
            (Some(version - 1), version + 1),
            (Some(version), version),
        ] {
            assert!(matches!(
                trial.write_head(&s, b"bad", expected, next).await,
                Err(BackendError::Fenced)
            ));
        }
        assert_eq!(trial.read_head(&s).await.unwrap().unwrap(), old_head);
        let next = version + 2;
        assert_eq!(
            trial
                .write_head(&s, b"next head", Some(version), next)
                .await
                .unwrap(),
            next
        );
        assert_eq!(
            trial.read_head(&s).await.unwrap(),
            Some((b"next head".to_vec(), next))
        );
        let other = SessionAddr("another".into());
        assert!(matches!(
            trial.read_head(&other).await,
            Err(BackendError::Fenced)
        ));
        assert!(matches!(
            trial.write_head(&other, b"bad", Some(next), next + 1).await,
            Err(BackendError::Fenced)
        ));

        let end = trial.log_end(&s, &log).await.unwrap();
        assert!(matches!(
            trial.append_log(&s, &log, b"bad", end, version, true).await,
            Err(BackendError::Fenced)
        ));
        assert!(matches!(
            trial
                .append_log(&s, &log, b"bad", end + 1, next, false)
                .await,
            Err(BackendError::Fenced)
        ));
        assert_eq!(
            trial
                .append_log(&s, &log, b"ab", end, next, false)
                .await
                .unwrap(),
            end + 2
        );
        assert_eq!(
            trial
                .append_log(&s, &log, b"cd", end + 2, next, true)
                .await
                .unwrap(),
            end + 4
        );
        assert_eq!(trial.log_end(&s, &log).await.unwrap(), end + 4);
        assert_eq!(
            trial.read_log(&s, &log, end..end + 4).await.unwrap(),
            b"abcd"
        );

        let change = random_id();
        let name = format!("{}/example", hex(&change.0));
        assert!(matches!(
            trial.put_object(&s, &name, b"bad", version).await,
            Err(BackendError::Fenced)
        ));
        assert_eq!(trial.get_object(&s, &name).await.unwrap(), None);
        assert!(matches!(
            trial.sync_objects(&s, &change, version).await,
            Err(BackendError::Fenced)
        ));
        trial
            .put_object(&s, &name, b"new object", next)
            .await
            .unwrap();
        trial.sync_objects(&s, &change, next).await.unwrap();
        assert_eq!(
            trial.get_object(&s, &name).await.unwrap().unwrap(),
            b"new object"
        );
        assert_eq!(trial.object_size(&s, &name).await.unwrap(), Some(10));
        assert_eq!(
            trial
                .get_object_range(&s, &name, 4..10)
                .await
                .unwrap()
                .unwrap(),
            b"object"
        );
        assert_eq!(source.get_object(&s, &name).await.unwrap(), None);

        let path = Path::new(StorageClass::Durable.store_dir())
            .join("objects")
            .join(&s.0);
        let (old_name, bytes) = before
            .iter()
            .find_map(|(file, bytes)| {
                let name = file.strip_prefix(&path).ok()?.to_str()?;
                Some((name.replace(std::path::MAIN_SEPARATOR, "/"), bytes))
            })
            .unwrap();
        assert_eq!(
            trial.get_object(&s, &old_name).await.unwrap().as_ref(),
            Some(bytes)
        );
        assert_eq!(
            trial.object_size(&s, &old_name).await.unwrap(),
            Some(bytes.len() as u64)
        );
        assert_eq!(
            trial
                .get_object_range(&s, &old_name, 1..3)
                .await
                .unwrap()
                .unwrap(),
            bytes[1..3]
        );
        let parts = SetupReader::new(&trial, &key, cipher);
        assert_eq!(
            parts.get(&part).await.unwrap().as_ref(),
            b"setup borrowed from the source"
        );
        assert_eq!(snapshot(&root.0), before);
    });
}

fn backend_records_only_known_features_on_a_readable_floor(cipher: Cipher) {
    let root = Root::new("trial-floor");
    let backend = store(&root);
    let key = deployment(cipher);
    drop(block_on(history(&backend, cipher)));
    let (moving, at) = block_on(freeze(&backend, &key));
    let before = snapshot(&root.0);
    let source = store(&root);
    let (trial, _) = block_on(trial_for_replacement(&source, &addr(), &moving, at, &key))
        .unwrap()
        .unwrap();
    let floor = root.0.join(FEATURE_FLOOR_FILENAME);
    assert!(!backend.has_feature(ROUTING_ADMISSION_FEATURE).unwrap());
    trial
        .require_features(&[ROUTING_ADMISSION_FEATURE])
        .unwrap();
    assert!(trial
        .require_features(&[RESTORE_BOUNDARY_FEATURE, "not-a-real-feature"])
        .is_err());
    let expected = BTreeSet::from([ROUTING_ADMISSION_FEATURE.to_owned()]);
    assert_eq!(trial.state.lock().unwrap().features, expected);
    assert_eq!(snapshot(&root.0), before);

    if floor.exists() {
        fs::remove_file(&floor).unwrap();
    }
    fs::create_dir(&floor).unwrap();
    assert!(matches!(
        trial.require_features(&[RESTORE_BOUNDARY_FEATURE]),
        Err(BackendError::Io(_))
    ));
    assert_eq!(trial.state.lock().unwrap().features, expected);
    assert!(matches!(
        block_on(trial_for_replacement(&source, &addr(), &moving, at, &key)),
        Err(RestoreError::Backend(BackendError::Io(_)))
    ));
    assert!(floor.is_dir());
}

fn backend_refuses_other_mutations(cipher: Cipher) {
    block_on(async {
        let root = Root::new("refused-writes");
        let backend = store(&root);
        let key = deployment(cipher);
        drop(history(&backend, cipher).await);
        let (moving, at) = freeze(&backend, &key).await;
        let before = snapshot(&root.0);
        let source = store(&root);
        let (trial, evidence) = trial_for_replacement(&source, &addr(), &moving, at, &key)
            .await
            .unwrap()
            .unwrap();
        let s = addr();
        let version = evidence.effective_version;
        let log = moving.open_log.unwrap().change;
        let end = trial.log_end(&s, &log).await.unwrap();
        let head = trial.read_head(&s).await.unwrap();
        let name = format!("{}/example", hex(&log.0));
        trial
            .put_object(&s, &name, b"trial object", version)
            .await
            .unwrap();
        let setup_name = if cipher == Cipher::None {
            format!("plain/{}", "ab".repeat(32))
        } else {
            "ab".repeat(32)
        };
        for refused in [
            trial.create_log(&s, &log, version).await,
            trial.truncate_log(&s, &log, end - 1, end, version).await,
            trial.delete_log(&s, &log, version).await,
            trial.delete_object(&s, &name, version).await,
            trial.delete_change(&s, &log, version).await,
            trial.delete_session(&s, version).await,
            trial.put_setup(&setup_name, b"would modify setup").await,
        ] {
            assert!(matches!(
                refused,
                Err(BackendError::Corrupt(
                    "the replacement trial cannot simulate this write"
                ))
            ));
        }
        assert_eq!(trial.read_head(&s).await.unwrap(), head);
        assert_eq!(trial.log_end(&s, &log).await.unwrap(), end);
        assert_eq!(
            trial.get_object(&s, &name).await.unwrap().unwrap(),
            b"trial object"
        );
        assert_eq!(snapshot(&root.0), before);
    });
}
