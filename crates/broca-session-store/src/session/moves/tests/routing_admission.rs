use super::*;
use crate::codec::{put_one, routing_admission_tests::golden_bytes, Digest};
use crate::record::{PartRef, Pause, SetupStub, SpendLimitQuestion};
use crate::session::restore::{self, Finding, RestoreError, Restored};
use broca_protocol::PauseReason;
use broca_records::floor::{FEATURE_FLOOR_FILENAME, ROUTING_ADMISSION_FEATURE as FEATURE};

fn golden_pause() -> Pause {
    let Record::Pause(pause) = Record::decode(77, &golden_bytes()).unwrap() else {
        unreachable!()
    };
    pause
}

fn deployment() -> DeploymentKey {
    DeploymentKey::new(7, &[42; 32]).creating(Cipher::XChaCha20Poly1305)
}

async fn history<'a>(
    store: &'a LocalBackend,
    key: &DeploymentKey,
) -> (Session<&'a LocalBackend>, u64) {
    let mut session = Session::create(store, addr(), triple(), key, false)
        .await
        .unwrap();
    let mut older = golden_pause();
    older.routing_admission = None;
    let first = session
        .append(
            &[
                Record::RunStart(Box::new(fixture_run_start(Vec::new()))),
                Record::Pause(older),
            ],
            true,
        )
        .await
        .unwrap();
    (session, first + 1)
}

#[test]
fn routing_admission_append_fences_and_reopens_a_mixed_history() {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment();
        let (mut session, legacy) = history(&store, &key).await;
        let old_head = store.read_stored_head(&addr()).unwrap().unwrap();
        let (log, at) = session.open_log();
        let next = session.next_seq();
        assert!(!store.has_feature(FEATURE).unwrap());
        assert!(!session.head().features.iter().any(|name| name == FEATURE));

        let mut wrong_reason = golden_pause();
        wrong_reason.reason = PauseReason::Restart;
        let mut wrong_question = golden_pause();
        wrong_question.spend_limit.as_mut().unwrap().question = SpendLimitQuestion::BudgetOwner;
        let mut wrong_id = golden_pause();
        wrong_id.spend_limit.as_mut().unwrap().request_id = "other".into();
        for invalid in [wrong_reason, wrong_question, wrong_id] {
            let error = session
                .append(&[Record::Pause(invalid)], true)
                .await
                .unwrap_err();
            assert!(matches!(error, SessionError::InvalidRoutingAdmission(_)));
            assert_eq!(session.next_seq(), next);
            assert_eq!(store.read_stored_head(&addr()).unwrap().unwrap(), old_head);
            assert!(!store.has_feature(FEATURE).unwrap());
            assert_eq!(store.log_end(&addr(), &log).await.unwrap(), at);
        }

        let floor_path = root.0.join(FEATURE_FLOOR_FILENAME);
        let old_floor = std::fs::read(&floor_path).unwrap();
        std::fs::remove_file(&floor_path).unwrap();
        std::fs::create_dir(&floor_path).unwrap();
        let record = Record::Pause(golden_pause());
        assert!(matches!(
            session.append(std::slice::from_ref(&record), true).await,
            Err(SessionError::Backend(_))
        ));
        assert_eq!(store.log_end(&addr(), &log).await.unwrap(), at);
        assert_eq!(store.read_stored_head(&addr()).unwrap().unwrap(), old_head);
        assert!(!session.poisoned());
        std::fs::remove_dir(&floor_path).unwrap();
        std::fs::write(&floor_path, old_floor).unwrap();
        assert_eq!(session.append(&[record], true).await.unwrap(), next);
        assert!(store.has_feature(FEATURE).unwrap());
        drop(session);

        let reopened = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert!(reopened.head().features.iter().any(|name| name == FEATURE));
        let Record::Pause(legacy) = reopened.ledger_record(legacy).await.unwrap().unwrap() else {
            unreachable!()
        };
        assert!(legacy.routing_admission.is_none());
        let record = reopened.ledger_record(next).await.unwrap().unwrap();
        assert_eq!(record.encode_body(), golden_bytes());
    });
}

#[test]
fn a_visible_format_marker_after_a_failed_directory_sync_is_not_durable() {
    use broca_records::floor::io_trace::{traced, Io};

    let root = Root::new();
    let key = deployment();
    let (old_head, seq) = block_on(async {
        let store = LocalBackend::new(&root.0);
        let (mut session, _) = history(&store, &key).await;
        let (head, _) = store.read_stored_head(&addr()).unwrap().unwrap();
        let seq = session
            .append(&[Record::Pause(golden_pause())], true)
            .await
            .unwrap();
        drop(session);
        let (_, version) = store.read_stored_head(&addr()).unwrap().unwrap();
        let stale = store
            .write_head(&addr(), &head, Some(version), version + 1)
            .await
            .unwrap();
        ((head, stale), seq)
    });
    // As on a second computer, there is no record of a successful sync at this path.
    let backup = Root::new();
    std::fs::rename(&root.0, &backup.0).unwrap();
    std::fs::remove_file(backup.0.join(FEATURE_FLOOR_FILENAME)).unwrap();
    let store = LocalBackend::new(&backup.0);
    for first in [true, false] {
        let (result, io) = traced(Some(Io::DirSync), || {
            block_on(restore::restore(&store, &addr(), &key, 200))
        });
        assert!(
            result.is_err(),
            "a failed sync must stop the repair: {result:?}"
        );
        assert_eq!(io.last(), Some(&Io::DirSync));
        assert_eq!(io.contains(&Io::Rename), first);
        assert!(store.has_feature(FEATURE).unwrap());
        assert_eq!(store.read_stored_head(&addr()).unwrap().unwrap(), old_head);
    }
    assert!(matches!(
        block_on(restore::restore(&store, &addr(), &key, 201)).unwrap(),
        Restored::Repaired {
            written: Some(_),
            cut: None,
            ..
        }
    ));
    block_on(async {
        let opened = Session::view(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_eq!(
            opened
                .ledger_record(seq)
                .await
                .unwrap()
                .unwrap()
                .encode_body(),
            golden_bytes()
        );
    });
}

#[test]
fn backup_floor_recovery_checks_the_number_used_by_the_installer() {
    use broca_records::floor::FORMAT_FLOOR_FILENAME;
    use std::fs;

    block_on(async {
        for case in [
            "intact",
            "name",
            "number",
            "lower",
            "higher",
            "other",
            "malformed",
            "cached",
        ] {
            let root = Root::new();
            let store = LocalBackend::new(&root.0);
            let key = deployment();
            let (mut session, _) = history(&store, &key).await;
            let seq = session
                .append(&[Record::Pause(golden_pause())], true)
                .await
                .unwrap();
            drop(session);
            let before = store.read_stored_head(&addr()).unwrap().unwrap();
            assert!(store.has_feature(FEATURE).unwrap());
            drop(store);

            // A fresh path makes this an independent restore. Keep the original
            // path in one case to exercise the check after a cached raise.
            let backup = Root::new();
            let path = if case == "cached" {
                &root.0
            } else {
                fs::rename(&root.0, &backup.0).unwrap();
                &backup.0
            };
            let numeric = path.join(FORMAT_FLOOR_FILENAME);
            let named = path.join(FEATURE_FLOOR_FILENAME);
            let read = || {
                serde_json::from_slice::<serde_json::Value>(&fs::read(&numeric).unwrap()).unwrap()
            };
            assert_eq!(read()["floors"]["sessions"], 13);
            match case {
                "name" => fs::remove_file(&named).unwrap(),
                "number" | "cached" => fs::remove_file(&numeric).unwrap(),
                "lower" => fs::write(&numeric, br#"{"floors":{"sessions":1}}"#).unwrap(),
                "higher" => fs::write(&numeric, br#"{"floors":{"sessions":999}}"#).unwrap(),
                "other" => fs::write(&numeric, br#"{"floors":{"other":3}}"#).unwrap(),
                "malformed" => fs::write(&numeric, b"{").unwrap(),
                "intact" => (),
                _ => unreachable!(),
            }
            let store = LocalBackend::new(path);
            let files = || (fs::read(&numeric).ok(), fs::read(&named).ok());
            let prior = files();
            let finding = restore::check(&store, &addr(), &key).await;
            assert_eq!(prior, files());
            let repaired = restore::restore(&store, &addr(), &key, 200).await;
            assert_eq!(store.read_stored_head(&addr()).unwrap().unwrap(), before);
            assert!(store.has_feature(FEATURE).unwrap());
            match case {
                "malformed" => {
                    assert!(matches!(
                        finding,
                        Err(RestoreError::Backend(BackendError::Io(_)))
                    ));
                    assert!(matches!(
                        repaired,
                        Err(RestoreError::Backend(BackendError::Io(_)))
                    ));
                    assert_eq!(files(), prior);
                    continue;
                }
                "cached" => {
                    assert!(matches!(finding.unwrap(), Some(Finding::Lacks(_))));
                    assert!(matches!(
                        repaired,
                        Err(RestoreError::Backend(BackendError::Corrupt(_)))
                    ));
                    assert_eq!(files(), prior);
                    continue;
                }
                "higher" | "intact" => {
                    assert_eq!(finding.unwrap(), None);
                    assert!(matches!(repaired.unwrap(), Restored::Kept { .. }));
                    assert_eq!(files(), prior);
                }
                _ => {
                    assert!(
                        matches!(finding.unwrap(), Some(Finding::Lacks(_))),
                        "{case}"
                    );
                    assert!(
                        matches!(
                            repaired.unwrap(),
                            Restored::Repaired {
                                written: None,
                                cut: None,
                                ..
                            }
                        ),
                        "{case}"
                    );
                    assert_eq!(read()["floors"]["sessions"], 13);
                    if case == "other" {
                        assert_eq!(read()["floors"]["other"], 3);
                    }
                }
            }
            assert_eq!(restore::check(&store, &addr(), &key).await.unwrap(), None);
            let view = Session::view(&store, addr(), &triple(), &key)
                .await
                .unwrap();
            assert_eq!(
                view.ledger_record(seq)
                    .await
                    .unwrap()
                    .unwrap()
                    .encode_body(),
                golden_bytes()
            );
        }
    });
}

#[test]
fn routing_admission_restore_repairs_both_fences_without_rewriting_history() {
    block_on(async {
        for sealed in [false, true] {
            let root = Root::new();
            let store = LocalBackend::new(&root.0);
            let key = deployment();
            let (mut session, _) = history(&store, &key).await;
            let (_, before) = store.read_stored_head(&addr()).unwrap().unwrap();
            let seq = session
                .append(&[Record::Pause(golden_pause())], true)
                .await
                .unwrap();
            if sealed {
                session.seal(None, 100).await.unwrap();
            }
            drop(session);
            let (bytes, marked) = store.read_stored_head(&addr()).unwrap().unwrap();
            let (mut normal, data_key) = head::open(&bytes, &key).unwrap();
            let normal_bytes = normal.encode();
            normal.features.retain(|name| name != FEATURE);
            let stripped = if sealed {
                head::seal(&normal, &data_key)
            } else {
                // Simulate a backup that kept the old head but copied the log with the new pause.
                store.read_head_version(&addr(), before).unwrap().unwrap()
            };
            let stale = store
                .write_head(&addr(), &stripped, Some(marked), marked + 1)
                .await
                .unwrap();
            // The writer cached that the floor was durable. Restore must not trust that
            // cache after the on-disk floor has been removed.
            std::fs::remove_file(root.0.join(FEATURE_FLOOR_FILENAME)).unwrap();
            assert!(matches!(
                restore::restore(&store, &addr(), &key, 199).await,
                Err(RestoreError::Backend(BackendError::Corrupt(_)))
            ));
            assert_eq!(
                store.read_stored_head(&addr()).unwrap().unwrap(),
                (stripped.clone(), stale)
            );
            // Use a fresh path, as in a restore process that hasn't cached any durable
            // writes to this floor.
            let backup = Root::new();
            drop(store);
            std::fs::rename(&root.0, &backup.0).unwrap();
            let store = LocalBackend::new(&backup.0);
            let floor = backup.0.join(FEATURE_FLOOR_FILENAME);
            std::fs::create_dir(&floor).unwrap();

            assert!(matches!(
                restore::check(&store, &addr(), &key).await.unwrap(),
                Some(Finding::Lacks(_))
            ));
            assert!(matches!(
                restore::restore(&store, &addr(), &key, 200).await,
                Err(RestoreError::Backend(_))
            ));
            assert_eq!(
                store.read_stored_head(&addr()).unwrap().unwrap(),
                (stripped.clone(), stale)
            );
            std::fs::remove_dir(&floor).unwrap();
            assert_eq!(
                restore::restore(&store, &addr(), &key, 201).await.unwrap(),
                Restored::Repaired {
                    from: stale,
                    to: stale,
                    written: Some(stale + 1),
                    cut: None
                }
            );
            assert!(store.has_feature(FEATURE).unwrap());
            let (current, version) = store.read_stored_head(&addr()).unwrap().unwrap();
            let (repaired, _) = head::open(&current, &key).unwrap();
            if sealed {
                assert_eq!(repaired.encode(), normal_bytes);
            } else {
                let (mut previous, _) = head::open(&stripped, &key).unwrap();
                previous.features.push(FEATURE.into());
                previous.features.sort_unstable();
                assert_eq!(repaired.encode(), previous.encode());
            }
            let opened = Session::view(&store, addr(), &triple(), &key)
                .await
                .unwrap();
            assert_eq!(
                opened
                    .ledger_record(seq)
                    .await
                    .unwrap()
                    .unwrap()
                    .encode_body(),
                golden_bytes()
            );

            // The chat head survived, but the backup missed the file that tells the installer
            // which storage formats a replacement build must be able to read.
            drop(opened);
            drop(store);
            let backup_with_head = Root::new();
            std::fs::rename(&backup.0, &backup_with_head.0).unwrap();
            let store = LocalBackend::new(&backup_with_head.0);
            let floor = backup_with_head.0.join(FEATURE_FLOOR_FILENAME);
            std::fs::remove_file(&floor).unwrap();
            assert!(matches!(
                restore::check(&store, &addr(), &key).await.unwrap(),
                Some(Finding::Lacks(_))
            ));
            assert!(!floor.exists());
            assert_eq!(
                restore::restore(&store, &addr(), &key, 202).await.unwrap(),
                Restored::Repaired {
                    from: version,
                    to: version,
                    written: None,
                    cut: None
                }
            );
            assert!(store.has_feature(FEATURE).unwrap());
            assert_eq!(
                store.read_stored_head(&addr()).unwrap().unwrap(),
                (current, version)
            );
            assert_eq!(
                restore::restore(&store, &addr(), &key, 203).await.unwrap(),
                Restored::Kept { version }
            );
            assert_eq!(restore::check(&store, &addr(), &key).await.unwrap(), None);
        }
    });
}

#[test]
fn routing_admission_restore_retries_a_readable_floor_before_resealing() {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment();
        let (mut session, _) = history(&store, &key).await;
        let (before, _) = store.read_stored_head(&addr()).unwrap().unwrap();
        let seq = session
            .append(&[Record::Pause(golden_pause())], true)
            .await
            .unwrap();
        let (log, len) = session.open_log();
        drop(session);
        let (_, marked) = store.read_stored_head(&addr()).unwrap().unwrap();
        let stale = store
            .write_head(&addr(), &before, Some(marked), marked + 1)
            .await
            .unwrap();
        let history = store.read_log(&addr(), &log, 0..len).await.unwrap();

        // Copying the format marker makes it readable at the new path without syncing it.
        let backup = Root::new();
        std::fs::create_dir_all(&backup.0).unwrap();
        let floor = backup.0.join(FEATURE_FLOOR_FILENAME);
        std::fs::copy(root.0.join(FEATURE_FLOOR_FILENAME), &floor).unwrap();
        let store = LocalBackend::for_state_root(&root.0, &backup.0);
        assert!(store.has_feature(FEATURE).unwrap());

        // A directory at the lock path lets the marker be read but prevents a durability retry.
        let lock = backup.0.join(format!("{FEATURE_FLOOR_FILENAME}.lock"));
        std::fs::create_dir(&lock).unwrap();
        assert!(matches!(
            restore::check(&store, &addr(), &key).await.unwrap(),
            Some(Finding::Lacks(_))
        ));
        let restored = restore::restore(&store, &addr(), &key, 200).await;
        assert!(
            matches!(restored, Err(RestoreError::Backend(BackendError::Io(_)))),
            "expected restore to fail while the readable floor could not be made durable, got {restored:?}"
        );
        assert_eq!(
            store.read_stored_head(&addr()).unwrap().unwrap(),
            (before, stale)
        );
        assert_eq!(store.log_end(&addr(), &log).await.unwrap(), len);
        assert_eq!(
            store.read_log(&addr(), &log, 0..len).await.unwrap(),
            history
        );

        std::fs::remove_dir(&lock).unwrap();
        assert_eq!(
            restore::restore(&store, &addr(), &key, 201).await.unwrap(),
            Restored::Repaired {
                from: stale,
                to: stale,
                written: Some(stale + 1),
                cut: None,
            }
        );
        assert!(lock.is_file());
        assert_eq!(store.log_end(&addr(), &log).await.unwrap(), len);
        assert_eq!(
            store.read_log(&addr(), &log, 0..len).await.unwrap(),
            history
        );
        let reopened = Session::view(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert!(reopened.head().features.iter().any(|name| name == FEATURE));
        assert_eq!(
            reopened
                .ledger_record(seq)
                .await
                .unwrap()
                .unwrap()
                .encode_body(),
            golden_bytes()
        );
    });
}

#[test]
fn routing_admission_move_preserves_private_bytes_and_requires_the_authenticated_fence() {
    block_on(async {
        let source = Root::new();
        let staged = Root::new();
        let dest = Root::new();
        let store = LocalBackend::new(&source.0);
        let key = deployment();
        let (mut session, _) = history(&store, &key).await;
        let (_, stale) = store.read_stored_head(&addr()).unwrap().unwrap();
        let seq = session
            .append(&[Record::Pause(golden_pause())], true)
            .await
            .unwrap();
        drop(session);
        let (_, marked) = store.read_stored_head(&addr()).unwrap().unwrap();
        assert!(
            matches!(Export::pinned(&store, &addr(), stale, "durable", &key).await,
            Err(Error::Invalid(reason)) if reason.contains("pinned head lacks format protection"))
        );
        let export = Export::pinned(&store, &addr(), marked, "durable", &key)
            .await
            .unwrap();
        export.stage(&staged.0, &addr(), &key).await.unwrap();
        assert!(!staged.0.join(FEATURE_FLOOR_FILENAME).exists());
        let class = dest.0.join("session-store-durable");
        let old: Vec<_> = broca_records::floor::KNOWN_FEATURES
            .iter()
            .copied()
            .filter(|name| *name != FEATURE)
            .collect();
        assert!(
            matches!(export.activate_with_features(&staged.0, &class, &addr(), &key, &dest.0, &old),
            Err(Error::Invalid(reason)) if reason.contains(FEATURE))
        );
        assert!(!class.exists());

        export
            .activate(&staged.0, &class, &addr(), &key, &dest.0)
            .unwrap();
        let receiver = LocalBackend::for_state_root(&class, &dest.0);
        let reopened = Session::view(&receiver, addr(), &triple(), &key)
            .await
            .unwrap();
        assert!(receiver.has_feature(FEATURE).unwrap());
        assert!(reopened.head().features.iter().any(|name| name == FEATURE));
        assert_eq!(
            reopened
                .ledger_record(seq)
                .await
                .unwrap()
                .unwrap()
                .encode_body(),
            golden_bytes()
        );
    });
}

#[test]
fn routing_admission_restore_does_not_fence_a_discarded_batch() {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment();
        let (mut session, _) = history(&store, &key).await;
        let (before, _) = store.read_stored_head(&addr()).unwrap().unwrap();
        let floor = root.0.join(FEATURE_FLOOR_FILENAME);
        let old_floor = std::fs::read(&floor).unwrap();
        let missing = Record::SetupStub(SetupStub {
            parts: vec![PartRef {
                kind: PartKind::SystemText,
                digest: Digest([0x42; 32]),
            }],
            model: broca_protocol::request::ModelHandle::new("p", "m"),
            tool_names: Vec::new(),
            render_key: None,
        });
        let first = session
            .append(&[Record::Pause(golden_pause()), missing], true)
            .await
            .unwrap();
        drop(session);
        let (_, version) = store.read_stored_head(&addr()).unwrap().unwrap();
        let stale = store
            .write_head(&addr(), &before, Some(version), version + 1)
            .await
            .unwrap();
        std::fs::write(&floor, old_floor).unwrap();
        let restored = restore::restore(&store, &addr(), &key, 200).await.unwrap();
        let Restored::Repaired {
            from,
            to,
            written: Some(written),
            cut: Some(cut),
        } = restored
        else {
            panic!("expected a log cut under a new head, got {restored:?}");
        };
        assert_eq!((from, to), (stale, stale));
        assert_eq!(written, stale + 1);
        assert_eq!(cut.first_cut, first);
        assert_eq!(cut.record, first + 1);
        assert!(!store.has_feature(FEATURE).unwrap());
        let opened = Session::view(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert!(opened.ledger_record(first).await.unwrap().is_none());
        let (mut expected, _) = crate::head::open(&before, &key).unwrap();
        assert_ne!(opened.head().incarnation, expected.incarnation);
        expected.incarnation = opened.head().incarnation;
        expected.history_version += 1;
        expected.next_seq = first + 2;
        assert_eq!(opened.head(), &expected);
    });
}

#[test]
fn routing_admission_invalid_evidence_can_reopen_and_cancel_without_losing_bytes() {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment();
        let (mut session, _) = history(&store, &key).await;
        let mut pause = golden_pause();
        pause.routing_admission = None;
        let mut body = Record::Pause(pause).encode_body();
        put_one(
            &mut body,
            7,
            true,
            &serde_json::json!({"unknown":"private"}),
        );
        let invalid = Record::decode(77, &body).unwrap();
        let seq = session.append(&[invalid], true).await.unwrap();
        drop(session);
        let mut reopened = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_eq!(
            reopened.operations.run.as_ref().unwrap().paused,
            Some(PauseReason::SpendLimit)
        );
        let Record::Pause(invalid) = reopened.ledger_record(seq).await.unwrap().unwrap() else {
            unreachable!()
        };
        assert!(invalid.validated_routing_admission(true).is_err());
        reopened
            .append(
                &[Record::RunEnd(RunEnd {
                    run_id: "run".into(),
                    reason: RunFinishReason::Cancelled,
                    usage: None,
                    ts_ms: None,
                    retries_used: 0,
                    interrupt_reason: None,
                    error: None,
                })],
                true,
            )
            .await
            .unwrap();
        let view = Session::view(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_eq!(
            view.operations.run.as_ref().unwrap().finished,
            Some(RunFinishReason::Cancelled)
        );
        assert_eq!(
            view.ledger_record(seq)
                .await
                .unwrap()
                .unwrap()
                .encode_body(),
            body
        );
    });
}
