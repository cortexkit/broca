use super::restore_boundary::{log_bytes, queued, run_end, run_start};
use super::selected_turn_append::{deliver, retract, selected};
use super::session_hold::{assert_named, raw_append, Root};
use super::{addr, block_on, deployment, event, triple};
use crate::backend::{BackendError, LocalBackend, SessionBackend};
use crate::codec::{hex, Id128};
use crate::idindex::IdKind;
use crate::keys::Cipher;
use crate::record::{ImportReceipt, Record};
use crate::session::moves::{Error, Export};
use crate::session::{Recovery, Session, SessionError};
use broca_records::floor::{KNOWN_FEATURES, SELECTED_TURN_FEATURE};
use std::path::PathBuf;

cipher_tests!(
    selected_turn_first_append_stops_at_each_fence,
    selected_turn_later_append_stops_before_writing,
    selected_turn_torn_batch_keeps_the_earlier_guard,
    selected_turn_recovery_retains_conflicts_after_a_ledger_gap,
    selected_turn_recovery_refuses_conflicts_without_a_preceding_ledger_gap,
    selected_turn_import_checks_evidence_before_storing_objects,
    selected_turn_store_move_checks_before_installing,
);

#[cfg(feature = "fs-override")]
cipher_tests!(selected_turn_sync_error_can_leave_the_whole_batch);

const ID: &str = "selected";
const ORDINARY: &str = "ordinary";

fn wal(root: &Root, log: Id128) -> PathBuf {
    root.0.join("logs").join(addr().0).join(hex(&log.0))
}

fn older() -> Vec<&'static str> {
    KNOWN_FEATURES
        .iter()
        .copied()
        .filter(|&feature| feature != SELECTED_TURN_FEATURE)
        .collect()
}

fn assert_root_raised(root: &Root) {
    assert!(root.features().contains(&SELECTED_TURN_FEATURE.to_owned()));
    assert_eq!(root.format().unwrap(), b"{\"floors\":{\"sessions\":37}}\n");
    assert_eq!(
        root.features()
            .iter()
            .filter(|name| !older().contains(&name.as_str()))
            .collect::<Vec<_>>(),
        [SELECTED_TURN_FEATURE]
    );
}

async fn assert_queue(session: &Session<&LocalBackend>, expected: &[(&str, Option<bool>)]) {
    assert!(session.operations.run.is_none());
    assert_eq!(
        session
            .operations
            .queue
            .iter()
            .map(|entry| { (entry.submission_id.as_str(), entry.selected_turn) })
            .collect::<Vec<_>>(),
        expected
    );
}

fn selected_turn_first_append_stops_at_each_fence(cipher: Cipher) {
    block_on(async {
        for before_head in [true, false] {
            let root = Root::new();
            let store = LocalBackend::new(&root.0);
            let key = deployment(cipher);
            let mut session = Session::create(&store, addr(), triple(), &key, false)
                .await
                .unwrap();
            session.append(&[queued(ORDINARY)], true).await.unwrap();
            assert!(root.features().is_empty());
            assert_named(&session, cipher, &[]).await;
            let (log, offset) = session.open_log();
            let before = log_bytes(&session).await;
            let blocked = root.0.join("heads").join(addr().0).join("head.tmp");
            if before_head {
                std::fs::create_dir(&blocked).unwrap();
            } else {
                // Force the log's offset check to fail before the append writes any bytes.
                store
                    .append_log(&addr(), &log, &[0], offset, session.head_version(), false)
                    .await
                    .unwrap();
            }
            let failed = session.append(&[selected(ID)], true).await.unwrap_err();
            if before_head {
                assert!(matches!(failed, SessionError::Backend(BackendError::Io(_))));
                std::fs::remove_dir(blocked).unwrap();
            } else {
                assert!(matches!(
                    failed,
                    SessionError::Backend(BackendError::Fenced)
                ));
            }
            let mut expected = before;
            if !before_head {
                expected.push(0);
            }
            let raw = std::fs::read(wal(&root, log)).unwrap();
            assert_eq!(raw, expected);
            assert_root_raised(&root);
            drop(session);

            assert_eq!(
                Session::recover(&store, addr(), &triple(), &key, 20)
                    .await
                    .unwrap(),
                Recovery::NotNeeded
            );
            let session = Session::load(&store, addr(), &triple(), &key)
                .await
                .unwrap();
            let named: &[_] = if before_head {
                &[]
            } else {
                &[SELECTED_TURN_FEATURE]
            };
            assert_named(&session, cipher, named).await;
            assert_queue(&session, &[(ORDINARY, None)]).await;
            assert!(session
                .find_id(IdKind::SubmissionId, ID)
                .await
                .unwrap()
                .is_empty());
            assert_root_raised(&root);
        }
    });
}

fn selected_turn_later_append_stops_before_writing(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        session.append(&[selected(ID)], true).await.unwrap();
        let (log, offset) = session.open_log();
        let mut before = log_bytes(&session).await;
        store
            .append_log(&addr(), &log, &[0], offset, session.head_version(), false)
            .await
            .unwrap();
        assert!(matches!(
            session.append(&[selected("later")], false).await,
            Err(SessionError::Backend(BackendError::Fenced))
        ));
        before.push(0);
        assert_eq!(std::fs::read(wal(&root, log)).unwrap(), before);
        drop(session);
        let session = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_queue(&session, &[(ID, Some(true))]).await;
        assert_eq!(
            session
                .find_id(IdKind::SubmissionId, ID)
                .await
                .unwrap()
                .len(),
            1
        );
        assert!(session
            .find_id(IdKind::SubmissionId, "later")
            .await
            .unwrap()
            .is_empty());
        assert_named(&session, cipher, &[SELECTED_TURN_FEATURE]).await;
        assert_root_raised(&root);
    });
}

fn selected_turn_torn_batch_keeps_the_earlier_guard(cipher: Cipher) {
    block_on(async {
        for complete_first in [false, true] {
            let root = Root::new();
            let store = LocalBackend::new(&root.0);
            let key = deployment(cipher);
            let mut session = Session::create(&store, addr(), triple(), &key, false)
                .await
                .unwrap();
            session.append(&[selected(ID)], true).await.unwrap();
            let (log, offset) = session.open_log();
            session
                .append(&[retract(ID, false), selected("later")], false)
                .await
                .unwrap();
            let file = wal(&root, log);
            let bytes = std::fs::read(&file).unwrap();
            let first = offset as usize;
            let len = u32::from_le_bytes(bytes[first..first + 4].try_into().unwrap()) as u64;
            let cut = if complete_first {
                offset + 4 + len
            } else {
                offset + 10
            };
            assert!(cut < bytes.len() as u64);
            drop(session);
            std::fs::OpenOptions::new()
                .write(true)
                .open(&file)
                .unwrap()
                .set_len(cut)
                .unwrap();
            assert_eq!(
                Session::recover(&store, addr(), &triple(), &key, 20)
                    .await
                    .unwrap(),
                Recovery::NotNeeded
            );
            let session = Session::load(&store, addr(), &triple(), &key)
                .await
                .unwrap();
            assert_queue(&session, &[(ID, Some(true))]).await;
            assert_eq!(
                session
                    .find_id(IdKind::SubmissionId, ID)
                    .await
                    .unwrap()
                    .len(),
                1
            );
            assert!(session
                .find_id(IdKind::SubmissionId, "later")
                .await
                .unwrap()
                .is_empty());
            assert_eq!(&std::fs::read(file).unwrap()[..first], &bytes[..first]);
            assert_named(&session, cipher, &[SELECTED_TURN_FEATURE]).await;
            assert_root_raised(&root);
        }
    });
}

#[cfg(feature = "fs-override")]
fn selected_turn_sync_error_can_leave_the_whole_batch(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        session.append(&[selected(ID)], true).await.unwrap();
        crate::backend::before_next_log_sync_for_test(root.0.clone(), || {
            Err(std::io::ErrorKind::StorageFull.into())
        });
        assert!(
            matches!(session.append(&[selected("later"), queued(ORDINARY)], true).await,
            Err(SessionError::Backend(BackendError::Io(error))) if error.kind() == std::io::ErrorKind::StorageFull)
        );
        drop(session);
        let session = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_queue(
            &session,
            &[(ID, Some(true)), ("later", Some(true)), (ORDINARY, None)],
        )
        .await;
        assert_named(&session, cipher, &[SELECTED_TURN_FEATURE]).await;
        assert_root_raised(&root);
    });
}

fn flip_byte(file: PathBuf, at: u64) -> Vec<u8> {
    let mut bytes = std::fs::read(&file).unwrap();
    bytes[at as usize] ^= 0x40;
    std::fs::write(file, &bytes).unwrap();
    bytes
}

fn selected_turn_recovery_retains_conflicts_after_a_ledger_gap(cipher: Cipher) {
    block_on(async {
        for survivor in [queued(ID), deliver(ID)] {
            let root = Root::new();
            let store = LocalBackend::new(&root.0);
            let key = deployment(cipher);
            let mut session = Session::create(&store, addr(), triple(), &key, false)
                .await
                .unwrap();
            session
                .append(&[selected(ID), selected("another"), queued(ORDINARY)], true)
                .await
                .unwrap();
            session.seal(None, 12).await.unwrap();
            assert_queue(
                &session,
                &[(ID, Some(true)), ("another", Some(true)), (ORDINARY, None)],
            )
            .await;
            let (log, lost) = session.open_log();
            session.append(&[retract(ID, false)], false).await.unwrap();
            session
                .append(std::slice::from_ref(&survivor), false)
                .await
                .unwrap();
            drop(session);

            flip_byte(wal(&root, log), lost + 60);
            assert!(matches!(
                Session::load(&store, addr(), &triple(), &key).await,
                Err(SessionError::NeedsRecovery)
            ));
            let repaired = Session::recover(&store, addr(), &triple(), &key, 20)
                .await
                .unwrap();
            let Recovery::Recovered(recovered) = repaired else {
                panic!("expected a repaired log")
            };
            assert!(recovered.loss_aware);
            assert_eq!(recovered.ended_sends, [ID, "another", ORDINARY]);
            assert!(recovered.interrupted_runs.is_empty());

            let session = Session::load(&store, addr(), &triple(), &key)
                .await
                .unwrap();
            assert_queue(&session, &[]).await;
            assert!(session
                .open_log_records()
                .await
                .unwrap()
                .iter()
                .all(|(_, record)| record != &survivor));
            for id in [ID, "another", ORDINARY] {
                let records = session.find_id(IdKind::SubmissionId, id).await.unwrap();
                let expected = if id == ID { 3 } else { 2 };
                assert_eq!(records.len(), expected, "{id}: {records:?}");
                if id == ID {
                    assert_eq!(records[0].1, selected(ID));
                    assert_eq!(records[1].1, survivor);
                }
                let Record::SendEnded(end) = &records.last().unwrap().1 else {
                    panic!("{id} did not end: {records:?}");
                };
                assert_eq!(end.reason.as_ref().unwrap()["code"], "delivery_unknown");
            }
            assert!(session.head().names(SELECTED_TURN_FEATURE));
            assert_root_raised(&root);
        }
    });
}

fn selected_turn_recovery_refuses_conflicts_without_a_preceding_ledger_gap(cipher: Cipher) {
    block_on(async {
        for corrupt in ["none", "checkpoint", "after conflict"] {
            for conflict in [queued(ID), deliver(ID)] {
                let root = Root::new();
                let store = LocalBackend::new(&root.0);
                let key = deployment(cipher);
                let mut session = Session::create(&store, addr(), triple(), &key, false)
                    .await
                    .unwrap();
                session.append(&[selected(ID)], true).await.unwrap();
                session.seal(None, 12).await.unwrap();
                let (log, offset) = session.open_log();
                let batch = session
                    .encoder
                    .batch(std::slice::from_ref(&conflict))
                    .unwrap();
                let next_offset = offset + batch.bytes.len() as u64;
                let mut encoder = session.encoder.clone();
                encoder.written(&batch);
                raw_append(&session, &[conflict]).await;
                let head = store.read_head(&addr()).await.unwrap();
                drop(session);

                let file = wal(&root, log);
                let bad = match corrupt {
                    "checkpoint" => flip_byte(file.clone(), 60),
                    "after conflict" => {
                        let version = head.as_ref().unwrap().1;
                        let following = encoder.batch(&[event("a later batch")]).unwrap();
                        store
                            .append_log(
                                &addr(),
                                &log,
                                &following.bytes,
                                next_offset,
                                version,
                                false,
                            )
                            .await
                            .unwrap();
                        flip_byte(file.clone(), next_offset + 60)
                    }
                    _ => std::fs::read(&file).unwrap(),
                };
                if corrupt == "none" {
                    assert!(
                        matches!(Session::load(&store, addr(), &triple(), &key).await,
                        Err(SessionError::Fold(detail)) if detail.contains("selected turn"))
                    );
                }
                for display in [false, true] {
                    let result = if display {
                        Session::recover_with_display_facts(&store, addr(), &triple(), &key, 20)
                            .await
                    } else {
                        Session::recover(&store, addr(), &triple(), &key, 20).await
                    };
                    if corrupt == "none" {
                        assert_eq!(result.unwrap(), Recovery::NotNeeded);
                    } else {
                        assert!(
                            matches!(result, Err(SessionError::Fold(ref detail)) if detail.contains("selected turn")),
                            "{corrupt}, display={display}: {result:?}"
                        );
                    }
                    assert_eq!(store.read_head(&addr()).await.unwrap(), head);
                    assert_eq!(std::fs::read(&file).unwrap(), bad);
                    assert_root_raised(&root);
                }
            }
        }
    });
}

fn selected_turn_import_checks_evidence_before_storing_objects(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let receipt = ImportReceipt {
            import_id: "synthetic-import".into(),
            digest: "synthetic-digest".into(),
            shape: "runner".into(),
            moves: Vec::new(),
            imported_messages: 0,
            dropped_system_messages: 0,
            sealed_move: None,
            move_id: None,
        };
        let head = store.read_head(&addr()).await.unwrap();
        let bytes = log_bytes(&session).await;
        let mut malformed = selected(ID);
        let Record::QueuedSend(send) = &mut malformed else {
            unreachable!()
        };
        send.replaces_send_id = None;
        let start = run_start("imported");
        let end = run_end("imported");
        for (invalid, detail) in [
            (vec![malformed], "replaces_send_id"),
            (vec![selected(ID), queued(ID)], "cannot share"),
        ] {
            let mut records = vec![start.clone(), end.clone()];
            records.extend(invalid);
            let result = session
                .prepare_import(&records, vec![], vec![], &receipt, None)
                .await;
            assert!(matches!(result, Err(SessionError::Fold(ref error)) if error.contains(detail)));
            assert!(!root.0.join("objects").join(addr().0).exists());
            assert!(root.features().is_empty());
            assert_eq!(store.read_head(&addr()).await.unwrap(), head);
            assert_eq!(log_bytes(&session).await, bytes);
        }
        session
            .append_import(&[start, end, selected(ID)], vec![], vec![], &receipt)
            .await
            .unwrap();
        session.close().await.unwrap();
        let session = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert!(session.operations.run.as_ref().unwrap().finished.is_some());
        assert_eq!(session.operations.queue[0].selected_turn, Some(true));
        assert_named(&session, cipher, &[SELECTED_TURN_FEATURE]).await;
        assert_root_raised(&root);
    });
}

fn selected_turn_store_move_checks_before_installing(cipher: Cipher) {
    block_on(async {
        for sealed in [false, true] {
            let source = Root::new();
            let staged = Root::new();
            let destination = Root::new();
            let store = LocalBackend::new(&source.0);
            let key = deployment(cipher);
            let mut session = Session::create(&store, addr(), triple(), &key, false)
                .await
                .unwrap();
            let original = selected(ID);
            let seq = session
                .append(std::slice::from_ref(&original), true)
                .await
                .unwrap();
            if sealed {
                session.seal(None, 12).await.unwrap();
            }
            assert_named(&session, cipher, &[SELECTED_TURN_FEATURE]).await;
            assert_root_raised(&source);
            let version = session.head_version();
            session.close().await.unwrap();
            let export = Export::pinned(&store, &addr(), version, "durable", &key)
                .await
                .unwrap();
            let export = Export::decode(&export.encode(), &addr(), &key).unwrap();
            export.stage(&staged.0, &addr(), &key).await.unwrap();

            let class = destination.0.join("session-store-durable");
            let refused = export.activate_with_features(
                &staged.0,
                &class,
                &addr(),
                &key,
                &destination.0,
                &older(),
            );
            assert!(
                matches!(refused, Err(Error::Invalid(reason)) if reason.contains(SELECTED_TURN_FEATURE))
            );
            assert!(!class.exists());
            assert!(destination.features().is_empty());
            assert!(destination.format().is_none());
            export
                .activate(&staged.0, &class, &addr(), &key, &destination.0)
                .unwrap();
            assert_root_raised(&destination);

            let store = LocalBackend::for_state_root(&class, &destination.0);
            let session = Session::view(&store, addr(), &triple(), &key)
                .await
                .unwrap();
            assert_named(&session, cipher, &[SELECTED_TURN_FEATURE]).await;
            assert_queue(&session, &[(ID, Some(true))]).await;
            assert_eq!(
                session.find_id(IdKind::SubmissionId, ID).await.unwrap(),
                [(seq, original)]
            );
        }
    });
}
