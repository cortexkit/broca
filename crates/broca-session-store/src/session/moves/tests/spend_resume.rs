use super::*;
use crate::session::tests::spend_resume::{pause, resume};
use broca_protocol::PauseReason;
use broca_records::floor::{KNOWN_FEATURES, SPEND_RESUME_FEATURE};

cipher_tests!(spending_resume_move_fences_destination_and_preserves_bytes);
cipher_tests!(spending_resume_backup_with_earlier_head);

fn spending_resume_backup_with_earlier_head(cipher: Cipher) {
    use crate::session::restore::{self, Finding, Restored};
    use std::fs;

    block_on(async {
        for (sealed, terminal) in [(false, false), (false, true), (true, false), (true, true)] {
            let key = DeploymentKey::new(7, &[4; 32]).creating(cipher);
            let source = Root::new();
            let store = LocalBackend::new(&source.0);
            let mut session = Session::create(&store, addr(), triple(), &key, false)
                .await
                .unwrap();
            let run = "restored";
            let prev = session
                .append(
                    &[
                        Record::RunStart(Box::new(RunStart {
                            run_id: run.into(),
                            ..fixture_run_start(vec![])
                        })),
                        pause(run, PauseReason::SpendLimit),
                    ],
                    true,
                )
                .await
                .unwrap()
                + 1;
            let (prior, _) = store.read_stored_head(&addr()).unwrap().unwrap();
            let marker = resume(run, prev, Some(terminal));
            let mut rows = vec![marker.clone()];
            if terminal {
                rows.push(Record::RunEnd(RunEnd {
                    run_id: run.into(),
                    reason: RunFinishReason::Cancelled,
                    usage: None,
                    ts_ms: None,
                    retries_used: 0,
                    interrupt_reason: None,
                    error: None,
                }));
            }
            let at = session.append(&rows, true).await.unwrap();
            if sealed {
                session.seal(None, 100).await.unwrap();
            }
            drop(session);
            let (bytes, version) = store.read_stored_head(&addr()).unwrap().unwrap();
            let (mut current, data_key) = head::open(&bytes, &key).unwrap();
            assert!(current.names(SPEND_RESUME_FEATURE));
            // A backup may pair a stale head with a later log. For a sealed
            // segment, keep its reference and remove only the format name.
            let stale = if sealed {
                current.features.retain(|name| name != SPEND_RESUME_FEATURE);
                head::seal(&current, &data_key)
            } else {
                prior
            };
            store
                .write_head(&addr(), &stale, Some(version), version + 1)
                .await
                .unwrap();
            // The chat header travels with the messages to the receiving computer.
            // The source computer's installer files do not, so the header must name the format.
            assert!(matches!(
                restore::check_staged(&store, &addr(), &key).await.unwrap(),
                Some(Finding::Refused(_))
            ));
            assert!(matches!(
                restore::check(&store, &addr(), &key).await.unwrap(),
                Some(Finding::Lacks(_))
            ));
            drop(store);
            let backup = Root::new();
            fs::rename(&source.0, &backup.0).unwrap();
            let number = backup.0.join(FORMAT_FLOOR_FILENAME);
            let names = backup.0.join(FEATURE_FLOOR_FILENAME);
            fs::remove_file(&number).unwrap();
            fs::remove_file(&names).unwrap();
            let store = LocalBackend::new(&backup.0);
            assert!(matches!(
                restore::check(&store, &addr(), &key).await.unwrap(),
                Some(Finding::Lacks(_))
            ));
            assert!(!number.exists() && !names.exists());
            let result = restore::restore(&store, &addr(), &key, 200).await.unwrap();
            assert!(
                matches!(
                    result,
                    Restored::Repaired {
                        written: Some(_),
                        cut: None,
                        ..
                    }
                ),
                "{result:?}"
            );
            let view = Session::view(&store, addr(), &triple(), &key)
                .await
                .unwrap();
            assert_eq!(view.ledger_record(at).await.unwrap(), Some(marker));
            assert!(view.head().names(SPEND_RESUME_FEATURE));
            assert!(read_floor(&names).unwrap().contains(SPEND_RESUME_FEATURE));
            assert_eq!(
                fs::read(number).unwrap(),
                b"{\"floors\":{\"sessions\":39}}\n"
            );
            assert_eq!(restore::check(&store, &addr(), &key).await.unwrap(), None);
            assert_eq!(
                restore::check_staged(&store, &addr(), &key).await.unwrap(),
                None
            );
        }
    });
}

fn spending_resume_move_fences_destination_and_preserves_bytes(cipher: Cipher) {
    block_on(async {
        let key = DeploymentKey::new(7, &[4; 32]).creating(cipher);
        let source = Root::new();
        let store = LocalBackend::new(&source.0);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let mut marked_rows = Vec::new();
        for (run, terminal) in [("live", false), ("closing", true)] {
            let start = RunStart {
                run_id: run.into(),
                ..fixture_run_start(vec![])
            };
            let prev = session
                .append(
                    &[
                        Record::RunStart(Box::new(start)),
                        pause(run, PauseReason::SpendLimit),
                    ],
                    true,
                )
                .await
                .unwrap()
                + 1;
            let marked = resume(run, prev, Some(terminal));
            let end = Record::RunEnd(RunEnd {
                run_id: run.into(),
                reason: RunFinishReason::Cancelled,
                usage: None,
                ts_ms: None,
                retries_used: 0,
                interrupt_reason: None,
                error: None,
            });
            if terminal {
                session.append(&[marked.clone(), end], true).await.unwrap();
            } else {
                session
                    .append(std::slice::from_ref(&marked), true)
                    .await
                    .unwrap();
                session.append(&[end], true).await.unwrap();
                session.seal(None, 100).await.unwrap();
            }
            marked_rows.push((prev + 1, marked));
        }
        session.close().await.unwrap();
        let source_head = store.read_head(&addr()).await.unwrap().unwrap();
        let export = Export::pinned(&store, &addr(), source_head.1, "durable", &key)
            .await
            .unwrap();
        let staging = Root::new();
        let destination = Root::new();
        export.stage(&staging.0, &addr(), &key).await.unwrap();
        let moved = LocalBackend::new(&destination.0);
        let features = destination.0.join(FEATURE_FLOOR_FILENAME);
        let format = destination.0.join(FORMAT_FLOOR_FILENAME);
        let older: Vec<_> = KNOWN_FEATURES
            .iter()
            .copied()
            .filter(|name| *name != SPEND_RESUME_FEATURE)
            .collect();
        let error = export
            .activate_with_features(
                &staging.0,
                &destination.0,
                &addr(),
                &key,
                &destination.0,
                &older,
            )
            .unwrap_err();
        assert!(format!("{error:?}").contains(SPEND_RESUME_FEATURE));
        assert!(!format.exists());
        assert!(!features.exists());

        // An unwritable format floor prevents even the first session file from being published.
        std::fs::create_dir_all(&format).unwrap();
        assert!(export
            .activate(&staging.0, &destination.0, &addr(), &key, &destination.0)
            .is_err());
        assert!(moved.read_head(&addr()).await.unwrap().is_none());
        assert!(!destination.0.join("logs").exists());
        assert!(!destination.0.join("objects").exists());
        assert!(!features.exists());
        std::fs::remove_dir(&format).unwrap();

        // Stop at the first installation step: both floors must already be published.
        super::super::files::stops::after(&destination.0, Some(0));
        let result = export.activate(&staging.0, &destination.0, &addr(), &key, &destination.0);
        super::super::files::stops::after(&destination.0, None);
        assert!(format!("{:?}", result.unwrap_err()).contains("activation was stopped"));
        assert!(read_floor(&features)
            .unwrap()
            .contains(SPEND_RESUME_FEATURE));
        assert_eq!(
            std::fs::read(&format).unwrap(),
            b"{\"floors\":{\"sessions\":39}}\n"
        );
        assert!(moved.read_head(&addr()).await.unwrap().is_none());

        export
            .activate(&staging.0, &destination.0, &addr(), &key, &destination.0)
            .unwrap();
        assert_eq!(
            moved.read_head(&addr()).await.unwrap().unwrap(),
            source_head
        );
        for (path, expected) in &export.files {
            assert_eq!(
                std::fs::read(destination.0.join(path)).unwrap(),
                *expected,
                "{path}"
            );
        }
        let reopened = Session::view(&moved, addr(), &triple(), &key)
            .await
            .unwrap();
        assert!(reopened.head().names(SPEND_RESUME_FEATURE));
        for (seq, expected) in marked_rows {
            assert_eq!(reopened.ledger_record(seq).await.unwrap(), Some(expected));
        }
    });
}
