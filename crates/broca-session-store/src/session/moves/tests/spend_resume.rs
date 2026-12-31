use super::*;
use crate::session::tests::spend_resume::{pause, resume};
use broca_protocol::PauseReason;
use broca_records::floor::{KNOWN_FEATURES, SPEND_RESUME_FEATURE};

cipher_tests!(spending_resume_move_fences_destination_and_preserves_bytes);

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
