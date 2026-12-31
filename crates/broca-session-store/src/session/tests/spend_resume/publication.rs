use super::*;
use crate::backend::BackendError;
use broca_records::floor::FORMAT_FLOOR_FILENAME;

cipher_tests!(
    spending_resume_publication_stops_at_failed_root_and_head,
    spending_resume_publication_precedes_log_and_fold_failures,
);

#[cfg(feature = "fs-override")]
cipher_tests!(spending_resume_publication_failed_sync_keeps_only_whole_batches);

fn spending_resume_publication_stops_at_failed_root_and_head(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let mut session = paused(&store, cipher).await;
        let before = snapshot(&session, &root).await;
        let batch = [resume(RUN, before.next - 1, Some(true)), run_end(RUN)];
        let floor = root.0.join(FORMAT_FLOOR_FILENAME);
        std::fs::remove_file(&floor).unwrap();
        std::fs::create_dir(&floor).unwrap();
        assert!(matches!(
            session.append(&batch, true).await,
            Err(SessionError::Backend(BackendError::Io(_)))
        ));
        std::fs::remove_dir(&floor).unwrap();
        std::fs::write(&floor, before.format.as_ref().unwrap()).unwrap();
        assert_eq!(snapshot(&session, &root).await, before);
        assert!(!session.head().names(SPEND_RESUME_FEATURE));
        assert!(!session.poisoned());

        // Advance the stored head version without changing its bytes so the head publication
        // fences this writer. The root raise is independent and must already have happened.
        let (head, version) = before.head.unwrap();
        let competing = store
            .write_head(&addr(), &head, Some(version), version + 1)
            .await
            .unwrap();
        assert!(matches!(
            session.append(&batch, true).await,
            Err(SessionError::Backend(BackendError::Fenced))
        ));
        assert_eq!(
            store.read_head(&addr()).await.unwrap(),
            Some((head, competing))
        );
        assert_eq!(log_bytes(&session).await, before.bytes);
        assert_eq!(state(&session), before.state);
        assert_eq!(session.next_seq(), before.next);
        assert!(!session.head().names(SPEND_RESUME_FEATURE));
        assert!(!session.poisoned());
        assert_eq!(
            root.features(),
            [SPEND_RESUME_FEATURE, RECORD_FIELDS_FEATURE_V6]
        );
        assert_eq!(root.format().unwrap(), b"{\"floors\":{\"sessions\":39}}\n");
    });
}

fn spending_resume_publication_precedes_log_and_fold_failures(cipher: Cipher) {
    block_on(async {
        for fold_failure in [false, true] {
            let root = Root::new();
            let store = LocalBackend::new(&root.0);
            let mut session = paused(&store, cipher).await;
            let before = snapshot(&session, &root).await;
            let mut batch = vec![resume(RUN, before.next - 1, Some(true)), run_end(RUN)];
            let (log, length) = before.log;
            let path = root
                .0
                .join("logs")
                .join(&addr().0)
                .join(crate::codec::hex(&log.0));
            let mut expected = before.bytes.clone();
            if fold_failure {
                // The batch passes the resume-mark check but names a message the conversation
                // doesn't have.
                batch.push(entry_facts(Some(RUN), 999));
            } else {
                use std::io::Write as _;
                // The expected-length check refuses this batch before it can write any bytes.
                let mut file = std::fs::OpenOptions::new()
                    .append(true)
                    .open(&path)
                    .unwrap();
                file.write_all(&[0x5a]).unwrap();
                expected.push(0x5a);
            }
            let error = session.append(&batch, true).await.unwrap_err();
            if fold_failure {
                assert!(
                    matches!(error, SessionError::Fold(ref detail) if detail.contains("FactsWithoutEntry(999)")),
                    "{error:?}"
                );
            } else {
                assert!(
                    matches!(error, SessionError::Backend(BackendError::Fenced)),
                    "{error:?}"
                );
            }
            assert!(session.poisoned());
            assert!(matches!(
                session
                    .append(&[event("refused by poisoned writer")], true)
                    .await,
                Err(SessionError::Poisoned)
            ));
            assert_eq!(log_bytes(&session).await, expected);
            assert_eq!(session.next_seq(), before.next);
            let names = [SPEND_RESUME_FEATURE, RECORD_FIELDS_FEATURE_V6];
            super::super::session_hold::assert_named(&session, cipher, &names).await;
            assert_eq!(root.features(), names);
            assert_eq!(root.format().unwrap(), b"{\"floors\":{\"sessions\":39}}\n");
            drop(session);
            drop(store);
            if !fold_failure {
                std::fs::OpenOptions::new()
                    .write(true)
                    .open(&path)
                    .unwrap()
                    .set_len(length)
                    .unwrap();
            }
            let fresh = LocalBackend::new(&root.0);
            let reopened = Session::view(&fresh, addr(), &triple(), &deployment(cipher))
                .await
                .unwrap();
            assert!(reopened.head().names(SPEND_RESUME_FEATURE));
            assert_eq!(reopened.ledger_record(before.next).await.unwrap(), None);
        }
    });
}

#[cfg(feature = "fs-override")]
fn spending_resume_publication_failed_sync_keeps_only_whole_batches(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let mut session = paused(&store, cipher).await;
        let next = session.next_seq();
        let batch = [resume(RUN, next - 1, Some(true)), run_end(RUN)];
        crate::backend::before_next_log_sync_for_test(root.0.clone(), || {
            Err(std::io::Error::other("stop before spending resume sync"))
        });
        let error = session.append(&batch, true).await.unwrap_err();
        assert!(
            matches!(error, SessionError::Backend(BackendError::Io(ref e)) if e.to_string() == "stop before spending resume sync"),
            "{error:?}"
        );
        assert!(session.poisoned());
        drop(session);
        drop(store);
        let fresh = LocalBackend::new(&root.0);
        let reopened = Session::view(&fresh, addr(), &triple(), &deployment(cipher))
            .await
            .unwrap();
        assert!(reopened.head().names(SPEND_RESUME_FEATURE));
        let rows = reopened.records_between(next, next + 1).await.unwrap();
        if !rows.is_empty() {
            assert_eq!(
                rows,
                vec![(next, batch[0].clone()), (next + 1, batch[1].clone())]
            );
            let open = reopened.place().open_log().await.unwrap();
            assert!(open
                .batches
                .iter()
                .any(|b| b.len() == 2 && open.records[b.start].0 == next));
        }
    });
}
