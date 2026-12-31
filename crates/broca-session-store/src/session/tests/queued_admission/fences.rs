use super::*;
use crate::frame::{FrameError, MAX_BODY};
use crate::log::{batch_count, LogError};
use crate::segment::{ledger_body_fits, MAX_BLOCK};

cipher_tests!(
    queued_admission_append_fence_precedes_the_record,
    queued_admission_oversized_records_refuse_before_fences,
    queued_admission_carry_is_checked_in_order_before_intent,
    queued_admission_oversized_checkpoint_aborts_without_losing_questions,
);

fn queued_admission_append_fence_precedes_the_record(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        session.append(&[opted_in()], true).await.unwrap();
        let before = AppendSnapshot::read(&session, &root).await;
        // The root floor can advance, but the writer cannot replace its actual head.
        let blocked = root.0.join("heads").join(&addr().0).join("head.tmp");
        std::fs::create_dir(&blocked).unwrap();
        let result = session.append(&[install(RUN, None)], true).await;
        assert!(
            matches!(
                result,
                Err(SessionError::Backend(crate::backend::BackendError::Io(_)))
            ),
            "{result:?}"
        );
        let after = AppendSnapshot::read(&session, &root).await;
        assert_eq!(after.head, before.head);
        assert_eq!(after.log, before.log);
        assert_eq!(after.state, before.state);
        assert!(!session.poisoned());
        let names = [ACCOUNT_WAIT_FEATURE, QUEUED_ADMISSION_FEATURE];
        assert_eq!(root.features(), names);
        assert_eq!(root.format().unwrap(), b"{\"floors\":{\"sessions\":32}}\n");
        std::fs::remove_dir(&blocked).unwrap();

        // At the log-sync barrier, the record bytes have reached the log but are not yet durable.
        #[cfg(feature = "fs-override")]
        let reached = {
            let (notify, reached) = std::sync::mpsc::channel();
            let path = root.0.clone();
            let version = before.head.1;
            crate::backend::before_next_log_sync_for_test(path.clone(), move || {
                let (bytes, at) = LocalBackend::new(&path)
                    .read_stored_head(&addr())
                    .unwrap()
                    .unwrap();
                let (head, _) = crate::head::open(&bytes, &deployment(cipher)).unwrap();
                assert!(at > version);
                assert_eq!(head.features, names);
                assert!(
                    broca_records::floor::read_floor(&path.join(FEATURE_FLOOR_FILENAME))
                        .unwrap()
                        .contains(QUEUED_ADMISSION_FEATURE)
                );
                notify.send(()).unwrap();
                Ok(())
            });
            reached
        };
        session.append(&[install(RUN, None)], true).await.unwrap();
        #[cfg(feature = "fs-override")]
        reached
            .try_recv()
            .expect("the append reached its log barrier");
        assert_named(&session, cipher, &names).await;
        session.close().await.unwrap();
    });
}

fn large_question(submission: &str, id: &str, previous: Option<&str>, len: usize) -> Record {
    let mut value = question_json(id);
    value["model"] = JsonValue::String("x".repeat(len));
    with_question_for(submission, value, previous)
}

#[test]
fn queued_admission_batch_count_refuses_before_fences() {
    let max = usize::from(u16::MAX);
    assert_eq!(batch_count(max).unwrap(), u16::MAX);
    assert!(matches!(batch_count(max + 1), Err(LogError::BatchTooLarge(n)) if n == max + 1));

    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(Cipher::None);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let before = AppendSnapshot::read(&session, &root).await;
        let mut batch = vec![event("quiet"); max + 1];
        batch[0] = hold(true, 1, None, 9);
        batch[1] = opted_in();
        batch[2] = install(RUN, None);
        let appended = session.append(&batch, true).await;
        let carried = session.seal_carrying(None, &carried(&batch), 11).await;
        for result in [appended.map(|_| ()), carried.map(|_| ())] {
            assert!(
                matches!(result, Err(SessionError::Log(LogError::BatchTooLarge(n))) if n == max + 1)
            );
        }
        assert_eq!(AppendSnapshot::read(&session, &root).await, before);
        assert!(!session.poisoned());
        session.append(&batch[..3], true).await.unwrap();
        session.close().await.unwrap();
    });
}

fn queued_admission_oversized_records_refuse_before_fences(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        for (len, fits_frame) in [(MAX_BLOCK - (32 << 10), true), (MAX_BODY, false)] {
            let big = large_question(SUBMISSION, RUN, None, len);
            let size = big.encode_body().len();
            assert_eq!(crate::frame::body_fits(size), fits_frame);
            assert!(!ledger_body_fits(size));
            assert_append_refused(
                &mut session,
                &root,
                &[hold(true, 1, None, 9), opted_in(), big],
                "record body is too large",
            )
            .await;
        }
        session
            .append(&[opted_in(), install(RUN, None)], true)
            .await
            .unwrap();
        session.close().await.unwrap();
    });
}

fn queued_admission_carry_is_checked_in_order_before_intent(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        session.append(&[opted_in()], true).await.unwrap();
        let before = AppendSnapshot::read(&session, &root).await;
        let (log, _) = session.open_log();
        let next_seq = session.next_seq();
        let too_big = large_question(SUBMISSION, NEXT, Some(SECOND), MAX_BLOCK - (32 << 10));
        let size = too_big.encode_body().len();
        assert!(size <= MAX_BODY && !ledger_body_fits(size));
        for (replacement, reason) in [
            (install(NEXT, Some(RUN)), "predecessor is not current"),
            (too_big, "record body is too large"),
        ] {
            let batch = [hold(true, 1, None, 9), install(SECOND, None), replacement];
            let result = session.seal_carrying(None, &carried(&batch), 10).await;
            assert!(
                matches!(result, Err(SessionError::QueuedAdmissionRefused(why)) if why == reason),
                "{result:?}"
            );
            assert_eq!(AppendSnapshot::read(&session, &root).await, before);
            assert_eq!(session.open_log().0, log);
            assert_eq!(session.next_seq(), next_seq);
            assert!(session.operations.open_change.is_none());
            assert!(!session.poisoned());
        }

        let replacement = install(NEXT, Some(SECOND));
        session
            .seal_carrying(
                None,
                &carried(&[install(SECOND, None), replacement.clone()]),
                11,
            )
            .await
            .unwrap();
        assert_ne!(session.open_log().0, log);
        let names = [ACCOUNT_WAIT_FEATURE, QUEUED_ADMISSION_FEATURE];
        assert_eq!(root.features(), names);
        assert_named(&session, cipher, &names).await;
        let expected = session.operations.queue.clone();
        session.close().await.unwrap();
        let session = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_eq!(session.operations.queue, expected);
        let (records, _, checkpoint) = session.read_open_log().await.unwrap();
        assert!(checkpoint.operational.queue[0].account_question.is_none());
        assert!(records.iter().any(|(_, record)| record == &replacement));
        let current = session.operations.queue[0]
            .account_question
            .as_ref()
            .unwrap();
        assert_eq!(
            current
                .validated(SUBMISSION, true)
                .unwrap()
                .admission
                .params
                .admission_id,
            NEXT
        );
        session.close().await.unwrap();
    });
}

fn queued_admission_oversized_checkpoint_aborts_without_losing_questions(cipher: Cipher) {
    block_on(async {
        let store = MemoryBackend::default();
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        // Each record fits on its own. The pending fields together exceed the checkpoint frame.
        for (submission, run) in [(SUBMISSION, RUN), ("sub-other-run", "other-run")] {
            let record = large_question(submission, run, None, MAX_BODY / 2);
            assert!(ledger_body_fits(record.encode_body().len()));
            session
                .append(&[opted_in_for(submission), record], true)
                .await
                .unwrap();
        }
        let expected = session.operations.queue.clone();
        let (log, _) = session.open_log();
        let before = store.read_head(&addr()).await.unwrap();
        let result = session.seal(None, 30).await;
        assert!(
            matches!(
                result,
                Err(SessionError::Log(LogError::Frame(FrameError::BodyTooLarge)))
            ),
            "{result:?}"
        );
        assert_eq!(store.read_head(&addr()).await.unwrap(), before);
        assert_eq!(store.log_names(&addr()), [log]);
        assert!(store.object_names(&addr()).is_empty());
        assert!(session.operations.open_change.is_none());
        assert!(!session.poisoned());
        assert_eq!(session.operations.queue, expected);
        session.append(&[event("after abort")], true).await.unwrap();
        session.close().await.unwrap();
        let session = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_eq!(session.operations.queue, expected);
        session.close().await.unwrap();
    });
}
