use crate::backend::{BackendError, ObjectRangeFault};
use crate::session::{StoredMediaCopy, UploadLinkLookup};

use super::*;

cipher_tests!(
    media_copies_follow_naming_sequence_across_streams_and_revert,
    media_snapshot_is_bounded_fresh_and_immediate_across_many_blocks,
);

fn tool_object(record: &Record) -> &MediaObject {
    let Record::ToolReply(reply) = record else {
        panic!("expected a tool reply")
    };
    &reply.media[0]
}

fn naming_seqs(copies: &[StoredMediaCopy]) -> Vec<u64> {
    copies.iter().map(|copy| copy.record_seq).collect()
}

fn media_copies_follow_naming_sequence_across_streams_and_revert(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let key = deployment(cipher);
        let a = b"same bytes".as_slice();
        let gone = b"abandoned image".as_slice();
        let digest = image(a).sha256;
        let abandoned_digest = image(gone).sha256;
        let mut session = Session::create(&backend, addr(), triple(), &key, false)
            .await
            .unwrap();
        let (_, first) = photo_run(&mut session, "r0", 1, &[a]).await;
        let first = tool_object(&first);
        session
            .append_input_media(&[queued("same", &[a])], blocks(0, 0, &[a]), true)
            .await
            .unwrap();
        let Record::QueuedSend(mut changed) = queued("different-reference", &[a]) else {
            unreachable!()
        };
        let ContentBlock::Media(reference) = &mut changed.input[0].content[1] else {
            unreachable!()
        };
        reference.width = Some(2);
        let (alias, _) = session
            .append_input_media(&[Record::QueuedSend(changed)], blocks(0, 0, &[a]), true)
            .await
            .unwrap();
        // A revert requires an empty queue, but the ledger retains these acceptance records.
        let withdrawals = ["same", "different-reference"].map(|submission| {
            Record::Retraction(crate::record::Retraction {
                submission_id: submission.into(),
                failure: None,
                ended: None,
            })
        });
        session.append(&withdrawals, true).await.unwrap();
        let cut = session.next_seq() + 1;
        photo_run(&mut session, "r1", 5, &[]).await;
        session.seal(Some(cut), 0).await.unwrap();

        let tag = "c".repeat(64);
        let Record::RunStart(mut linked) = start("r2", "send-r2") else {
            unreachable!()
        };
        linked.run_choices = Some(serde_json::json!({"record": {"uploads": [{
            "tag": tag, "sha256": abandoned_digest, "bytes": gone.len(), "mime": "image/jpeg"
        }]}}));
        let Record::Input(mut media) = input("r2", "") else {
            unreachable!()
        };
        media.message = std::sync::Arc::new(photo_message("two files", &[a, gone]));
        let abandoned = session.message_id(2);
        let (linked_at, _) = session
            .append_input_media(
                &[
                    Record::RunStart(linked),
                    Record::Input(media),
                    facts(9, abandoned.clone()),
                    end("r2"),
                ],
                blocks(1, 0, &[a, gone]),
                true,
            )
            .await
            .unwrap();
        let second = linked_at + 1;
        let before = session.stored_records(&backend);
        let before_bound = session.next_seq() - 1;
        let before_snapshot = before.media_snapshot(before_bound);
        backend.trace_object_reads();
        let copies = session.stored_media_copies(&digest).await.unwrap();
        assert_eq!(naming_seqs(&copies), [first.seq, alias, second]);
        assert_eq!(copies[0].object, copies[1].object);
        assert_ne!(copies[0].object, copies[2].object);
        assert_eq!(copies[0].reference.width, Some(1));
        assert_eq!(copies[1].reference.width, Some(2));
        assert_eq!(before_snapshot.media_copies(&digest).unwrap(), copies);
        assert_eq!(
            before_snapshot
                .media_copies(&abandoned_digest)
                .unwrap()
                .len(),
            1
        );
        let reads = backend.take_object_read_trace();
        assert!(!reads.is_empty());
        assert!(reads.iter().all(|read| !read.name.contains("/a/")));
        for copy in &copies {
            assert_eq!(session.read_stored_media_copy(copy).await.unwrap(), a);
        }

        let resend = vec![
            start("r3", "send-r3"),
            input("r3", "try again"),
            facts(0, String::new()),
        ];
        assert!(matches!(
            session
                .revert(&abandoned, resend, None, 1000)
                .await
                .unwrap(),
            Reverted::Applied { ordinal: 9, .. }
        ));
        assert!(
            matches!(
                session.upload_link(&tag, 32).await.unwrap(),
                UploadLinkLookup::Found(_)
            ),
            "revert keeps the accepted send's ledger link"
        );
        assert!(session
            .stored_media_copies(&abandoned_digest)
            .await
            .unwrap()
            .is_empty());
        assert_eq!(
            naming_seqs(&session.stored_media_copies(&digest).await.unwrap()),
            [first.seq, alias]
        );
        let after = session.stored_records(&backend);
        let after = after.media_snapshot(session.next_seq() - 1);
        assert!(after.media_copies(&abandoned_digest).unwrap().is_empty());
        assert!(after.media_at(second).unwrap().is_empty());
        assert_eq!(
            naming_seqs(&after.media_copies(&digest).unwrap()),
            [first.seq, alias]
        );
        // The abandoned log still exists during the grace period. A pin on it still uses that
        // history, not the new log and directories selected by the revert.
        let old = before.media_snapshot(before_bound);
        assert_eq!(
            naming_seqs(&old.media_copies(&abandoned_digest).unwrap()),
            [second]
        );
    });
}

async fn text_run(session: &mut Session<&MemoryBackend>, ordinal: u64, text: &str) {
    let run = format!("text-{ordinal}");
    let mid = session.message_id(2);
    session
        .append(
            &[
                start(&run, &run),
                input(&run, text),
                facts(ordinal, mid),
                end(&run),
            ],
            true,
        )
        .await
        .unwrap();
}

fn media_snapshot_is_bounded_fresh_and_immediate_across_many_blocks(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let mut session = Session::create(&backend, addr(), triple(), &deployment(cipher), false)
            .await
            .unwrap();
        let bytes = b"a tool image".as_slice();
        let digest = image(bytes).sha256;
        let (_, first) = photo_run(&mut session, "r0", 1, &[bytes]).await;
        let first = tool_object(&first).seq;
        let text = "long input ".repeat(crate::segment::BLOCK_TARGET / 4);
        for ordinal in 5..=14 {
            text_run(&mut session, ordinal, &text).await;
        }
        let cut = session.next_seq() + 1;
        text_run(&mut session, 15, "keep this").await;
        let sealed = session.seal(Some(cut), 0).await.unwrap();
        let object = format!("{}/t", hex(&sealed.change.0));
        let key = session.key.frame_key();
        let layout = crate::session::stored::read_layout(&backend, &addr(), &object, &key)
            .await
            .unwrap()
            .unwrap();
        assert!(layout.index.blocks.len() >= 10);
        let (late_at, late_len) = layout.block_span(layout.index.blocks.len() - 1).unwrap();
        let late_range = late_at..late_at + late_len;

        text_run(&mut session, 16, "another open row").await;

        let records = session.stored_records(&backend);
        let through = session.next_seq() - 1;
        // Read open records through both paths before appending, so a reused map of the log's
        // offsets would miss the new record.
        assert!(!records
            .records_between(cut, through)
            .await
            .unwrap()
            .is_empty());
        let early = records.media_snapshot(through);
        backend.trace_object_reads();
        assert_eq!(naming_seqs(&early.media_at(first).unwrap()), [first]);
        let reads = backend.take_object_read_trace();
        assert!(reads.iter().any(|read| read.name == object));
        assert!(reads
            .iter()
            .all(|read| read.range.as_ref() != Some(&late_range)));
        assert_eq!(naming_seqs(&early.media_between(1).unwrap()), [first]);
        assert!(early.media_at(through).unwrap().is_empty());

        // Supply the second record's bytes first so the first record points forward to it.
        let media = blocks(1, 0, &[bytes])
            .into_iter()
            .chain(blocks(0, 0, &[bytes]))
            .collect();
        let (alias, _) = session
            .append_input_media(
                &[queued("alias", &[bytes]), queued("late", &[bytes])],
                media,
                true,
            )
            .await
            .unwrap();
        let later = alias + 1;
        assert!(early.media_at(later).unwrap().is_empty());
        assert_eq!(naming_seqs(&early.media_copies(&digest).unwrap()), [first]);
        let intermediate = records.media_snapshot(alias);
        assert!(intermediate.media_at(alias).unwrap().is_empty());
        assert_eq!(
            naming_seqs(&intermediate.media_between(1).unwrap()),
            [first]
        );
        let latest = records.media_snapshot(later);
        assert_eq!(naming_seqs(&latest.media_at(later).unwrap()), [later]);
        assert_eq!(latest.media_at(alias).unwrap()[0].object.seq, later);
        assert_eq!(
            naming_seqs(&latest.media_between(1).unwrap()),
            [first, alias, later]
        );
        assert_eq!(naming_seqs(&latest.media_between(later).unwrap()), [later]);

        for fault in [ObjectRangeFault::Failed, ObjectRangeFault::Pending] {
            backend.fault_object_range_once(&object, late_range.clone(), fault);
            backend.trace_object_reads();
            let failed = records.media_snapshot(later).media_between(1);
            assert!(matches!(
                failed,
                Err(SessionError::Backend(BackendError::Io(_)))
            ));
            let reads = backend.take_object_read_trace();
            let last = reads.last().unwrap();
            assert_eq!(last.name, object);
            assert_eq!(
                last.range.as_ref(),
                Some(&late_range),
                "the fault ran after earlier copies were noted"
            );
            assert_eq!(
                naming_seqs(&records.media_snapshot(later).media_between(1).unwrap()),
                [first, alias, later]
            );
        }
    });
}
