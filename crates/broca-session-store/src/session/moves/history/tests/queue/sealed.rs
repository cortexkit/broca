use super::*;
use crate::{
    checkpoint::Checkpoint,
    log::{self, LogEncoder},
    session::{chain_base, log_bind, Carry},
};

cipher_tests!(incoming_queue_counts_only_equal_ledger_copies_once);

fn incoming_queue_counts_only_equal_ledger_copies_once(cipher: Cipher) {
    block_on(async {
        let fixture = Fixture::new(cipher);
        let seed = fixture.empty().await;
        let root = Root::new();
        let store = fixture.install(&seed, &root).await;
        let mut session = fixture.open(&store).await;
        let records = [order(), queued(), retract(false, None)];
        let ledger_before_copy = session.encoder.last().ledger;
        let first = session.append(&records, true).await.unwrap();
        let restored = fixture.export(&store).await;
        session.seal(None, 100).await.unwrap();
        let sealed = fixture.export(&store).await;
        fixture
            .check("current seal", &sealed, &restored, Preserved)
            .await;

        // Model the older layout: a real sealed segment and its checkpoint, with authenticated
        // open copies of the ledger batch. Current seals do not write same-sequence ledger copies.
        let (head, key, _) = sealed
            .open_head(&fixture.addr, &fixture.deployment)
            .unwrap();
        let frame_key = key.frame_key();
        let open = head.open_log.unwrap();
        let path = format!(
            "logs/{}/{}",
            fixture.addr.0,
            crate::codec::hex(&open.change.0)
        );
        let bind = log_bind(&head.session_id, &open.change);
        let log = log::read(
            &sealed.files[&path],
            &frame_key,
            &bind,
            open.synced_len,
            chain_base,
        )
        .unwrap();
        assert!(log.records.is_empty());
        // The checkpoint still covers the sealed batch. Its ledger back-link must name the
        // record before the copied batch rather than the seal's later change intent.
        let mut checkpoint = Checkpoint::decode(&log.checkpoint).unwrap();
        checkpoint.ledger_base = ledger_before_copy;
        let checkpoint = checkpoint.encode();
        let base = chain_base(&checkpoint).unwrap();
        for (equal, expected) in [(true, Preserved), (false, Different)] {
            let mut export = fixture.copy(&sealed);
            let mut encoder = LogEncoder::new(frame_key.clone(), bind.clone(), head.next_seq, base);
            let mut bytes = encoder
                .checkpoint(&checkpoint)
                .unwrap()
                .into_written(&mut encoder);
            let mut open_records = records.clone();
            if !equal {
                let Record::QueuedSend(send) = &mut open_records[1] else {
                    unreachable!()
                };
                send.send_id = Some("different copy".into());
            }
            let copies: Vec<_> = (first..).zip(&open_records).collect();
            bytes.extend(
                encoder
                    .copy_batch(&copies)
                    .unwrap()
                    .into_written(&mut encoder),
            );
            export.files.insert(path.clone(), bytes);
            let view = export
                .checked_history(&fixture.addr, &fixture.deployment)
                .await
                .unwrap();
            let mut reads = Vec::new();
            view.visit_records(|seq, record| {
                if seq == first + 1 {
                    if let Record::QueuedSend(send) = record {
                        reads.push(send.send_id.as_deref() == Some("send"));
                    }
                }
            })
            .await
            .unwrap();
            assert_eq!(reads, [true, equal]);
            fixture
                .check(
                    "original-sequence ledger copy",
                    &export,
                    &restored,
                    expected,
                )
                .await;
            fixture
                .check(
                    "original-sequence ledger copy on restored side",
                    &restored,
                    &export,
                    expected,
                )
                .await;
        }

        let carry = Carry {
            records: &records[1..2],
            window_repetition: None,
        };
        session.seal_carrying(None, &carry, 200).await.unwrap();
        session.close().await.unwrap();
        let carried = fixture.export(&store).await;
        let view = carried
            .checked_history(&fixture.addr, &fixture.deployment)
            .await
            .unwrap();
        let mut seqs = Vec::new();
        view.visit_records(|seq, record| {
            if matches!(record, Record::QueuedSend(_)) {
                seqs.push(seq);
            }
        })
        .await
        .unwrap();
        assert_eq!(seqs.len(), 2);
        assert!(seqs[0] < seqs[1]);
        fixture
            .check(
                "fresh-sequence ledger carry",
                &carried,
                &restored,
                Different,
            )
            .await;
    });
}
