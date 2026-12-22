use broca_protocol::content::{ContentBlock, Message, Role};

use super::{build, groups, Segment, SegmentError, SegmentMeta};
use crate::codec::Id128;
use crate::frame::FrameKey;
use crate::keys::Cipher;
use crate::record::{Event, Input, Placement, Record};

cipher_tests!(
    every_record_reads_back_from_its_block,
    a_group_never_splits_across_blocks,
    a_segment_read_under_another_name_or_key_refuses,
    a_changed_or_moved_block_refuses,
    records_of_both_streams_or_out_of_order_refuse,
);

/// The test key in mode `cipher`.
fn key(cipher: Cipher) -> FrameKey {
    FrameKey::for_tests(cipher, 1, &[7; 32])
}

fn meta() -> SegmentMeta {
    SegmentMeta {
        session_id: Id128([1; 16]),
        created_at_ms: 10,
        prefixes: Vec::new(),
        leading: Some(b"leading state".to_vec()),
        trailer: None,
        log_start: None,
        placed_before: Vec::new(),
    }
}

fn input(text: &str) -> Record {
    Record::Input(Input {
        media: Vec::new(),
        run_id: "r".into(),
        placement: Placement::RunInput,
        message: std::sync::Arc::new(Message::new(
            Role::User,
            vec![ContentBlock::Text { text: text.into() }],
        )),
        written_at_ms: None,
        submission_id: None,
        notice: None,
        tags_v1: None,
        receipt_seq: None,
        pruned: Vec::new(),
    })
}

/// Many transcript records, each about `size` bytes, alternating user and assistant turns.
fn transcript(count: u64, size: usize) -> Vec<(u64, Record)> {
    (1..=count)
        .map(|seq| (seq * 2, input(&format!("{seq:04}{}", "x".repeat(size)))))
        .collect()
}

fn every_record_reads_back_from_its_block(cipher: Cipher) {
    let records = transcript(200, 400);
    let bytes = build(&key(cipher), b"objects/s/c/seg-1", &records, meta()).unwrap();
    let key = key(cipher);
    let segment = Segment::open(&bytes, &key, b"objects/s/c/seg-1").unwrap();
    assert!(
        segment.index.blocks.len() > 3,
        "{}",
        segment.index.blocks.len()
    );
    assert_eq!(segment.index.leading.as_ref().unwrap().0, b"leading state");
    for (seq, record) in &records {
        assert_eq!(segment.find(*seq).unwrap().as_ref(), Some(record));
        // Odd seqs fall between records and are absent.
        assert_eq!(segment.find(seq + 1).unwrap(), None);
    }
    assert_eq!(segment.find(1).unwrap(), None);
    let all: Vec<_> = (0..segment.index.blocks.len())
        .flat_map(|block| segment.block(block).unwrap())
        .collect();
    assert_eq!(all, records);
}

fn a_group_never_splits_across_blocks(cipher: Cipher) {
    // A user input, then records that join its group: none starts a block.
    let mut records = vec![(1, input("start"))];
    for seq in 2..40 {
        records.push((
            seq,
            Record::ResultAppend(crate::record::ResultAppend {
                send_id: None,
                run_id: "r".into(),
                tool_call_id: broca_protocol::ToolCallId(format!("c{seq}")),
                text: "y".repeat(1_000),
                notice: None,
                written_at_ms: None,
                ride: None,
            }),
        ));
    }
    records.push((40, input("next")));
    assert_eq!(groups(&records), vec![0..39, 39..40]);
    let bytes = build(&key(cipher), b"n", &records, meta()).unwrap();
    let key = key(cipher);
    let segment = Segment::open(&bytes, &key, b"n").unwrap();
    // The 39-record group is larger than a block, so it is a block of its own.
    assert_eq!(segment.index.blocks.len(), 2);
    assert_eq!(segment.index.blocks[0].records, 39);
}

/// A group no block can hold (65 records of 1 MiB joining one input) is refused, never sealed
/// into a block the reader would refuse.
#[test]
fn a_group_too_large_for_a_block_is_refused() {
    let mut records = vec![(1, input("start"))];
    for seq in 2..67 {
        records.push((
            seq,
            Record::ResultAppend(crate::record::ResultAppend {
                send_id: None,
                run_id: "r".into(),
                tool_call_id: broca_protocol::ToolCallId(format!("c{seq}")),
                text: "y".repeat(1 << 20),
                notice: None,
                written_at_ms: None,
                ride: None,
            }),
        ));
    }
    assert_eq!(groups(&records).len(), 1);
    assert!(matches!(
        build(&key(Cipher::None), b"n", &records, meta()),
        Err(SegmentError::BadRecords(_))
    ));
}

/// Facts for `ordinal`, as a writer places them after its messages.
fn facts(ordinal: u64) -> Record {
    Record::EntryFacts(std::sync::Arc::new(crate::record::EntryFacts {
        send_id: None,
        named_speaker: None,
        kept_notice: None,
        client_message_id: None,
        sender: None,
        marks: None,
        no_display_facts: None,
        reasoning_summaries: Vec::new(),
        rich_ui: None,
        reply_method: None,
        imported_display: None,
        runner_tag_base: None,
        legacy_view_seq: None,
        ordinal,
        written_at_ms: None,
        tag_base: 0,
        notice: None,
        usage: None,
        generated_under: None,
        native: false,
        render_tags: false,
        clean_reply: false,
        mid: format!("g1.{ordinal}"),
        run_id: None,
        created_at_ms: None,
        delivery_mode: None,
        delivery_tool_call_id: None,
        notices: Vec::new(),
    }))
}

#[test]
fn messages_placed_together_share_a_group_with_their_facts() {
    // A run's two input messages come before both their facts, so neither message may start a
    // block of its own before its facts arrive. The next message, owed nothing earlier, starts a
    // group again.
    let records = vec![
        (1, input("system")),
        (2, input("user")),
        (3, facts(1)),
        (4, facts(2)),
        (5, input("next")),
        (6, facts(3)),
    ];
    assert_eq!(groups(&records), vec![0..4, 4..6]);
}

fn a_segment_read_under_another_name_or_key_refuses(cipher: Cipher) {
    let records = transcript(50, 400);
    let bytes = build(&key(cipher), b"name-a", &records, meta()).unwrap();
    let key = key(cipher);
    assert!(matches!(
        Segment::open(&bytes, &key, b"name-b"),
        Err(SegmentError::Authentication)
    ));
    // Another key: other key bytes for an encrypted segment, another key id for a plain one,
    // which has no key bytes, and a key of the other mode for either. Each fails the units'
    // check, and nothing reads a unit in a mode other than its key's.
    let others = match cipher {
        Cipher::XChaCha20Poly1305 => [
            FrameKey::new(1, &[8; 32]),
            FrameKey::for_tests(Cipher::None, 1, &[7; 32]),
        ],
        Cipher::None => [
            FrameKey::for_tests(Cipher::None, 2, &[7; 32]),
            FrameKey::new(1, &[7; 32]),
        ],
    };
    for other in &others {
        assert!(matches!(
            Segment::open(&bytes, other, b"name-a"),
            Err(SegmentError::Authentication)
        ));
    }
}

fn a_changed_or_moved_block_refuses(cipher: Cipher) {
    let records = transcript(200, 400);
    let bytes = build(&key(cipher), b"n", &records, meta()).unwrap();
    let key = key(cipher);
    let segment = Segment::open(&bytes, &key, b"n").unwrap();
    let first = segment.index.blocks[0].clone();
    let second = segment.index.blocks[1].clone();

    let mut changed = bytes.clone();
    changed[first.offset as usize + 30] ^= 1;
    let segment = Segment::open(&changed, &key, b"n").unwrap();
    assert!(matches!(
        segment.block(0),
        Err(SegmentError::Authentication)
    ));

    // Swap the first two blocks' bytes when they are the same length, or overwrite the
    // second with the first: either way block 1 now holds block 0's sealed bytes.
    let mut moved = bytes.clone();
    let source = bytes[first.offset as usize..(first.offset + first.len) as usize].to_vec();
    if first.len == second.len {
        moved[second.offset as usize..(second.offset + second.len) as usize]
            .copy_from_slice(&source);
        let segment = Segment::open(&moved, &key, b"n").unwrap();
        assert!(matches!(
            segment.block(1),
            Err(SegmentError::Authentication)
        ));
    }

    // A changed header changes what every unit authenticates.
    let mut header = bytes.clone();
    header[12] ^= 1;
    assert!(Segment::open(&header, &key, b"n").is_err());
}

fn records_of_both_streams_or_out_of_order_refuse(cipher: Cipher) {
    let ledger = Record::Event(Event {
        name: "e".into(),
        run_id: None,
        body: None,
    });
    assert!(matches!(
        build(&key(cipher), b"n", &[(1, input("a")), (2, ledger)], meta()),
        Err(SegmentError::BadRecords(_))
    ));
    assert!(matches!(
        build(
            &key(cipher),
            b"n",
            &[(2, input("a")), (1, input("b"))],
            meta()
        ),
        Err(SegmentError::BadRecords(_))
    ));
}
