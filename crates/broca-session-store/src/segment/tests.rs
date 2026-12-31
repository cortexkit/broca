use broca_protocol::content::{ContentBlock, Message, Role};

use super::{
    archive_groups, build, build_archive, build_blocks, groups, Segment, SegmentError, SegmentMeta,
};
use crate::codec::Id128;
use crate::frame::FrameKey;
use crate::keys::Cipher;
use crate::record::{Event, Input, Placement, Record};

cipher_tests!(
    every_record_reads_back_from_its_block,
    a_group_never_splits_across_blocks,
    an_archive_never_splits_a_tool_turn_however_small_its_blocks,
    a_segment_read_under_another_name_or_key_refuses,
    a_changed_or_moved_block_refuses,
    records_of_both_streams_or_out_of_order_refuse,
    queued_admission_in_a_sealed_block_reports_decode_damage,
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

fn queued_admission_in_a_sealed_block_reports_decode_damage(cipher: Cipher) {
    use crate::codec::{Raw, Value};
    use crate::record::{AccountQuestion, QueuedAdmission};

    let question = include_str!("../record/account_question/account_question.golden.json");
    let record = Record::QueuedAdmission(QueuedAdmission {
        // The question names another run. The block authenticates, but record decoding fails.
        submission_id: "sub-another-run".into(),
        previous_id: None,
        question: Box::new(
            AccountQuestion::read(Raw::Len(question.trim_end().as_bytes())).unwrap(),
        ),
    });
    let key = key(cipher);
    let name = b"objects/s/c/queued-admission";
    let bytes = build(&key, name, &[(1, record)], meta()).unwrap();
    let segment = Segment::open(&bytes, &key, name).unwrap();
    let error = segment.find(1).unwrap_err();
    assert!(matches!(error, SegmentError::Decode(error) if error.at == "QueuedAdmission.question"));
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
        turn_end_word: None,
        imported_display: None,
        changed_by: Vec::new(),
        reply_cleaning: None,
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

/// A row an import wrote, as an input record of its own.
fn imported(role: Role, content: Vec<ContentBlock>) -> Record {
    let Record::Input(mut record) = input("") else {
        unreachable!("`input` builds an input");
    };
    record.placement = Placement::Imported;
    record.message = std::sync::Arc::new(Message::new(role, content));
    Record::Input(record)
}

fn text(text: &str) -> ContentBlock {
    ContentBlock::Text { text: text.into() }
}

fn call(id: &str) -> ContentBlock {
    serde_json::from_value(serde_json::json!({
        "type": "tool_call", "tool_call_id": id, "tool_name": "read", "input": {}
    }))
    .unwrap()
}

fn result(id: &str, output: &str) -> ContentBlock {
    serde_json::from_value(serde_json::json!({
        "type": "tool_result", "tool_call_id": id,
        "output": {"kind": "text", "text": output}, "is_error": false
    }))
    .unwrap()
}

/// `rows` as an import writes them: each input followed by its facts.
fn import(rows: Vec<Record>) -> Vec<(u64, Record)> {
    rows.into_iter()
        .zip(1..)
        .flat_map(|(row, ordinal)| [row, facts(ordinal)])
        .zip(1..)
        .map(|(record, seq)| (seq, record))
        .collect()
}

/// Two calls answered by a tool row and by a user row that also says something, between two
/// plain user rows. The result in the user row fills a block of its own.
fn answered_by_a_user_row() -> Vec<(u64, Record)> {
    import(vec![
        imported(Role::User, vec![text("ask")]),
        imported(Role::Assistant, vec![call("a"), call("b")]),
        imported(Role::Tool, vec![result("a", "one")]),
        imported(
            Role::User,
            vec![result("b", &"two ".repeat(5_000)), text("and more")],
        ),
        imported(Role::User, vec![text("next")]),
    ])
}

/// Sessions that aren't archives keep the groups and the bytes they had before archives existed.
/// The digest was taken from a build without them. It also covers zstd's output, so an upgrade
/// of zstd may change it, but never the groups or the records of each block.
#[test]
fn a_session_that_is_no_archive_keeps_its_groups_and_sealed_bytes() {
    use sha2::Digest as _;
    let records = answered_by_a_user_row();
    assert_eq!(groups(&records), vec![0..2, 2..6, 6..8, 8..10]);
    let key = key(Cipher::None);
    let bytes = build(&key, b"n", &records, meta()).unwrap();
    let segment = Segment::open(&bytes, &key, b"n").unwrap();
    let blocks: Vec<(u64, u64)> = segment
        .index
        .blocks
        .iter()
        .map(|block| (block.first_seq, block.records))
        .collect();
    assert_eq!(blocks, [(1, 6), (7, 2), (9, 2)]);
    assert_eq!(
        crate::codec::hex(&sha2::Sha256::digest(&bytes)),
        "f4c75084dadd35eb320426531eddcde2f16a699bb2f6bf8627b832e9b7b290c7"
    );
}

/// In an archive an imported user row that carries results stays with the calls it answers. A
/// user row that carries none starts a group, and so does one a run placed.
#[test]
fn an_archive_groups_an_imported_user_row_with_the_calls_it_answers() {
    let mut records = answered_by_a_user_row();
    assert_eq!(archive_groups(&records), vec![0..2, 2..8, 8..10]);
    let Record::Input(row) = &mut records[6].1 else {
        panic!("the user row with a result");
    };
    row.placement = Placement::RunInput;
    assert_eq!(archive_groups(&records), groups(&records));
    let bytes = build_archive(&key(Cipher::None), b"n", &records, meta()).unwrap();
    assert_eq!(
        bytes,
        build(&key(Cipher::None), b"n", &records, meta()).unwrap()
    );
}

/// With a target every group is past, each block holds one group: every plain row and every
/// tool turn alone, whatever answers its calls.
fn an_archive_never_splits_a_tool_turn_however_small_its_blocks(cipher: Cipher) {
    let records = import(vec![
        imported(Role::User, vec![text("ask")]),
        // Answered on the row itself.
        imported(Role::Assistant, vec![call("a"), result("a", "inline")]),
        // Never answered.
        imported(Role::Assistant, vec![call("a")]),
        imported(Role::User, vec![text("again")]),
        // Answered by a user row, then a tool row, then another user row.
        imported(Role::Assistant, vec![call("a"), call("b"), call("c")]),
        imported(Role::User, vec![result("c", "three"), text("said")]),
        imported(Role::Tool, vec![result("a", "one")]),
        imported(Role::User, vec![text("said"), result("b", "two")]),
        imported(Role::User, vec![text("next")]),
        imported(Role::Assistant, vec![text("done")]),
    ]);
    let key = key(cipher);
    let bytes = build_blocks(&key, b"n", &records, meta(), archive_groups, 1).unwrap();
    let segment = Segment::open(&bytes, &key, b"n").unwrap();
    let blocks: Vec<u64> = segment.index.blocks.iter().map(|b| b.records).collect();
    assert_eq!(blocks, [2, 2, 2, 2, 8, 2, 2]);
    let read: Vec<_> = (0..blocks.len())
        .flat_map(|block| segment.block(block).unwrap())
        .collect();
    assert_eq!(read, records);
}

/// A turn whose results lie in user rows is one group in an archive, so past what a block can
/// hold it is refused as any other turn is.
#[test]
fn an_archive_refuses_a_tool_turn_too_large_for_a_block() {
    let large = "y".repeat(33 << 20);
    let records = import(vec![
        imported(Role::Assistant, vec![call("a"), call("b")]),
        imported(Role::User, vec![result("a", &large)]),
        imported(Role::User, vec![result("b", &large)]),
    ]);
    assert!(matches!(
        build_archive(&key(Cipher::None), b"n", &records, meta()),
        Err(SegmentError::BadRecords(
            "a group of records too large for one block"
        ))
    ));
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

#[test]
fn queued_admission_ledger_body_limits_include_the_group_overhead() {
    assert!(super::ledger_body_fits(super::MAX_GROUP - 16));
    assert!(!super::ledger_body_fits(super::MAX_GROUP - 15));
    assert!(crate::frame::body_fits(crate::frame::MAX_BODY));
    assert!(!crate::frame::body_fits(crate::frame::MAX_BODY + 1));
    assert!(!super::ledger_body_fits(crate::frame::MAX_BODY));
}
