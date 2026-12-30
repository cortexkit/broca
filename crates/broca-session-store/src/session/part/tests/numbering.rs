//! The part numbers of an archive's rows, as a sealed part and as the session itself answer them.

use broca_protocol::content::{Message, Role};
use broca_protocol::tags::{compaction::numbered_parts, exposed_part_text, ReplyCleaning};
use futures::executor::block_on;
use serde_json::{json, Value};

use super::*;
use crate::placement::lifetime_tag_high;
use crate::record::{Placement, Record};
use crate::session::{numbered_part, NumberedPart};

cipher_tests!(
    a_part_and_its_session_give_the_same_numbers,
    a_number_that_no_block_has_finds_no_message,
    a_lost_stretch_can_store_either_checkpoint,
);

#[test]
fn sealed_part_numbers_reply_parts_with_the_stored_cleaning_rule() {
    let backend = MemoryBackend::default();
    block_on(async {
        let cipher = Cipher::None;
        let mut session = create(&backend, cipher).await;
        let ask = |run| {
            input(
                run,
                Placement::RunInput,
                Message::new(Role::User, vec![text("ask")]),
            )
        };
        let Record::EntryFacts(mut reply_facts) = facts(2, "reply".into(), 1, true) else {
            unreachable!("facts builds entry facts");
        };
        let placed = Arc::make_mut(&mut reply_facts);
        placed.run_id = Some("r1".into());
        placed.runner_tag_base = Some(1);
        placed.render_tags = true;
        placed.clean_reply = true;
        placed.reply_cleaning = Some(ReplyCleaning::SECTION_SIGNS);
        session
            .append(
                &[
                    start("r1", false),
                    ask("r1"),
                    facts(1, "ask".into(), 0, true),
                    step("r1", 1),
                    assistant("r1", 1, vec![text("§12§ §5"), text("following text")]),
                    Record::EntryFacts(reply_facts),
                    end("r1"),
                    start("r2", false),
                    ask("r2"),
                    facts(3, "next".into(), 3, true),
                ],
                true,
            )
            .await
            .unwrap();
        session
            .seal_at_entry(3, &crate::session::Carry::default(), 1)
            .await
            .unwrap()
            .unwrap();
        let reference = session.sealed_part().await.unwrap().unwrap();
        let part = open(&backend, cipher, &reference).await.unwrap();
        let message = part.entry(2).await.unwrap().unwrap().message;
        assert_eq!(message.part_tags().unwrap().parts, [Some(2), Some(3)]);
        assert_eq!(exposed_part_text(&message, 0).as_deref(), Some("§5"));
    });
}

/// One row: its `tag_base`, its `runner_tag_base` (where it starts in the numbering of the
/// program that ran the chat), how many texts it has, its display facts, and the highest number up
/// to its end.
type Row = (u64, Option<u64>, usize, Option<Value>, u64);

struct Case {
    name: &'static str,
    rows: Vec<Row>,
    /// The numbers some block has, with its row and its position there. No other number is found.
    found: Vec<(u64, usize, usize)>,
}

/// The archive starts after number 40.
fn cases() -> Vec<Case> {
    let listed = |numbers: Value| Some(json!({ "part_numbers": numbers }));
    let unknown = || Some(json!({"numbers_unknown": true}));
    let case = |name, rows, found| Case { name, rows, found };
    vec![
        case(
            "listed numbers with a gap and a null, in the last row",
            vec![(40, None, 3, listed(json!([42, null, 47])), 47)],
            vec![(42, 0, 0), (47, 0, 2)],
        ),
        case(
            "a last row whose numbers are unknown",
            vec![(40, None, 2, None, 42), (42, None, 2, unknown(), 42)],
            vec![(41, 0, 0), (42, 0, 1)],
        ),
        case(
            "the same after a gap",
            vec![(40, None, 1, None, 41), (50, None, 2, unknown(), 50)],
            vec![(41, 0, 0)],
        ),
        case(
            "unknown numbers that are listed as nulls too",
            vec![(
                43,
                None,
                1,
                Some(json!({"numbers_unknown": true, "part_numbers": [null]})),
                43,
            )],
            vec![],
        ),
        case(
            "a last row where no block has a number",
            vec![
                (40, None, 1, listed(json!([44])), 44),
                (45, None, 2, listed(json!([null, null])), 45),
            ],
            vec![(44, 0, 0)],
        ),
        case(
            "nothing but unknown numbers",
            vec![(40, None, 1, unknown(), 40)],
            vec![],
        ),
        case(
            "listed numbers first and counted ones last",
            vec![
                (40, None, 3, listed(json!([41, null, 44])), 44),
                (44, None, 2, None, 46),
            ],
            vec![(41, 0, 0), (44, 0, 2), (45, 1, 0), (46, 1, 1)],
        ),
        case(
            "counted numbers around a row that lists some",
            vec![
                (40, None, 2, None, 42),
                (43, None, 2, listed(json!([44, 49])), 49),
                (49, None, 1, None, 50),
            ],
            vec![(41, 0, 0), (42, 0, 1), (44, 1, 0), (49, 1, 1), (50, 2, 0)],
        ),
        case(
            "rows the runner numbered differently",
            vec![
                (40, Some(5), 2, listed(json!([41, 43])), 43),
                (43, Some(100), 1, None, 44),
            ],
            vec![(41, 0, 0), (43, 0, 1), (44, 1, 0)],
        ),
    ]
}

fn rows_of(rows: &[Row]) -> Rows {
    let mut records = vec![start("import", true)];
    for (at, (tag_base, runner_tag_base, texts, display, _)) in rows.iter().enumerate() {
        let ordinal = FIRST + at as u64;
        let content = (0..*texts).map(|n| text(&format!("text {n}"))).collect();
        let message = Message::new(Role::User, content);
        records.push(input("import", Placement::Imported, message));
        let mut row = facts(ordinal, source_id(ordinal), *tag_base, false);
        let Record::EntryFacts(facts) = &mut row else {
            unreachable!("`facts` builds entry facts");
        };
        let facts = Arc::make_mut(facts);
        facts.runner_tag_base = *runner_tag_base;
        facts.imported_display = display
            .as_ref()
            .map(|display| Box::new(broca_protocol::json::Json::from_value(display)));
        records.push(row);
    }
    records.push(end("import"));
    Rows {
        records,
        media: Vec::new(),
    }
}

fn a_lost_stretch_can_store_either_checkpoint(cipher: Cipher) {
    block_on(async {
        for leading in [false, true] {
            for upper in [false, true] {
                let backend = MemoryBackend::default();
                let mut session = archive(&backend, cipher).await;
                let mut rows = Vec::new();
                let before = if leading {
                    40
                } else {
                    // A hole inside a known row isn't one of the numbers lost after it.
                    rows.push((40, None, 2, Some(json!({"part_numbers": [41, 43]})), 43));
                    43
                };
                let checkpoint = if upper { 50 } else { before };
                for _ in 0..3 {
                    rows.push((
                        checkpoint,
                        None,
                        1,
                        Some(json!({"numbers_unknown": true})),
                        checkpoint,
                    ));
                }
                rows.push((50, None, 1, None, 51));
                rows.push((52, None, 1, None, 53));
                let ids = (FIRST..FIRST + rows.len() as u64)
                    .map(|ordinal| (source_id(ordinal), ordinal))
                    .collect();
                rows_of(&rows).append(&mut session, ids).await.unwrap();
                session.seal_import_end(1).await.unwrap();
                let part = session.sealed_part().await.unwrap().unwrap();
                let opened = open(&backend, cipher, &part).await.unwrap();
                for number in 40..=54 {
                    let result = opened.lookup_number(number).await.unwrap().map(|_| ());
                    let expected = if (before + 1..=50).contains(&number) {
                        NumberLookup::NumbersUnknown
                    } else if matches!(number, 41 | 43 | 51 | 53) {
                        NumberLookup::Found(())
                    } else {
                        NumberLookup::Absent
                    };
                    assert_eq!(
                        result, expected,
                        "leading={leading}, upper={upper}, number={number}"
                    );
                }
                if upper {
                    let cut = through(&session, FIRST + u64::from(!leading)).await;
                    let partial = open(&backend, cipher, &cut).await.unwrap();
                    assert_eq!(
                        partial.lookup_number(50).await.unwrap(),
                        NumberLookup::NumbersUnknown
                    );
                    assert_eq!(
                        partial.lookup_number(51).await.unwrap(),
                        NumberLookup::Absent
                    );
                }
            }
        }
    });
}

/// Where `session` finds `number`. A row that lists no numbers is found for any number after its
/// base, and the caller counts whether its parts reach it.
async fn by_session(session: &Session<&MemoryBackend>, number: u64) -> Option<(u64, usize)> {
    let entry = session.compaction_tagged_entry(number).await.unwrap()?;
    let facts = entry.state.facts.as_ref().unwrap();
    let block = match numbered_part(facts, number) {
        NumberedPart::Block(block) => block,
        NumberedPart::Nothing => return None,
        // Every block here is a text with a number.
        NumberedPart::Row => (number <= facts.tag_base + numbered_parts(&entry.message))
            .then(|| (number - facts.tag_base - 1) as usize)?,
    };
    Some((entry.ordinal, block))
}

fn a_part_and_its_session_give_the_same_numbers(cipher: Cipher) {
    block_on(async {
        for Case { name, rows, found } in cases() {
            let backend = MemoryBackend::default();
            let mut session = archive(&backend, cipher).await;
            let ids = (FIRST..FIRST + rows.len() as u64)
                .map(|ordinal| (source_id(ordinal), ordinal))
                .collect();
            rows_of(&rows).append(&mut session, ids).await.unwrap();
            session.seal_import_end(1).await.unwrap();

            // A part may end after any of the rows.
            for (at, (.., highest)) in rows.iter().enumerate() {
                let part = through(&session, FIRST + at as u64).await;
                assert_eq!(part.through.tag_checkpoint, *highest, "{name}: row {at}");
                let opened = open(&backend, cipher, &part).await.unwrap();
                for number in 0..=60 {
                    let expected = found
                        .iter()
                        .find(|(listed, row, _)| *listed == number && *row <= at)
                        .map(|(_, row, block)| (FIRST + *row as u64, *block));
                    let block = opened.block_by_number(number).await.unwrap();
                    let block = block.map(|found| (found.entry.ordinal, found.block));
                    assert_eq!(block, expected, "{name}: number {number} through row {at}");
                    if at + 1 == rows.len() {
                        let own = by_session(&session, number).await;
                        assert_eq!(own, expected, "{name}: number {number}");
                    }
                }
            }
            let whole = session.sealed_part().await.unwrap().unwrap();
            let highest = rows.last().unwrap().4;
            assert_eq!(whole.through.tag_checkpoint, highest, "{name}");
            // The number the session's own next message starts after. It also stays above every
            // number of the runner's own, so it can be higher than the reference's.
            let next = lifetime_tag_high(&session.conversation, &session.operations).unwrap();
            if rows.iter().all(|row| row.1.is_none()) {
                assert_eq!(next, highest, "{name}");
            } else {
                assert!(next > highest, "{name}");
            }
        }
    });
}

/// The numbers the model was shown, over rows that list theirs or don't know them. A number that
/// was given out and is on no block finds nothing, and not the message it falls behind.
fn a_number_that_no_block_has_finds_no_message(cipher: Cipher) {
    let rows = [
        (
            40,
            None,
            3,
            Some(json!({"part_numbers": [42, null, 47]})),
            47,
        ),
        (47, Some(50), 2, Some(json!({"numbers_unknown": true})), 47),
        (47, Some(55), 1, None, 48),
    ];
    // The first row's, and the only one that the last row counts.
    let shown = [(42, 0), (47, 0), (56, 2)];
    let backend = MemoryBackend::default();
    block_on(async {
        let mut session = archive(&backend, cipher).await;
        let ids = (FIRST..FIRST + rows.len() as u64).map(|ordinal| (source_id(ordinal), ordinal));
        let imported = rows_of(&rows).append(&mut session, ids.collect()).await;
        imported.unwrap();
        session.seal_import_end(1).await.unwrap();
        for last in 0..rows.len() as u64 {
            let part = through(&session, FIRST + last).await;
            let opened = open(&backend, cipher, &part).await.unwrap();
            for number in 0..=56 {
                let row = shown.iter().find(|(shown, _)| *shown == number);
                let row = row.map(|(_, row)| FIRST + row);
                let found = opened.entry_by_shown_number(number).await.unwrap();
                let found = found.map(|entry| entry.ordinal);
                let expected = row.filter(|row| *row <= FIRST + last);
                assert_eq!(found, expected, "number {number} through row {last}");
                let own = session.tagged_entry(number).await.unwrap();
                assert_eq!(own.map(|entry| entry.ordinal), row, "number {number}");
            }
        }
    });
}
