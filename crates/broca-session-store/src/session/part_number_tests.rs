//! Lookups of a part number in an archive session, and the marks a later import continues from:
//! while the rows are open, after they are sealed and after a cold reopen.
//!
//! The store still refuses to write a row whose display lists numbers. Those rows are imported
//! here without the display, which the test then sets on the open conversation. The cases that
//! need such a row stored are written out and ignored until an import accepts it.

use std::sync::Arc;

use broca_protocol::caller::RunFinishReason;
use broca_protocol::content::{ContentBlock, Message, Role};
use broca_protocol::json::Json;
use futures::executor::block_on;

use super::import::numbers::{NumberError, NumberedRow, RowNumbers};
use super::{numbered_part, NumberedPart, Recovery, Session, SessionError, StoredEntry};
use crate::backend::{MemoryBackend, SessionAddr, SessionBackend as _};
use crate::codec::hex;
use crate::head::SessionTriple;
use crate::keys::{Cipher, DeploymentKey};
use crate::placement::{entry_facts, lifetime_tag_high};
use crate::record::{EntryFacts, ImportReceipt, Input, Placement, Record, RunEnd, RunStart};

cipher_tests!(
    blocks_without_a_runner_checkpoint_hide_no_match_on_either_side,
    numbers_before_the_first_row_find_nothing_and_those_after_it_do,
    a_row_that_lists_no_numbers_counts_its_omitted_blocks,
    listed_numbers_answer_both_lookups_in_the_window,
    a_later_import_continues_from_the_last_placed_rows,
    an_archive_without_rows_numbers_its_first_row_after_the_numbers_before_it,
    the_newest_rows_numbers_decide_the_next_one,
    the_next_number_is_known_after_an_imports_end_is_sealed,
    a_native_row_after_an_import_repeats_no_number,
    a_damage_notice_repeats_no_number,
);

const FIRST: u64 = 901;
const CIPHERS: [Cipher; 2] = [Cipher::None, Cipher::XChaCha20Poly1305];

fn triple() -> SessionTriple {
    SessionTriple {
        project_root: "/project".into(),
        harness: "broca".into(),
        session: "archive".into(),
    }
}

fn deployment(cipher: Cipher) -> DeploymentKey {
    DeploymentKey::new(1, &[5; 32]).creating(cipher)
}

fn addr() -> SessionAddr {
    SessionAddr("0123456789abcdef".into())
}

async fn archive(
    backend: &MemoryBackend,
    cipher: Cipher,
    tag_before: u64,
) -> Session<&MemoryBackend> {
    Session::create_at_ordinal(
        backend,
        addr(),
        triple(),
        &deployment(cipher),
        true,
        FIRST,
        tag_before,
    )
    .await
    .unwrap()
}

async fn load(backend: &MemoryBackend, cipher: Cipher) -> Session<&MemoryBackend> {
    Session::load(backend, addr(), &triple(), &deployment(cipher))
        .await
        .unwrap()
}

/// A row to import. `display` is its `EntryFacts::imported_display`.
#[derive(Clone)]
struct Row {
    role: Role,
    content: Vec<ContentBlock>,
    tag_base: u64,
    runner_tag_base: Option<u64>,
    display: Option<&'static str>,
}

fn text(text: impl Into<String>) -> ContentBlock {
    ContentBlock::Text {
        text: text.into().into(),
    }
}

/// A user row of `texts` nonempty text blocks, each of which takes a number.
fn row(tag_base: u64, runner_tag_base: Option<u64>, texts: usize) -> Row {
    Row {
        role: Role::User,
        content: (0..texts).map(|at| text(format!("text {at}"))).collect(),
        tag_base,
        runner_tag_base,
        display: None,
    }
}

fn start(run: &str) -> Record {
    let model = serde_json::json!({"provider_module_id": "import", "model_id": "import"});
    Record::RunStart(Box::new(RunStart {
        named_speaker: None,
        kept_notice: None,
        run_id: run.into(),
        model: serde_json::from_value(model).unwrap(),
        setup: Vec::new(),
        renderer_version: 0,
        submission_id: None,
        send_id: None,
        request_identity_digest: None,
        ts_ms: None,
        written_at_ms: None,
        session_class: None,
        retention_secs: None,
        title: None,
        context_limit: None,
        service_tier: None,
        route_decision_id: None,
        compaction_plan_version: None,
        auth_selection: None,
        run_choices: None,
        origin: None,
        principal: None,
        scope: None,
        hooks: None,
        keep_warm: None,
        on_restart: None,
        seeded: Some(true),
        refusal_schedule: None,
        imported_ids: None,
        render_identity: None,
        message_marks: None,
    }))
}

fn mid(ordinal: u64) -> String {
    format!("source-{ordinal}")
}

/// Imports `rows` as one group after the rows placed so far, with their displays if `displays`.
async fn try_import(
    session: &mut Session<&MemoryBackend>,
    rows: &[Row],
    displays: bool,
) -> Result<(), SessionError> {
    let first = session.conversation.placed + 1;
    let run = format!("import-{first}");
    let mut records = vec![start(&run)];
    for (ordinal, row) in (first..).zip(rows) {
        let input = Record::Input(Input {
            run_id: run.clone(),
            placement: Placement::Imported,
            message: Arc::new(Message::new(row.role, row.content.clone())),
            written_at_ms: None,
            submission_id: None,
            notice: None,
            tags_v1: None,
            receipt_seq: None,
            pruned: Vec::new(),
            media: Vec::new(),
        });
        let mut facts = entry_facts(&input, ordinal, mid(ordinal), None, row.tag_base, false);
        facts.runner_tag_base = row.runner_tag_base;
        if displays {
            set_display(&mut facts, row.display);
        }
        records.extend([input, Record::EntryFacts(Arc::new(facts))]);
    }
    records.push(Record::RunEnd(RunEnd {
        run_id: run,
        reason: RunFinishReason::Completed,
        usage: None,
        ts_ms: None,
        retries_used: 0,
        interrupt_reason: None,
        error: None,
    }));
    // The newest id map replaces the earlier one, so it names every row so far.
    let start = session
        .session_start()
        .map_or(1, |start| start.first_ordinal);
    let ids = (start..first + rows.len() as u64)
        .map(|ordinal| (mid(ordinal), ordinal))
        .collect();
    let receipt = ImportReceipt {
        import_id: "archive-import".into(),
        digest: "d".into(),
        shape: "runner".into(),
        moves: Vec::new(),
        imported_messages: rows.len() as u64,
        dropped_system_messages: 0,
        sealed_move: None,
    };
    session
        .append_import(&records, Vec::new(), ids, &receipt)
        .await
        .map(drop)
}

async fn import(session: &mut Session<&MemoryBackend>, rows: &[Row]) {
    try_import(session, rows, false).await.unwrap();
}

fn set_display(facts: &mut EntryFacts, display: Option<&str>) {
    facts.imported_display = display.map(|text| Box::new(Json::from_text(text).unwrap()));
}

/// Sets the displays of `rows`, which are the whole open window, on the open conversation.
fn show_displays(session: &mut Session<&MemoryBackend>, rows: &[Row]) {
    let entries = &mut session.conversation.entries;
    assert_eq!(entries.len(), rows.len());
    for (entry, row) in entries.iter_mut().zip(rows) {
        set_display(
            Arc::make_mut(entry.facts.as_mut().expect("an imported row has facts")),
            row.display,
        );
    }
}

fn ordinal(found: Result<Option<StoredEntry>, SessionError>) -> Option<u64> {
    found.unwrap().map(|entry| entry.ordinal)
}

/// Whichever rows of an archive have a runner checkpoint, a number finds the last one that
/// starts below it. Six rows of a block each, over two imports sealed apart: every choice of
/// rows with a checkpoint puts blocks without one before, between and after the others, in one
/// segment and across both.
fn blocks_without_a_runner_checkpoint_hide_no_match_on_either_side(cipher: Cipher) {
    const ROWS: u64 = 6;
    async fn check(session: &Session<&MemoryBackend>, mask: u64, rows: u64) {
        let last_below = |tag: u64, has: &dyn Fn(u64) -> bool| {
            (0..rows)
                .rev()
                .find(|at| has(*at) && 40 + 10 * at < tag)
                .map(|at| FIRST + at)
        };
        let tags = (0..rows).flat_map(|at| [40 + 10 * at, 41 + 10 * at]);
        for tag in tags.chain([0, 1, u64::MAX]) {
            assert_eq!(
                ordinal(session.tagged_entry(tag).await),
                last_below(tag, &|at| mask >> at & 1 == 1),
                "rows {mask:06b}, number {tag}, {rows} rows"
            );
            assert_eq!(
                ordinal(session.compaction_tagged_entry(tag).await),
                last_below(tag, &|_| true),
                "rows {mask:06b}, number {tag}, {rows} rows"
            );
        }
    }
    block_on(async {
        for mask in 0..1 << ROWS {
            let rows: Vec<Row> = (0..ROWS)
                .map(|at| Row {
                    // Past the size at which a sealed block closes, so no two rows share one.
                    content: vec![text("x".repeat(crate::segment::BLOCK_TARGET + 1))],
                    ..row(
                        40 + 10 * at,
                        (mask >> at & 1 == 1).then_some(40 + 10 * at),
                        1,
                    )
                })
                .collect();
            let backend = MemoryBackend::default();
            let mut session = archive(&backend, cipher, 40).await;
            for (through, group) in [(3, &rows[..3]), (6, &rows[3..])] {
                import(&mut session, group).await;
                check(&session, mask, through).await;
                session.seal_import_end(1_000).await.unwrap();
                assert!(session.conversation.messages.is_empty());
                check(&session, mask, through).await;
            }
            session.close().await.unwrap();
            check(&load(&backend, cipher).await, mask, ROWS).await;
        }
    });
}

/// Only an archive searches both sides of a block without a runner checkpoint. Any other session
/// keeps the search it had, which goes on to the later blocks alone. The one numbered row before
/// four blocks without a checkpoint tells the two apart, and shows that the rows of the test
/// above do sit in blocks of their own.
#[test]
fn a_session_that_is_not_an_archive_keeps_its_search() {
    block_on(async {
        for (is_archive, expected) in [(true, Some(FIRST)), (false, None)] {
            let backend = MemoryBackend::default();
            let mut session = if is_archive {
                archive(&backend, Cipher::None, 0).await
            } else {
                let deployment = deployment(Cipher::None);
                Session::create(&backend, addr(), triple(), &deployment, true)
                    .await
                    .unwrap()
            };
            let rows: Vec<Row> = (0..5)
                .map(|at| Row {
                    content: vec![text("x".repeat(crate::segment::BLOCK_TARGET + 1))],
                    ..row(at, (at == 0).then_some(0), 1)
                })
                .collect();
            import(&mut session, &rows).await;
            session.seal_import_end(1_000).await.unwrap();
            assert_eq!(ordinal(session.tagged_entry(1).await), expected);
        }
    });
}

/// The first row may start at the archive's last earlier number or above it. That number is on
/// no row, and the first number of the row finds it.
fn numbers_before_the_first_row_find_nothing_and_those_after_it_do(cipher: Cipher) {
    async fn check(session: &Session<&MemoryBackend>, base: u64) {
        for tag in [1, 39, 40, base] {
            let found = ordinal(session.compaction_tagged_entry(tag).await);
            assert_eq!(found, None, "base {base}, number {tag}");
        }
        let found = ordinal(session.compaction_tagged_entry(base + 1).await);
        assert_eq!(found, Some(FIRST), "base {base}");
    }
    block_on(async {
        for base in [40, 45] {
            let backend = MemoryBackend::default();
            let mut session = archive(&backend, cipher, 40).await;
            import(&mut session, &[row(base, None, 1)]).await;
            check(&session, base).await;
            session.seal_import_end(1_000).await.unwrap();
            check(&session, base).await;
            session.close().await.unwrap();
            check(&load(&backend, cipher).await, base).await;
        }
    });
}

fn a_row_that_lists_no_numbers_counts_its_omitted_blocks(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let mut session = archive(&backend, cipher, 0).await;
        let rows = [Row {
            display: Some(r#"{"omitted":[0]}"#),
            ..row(5, None, 2)
        }];
        import(&mut session, &rows).await;
        show_displays(&mut session, &rows);
        for tag in [6, 7] {
            let found = session.compaction_tagged_entry(tag).await.unwrap().unwrap();
            assert_eq!(found.ordinal, FIRST);
            let facts = found.state.facts.unwrap();
            assert_eq!(numbered_part(&facts, tag), NumberedPart::Row);
        }
        assert_eq!(ordinal(session.compaction_tagged_entry(5).await), None);
        // Both blocks count, so the next row starts at 7 or above.
        let mut marks = session.placed_high_marks().await.unwrap();
        assert!(marks.place(&next(6, None)).is_err());
        marks.place(&next(7, None)).unwrap();
    });
}

/// Rows of every kind of numbering, in an order an import may have.
fn mixed_rows() -> Vec<Row> {
    vec![
        Row {
            role: Role::Assistant,
            content: vec![
                text("twelve"),
                ContentBlock::Reasoning {
                    text: "no number".into(),
                    signature: None,
                },
                text("seventeen"),
            ],
            display: Some(r#"{"part_numbers":[12,null,17]}"#),
            ..row(10, None, 0)
        },
        Row {
            display: Some(r#"{"numbers_unknown":true}"#),
            ..row(17, None, 1)
        },
        row(20, Some(20), 5),
        Row {
            display: Some(r#"{"part_numbers":[null]}"#),
            ..row(25, None, 1)
        },
        Row {
            display: Some(r#"{"part_numbers":[31,40]}"#),
            ..row(25, Some(30), 2)
        },
    ]
}

/// What each lookup answers over [`mixed_rows`] for every number up to 45: the row's place and
/// what the number names in it.
async fn answers_mixed_rows(session: &Session<&MemoryBackend>) {
    use NumberedPart::{Block, Row};
    let listed = |tag| match tag {
        12 => Some((0, Block(0))),
        17 => Some((0, Block(2))),
        31 => Some((4, Block(0))),
        40 => Some((4, Block(1))),
        _ => None,
    };
    for tag in 0..=45 {
        // The third row counts on from 20. Under `tag_base` the fourth row starts at 25; the
        // runner's numbering doesn't place the fourth, and starts the fifth at 30.
        let compaction = listed(tag).or((21..=25).contains(&tag).then_some((2, Row)));
        let runner = listed(tag).or((21..=30).contains(&tag).then_some((2, Row)));
        for (found, expected) in [
            (session.compaction_tagged_entry(tag).await, compaction),
            (session.tagged_entry(tag).await, runner),
        ] {
            let found = found.unwrap().map(|entry| {
                let facts = entry.state.facts.unwrap();
                (entry.ordinal - FIRST, numbered_part(&facts, tag))
            });
            assert_eq!(found, expected, "number {tag}");
        }
    }
}

fn listed_numbers_answer_both_lookups_in_the_window(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let mut session = archive(&backend, cipher, 10).await;
        import(&mut session, &mixed_rows()).await;
        show_displays(&mut session, &mixed_rows());
        answers_mixed_rows(&session).await;

        // The rows are ones the order check accepts, and it continues from the last listed
        // number in both numberings.
        let mut marks = session.placed_high_marks().await.unwrap();
        assert!(marks.place(&next(39, Some(40))).is_err());
        assert!(marks.place(&next(40, Some(39))).is_err());
        marks.place(&next(40, Some(40))).unwrap();
    });
}

/// A row a later import could add, whose place in the chat doesn't matter to the check.
fn next(tag_base: u64, runner_tag_base: Option<u64>) -> NumberedRow<'static> {
    NumberedRow {
        ordinal: FIRST + 100,
        tag_base,
        runner_tag_base,
        numbers: RowNumbers::Implicit(1),
    }
}

/// The marks come from the last row and the last one with a runner checkpoint, wherever they
/// are: here the checkpoint is two rows back, in a block of its own.
fn a_later_import_continues_from_the_last_placed_rows(cipher: Cipher) {
    async fn check(session: &Session<&MemoryBackend>) {
        let marks = session.placed_high_marks().await.unwrap();
        assert_eq!(
            { marks }.place(&next(46, None)),
            Err(NumberError::BaseBelowEarlierNumber {
                ordinal: FIRST + 100,
                tag_base: 46,
                highest: 47,
            })
        );
        assert_eq!(
            { marks }.place(&next(47, Some(4))),
            Err(NumberError::RunnerCheckpointBelowEarlier {
                ordinal: FIRST + 100,
                checkpoint: 4,
                highest: 5,
            })
        );
        assert_eq!({ marks }.place(&next(47, Some(5))), Ok(()));
        assert_eq!({ marks }.place(&next(60, None)), Ok(()));
    }
    block_on(async {
        let backend = MemoryBackend::default();
        let mut session = archive(&backend, cipher, 40).await;
        let marks = session.placed_high_marks().await.unwrap();
        assert!({ marks }.place(&next(39, None)).is_err());
        assert_eq!({ marks }.place(&next(40, Some(0))), Ok(()));

        let large = Row {
            content: vec![text("x".repeat(crate::segment::BLOCK_TARGET + 1))],
            ..row(44, None, 1)
        };
        let rows = [row(40, Some(5), 2), large, row(45, None, 2)];
        import(&mut session, &rows).await;
        check(&session).await;
        session.seal_import_end(1_000).await.unwrap();
        check(&session).await;
        session.close().await.unwrap();
        check(&load(&backend, cipher).await).await;
    });
}

fn high(session: &Session<&MemoryBackend>) -> u64 {
    lifetime_tag_high(&session.conversation, &session.operations).unwrap()
}

fn an_archive_without_rows_numbers_its_first_row_after_the_numbers_before_it(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let mut session = archive(&backend, cipher, 40).await;
        assert_eq!(high(&session), 40);
        session.close().await.unwrap();
        session = load(&backend, cipher).await;
        assert_eq!(high(&session), 40);
        session.seal(None, 0).await.unwrap();
        assert_eq!(high(&session), 40);
        session.close().await.unwrap();
        assert_eq!(high(&load(&backend, cipher).await), 40);
    });
}

fn the_newest_rows_numbers_decide_the_next_one(cipher: Cipher) {
    block_on(async {
        for (display, expected) in [
            (Some(r#"{"part_numbers":[12,null,17]}"#), 17),
            (Some(r#"{"part_numbers":[12,null,null]}"#), 12),
            (Some(r#"{"part_numbers":[null,null,null]}"#), 10),
            (Some(r#"{"numbers_unknown":true}"#), 10),
            (Some(r#"{"omitted":[0]}"#), 13),
            (None, 13),
        ] {
            let backend = MemoryBackend::default();
            let mut session = archive(&backend, cipher, 5).await;
            let rows = [
                row(5, None, 2),
                Row {
                    display,
                    ..row(10, None, 3)
                },
            ];
            import(&mut session, &rows).await;
            show_displays(&mut session, &rows);
            // The mark was folded from the rows without their displays, so it is taken back to
            // what it was before them.
            session.operations.tag_high_water = 5;
            assert_eq!(high(&session), expected, "{display:?}");
            // An enrollment or a revert can have given higher numbers.
            session.operations.tag_high_water = 30;
            assert_eq!(high(&session), 30, "{display:?}");
        }
    });
}

/// The next number after rows 40 and 45, the second with two parts, is the same while they are
/// open, once their seal left no message in the window, and after a reopen. That holds for an
/// archive and for any other session that sealed an import's end, which starts from 0.
fn the_next_number_is_known_after_an_imports_end_is_sealed(cipher: Cipher) {
    block_on(async {
        for is_archive in [true, false] {
            let backend = MemoryBackend::default();
            let mut session = if is_archive {
                archive(&backend, cipher, 40).await
            } else {
                Session::create(&backend, addr(), triple(), &deployment(cipher), true)
                    .await
                    .unwrap()
            };
            assert_eq!(session.conversation.archive, is_archive);
            assert_eq!(high(&session), if is_archive { 40 } else { 0 });
            import(&mut session, &[row(40, None, 1), row(45, None, 2)]).await;
            assert_eq!(high(&session), 47);
            if !is_archive {
                // An import alone doesn't make an archive, and keeps no mark.
                session.close().await.unwrap();
                session = load(&backend, cipher).await;
                assert!(!session.conversation.archive);
                assert_eq!(session.operations.tag_high_water, 0);
            }
            session.seal_import_end(1_000).await.unwrap();
            for reopened in [false, true] {
                if reopened {
                    session.close().await.unwrap();
                    session = load(&backend, cipher).await;
                }
                assert!(session.conversation.archive);
                assert_eq!(high(&session), 47);
            }
        }
    });
}

/// The mark is folded as rows are appended, so neither a load nor the next number reads a sealed
/// row back for it.
#[test]
fn the_next_number_reads_no_sealed_row() {
    block_on(async {
        let backend = MemoryBackend::default();
        let mut session = archive(&backend, Cipher::None, 40).await;
        import(&mut session, &[row(40, None, 1)]).await;
        session.seal_import_end(1_000).await.unwrap();
        session.close().await.unwrap();
        let reads = backend.object_reads();
        let session = load(&backend, Cipher::None).await;
        assert_eq!(high(&session), 41);
        assert_eq!(backend.object_reads(), reads);
    });
}

/// The mark covers a row's numbers in the runner's numbering too, with every part a runner could
/// number: here two texts after 5, while the row takes only 1 and 2 under its `tag_base`.
#[test]
fn the_next_number_is_above_the_runners_numbers_of_a_row() {
    block_on(async {
        for sealed in [false, true] {
            let backend = MemoryBackend::default();
            let mut session = archive(&backend, Cipher::None, 0).await;
            import(&mut session, &[row(0, Some(5), 2)]).await;
            if sealed {
                session.seal_import_end(1_000).await.unwrap();
            }
            let (first, base, _) = native(&mut session).await;
            assert_eq!(base, 7);
            for (tag, expected) in [(6, FIRST), (7, FIRST), (8, first)] {
                assert_eq!(ordinal(session.tagged_entry(tag).await), Some(expected));
            }
        }
    });
}

/// A row as a native run in an archive places it: its base is the highest number given so far,
/// in both numberings. Returns its records and its base.
fn native_row(session: &mut Session<&MemoryBackend>) -> ([Record; 2], u64) {
    let ordinal = session.conversation.placed + 1;
    let base = high(session);
    let input = Record::Input(Input {
        run_id: "native".into(),
        placement: Placement::RunInput,
        message: Arc::new(Message::new(Role::User, vec![text("native")])),
        written_at_ms: None,
        submission_id: None,
        notice: None,
        tags_v1: None,
        receipt_seq: None,
        pruned: Vec::new(),
        media: Vec::new(),
    });
    let mid = session.message_id(1);
    let mut facts = entry_facts(&input, ordinal, mid, None, base, false);
    facts.runner_tag_base = Some(base);
    ([input, Record::EntryFacts(Arc::new(facts))], base)
}

/// Appends a [`native_row`]. Returns its ordinal, its base and the seq of its input.
async fn native(session: &mut Session<&MemoryBackend>) -> (u64, u64, u64) {
    let (records, base) = native_row(session);
    let seq = session.append(&records, true).await.unwrap();
    (session.conversation.placed, base, seq)
}

/// Recovery warns the model with a row of its own when records were lost. In an archive that row
/// starts above every kept number too, though no run here is on the compaction contract.
fn a_damage_notice_repeats_no_number(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let mut session = archive(&backend, cipher, 40).await;
        import(&mut session, &[row(40, None, 3)]).await;
        session.seal_import_end(1_000).await.unwrap();
        let (kept, base, _) = native(&mut session).await;
        assert_eq!(base, 43);
        let (log, damaged) = session.open_log();
        for _ in 0..2 {
            let (records, _) = native_row(&mut session);
            session.append(&records, false).await.unwrap();
        }
        let end = session.open_log().1;
        drop(session);
        let mut bytes = backend.read_log(&addr(), &log, 0..end).await.unwrap();
        bytes[damaged as usize + 60] ^= 0x40;
        backend.set_log(&addr(), &log, bytes);

        let deployment = deployment(cipher);
        let recovered = Session::recover(&backend, addr(), &triple(), &deployment, 2_000).await;
        let Recovery::Recovered(recovered) = recovered.unwrap() else {
            panic!("the damaged tail must be cut off");
        };
        assert!(recovered.loss_aware);
        let session = load(&backend, cipher).await;
        let notice = session.entries(kept + 1, 10).await.unwrap();
        assert_eq!(notice.len(), 1);
        assert_eq!(notice[0].state.facts.as_ref().unwrap().tag_base, 44);
        for (tag, expected) in [(43, FIRST), (44, kept), (45, kept + 1)] {
            let found = ordinal(session.compaction_tagged_entry(tag).await);
            assert_eq!(found, Some(expected), "number {tag}");
        }
    });
}

/// The chat goes on in the archive: its first new row starts at or above every number given
/// before it, whether or not the import is sealed, and its first number finds it.
fn a_native_row_after_an_import_repeats_no_number(cipher: Cipher) {
    block_on(async {
        for sealed in [false, true] {
            let backend = MemoryBackend::default();
            let mut session = archive(&backend, cipher, 40).await;
            import(&mut session, &[row(40, None, 3), row(45, None, 2)]).await;
            if sealed {
                session.seal_import_end(1_000).await.unwrap();
                session.close().await.unwrap();
                session = load(&backend, cipher).await;
            }
            let (first, base, _) = native(&mut session).await;
            assert_eq!(base, 47);
            let (second, _, cut) = native(&mut session).await;
            assert_eq!(high(&session), 49);
            let found = [(47, FIRST + 1), (48, first), (49, second)];
            for change in 0..3 {
                match change {
                    0 => {}
                    1 => drop(session.seal(Some(cut), 2_000).await.unwrap()),
                    _ => {
                        session.close().await.unwrap();
                        session = load(&backend, cipher).await;
                    }
                }
                for (tag, expected) in found {
                    let found = ordinal(session.compaction_tagged_entry(tag).await);
                    assert_eq!(found, Some(expected), "number {tag}, change {change}");
                    if tag > 47 {
                        assert_eq!(ordinal(session.tagged_entry(tag).await), Some(expected));
                    }
                }
                assert_eq!(high(&session), 49);
            }
        }
    });
}

/// As above, after a row that lists its numbers.
#[test]
fn a_native_row_after_listed_numbers_repeats_none_of_them() {
    block_on(async {
        let backend = MemoryBackend::default();
        let mut session = archive(&backend, Cipher::None, 10).await;
        let rows = &mixed_rows()[..1];
        import(&mut session, rows).await;
        show_displays(&mut session, rows);
        let (first, base, _) = native(&mut session).await;
        assert_eq!(base, 17);
        for (tag, expected) in [(12, Some(FIRST)), (17, Some(FIRST)), (18, Some(first))] {
            let found = ordinal(session.compaction_tagged_entry(tag).await);
            assert_eq!(found, expected, "number {tag}");
            assert_eq!(ordinal(session.tagged_entry(tag).await), expected);
        }
    });
}

/// Everything the store holds for the session.
async fn snapshot(backend: &MemoryBackend) -> Vec<String> {
    let (head, version) = backend.read_head(&addr()).await.unwrap().unwrap();
    let mut out = vec![format!("{version} {}", hex(&head))];
    out.push(format!("{:?}", backend.object_names(&addr())));
    for log in backend.log_names(&addr()) {
        let end = backend.log_end(&addr(), &log).await.unwrap();
        out.push(hex(&backend.read_log(&addr(), &log, 0..end).await.unwrap()));
    }
    out
}

#[test]
#[ignore = "prepare_import doesn't call the part number check yet"]
fn an_import_whose_first_row_starts_below_the_archive_is_refused_with_nothing_written() {
    for cipher in CIPHERS {
        block_on(async {
            let backend = MemoryBackend::default();
            let mut session = archive(&backend, cipher, 40).await;
            let before = snapshot(&backend).await;
            assert!(try_import(&mut session, &[row(39, None, 1)], true)
                .await
                .is_err());
            assert_eq!(snapshot(&backend).await, before);
            // The refusal leaves the session usable.
            import(&mut session, &[row(40, None, 1)]).await;
        });
    }
}

#[test]
#[ignore = "prepare_import doesn't call the part number check yet"]
fn a_later_import_that_starts_over_is_refused_and_earlier_lookups_stay() {
    for (cipher, sealed) in CIPHERS.into_iter().flat_map(|c| [(c, false), (c, true)]) {
        block_on(async {
            let backend = MemoryBackend::default();
            let mut session = archive(&backend, cipher, 40).await;
            import(&mut session, &[row(40, Some(5), 3)]).await;
            if sealed {
                session.seal_import_end(1_000).await.unwrap();
            }
            let before = snapshot(&backend).await;
            for refused in [row(42, None, 1), row(43, Some(4), 1)] {
                assert!(try_import(&mut session, &[refused], true).await.is_err());
                assert_eq!(snapshot(&backend).await, before);
                for tag in [41, 43] {
                    let found = ordinal(session.compaction_tagged_entry(tag).await);
                    assert_eq!(found, Some(FIRST));
                }
                assert_eq!(ordinal(session.tagged_entry(6).await), Some(FIRST));
            }
            import(&mut session, &[row(43, Some(5), 1)]).await;
        });
    }
}

#[test]
#[ignore = "every write of a display that lists numbers is refused"]
fn imported_listed_numbers_answer_both_lookups_open_sealed_and_reopened() {
    for cipher in CIPHERS {
        block_on(async {
            let backend = MemoryBackend::default();
            let mut session = archive(&backend, cipher, 10).await;
            try_import(&mut session, &mixed_rows(), true).await.unwrap();
            answers_mixed_rows(&session).await;
            session.seal_import_end(1_000).await.unwrap();
            answers_mixed_rows(&session).await;
            session.close().await.unwrap();
            let mut session = load(&backend, cipher).await;
            answers_mixed_rows(&session).await;
            // The chat goes on after the highest listed number.
            let (first, base, _) = native(&mut session).await;
            assert_eq!(base, 40);
            let (_, _, cut) = native(&mut session).await;
            session.seal(Some(cut), 2_000).await.unwrap();
            for (tag, expected) in [(40, FIRST + 4), (41, first)] {
                let found = ordinal(session.compaction_tagged_entry(tag).await);
                assert_eq!(found, Some(expected));
            }
        });
    }
}

#[test]
#[ignore = "every write of a display that lists numbers is refused"]
fn a_second_import_below_an_earlier_listed_number_is_refused_after_a_seal() {
    for cipher in CIPHERS {
        block_on(async {
            let backend = MemoryBackend::default();
            let mut session = archive(&backend, cipher, 0).await;
            let ten = Row {
                display: Some(r#"{"part_numbers":[10]}"#),
                ..row(0, None, 1)
            };
            let twenty = |tag_base| Row {
                display: Some(r#"{"part_numbers":[20]}"#),
                ..row(tag_base, None, 1)
            };
            try_import(&mut session, &[ten], true).await.unwrap();
            session.seal_import_end(1_000).await.unwrap();
            let before = snapshot(&backend).await;
            assert!(try_import(&mut session, &[twenty(1)], true).await.is_err());
            assert_eq!(snapshot(&backend).await, before);
            assert_eq!(ordinal(session.tagged_entry(10).await), Some(FIRST));
            let found = ordinal(session.compaction_tagged_entry(10).await);
            assert_eq!(found, Some(FIRST));

            try_import(&mut session, &[twenty(10)], true).await.unwrap();
            for (tag, expected) in [(10, FIRST), (20, FIRST + 1)] {
                assert_eq!(ordinal(session.tagged_entry(tag).await), Some(expected));
                let found = ordinal(session.compaction_tagged_entry(tag).await);
                assert_eq!(found, Some(expected));
            }
        });
    }
}
