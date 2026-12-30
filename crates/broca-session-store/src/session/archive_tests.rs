//! Sessions created at a chosen message number: what the head keeps of the start, and that
//! every read counts from it, in the window, across seals and after a cold reopen.

use broca_protocol::content::{ContentBlock, Message, Role};
use broca_protocol::ids::MessageId;
use broca_records::floor::{read_floor, FEATURE_FLOOR_FILENAME, SEALED_IMPORT_FEATURE};
use futures::executor::block_on;

use super::{Recovery, Session, SessionError, StoredEntry, StoredLedger};
use crate::backend::{LocalBackend, MemoryBackend, SessionAddr, SessionBackend};
use crate::codec::{hex, DecodeErrorKind};
use crate::head::{self, Head, HeadError, Residence, SessionStart, SessionTriple};
use crate::keys::{Cipher, DeploymentKey};
use crate::record::{Assistant, EntryFacts, Input, Placement, Record, ToolReply};

mod batches;
mod calls;
mod displays;
mod earlier;
mod feature;
mod goes_on;
mod id_maps;
mod imports;
mod sealing;

cipher_tests!(
    a_start_is_stored_and_reads_back_cold,
    creation_and_opening_accept_and_refuse_the_same_starts,
    a_head_whose_start_and_feature_disagree_is_refused_before_anything_is_written,
    an_interrupted_creation_finishes_with_its_start,
    a_damaged_first_checkpoint_is_rebuilt_at_the_start,
    an_empty_archive_has_no_rows_and_no_ids,
    reads_count_from_the_first_ordinal_across_seals_and_a_reopen,
    part_numbers_before_the_start_are_on_no_row,
    a_replacement_keeps_the_start,
    the_feature_is_on_the_state_root_and_raised_again_by_a_seal,
    a_session_from_another_constructor_starts_at_one_without_the_feature,
);

const START: SessionStart = SessionStart {
    first_ordinal: 901,
    tag_before: 40,
};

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

async fn try_create<B: SessionBackend>(
    backend: B,
    cipher: Cipher,
    start: SessionStart,
) -> Result<Session<B>, SessionError> {
    Session::create_at_ordinal(
        backend,
        addr(),
        triple(),
        &deployment(cipher),
        true,
        start.first_ordinal,
        start.tag_before,
    )
    .await
}

async fn load<B: SessionBackend>(backend: B, cipher: Cipher) -> Result<Session<B>, SessionError> {
    Session::load(backend, addr(), &triple(), &deployment(cipher)).await
}

async fn pin<B: SessionBackend>(
    backend: B,
    cipher: Cipher,
) -> Result<Option<StoredLedger<B>>, SessionError> {
    StoredLedger::open(backend, addr(), &triple(), &deployment(cipher)).await
}

/// The reason a refused start gives, or `None` for any other error.
fn refused_start(error: &SessionError) -> Option<&'static str> {
    match error {
        SessionError::Head(HeadError::Decode(error)) => match error.kind {
            DecodeErrorKind::BadValue(reason) => Some(reason),
            _ => None,
        },
        _ => None,
    }
}

fn text(text: &str) -> ContentBlock {
    ContentBlock::Text { text: text.into() }
}

fn input(content: Vec<ContentBlock>) -> Record {
    Record::Input(Input {
        media: Vec::new(),
        run_id: "r".into(),
        placement: Placement::RunInput,
        message: std::sync::Arc::new(Message::new(Role::User, content)),
        written_at_ms: None,
        submission_id: None,
        notice: None,
        tags_v1: None,
        receipt_seq: None,
        pruned: Vec::new(),
    })
}

fn assistant(content: Vec<ContentBlock>) -> Record {
    let model =
        serde_json::from_value(serde_json::json!({"provider_module_id": "p", "model_id": "m"}))
            .unwrap();
    Record::Assistant(Assistant {
        run_id: "r".into(),
        step_id: 1,
        provider_message_id: MessageId("m".into()),
        message: std::sync::Arc::new(Message::assistant_from(content, model)),
        usage: None,
        written_at_ms: None,
        last_content_at_ms: None,
        budget_finalize: None,
        tags_v1: None,
        pruned: Vec::new(),
        fallback_reasoning: Vec::new(),
    })
}

fn call(id: &str) -> ContentBlock {
    serde_json::from_value(serde_json::json!({
        "type": "tool_call", "tool_call_id": id, "tool_name": "read", "input": {}
    }))
    .unwrap()
}

fn reply(id: &str, text: String) -> Record {
    Record::ToolReply(ToolReply {
        run_id: "r".into(),
        batch_id: None,
        result: serde_json::from_value(serde_json::json!({
            "tool_call_id": id, "output": {"kind": "text", "text": text}
        }))
        .unwrap(),
        finished_at_ms: None,
        tags_v1: None,
        media: Vec::new(),
    })
}

fn facts(ordinal: u64, mid: String, tag_base: u64, runner_tag_base: Option<u64>) -> Record {
    Record::EntryFacts(std::sync::Arc::new(EntryFacts {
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
        runner_tag_base,
        legacy_view_seq: None,
        ordinal,
        written_at_ms: Some(ordinal),
        tag_base,
        notice: None,
        usage: None,
        generated_under: None,
        native: true,
        render_tags: false,
        clean_reply: false,
        mid,
        run_id: None,
        created_at_ms: None,
        delivery_mode: None,
        delivery_tool_call_id: None,
        notices: Vec::new(),
    }))
}

/// A row as it was written. The expected ordinal, id and bases never come from a store read.
struct Row {
    ordinal: u64,
    mid: String,
    tag_base: u64,
    runner_tag_base: u64,
    text: String,
}

/// Appends `rounds` rounds of four rows: an input under a position-shaped id, a tool turn's two
/// rows and an answer under minted ids. The replies are large enough that the rows span several
/// sealed blocks. Returns the rows and the seq each round starts at.
async fn write_rounds<B: SessionBackend>(
    session: &mut Session<B>,
    first: u64,
    rounds: u64,
) -> (Vec<Row>, Vec<u64>) {
    let mut rows = Vec::new();
    let mut starts = Vec::new();
    for round in 0..rounds {
        let id = format!("c{round}");
        for part in 0..4 {
            let at = round * 4 + part;
            let ordinal = first + at;
            let mid = match part {
                0 => format!("m{}", ordinal - 1),
                _ => session.message_id(1),
            };
            let row = Row {
                ordinal,
                mid: mid.clone(),
                tag_base: START.tag_before + at * 10,
                runner_tag_base: at * 5,
                text: match part {
                    2 => format!("result {round} {}", "x".repeat(4096)),
                    _ => format!("text {ordinal}"),
                },
            };
            let record = match part {
                0 => input(vec![text(&row.text)]),
                1 => assistant(vec![text(&row.text), call(&id)]),
                2 => reply(&id, row.text.clone()),
                _ => assistant(vec![text(&row.text)]),
            };
            let facts = facts(ordinal, mid, row.tag_base, Some(row.runner_tag_base));
            let seq = session.append(&[record, facts], true).await.unwrap();
            if part == 0 {
                starts.push(seq);
            }
            rows.push(row);
        }
    }
    (rows, starts)
}

fn entry_text(entry: &StoredEntry) -> String {
    match &entry.message.content[0] {
        ContentBlock::Text { text } => text.to_string(),
        ContentBlock::ToolResult(result) => serde_json::to_value(&result.output).unwrap()["text"]
            .as_str()
            .unwrap()
            .to_owned(),
        other => panic!("unexpected block {other:?}"),
    }
}

fn is_row(entry: &StoredEntry, row: &Row) {
    assert_eq!(entry.ordinal, row.ordinal);
    let facts = entry.state.facts.as_ref().expect("a row has its facts");
    assert_eq!((&facts.mid, facts.ordinal), (&row.mid, row.ordinal));
    assert_eq!(facts.tag_base, row.tag_base);
    assert_eq!(facts.runner_tag_base, Some(row.runner_tag_base));
    assert_eq!(entry_text(entry), row.text);
}

fn are_rows(entries: &[StoredEntry], rows: &[Row]) {
    assert_eq!(entries.len(), rows.len());
    for (entry, row) in entries.iter().zip(rows) {
        is_row(entry, row);
    }
}

/// Ids shaped like a position before the first row at 901, with and without a prefix.
const BEFORE: [&str; 5] = ["m0", "m1", "m899", "m.5", "mfeed.899"];

/// Every way of reading `session` gives exactly `rows`, and the pinned sealed reader over the
/// same storage gives the same answers for the rows that are sealed.
async fn reads_rows(session: &Session<&MemoryBackend>, cipher: Cipher, rows: &[Row]) {
    let last = rows.last().unwrap().ordinal;
    for from in [0, 1, 900, 901] {
        are_rows(&session.entries(from, 3).await.unwrap(), &rows[..3]);
        are_rows(&session.entries(from, 1_000).await.unwrap(), rows);
        assert!(session.entries(from, 0).await.unwrap().is_empty());
    }
    for past in [last + 1, last + 100, u64::MAX] {
        assert!(session.entries(past, 5).await.unwrap().is_empty());
    }
    let mut paged = Vec::new();
    let mut from = 0;
    while let Some(ordinal) = {
        let page = session.entries(from, 5).await.unwrap();
        let last = page.last().map(|entry| entry.ordinal);
        paged.extend(page);
        last
    } {
        from = ordinal + 1;
    }
    are_rows(&paged, rows);

    for ordinal in [0, 1, 900, last + 1] {
        assert_eq!(session.message(ordinal).await.unwrap(), None, "{ordinal}");
    }
    for (row, entry) in rows.iter().zip(&paged) {
        let message = session.message(row.ordinal).await.unwrap();
        assert_eq!(message.as_ref(), Some(&entry.message));
        assert_eq!(
            session.find_message(&row.mid).await.unwrap(),
            Some(row.ordinal),
            "{}",
            row.mid
        );
        is_row(&session.entry_by_mid(&row.mid).await.unwrap().unwrap(), row);
        // The last row whose base is below the number holds it, in either numbering.
        let compaction = session.compaction_tagged_entry(row.tag_base + 1).await;
        is_row(&compaction.unwrap().unwrap(), row);
        let runner = session.tagged_entry(row.runner_tag_base + 1).await;
        is_row(&runner.unwrap().unwrap(), row);
    }
    for mid in BEFORE {
        assert_eq!(session.find_message(mid).await.unwrap(), None, "{mid}");
        assert_eq!(session.entry_by_mid(mid).await.unwrap(), None, "{mid}");
    }
    assert!(session.tagged_entry(0).await.unwrap().is_none());
    for tag in [0, 1, 39, 40] {
        let found = session.compaction_tagged_entry(tag).await.unwrap();
        assert!(found.is_none(), "{tag}");
    }
    let mut mids: Vec<String> = rows.iter().rev().map(|row| row.mid.clone()).collect();
    are_rows(&session.entries_by_mid(&mids).await.unwrap(), rows);
    mids.truncate(2);
    mids.extend(BEFORE.map(str::to_owned));
    are_rows(
        &session.entries_by_mid(&mids).await.unwrap(),
        &rows[rows.len() - 2..],
    );

    let rules = session.sealed_conversation();
    let window = session.conversation.window_start();
    let sealed = &rows[..(window - rows[0].ordinal) as usize];
    let pinned = pin(session.backend(), cipher).await.unwrap().unwrap();
    assert_eq!(pinned.session_start(), session.session_start());
    for from in [0, 1, 900, 901, window - 1, window] {
        for limit in [0, 1, 6, 1_000] {
            // A page through the session may go on into the window; the pinned one stops there.
            let mut expected = session.entries(from, limit).await.unwrap();
            expected.retain(|entry| entry.ordinal < window);
            let got = pinned.sealed_entries(rules, window, from, limit).await;
            assert_eq!(got.unwrap(), expected, "{from} {limit}");
        }
    }
    are_rows(
        &pinned
            .sealed_entries(rules, window, 0, 1_000)
            .await
            .unwrap(),
        sealed,
    );
    for row in rows {
        let expected = (row.ordinal < window).then_some(row.ordinal);
        let got = pinned.sealed_message_ordinal(rules, window, &row.mid).await;
        assert_eq!(got.unwrap(), expected, "{}", row.mid);
    }
    for mid in BEFORE {
        let got = pinned.sealed_message_ordinal(rules, window, mid).await;
        assert_eq!(got.unwrap(), None, "{mid}");
    }
}

/// A session with no row keeps both numbers of its start, for the writer, a view and the pinned
/// sealed reader, and its served history version starts at 0. `tag_before` can be 0 above
/// message 1, and the field is written for a first ordinal of 1 too.
fn a_start_is_stored_and_reads_back_cold(cipher: Cipher) {
    block_on(async {
        for (first_ordinal, tag_before) in [(901, 40), (901, 0), (1, 0), (u64::MAX - 1, 7)] {
            let start = SessionStart {
                first_ordinal,
                tag_before,
            };
            let backend = MemoryBackend::default();
            let session = try_create(&backend, cipher, start).await.unwrap();
            assert_eq!(session.session_start(), Some(start));
            assert_eq!(session.head().start, Some(start));
            assert_eq!(session.head().features, [SEALED_IMPORT_FEATURE]);
            assert_eq!(session.head().history_version, 0);
            assert_eq!(session.operations.history_version, 0);
            session.close().await.unwrap();

            let view = Session::view(&backend, addr(), &triple(), &deployment(cipher)).await;
            assert_eq!(view.unwrap().session_start(), Some(start));
            let pinned = pin(&backend, cipher).await.unwrap().unwrap();
            assert_eq!(pinned.session_start(), Some(start));
            let loaded = load(&backend, cipher).await.unwrap();
            assert_eq!(loaded.session_start(), Some(start));
            assert_eq!(loaded.head().features, [SEALED_IMPORT_FEATURE]);
            assert_eq!(loaded.conversation.placed, first_ordinal - 1);
            assert_eq!(loaded.conversation.window_start(), first_ordinal);
        }
    });
}

/// Starts no session can have, with the reason each is refused for.
const BAD_STARTS: [(SessionStart, &str); 6] = [
    (
        SessionStart {
            first_ordinal: 0,
            tag_before: 0,
        },
        "first_ordinal is 0",
    ),
    (
        SessionStart {
            first_ordinal: u64::MAX,
            tag_before: 0,
        },
        "first_ordinal is above the highest ordinal",
    ),
    (
        SessionStart {
            first_ordinal: 901,
            tag_before: 9_007_199_254_740_991,
        },
        "tag_before leaves no part number above it",
    ),
    (
        SessionStart {
            first_ordinal: 901,
            tag_before: u64::MAX,
        },
        "tag_before leaves no part number above it",
    ),
    (
        SessionStart {
            first_ordinal: 1,
            tag_before: 1,
        },
        "tag_before is set for a session that starts at message 1",
    ),
    (
        SessionStart {
            first_ordinal: 1,
            tag_before: 9_007_199_254_740_990,
        },
        "tag_before is set for a session that starts at message 1",
    ),
];

/// Replaces the stored head by itself after `change`, authenticated as a writer would.
async fn rewrite_head(backend: &MemoryBackend, cipher: Cipher, change: impl FnOnce(&mut Head)) {
    let (stored, version) = backend.read_head(&addr()).await.unwrap().unwrap();
    let (mut head, key) = head::open(&stored, &deployment(cipher)).unwrap();
    change(&mut head);
    backend
        .write_head(
            &addr(),
            &head::seal(&head, &key),
            Some(version),
            version + 1,
        )
        .await
        .unwrap();
}

/// A backend holding an archive at 901, committed, or with its creation cut after the head.
async fn stored(cipher: Cipher, creating: bool) -> MemoryBackend {
    let backend = MemoryBackend::default();
    if creating {
        backend.crash_after(Some(1));
        assert!(try_create(&backend, cipher, START).await.is_err());
        backend.crash_after(None);
    } else {
        let session = try_create(&backend, cipher, START).await.unwrap();
        session.close().await.unwrap();
    }
    let (head, _) = backend.read_head(&addr()).await.unwrap().unwrap();
    let (head, _) = head::open(&head, &deployment(cipher)).unwrap();
    assert_eq!(
        matches!(head.residence, Residence::Creating(_)),
        creating,
        "{:?}",
        head.residence
    );
    backend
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

/// No way of opening the stored session accepts its head, each gives `reason`, and none of them
/// writes anything.
async fn refuses_to_open(backend: &MemoryBackend, cipher: Cipher, reason: &str) {
    let before = snapshot(backend).await;
    let deployment = deployment(cipher);
    let errors = [
        load(backend, cipher).await.err(),
        Session::view(backend, addr(), &triple(), &deployment)
            .await
            .err(),
        Session::recover(backend, addr(), &triple(), &deployment, 1)
            .await
            .err(),
        Session::stored_position(&backend, &addr(), &deployment)
            .await
            .err(),
        pin(backend, cipher).await.err(),
    ];
    for error in errors {
        let error = error.expect("a refusal");
        assert_eq!(refused_start(&error), Some(reason), "{error:?}");
    }
    assert_eq!(snapshot(backend).await, before);
}

/// The same starts are refused when a session is created and when a stored head names them, on a
/// committed head and on one whose creation never finished. Nothing is written either way.
fn creation_and_opening_accept_and_refuse_the_same_starts(cipher: Cipher) {
    block_on(async {
        for (start, reason) in BAD_STARTS {
            let backend = MemoryBackend::default();
            let error = try_create(&backend, cipher, start).await.err().unwrap();
            assert_eq!(refused_start(&error), Some(reason), "{start:?}");
            assert!(backend.read_head(&addr()).await.unwrap().is_none());
            assert!(backend.log_names(&addr()).is_empty());
            for creating in [false, true] {
                let backend = stored(cipher, creating).await;
                rewrite_head(&backend, cipher, |head| head.start = Some(start)).await;
                refuses_to_open(&backend, cipher, reason).await;
            }
        }
        let highest = SessionStart {
            first_ordinal: 901,
            tag_before: 9_007_199_254_740_990,
        };
        let backend = MemoryBackend::default();
        try_create(&backend, cipher, highest).await.unwrap();
        let loaded = load(&backend, cipher).await.unwrap();
        assert_eq!(loaded.session_start(), Some(highest));
    });
}

fn a_head_whose_start_and_feature_disagree_is_refused_before_anything_is_written(cipher: Cipher) {
    block_on(async {
        for creating in [false, true] {
            let backend = stored(cipher, creating).await;
            rewrite_head(&backend, cipher, |head| head.features.clear()).await;
            let reason = "start without the feature sealed-import/v1";
            refuses_to_open(&backend, cipher, reason).await;

            let backend = stored(cipher, creating).await;
            rewrite_head(&backend, cipher, |head| head.start = None).await;
            let reason = "the feature sealed-import/v1 without start";
            refuses_to_open(&backend, cipher, reason).await;
        }
    });
}

/// A creation cut at any write before its commit keeps both numbers in its head, so loading it
/// finishes the same session, whose first message then takes the first ordinal.
fn an_interrupted_creation_finishes_with_its_start(cipher: Cipher) {
    block_on(async {
        let mut interrupted = 0;
        for writes in 1.. {
            let backend = MemoryBackend::default();
            backend.crash_after(Some(writes));
            if try_create(&backend, cipher, START).await.is_ok() {
                break;
            }
            interrupted += 1;
            backend.crash_after(None);
            assert!(pin(&backend, cipher).await.unwrap().is_none());
            let mut session = load(&backend, cipher).await.unwrap();
            assert_eq!(session.session_start(), Some(START));
            assert_eq!(session.head().features, [SEALED_IMPORT_FEATURE]);
            let (rows, _) = write_rounds(&mut session, 901, 1).await;
            reads_rows(&session, cipher, &rows).await;
            session.close().await.unwrap();
            let session = load(&backend, cipher).await.unwrap();
            assert_eq!(session.session_start(), Some(START));
            reads_rows(&session, cipher, &rows).await;
        }
        assert!(interrupted >= 3, "{interrupted} cuts");
    });
}

/// The first log's checkpoint has no copy: it is rebuilt from the head, so its count of placed
/// messages has to come from the start there. The same state starts the oldest sealed log.
fn a_damaged_first_checkpoint_is_rebuilt_at_the_start(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let mut session = try_create(&backend, cipher, START).await.unwrap();
        let (rows, _) = write_rounds(&mut session, 901, 2).await;
        session.close().await.unwrap();
        // Opening a writer links the ledger to the records before it, so the recovery can prove
        // that only the checkpoint was lost.
        load(&backend, cipher).await.unwrap().close().await.unwrap();

        let log = backend.log_names(&addr())[0];
        let end = backend.log_end(&addr(), &log).await.unwrap();
        let mut bytes = backend.read_log(&addr(), &log, 0..end).await.unwrap();
        bytes[60] ^= 0x40;
        backend.set_log(&addr(), &log, bytes);
        assert!(matches!(
            load(&backend, cipher).await,
            Err(SessionError::NeedsRecovery)
        ));
        let deployment = deployment(cipher);
        let recovered = Session::recover(&backend, addr(), &triple(), &deployment, 1_000).await;
        let Recovery::Recovered(recovered) = recovered.unwrap() else {
            panic!("the checkpoint must be rebuilt");
        };
        assert!(!recovered.loss_aware);
        let session = load(&backend, cipher).await.unwrap();
        assert_eq!(session.session_start(), Some(START));
        reads_rows(&session, cipher, &rows).await;
        let first = session.from_log_holding(1, 1).await.unwrap();
        assert_eq!(first.checkpoint.conversation.placed, 900);
    });
}

/// The count of messages before the start is not history: with no row written, no number and no
/// id reads anything, whether or not the ledger was sealed.
fn an_empty_archive_has_no_rows_and_no_ids(cipher: Cipher) {
    async fn empty(session: &Session<&MemoryBackend>, cipher: Cipher) {
        for from in [0, 1, 900, 901, 902] {
            assert!(session.entries(from, 10).await.unwrap().is_empty());
        }
        for ordinal in [0, 1, 900, 901] {
            assert_eq!(session.message(ordinal).await.unwrap(), None);
        }
        for mid in BEFORE.into_iter().chain(["m900", "source"]) {
            assert_eq!(session.find_message(mid).await.unwrap(), None);
        }
        for tag in [1, 40, 41, 1_000] {
            assert!(session.tagged_entry(tag).await.unwrap().is_none());
            let found = session.compaction_tagged_entry(tag).await.unwrap();
            assert!(found.is_none());
        }
        let rules = session.sealed_conversation();
        let pinned = pin(session.backend(), cipher).await.unwrap().unwrap();
        let sealed = pinned.sealed_entries(rules, 901, 0, 10).await.unwrap();
        assert!(sealed.is_empty());
        let found = pinned.sealed_message_ordinal(rules, 901, "m1").await;
        assert_eq!(found.unwrap(), None);
    }
    block_on(async {
        let backend = MemoryBackend::default();
        let mut session = try_create(&backend, cipher, START).await.unwrap();
        empty(&session, cipher).await;
        session.seal(None, 0).await.unwrap();
        empty(&session, cipher).await;
        session.close().await.unwrap();
        empty(&load(&backend, cipher).await.unwrap(), cipher).await;
    });
}

/// Rows from 901 on read the same by number, id and part number while they are all open, after
/// each of two seals, and after a cold reopen.
fn reads_count_from_the_first_ordinal_across_seals_and_a_reopen(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let mut session = try_create(&backend, cipher, START).await.unwrap();
        let (rows, starts) = write_rounds(&mut session, 901, 12).await;
        reads_rows(&session, cipher, &rows).await;
        for round in [6, 10] {
            session.seal(Some(starts[round]), 0).await.unwrap();
            assert_eq!(session.conversation.window_start(), 901 + 4 * round as u64);
            assert_eq!(session.session_start(), Some(START));
            reads_rows(&session, cipher, &rows).await;
        }
        session.close().await.unwrap();
        let session = load(&backend, cipher).await.unwrap();
        assert_eq!(session.session_start(), Some(START));
        reads_rows(&session, cipher, &rows).await;
    });
}

/// The library stores a row's bases as given, so a first row can claim a base below
/// `tag_before`. A number an earlier message took still finds nothing, and the first number
/// after it finds the row.
fn part_numbers_before_the_start_are_on_no_row(cipher: Cipher) {
    async fn check(session: &Session<&MemoryBackend>) {
        for tag in [1, 11, 40] {
            let found = session.compaction_tagged_entry(tag).await.unwrap();
            assert!(found.is_none(), "{tag}");
        }
        let found = session.compaction_tagged_entry(41).await.unwrap().unwrap();
        assert_eq!(found.ordinal, 901);
        let facts = found.state.facts.unwrap();
        assert_eq!((facts.tag_base, facts.runner_tag_base), (10, Some(3)));
        // The runner's own numbering has no such limit.
        let found = session.tagged_entry(4).await.unwrap().unwrap();
        assert_eq!(found.ordinal, 901);
    }
    block_on(async {
        let backend = MemoryBackend::default();
        let mut session = try_create(&backend, cipher, START).await.unwrap();
        let row = |ordinal, tag_base, runner| {
            [
                input(vec![text("row")]),
                facts(ordinal, format!("m{}", ordinal - 1), tag_base, runner),
            ]
        };
        session.append(&row(901, 10, Some(3)), true).await.unwrap();
        let cut = session.append(&row(902, 90, None), true).await.unwrap();
        check(&session).await;
        session.seal(Some(cut), 0).await.unwrap();
        check(&session).await;
        session.close().await.unwrap();
        check(&load(&backend, cipher).await.unwrap()).await;
    });
}

/// A local store in a folder of the test's own, removed when dropped.
struct Folder(std::path::PathBuf);

impl Folder {
    fn new() -> Self {
        let name = format!("archive-start-{}", hex(&crate::keys::random_id().0));
        let root = broca_test_support::scratch_root().join(name);
        std::fs::create_dir_all(&root).unwrap();
        Self(root)
    }

    fn features(&self) -> Vec<String> {
        let floor = read_floor(&self.0.join(FEATURE_FLOOR_FILENAME)).unwrap();
        floor.into_iter().collect()
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn a_replacement_keeps_the_start(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let folder = Folder::new();
        let session = try_create(&backend, cipher, START).await.unwrap();
        let mut staged = session
            .stage_replacement(LocalBackend::new(&folder.0), 7, None)
            .await
            .unwrap();
        assert_eq!(staged.session_start(), Some(START));
        assert_eq!(folder.features(), [SEALED_IMPORT_FEATURE]);
        let (rows, _) = write_rounds(&mut staged, 901, 1).await;
        staged.close().await.unwrap();
        let loaded = load(LocalBackend::new(&folder.0), cipher).await.unwrap();
        assert_eq!(loaded.session_start(), Some(START));
        are_rows(&loaded.entries(0, 10).await.unwrap(), &rows);
    });
}

/// The state root names the feature before the first head that needs it is written. A store
/// copied to a root that doesn't name it has it again before a seal commits.
fn the_feature_is_on_the_state_root_and_raised_again_by_a_seal(cipher: Cipher) {
    fn copy(from: &std::path::Path, to: &std::path::Path) {
        std::fs::create_dir_all(to).unwrap();
        for entry in std::fs::read_dir(from).unwrap() {
            let path = entry.unwrap().path();
            let name = path.file_name().unwrap();
            if path.is_dir() {
                copy(&path, &to.join(name));
            } else if !name.to_string_lossy().starts_with(FEATURE_FLOOR_FILENAME) {
                std::fs::copy(&path, to.join(name)).unwrap();
            }
        }
    }
    block_on(async {
        let (one, two) = (Folder::new(), Folder::new());
        let mut session = try_create(LocalBackend::new(&one.0), cipher, START)
            .await
            .unwrap();
        assert_eq!(one.features(), [SEALED_IMPORT_FEATURE]);
        let (rows, _) = write_rounds(&mut session, 901, 1).await;
        session.close().await.unwrap();

        copy(&one.0, &two.0);
        let mut session = load(LocalBackend::new(&two.0), cipher).await.unwrap();
        assert!(two.features().is_empty());
        session.seal(None, 0).await.unwrap();
        assert_eq!(two.features(), [SEALED_IMPORT_FEATURE]);
        assert_eq!(session.head().features, [SEALED_IMPORT_FEATURE]);
        are_rows(&session.entries(0, 10).await.unwrap(), &rows);
    });
}

fn a_session_from_another_constructor_starts_at_one_without_the_feature(cipher: Cipher) {
    block_on(async {
        let folder = Folder::new();
        let mut session = Session::create(
            LocalBackend::new(&folder.0),
            addr(),
            triple(),
            &deployment(cipher),
            true,
        )
        .await
        .unwrap();
        let (rows, starts) = write_rounds(&mut session, 1, 3).await;
        session.seal(Some(starts[1]), 0).await.unwrap();
        session.close().await.unwrap();
        let session = load(LocalBackend::new(&folder.0), cipher).await.unwrap();
        assert_eq!(session.session_start(), None);
        assert_eq!(session.head().start, None);
        assert!(session.head().features.is_empty());
        assert!(folder.features().is_empty());
        for from in [0, 1] {
            are_rows(&session.entries(from, 100).await.unwrap(), &rows);
        }
        assert_eq!(session.find_message("m0").await.unwrap(), Some(1));
        // `tag_before` belongs to archives: here any number above a base finds its row.
        let found = session.compaction_tagged_entry(41).await.unwrap();
        assert_eq!(found.unwrap().ordinal, 1);
        let pinned = pin(session.backend(), cipher).await.unwrap().unwrap();
        assert_eq!(pinned.session_start(), None);
    });
}
