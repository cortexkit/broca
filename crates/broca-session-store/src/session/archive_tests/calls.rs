//! Tool calls an import wrote into an archive session: what a read answers for a call answered
//! on its own row, by later rows or by nobody, before and after a seal, and that rows a run
//! writes after the import read as they do in any other session.

use std::sync::Arc;

use broca_protocol::caller::RunFinishReason;
use broca_protocol::content::{ContentBlock, Message, Role};
use broca_protocol::ids::ToolCallId;
use broca_records::floor::SEALED_IMPORT_FEATURE;
use futures::executor::block_on;

use super::{
    addr, assistant, call, deployment, input, load, pin, reply, text, triple, try_create, START,
};
use crate::backend::{MemoryBackend, SessionBackend as _};
use crate::fold::conversation::{Conversation, EntryState};
use crate::keys::Cipher;
use crate::record::{
    CallFacts, ChangeKind, EntryFacts, ImportReceipt, Input, Placement, Record, RunEnd, RunStart,
    Stream, TurnFacts, Unanswered,
};
use crate::segment::Segment;
use crate::session::read::served_window;
use crate::session::seal::Pruning;
use crate::session::{Carry, Session, SessionError, StoredEntry};

cipher_tests!(
    calls_of_every_form_read_the_same_before_and_after_a_seal,
    rows_the_seal_accepts_today_read_the_same_after_it,
    a_cut_never_parts_an_imported_call_from_its_results,
    a_run_after_an_import_reads_as_in_any_other_session,
    a_split_turn_of_a_run_is_joined_by_the_session_and_refused_by_the_sealed_reader,
    another_session_keeps_the_sealed_readers_error_for_imported_rows,
);

type Archive<'a> = Session<&'a MemoryBackend>;

/// One row to import: its message, and its calls' facts when it has any.
struct Row {
    message: Message,
    calls: Vec<CallFacts>,
}

fn row(role: Role, content: Vec<ContentBlock>) -> Row {
    Row {
        message: Message::new(role, content),
        calls: Vec::new(),
    }
}

/// A row of more than a block's target size, so its group fills a block of its own.
fn wide(role: Role, mut content: Vec<ContentBlock>) -> Row {
    content.insert(0, text(&"wide ".repeat(4_000)));
    row(role, content)
}

fn result(id: &str, output: &str) -> ContentBlock {
    serde_json::from_value(serde_json::json!({
        "type": "tool_result", "tool_call_id": id,
        "output": {"kind": "text", "text": output}, "is_error": false
    }))
    .unwrap()
}

fn call_facts(id: &str, key: &str, unanswered: Option<Unanswered>) -> CallFacts {
    CallFacts {
        tool_call_id: ToolCallId(id.into()),
        call_key: key.into(),
        schema_pin: None,
        carrier: Some("another-runner".into()),
        dispatched_to: Some("tools".into()),
        dispatched_at_ms: Some(10),
        finished_at_ms: Some(20),
        unanswered,
        tool_route: None,
    }
}

/// An assistant row whose calls are answered on the row itself: two pairs under one id, with
/// text around them.
fn inline() -> Row {
    let mut row = wide(
        Role::Assistant,
        vec![
            call("same"),
            result("same", "first"),
            text("between"),
            call("same"),
            result("same", "second"),
            text("after"),
        ],
    );
    row.calls = vec![
        call_facts("same", "inline/1", None),
        call_facts("same", "inline/2", None),
    ];
    row
}

/// An assistant row whose calls nobody ran: one with only a reason, and one denied with the
/// text the runner wrote for the model.
fn unanswered() -> Row {
    let mut row = wide(
        Role::Assistant,
        vec![
            call("never"),
            call("denied"),
            result("denied", "not allowed"),
        ],
    );
    row.calls = vec![
        call_facts("never", "unanswered/1", Some(Unanswered::NotExecuted)),
        call_facts("denied", "unanswered/2", Some(Unanswered::Denied)),
    ];
    row
}

/// Rows holding calls of every form, ending with `last`; the ordinal each block starts at when
/// every group fills one; and the rows whose results come in the row after them, as a tool row.
fn every_form(last: Row) -> (Vec<Row>, Vec<u64>, Vec<u64>) {
    let rows = vec![
        wide(Role::User, vec![]),                                     // 901
        inline(),                                                     // 902
        wide(Role::User, vec![]),                                     // 903
        unanswered(),                                                 // 904
        wide(Role::User, vec![]),                                     // 905
        wide(Role::Assistant, vec![call("a"), call("b"), call("c")]), // 906
        // A person's row can carry results too, in any order of calls.
        row(Role::User, vec![result("b", "two"), text("and this")]), // 907
        row(Role::Tool, vec![result("a", "one")]),                   // 908
        row(Role::Tool, vec![result("c", "three")]),                 // 909
        wide(Role::User, vec![]),                                    // 910
        wide(Role::Assistant, vec![call("a"), call("b")]),           // 911
        row(Role::Tool, vec![result("a", "one")]),                   // 912
        row(Role::User, vec![result("b", "two"), text("and that")]), // 913
        wide(Role::User, vec![]),                                    // 914
        last,                                                        // 915
    ];
    let blocks = vec![901, 902, 903, 904, 905, 906, 910, 911, 914, 915];
    (rows, blocks, vec![911])
}

/// Rows `seal_import_end` already accepts: results only in tool rows after their call. The
/// assistant row keeps reasoning a provider encrypted.
fn separate_results() -> (Vec<Row>, Vec<u64>, Vec<u64>) {
    let mut turn = wide(
        Role::Assistant,
        vec![
            ContentBlock::RedactedReasoning {
                data: "encrypted by the provider".into(),
                provider_format: None,
            },
            ContentBlock::Reasoning {
                text: "thinks".into(),
                signature: Some("signed by the provider".into()),
            },
            call("a"),
            call("b"),
        ],
    );
    turn.calls = vec![call_facts("a", "separate/1", None)];
    let rows = vec![
        wide(Role::User, vec![]),                   // 901
        turn,                                       // 902
        row(Role::Tool, vec![result("b", "two")]),  // 903
        row(Role::Tool, vec![result("a", "one")]),  // 904
        wide(Role::User, vec![]),                   // 905
        wide(Role::Assistant, vec![call("a")]),     // 906
        row(Role::Tool, vec![result("a", "last")]), // 907
    ];
    (rows, vec![901, 902, 905, 906], vec![902, 906])
}

fn run_start(run: &str) -> Record {
    Record::RunStart(Box::new(RunStart {
        named_speaker: None,
        kept_notice: None,
        run_id: run.into(),
        model: serde_json::from_value(
            serde_json::json!({"provider_module_id": "import", "model_id": "import"}),
        )
        .unwrap(),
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

/// An imported group, and what every read must answer for its rows. Both come from the source
/// rows, never from a store read.
struct Group {
    records: Vec<Record>,
    ids: Vec<(String, u64)>,
    expected: Vec<StoredEntry>,
}

/// `rows` as one imported group whose first row takes `first`. `joined` names the rows whose
/// `next` is the row after them.
fn group(first: u64, rows: Vec<Row>, joined: &[u64]) -> Group {
    let mut records = vec![run_start("import")];
    let mut ids = Vec::new();
    let mut expected: Vec<StoredEntry> = Vec::new();
    for (row, ordinal) in rows.into_iter().zip(first..) {
        let message = Arc::new(row.message);
        let Record::Input(mut record) = input(Vec::new()) else {
            unreachable!("`input` builds an input");
        };
        record.run_id = "import".into();
        record.placement = Placement::Imported;
        record.message = Arc::clone(&message);
        records.push(Record::Input(record));
        let turn = (!row.calls.is_empty()).then(|| {
            Arc::new(TurnFacts {
                ordinal,
                calls: row.calls,
            })
        });
        records.extend(turn.clone().map(Record::TurnFacts));
        let mid = format!("source-{ordinal}");
        let tag_base = START.tag_before + (ordinal - first) * 10;
        let facts = facts(ordinal, mid.clone(), tag_base, false, None);
        records.push(Record::EntryFacts(Arc::clone(&facts)));
        ids.push((mid, ordinal));
        if let Some(before) = expected
            .last_mut()
            .filter(|before| joined.contains(&before.ordinal))
        {
            before.next = Some(Arc::clone(&message));
        }
        expected.push(StoredEntry {
            ordinal,
            message,
            next: None,
            state: EntryState {
                facts: Some(facts),
                turn,
                ..EntryState::default()
            },
            open: false,
        });
    }
    records.push(Record::RunEnd(RunEnd {
        run_id: "import".into(),
        reason: RunFinishReason::Completed,
        usage: None,
        ts_ms: None,
        retries_used: 0,
        interrupt_reason: None,
        error: None,
    }));
    Group {
        records,
        ids,
        expected,
    }
}

fn facts(
    ordinal: u64,
    mid: String,
    tag_base: u64,
    native: bool,
    run_id: Option<&str>,
) -> Arc<EntryFacts> {
    let Record::EntryFacts(mut facts) = super::facts(ordinal, mid, tag_base, None) else {
        unreachable!("`facts` builds entry facts");
    };
    let written = Arc::make_mut(&mut facts);
    written.native = native;
    written.run_id = run_id.map(Into::into);
    written.created_at_ms = Some(2_000 + ordinal);
    facts
}

async fn import(session: &mut Archive<'_>, group: &Group) {
    let receipt = ImportReceipt {
        import_id: "import".into(),
        digest: "digest".into(),
        shape: "runner".into(),
        moves: Vec::new(),
        imported_messages: group.expected.len() as u64,
        dropped_system_messages: 0,
        sealed_move: None,
    };
    session
        .append_import(&group.records, Vec::new(), group.ids.clone(), &receipt)
        .await
        .unwrap();
}

/// Seals everything the session holds, as `seal_import_end` does, without its checks of which
/// calls an import may hold: those are not what is tested here.
async fn seal_unchecked(session: &mut Archive<'_>) {
    let open = session.read_open_log().await.unwrap();
    let cut = session.next_seq();
    session
        .seal_read(
            ChangeKind::Cut,
            Some(cut),
            Pruning::Nothing,
            &Carry::default(),
            open,
            0,
        )
        .await
        .unwrap();
}

/// Every way of reading the session gives exactly `expected`, one row at a time and together,
/// and so does the pinned sealed reader once the rows are sealed.
async fn reads(session: &Archive<'_>, cipher: Cipher, expected: &[StoredEntry]) {
    let first = expected[0].ordinal;
    let all = session.entries(first, expected.len()).await.unwrap();
    assert_eq!(all, expected);
    for entry in expected {
        let ordinal = entry.ordinal;
        let one = session.entries(ordinal, 1).await.unwrap();
        assert_eq!(one, std::slice::from_ref(entry), "{ordinal}");
        let message = session.message(ordinal).await.unwrap();
        assert_eq!(message.as_ref(), Some(&entry.message));
        let facts = entry.state.facts.as_ref().unwrap();
        let found = session.entry_by_mid(&facts.mid).await.unwrap();
        assert_eq!(found.as_ref(), Some(entry));
        let tagged = session.compaction_tagged_entry(facts.tag_base + 1).await;
        assert_eq!(tagged.unwrap().as_ref(), Some(entry));
    }
    let window = session.conversation.window_start();
    let sealed: Vec<StoredEntry> = expected
        .iter()
        .filter(|entry| entry.ordinal < window)
        .cloned()
        .collect();
    let rules = session.sealed_conversation();
    let pinned = pin(session.backend(), cipher).await.unwrap().unwrap();
    let all = pinned.sealed_entries(rules, window, first, 1_000).await;
    assert_eq!(all.unwrap(), sealed);
    for entry in &sealed {
        let one = pinned.sealed_entries(rules, window, entry.ordinal, 1).await;
        assert_eq!(one.unwrap(), std::slice::from_ref(entry));
    }
}

/// The first ordinal of each block of the session's one sealed transcript segment.
async fn block_starts(session: &Archive<'_>) -> Vec<u64> {
    let backend = session.backend();
    let mut names = backend.object_names(&addr());
    names.retain(|name| name.ends_with("/t"));
    let [name] = names.as_slice() else {
        panic!("one transcript segment, not {names:?}");
    };
    let bytes = backend.get_object(&addr(), name).await.unwrap().unwrap();
    let key = session.key.frame_key();
    let segment = Segment::open(&bytes, &key, name.as_bytes()).unwrap();
    let blocks = &segment.index.blocks;
    blocks.iter().map(|b| b.first_ordinal.unwrap()).collect()
}

/// Imports `rows` into an archive at 901 and reads them open, then sealed, then through a fresh
/// handle, which has nothing of them in memory.
async fn reads_across_a_seal(
    cipher: Cipher,
    (rows, blocks, joined): (Vec<Row>, Vec<u64>, Vec<u64>),
    checked: bool,
) {
    let backend = MemoryBackend::default();
    let mut session = try_create(&backend, cipher, START).await.unwrap();
    let group = group(901, rows, &joined);
    import(&mut session, &group).await;
    reads(&session, cipher, &group.expected).await;
    if checked {
        session.seal_import_end(0).await.unwrap();
    } else {
        seal_unchecked(&mut session).await;
    }
    assert_eq!(block_starts(&session).await, blocks);
    reads(&session, cipher, &group.expected).await;
    session.close().await.unwrap();

    let fresh = load(&backend, cipher).await.unwrap();
    assert!(fresh.conversation.messages.is_empty());
    let open = fresh.open_log_records().await.unwrap();
    assert!(open.iter().all(|(_, r)| r.stream() == Stream::Ledger));
    reads(&fresh, cipher, &group.expected).await;
}

/// A call answered on its row, by a user row, by several rows or by nobody reads the same open
/// and sealed. The archive ends once on an inline turn and once on an unanswered one: a sealed
/// read of its last row must not ask for a row after it.
fn calls_of_every_form_read_the_same_before_and_after_a_seal(cipher: Cipher) {
    block_on(async {
        for last in [inline(), unanswered()] {
            reads_across_a_seal(cipher, every_form(last), false).await;
        }
    });
}

fn rows_the_seal_accepts_today_read_the_same_after_it(cipher: Cipher) {
    block_on(reads_across_a_seal(cipher, separate_results(), true));
}

fn every_form_through_the_checked_seal(cipher: Cipher) {
    block_on(async {
        for last in [inline(), unanswered()] {
            reads_across_a_seal(cipher, every_form(last), true).await;
        }
    });
}

#[test]
#[ignore = "seal_import_end still refuses inline results, unanswered calls and results in user rows"]
fn calls_of_every_form_seal_through_seal_import_end_plain() {
    every_form_through_the_checked_seal(Cipher::None);
}

#[test]
#[ignore = "seal_import_end still refuses inline results, unanswered calls and results in user rows"]
fn calls_of_every_form_seal_through_seal_import_end_encrypted() {
    every_form_through_the_checked_seal(Cipher::XChaCha20Poly1305);
}

/// What the fold serves for `rows` before any of them is sealed.
fn folded(rows: Vec<Row>) -> Vec<StoredEntry> {
    let mut conversation = Conversation::new(true);
    for record in group(1, rows, &[]).records {
        if record.stream() == Stream::Transcript {
            conversation.apply(&record).unwrap();
        }
    }
    served_window(&conversation).unwrap()
}

#[test]
fn an_inline_tool_turn_is_complete_on_its_own_row() {
    for rows in [vec![inline()], vec![inline(), row(Role::User, vec![])]] {
        let entry = folded(rows).remove(0);
        assert!(entry.next.is_none());
        assert!(!entry.open);
    }
}

#[test]
fn an_unanswered_tool_turn_is_complete_on_its_own_row() {
    for rows in [
        vec![unanswered()],
        vec![unanswered(), row(Role::User, vec![])],
    ] {
        let entry = folded(rows).remove(0);
        assert!(entry.next.is_none());
        assert!(!entry.open);
    }
}

/// Only a tool row right after the calls is their `next`. A user row with results never is, and
/// neither is any result row after the first; each is an entry of its own.
#[test]
fn only_a_tool_row_right_after_the_calls_is_their_next() {
    let calls = || row(Role::Assistant, vec![call("a"), call("b")]);
    let tool = |id| row(Role::Tool, vec![result(id, "tool")]);
    let user = |id| row(Role::User, vec![result(id, "user"), text("more")]);
    for (rows, joined) in [
        (vec![calls(), tool("a"), tool("b")], true),
        (vec![calls(), tool("a"), user("b")], true),
        (vec![calls(), user("a"), tool("b")], false),
        (vec![calls(), user("a"), user("b")], false),
    ] {
        let messages: Vec<Message> = rows.iter().map(|row| row.message.clone()).collect();
        let entries = folded(rows);
        assert_eq!(entries.len(), messages.len());
        for ((entry, message), ordinal) in entries.iter().zip(&messages).zip(1..) {
            assert_eq!((entry.ordinal, &*entry.message), (ordinal, message));
            assert!(!entry.open);
        }
        let next = joined.then_some(&messages[1]);
        assert_eq!(entries[0].next.as_deref(), next);
        assert!(entries[1..].iter().all(|entry| entry.next.is_none()));
    }
}

/// A cut asked for at a row that carries an imported call's results falls before the call, or is
/// refused when it names that row's record: results left in the open log would be missing from
/// a sealed read of the call.
fn a_cut_never_parts_an_imported_call_from_its_results(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let mut session = try_create(&backend, cipher, START).await.unwrap();
        let (rows, _, joined) = every_form(inline());
        let group = group(901, rows, &joined);
        let first = session.next_seq();
        import(&mut session, &group).await;
        let mut results = 0;
        for (record, seq) in group.records.iter().zip(first..) {
            let Record::Input(input) = record else {
                continue;
            };
            let content = &input.message.content;
            if input.message.role != Role::Assistant
                && matches!(content.first(), Some(ContentBlock::ToolResult(_)))
            {
                results += 1;
                let refused = session.seal(Some(seq), 0).await;
                assert!(matches!(refused, Err(SessionError::BadCut(at)) if at == seq));
            }
        }
        assert_eq!(results, 5);
        for (asked, falls) in [(909, 906), (913, 911)] {
            let cut = session.seal_at_entry(asked, &Carry::default(), 0).await;
            cut.unwrap().expect("a cut");
            assert_eq!(session.conversation.window_start(), falls);
            reads(&session, cipher, &group.expected).await;
        }
    });
}

/// `entry` as the same row reads in a session whose rows lie `shift` lower. The two sessions
/// mint ids under their own generation, so only the part after it is compared.
fn shifted(mut entry: StoredEntry, shift: u64) -> StoredEntry {
    entry.ordinal -= shift;
    if let Some(facts) = &mut entry.state.facts {
        let facts = Arc::make_mut(facts);
        facts.ordinal -= shift;
        facts.created_at_ms = None;
        facts.written_at_ms = None;
        facts.mid = facts.mid.rsplit(['.', '-']).next().unwrap().to_owned();
    }
    if let Some(turn) = &mut entry.state.turn {
        Arc::make_mut(turn).ordinal -= shift;
    }
    entry
}

/// A session that imported two plain rows and sealed them, at 901 in an archive or at 1 in a
/// session that is none, and the ordinal its next row takes.
async fn imported(backend: &MemoryBackend, cipher: Cipher, archive: bool) -> (Archive<'_>, u64) {
    let (mut session, first) = if archive {
        let session = try_create(backend, cipher, START).await.unwrap();
        (session, START.first_ordinal)
    } else {
        let deployment = deployment(cipher);
        let session = Session::create(backend, addr(), triple(), &deployment, true).await;
        (session.unwrap(), 1)
    };
    let rows = vec![
        row(Role::User, vec![text("before")]),
        row(Role::Assistant, vec![text("answer")]),
    ];
    import(&mut session, &group(first, rows, &[])).await;
    session.seal_import_end(0).await.unwrap();
    (session, first + 2)
}

/// Appends `records` with the facts of the row at `ordinal`, as a run writes them.
async fn write(
    session: &mut Archive<'_>,
    mut records: Vec<Record>,
    ordinal: u64,
    native: bool,
) -> u64 {
    let mid = session.message_id(records.len() as u64);
    let tag_base = START.tag_before + (ordinal % 100) * 10;
    let facts = facts(ordinal, mid, tag_base, native, Some("r"));
    records.push(Record::EntryFacts(facts));
    session.append(&records, true).await.unwrap()
}

/// Runs two tool turns after an import, sealing the session's ledger while a call is still
/// running and the whole run at its end, and returns what every read answers at each step, with
/// the rows numbered from 1.
async fn native_run(cipher: Cipher, archive: bool) -> Vec<Vec<StoredEntry>> {
    async fn step(session: &Archive<'_>, from: u64, shift: u64, steps: &mut Vec<Vec<StoredEntry>>) {
        let entries = session.entries(from, 100).await.unwrap();
        for entry in &entries {
            let one = session.entries(entry.ordinal, 1).await.unwrap();
            assert_eq!(one, std::slice::from_ref(entry));
            let facts = entry.state.facts.as_ref().unwrap();
            assert_eq!(facts.ordinal, entry.ordinal);
            let found = session.find_message(&facts.mid).await.unwrap();
            assert_eq!(found, Some(entry.ordinal));
            let tagged = session.compaction_tagged_entry(facts.tag_base + 1).await;
            assert_eq!(tagged.unwrap().as_ref(), Some(entry));
        }
        steps.push(entries.into_iter().map(|e| shifted(e, shift)).collect());
    }

    let backend = MemoryBackend::default();
    let (mut session, first) = imported(&backend, cipher, archive).await;
    let shift = first - 3;
    let mut steps = Vec::new();

    let ask = write(&mut session, vec![input(vec![text("ask")])], first, false).await;
    assert_eq!(session.conversation.placed, first);
    step(&session, first, shift, &mut steps).await;

    let calling = assistant(vec![text("calls"), call("n1"), call("n2")]);
    write(&mut session, vec![calling], first + 1, true).await;
    step(&session, first, shift, &mut steps).await;
    // Neither a seal of the ledger nor one of everything before the run settles the call.
    session.seal(None, 0).await.unwrap();
    step(&session, first, shift, &mut steps).await;
    session.seal(Some(ask), 0).await.unwrap();
    step(&session, first, shift, &mut steps).await;
    session
        .append(&[reply("n1", "one".into())], true)
        .await
        .unwrap();
    step(&session, first, shift, &mut steps).await;
    for entries in &steps[1..] {
        assert_eq!(entries.len(), 2);
        assert!(entries[1].open && entries[1].next.is_none());
    }
    let turn = Record::TurnFacts(Arc::new(TurnFacts {
        ordinal: first + 1,
        calls: vec![
            call_facts("n1", "native/1", None),
            call_facts("n2", "native/2", Some(Unanswered::Interrupted)),
        ],
    }));
    let settled = vec![reply("n2", "stopped".into()), turn];
    write(&mut session, settled, first + 2, false).await;
    step(&session, first, shift, &mut steps).await;
    let placed = steps.last().unwrap();
    assert!(!placed[1].open);
    assert_eq!(placed[1].next.as_ref(), Some(&placed[2].message));

    write(
        &mut session,
        vec![assistant(vec![text("done")])],
        first + 3,
        true,
    )
    .await;
    let next = write(
        &mut session,
        vec![input(vec![text("next")])],
        first + 4,
        false,
    )
    .await;
    step(&session, first, shift, &mut steps).await;
    session.seal(Some(next), 0).await.unwrap();
    assert_eq!(session.conversation.window_start(), first + 4);
    step(&session, first, shift, &mut steps).await;

    let rules = session.sealed_conversation();
    let pinned = pin(&backend, cipher).await.unwrap().unwrap();
    let sealed = pinned.sealed_entries(rules, first + 4, first, 100).await;
    steps.push(
        sealed
            .unwrap()
            .into_iter()
            .map(|e| shifted(e, shift))
            .collect(),
    );

    let start = archive.then_some(START);
    assert_eq!(session.session_start(), start);
    assert_eq!(pinned.session_start(), start);
    let features = &session.head().features;
    assert_eq!(features.iter().any(|f| f == SEALED_IMPORT_FEATURE), archive);
    if archive {
        for tag in [1, START.tag_before] {
            assert!(session
                .compaction_tagged_entry(tag)
                .await
                .unwrap()
                .is_none());
        }
        assert_eq!(session.find_message("m1").await.unwrap(), None);
    }
    session.close().await.unwrap();
    let session = load(&backend, cipher).await.unwrap();
    step(&session, first, shift, &mut steps).await;
    steps
}

/// A chat that goes on in its archive writes rows as in any session: the ordinals continue, a
/// running call is open, and every read gives what the same run gives elsewhere.
fn a_run_after_an_import_reads_as_in_any_other_session(cipher: Cipher) {
    block_on(async {
        let archive = native_run(cipher, true).await;
        let other = native_run(cipher, false).await;
        assert_eq!(archive.len(), other.len());
        for (at, (archive, other)) in archive.iter().zip(&other).enumerate() {
            assert_eq!(archive, other, "step {at}");
        }
    });
}

/// A run's input can hold an earlier turn: a call and its tool row as two inputs, which a cut
/// may part. The session finds the results in its window; the sealed reader has no window, so
/// it refuses rather than serve the call as if it had no result. Both hold in an archive too.
fn a_split_turn_of_a_run_is_joined_by_the_session_and_refused_by_the_sealed_reader(cipher: Cipher) {
    block_on(async {
        for archive in [true, false] {
            let backend = MemoryBackend::default();
            let (mut session, first) = imported(&backend, cipher, archive).await;
            let mut rows = Vec::new();
            for (role, content) in [
                (Role::User, vec![text("ask")]),
                (Role::Assistant, vec![call("c")]),
                (Role::Tool, vec![result("c", "output")]),
            ] {
                let Record::Input(mut record) = input(Vec::new()) else {
                    unreachable!("`input` builds an input");
                };
                record.message = Arc::new(Message::new(role, content));
                rows.push(Record::Input(record));
            }
            let output = rows[2].clone();
            let mut cut = 0;
            for (record, ordinal) in rows.into_iter().zip(first..) {
                cut = write(&mut session, vec![record], ordinal, false).await;
            }
            session.seal(Some(cut), 0).await.unwrap();
            assert_eq!(session.conversation.window_start(), first + 2);

            let calling = session.entries(first + 1, 1).await.unwrap().remove(0);
            let Record::Input(Input { message, .. }) = output else {
                unreachable!("built above");
            };
            assert_eq!(calling.next, Some(message));
            assert!(!calling.open);
            sealed_reader_refuses(&session, cipher, first + 1).await;
        }
    });
}

/// The sealed reader gives the error for a call whose results may be in the open window.
async fn sealed_reader_refuses(session: &Archive<'_>, cipher: Cipher, ordinal: u64) {
    let rules = session.sealed_conversation();
    let window = session.conversation.window_start();
    let pinned = pin(session.backend(), cipher).await.unwrap().unwrap();
    let read = pinned.sealed_entries(rules, window, ordinal, 1).await;
    assert!(
        matches!(&read, Err(SessionError::Fold(why)) if why == "split tool turn needs the open window"),
        "{read:?}"
    );
}

/// Outside an archive nothing says that an imported call's results never come later, so the
/// sealed reader still asks for the window.
fn another_session_keeps_the_sealed_readers_error_for_imported_rows(cipher: Cipher) {
    block_on(async {
        for last in [inline(), unanswered()] {
            let backend = MemoryBackend::default();
            let deployment = deployment(cipher);
            let session = Session::create(&backend, addr(), triple(), &deployment, true).await;
            let mut session = session.unwrap();
            let group = group(1, vec![row(Role::User, vec![text("ask")]), last], &[]);
            import(&mut session, &group).await;
            seal_unchecked(&mut session).await;
            assert_eq!(session.entries(1, 2).await.unwrap(), group.expected);
            sealed_reader_refuses(&session, cipher, 2).await;
        }
    });
}
