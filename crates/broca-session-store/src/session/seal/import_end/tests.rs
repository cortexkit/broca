use broca_protocol::caller::RunFinishReason;
use broca_protocol::content::{ContentBlock, MediaRef, Message, Role};
use broca_protocol::ids::{MessageId, ToolCallId};
use broca_protocol::request::ModelHandle;
use futures::executor::block_on;
use sha2::{Digest as _, Sha256};

use crate::backend::{MemoryBackend, SessionAddr, SessionBackend as _};
use crate::codec::{hex, Id128, Message as _};
use crate::head::{Residence, SessionTriple};
use crate::keys::{Cipher, DeploymentKey};
use crate::record::{
    Assistant, CallFacts, EntryFacts, ImportReceipt, Input, Placement, Record, RunEnd, RunStart,
    Stream, TurnFacts,
};
use crate::session::{NewInputMedia, Session, SessionError};

cipher_tests!(
    the_whole_imported_window_seals_and_reads_back_after_a_reload,
    a_second_imported_group_seals_after_the_first_and_both_read_back,
    an_interrupted_import_end_loads_to_before_or_after_it,
    a_failed_import_end_undoes_itself_and_runs_again,
    sealed_import_display_refuses_append_before_any_write,
    sealed_import_display_in_the_log_refuses_seal_and_load,
);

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

fn model() -> ModelHandle {
    serde_json::from_value(
        serde_json::json!({"provider_module_id": "import", "model_id": "import"}),
    )
    .unwrap()
}

fn image(bytes: &[u8]) -> MediaRef {
    serde_json::from_value(serde_json::json!({
        "kind": "image",
        "mime": "image/png",
        "byte_size": bytes.len(),
        "sha256": hex(&Sha256::digest(bytes)),
        "width": 1,
        "height": 1,
    }))
    .unwrap()
}

fn start(run: &str, seeded: bool) -> Record {
    Record::RunStart(Box::new(RunStart {
        named_speaker: None,
        kept_notice: None,
        run_id: run.into(),
        model: model(),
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
        seeded: seeded.then_some(true),
        refusal_schedule: None,
        imported_ids: None,
        render_identity: None,
        model_follow: None,
        refuse_spend_limit: None,
        message_marks: None,
    }))
}

fn end(run: &str) -> Record {
    Record::RunEnd(RunEnd {
        run_id: run.into(),
        reason: RunFinishReason::Completed,
        usage: None,
        ts_ms: None,
        retries_used: 0,
        interrupt_reason: None,
        error: None,
    })
}

fn input(run: &str, placement: Placement, message: Message) -> Record {
    Record::Input(Input {
        run_id: run.into(),
        placement,
        message: std::sync::Arc::new(message),
        written_at_ms: None,
        submission_id: None,
        notice: None,
        tags_v1: None,
        receipt_seq: None,
        pruned: Vec::new(),
        media: Vec::new(),
    })
}

fn text(text: &str) -> ContentBlock {
    ContentBlock::Text { text: text.into() }
}

fn call(id: &str, signature: Option<&str>) -> ContentBlock {
    serde_json::from_value(serde_json::json!({
        "type": "tool_call", "tool_call_id": id, "tool_name": "read", "input": {"path": id},
        "thought_signature": signature,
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

fn result_parts(id: &str, parts: &[&str]) -> ContentBlock {
    let parts: Vec<_> = parts
        .iter()
        .map(|text| serde_json::json!({"kind": "text", "text": text}))
        .collect();
    serde_json::from_value(serde_json::json!({
        "type": "tool_result", "tool_call_id": id,
        "output": {"kind": "parts", "parts": parts}, "is_error": false
    }))
    .unwrap()
}

fn call_facts(id: &str, key: &str) -> CallFacts {
    CallFacts {
        tool_call_id: ToolCallId(id.into()),
        call_key: key.into(),
        schema_pin: None,
        carrier: Some("thalamus-harness".into()),
        dispatched_to: Some("aft".into()),
        dispatched_at_ms: None,
        finished_at_ms: None,
        unanswered: None,
        tool_route: None,
        display_fact: None,
    }
}

fn facts(ordinal: u64, mid: &str, tag_base: u64) -> Record {
    Record::EntryFacts(std::sync::Arc::new(EntryFacts {
        send_id: None,
        named_speaker: None,
        kept_notice: None,
        ordinal,
        written_at_ms: Some(1_000 + ordinal),
        tag_base,
        notice: None,
        usage: None,
        generated_under: None,
        native: false,
        render_tags: false,
        clean_reply: false,
        mid: mid.into(),
        run_id: None,
        created_at_ms: Some(500 + ordinal),
        delivery_mode: None,
        delivery_tool_call_id: None,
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
        notices: Vec::new(),
        runner_tag_base: None,
        legacy_view_seq: None,
    }))
}

fn receipt(messages: u64) -> ImportReceipt {
    ImportReceipt {
        import_id: "archive-import".into(),
        digest: "d".into(),
        shape: "runner".into(),
        moves: Vec::new(),
        imported_messages: messages,
        dropped_system_messages: 0,
        sealed_move: None,
        move_id: None,
    }
}

/// One imported row: its message, and the call facts of its turn when it has them.
struct Row {
    message: Message,
    calls: Option<Vec<CallFacts>>,
}

fn row(role: Role, content: Vec<ContentBlock>) -> Row {
    Row {
        message: Message::new(role, content),
        calls: None,
    }
}

/// The rows of one imported group labelled `label`: a user row with an image; an assistant row
/// with signed reasoning and three calls, the first with a thought signature, and call facts for
/// the first two only; the calls' results split over three rows in another order than the calls,
/// the first call's in two parts of one block; a user row; an assistant row with redacted
/// reasoning repeating the first call's id, without call facts; and last, that call's result.
fn rows(label: &str) -> Vec<Row> {
    let picture = picture(label);
    let mut turn = row(
        Role::Assistant,
        vec![
            ContentBlock::Reasoning {
                text: format!("{label} thinks").into(),
                signature: Some(format!("{label}-reasoning-signature").into()),
            },
            text(&format!("{label} calls")),
            call("c1", Some(&format!("{label}-thought-signature"))),
            call("c2", None),
            call("c3", None),
        ],
    );
    turn.calls = Some(vec![
        call_facts("c1", &format!("{label}/c1")),
        call_facts("c2", &format!("{label}/c2")),
    ]);
    vec![
        row(
            Role::User,
            vec![
                text(&format!("{label} looks")),
                ContentBlock::Media(image(&picture)),
            ],
        ),
        turn,
        row(Role::Tool, vec![result("c2", "second call, done first")]),
        row(
            Role::Tool,
            vec![result_parts("c1", &["first call, part one", "part two"])],
        ),
        row(Role::Tool, vec![result("c3", "third call")]),
        row(Role::User, vec![text(&format!("{label} again"))]),
        row(
            Role::Assistant,
            vec![
                ContentBlock::RedactedReasoning {
                    data: format!("{label}-redacted").into(),
                    provider_format: None,
                },
                call("c1", None),
            ],
        ),
        row(Role::Tool, vec![result("c1", "the repeated id's result")]),
    ]
}

fn picture(label: &str) -> Vec<u8> {
    format!("{label} picture").into_bytes()
}

/// An imported group as `append_import` takes it, and what each message reads back as.
struct Group {
    first: u64,
    records: Vec<Record>,
    media: Vec<NewInputMedia>,
    /// Each message's source id and ordinal.
    ids: Vec<(String, u64)>,
    messages: Vec<Message>,
    tags: Vec<u64>,
    /// The facts of the first turn with call facts.
    turn: Option<TurnFacts>,
    picture: Vec<u8>,
}

/// The rows as the group of run `run` labelled `label`, its first message placed at `first`:
/// each input followed by its turn facts, when it has them, and its entry facts, under a sparse
/// tag numbering.
fn build(run: &str, first: u64, label: &str, rows: Vec<Row>) -> Group {
    let mut records = vec![start(run, true)];
    let mut ids = Vec::new();
    let mut messages = Vec::new();
    let mut tags = Vec::new();
    let mut turn = None;
    for (at, row) in rows.into_iter().enumerate() {
        let ordinal = first + at as u64;
        let mid = format!("{label}-{at}");
        let tag = first * 1_000 + (at as u64).pow(2) * 7;
        records.push(input(run, Placement::Imported, row.message.clone()));
        if let Some(calls) = row.calls {
            let facts = TurnFacts { ordinal, calls };
            turn.get_or_insert_with(|| facts.clone());
            records.push(Record::TurnFacts(std::sync::Arc::new(facts)));
        }
        records.push(facts(ordinal, &mid, tag));
        ids.push((mid, ordinal));
        messages.push(row.message);
        tags.push(tag);
    }
    records.push(end(run));
    let picture = picture(label);
    Group {
        first,
        media: vec![NewInputMedia {
            record: 1,
            message: 0,
            block: 1,
            part: None,
            bytes: picture.clone(),
        }],
        records,
        ids,
        messages,
        tags,
        turn,
        picture,
    }
}

fn group(run: &str, first: u64, label: &str) -> Group {
    build(run, first, label, rows(label))
}

impl Group {
    fn mid(&self, at: usize) -> &str {
        &self.ids[at].0
    }

    fn last(&self) -> u64 {
        self.first + self.messages.len() as u64 - 1
    }
}

async fn create(backend: &MemoryBackend, cipher: Cipher) -> Session<&MemoryBackend> {
    Session::create(backend, addr(), triple(), &deployment(cipher), true)
        .await
        .unwrap()
}

async fn load(backend: &MemoryBackend, cipher: Cipher) -> Session<&MemoryBackend> {
    Session::load(backend, addr(), &triple(), &deployment(cipher))
        .await
        .unwrap()
}

async fn import(session: &mut Session<&MemoryBackend>, group: &Group, ids: Vec<(String, u64)>) {
    session
        .append_import(
            &group.records,
            group.media.clone(),
            ids,
            &receipt(group.messages.len() as u64),
        )
        .await
        .unwrap();
}

fn set_display(record: &mut Record) {
    let Record::EntryFacts(facts) = record else {
        panic!("expected entry facts");
    };
    std::sync::Arc::make_mut(facts).imported_display = Some(Box::new(
        broca_protocol::json::Json::from_text(r#"{"completed_at":1234}"#).unwrap(),
    ));
}

fn sealed_import_display_refuses_append_before_any_write(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let mut session = create(&backend, cipher).await;
        let mut group = group("run", 1, "display");
        set_display(&mut group.records[2]);
        let first = session.next_seq();
        backend.crash_after(Some(0));

        assert!(matches!(
            session.append(&group.records, true).await,
            Err(SessionError::UnsupportedImportedDisplay)
        ));
        assert!(matches!(
            session
                .append_input_media(&group.records, group.media.clone(), true)
                .await,
            Err(SessionError::UnsupportedImportedDisplay)
        ));
        assert!(matches!(
            session
                .prepare_import(
                    &group.records,
                    group.media,
                    group.ids,
                    &receipt(group.messages.len() as u64),
                    None,
                )
                .await,
            Err(SessionError::UnsupportedImportedDisplay)
        ));
        assert_eq!(session.next_seq(), first);
        assert!(!session.poisoned);
    });
}

fn sealed_import_display_in_the_log_refuses_seal_and_load(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let mut session = create(&backend, cipher).await;
        let group = group("run", 1, "display");
        import(&mut session, &group, group.ids.clone()).await;

        // Store a facts record directly as a fixture. The session writer can't append it.
        let mut record = group.records[2].clone();
        set_display(&mut record);
        let encoded = session.encoder.batch(&[record]).unwrap();
        backend
            .append_log(
                &addr(),
                &session.log,
                &encoded.bytes,
                session.encoder.offset(),
                session.version,
                true,
            )
            .await
            .unwrap();
        session.encoder.written(&encoded);
        backend.crash_after(Some(0));

        assert!(matches!(
            session.seal_import_end(100).await,
            Err(SessionError::UnsupportedImportedDisplay)
        ));
        assert!(matches!(
            Session::load(&backend, addr(), &triple(), &deployment(cipher)).await,
            Err(SessionError::Fold(reason)) if reason.contains("UnsupportedImportedDisplay")
        ));
    });
}

/// Every message of `group` reads back from `session` whole, with its stored content (opaque
/// reasoning and signatures included), facts and media: as one range, one at a time by ordinal,
/// by its source id, and by a tag its sparse numbering gives it.
async fn reads_back(session: &Session<&MemoryBackend>, group: &Group) {
    let range = session
        .entries(group.first, group.messages.len())
        .await
        .unwrap();
    assert_eq!(range.len(), group.messages.len());
    for (at, message) in group.messages.iter().enumerate() {
        let ordinal = group.first + at as u64;
        let mid = group.mid(at);
        for (how, entry) in [
            ("range", Some(range[at].clone())),
            ("point", session.entries(ordinal, 1).await.unwrap().pop()),
            ("id", session.entry_by_mid(mid).await.unwrap()),
            (
                "tag",
                session
                    .compaction_tagged_entry(group.tags[at] + 1)
                    .await
                    .unwrap(),
            ),
        ] {
            let entry = entry.unwrap_or_else(|| panic!("{how} read of {mid}"));
            assert_eq!(entry.ordinal, ordinal, "{how} read of {mid}");
            assert_eq!(*entry.message, *message, "{how} read of {mid}");
            let facts = entry.state.facts.as_ref().expect("entry facts");
            assert_eq!((facts.mid.as_str(), facts.tag_base), (mid, group.tags[at]));
        }
        assert_eq!(session.find_message(mid).await.unwrap(), Some(ordinal));
    }
    let facts = group.turn.as_ref().expect("the group has turn facts");
    let turn = session.entries(facts.ordinal, 1).await.unwrap().remove(0);
    assert_eq!(turn.state.turn.as_deref(), Some(facts));
    let reference = image(&group.picture);
    let medium = session
        .named_media(&reference.sha256)
        .await
        .unwrap()
        .expect("the import's image is named");
    assert_eq!(
        session.named_media_bytes(&medium).await.unwrap(),
        group.picture
    );
}

/// The window is empty and starts after the last message placed, and the open log holds no
/// transcript record: only its checkpoint, and any writer records after it.
async fn window_sealed(session: &Session<&MemoryBackend>, placed: u64) {
    assert_eq!(session.conversation.placed, placed);
    assert!(session.conversation.messages.is_empty());
    assert_eq!(session.conversation.window_start(), placed + 1);
    assert!(session.conversation.open_tool_turn().is_none());
    let open = session.open_log_records().await.unwrap();
    assert!(
        open.iter()
            .all(|(_, record)| record.stream() == Stream::Ledger),
        "{open:?}"
    );
}

/// Sealing an import's end moves every transcript record out in one cut at the open log's next
/// seq, prunes nothing, and leaves a window with no message and a log with only its checkpoint.
/// After a reload every message reads back from sealed history, through the final one.
fn the_whole_imported_window_seals_and_reads_back_after_a_reload(cipher: Cipher) {
    let backend = MemoryBackend::default();
    let one = group("seed-1", 1, "one");
    block_on(async {
        let mut session = create(&backend, cipher).await;
        import(&mut session, &one, one.ids.clone()).await;
        let next = session.next_seq();
        let sealed = session.seal_import_end(1_000).await.unwrap();
        let transcript = one
            .records
            .iter()
            .filter(|record| record.stream() == Stream::Transcript)
            .count();
        assert_eq!(sealed.transcript_records, transcript);
        assert_eq!(sealed.kept_records, 0);
        let change = session.head().last_change.clone().expect("a change");
        assert_eq!(change.intent_seq, next);
        assert!(session.open_log_records().await.unwrap().is_empty());
        window_sealed(&session, one.last()).await;
        reads_back(&session, &one).await;
        session.close().await.unwrap();

        let loaded = load(&backend, cipher).await;
        window_sealed(&loaded, one.last()).await;
        reads_back(&loaded, &one).await;
    });
}

/// A second import appended after the first was sealed, with the id map of both groups, seals
/// the same way, and after a reload both groups read back whole by ordinal, by range across
/// them, by id and by tag. The second group repeats the first's call ids.
fn a_second_imported_group_seals_after_the_first_and_both_read_back(cipher: Cipher) {
    let backend = MemoryBackend::default();
    let one = group("seed-1", 1, "one");
    let two = group("seed-2", one.last() + 1, "two");
    block_on(async {
        let mut session = create(&backend, cipher).await;
        import(&mut session, &one, one.ids.clone()).await;
        session.seal_import_end(1_000).await.unwrap();
        session.close().await.unwrap();

        let mut session = load(&backend, cipher).await;
        let both: Vec<(String, u64)> = one.ids.iter().chain(&two.ids).cloned().collect();
        import(&mut session, &two, both).await;
        session.seal_import_end(2_000).await.unwrap();
        window_sealed(&session, two.last()).await;
        session.close().await.unwrap();

        let loaded = load(&backend, cipher).await;
        window_sealed(&loaded, two.last()).await;
        reads_back(&loaded, &one).await;
        reads_back(&loaded, &two).await;
        let all = loaded.entries(1, two.last() as usize).await.unwrap();
        let expected: Vec<&Message> = one.messages.iter().chain(&two.messages).collect();
        assert_eq!(
            all.iter().map(|entry| &*entry.message).collect::<Vec<_>>(),
            expected
        );
    });
}

/// How the id map behaves today, which is why the import above passes both groups' ids: the
/// map an import stores replaces the session's earlier one, so a map naming only the second
/// group's ids leaves the first group's ids unresolved, while its messages still read back by
/// ordinal. This records current behaviour for callers of `append_import`; it is not a
/// guarantee.
#[test]
fn a_map_of_only_the_second_group_leaves_the_first_groups_ids_unresolved() {
    let backend = MemoryBackend::default();
    let cipher = Cipher::None;
    let one = group("seed-1", 1, "one");
    let two = group("seed-2", one.last() + 1, "two");
    block_on(async {
        let mut session = create(&backend, cipher).await;
        import(&mut session, &one, one.ids.clone()).await;
        session.seal_import_end(1_000).await.unwrap();
        import(&mut session, &two, two.ids.clone()).await;
        session.seal_import_end(2_000).await.unwrap();
        session.close().await.unwrap();

        let loaded = load(&backend, cipher).await;
        assert_eq!(loaded.find_message(one.mid(0)).await.unwrap(), None);
        let first = loaded.entries(1, 1).await.unwrap().remove(0);
        assert_eq!(*first.message, one.messages[0]);
        assert_eq!(
            loaded.find_message(two.mid(0)).await.unwrap(),
            Some(two.first)
        );
    });
}

/// The content the import end keeps is what an ordinary cut prunes: sealed below a cut, the
/// assistant row loses its reasoning signature.
#[test]
fn an_ordinary_cut_prunes_the_reasoning_an_import_end_keeps() {
    let backend = MemoryBackend::default();
    let one = group("seed-1", 1, "one");
    block_on(async {
        let mut session = create(&backend, Cipher::None).await;
        import(&mut session, &one, one.ids.clone()).await;
        session
            .seal_at_entry(one.last(), &Default::default(), 1_000)
            .await
            .unwrap()
            .expect("a cut");
        let turn = session.entries(2, 1).await.unwrap().remove(0);
        assert!(matches!(
            &turn.message.content[0],
            ContentBlock::Reasoning {
                signature: None,
                ..
            }
        ));
        assert_ne!(*turn.message, one.messages[1]);
    });
}

/// Everything about the session and its store a refused seal must leave as it was.
async fn snapshot(session: &Session<&MemoryBackend>, backend: &MemoryBackend) -> Vec<String> {
    let (head, version) = backend.read_head(&addr()).await.unwrap().unwrap();
    vec![
        format!("{:?}", session.open_log()),
        format!("{}", session.next_seq()),
        format!("{} {}", session.head_version(), version),
        hex(&head),
        hex(&session.conversation.encode()),
        hex(&session.operations.encode()),
        format!("{:?}", backend.object_names(&addr())),
        format!("{:?}", backend.log_names(&addr())),
    ]
}

/// A case the import end refuses: the import's rows and records, changed by `rows` and
/// `records`; records appended after the import; and a change to the writer's own state.
struct Refusal {
    name: &'static str,
    rows: fn(&mut Vec<Row>),
    records: fn(&mut Vec<Record>),
    after: Vec<Record>,
    writer: fn(&mut Session<&MemoryBackend>),
    /// Seal the import's end once before the refused one.
    sealed_first: bool,
    expect: fn(&SessionError) -> bool,
}

fn refused(error: &SessionError, reason: &str) -> bool {
    matches!(error, SessionError::Fold(message)
        if message.starts_with("an import's end can't be sealed") && message.contains(reason))
}

fn case(name: &'static str, expect: fn(&SessionError) -> bool) -> Refusal {
    Refusal {
        name,
        rows: |_| {},
        records: |_| {},
        after: Vec::new(),
        writer: |_| {},
        sealed_first: false,
        expect,
    }
}

fn without_facts_of(records: &mut Vec<Record>, ordinal: u64) {
    records
        .retain(|record| !matches!(record, Record::EntryFacts(facts) if facts.ordinal == ordinal));
}

fn native_assistant(run: &str, content: Vec<ContentBlock>) -> Record {
    Record::Assistant(Assistant {
        run_id: run.into(),
        step_id: 1,
        provider_message_id: MessageId("m-native".into()),
        message: std::sync::Arc::new(Message::assistant_from(content, model())),
        usage: None,
        written_at_ms: None,
        last_content_at_ms: None,
        budget_finalize: None,
        tags_v1: None,
        pruned: Vec::new(),
        fallback_reasoning: Vec::new(),
    })
}

fn refusals() -> Vec<Refusal> {
    let native = start("native", false);
    vec![
        Refusal {
            rows: |rows| rows.clear(),
            records: |records| records.clear(),
            ..case("an empty session", |e| {
                refused(e, "latest run isn't a seeded import")
            })
        },
        Refusal {
            records: |records| {
                records.pop();
            },
            ..case("a group without its end", |e| refused(e, "hasn't finished"))
        },
        Refusal {
            after: vec![
                native,
                input(
                    "native",
                    Placement::RunInput,
                    Message::new(Role::User, vec![text("native")]),
                ),
                end("native"),
            ],
            ..case("a native run after the import", |e| {
                refused(e, "latest run isn't a seeded import")
            })
        },
        Refusal {
            after: vec![
                start("unmapped", true),
                input(
                    "unmapped",
                    Placement::Imported,
                    Message::new(Role::User, vec![text("unmapped")]),
                ),
                facts(9, "unmapped", 1),
                end("unmapped"),
            ],
            ..case("a seeded group without an id map", |e| {
                refused(e, "doesn't start an imported group")
            })
        },
        Refusal {
            records: |records| {
                if let Record::Input(input) = &mut records[1] {
                    input.placement = Placement::RunInput;
                }
            },
            ..case("a row that isn't imported", |e| {
                refused(e, "isn't the group's imported row")
            })
        },
        Refusal {
            records: |records| without_facts_of(records, 3),
            ..case("a row without facts", |e| {
                refused(e, "message 3 has no entry facts")
            })
        },
        Refusal {
            records: |records| {
                records.retain(|record| {
                    !matches!(record, Record::EntryFacts(_) | Record::TurnFacts(_))
                })
            },
            ..case("no facts at all", |e| {
                refused(e, "message 1 has no entry facts")
            })
        },
        Refusal {
            records: |records| {
                for record in records.iter_mut() {
                    if let Record::EntryFacts(facts) = record {
                        if facts.ordinal == 4 {
                            std::sync::Arc::make_mut(facts).ordinal = 3;
                        }
                    }
                }
            },
            ..case("facts naming another message", |e| {
                refused(e, "facts for message 3 don't follow its row")
            })
        },
        Refusal {
            rows: |rows| {
                rows.pop();
            },
            ..case("a last call without its result", |e| {
                refused(e, "a call message 7 makes has no result")
            })
        },
        Refusal {
            rows: |rows| {
                rows.remove(2);
            },
            ..case("a call unanswered before a user row", |e| {
                refused(e, "a call message 2 makes has no result")
            })
        },
        Refusal {
            rows: |rows| {
                rows.insert(6, row(Role::Tool, vec![result("c1", "orphan")]));
            },
            ..case("an orphan result", |e| {
                refused(e, "tool row 7 follows no call")
            })
        },
        Refusal {
            rows: |rows| rows[2] = row(Role::Tool, vec![result("c9", "mismatched")]),
            ..case("a result for a call not made", |e| {
                refused(e, "tool row 3 answers a call message 2 doesn't make")
            })
        },
        Refusal {
            rows: |rows| rows[4] = row(Role::Tool, vec![result("c2", "again")]),
            ..case("a second result for a call, later", |e| {
                refused(e, "tool row 5 answers a call that already has its result")
            })
        },
        Refusal {
            rows: |rows| rows.insert(3, row(Role::Tool, vec![result("c2", "again")])),
            ..case("a second result for a call, right after the first", |e| {
                refused(e, "tool row 4 answers a call that already has its result")
            })
        },
        Refusal {
            rows: |rows| {
                rows[2] = row(
                    Role::Tool,
                    vec![result("c2", "once"), result("c2", "twice")],
                )
            },
            ..case("two results for a call in one row", |e| {
                refused(e, "tool row 3 answers a call that already has its result")
            })
        },
        Refusal {
            rows: |rows| rows[1].message.content[3] = call("", None),
            ..case("a call without an id", |e| {
                refused(e, "row 2 makes a call without an id")
            })
        },
        Refusal {
            rows: |rows| rows[2] = row(Role::Tool, vec![result("", "no id")]),
            ..case("a result without a call id", |e| {
                refused(e, "tool row 3 holds a result without a call id")
            })
        },
        Refusal {
            rows: |rows| {
                if let Some(calls) = rows[1].calls.as_mut() {
                    calls[0].unanswered = Some(crate::record::Unanswered::Denied);
                }
            },
            ..case("an answered call marked unanswered", |e| {
                refused(e, "message 2's turn facts mark a call unanswered")
            })
        },
        Refusal {
            records: |records| {
                for record in records.iter_mut() {
                    if let Record::EntryFacts(facts) = record {
                        if facts.ordinal == 2 {
                            std::sync::Arc::make_mut(facts).native = true;
                        }
                    }
                }
            },
            ..case("facts of a native message", |e| {
                refused(e, "message 2's facts are an executed run's")
            })
        },
        Refusal {
            records: |records| {
                for record in records.iter_mut() {
                    if let Record::EntryFacts(facts) = record {
                        if facts.ordinal == 3 {
                            std::sync::Arc::make_mut(facts).run_id = Some("seed-1".into());
                        }
                    }
                }
            },
            ..case("facts naming an executed run", |e| {
                refused(e, "message 3's facts are an executed run's")
            })
        },
        Refusal {
            rows: |rows| {
                if let Some(calls) = rows[1].calls.as_mut() {
                    calls[1] = call_facts("c9", "other/c9");
                }
            },
            ..case("turn facts for a call not made", |e| {
                refused(e, "turn facts name a call it doesn't make")
            })
        },
        Refusal {
            rows: |rows| {
                rows[5]
                    .message
                    .content
                    .push(result("c1", "inside a user row"));
            },
            ..case("a result in a user row", |e| {
                refused(e, "row 6 isn't a tool row")
            })
        },
        Refusal {
            after: vec![native_assistant("seed-1", vec![call("native-call", None)])],
            ..case("an open native tool turn", |e| {
                refused(e, "a tool turn is open")
            })
        },
        Refusal {
            after: vec![Record::ViewApplied(crate::record::ViewApplied {
                step_id: 7,
                version: 3,
                checksum: "c3".into(),
                head_kept: None,
            })],
            ..case("a view to carry", |e| {
                matches!(e, SessionError::ViewNotCarried)
            })
        },
        Refusal {
            after: vec![Record::QueuedSend(crate::record::QueuedSend {
                wait_for_account: None,
                replaces_send_id: None,
                refuse_spend_limit: None,
                submission_id: "queued".into(),
                send_id: Some("queued".into()),
                input: vec![Message::new(Role::User, vec![text("queued")])],
                setup: Vec::new(),
                written_at_ms: None,
                ts_ms: None,
                request: None,
                receipt: None,
                delivery: None,
                media: Vec::new(),
                message_marks: None,
                named_speaker: None,
                kept_notice: None,
            })],
            ..case("queued work", |e| refused(e, "work is still waiting"))
        },
        Refusal {
            sealed_first: true,
            ..case("nothing left to seal", |e| {
                refused(e, "the open log holds no imported group")
            })
        },
        Refusal {
            writer: |session| session.poisoned = true,
            ..case("a poisoned writer", |e| matches!(e, SessionError::Poisoned))
        },
        Refusal {
            writer: |session| session.operations.open_change = Some(Id128([7; 16])),
            ..case("an open change", |e| matches!(e, SessionError::ChangeOpen))
        },
        Refusal {
            writer: |session| session.head.residence = Residence::Moving("cut".into()),
            ..case("a session held elsewhere", |e| {
                refused(e, "isn't held here")
            })
        },
    ]
}

/// Each refusal writes nothing: the log, the head, the objects and the writer's state are as
/// they were, so the refusal can be told apart from a failure the seal undid.
#[test]
fn refusals_write_nothing() {
    for refusal in refusals() {
        let backend = MemoryBackend::default();
        let name = refusal.name;
        block_on(async {
            let mut session = create(&backend, Cipher::None).await;
            let mut rows = rows("one");
            (refusal.rows)(&mut rows);
            let mut group = build("seed-1", 1, "one", rows);
            (refusal.records)(&mut group.records);
            if !group.records.is_empty() {
                import(&mut session, &group, group.ids.clone()).await;
            }
            if refusal.sealed_first {
                session.seal_import_end(500).await.unwrap();
            }
            if !refusal.after.is_empty() {
                session.append(&refusal.after, true).await.unwrap();
            }
            (refusal.writer)(&mut session);
            let before = snapshot(&session, &backend).await;
            let error = session.seal_import_end(1_000).await.expect_err(name);
            assert!((refusal.expect)(&error), "{name}: {error:?}");
            assert_eq!(snapshot(&session, &backend).await, before, "{name}");
        });
    }
}

/// A crash at any point of an import end's writes leaves a session that loads to the state
/// before it or after it: every message reads back once, in order, whichever it is, and a change
/// that didn't commit leaves nothing behind.
fn an_interrupted_import_end_loads_to_before_or_after_it(cipher: Cipher) {
    let one = group("seed-1", 1, "one");
    let (mut before, mut after) = (0, 0);
    for crash in 0..40 {
        let backend = MemoryBackend::default();
        let (objects, sealed) = block_on(async {
            let mut session = create(&backend, cipher).await;
            import(&mut session, &one, one.ids.clone()).await;
            let objects = backend.object_names(&addr());
            backend.crash_after(Some(crash));
            let sealed = session.seal_import_end(1_000).await.is_ok();
            (objects, sealed)
        });
        backend.crash_after(None);
        block_on(async {
            let loaded = load(&backend, cipher).await;
            if loaded.conversation.messages.is_empty() {
                after += 1;
                window_sealed(&loaded, one.last()).await;
                assert_eq!(loaded.head().pending.len(), 1, "crash {crash}");
            } else {
                assert!(!sealed, "crash {crash}: a committed seal must load sealed");
                before += 1;
                assert_eq!(loaded.conversation.window_start(), 1, "crash {crash}");
                assert_eq!(
                    loaded.conversation.messages.len(),
                    one.messages.len(),
                    "crash {crash}"
                );
                assert_eq!(backend.object_names(&addr()), objects, "crash {crash}");
                assert!(loaded.head().pending.is_empty(), "crash {crash}");
            }
            reads_back(&loaded, &one).await;
        });
    }
    assert!(before > 0 && after > 0, "before {before}, after {after}");
}

/// A write failing before the commit undoes the import end at once: nothing it created is
/// left, the writer's state is as it was, and the import end runs again. A failed commit leaves
/// the outcome to the next load, which finds the state before or after it.
fn a_failed_import_end_undoes_itself_and_runs_again(cipher: Cipher) {
    let one = group("seed-1", 1, "one");
    let mut undone = 0;
    let mut finished = false;
    for failing in 0..40 {
        let backend = MemoryBackend::default();
        let done = block_on(async {
            let mut session = create(&backend, cipher).await;
            import(&mut session, &one, one.ids.clone()).await;
            let state = (
                session.conversation.encode(),
                session.operations.encode(),
                backend.object_names(&addr()),
                backend.log_names(&addr()),
            );
            backend.fail_once(failing);
            if session.seal_import_end(1_000).await.is_ok() {
                // The failure would fall after every write of the change.
                return true;
            }
            if session.poisoned() {
                // The head write failed: the next load decides.
                drop(session);
                let loaded = load(&backend, cipher).await;
                reads_back(&loaded, &one).await;
                return false;
            }
            undone += 1;
            assert_eq!(
                (
                    session.conversation.encode(),
                    session.operations.encode(),
                    backend.object_names(&addr()),
                    backend.log_names(&addr()),
                ),
                state,
                "failing {failing}"
            );
            session.seal_import_end(2_000).await.unwrap();
            window_sealed(&session, one.last()).await;
            reads_back(&session, &one).await;
            false
        });
        if done {
            finished = true;
            break;
        }
    }
    assert!(finished && undone > 5, "undone {undone}");
}
