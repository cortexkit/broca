//! A chat that came from another runner, goes on here and leaves again.

use broca_neutral::{add_imported_facts, normalize, restore, MediumBytes};
use broca_protocol::caller::RunFinishReason;
use broca_protocol::CallOptions;
use broca_provider::families::{anthropic_apikey_frozen_config, AnthropicMessages};
use broca_provider::wire::WireFamily;
use broca_session_loop::parts::MemoryParts;
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::fold::conversation::Delivered as StoredRide;
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::record::{ImportReceipt, Record, RideEnvelope, RideForm, RunEnd};
use broca_session_store::session::ImportMedia;
use broca_session_store::synthetic::{Runs, Shape};
use cortexkit_role_compaction::part::{
    Attachment, AttachmentItem, FileMedia, OutputFormat, Part, ToolPart,
};
use cortexkit_role_compaction::read::Entry;
use cortexkit_role_llm_runner::attribution::host_frames::{
    CLAUDE_CODE_MID_TURN as FRAME, CLAUDE_CODE_MID_TURN_HEAD as HEAD,
    CLAUDE_CODE_MID_TURN_TAIL as TAIL,
};

use super::*;

fn message(ordinal: u64, role: NeutralRole, parts: Vec<Part>, facts: Value) -> NeutralMessage {
    let entry = Entry::new(
        ordinal,
        format!("source-{ordinal}"),
        role,
        500 + ordinal,
        parts,
    );
    NeutralMessage {
        entry,
        tag_base: None,
        facts: facts.as_object().unwrap().clone(),
        results: Vec::new(),
        results_inline: true,
        result_forms: Vec::new(),
        left_out: Default::default(),
        media: Vec::new(),
        signatures: Vec::new(),
        listed: true,
    }
}

fn text(id: &str, text: &str) -> Part {
    let text = text.into();
    Part::new(id, PartBody::Text { text })
}

fn file(part: &str, attachment: Option<&str>, name: Option<&str>) -> (FileMedia, Medium) {
    let mut file = FileMedia::inline("application/pdf", None);
    file.name = name.map(str::to_owned);
    let medium = Medium {
        part: part.into(),
        attachment: attachment.map(str::to_owned),
        mime: "application/pdf".into(),
        bytes: MediumBytes::from(b"%PDF".to_vec()),
    };
    (file, medium)
}

/// A turn of another harness with everything it records that a row of Model Runner's own has no
/// field for.
fn chat() -> Vec<NeutralMessage> {
    let run = json!({"run_id": "their-run", "episode": "1", "final": false});
    let (report, bytes) = file("1", None, Some("report.pdf"));
    let mut words = message(
        1,
        NeutralRole::User,
        vec![
            text("0", &format!("{HEAD}read it{TAIL}")),
            Part::new("1", PartBody::File(report)),
        ],
        json!({
            "sender": "prefrontal-core", "send_id": "s-1", "client_message_id": "c-1",
            "run": run, "created_at": 400,
            "host_frames": [{"part": 0, "code": FRAME, "head_bytes": HEAD.len(),
                "tail_bytes": TAIL.len()}],
        }),
    );
    words.media = vec![bytes];

    let call = |id: &str, status: ToolStatus| ToolPart::new(id, "search", json!({"q": 1}), status);
    let (shown, bytes) = file("2", Some("f"), None);
    let answered = call("t-1", ToolStatus::Error)
        .with_provider_executed(true)
        .with_output("{ \"a\": 1 }")
        .with_output_bytes(10)
        .with_output_format(OutputFormat::Json)
        .with_attachments(vec![Attachment::new("f", AttachmentItem::File(shown))])
        .with_delivered(vec![Delivered::new("example-module", "a reminder")]);
    let mut omitted = text("1", "not for the model");
    omitted.omitted = true;
    let thought = PartBody::Reasoning {
        text: Some("so".into()),
        text_bytes: Some(2),
    };
    let mut reply = message(
        2,
        NeutralRole::Assistant,
        vec![
            Part::new("0", thought),
            omitted,
            Part::new("2", PartBody::Tool(answered)),
            Part::new("3", PartBody::Tool(call("t-2", ToolStatus::Error))),
            text("4", "I looked."),
        ],
        json!({
            "run": run, "completed_at": 640, "runner_entry": {"code": "host_stored_no_reply"},
            "host_parts": [{"part": "4", "host_code": "server_fallback"}],
            "part_orders": [{"part": "0", "order": 0}, {"part": "1", "order": 2},
                {"part": "2", "order": 3}, {"part": "3", "order": 5}, {"part": "4", "order": 6}],
            "model_fallback": {"requested": "one", "answered": "two"},
            "notices": [{"part": 2, "call_key": "k-1", "call_carrier": "their-runner",
                "send_id": "s-2", "sender": "example-module", "text": "a reminder",
                "delivered_as": "turn_system"}],
            "tool_calls": [
                {"tool_call_id": "t-1", "call_key": "k-1", "call_carrier": "their-runner"},
                {"tool_call_id": "t-2", "indeterminate": true}],
            "tool_times": [
                {"tool_call_id": "t-1", "name": "find", "started_at": 600, "finished_at": 610},
                {"tool_call_id": "t-2", "started_at": 611}],
        }),
    );
    reply.media = vec![bytes];

    let mut unlisted = message(
        3,
        NeutralRole::User,
        vec![text("0", "left over")],
        json!({}),
    );
    unlisted.listed = false;
    let mut unknown = message(
        4,
        NeutralRole::User,
        vec![text("0", "and then?")],
        json!({"sender": "prefrontal-core"}),
    );
    unknown.entry.numbers_unknown = true;
    let rule = message(
        5,
        NeutralRole::System,
        vec![text("0", "be brief")],
        // Every message of a package comes with the keys of its parts.
        json!({"sender": "prefrontal-core", "delivered_as": {"mode": "turn_system"},
            "part_keys": ["0"]}),
    );
    // What went out with a result says so by the call's key.
    let steer = message(
        6,
        NeutralRole::User,
        vec![text("0", "one more thing")],
        json!({"sender": "example-module", "delivered_as": {"mode": "tool_result",
            "call_key": "k-1", "call_carrier": "their-runner"}, "part_keys": ["0"]}),
    );
    vec![words, reply, unlisted, unknown, rule, steer]
}

/// The rows of `page` as the first ones of a session, and two runs of its own after them.
async fn goes_on(page: &Converted) -> Session<MemoryBackend> {
    let first = page.rows[0].facts.ordinal;
    let triple = SessionTriple {
        project_root: "/project".into(),
        harness: "broca".into(),
        session: "moved".into(),
    };
    let address = SessionAddr("0123456789abcdef".into());
    let key = DeploymentKey::new(1, &[5; 32]);
    let backend = MemoryBackend::default();
    let mut session = Session::create_at_ordinal(backend, address, triple, &key, false, first, 0)
        .await
        .unwrap();
    let shape = Shape {
        tool_result_bytes: 40,
        ..Shape::production(0)
    };
    let start = Runs::new(&shape, 0).start("their-import").concat();
    let mut start = start
        .into_iter()
        .find(|record| matches!(record, Record::RunStart(_)))
        .unwrap();
    if let Record::RunStart(start) = &mut start {
        start.seeded = Some(true);
        start.compaction_plan_version = Some(5);
    }
    let mut records = vec![start];
    let mut media = ImportMedia::default();
    for row in &page.rows {
        row.clone()
            .into_records("their-import", &mut records, &mut media)
            .unwrap();
    }
    records.push(Record::RunEnd(RunEnd {
        run_id: "their-import".into(),
        reason: RunFinishReason::Completed,
        usage: None,
        ts_ms: None,
        retries_used: 0,
        interrupt_reason: None,
        error: None,
    }));
    let ids = page.rows.iter();
    let ids = ids.map(|row| (row.facts.mid.clone(), row.facts.ordinal));
    let receipt = ImportReceipt {
        import_id: "import".into(),
        digest: "d".into(),
        shape: "runner".into(),
        moves: Vec::new(),
        imported_messages: page.rows.len() as u64,
        dropped_system_messages: 0,
        sealed_move: None,
        move_id: None,
    };
    let prepared = session
        .prepare_import(&records, media, ids.collect(), &receipt, None)
        .await
        .unwrap();
    session
        .append_import_batch(&prepared, &prepared.records)
        .await
        .unwrap();
    let mut runs = Runs::new(&shape, first - 1 + page.rows.len() as u64);
    for run in ["own-1", "own-2"] {
        let steps = [
            runs.start(run),
            runs.tool_step(run, 1, 2),
            runs.finish(run, 2),
        ];
        for batch in steps.into_iter().flatten() {
            session.append(&batch, false).await.unwrap();
        }
    }
    session.sync().await.unwrap();
    session
}

fn from_one(messages: Vec<NeutralMessage>) -> Converted {
    from(1, messages)
}

fn from(first: u64, messages: Vec<NeutralMessage>) -> Converted {
    let options = Options {
        first,
        tag_before: 0,
        results: Results::OwnRow {
            id: &mut |row, _| format!("xmove.{row}"),
        },
        signatures: Signatures::Drop,
        unstored: Unstored::Refuse,
    };
    convert(messages, options).unwrap()
}

#[tokio::test]
async fn a_chat_that_came_in_and_went_on_leaves_whole() {
    let page = from_one(chat());
    let session = goes_on(&page).await;
    let exported = check(&session, &MemoryParts::default()).await.unwrap();
    assert_eq!(exported.len(), page.rows.len() + 8);

    // The rows that came in say what they were made from, and those facts that no read serves
    // are the ones that the converter gives back.
    let stored = session.entries(1, page.rows.len()).await.unwrap();
    let rows: Vec<_> = stored
        .iter()
        .map(|entry| Row {
            message: Arc::clone(&entry.message),
            facts: entry.state.facts.clone().unwrap(),
            turn: entry.state.turn.clone(),
            media: files_of(&entry.message, &unread()),
        })
        .collect();
    let restored = restore(&rows).unwrap();
    for (restored, exported) in restored.iter().zip(&exported) {
        let mut exported = normalize(exported.clone(), &Signatures::Drop).unwrap();
        // The read calls an ended call without a result interrupted, as its row does.
        for time in exported
            .facts
            .get_mut("tool_times")
            .into_iter()
            .flat_map(|times| times.as_array_mut().unwrap())
        {
            let time = time.as_object_mut().unwrap();
            if time.get("unanswered") == Some(&json!("interrupted")) {
                time.remove("unanswered");
            }
        }
        let mut restored = normalize(restored.clone(), &Signatures::Drop).unwrap();
        if restored.listed {
            // A row has the key of each block only if its source had.
            let keys = exported.facts["part_keys"].clone();
            restored.facts.insert("part_keys".into(), keys);
        }
        assert_eq!(exported, restored);
    }
    let facts = &exported[1].facts;
    assert_eq!(facts["run"]["run_id"], "their-run");
    assert_eq!(facts["tool_calls"][1]["indeterminate"], true);
    assert_eq!(facts["tool_calls"][1].get("call_key"), None);
    assert_eq!(
        exported[2].facts["notices"][0]["delivered_as"],
        "turn_system"
    );
    assert!(!exported[3].listed);
    let sent = |at: usize| exported[at].entry.mid.starts_with("source-");
    assert!(sent(6) && !sent(7) && exported[7].facts["run"]["run_id"] == "own-1");
    let carried = json!({"mode": "tool_result", "call_key": "k-1", "call_carrier": "their-runner"});
    assert_eq!(exported[6].facts["delivered_as"], carried);
    // The call stands before this range, and is looked up for it.
    let alone = neutral_messages(&session, &MemoryParts::default(), 6, 7, &unread())
        .await
        .unwrap();
    assert_eq!(alone, exported[6..7]);
}

/// The messages before the first one of a session are kept elsewhere, and their numbers with them.
#[tokio::test]
async fn an_export_starts_at_the_sessions_first_number() {
    let session = goes_on(&from(12, chat())).await;
    let parts = MemoryParts::default();
    let export =
        async |after, through| neutral_messages(&session, &parts, after, through, &unread()).await;
    let whole = export(0, 26).await.unwrap();
    let numbers = whole.iter().map(|message| message.entry.ordinal);
    assert_eq!(numbers.collect::<Vec<_>>(), (12..=26).collect::<Vec<_>>());
    assert_eq!(export(11, 26).await.unwrap(), whole);
    for (after, through) in [(5, 26), (0, 27)] {
        let refused = export(after, through).await;
        assert!(matches!(refused, Err(ExportError::OutOfRange)), "{after}");
    }
}

/// A message whose display facts are withheld says nothing beside itself, also when its row came
/// along with a chat and has them. The rows around it say theirs.
#[tokio::test]
async fn a_withheld_row_that_came_along_says_nothing() {
    let mut page = from_one(chat());
    Arc::make_mut(&mut page.rows[1].facts).no_display_facts = Some(true);
    let session = goes_on(&page).await;
    let key = broca_protocol::BindIdentity::new("/project", "store", "s1");
    let mut request = crate::serve::SessionReadRequest::new(key, Some(1), None);
    request.include_display_facts = true;
    request.include_rich_ui = true;
    let parts = MemoryParts::default();
    let read = crate::store_read::serve_view(&session, &parts, &request).await;
    let read = json!(read.unwrap().messages);
    for name in [
        "run",
        "completed_at",
        "part_orders",
        "host_parts",
        "model_fallback",
        "runner_entry",
        "tool_times",
    ] {
        assert_eq!(read[1].get(name), None, "{name}");
    }
    assert_eq!(read[0]["run"]["run_id"], "their-run");
    assert!(read[0]["host_frames"].is_array());
    // The results of its calls came along too, in a row of their own.
    assert_eq!(read[2]["run"]["run_id"], "their-run");
}

/// The same for a message into which its host wrote several sends: withheld, it doesn't say whose
/// words they are.
#[tokio::test]
async fn a_withheld_message_names_no_senders_of_its_words() {
    // The results of the second message's calls have a row of their own before it.
    const ROW: usize = 4;
    for withheld in [false, true] {
        let mut chat = chat();
        chat[3] = message(
            4,
            NeutralRole::User,
            vec![text("0", "One.\n\nTwo.")],
            json!({"sender": "example-app", "joined_sends": [
                {"part": 0, "start": 0, "end": 4, "sender": "example-app"},
                {"part": 0, "start": 6, "end": 10, "sender": "another-app"}]}),
        );
        let mut page = from_one(chat);
        if withheld {
            Arc::make_mut(&mut page.rows[ROW].facts).no_display_facts = Some(true);
        }
        let session = goes_on(&page).await;
        let key = broca_protocol::BindIdentity::new("/project", "store", "s1");
        let mut request = crate::serve::SessionReadRequest::new(key, Some(1), None);
        request.include_display_facts = true;
        let parts = MemoryParts::default();
        let read = crate::store_read::serve_view(&session, &parts, &request).await;
        let read = json!(read.unwrap().messages);
        assert_eq!(read[ROW]["message"]["content"][0]["text"], "One.\n\nTwo.");
        let named = &read[ROW]["joined_sends"];
        if withheld {
            assert_eq!(*named, Value::Null);
        } else {
            assert_eq!(named[1]["sender"], "another-app");
        }
    }
}

/// A page of `session.read` serves the sends a message holds only when its display facts are
/// served, and never when the message's display facts are withheld from the reader.
#[tokio::test]
async fn a_withheld_message_carries_no_joined_sends_on_a_page() {
    const ROW: usize = 4;
    for no_facts in [false, true] {
        let mut chat = chat();
        chat[3] = message(
            4,
            NeutralRole::User,
            vec![text("0", "One.\n\nTwo.")],
            json!({"sender": "example-app", "joined_sends": [
                {"part": 0, "start": 0, "end": 4, "sender": "example-app"},
                {"part": 0, "start": 6, "end": 10, "sender": "another-app"}]}),
        );
        let mut page = from_one(chat);
        if no_facts {
            Arc::make_mut(&mut page.rows[ROW].facts).no_display_facts = Some(true);
        }
        let session = goes_on(&page).await;
        for include in [false, true] {
            let key = broca_protocol::BindIdentity::new("/project", "store", "s1");
            let mut request = crate::serve::SessionReadRequest::new(key, Some(1), None);
            request.include_display_facts = include;
            let parts = MemoryParts::default();
            let read = crate::store_read::serve_view(&session, &parts, &request)
                .await
                .unwrap();
            let entry = &read.messages[ROW];
            let wire = json!(entry);
            if include && !no_facts {
                assert_eq!(entry.joined_sends.len(), 2);
                assert_eq!(wire["joined_sends"][1]["sender"], "another-app");
            } else {
                assert!(
                    entry.joined_sends.is_empty(),
                    "no_facts={no_facts} include={include}: {}",
                    entry.joined_sends.len()
                );
                assert_eq!(wire.get("joined_sends"), None);
            }
            if no_facts {
                assert_eq!(entry.sender, None);
                assert_eq!(entry.send_id, None);
            }
        }
    }
}

/// What a read gave stays, and nothing is added to a row that has no such facts.
#[test]
fn a_fact_that_was_served_stays() {
    let page = from_one(chat());
    let mut served = json!({"completed_at": 1, "tool_calls": [{"tool_call_id": "t-1"}]});
    let served = served.as_object_mut().unwrap();
    add_imported_facts(&page.rows[1].closed(), &[], served).unwrap();
    assert_eq!(served["completed_at"], 1);
    assert_eq!(served["run"]["run_id"], "their-run");
    let mut plain = page.rows[1].clone();
    Arc::make_mut(&mut plain.facts).imported_display = None;
    let mut nothing = Map::new();
    add_imported_facts(&plain.closed(), &[], &mut nothing).unwrap();
    assert!(nothing.is_empty());
    // Row 4 is the message that was never listed.
    add_imported_facts(&page.rows[3].closed(), &[], &mut nothing).unwrap();
    assert!(nothing.is_empty());
}

/// A system message that came in is sent like one that a run delivered: as a system message at its
/// place where the route has such, and as a note in a person's message elsewhere.
#[test]
fn a_system_message_that_came_in_is_sent_at_its_place() {
    let words = |ordinal: u64, role: NeutralRole, words: &str| {
        message(ordinal, role, vec![text("0", words)], json!({}))
    };
    let page = from_one(vec![
        words(1, NeutralRole::User, "one"),
        words(2, NeutralRole::System, "be brief"),
        words(3, NeutralRole::Assistant, "answer"),
        words(4, NeutralRole::User, "two"),
    ]);
    let came_in: Vec<_> = page
        .rows
        .iter()
        .map(|row| Message::clone(&row.message))
        .collect();
    let own = |role: Role, words: &str| {
        Message::new(role, vec![ContentBlock::Text { text: words.into() }])
    };
    let mut native = vec![
        own(Role::User, "one"),
        own(Role::System, "be brief"),
        own(Role::Assistant, "answer"),
        own(Role::User, "two"),
    ];
    native[1].turn_system = true;
    let sent = |mut prompt: Vec<Message>, supported: bool| {
        broca_protocol::content::stamp_ordinals(&mut prompt);
        let mut route = anthropic_apikey_frozen_config("claude-opus-5-5");
        route.anthropic_turn_system = supported;
        let body = AnthropicMessages.render(&route, &CallOptions::new(prompt));
        serde_json::from_slice::<Value>(&body).unwrap()
    };
    for supported in [true, false] {
        let body = sent(came_in.clone(), supported);
        assert_eq!(body, sent(native.clone(), supported));
        assert!(!body["system"].to_string().contains("be brief"), "{body}");
        let place = &body["messages"][1];
        assert_eq!(place["role"], if supported { "system" } else { "user" });
        assert!(place.to_string().contains("be brief"), "{body}");
    }
}

/// What the model got with a result is in the session's records for the model. They say how each
/// text went out, and have one that no notice names.
#[tokio::test]
async fn texts_for_the_model_travel_from_a_row_that_came_in() {
    let page = from_one(chat());
    let session = goes_on(&page).await;
    let mut turn = session.entries(2, 2).await.unwrap();
    let sent = |text: &str| StoredRide {
        part: 2,
        notice: None,
        text: text.into(),
        send_id: Some("s-2".into()),
        ride: Some(RideEnvelope {
            call_key: "k-1".into(),
            sender: "example-module".into(),
            forms: vec!["turn_system".into()],
            form: RideForm::Append,
            speaks_for: None,
            named_speaker: None,
        }),
    };
    turn[0].state.delivered = vec![sent("a reminder"), sent("and another")];
    let mut messages = Vec::new();
    came_in(&turn, &[], &mut HashMap::new(), &unread(), &mut messages).unwrap();
    let PartBody::Tool(tool) = &messages[0].entry.parts[2].body else {
        panic!("a call");
    };
    let rides = json!(tool.delivered());
    assert_eq!(rides[0]["send_id"], "s-2");
    assert_eq!(rides[1]["text"], "and another");
    assert_eq!(rides[1]["forms"], json!(["turn_system"]));
}
