use std::collections::BTreeMap;

use super::*;
use broca_core::compaction_v2::protocol::part::{Delivered, PartBody};
use broca_core::compaction_v2::protocol::read::{Detail, Entry, ReadRequest, Select};
use broca_core::compaction_v2::protocol::setup::ModelRef;
use broca_core::compaction_v2::protocol::view::Edit;
use broca_core::compaction_v2::{conditions, host, render, views};
use broca_protocol::{CallOptions, Message, Role, ToolOutput, ToolOutputPart};
use broca_provider::{families, media_profile, spec};
use broca_session_store::session::StoredEntry;

const TURN: &str = "f1000002";
const NEXT_TURN: &str = "f1000005";
const OLD_A: &str = "920dcfdcfe7d1c2f1baf37654c2768fdc8915fa6b4a009b4173ddcd7e7eb867d";
const CORRECTED_A: &str = "f31f0a1ef255005a2fc7790f56c76556b0ed88b0a4a530b45ff0797b1420c3ae";
const EDITED: &str = "Shortened result for a.";
/// The physical rows of the import: the measured turn's results are rows 2 and 3, the adjacent
/// turn's rows 5 and 6, each result in a row of its own and in another order than the calls.
const ROWS: usize = 9;

fn split_omp_source() -> (Source, FileImportParams) {
    let id = "00000000-0000-4000-8000-000000000001";
    let mut journal = vec![json!({"type":"session", "version":3, "id":id,
        "cwd":"/synthetic", "timestamp":"2025-01-01T00:00:00.000Z"})];
    let calls = |text: &str, ids: [&str; 2]| {
        json!({"role":"assistant", "stopReason":"toolUse", "content":[
            {"type":"text", "text":text},
            {"type":"toolCall", "id":ids[0], "name":"probe", "arguments":{"probe":ids[0]}},
            {"type":"toolCall", "id":ids[1], "name":"probe", "arguments":{"probe":ids[1]}}
        ]})
    };
    let result = |id: &str| {
        json!({"role":"toolResult", "toolName":"probe", "toolCallId":id, "content":[
            {"type":"text", "text":format!("Result for {id}.")}
        ]})
    };
    let messages = [
        json!({"role":"user", "content":"Synthetic question."}),
        calls("Ask both probes.", ["a", "b"]),
        json!({"role":"toolResult", "toolName":"probe", "toolCallId":"b", "content":[
            {"type":"text", "text":"Result for b."},
            {"type":"image", "mimeType":"image/png", "data":PNG}
        ]}),
        result("a"),
        calls("Ask two more probes.", ["c", "d"]),
        result("d"),
        json!({"role":"toolResult", "toolName":"probe", "toolCallId":"c", "content":[
            {"type":"text", "text":"Result for c."},
            {"type":"image", "mimeType":"image/png", "data":PNG}
        ]}),
        json!({"role":"assistant", "stopReason":"stop", "content":[
            {"type":"text", "text":"Archived answer."}
        ]}),
        json!({"role":"user", "content":"Active follow-up."}),
    ];
    let mut parent = Value::Null;
    for (index, message) in messages.into_iter().enumerate() {
        let mid = json!(format!("f1{:06x}", index + 1));
        journal.push(json!({"type":"message", "id":mid, "parentId":parent,
            "timestamp":format!("2025-01-01T00:00:0{}.000Z", index + 1), "message":message}));
        parent = mid;
    }
    let mut bytes = Vec::new();
    for row in journal {
        serde_json::to_writer(&mut bytes, &row).unwrap();
        bytes.push(b'\n');
    }
    let mut source = Source::of("omp-split-render", bytes, None);
    let agent = source.dir.join(".omp/agent");
    let path = agent.join("sessions/synthetic/reference.jsonl");
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::create_dir_all(agent.join("blobs")).unwrap();
    fs::write(&path, &source.export).unwrap();
    source.roots = Arc::new(
        (*source.roots)
            .clone()
            .with_omp_agent_folders(OmpAgentFolders::from_home(Some(&source.dir), None)),
    );
    let mut params = source.params("omp-split-render");
    params.tag_floor = Some(501);
    params.source.harness = ImportHarness::Omp;
    params.source.session = id.into();
    params.source.path = path.display().to_string();
    params.move_list = Some(serde_json::from_value(seal()).unwrap());
    (source, params)
}

/// The sealed move list as the reader pages it, checked against its seal.
async fn sealed_list(actor: &Actor, list: &broca_wire::head_import::SealedMoveList) -> Value {
    let page: MoveListPageReply = serde_json::from_value(
        request(
            actor,
            "harness_move.list_page",
            json!({"list_id":list.id, "offset":0, "limit":4096}),
        )
        .await,
    )
    .unwrap();
    assert_eq!(page.offset, 0);
    assert_eq!(page.next_offset, None);
    let bytes = STANDARD.decode(page.data_base64).unwrap();
    assert_eq!(bytes.len() as u64, list.bytes);
    assert_eq!(format!("{:x}", sha2::Sha256::digest(&bytes)), list.sha256);
    serde_json::from_slice(&bytes).unwrap()
}

fn mapped<'a>(list: &'a Value, mid: &str) -> &'a Value {
    list["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["mid"] == mid)
        .unwrap()
}

fn replacement(digest: &Value) -> View {
    replacement_of(TURN, digest)
}

/// A view replacing the output of the first call of the turn `mid`.
fn replacement_of(mid: &str, digest: &Value) -> View {
    view_of(
        1,
        vec![(
            1,
            EditOp::Replace {
                mid: mid.into(),
                part: "1".into(),
                field: "output".into(),
                value: json!(EDITED),
                expect: serde_json::from_value(digest.clone()).unwrap(),
            },
        )],
    )
}

/// `raw`'s messages as a request's stored prompt holds them, each at its own zero-based ordinal.
fn physical(raw: &[StoredEntry]) -> Vec<Message> {
    raw.iter()
        .map(|row| {
            let mut message = (*row.message).clone();
            message.ordinal = Some(row.ordinal - 1);
            message
        })
        .collect()
}

/// The projection of the assistant message `raw[at]` with its turn's rows taken from `rows`,
/// joined by the projection's own reader of split imported turns.
async fn joined(raw: &[StoredEntry], at: usize, rows: &[Message]) -> Entry {
    let mut stored = raw[at].clone();
    stored.next = Some(Arc::new(rows[at + 1].clone()));
    let placed = raw.last().unwrap().ordinal;
    let by_ordinal = |ordinal: u64| Some(Arc::new(rows[ordinal as usize - 1].clone()));
    let joined = broca_session_loop::entries::join_read_turns(placed, vec![stored], |ordinal| {
        std::future::ready(Ok(by_ordinal(ordinal)))
    })
    .await
    .unwrap();
    crate::store_entries::project(&joined[0]).unwrap()
}

fn grouped_control(raw: &[StoredEntry], corrected: &[Entry]) -> (Vec<Message>, Vec<Entry>) {
    // Put the second result in the first tool message without changing either result block.
    let mut messages = physical(raw);
    let result_a = messages.remove(3);
    messages[2].content.extend(result_a.content);
    let mut assistant = raw[1].clone();
    assistant.next = Some(Arc::new(messages[2].clone()));
    let mut entries = corrected.to_vec();
    entries.remove(3);
    entries[1] = crate::store_entries::project(&assistant).unwrap();
    assert_eq!(entries[1], corrected[1]);
    (messages, entries)
}

fn plan(
    entries: &[Entry],
    view: Option<&View>,
) -> (Vec<Edit>, cortexkit_compaction_view::render::RenderPlan) {
    let conditions = conditions::conditions(
        ModelRef::new("anthropic", "claude-sonnet-4-6"),
        200_000,
        0,
        false,
    );
    let version = conditions::ViewPlanVersion::of_run(Some(conditions::RECORDED_PLAN_VERSION));
    if let Some(view) = view {
        views::check(
            entries,
            None,
            view,
            &conditions.rules,
            host::view_floor(&conditions),
            version,
        )
        .unwrap();
    }
    render::plan_for_render(
        entries,
        view,
        &conditions.rules,
        host::view_floor(&conditions),
        version,
    )
    .unwrap()
}

fn render_prompt(
    messages: &[Message],
    entries: &[Entry],
    view: Option<&View>,
    cache: Option<&render::RenderCache>,
) -> Vec<Message> {
    let (edits, plan) = plan(entries, view);
    render::prompt_planned(
        messages,
        entries,
        &Default::default(),
        &edits,
        plan,
        |_| panic!("the view does not insert media"),
        cache,
    )
    .unwrap()
}

fn request_body(media: &crate::store_media::RunMedia, prompt: &[Message]) -> Value {
    let family = spec::WireFamilyId::AnthropicMessages;
    let model = "claude-sonnet-4-6";
    let mut config = families::frozen_config_for_family(family, model);
    config.media = Some(media_profile::select_media_profile(
        family,
        Some(media_profile::MediaQuirk::Anthropic),
        model,
        spec::InputModalities::from_value(&json!(["text", "image"])),
        Some(200_000),
    ));
    let mut opts: CallOptions = serde_json::from_value(json!({"prompt":[]})).unwrap();
    opts.prompt = prompt.to_vec();
    let bytes = media
        .render(&serde_json::to_value(config).unwrap(), &opts, false, None)
        .unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

/// The request's tool results by call id, after checking that it calls every probe once, as
/// stored, and answers each call exactly once, in `expected` order.
fn wire_results<'a>(body: &'a Value, expected: &[&str]) -> BTreeMap<String, &'a Value> {
    let blocks: Vec<_> = body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|m| m["content"].as_array())
        .flatten()
        .collect();
    let calls: Vec<_> = blocks
        .iter()
        .filter(|b| b["type"] == "tool_use")
        .map(|b| b["id"].as_str().unwrap())
        .collect();
    assert_eq!(calls, ["a", "b", "c", "d"], "{body}");
    for call in blocks.iter().filter(|b| b["type"] == "tool_use") {
        assert_eq!(call["name"], "probe");
        assert_eq!(call["input"], json!({"probe":call["id"]}));
    }
    let results: Vec<_> = blocks
        .into_iter()
        .filter(|b| b["type"] == "tool_result")
        .collect();
    let ids: Vec<_> = results
        .iter()
        .map(|block| block["tool_use_id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, expected, "{body}");
    let results: BTreeMap<_, _> = results
        .into_iter()
        .map(|block| (block["tool_use_id"].as_str().unwrap().to_owned(), block))
        .collect();
    let b = &results["b"]["content"];
    assert_eq!(results["b"]["is_error"], false);
    assert_result_text(&b[0]["text"], "Result for b.", 505);
    assert_eq!(b.as_array().unwrap().len(), 2);
    assert_eq!(b[0]["type"], "text");
    assert_eq!(b[1], png_block());
    results
}

fn png_block() -> Value {
    json!({"type":"image", "source":{"type":"base64", "media_type":"image/png", "data":PNG}})
}

fn assert_a_result(block: &Value, expected: &str) {
    assert_eq!(block["is_error"], false);
    let content = block["content"].as_array().unwrap();
    assert_eq!(content.len(), 1, "{block}");
    assert_eq!(content[0]["type"], "text");
    assert_result_text(&content[0]["text"], expected, 504);
}

fn assert_result_text(value: &Value, expected: &str, tag: u64) {
    let numbered = format!(
        "{}{expected}",
        cortexkit_compaction_view::tags::tag_prefix(tag)
    );
    assert!(
        value == expected || value.as_str() == Some(numbered.as_str()),
        "{value}"
    );
}

/// The tool messages of a rendered prompt: each one's zero-based ordinal and the calls its
/// results answer.
fn tool_rows(prompt: &[Message]) -> Vec<(u64, Vec<String>)> {
    prompt
        .iter()
        .filter(|message| message.role == Role::Tool)
        .map(|message| {
            let calls = message
                .content
                .iter()
                .map(|block| match block {
                    ContentBlock::ToolResult(result) => result.tool_call_id.0.clone(),
                    other => panic!("a tool message holds {other:?}"),
                })
                .collect();
            (message.ordinal.unwrap(), calls)
        })
        .collect()
}

fn result_text(prompt: &[Message], ordinal: u64) -> String {
    let message = prompt
        .iter()
        .find(|message| message.ordinal == Some(ordinal) && message.role == Role::Tool)
        .unwrap();
    let [ContentBlock::ToolResult(result)] = message.content.as_slice() else {
        panic!("{message:?}");
    };
    match &result.output {
        ToolOutput::Text { text } => text.to_string(),
        ToolOutput::Parts { parts } => match parts.first() {
            Some(ToolOutputPart::Text { text }) => text.to_string(),
            other => panic!("{other:?}"),
        },
        other => panic!("{other:?}"),
    }
}

async fn refused_install(actor: &mut Actor, view: &View) -> Value {
    let (outcome, retire) = actor.store_command(install_view(view)).await;
    assert!(!retire);
    let StoreOutcome::Refused(refusal) = outcome else {
        panic!("session.install_view: {outcome:?}");
    };
    assert_eq!(refusal.code, "invalid_params");
    assert!(refusal
        .message
        .contains("do not match the imported conversation"));
    assert!(actor.session.operations.view_applied.is_none());
    json!({"status":"refused", "code":refusal.code, "message":refusal.message, "detail":refusal.detail})
}

#[tokio::test]
async fn omp_split_results_map_install_and_render_on_their_own_rows() {
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let (source, params) = split_omp_source();
    let mut actor = StoreActor::new(
        bind(),
        create(backend).await.unwrap(),
        Arc::new(MoveExecutor),
        Box::<MemoryParts>::default(),
    )
    .with_import_staging(Arc::new(
        crate::store_import_stage::MemoryImportStaging::new(backend, deployment()),
    ))
    .with_readers(Arc::new(move || backend));
    let reply = imported(actor.store_command(source.import(params)).await.0);
    assert_eq!(reply.imported_messages, 9);
    let sealed = reply.list.as_ref().unwrap();
    let list = sealed_list(&actor, sealed).await;
    let turn = mapped(&list, TURN).clone();
    assert_eq!(turn["source_mid"], TURN);
    assert_eq!(turn["source_entry"], 2);
    assert_eq!(turn["entry"], 2);
    assert_eq!(turn["numbers"][1], json!({"number":504, "part":1}));
    assert_eq!(turn["numbers"][2], json!({"number":505, "part":2}));

    // Every result stays in its own physical row, at its own ordinal.
    let raw = actor.session.entries(1, ROWS).await.unwrap();
    assert_eq!(raw.len(), ROWS);
    for (at, id) in [(2, "b"), (3, "a"), (5, "d"), (6, "c")] {
        let row = &raw[at];
        assert_eq!(row.ordinal, at as u64 + 1);
        assert_eq!(row.message.role, Role::Tool);
        assert!(
            matches!(row.message.content.as_slice(), [ContentBlock::ToolResult(r)] if r.tool_call_id.0 == id && !r.is_error)
        );
    }
    let read = ReadRequest::new(
        Select::After {
            after_ordinal: None,
            limit: None,
        },
        Detail::Full,
    );
    let entries = crate::store_entries::entries_page(&actor.session, &read)
        .await
        .unwrap()
        .entries;
    assert_eq!(entries.len(), ROWS);
    assert_eq!(entries[1].mid, TURN);
    assert_eq!(entries[1].parts.len(), 3);
    let corrected = serde_json::to_value(&entries[1].parts).unwrap();
    // The projection that reads only the first row after each call, as before.
    let mut legacy_entries = entries.clone();
    for at in [1, 4] {
        legacy_entries[at] = crate::store_entries::project(&raw[at]).unwrap();
    }
    let legacy = serde_json::to_value(&legacy_entries[1].parts).unwrap();
    for (i, call, tag, output) in [
        (1, "a", 504, "Result for a."),
        (2, "b", 505, "Result for b."),
    ] {
        assert_eq!(turn["parts"][i]["edit_id"], i.to_string());
        assert_eq!(turn["parts"][i]["call_id"], call);
        // The sealed list maps each call with the digest `session.entries` serves for it.
        assert_eq!(turn["parts"][i]["digest"], corrected[i]["digest"]);
        assert_eq!(corrected[i]["id"], i.to_string());
        assert_eq!(corrected[i]["call_id"], call);
        assert_eq!(corrected[i]["tag"], tag);
        assert_eq!(corrected[i]["status"], "completed");
        assert_eq!(corrected[i]["output"], output);
    }
    assert_eq!(legacy[1]["status"], "running");
    assert!(legacy[1].get("output").is_none());
    assert_eq!(legacy[1]["digest"], OLD_A);
    assert_eq!(corrected[1]["digest"], CORRECTED_A);
    assert_eq!(corrected[2], legacy[2]);
    assert_eq!(
        corrected[2]["attachments"],
        json!([{"id":"1", "kind":"file", "mime":"image/png", "transport":"reference",
            "size":70, "width":1, "height":1}])
    );
    // The adjacent turn is split the same way and resolved on its own rows.
    let next_turn = mapped(&list, NEXT_TURN);
    let next_parts = serde_json::to_value(&entries[4].parts).unwrap();
    for (i, call) in [(1, "c"), (2, "d")] {
        assert_eq!(next_turn["parts"][i]["call_id"], call);
        assert_eq!(next_turn["parts"][i]["digest"], next_parts[i]["digest"]);
        assert_eq!(next_parts[i]["status"], "completed");
        assert_eq!(next_parts[i]["output"], format!("Result for {call}."));
    }

    // An update with the digest the old list mapped is refused, and writes nothing.
    let old = replacement(&json!(OLD_A));
    let edit = replacement(&json!(CORRECTED_A));
    let seq = actor.session.next_seq();
    let old_status = refused_install(&mut actor, &old).await;
    assert_eq!(actor.session.next_seq(), seq);
    assert_eq!(actor.session.conversation.window_start(), 1);
    assert!(actor.session.operations.move_cut.is_none());
    assert_eq!(actor.session.entries(1, ROWS).await.unwrap(), raw);
    let Err(old_on_corrected) = cortexkit_compaction_view::render::plan(&entries, &old.edits)
    else {
        panic!("the old digest should not check against the served entries");
    };

    // The update with the served digest installs, and leaves every physical row as it was.
    let (outcome, retire) = actor.store_command(install_view(&edit)).await;
    assert!(!retire);
    let StoreOutcome::ViewInstalled(installed) = outcome else {
        panic!("session.install_view: {outcome:?}");
    };
    assert_eq!(installed.checksum, edit.checksum.to_string());
    assert!(actor.session.operations.view_applied.is_some());
    // A read by part number serves each split turn as the whole read does after the install.
    let full_after = crate::store_entries::entries_page(&actor.session, &read)
        .await
        .unwrap()
        .entries;
    assert_eq!(full_after, entries);
    let tags: Vec<u64> = [&full_after[1], &full_after[4]]
        .iter()
        .flat_map(|entry| entry.parts.iter().filter_map(|part| part.tag))
        .collect();
    assert_eq!(tags.len(), 6, "{tags:?}");
    for tag in tags {
        let by_tag = crate::store_entries::entries_page(
            &actor.session,
            &ReadRequest::new(Select::Tags { tags: vec![tag] }, Detail::Full),
        )
        .await
        .unwrap()
        .entries;
        let whole: Vec<_> = full_after
            .iter()
            .filter(|entry| entry.parts.iter().any(|part| part.tag == Some(tag)))
            .cloned()
            .collect();
        assert_eq!(by_tag, whole, "tag {tag}");
    }
    let after_install = actor.session.entries(1, ROWS).await.unwrap();
    assert_eq!(
        after_install
            .iter()
            .map(|row| (row.ordinal, row.message.clone()))
            .collect::<Vec<_>>(),
        raw.iter()
            .map(|row| (row.ordinal, row.message.clone()))
            .collect::<Vec<_>>()
    );

    actor.media_current_now().await;
    let index = actor.media.index().expect("imported tool image capture");
    let captures = index.session().facts().captures;
    assert_eq!(captures.len(), 2);
    for (capture, (ordinal, call)) in captures.iter().zip([(2, "b"), (6, "c")]) {
        assert_eq!(capture.ordinal, Some(ordinal));
        assert_eq!(capture.tool_call.as_ref().unwrap().0, call);
    }
    let media = actor.media.for_run();
    let rows = physical(&raw);
    let body = |messages: &[Message], entries: &[Entry], view: Option<&View>| {
        request_body(&media, &render_prompt(messages, entries, view, None))
    };
    let order = ["b", "a", "d", "c"];
    let raw_body = request_body(&media, &rows);
    assert_a_result(wire_results(&raw_body, &order)["a"], "Result for a.");

    // Both split rows render, each at its own ordinal, b then a, each result once; only a's
    // result takes the edit.
    let split_prompt = render_prompt(&rows, &entries, Some(&edit), None);
    let own_rows = vec![
        (2, vec!["b".to_owned()]),
        (3, vec!["a".to_owned()]),
        (5, vec!["d".to_owned()]),
        (6, vec!["c".to_owned()]),
    ];
    assert_eq!(tool_rows(&split_prompt), own_rows);
    let split_no_edit = body(&rows, &entries, None);
    let split_edited = request_body(&media, &split_prompt);
    let before = wire_results(&split_no_edit, &order);
    let after = wire_results(&split_edited, &order);
    assert_a_result(before["a"], "Result for a.");
    assert_a_result(after["a"], EDITED);
    for id in ["b", "c", "d"] {
        assert_eq!(before[id], after[id]);
    }
    for (i, id) in [(1, "c"), (2, "d")] {
        let tag = next_parts[i]["tag"].as_u64().unwrap();
        assert_result_text(
            &before[id]["content"][0]["text"],
            &format!("Result for {id}."),
            tag,
        );
    }

    // Grouped control: the same results in one tool message render the same result blocks.
    let (grouped, grouped_entries) = grouped_control(&raw, &entries);
    let grouped_no_edit = body(&grouped, &grouped_entries, None);
    let grouped_edited = body(&grouped, &grouped_entries, Some(&edit));
    assert_eq!(wire_results(&grouped_no_edit, &order), before);
    assert_eq!(wire_results(&grouped_edited, &order), after);

    // Unjoined control: the projection that reads only the first row after a call leaves the
    // later rows out of the request, as every render before this did.
    let unjoined_prompt = render_prompt(&rows, &legacy_entries, None, None);
    assert_eq!(
        tool_rows(&unjoined_prompt),
        vec![(2, vec!["b".to_owned()]), (5, vec!["d".to_owned()])]
    );
    let unjoined_body = request_body(&media, &unjoined_prompt);

    // Later-row media control: the adjacent turn's later row (c's result) carries an image the
    // import captured there; it renders in c's own row, with or without an edit of c's output.
    let c_tag = next_parts[1]["tag"].as_u64().unwrap();
    assert_eq!(next_parts[1]["attachments"], corrected[2]["attachments"]);
    let media_edit = replacement_of(NEXT_TURN, &next_parts[1]["digest"]);
    let media_no_edit = body(&rows, &entries, None);
    let media_edited = body(&rows, &entries, Some(&media_edit));
    for (rendered, text) in [(&media_no_edit, "Result for c."), (&media_edited, EDITED)] {
        let results = wire_results(rendered, &order);
        let content = results["c"]["content"].as_array().unwrap();
        assert_eq!(content.len(), 2, "{rendered}");
        assert_result_text(&content[0]["text"], text, c_tag);
        assert_eq!(content[1], png_block());
        assert_a_result(results["a"], "Result for a.");
    }

    // A failed result in a later row renders as that call's error.
    let mut failed_rows = rows.clone();
    let ContentBlock::ToolResult(result_a) = &mut failed_rows[3].content[0] else {
        unreachable!()
    };
    result_a.output = ToolOutput::error("Probe a failed.");
    result_a.is_error = true;
    let mut failed_entries = entries.clone();
    failed_entries[1] = joined(&raw, 1, &failed_rows).await;
    let failed_parts = serde_json::to_value(&failed_entries[1].parts).unwrap();
    assert_eq!(failed_parts[1]["status"], "error");
    let failed_body = body(&failed_rows, &failed_entries, None);
    let failed = wire_results(&failed_body, &order);
    assert_eq!(failed["a"]["is_error"], true);
    assert!(
        failed["a"].to_string().contains("Probe a failed."),
        "{failed_body}"
    );

    // A render cache reuses an entry only while its later result rows are unchanged too.
    let cache = render::RenderCache::default();
    let fresh =
        |messages: &[Message], entries: &[Entry]| render_prompt(messages, entries, None, None);
    let cached = |messages: &[Message], entries: &[Entry]| {
        render_prompt(messages, entries, None, Some(&cache))
    };
    let first = cached(&rows, &entries);
    assert_eq!(first, fresh(&rows, &entries));
    let rendered = cache.rendered();
    assert_eq!(cached(&rows, &entries), first);
    assert_eq!(cache.rendered(), rendered);
    assert_eq!(cached(&rows, &legacy_entries), unjoined_prompt);
    assert!(cache.rendered() > rendered);
    let rendered = cache.rendered();
    assert_eq!(cached(&rows, &entries), first);
    assert!(cache.rendered() > rendered);
    let rendered = cache.rendered();
    let mut changed_rows = rows.clone();
    let ContentBlock::ToolResult(result_a) = &mut changed_rows[3].content[0] else {
        unreachable!()
    };
    result_a.output = ToolOutput::Text {
        text: "Changed result for a.".into(),
    };
    let changed = cached(&changed_rows, &entries);
    assert!(cache.rendered() > rendered);
    assert_eq!(changed, fresh(&changed_rows, &entries));
    assert!(result_text(&changed, 3).ends_with("Changed result for a."));

    // A delivery-only render appends text delivered with a's call to a's own row.
    let deliver = |entries: &[Entry]| {
        let mut entries = entries.to_vec();
        let PartBody::Tool(tool) = &mut entries[1].parts[1].body else {
            unreachable!()
        };
        tool.set_delivered(vec![Delivered::new("synthetic-sender", "Ride for a.")]);
        render::deliveries_only_with_rides(&rows, &entries, &Default::default())
    };
    let delivered = deliver(&entries).unwrap();
    assert_eq!(delivered.len(), ROWS);
    assert_eq!(delivered[2], rows[2]);
    assert!(result_text(&delivered, 3).contains("Ride for a."));
    assert_eq!(
        deliver(&legacy_entries).unwrap_err(),
        "compaction delivery has no native tool result"
    );

    // Release keeps a's result while a render reads it, and lets it go once the view replaces
    // its output.
    let (_, unedited_plan) = plan(&entries, None);
    let (edits, edited_plan) = plan(&entries, Some(&edit));
    let unedited_release = render::releasable(&rows, &entries, &unedited_plan);
    assert!(
        !unedited_release
            .iter()
            .any(|(position, _)| (2..=3).contains(position)),
        "{unedited_release:?}"
    );
    let edited_release = render::releasable(&rows, &entries, &edited_plan);
    assert!(edited_release.contains(&(3, vec![0])), "{edited_release:?}");
    assert!(!edited_release.iter().any(|(position, _)| *position == 2));
    let mut released = rows.clone();
    released[3].content[0] = released[3].content[0].released().unwrap();
    assert_eq!(
        render::released_but_read(&released, &entries, &unedited_plan),
        [3]
    );
    assert!(render::released_but_read(&released, &entries, &edited_plan).is_empty());
    let released_edited = render::prompt_planned(
        &released,
        &entries,
        &Default::default(),
        &edits,
        edited_plan,
        |_| panic!("the view does not insert media"),
        None,
    )
    .unwrap();
    assert_eq!(released_edited, split_prompt);

    // No physical row was merged, renumbered or rewritten.
    let end = actor.session.entries(1, ROWS).await.unwrap();
    assert_eq!(
        end.iter()
            .map(|row| (row.ordinal, row.message.clone()))
            .collect::<Vec<_>>(),
        raw.iter()
            .map(|row| (row.ordinal, row.message.clone()))
            .collect::<Vec<_>>()
    );

    if let Some(dir) = std::env::var_os("BROCA_SPLIT_RENDER_DIR") {
        let dir = PathBuf::from(dir);
        fs::create_dir_all(&dir).unwrap();
        let evidence = json!({
            "source": "synthetic OMP file import",
            "sealed_list": {"id":sealed.id, "bytes":sealed.bytes, "sha256":sealed.sha256, "mapping":list},
            "legacy_a": legacy[1],
            "served_calls": &corrected.as_array().unwrap()[1..],
            "physical_tool_rows": tool_rows(&rows),
            "install_view": {
                "old_expect": old_status,
                "old_expect_plan_refusal": format!("{old_on_corrected:?}"),
                "corrected_expect": format!("{installed:?}"),
            },
            "replacement": edit.edits,
            "rendered_prompt_edited": split_prompt,
            "request_bodies": {
                "split": {"no_edit":split_no_edit, "edited":split_edited},
                "grouped_control": {"no_edit":grouped_no_edit, "edited":grouped_edited},
                "unjoined_projection_control": unjoined_body,
                "later_row_media_control": {"no_edit":media_no_edit, "edited":media_edited},
                "failed_later_result": failed_body,
                "raw_no_view": raw_body,
            },
            "release": {"unedited":unedited_release, "edited":edited_release},
        });
        let mut bytes = serde_json::to_vec_pretty(&evidence).unwrap();
        bytes.push(b'\n');
        fs::write(dir.join("evidence.json"), bytes).unwrap();
    }
}

/// The split import with `view` installed: its backend, the install's outcome, the session the
/// actor held, and the media its runs render with.
async fn installed(
    view: &View,
) -> (
    &'static MemoryBackend,
    StoreOutcome,
    Session<&'static MemoryBackend>,
    crate::store_media::RunMedia,
) {
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let (source, params) = split_omp_source();
    let mut actor = StoreActor::new(
        bind(),
        create(backend).await.unwrap(),
        Arc::new(MoveExecutor),
        Box::<MemoryParts>::default(),
    )
    .with_import_staging(Arc::new(
        crate::store_import_stage::MemoryImportStaging::new(backend, deployment()),
    ))
    .with_readers(Arc::new(move || backend));
    imported(actor.store_command(source.import(params)).await.0);
    let (outcome, retire) = actor.store_command(install_view(view)).await;
    assert!(!retire);
    actor.media_current_now().await;
    let media = actor.media.for_run();
    (backend, outcome, actor.into_session(), media)
}

/// A view that cuts through `through` and replaces a's output.
fn cut_and_edit(through: &str) -> View {
    let edit = replacement(&json!(CORRECTED_A));
    let mut edits = vec![(
        1,
        EditOp::Cut {
            through: through.into(),
        },
    )];
    edits.extend(edit.edits.into_iter().map(|edit| (1, edit.op)));
    view_of(1, edits)
}

/// Checks a session-loop request's prompt: each split result in its own row at its own ordinal,
/// every call answered once, a's result `a`, b's and c's images exact. Returns the request body.
fn check_request(media: &crate::store_media::RunMedia, prompt: &[Message], a: &str) -> Value {
    assert_eq!(
        tool_rows(prompt),
        vec![
            (2, vec!["b".to_owned()]),
            (3, vec!["a".to_owned()]),
            (5, vec!["d".to_owned()]),
            (6, vec!["c".to_owned()]),
        ]
    );
    let body = request_body(media, prompt);
    let results = wire_results(&body, &["b", "a", "d", "c"]);
    assert_a_result(results["a"], a);
    let c = results["c"]["content"].as_array().unwrap();
    assert_eq!(c.len(), 2, "{body}");
    assert!(c[0]["text"].as_str().unwrap().ends_with("Result for c."));
    assert_eq!(c[1], png_block());
    let d = &results["d"]["content"];
    assert!(d.to_string().contains("Result for d."), "{body}");
    body
}

/// The first session-loop requests on the imported session after install, warm and after a
/// cold reopen: with an edit of a only, and with a cut before the split turn's assistant
/// message. A cut inside the result group is refused at install; the test records why.
#[tokio::test]
async fn first_session_loop_requests_after_install_keep_split_rows() {
    let mut evidence = serde_json::Map::new();
    for (name, view, window) in [
        ("edit", replacement(&json!(CORRECTED_A)), 1),
        ("cut_before_assistant", cut_and_edit("f1000001"), 2),
    ] {
        let (backend, outcome, mut session, media) = installed(&view).await;
        assert!(
            matches!(outcome, StoreOutcome::ViewInstalled(_)),
            "{name}: {outcome:?}"
        );
        assert_eq!(Writer::conversation(&session).window_start(), window);
        let mut parts = MemoryParts::default();
        let compactor = Compactor::default();
        let warm = run_once(
            &mut session,
            &mut parts,
            &compactor,
            ("r1", "m"),
            "Next question.",
        )
        .await;
        let warm_body = check_request(&media, &warm.prompt, EDITED);
        let asked = warm_body.to_string().contains("Synthetic question.");
        assert_eq!(asked, window == 1, "{name}: {warm_body}");
        drop(session);
        let mut session = load(backend).await.unwrap();
        assert_eq!(Writer::conversation(&session).window_start(), window);
        let cold = run_once(
            &mut session,
            &mut parts,
            &compactor,
            ("r2", "m"),
            "Another question.",
        )
        .await;
        let cold_body = check_request(&media, &cold.prompt, EDITED);
        evidence.insert(
            name.into(),
            json!({"view":view.edits, "warm":warm_body, "cold_reopen":cold_body}),
        );
    }

    // A cut through b's row, inside the split result group, leaves a's row first, with its call
    // cut away.
    let read = ReadRequest::new(
        Select::After {
            after_ordinal: None,
            limit: None,
        },
        Detail::Full,
    );
    let cut_only = view_of(
        1,
        vec![(
            1,
            EditOp::Cut {
                through: "f1000003".into(),
            },
        )],
    );
    // With a's edit, the cut drops the entry the edit names, and the view library refuses the
    // pair; the install writes nothing.
    let inside_edit = cut_and_edit("f1000003");
    let (_, outcome, session, _) = installed(&inside_edit).await;
    let StoreOutcome::Refused(refusal) = &outcome else {
        panic!("cut inside with an edit: {outcome:?}");
    };
    assert_eq!(refusal.code, "invalid_params");
    assert_eq!(Writer::conversation(&session).window_start(), 1);
    assert!(session.operations.view_applied.is_none());
    assert!(session.operations.move_cut.is_none());
    let entries = crate::store_entries::entries_page(&session, &read)
        .await
        .unwrap()
        .entries;
    let reason = cortexkit_compaction_view::render::plan(&entries, &inside_edit.edits)
        .err()
        .map(|reason| format!("{reason:?}"));
    assert_eq!(
        reason.as_deref(),
        Some("Conflict { mid: \"f1000002\", part: \"1\" }")
    );
    evidence.insert(
        "cut_inside_result_group_with_edit".into(),
        json!({"view":inside_edit.edits, "install":format!("{outcome:?}"),
            "plan_over_every_entry":reason}),
    );

    // The cut alone installs. Its first step is recorded as it is: the policy for a result row
    // whose call was cut away is not changed here.
    let (backend, outcome, mut session, media) = installed(&cut_only).await;
    let window = Writer::conversation(&session).window_start();
    let mut parts = MemoryParts::default();
    let compactor = Compactor::default();
    let request = run_once(
        &mut session,
        &mut parts,
        &compactor,
        ("r1", "m"),
        "Next question.",
    )
    .await;
    let rows = tool_rows(&request.prompt);
    let body = request_body(&media, &request.prompt);
    drop(session);
    let mut session = load(backend).await.unwrap();
    let cold = run_once(
        &mut session,
        &mut parts,
        &compactor,
        ("r2", "m"),
        "Another question.",
    )
    .await;
    let cold_rows = tool_rows(&cold.prompt);
    // What happens today: the install seals history only up to the split turn's assistant
    // message, since a sealed block never separates a call from its results, but the request
    // starts after the cut and
    // leaves out a's result row with the rest of its turn, warm and cold.
    assert!(
        matches!(outcome, StoreOutcome::ViewInstalled(_)),
        "{outcome:?}"
    );
    assert_eq!(window, 2);
    let later_turn = vec![(5, vec!["d".to_owned()]), (6, vec!["c".to_owned()])];
    assert_eq!(rows, later_turn);
    assert_eq!(cold_rows, later_turn);
    for text in ["\"a\"", "\"b\"", "Result for a.", "Result for b."] {
        assert!(!body.to_string().contains(text), "{text}: {body}");
    }
    evidence.insert(
        "cut_only_inside_result_group".into(),
        json!({"view":cut_only.edits, "install":format!("{outcome:?}"), "window_start":window,
            "first_step_tool_rows":rows, "first_step_body":body,
            "cold_reopen_tool_rows":cold_rows,
            "cold_reopen_body":request_body(&media, &cold.prompt)}),
    );

    if let Some(dir) = std::env::var_os("BROCA_SPLIT_RENDER_DIR") {
        let dir = PathBuf::from(dir);
        fs::create_dir_all(&dir).unwrap();
        let mut bytes = serde_json::to_vec_pretty(&Value::Object(evidence)).unwrap();
        bytes.push(b'\n');
        fs::write(dir.join("first_step.json"), bytes).unwrap();
    }
}
