use super::*;
use broca_core::compaction_v2::protocol::read::{Detail, Entry, ReadRequest, Select};
use broca_core::compaction_v2::protocol::setup::ModelRef;
use broca_core::compaction_v2::{conditions, host, render, views};
use broca_protocol::{CallOptions, Message, Role};
use broca_provider::{families, media_profile, spec};
use broca_session_store::session::StoredEntry;

const TURN: &str = "f1000002";
const OLD_A: &str = "920dcfdcfe7d1c2f1baf37654c2768fdc8915fa6b4a009b4173ddcd7e7eb867d";
const CORRECTED_A: &str = "f31f0a1ef255005a2fc7790f56c76556b0ed88b0a4a530b45ff0797b1420c3ae";
const EDITED: &str = "Shortened result for a.";

fn split_omp_source() -> (Source, FileImportParams) {
    let id = "00000000-0000-4000-8000-000000000001";
    let mut journal = vec![json!({"type":"session", "version":3, "id":id,
        "cwd":"/synthetic", "timestamp":"2025-01-01T00:00:00.000Z"})];
    let messages = [
        json!({"role":"user", "content":"Synthetic question."}),
        json!({"role":"assistant", "stopReason":"toolUse", "content":[
            {"type":"text", "text":"Ask both probes."},
            {"type":"toolCall", "id":"a", "name":"probe", "arguments":{"probe":"a"}},
            {"type":"toolCall", "id":"b", "name":"probe", "arguments":{"probe":"b"}}
        ]}),
        json!({"role":"toolResult", "toolName":"probe", "toolCallId":"b", "content":[
            {"type":"text", "text":"Result for b."},
            {"type":"image", "mimeType":"image/png", "data":PNG}
        ]}),
        json!({"role":"toolResult", "toolName":"probe", "toolCallId":"a", "content":[
            {"type":"text", "text":"Result for a."}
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

async fn mapped_turn(actor: &Actor, list: &broca_wire::head_import::SealedMoveList) -> Value {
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
    let mapping: Value = serde_json::from_slice(&bytes).unwrap();
    mapping["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["mid"] == TURN)
        .unwrap()
        .clone()
}

fn replacement(digest: &Value) -> View {
    view_of(
        1,
        vec![(
            1,
            EditOp::Replace {
                mid: TURN.into(),
                part: "1".into(),
                field: "output".into(),
                value: json!(EDITED),
                expect: serde_json::from_value(digest.clone()).unwrap(),
            },
        )],
    )
}

fn grouped_control(raw: &[StoredEntry], corrected: &[Entry]) -> (Vec<Message>, Vec<Entry>) {
    // Put the second result in the first tool message without changing either result block.
    let mut messages: Vec<_> = raw.iter().map(|row| (*row.message).clone()).collect();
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

fn render_prompt(messages: &[Message], entries: &[Entry], view: Option<&View>) -> Vec<Message> {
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
    let (edits, plan) = render::plan_for_render(
        entries,
        view,
        &conditions.rules,
        host::view_floor(&conditions),
        version,
    )
    .unwrap();
    render::prompt_planned(
        messages,
        entries,
        &Default::default(),
        &edits,
        plan,
        |_| panic!("the view does not insert media"),
        None,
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

fn wire_results<'a>(body: &'a Value, expected: &[&str]) -> Vec<&'a Value> {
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
    assert_eq!(calls, ["a", "b"], "{body}");
    for call in blocks.iter().filter(|b| b["type"] == "tool_use") {
        assert_eq!(call["name"], "probe");
        assert_eq!(call["input"], json!({"probe":call["id"]}));
    }
    let results: Vec<_> = blocks
        .into_iter()
        .filter(|b| b["type"] == "tool_result")
        .collect();
    assert_eq!(
        results
            .iter()
            .map(|block| {
                assert_eq!(block["is_error"], false);
                block["tool_use_id"].as_str().unwrap()
            })
            .collect::<Vec<_>>(),
        expected,
        "{body}"
    );
    let b = &results[0]["content"];
    assert_result_text(&b[0]["text"], "Result for b.", 505);
    assert_eq!(b.as_array().unwrap().len(), 2);
    assert_eq!(b[0]["type"], "text");
    assert_eq!(
        b[1],
        json!({"type":"image", "source":{"type":"base64", "media_type":"image/png", "data":PNG}})
    );
    results
}

fn assert_a_result(block: &Value, expected: &str) {
    let content = block["content"].as_array().unwrap();
    assert_eq!(content.len(), 1);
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
async fn omp_split_result_mapping_validation_and_request_bodies() {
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
    assert_eq!(reply.imported_messages, 6);
    let mapped = mapped_turn(&actor, reply.list.as_ref().unwrap()).await;
    assert_eq!(mapped["source_mid"], TURN);
    assert_eq!(mapped["source_entry"], 2);
    assert_eq!(mapped["entry"], 2);
    assert_eq!(mapped["numbers"][1], json!({"number":504, "part":1}));
    assert_eq!(mapped["numbers"][2], json!({"number":505, "part":2}));

    let raw = actor.session.entries(1, 6).await.unwrap();
    for (row, id) in raw[2..4].iter().zip(["b", "a"]) {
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
    assert_eq!(entries[1].mid, TURN);
    assert_eq!(entries[1].parts.len(), 3);
    let corrected = serde_json::to_value(&entries[1].parts).unwrap();
    let mut legacy_entries = entries.clone();
    legacy_entries[1] = crate::store_entries::project(&raw[1]).unwrap();
    let legacy = serde_json::to_value(&legacy_entries[1].parts).unwrap();
    for (i, call, tag, output) in [
        (1, "a", 504, "Result for a."),
        (2, "b", 505, "Result for b."),
    ] {
        assert_eq!(mapped["parts"][i]["edit_id"], i.to_string());
        assert_eq!(mapped["parts"][i]["call_id"], call);
        assert_eq!(mapped["parts"][i]["digest"], legacy[i]["digest"]);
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

    let old = replacement(&mapped["parts"][1]["digest"]);
    let edit = replacement(&corrected[1]["digest"]);
    let seq = actor.session.next_seq();
    let corrected_status = refused_install(&mut actor, &edit).await;
    let old_status = refused_install(&mut actor, &old).await;
    assert_eq!(actor.session.next_seq(), seq);
    let plan_refusal = |entries: &[Entry], view: &View| {
        let Err(refusal) = cortexkit_compaction_view::render::plan(entries, &view.edits) else {
            panic!("the replacement should not check against these entries");
        };
        refusal
    };
    let old_on_corrected = plan_refusal(&entries, &old);
    let old_on_legacy = plan_refusal(&legacy_entries, &old);
    let corrected_on_legacy = plan_refusal(&legacy_entries, &edit);
    assert_eq!(actor.session.conversation.window_start(), 1);
    assert!(actor.session.operations.move_cut.is_none());
    assert_eq!(actor.session.entries(1, 6).await.unwrap(), raw);

    actor.media_current_now().await;
    let index = actor.media.index().expect("imported tool image capture");
    let captures = index.session().facts().captures;
    assert_eq!(captures.len(), 1);
    assert_eq!(captures[0].ordinal, Some(2));
    assert_eq!(captures[0].tool_call.as_ref().unwrap().0, "b");
    let media = actor.media.for_run();
    let physical: Vec<_> = raw
        .iter()
        .map(|row| {
            let mut message = (*row.message).clone();
            message.ordinal = Some(row.ordinal - 1);
            message
        })
        .collect();
    let (grouped, grouped_entries) = grouped_control(&raw, &entries);
    let raw_body = request_body(&media, &physical);
    let body = |messages: &[Message], entries: &[Entry], view: Option<&View>| {
        request_body(&media, &render_prompt(messages, entries, view))
    };
    let split_no_edit = body(&physical, &entries, None);
    let split_edited = body(&physical, &entries, Some(&edit));
    let grouped_no_edit = body(&grouped, &grouped_entries, None);
    let grouped_edited = body(&grouped, &grouped_entries, Some(&edit));

    let raw_results = wire_results(&raw_body, &["b", "a"]);
    let split_before = wire_results(&split_no_edit, &["b"]);
    let split_after = wire_results(&split_edited, &["b"]);
    let grouped_before = wire_results(&grouped_no_edit, &["b", "a"]);
    let grouped_after = wire_results(&grouped_edited, &["b", "a"]);
    assert_eq!(split_no_edit, split_edited);
    assert_eq!(split_before[0], split_after[0]);
    assert_eq!(grouped_before[0], split_before[0]);
    assert_eq!(grouped_before[0], grouped_after[0]);
    assert_a_result(raw_results[1], "Result for a.");
    assert_a_result(grouped_before[1], "Result for a.");
    assert_a_result(grouped_after[1], EDITED);

    if let Some(dir) = std::env::var_os("BROCA_SPLIT_RENDER_DIR") {
        let dir = PathBuf::from(dir);
        fs::create_dir_all(&dir).unwrap();
        let evidence = json!({
            "source": "synthetic OMP file import",
            "mapped_turn": mapped,
            "legacy_a": legacy[1],
            "corrected_calls": &corrected.as_array().unwrap()[1..],
            "physical_tool_rows": [{"mid":"f1000003", "ordinal":3, "calls":["b"]},
                                   {"mid":"f1000004", "ordinal":4, "calls":["a"]}],
            "install_view_before_any_cut": {"old_expect":old_status, "corrected_expect":corrected_status},
            "isolated_plan_refusals": {
                "old_expect_on_corrected_entries": format!("{old_on_corrected:?}"),
                "old_expect_on_legacy_entries": format!("{old_on_legacy:?}"),
                "corrected_expect_on_legacy_entries": format!("{corrected_on_legacy:?}")
            },
            "replacement": edit.edits,
            "renderer_only_after_explicit_check": {
                "split": {"no_edit":split_no_edit, "edited":split_edited},
                "grouped_synthetic_control": {"no_edit":grouped_no_edit, "edited":grouped_edited}
            },
            "raw_no_view_provider_body": raw_body
        });
        let mut bytes = serde_json::to_vec_pretty(&evidence).unwrap();
        bytes.push(b'\n');
        fs::write(dir.join("evidence.json"), bytes).unwrap();
    }
}
