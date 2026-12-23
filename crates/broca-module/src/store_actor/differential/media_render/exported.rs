//! Sessions with what a model and its tools can answer, exported and compared with their reads
//! (`store_export::tests::check`). Each test then looks at what the comparison can't say: the form
//! in which the other runner gets it.

use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use broca_neutral::package::to_package;
use broca_neutral::NeutralMessage;
use broca_protocol::content::{
    EncryptedReasoningFormat, TextProviderFormat, TextProviderState, ToolCall as StoredCall,
};
use broca_session_store::session::{Session, StoredEntry};
use cortexkit_role_compaction::part::{PartBody, ToolPart, ToolStatus};

use super::*;
use crate::store_export::{neutral_messages, stored_here, tests::unread, ExportError};

/// A step that answers `content`.
fn step(id: &str, content: Vec<ContentBlock>) -> Vec<NormalizedEvent> {
    let calls = content
        .iter()
        .any(|block| matches!(block, ContentBlock::ToolCall(_)));
    let mut step = text_step(id, "");
    let [NormalizedEvent::Control(ProviderControl::AssistantMessage { message }), NormalizedEvent::Control(ProviderControl::Finished { finish_reason, .. })] =
        step.as_mut_slice()
    else {
        panic!("a scripted step is a message and its end");
    };
    message.content = content;
    if calls {
        *finish_reason = FinishReason::ToolCalls;
    }
    step
}

fn words(words: &str) -> ContentBlock {
    ContentBlock::Text { text: words.into() }
}

fn call(id: &str, tool: &str, input: Value) -> ContentBlock {
    ContentBlock::ToolCall(StoredCall {
        thought_signature: None,
        provider_state: None,
        tool_call_id: broca_protocol::ToolCallId(id.into()),
        tool_name: tool.into(),
        input: input.into(),
    })
}

/// A plan that puts its sessions on the current compaction contract and offers the test's tools.
fn plan() -> Arc<broca_records::record::PlanManifest> {
    let mut plan = super::super::controls::compacting_plan();
    let mut tools = with_photo_tool("").tools.unwrap();
    let mut told = tools[0].clone();
    told.name = "told".into();
    tools.push(told);
    Arc::make_mut(&mut plan).tools = Arc::new(tools);
    plan
}

/// A session with one run for each of `sends`, over the scripted `steps`.
async fn session(steps: Vec<Vec<NormalizedEvent>>, sends: Vec<SubmissionRequest>) -> Rendered {
    let compactor = Arc::new(super::super::controls::Compactor::default());
    let side = Rendered::with_compactor(true, steps, false, Some(compactor), Cipher::None).await;
    let plan = plan();
    for (at, send) in sends.into_iter().enumerate() {
        let sent = send_planned(&side, &format!("r{at}"), planned(send), &plan).await;
        assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
        side.side.idle().await;
    }
    side
}

async fn exported(side: &Rendered) -> Vec<NeutralMessage> {
    super::super::exported(&side.side.registry, &side.side.key)
        .await
        .expect("nothing runs")
}

fn tools(message: &NeutralMessage) -> Vec<&ToolPart> {
    let parts = message.entry.parts.iter();
    parts
        .filter_map(|part| match &part.body {
            PartBody::Tool(tool) => Some(tool),
            _ => None,
        })
        .collect()
}

/// Calls of one step whose results end in every way a result can, and a photo between two texts.
#[tokio::test]
async fn every_kind_of_result_travels_as_the_model_got_it() {
    let outage = json!({"kind": "error", "message": "tool plane unavailable", "module": "files",
        "code": "module_unavailable", "detail": "restarting", "nothing_sent": true});
    let steps = vec![
        step(
            "calls",
            vec![
                words("let me look"),
                call(
                    "c1",
                    "told",
                    json!({"output": {"kind": "json", "value": {"b": 1, "a": [2.5]}}}),
                ),
                call("c2", "photo", json!({"then": "and more"})),
                call("c3", "told", json!({"output": outage})),
                call(
                    "c4",
                    "told",
                    json!({"output": {"kind": "text", "text": "start\n[cut]"}, "cut": [3, 900]}),
                ),
                call(
                    "c5",
                    "told",
                    json!({"output": {"kind": "denied", "reason": "not here"}}),
                ),
                call("c6", "told", json!({"lost": true})),
                call("c7", "photo", json!({})),
            ],
        ),
        step("done", vec![words("that is it")]),
        step("seen", vec![words("a photo")]),
    ];
    let side = session(steps, vec![text("look around")]).await;
    let upload = side.side.uploaded(&bytes_of(PNG)).await;
    let photo = photo("and this?", &[&upload]);
    let sent = send_planned(&side, "r1", planned(photo), &plan()).await;
    assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
    side.side.idle().await;

    let messages = exported(&side).await;
    assert_eq!(messages.len(), 6);
    let calls = tools(&messages[1]);
    let status = calls.iter().map(|tool| &tool.status);
    use ToolStatus::{Completed, Denied, Error};
    assert_eq!(
        status.collect::<Vec<_>>(),
        [&Completed, &Completed, &Error, &Completed, &Denied, &Error, &Completed]
    );
    let output = |at: usize| calls[at].output.as_ref().unwrap().as_str();
    assert_eq!(output(0), r#"{"a":[2.5],"b":1}"#);
    // The text that the model got names the module, not only the stored message.
    assert!(output(2).contains("files") && output(2).contains("restarting"));
    let places: Vec<_> = messages[2].results.iter().map(|r| r.call).collect();
    assert_eq!(places, [2; 7]);

    let entries = to_package(&messages).unwrap();
    let entry = json!(entries[1]);
    let part = |at: usize| &entry["parts"][at + 1];
    assert_eq!(part(0)["output_format"], "json");
    let order = part(1)["output_parts"].as_array().unwrap().iter();
    let order: Vec<_> = order.map(|item| item["kind"].clone()).collect();
    assert_eq!(order, ["text", "file", "text"]);
    assert_eq!(part(1).get("output"), None);
    assert_eq!(
        part(1)["output_parts"][1]["sha256"],
        super::super::media::digest(&bytes_of(PNG))
    );
    assert_eq!(
        part(3)["cut"],
        json!({"lines_omitted": 3, "bytes_omitted": 900})
    );
    assert_eq!(part(4)["status"], "denied");
    // One text and a file after it needs no order.
    assert_eq!(part(6)["output"], "the screen");
    assert_eq!(part(6)["attachments"][0]["id"], "1");
    assert_eq!(part(6)["result_index"], 6);
    assert_eq!(json!(entries[2])["role"], "tool");
    assert_eq!(messages[4].entry.parts[1].id, "1");
    assert_eq!(messages[4].media.len(), 1);
    assert_eq!(
        messages[4].facts.get("sender"),
        Some(&json!("prefrontal-core"))
    );
}

/// Two calls under one id: a model does that, and each has a result of its own.
#[tokio::test]
async fn calls_that_share_an_id_travel_with_their_own_results() {
    let told = |text: &str| json!({"output": {"kind": "text", "text": text}});
    let steps = vec![
        step(
            "calls",
            vec![
                call("c1", "told", told("one")),
                call("c1", "told", told("two")),
            ],
        ),
        step("done", vec![words("done")]),
    ];
    let side = session(steps, vec![text("twice")]).await;
    let messages = exported(&side).await;
    let ids: Vec<_> = messages[2]
        .results
        .iter()
        .map(|r| r.call_id.as_str())
        .collect();
    assert_eq!(ids, ["c1", "c1"]);
}

/// What each provider signs, under the model that made it, and the marks that only its provider
/// understands.
#[tokio::test]
async fn signed_replies_travel_with_the_providers_own_text() {
    let item = json!({"type": "reasoning", "id": "rs_1", "encrypted_content": "gAAA",
        "summary": [{"type": "summary_text", "text": "in short"}]})
    .to_string();
    let without_id = json!({"type": "reasoning", "encrypted_content": "gAAA", "summary": []});
    let sealed = |data: String| ContentBlock::RedactedReasoning {
        data: data.into(),
        provider_format: Some(EncryptedReasoningFormat::OpenAiResponses),
    };
    let thought = |text: &str, signature: Option<&str>| ContentBlock::Reasoning {
        text: text.into(),
        signature: signature.map(Into::into),
    };
    let mut signed_call = call(
        "c1",
        "told",
        json!({"output": {"kind": "text", "text": "found"}}),
    );
    if let ContentBlock::ToolCall(call) = &mut signed_call {
        call.thought_signature = Some("call signature".into());
    }
    let state = |format, data: Value| TextProviderState {
        format,
        data: data.to_string(),
    };
    let cases = [
        (
            "claude",
            vec![
                thought("I think", Some("EqQB")),
                thought("", Some("no words")),
                ContentBlock::RedactedReasoning {
                    data: "withheld".into(),
                    provider_format: None,
                },
                ContentBlock::ProviderFallback {
                    from_model: "one".into(),
                    to_model: "two".into(),
                    raw: Some(r#"{"type":"fallback"}"#.into()),
                },
                words("so"),
            ],
            vec![("0", "EqQB"), ("1", "no words"), ("2", "withheld")],
            vec![(3, "anthropic.fallback", 19)],
        ),
        (
            "openai",
            vec![
                sealed(item.clone()),
                sealed(without_id.to_string()),
                ContentBlock::ProviderItem {
                    data: r#"{"type":"clock_call"}"#.into(),
                    provider_format: EncryptedReasoningFormat::OpenAiResponses,
                },
                ContentBlock::TextWithState {
                    text: "so".into(),
                    provider_state: state(
                        TextProviderFormat::OpenAiResponses,
                        json!({"id": "msg_1"}),
                    ),
                },
            ],
            vec![("0", item.as_str())],
            vec![(2, "openai.persistent_item", 21)],
        ),
        (
            "gemini",
            vec![
                thought("I think", Some("thought signature")),
                signed_call,
                ContentBlock::TextWithState {
                    text: "so".into(),
                    provider_state: state(
                        TextProviderFormat::Gemini,
                        json!({"thoughtSignature": "text signature"}),
                    ),
                },
            ],
            vec![
                ("0", "thought signature"),
                ("1", "call signature"),
                ("2", "text signature"),
            ],
            vec![],
        ),
    ];
    for (name, content, signatures, marks) in cases {
        let steps = vec![step("a1", content), step("a2", vec![words("done")])];
        let side = session(steps, vec![text("think")]).await;
        let messages = exported(&side).await;
        let given = messages[1].signatures.iter();
        let given: Vec<_> = given
            .map(|signed| {
                let made_by = &signed.signature;
                assert_eq!(
                    (made_by.provider.as_str(), made_by.model.as_str()),
                    ("stub", "m")
                );
                let text = STANDARD.decode(&made_by.data).unwrap();
                (signed.part.clone(), String::from_utf8(text).unwrap())
            })
            .collect();
        let expected: Vec<_> = signatures
            .iter()
            .map(|(part, text)| (part.to_string(), text.to_string()))
            .collect();
        assert_eq!(given, expected, "{name}");
        let entry = json!(to_package(&messages).unwrap()[1]);
        for (at, kind, size) in marks {
            let part = &entry["parts"][at];
            assert_eq!(part["kind"], "opaque", "{name}");
            assert_eq!(
                (&part["provider_kind"], &part["size"]),
                (&json!(kind), &json!(size))
            );
        }
        if name == "openai" {
            assert_eq!(entry["parts"][0]["summary"], "in short");
            assert_eq!(entry["parts"][0].get("text"), None);
        }

        // Without the model that made them, no signature is of use to anyone. The words stay.
        let view = view_of(&side).await;
        let mut turn = view.entries(2, 2).await.unwrap();
        turn.retain(|row| row.ordinal == 2 || broca_neutral::carries_results(&row.message));
        Arc::make_mut(&mut turn[0].message).origin = None;
        let nameless = export_rows(&turn).remove(0);
        assert!(nameless.signatures.is_empty(), "{name}");
        assert_eq!(nameless.entry.parts, messages[1].entry.parts, "{name}");
    }
}

/// The session as a module that hasn't opened it reads it.
async fn view_of(side: &Rendered) -> crate::store_read::StoredLocalView {
    let runtime = side.side.registry.store_runtime().unwrap();
    runtime.current_view(&side.side.key).await.unwrap().unwrap()
}

/// `rows` as they are exported when nothing is served beside them.
fn export_rows(rows: &[StoredEntry]) -> Vec<NeutralMessage> {
    let mut messages = Vec::new();
    let mut facts = rows
        .iter()
        .map(|row| {
            let facts = json!({"part_keys": [format!("m{}#0", row.ordinal - 1)]});
            (row.ordinal, facts.as_object().unwrap().clone())
        })
        .collect();
    stored_here(rows, &mut facts, &unread(), &mut messages).unwrap();
    messages
}

/// A session that moved onto the current compaction contract keeps the global system messages of
/// before, but no model is sent them. `session.entries` serves such a message without parts.
#[tokio::test]
async fn a_hidden_message_travels_without_parts() {
    let steps = vec![step("a1", vec![words("hello")])];
    let side = session(steps, vec![text("hi")]).await;
    let view = view_of(&side).await;
    let mut row = view.entries(1, 1).await.unwrap().remove(0);
    Arc::make_mut(&mut row.message).content = Vec::new();
    let message = export_rows(&[row]).remove(0);
    assert!(message.entry.parts.is_empty());
    assert_eq!(message.facts["part_keys"], json!([]));
    to_package(&[message]).unwrap();
}

/// Rows that say less, or say it in an older way, than those that a run writes today.
#[tokio::test]
async fn an_odd_row_travels_as_its_facts_say() {
    let told = json!({"output": {"kind": "text", "text": "no such file"}});
    let steps = vec![
        step("a1", vec![call("c1", "told", told)]),
        step("a2", vec![words("done")]),
    ];
    let side = session(steps, vec![text("look")]).await;
    let turn = view_of(&side).await.entries(2, 2).await.unwrap();
    let status = |turn: &[StoredEntry]| tools(&export_rows(turn)[0])[0].status.clone();
    assert_eq!(status(&turn), ToolStatus::Completed);

    // `session.entries` looks only at the output's kind, and calls this one completed.
    let mut failed = turn.clone();
    if let ContentBlock::ToolResult(result) = &mut Arc::make_mut(&mut failed[1].message).content[0]
    {
        result.is_error = true;
    }
    assert_eq!(status(&failed), ToolStatus::Error);
    // It shows a call without a result as a running one, and nothing runs any more.
    assert_eq!(status(&turn[..1]), ToolStatus::Error);

    // A session converted from an old log has messages without a time.
    let mut untimed = turn.clone();
    Arc::make_mut(untimed[0].state.facts.as_mut().unwrap()).written_at_ms = None;
    assert_eq!(export_rows(&untimed)[0].entry.written_at, 0);

    // A text stored empty is no part, so what comes after it has a lower number in the facts.
    let mut gap = turn[..1].to_vec();
    let content = vec![words(""), words("so")];
    Arc::make_mut(&mut gap[0].message).content = content;
    let served = json!({"part_keys": ["m1#0", "m1#1"],
        "reasoning_summaries": [{"part": 1, "text": "in short"}]});
    let mut facts = std::collections::HashMap::new();
    facts.insert(2, served.as_object().unwrap().clone());
    let mut messages = Vec::new();
    stored_here(&gap, &mut facts, &unread(), &mut messages).unwrap();
    assert_eq!(messages[0].entry.parts[0].id, "1");
    assert_eq!(messages[0].facts["part_keys"], json!(["1"]));
    assert_eq!(messages[0].facts["reasoning_summaries"][0]["part"], 0);
}

/// Any range between two turns is a piece of the whole, and nothing else is a range.
#[tokio::test]
async fn a_range_starts_and_ends_between_turns() {
    let told = json!({"output": {"kind": "text", "text": "x"}});
    let steps = vec![
        step("a1", vec![call("c1", "told", told)]),
        step("a2", vec![words("one")]),
        step("a3", vec![words("two")]),
    ];
    let side = session(steps, vec![text("first"), text("second")]).await;
    let whole = exported(&side).await;
    assert_eq!(whole.len(), 6);
    let view = view_of(&side).await;
    let view: &Session<_> = &view;
    let runtime = side.side.registry.store_runtime().unwrap();
    let class = runtime.class_of(&side.side.key).unwrap().unwrap();
    let parts = runtime.parts_for(class, view.head().cipher());
    for after in 0..=6 {
        for through in 0..=7 {
            let part = neutral_messages(view, parts, after, through, &unread()).await;
            // Message 3 holds the result of message 2's call.
            if through > 6 || after > through {
                assert!(
                    matches!(part, Err(ExportError::OutOfRange)),
                    "{after}..{through}"
                );
            } else if after == through {
                assert!(part.unwrap().is_empty());
            } else if after == 2 || through == 2 {
                assert!(
                    matches!(part, Err(ExportError::InsideToolTurn { ordinal: 3 })),
                    "{after}..{through}"
                );
            } else {
                assert_eq!(part.unwrap(), whole[after as usize..through as usize]);
            }
        }
    }

    // Another process reads the same bytes and gives the same messages.
    let side = side.restarted(true, Vec::new()).await;
    assert_eq!(exported(&side).await, whole);
}

/// While a run goes on, its messages can't leave. Those before it can.
#[tokio::test]
async fn a_running_turn_stays() {
    let store = both_from(three_texts(), true, text("first"), Cipher::None).await;
    let view = view_of(&store).await;
    let view: &Session<_> = &view;
    let parts = broca_session_loop::parts::MemoryParts::default();
    let refused = neutral_messages(view, &parts, 0, 1, &unread()).await;
    assert!(matches!(refused, Err(ExportError::Running { run_id }) if run_id == "r1"));
    store.side.release_to_idle().await;
    assert_eq!(exported(&store).await.len(), 2);
}
