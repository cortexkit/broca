// Included in transport's test module to reuse its scripted HTTP server.
// One stored session whose runs go to different providers, through the session loop.

use super::*;
use broca_core::{RunRequest, StubReply, StubToolPlane};
use broca_protocol::content::ToolOutput;
use broca_protocol::request::{ModelHandle, StopCondition, ToolChoice};
use broca_protocol::{BindIdentity, GenerationConfig, RunId};

fn sse(records: &[Value]) -> ScriptResponse {
    let body: String = records
        .iter()
        .map(|record| match record["type"].as_str() {
            Some(event) => format!("event: {event}\ndata: {record}\n\n"),
            None => format!("data: {record}\n\n"),
        })
        .collect();
    ScriptResponse::Http {
        status: 200,
        headers: vec![("content-type", "text/event-stream")],
        body: Box::leak(body.into_boxed_str()).as_bytes(),
    }
}

/// Gemini's whole answer in one chunk. Its API sends no id with a call.
fn gemini_answer(part: Value) -> ScriptResponse {
    sse(&[serde_json::json!({"candidates": [{
        "content": {"role": "model", "parts": [part]}, "finishReason": "STOP", "index": 0
    }]})])
}

fn gemini_call(key: &str) -> ScriptResponse {
    gemini_answer(serde_json::json!({"functionCall": {"name": "lookup", "args": {"key": key}}}))
}

fn claude_answer(text: &str) -> ScriptResponse {
    sse(&[
        serde_json::json!({"type": "message_start", "message": {"id": "msg_1", "usage": {"input_tokens": 5, "output_tokens": 1}}}),
        serde_json::json!({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}}),
        serde_json::json!({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": text}}),
        serde_json::json!({"type": "content_block_stop", "index": 0}),
        serde_json::json!({"type": "message_delta", "delta": {"stop_reason": "end_turn"}, "usage": {"output_tokens": 3}}),
        serde_json::json!({"type": "message_stop"}),
    ])
}

fn send(bind: &BindIdentity, run: &str, model: ModelHandle, text: &str) -> RunRequest {
    RunRequest {
        account_route: None,
        route_decision_id: None,
        input_written_at_ms: None,
        directives: None,
        session_class: None,
        retention: None,
        retention_policy: None,
        title: None,
        on_restart: None,
        keep_warm: None,
        scope: None,
        send_id: None,
        request_identity_digest: None,
        project_id: None,
        principal: None,
        run_id: RunId(run.into()),
        session: bind.clone(),
        model,
        input: vec![Message::new(
            Role::User,
            vec![ContentBlock::Text { text: text.into() }],
        )],
        tools: vec![serde_json::from_value(serde_json::json!({
            "name": "lookup", "description": "looks a key up",
            "input_schema": {"type": "object", "properties": {"key": {"type": "string"}}},
        }))
        .unwrap()],
        policy_allowed: ["lookup".to_owned()].into_iter().collect(),
        tool_choice: ToolChoice::Auto,
        generation: GenerationConfig::default(),
        cache: None,
        stop_when: vec![StopCondition::StepCount { n: 8 }],
        submission_id: None,
        budget: None,
        context_limit: None,
        work_class: None,
        context_management: None,
        variant: None,
        reasoning_mode: None,
        service_tier: None,
        inherit_frozen_cache: false,
        structured_output: None,
        head_turn: false,
    }
}

/// A chat that called tools on Gemini goes on with Claude. Gemini sends no call ids, so broca
/// names each step's calls from `call_0` again, and the history holds one id several times.
/// Anthropic refuses a request that repeats a `tool_use` id anywhere in it ("`tool_use` ids must
/// be unique"), which no retry can get past, so each call needs an id of its own there, and its
/// result must name the same one.
#[ignore = "a chat with two Gemini tool steps sends Claude the same tool_use id twice, which it refuses"]
#[tokio::test]
async fn a_chat_that_moves_from_gemini_to_claude_sends_unique_tool_use_ids() {
    let root = broca_test_support::scratch_root().join("model-switch");
    let bind = BindIdentity::new(root.join("project"), "model-switch", "s1");
    let plane = StubToolPlane::new().with_tool("lookup", |_| {
        StubReply::Output(ToolOutput::Text {
            text: "found".into(),
        })
    });
    let (tx, mut rx) = mpsc::channel(512);
    let drain = tokio::spawn(async move { while rx.recv().await.is_some() {} });
    let mut session = crate::session_loop_rig::RigSession::new(&bind).await;

    let google = ScriptedServer::start(vec![
        gemini_call("alpha"),
        gemini_call("beta"),
        gemini_answer(serde_json::json!({"text": "Both are there."})),
    ])
    .await;
    let mut frozen = gemini_frozen_config("gemini-model");
    frozen.base_url = Some(google.url.clone());
    let gemini = LiveProvider::new(Gemini, frozen, AuthHandle::None);
    let model = ModelHandle::new("google", "gemini-model");
    let mut first = send(&bind, "run-1", model, "Look alpha and beta up.");
    let run = session.run(&mut first, &gemini, &plane, &tx).await;
    assert_eq!(run.steps, 3, "two tool steps and an answer");

    let anthropic = ScriptedServer::start(vec![claude_answer("Yes.")]).await;
    let mut frozen = frozen_config_for_family(WireFamilyId::AnthropicMessages, "claude-model");
    frozen.base_url = Some(anthropic.url.clone());
    let claude = LiveProvider::new(AnthropicMessages, frozen, AuthHandle::None);
    let model = ModelHandle::new("anthropic", "claude-model");
    let mut second = send(&bind, "run-2", model, "Are you sure?");
    session.run(&mut second, &claude, &plane, &tx).await;
    drop(tx);
    drain.await.unwrap();

    let sent = anthropic.request_bodies();
    let body: Value = serde_json::from_slice(&sent[0]).unwrap();
    let (mut calls, mut results) = (Vec::new(), Vec::new());
    for message in body["messages"].as_array().unwrap() {
        for block in message["content"].as_array().into_iter().flatten() {
            match block["type"].as_str() {
                Some("tool_use") => calls.push(block["id"].as_str().unwrap().to_owned()),
                Some("tool_result") => {
                    results.push(block["tool_use_id"].as_str().unwrap().to_owned());
                }
                _ => {}
            }
        }
    }
    assert_eq!(calls.len(), 2, "{body}");
    assert_eq!(calls, results, "each result names its call");
    assert_ne!(calls[0], calls[1], "the request repeats a tool_use id");
}
