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

fn claude_call(id: &str) -> ScriptResponse {
    sse(&[
        serde_json::json!({"type": "message_start", "message": {"id": "msg_0", "usage": {"input_tokens": 5, "output_tokens": 1}}}),
        serde_json::json!({"type": "content_block_start", "index": 0, "content_block": {"type": "tool_use", "id": id, "name": "lookup", "input": {}}}),
        serde_json::json!({"type": "content_block_delta", "index": 0, "delta": {"type": "input_json_delta", "partial_json": "{\"key\":\"gamma\"}"}}),
        serde_json::json!({"type": "content_block_stop", "index": 0}),
        serde_json::json!({"type": "message_delta", "delta": {"stop_reason": "tool_use"}, "usage": {"output_tokens": 3}}),
        serde_json::json!({"type": "message_stop"}),
    ])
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

pub(super) fn send(bind: &BindIdentity, run: &str, model: ModelHandle, text: &str) -> RunRequest {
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
        refuse_spend_limit: false,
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

/// A chat, kept between its runs, whose first run was on Gemini and called `lookup` in two steps.
struct Chat {
    session: crate::session_loop_rig::RigSession,
    bind: BindIdentity,
    plane: StubToolPlane,
    runs: usize,
}

impl Chat {
    async fn on_gemini(name: &str) -> Self {
        let root = broca_test_support::scratch_root().join("model-switch");
        let bind = BindIdentity::new(root.join("project"), "model-switch", name);
        let plane = StubToolPlane::new().with_tool("lookup", |_| {
            StubReply::Output(ToolOutput::Text {
                text: "found".into(),
            })
        });
        let mut chat = Self {
            session: crate::session_loop_rig::RigSession::new(&bind).await,
            bind,
            plane,
            runs: 0,
        };
        let google = ScriptedServer::start(vec![
            gemini_call("alpha"),
            gemini_call("beta"),
            gemini_answer(serde_json::json!({"text": "Both are there."})),
        ])
        .await;
        let mut frozen = gemini_frozen_config("gemini-model");
        frozen.base_url = Some(google.url.clone());
        let provider = LiveProvider::new(Gemini, frozen, AuthHandle::None);
        let steps = chat.run("google", &provider).await;
        assert_eq!(steps, 3, "two tool steps and an answer");
        chat
    }

    /// Sends the chat's next message to `provider` and returns how many steps its run took.
    async fn run<F: WireFamily + 'static>(
        &mut self,
        name: &str,
        provider: &LiveProvider<F>,
    ) -> u64 {
        self.runs += 1;
        let model = ModelHandle::new(name, "the-model");
        let mut send = send(
            &self.bind,
            &format!("run-{}", self.runs),
            model,
            "Look it up.",
        );
        let (tx, mut rx) = mpsc::channel(512);
        let drain = tokio::spawn(async move { while rx.recv().await.is_some() {} });
        let run = self
            .session
            .run(&mut send, provider, &self.plane, &tx)
            .await;
        drop(tx);
        drain.await.unwrap();
        run.steps
    }
}

/// A chat that called tools on Gemini goes on with Claude. Gemini sends no call ids, so broca
/// names each step's calls from `call_0` again, and the history holds one id several times.
/// Anthropic refuses a request that repeats a `tool_use` id anywhere in it ("`tool_use` ids must
/// be unique"), which no retry can get past, so each call needs an id of its own there, and its
/// result must name the same one. Later requests keep the ids of earlier ones.
#[tokio::test]
async fn a_chat_that_moves_from_gemini_to_claude_sends_unique_tool_use_ids() {
    let mut chat = Chat::on_gemini("claude").await;
    let anthropic = ScriptedServer::start(vec![
        claude_call("toolu_1"),
        claude_answer("It is there too."),
        claude_answer("Yes."),
    ])
    .await;
    for steps in [2, 1] {
        let mut frozen = frozen_config_for_family(WireFamilyId::AnthropicMessages, "claude-model");
        frozen.base_url = Some(anthropic.url.clone());
        let claude = LiveProvider::new(AnthropicMessages, frozen, AuthHandle::None);
        assert_eq!(chat.run("anthropic", &claude).await, steps);
    }

    let mut earlier: Vec<String> = Vec::new();
    for (request, expected) in anthropic.request_bodies().iter().zip([2, 3, 3]) {
        let body: Value = serde_json::from_slice(request).unwrap();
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
        assert_eq!(calls.len(), expected, "{body}");
        assert_eq!(calls, results, "each result names its call");
        assert_ne!(calls[0], calls[1], "the request repeats a tool_use id");
        assert_eq!(
            calls[..earlier.len()],
            earlier,
            "an id already sent changed"
        );
        earlier = calls;
    }
    assert_eq!(earlier[2], "toolu_1", "Claude's own ids are untouched");
}

/// OpenAI's two request formats get the stored ids as they are, a repeated one included. Each
/// result follows the call it answers, before the next call with that id.
#[tokio::test]
async fn openai_requests_after_gemini_keep_the_stored_call_ids() {
    let expected = [
        "call call_0",
        "result call_0",
        "call call_0",
        "result call_0",
    ];

    let mut chat = Chat::on_gemini("openai-chat").await;
    let server = ScriptedServer::start(vec![sse(&[serde_json::json!({
        "id": "c1", "choices": [{"index": 0, "delta": {"role": "assistant", "content": "Yes."}, "finish_reason": "stop"}],
        "usage": {"prompt_tokens": 5, "completion_tokens": 1}
    })])])
    .await;
    let mut frozen = openai_chat_frozen_config("chat-model");
    frozen.base_url = Some(server.url.clone());
    let provider = LiveProvider::new(OpenAiChat, frozen, AuthHandle::None);
    chat.run("openai", &provider).await;
    let body: Value = serde_json::from_slice(&server.request_bodies()[0]).unwrap();
    let mut sent = Vec::new();
    for message in body["messages"].as_array().unwrap() {
        for call in message["tool_calls"].as_array().into_iter().flatten() {
            sent.push(format!("call {}", call["id"].as_str().unwrap()));
        }
        if let Some(id) = message["tool_call_id"].as_str() {
            sent.push(format!("result {id}"));
        }
    }
    assert_eq!(sent, expected);

    let mut chat = Chat::on_gemini("openai-responses").await;
    let server = ScriptedServer::start(vec![sse(&[
        serde_json::json!({"type": "response.created", "response": {"id": "r1"}}),
        serde_json::json!({"type": "response.completed", "response": {
            "id": "r1", "status": "completed", "usage": {"input_tokens": 5, "output_tokens": 1},
            "output": [{"type": "message", "id": "m1", "role": "assistant", "status": "completed",
                "content": [{"type": "output_text", "text": "Yes.", "annotations": []}]}],
        }}),
    ])])
    .await;
    let mut frozen = openai_responses_frozen_config("responses-model");
    frozen.base_url = Some(server.url.clone());
    let provider = LiveProvider::new(OpenAiResponses, frozen, AuthHandle::None);
    chat.run("openai", &provider).await;
    let body: Value = serde_json::from_slice(&server.request_bodies()[0]).unwrap();
    let sent: Vec<String> = body["input"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|item| {
            let kind = match item["type"].as_str()? {
                "function_call" => "call",
                "function_call_output" => "result",
                _ => return None,
            };
            Some(format!("{kind} {}", item["call_id"].as_str().unwrap()))
        })
        .collect();
    assert_eq!(sent, expected);
}
