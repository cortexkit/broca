//! Sessions across a tool change on every family, as the runs that state no `preserved_reasoning`
//! fact send them, and the helpers the tests of runs that state one share. A run without the
//! fact must send exactly the bytes it sent before the fact existed, so its requests are pinned.

use super::revision14::{route, signed, start};
use super::*;
use broca_protocol::content::EncryptedReasoningFormat;
use broca_provider::families::{
    gemini_frozen_config, openai_chat_frozen_config, openai_responses_chatgpt_frozen_config,
    openai_responses_frozen_config, AnthropicMessages, Gemini, OpenAiChat, OpenAiResponses,
    OpenAiResponsesChatgpt,
};
use broca_provider::wire::WireFamily;

pub(super) fn tools_before() -> Vec<Tool> {
    vec![tool("read", ExecutionMode::Sequential)]
}

/// The same tool with a refreshed description: a tool set change.
pub(super) fn tools_after() -> Vec<Tool> {
    let mut read = tool("read", ExecutionMode::Sequential);
    read.description = "read something, skipping binary content".into();
    vec![read]
}

/// A fresh run `run` on `source`'s session, offering `tools` and answered by `steps`, under the
/// route the caller's `ROUTE` scope names.
pub(super) async fn next(
    source: Option<Start>,
    run: &'static str,
    tools: Vec<Tool>,
    steps: Vec<Vec<NormalizedEvent>>,
) -> Source {
    let mut script = reader_scenario(steps);
    script.tools = tools;
    FRESH_RUN
        .scope(
            run,
            Box::pin(new_source(&script, source, script.steps.clone())),
        )
        .await
}

/// A Responses answer: an encrypted reasoning item, then a call to `read` or a text.
pub(super) fn encrypted(
    id: &str,
    format: EncryptedReasoningFormat,
    tool: bool,
) -> Vec<NormalizedEvent> {
    let reasoning = ContentBlock::RedactedReasoning {
        data: json!({"type": "reasoning", "id": format!("rs_{id}"), "encrypted_content": format!("cipher:{id}")})
            .to_string()
            .into(),
        provider_format: Some(format),
    };
    let (tail, finish) = if tool {
        (call(id, "read", json!({})), FinishReason::ToolCalls)
    } else {
        (ContentBlock::Text { text: id.into() }, FinishReason::Stop)
    };
    attempted(
        answer(id, vec![reasoning, tail], finish),
        vec![attempt(1, 200, "complete")],
    )
}

/// The Responses routes GPT-6.2 is served on, each with the renderer that sends its requests.
pub(super) fn responses_routes() -> [(
    ModelHandle,
    FrozenRenderConfig,
    &'static dyn WireFamily,
    EncryptedReasoningFormat,
); 2] {
    [
        (
            ModelHandle::new("openai", "gpt-6.2"),
            openai_responses_frozen_config("gpt-6.2"),
            &OpenAiResponses,
            EncryptedReasoningFormat::OpenAiResponses,
        ),
        (
            ModelHandle::new("chatgpt", "gpt-6.2"),
            openai_responses_chatgpt_frozen_config("gpt-6.2"),
            &OpenAiResponsesChatgpt,
            EncryptedReasoningFormat::OpenAiResponsesChatgpt,
        ),
    ]
}

pub(super) fn render(
    family: &dyn WireFamily,
    frozen: &FrozenRenderConfig,
    opts: &CallOptions,
) -> String {
    String::from_utf8(family.render(frozen, opts)).unwrap()
}

/// The cut each attempt of `run` recorded, in order.
pub(super) fn recorded_floor<'a>(source: &'a Source, run: &str) -> Vec<Option<&'a str>> {
    source
        .records
        .iter()
        .filter_map(|record| match record {
            Record::Attempt(attempt) if attempt.run_id == run => {
                Some(attempt.signed_floor.as_deref())
            }
            _ => None,
        })
        .collect()
}

/// A route's name, its model and frozen config, the renderer that sends its requests, and the
/// encrypted reasoning format its answers carry (`None` for signed thinking).
type NamedRoute = (
    &'static str,
    ModelHandle,
    FrozenRenderConfig,
    &'static dyn WireFamily,
    Option<EncryptedReasoningFormat>,
);

/// Every family's route as a run that states no fact freezes it, with the renderer that sends
/// its requests and the reasoning its answers carry.
fn omitted_fact_routes() -> Vec<NamedRoute> {
    let (opus, anthropic) = route("claude-opus-5-5", 4);
    let [(openai, responses, responses_family, responses_format), (chatgpt, codex, codex_family, codex_format)] =
        responses_routes();
    vec![
        ("anthropic", opus, anthropic, &AnthropicMessages, None),
        (
            "responses",
            openai,
            responses,
            responses_family,
            Some(responses_format),
        ),
        ("chatgpt", chatgpt, codex, codex_family, Some(codex_format)),
        (
            "chat",
            ModelHandle::new("moonshot", "k3.1-pro"),
            openai_chat_frozen_config("k3.1-pro"),
            &OpenAiChat,
            None,
        ),
        (
            "gemini",
            ModelHandle::new("google", "gemini-3-pro"),
            gemini_frozen_config("gemini-3-pro"),
            &Gemini,
            None,
        ),
    ]
}

/// A session on each family whose second run changes the tool set, under a config that states no
/// `preserved_reasoning` fact: every request's bytes, its floor and whether each attempt recorded a
/// cut are pinned as the build before the fact sent them.
#[tokio::test]
async fn an_omitted_fact_keeps_every_familys_bytes_across_a_tool_change() {
    for (name, model, config, family, format) in omitted_fact_routes() {
        assert!(serde_json::to_value(&config)
            .unwrap()
            .get("preserved_reasoning")
            .is_none());
        let step = |id: &str, tool: bool| match format {
            Some(format) => encrypted(id, format, tool),
            None => signed(id, tool),
        };
        ROUTE
            .scope(
                (model, config.clone()),
                Box::pin(async {
                    let first = next(None, "r1", tools_before(), vec![step("one", false)]).await;
                    let second = next(
                        Some(start(first)),
                        "r2",
                        tools_after(),
                        vec![step("two", true), step("done", false)],
                    )
                    .await;
                    let requests = &second.outcome.requests;
                    broca_test_support::pin!(format!("{name} request count"), requests.len());
                    for (index, request) in requests.iter().enumerate() {
                        broca_test_support::pin!(
                            format!("{name} request {index} floor"),
                            request.render_episodes.signed_floor
                        );
                        broca_test_support::pin!(
                            format!("{name} request {index} body"),
                            render(family, &config, request)
                        );
                    }
                    let recorded: Vec<bool> = recorded_floor(&second, "r2")
                        .iter()
                        .map(Option::is_some)
                        .collect();
                    broca_test_support::pin!(format!("{name} recorded cuts"), recorded);
                }),
            )
            .await;
    }
}
