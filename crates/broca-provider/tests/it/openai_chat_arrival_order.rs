use crate::{openai_chat_golden, render_golden_support::render_without_bundle};
use broca_protocol::{
    content::{ContentBlock, EncryptedReasoningFormat, Message, Role, ToolOutput, ToolResult},
    request::{CallOptions, ModelHandle},
    tags::{number_message, render_tags_into, tag_mark, ComputedRules, TagRendering},
    DisplayEvent, NormalizedEvent, ProviderControl, StepId, ToolCallId,
};
use broca_provider::{
    conformance::normalize_recorded,
    families::{
        openai_chat_frozen_config, openai_chat_renderer_version, openai_responses_frozen_config,
        OpenAiChat, OpenAiResponses,
    },
    policy::{
        ReasoningEchoFormat, ReasoningEchoPolicy, ReasoningEchoTurns, TokenLimitField, UsagePolicy,
    },
    wire::{FrozenRenderConfig, WireFamily},
};
use serde_json::{json, Value};

mod whole_blocks;

const REASONING: [&str; 2] = ["Think ", "twice."];
const TEXT: [&str; 2] = ["Look ", "here."];
const TOOL_IDS: [&str; 2] = ["call_z", "call_a"];
const TIME_ZONES: [&str; 2] = ["Europe/Madrid", "Europe/Rome"];

fn detail(index: usize) -> Value {
    let data = ["opaque+", "opaque/"][index];
    json!({"index": index, "type": "reasoning.encrypted", "data": data})
}

#[derive(Clone, Copy, Debug)]
enum ReplyMode {
    Plain,
    RouterScalar,
    RouterDetails,
}

impl ReplyMode {
    fn for_profile(frozen: &FrozenRenderConfig) -> &'static [Self] {
        if frozen
            .reasoning_echo
            .is_some_and(|p| p.format == ReasoningEchoFormat::OpenRouterDetails)
        {
            &[Self::RouterScalar, Self::RouterDetails]
        } else {
            &[Self::Plain]
        }
    }

    fn reasoning_delta(self, index: usize) -> Value {
        match self {
            Self::Plain => json!({"reasoning_content": REASONING[index]}),
            Self::RouterScalar => json!({"reasoning": REASONING[index]}),
            Self::RouterDetails => {
                json!({"reasoning": REASONING[index], "reasoning_details": [detail(index)]})
            }
        }
    }

    fn block(self, index: usize) -> ContentBlock {
        match self {
            Self::Plain => reasoning(REASONING[index], None),
            Self::RouterScalar | Self::RouterDetails => {
                let details: Vec<_> = matches!(self, Self::RouterDetails)
                    .then(|| detail(index))
                    .into_iter()
                    .collect();
                ContentBlock::RedactedReasoning {
                    data: json!({"reasoning": REASONING[index], "reasoning_details": details})
                        .to_string()
                        .into(),
                    provider_format: Some(EncryptedReasoningFormat::OpenRouter),
                }
            }
        }
    }
}

fn reasoning(text: &str, signature: Option<&str>) -> ContentBlock {
    ContentBlock::Reasoning {
        text: text.into(),
        signature: signature.map(Into::into),
    }
}

fn text(text: &str) -> ContentBlock {
    ContentBlock::Text { text: text.into() }
}

fn tool_delta(index: usize) -> Value {
    json!({"tool_calls": [{
        "index": 1 - index, "id": TOOL_IDS[index],
        "function": {"name": "get_time", "arguments": json!({"timezone": TIME_ZONES[index]}).to_string()}
    }]})
}

fn record(delta: Value) -> String {
    format!(
        "data: {}\n\n",
        json!({"id": "reply", "choices": [{"index": 0, "delta": delta}]})
    )
}

fn tool_first_reply(mode: ReplyMode) -> String {
    let mut stream = [
        tool_delta(0),
        json!({"content": TEXT[0]}),
        mode.reasoning_delta(0),
        json!({"content": TEXT[1]}),
        tool_delta(1),
        mode.reasoning_delta(1),
    ]
    .into_iter()
    .map(record)
    .collect::<String>();
    stream.push_str("data: [DONE]\n\n");
    stream
}

fn stored_reply(frozen: &FrozenRenderConfig, stream: &str) -> Vec<ContentBlock> {
    let mut normalizer = OpenAiChat.normalizer(frozen, StepId(1));
    for chunk in stream.as_bytes().chunks(17) {
        normalizer
            .push(chunk)
            .expect("Chat SSE fragment normalizes");
    }
    normalizer
        .finish()
        .expect("Chat reply finishes")
        .into_iter()
        .find_map(|event| match event {
            NormalizedEvent::Control(ProviderControl::AssistantMessage { message }) => {
                Some(message.content)
            }
            _ => None,
        })
        .expect("Chat reply assembles a durable assistant message")
}

fn first_seen_blocks(grouped: &[ContentBlock]) -> Vec<ContentBlock> {
    [2, 1, 0, 3].map(|i| grouped[i].clone()).into()
}

fn interleaved_blocks(grouped: &[ContentBlock], mode: ReplyMode) -> Vec<ContentBlock> {
    vec![
        grouped[2].clone(),
        text(TEXT[0]),
        mode.block(0),
        text(TEXT[1]),
        grouped[3].clone(),
        mode.block(1),
    ]
}

fn request(blocks: Vec<ContentBlock>, route: &str) -> CallOptions {
    let mut opts = openai_chat_golden::fixed_request();
    let (provider, model) = route.split_once('/').unwrap();
    let origin = ModelHandle::new(provider, model);
    opts.target_model = Some(origin.clone());
    opts.prompt.truncate(2);
    opts.prompt.push(Message::assistant_from(blocks, origin));
    for (index, id) in TOOL_IDS.into_iter().enumerate() {
        opts.prompt.push(Message::new(
            Role::Tool,
            vec![ContentBlock::ToolResult(ToolResult {
                tool_call_id: ToolCallId(id.into()),
                output: ToolOutput::Text {
                    text: format!("result {index}").into(),
                },
                cut: None,
                provider_error_code: None,
                refused: false,
                is_error: false,
            })],
        ));
    }
    opts.prompt
        .push(Message::new(Role::User, vec![text("Next?")]));
    opts
}

fn chat_profiles() -> impl Iterator<Item = (&'static str, FrozenRenderConfig)> {
    use ReasoningEchoPolicy as Echo;

    // The catalog's Chat families share a renderer; use one route for each distinct set of
    // Chat-specific switches, plus the legacy reasoning_content_required flag and a
    // frozen tool-only echo policy.
    [
        "cerebras/gpt-oss-120b",
        "openai/gpt-4o",
        "xai/grok-4",
        "ollama-cloud/gpt-oss:120b",
        "deepseek/deepseek-v4-pro",
        "moonshotai/kimi-k3",
        "openrouter/deepseek/deepseek-v4-pro",
        "opencode-go/kimi-k2.7-code",
        "opencode-go/qwen3.6-plus",
        "opencode-go/deepseek-v4-pro",
        "opencode-go/kimi-k2.6",
        "legacy/deepseek-scalar-flag",
        "legacy/tool-turn-only-echo",
    ]
    .into_iter()
    .map(|route| {
        let (provider, model) = route.split_once('/').unwrap();
        let mut frozen = openai_chat_frozen_config(model);
        match provider {
            "openai" => frozen.token_limit_field = TokenLimitField::MaxCompletionTokens,
            "xai" => frozen.usage = UsagePolicy::OpenAiUsageReasoningSeparate,
            "ollama-cloud" => frozen.tool_call_content_empty_string = true,
            "deepseek" => frozen.reasoning_echo = Some(Echo::DEEPSEEK),
            "moonshotai" => {
                frozen.reasoning_echo = Some(Echo::KIMI);
                frozen.moonshot_schema_types = true;
                frozen.renderer_version = openai_chat_renderer_version(true);
            }
            "openrouter" => frozen.reasoning_echo = Some(Echo::OPENROUTER),
            "opencode-go" => {
                frozen.opencode_go_session_id = Some("session".into());
                frozen.opencode_go_reasoning_signature = true;
                frozen.opencode_go_qwen_thinking = model.starts_with("qwen");
                frozen.opencode_go_deepseek_thinking =
                    model.starts_with("deepseek") || model == "kimi-k2.6";
                frozen.opencode_go_long_cache_retention_unsupported = model == "kimi-k2.6";
                if model.starts_with("deepseek") {
                    frozen.reasoning_echo = Some(Echo::DEEPSEEK);
                }
            }
            "legacy" if model == "deepseek-scalar-flag" => frozen.reasoning_content_required = true,
            "legacy" => {
                frozen.reasoning_echo = Some(Echo {
                    turns: ReasoningEchoTurns::ToolCalls,
                    ..Echo::DEEPSEEK
                });
            }
            _ => {}
        }
        (route, frozen)
    })
}

fn assert_same_bytes(
    frozen: &FrozenRenderConfig,
    route: &str,
    case: &str,
    today: &CallOptions,
    arrival: &CallOptions,
) -> Value {
    assert_ne!(
        today.prompt, arrival.prompt,
        "{route}: {case} must change storage"
    );
    let before = render_without_bundle(&OpenAiChat, frozen, today);
    let after = render_without_bundle(&OpenAiChat, frozen, arrival);
    assert!(
        before == after,
        "{route}: {case} changed Chat request bytes\nbefore: {}\nafter: {}",
        String::from_utf8_lossy(&before),
        String::from_utf8_lossy(&after),
    );
    serde_json::from_slice(&before).unwrap()
}

#[test]
fn openai_chat_tool_first_interleave_renders_the_same_bytes() {
    for (route, frozen) in chat_profiles() {
        for &mode in ReplyMode::for_profile(&frozen) {
            let stream = tool_first_reply(mode);
            let grouped = stored_reply(&frozen, &stream);
            assert!(
                matches!(
                    grouped.as_slice(),
                    [ContentBlock::Reasoning { .. } | ContentBlock::RedactedReasoning { .. },
                     ContentBlock::Text { text }, ContentBlock::ToolCall(first), ContentBlock::ToolCall(second)]
                    if text == "Look here." && first.tool_call_id.0 == TOOL_IDS[0]
                        && second.tool_call_id.0 == TOOL_IDS[1]
                ),
                "{route}: legacy assembly must be reasoning, text, then calls in discovery order"
            );
            let today = request(grouped.clone(), route);
            let first_seen = request(first_seen_blocks(&grouped), route);
            assert_same_bytes(
                &frozen,
                route,
                "whole blocks in first-seen order",
                &today,
                &first_seen,
            );
            let pieces = request(interleaved_blocks(&grouped, mode), route);
            let body = assert_same_bytes(
                &frozen,
                route,
                "tool/text/reasoning/text/tool/reasoning",
                &today,
                &pieces,
            );
            let assistant = &body["messages"][2];
            assert_eq!(assistant["content"], "Look here.", "{route}");
            for (i, id) in TOOL_IDS.into_iter().enumerate() {
                let call = &assistant["tool_calls"][i];
                assert_eq!(call["id"], id, "{route}");
                assert_eq!(
                    call["function"]["arguments"],
                    json!({"timezone": TIME_ZONES[i]}).to_string(),
                    "{route}"
                );
                assert_eq!(body["messages"][i + 3]["tool_call_id"], id, "{route}");
            }
            match mode {
                ReplyMode::RouterDetails => assert_eq!(
                    assistant["reasoning_details"],
                    json!([detail(0), detail(1)]),
                    "{route}"
                ),
                ReplyMode::RouterScalar => {
                    assert_eq!(assistant["reasoning"], "Think twice.", "{route}")
                }
                ReplyMode::Plain
                    if frozen.reasoning_echo.is_some() || frozen.reasoning_content_required =>
                {
                    assert_eq!(assistant["reasoning_content"], "Think twice.", "{route}");
                }
                ReplyMode::Plain => {
                    assert!(assistant.get("reasoning_content").is_none(), "{route}")
                }
            }
        }
    }
}

#[test]
fn openai_chat_text_first_and_tool_only_render_the_same_bytes() {
    for (route, mut frozen) in chat_profiles() {
        let thought = reasoning("Plan ", Some("reasoning"));
        let unsigned = reasoning("again", None);
        let grouped = stored_reply(
            &frozen,
            &tool_first_reply(ReplyMode::for_profile(&frozen)[0]),
        );
        let mut tool_only = request(
            vec![thought.clone(), grouped[2].clone(), grouped[3].clone()],
            route,
        );
        let mut tool_first = tool_only.clone();
        tool_first.prompt[2].content.swap(0, 1);
        let body = assert_same_bytes(
            &frozen,
            route,
            "tools with no text",
            &tool_only,
            &tool_first,
        );
        let expected = if frozen.tool_call_content_empty_string {
            json!("")
        } else {
            Value::Null
        };
        assert_eq!(body["messages"][2]["content"], expected, "{route}");

        // Go can echo the "reasoning" signature carried by imported history. Chat's own
        // normalizer never adds it, and Chat does not strip it from history before a prefix change.
        frozen.preserved_reasoning = Some(true);
        std::sync::Arc::make_mut(&mut tool_only.render_episodes).signed_floor = Some(3);
        assert!(!frozen.drops_reasoning_before_change(), "{route}");
        let mut text_only = tool_only;
        text_only.prompt.truncate(3);
        text_only
            .prompt
            .push(Message::new(Role::User, vec![text("Next?")]));
        text_only.prompt[2].content = vec![
            thought.clone(),
            unsigned.clone(),
            text(TEXT[0]),
            text(TEXT[1]),
        ];
        let mut text_first = text_only.clone();
        text_first.prompt[2].content = vec![text(TEXT[0]), thought, text(TEXT[1]), unsigned];
        let body = assert_same_bytes(
            &frozen,
            route,
            "text/reasoning/text/reasoning without tools",
            &text_only,
            &text_first,
        );
        let assistant = &body["messages"][2];
        assert_eq!(assistant["content"], "Look here.", "{route}");
        if frozen.reasoning_content_required
            || frozen.reasoning_echo == Some(ReasoningEchoPolicy::DEEPSEEK)
        {
            assert_eq!(assistant["reasoning_content"], "Plan again", "{route}");
        } else if frozen.opencode_go_reasoning_signature {
            assert_eq!(assistant["reasoning_content"], "Plan ", "{route}");
        } else {
            assert!(assistant.get("reasoning_content").is_none(), "{route}");
        }
    }
}

#[test]
fn openai_chat_stream_displays_tool_then_text_before_late_reasoning() {
    let stream = tool_first_reply(ReplyMode::Plain);
    let events = normalize_recorded(
        &OpenAiChat,
        &openai_chat_frozen_config("gpt-4o"),
        StepId(1),
        stream.as_bytes(),
        17,
    )
    .unwrap();
    let positions = [
        events.iter().position(|event| {
            matches!(
                event,
                NormalizedEvent::Display(DisplayEvent::ToolInputDelta { .. })
            )
        }),
        events.iter().position(|event| {
            matches!(
                event,
                NormalizedEvent::Display(DisplayEvent::TextDelta { .. })
            )
        }),
        events.iter().position(|event| {
            matches!(
                event,
                NormalizedEvent::Display(DisplayEvent::ReasoningDelta { .. })
            )
        }),
    ]
    .map(Option::unwrap);
    assert!(positions[0] < positions[1] && positions[1] < positions[2]);
    assert!(events.contains(&NormalizedEvent::Display(DisplayEvent::DisplayReset)));
}

#[test]
fn openai_chat_tool_first_changes_bytes_after_switch_to_openai_responses() {
    let route = "cerebras/gpt-oss-120b";
    let chat = openai_chat_frozen_config("gpt-oss-120b");
    let grouped = stored_reply(&chat, &tool_first_reply(ReplyMode::Plain));
    let mut today = request(grouped.clone(), route);
    let mut arrival = request(first_seen_blocks(&grouped), route);
    let target = ModelHandle::new("openai", "gpt-5.3-codex");
    today.target_model = Some(target.clone());
    arrival.target_model = Some(target);
    let responses = openai_responses_frozen_config("gpt-5.3-codex");
    let before = OpenAiResponses.render(&responses, &today);
    let after = OpenAiResponses.render(&responses, &arrival);
    assert_ne!(
        before, after,
        "Responses exposes Chat's stored text/tool order"
    );
    let items = |bytes: &[u8]| {
        let body: Value = serde_json::from_slice(bytes).unwrap();
        body["input"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|item| match item["type"].as_str() {
                Some("function_call") => Some(item["call_id"].as_str().unwrap().to_owned()),
                Some("message") if item["role"] == "assistant" => Some("assistant text".into()),
                _ => None,
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(items(&before), ["assistant text", TOOL_IDS[0], TOOL_IDS[1]]);
    assert_eq!(items(&after), [TOOL_IDS[0], "assistant text", TOOL_IDS[1]]);
}

#[test]
fn openai_chat_split_text_changes_computed_tag_replay_bytes() {
    let route = "deepseek/deepseek-v4-pro";
    let mut frozen = openai_chat_frozen_config("deepseek-v4-pro");
    frozen.reasoning_echo = Some(ReasoningEchoPolicy::DEEPSEEK);
    let grouped = stored_reply(&frozen, &tool_first_reply(ReplyMode::Plain));

    let numbered = |blocks| {
        let mut opts = request(blocks, route);
        let mut high = 0;
        let rules = ComputedRules {
            render: true,
            clean: true,
        };
        for message in &mut opts.prompt[1..] {
            number_message(message, rules, &mut high).unwrap();
        }
        render_tags_into(
            &mut opts.prompt,
            TagRendering::for_family(Some("openai_chat")),
        );
        opts
    };
    let today = numbered(grouped.clone());
    let arrival = numbered(first_seen_blocks(&grouped));
    let baseline = assert_same_bytes(
        &frozen,
        route,
        "whole blocks with computed tags",
        &today,
        &arrival,
    );

    let split = numbered(interleaved_blocks(&grouped, ReplyMode::Plain));
    let bytes = OpenAiChat.render(&frozen, &split);
    assert_ne!(OpenAiChat.render(&frozen, &today), bytes);
    let after: Value = serde_json::from_slice(&bytes).unwrap();
    let messages = &baseline["messages"];
    assert_eq!(
        messages[2]["content"],
        format!("{} Look here.", tag_mark(2))
    );
    assert_eq!(messages[3]["content"], format!("{} result 0", tag_mark(3)));
    let messages = &after["messages"];
    assert_eq!(
        messages[2]["content"],
        format!("{} Look{} here.", tag_mark(2), tag_mark(3))
    );
    assert_eq!(messages[3]["content"], format!("{} result 0", tag_mark(4)));
}
