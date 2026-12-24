//! Golden-byte test for the OpenAI-Responses render.

use crate::render_golden_support;

use broca_protocol::{
    content::{ContentBlock, Message, Role, ToolCall, ToolOutput, ToolResult},
    request::{CallOptions, Tool, ToolChoice},
    ToolCallId,
};
use broca_provider::families::{
    openai_responses_frozen_config, OpenAiResponses, OPENAI_RESPONSES_RENDERER_VERSION,
};
use broca_provider::policy::ReasoningPolicy;
use broca_provider::wire::{CacheClass, CachePolicy, WireFamily};
use serde_json::json;

pub(crate) fn fixed_request() -> CallOptions {
    let mut opts = CallOptions::new(vec![
        Message {
            turn_system: false,
            tool_addition: None,
            cache_prefix_blocks: None,
            origin: None,
            ordinal: None,
            tags: Default::default(),
            role: Role::System,
            content: vec![ContentBlock::Text {
                text: "Be concise.".into(),
            }],
        },
        Message {
            turn_system: false,
            tool_addition: None,
            cache_prefix_blocks: None,
            origin: None,
            ordinal: None,
            tags: Default::default(),
            role: Role::User,
            content: vec![ContentBlock::Text {
                text: "What time is it in Madrid?".into(),
            }],
        },
        Message {
            turn_system: false,
            tool_addition: None,
            cache_prefix_blocks: None,
            origin: None,
            ordinal: None,
            tags: Default::default(),
            role: Role::Assistant,
            content: vec![ContentBlock::ToolCall(ToolCall {
                thought_signature: None,
                provider_state: None,
                tool_call_id: ToolCallId("call_01".into()),
                tool_name: "get_time".into(),
                input: json!({"timezone": "Europe/Madrid"}).into(),
            })],
        },
        Message {
            turn_system: false,
            tool_addition: None,
            cache_prefix_blocks: None,
            origin: None,
            ordinal: None,
            tags: Default::default(),
            role: Role::Tool,
            content: vec![ContentBlock::ToolResult(ToolResult {
                tool_call_id: ToolCallId("call_01".into()),
                output: ToolOutput::Text {
                    text: "14:32".into(),
                },
                cut: None,
                provider_error_code: None,
                refused: false,
                is_error: false,
            })],
        },
    ]);
    opts.tools = vec![
        Tool {
            name: "get_time".into(),
            description: "Get the current time in an IANA timezone.".into(),
            input_schema: json!({
                "type": "object",
                "properties": { "timezone": { "type": "string" } },
                "required": ["timezone"]
            })
            .into(),
            module: None,
            execution_mode: Default::default(),
            reply: None,
        },
        Tool {
            name: "get_weather".into(),
            description: "Get the weather for a city.".into(),
            input_schema: json!({
                "type": "object",
                "properties": { "city": { "type": "string" } }
            })
            .into(),
            module: None,
            execution_mode: Default::default(),
            reply: None,
        },
    ]
    .into();
    opts.tool_choice = ToolChoice::Auto.into();
    opts
}

pub(crate) const GOLDEN: &str = include_str!("../fixtures/openai_responses_render_golden.json");
pub(crate) const GOLDEN_VERSION: &str =
    include_str!("../fixtures/openai_responses_render_golden.json.version");

/// The frozen config the golden bytes are rendered with.
pub(crate) fn golden_frozen() -> broca_provider::wire::FrozenRenderConfig {
    let mut frozen = openai_responses_frozen_config("o3");
    frozen.reasoning = ReasoningPolicy::OpenAiResponsesReasoning {
        effort: "medium".into(),
        summary: None,
    };
    frozen
}

#[test]
fn openai_responses_render_matches_golden() {
    let frozen = golden_frozen();
    let bytes =
        render_golden_support::render_without_bundle(&OpenAiResponses, &frozen, &fixed_request());
    let rendered = String::from_utf8(bytes).expect("rendered bytes are UTF-8");

    if render_golden_support::update_if_requested(
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/openai_responses_render_golden.json"
        ),
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/openai_responses_render_golden.json.version"
        ),
        rendered.as_bytes(),
        GOLDEN.as_bytes(),
        GOLDEN_VERSION,
        OPENAI_RESPONSES_RENDERER_VERSION,
        "OpenAI-Responses",
    ) {
        return;
    }

    render_golden_support::assert_matches_or_requires_bump(
        rendered.as_bytes(),
        GOLDEN.as_bytes(),
        GOLDEN_VERSION,
        OPENAI_RESPONSES_RENDERER_VERSION,
        "OpenAI-Responses",
    );
}

fn hints_policy() -> CachePolicy {
    CachePolicy {
        version: 1,
        class: CacheClass::Hints {
            cache_key: "responses-session".into(),
            retention: Some("in-memory".into()),
        },
    }
}

const HINTS_GOLDEN: &str =
    include_str!("../fixtures/openai_responses_cache_hints_render_golden.json");
const HINTS_GOLDEN_VERSION: &str =
    include_str!("../fixtures/openai_responses_cache_hints_render_golden.json.version");
const CALLER_SCOPE_GOLDEN: &str =
    include_str!("../fixtures/openai_responses_caller_cache_scope_render_golden.json");
const CALLER_SCOPE_GOLDEN_VERSION: &str =
    include_str!("../fixtures/openai_responses_caller_cache_scope_render_golden.json.version");

fn assert_golden(rendered: String, golden: &str, version: &str, golden_path: &str, name: &str) {
    let version_path = format!("{golden_path}.version");
    if render_golden_support::update_if_requested(
        golden_path,
        &version_path,
        rendered.as_bytes(),
        golden.as_bytes(),
        version,
        OPENAI_RESPONSES_RENDERER_VERSION,
        name,
    ) {
        return;
    }

    render_golden_support::assert_matches_or_requires_bump(
        rendered.as_bytes(),
        golden.as_bytes(),
        version,
        OPENAI_RESPONSES_RENDERER_VERSION,
        name,
    );
}

#[test]
fn openai_responses_cache_hints_render_matches_golden() {
    let mut frozen = openai_responses_frozen_config("gpt-4.1");
    frozen.cache = Some(hints_policy());
    assert_golden(
        String::from_utf8(OpenAiResponses.render(&frozen, &fixed_request())).unwrap(),
        HINTS_GOLDEN,
        HINTS_GOLDEN_VERSION,
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/openai_responses_cache_hints_render_golden.json"
        ),
        "OpenAI-Responses cache hints",
    );
}

#[test]
fn openai_responses_caller_cache_scope_render_matches_golden() {
    let mut frozen = openai_responses_frozen_config("gpt-4.1");
    frozen.prompt_cache_key = Some("alfonso-classify-v1".into());
    assert_golden(
        String::from_utf8(OpenAiResponses.render(&frozen, &fixed_request())).unwrap(),
        CALLER_SCOPE_GOLDEN,
        CALLER_SCOPE_GOLDEN_VERSION,
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/openai_responses_caller_cache_scope_render_golden.json"
        ),
        "OpenAI-Responses caller cache scope",
    );
}

#[test]
fn caller_cache_scope_overrides_hints_key_but_keeps_retention() {
    let mut frozen = openai_responses_frozen_config("gpt-4.1");
    frozen.cache = Some(hints_policy());
    frozen.prompt_cache_key = Some("alfonso-classify-v1".into());
    let body: serde_json::Value =
        serde_json::from_slice(&OpenAiResponses.render(&frozen, &fixed_request())).unwrap();
    assert_eq!(body["prompt_cache_key"], json!("alfonso-classify-v1"));
    assert_eq!(body["prompt_cache_retention"], json!("in_memory"));
}

/// A frozen 24h retention renders as `prompt_cache_retention: "24h"` and changes nothing else:
/// the bytes are the in-memory golden with only the retention value swapped. A request that
/// names the 24h lifetime explicitly freezes this same policy, so it renders these same bytes.
#[test]
fn openai_responses_24h_retention_renders_verbatim() {
    let mut frozen = openai_responses_frozen_config("gpt-4.1");
    frozen.cache = Some(CachePolicy {
        version: 1,
        class: CacheClass::Hints {
            cache_key: "responses-session".into(),
            retention: Some("24h".into()),
        },
    });
    let rendered = String::from_utf8(OpenAiResponses.render(&frozen, &fixed_request())).unwrap();
    let expected = HINTS_GOLDEN.replace(
        r#""prompt_cache_retention":"in_memory""#,
        r#""prompt_cache_retention":"24h""#,
    );
    assert_ne!(
        expected, HINTS_GOLDEN,
        "the golden must carry a retention to swap"
    );
    assert_eq!(rendered, expected.trim_end_matches('\n'));
}

/// A tool's `reply` deadline is dispatch metadata that never reaches a provider: the golden
/// request with a deadline declared on every tool renders exactly the golden bytes.
#[test]
fn a_tool_reply_deadline_never_reaches_the_openai_responses_request() {
    let frozen = golden_frozen();
    let mut with_reply = fixed_request();
    with_reply.tools = std::sync::Arc::new(
        with_reply
            .tools
            .iter()
            .cloned()
            .map(|tool| Tool {
                reply: Some(broca_protocol::ToolReply { max_ms: 1_800_000 }),
                ..tool
            })
            .collect(),
    );
    assert!(with_reply.tools.iter().all(|tool| tool.reply.is_some()));
    let rendered = OpenAiResponses.render(&frozen, &with_reply);
    assert_eq!(
        rendered,
        OpenAiResponses.render(&frozen, &fixed_request()),
        "a declared reply deadline changed the rendered OpenAI Responses request"
    );
    assert_eq!(String::from_utf8(rendered).unwrap(), GOLDEN);
}
