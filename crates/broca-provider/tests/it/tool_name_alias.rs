use broca_protocol::{
    content::{ContentBlock, Message, Role, ToolCall},
    request::{CallOptions, Tool, ToolChoice},
    ToolCallId,
};
use broca_provider::{
    families::{
        anthropic_frozen_config, bedrock_frozen_config, gemini_frozen_config,
        openai_chat_frozen_config, openai_responses_frozen_config, AnthropicMessages,
        BedrockConverse, Gemini, OpenAiChat, OpenAiResponses,
    },
    tool_name_alias::{normalize, ToolNameMap},
    wire::WireFamily,
};
use serde_json::{json, Value};

const CANONICAL: &str = "mcp.server/list-files";

fn options() -> CallOptions {
    let mut options = CallOptions::new(vec![Message {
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
            tool_call_id: ToolCallId("call-1".into()),
            tool_name: CANONICAL.into(),
            input: json!({}).into(),
        })],
    }]);
    options.tools = vec![Tool {
        name: CANONICAL.into(),
        description: "List files".into(),
        input_schema: json!({"type": "object"}).into(),
        module: None,
        execution_mode: Default::default(),
        reply: None,
    }]
    .into();
    options.tool_choice = ToolChoice::Auto.into();
    options
}

fn body<F: WireFamily>(family: F, frozen: broca_provider::wire::FrozenRenderConfig) -> Value {
    serde_json::from_slice(&family.render(&frozen, &options())).expect("rendered JSON")
}

fn assert_alias(value: &Value, path: &[&str], alias: &str) {
    let mut current = value;
    for segment in path {
        current = if let Ok(index) = segment.parse::<usize>() {
            &current[index]
        } else {
            &current[*segment]
        };
    }
    assert_eq!(current, alias, "path {path:?}");
}

#[test]
fn invalid_name_is_sanitized_in_each_wire_family() {
    let alias = normalize(CANONICAL);
    assert_ne!(alias, CANONICAL);
    assert!(alias.len() <= 64);

    let anthropic = body(
        AnthropicMessages,
        anthropic_frozen_config("claude-sonnet-4-5"),
    );
    assert_alias(&anthropic, &["tools", "0", "name"], &alias);
    assert_alias(
        &anthropic,
        &["messages", "0", "content", "0", "name"],
        &alias,
    );

    let openai_chat = body(OpenAiChat, openai_chat_frozen_config("gpt-4o"));
    assert_alias(&openai_chat, &["tools", "0", "function", "name"], &alias);
    assert_alias(
        &openai_chat,
        &["messages", "0", "tool_calls", "0", "function", "name"],
        &alias,
    );

    let openai_responses = body(OpenAiResponses, openai_responses_frozen_config("gpt-4o"));
    assert_alias(&openai_responses, &["tools", "0", "name"], &alias);
    assert_alias(&openai_responses, &["input", "0", "name"], &alias);

    let gemini = body(Gemini, gemini_frozen_config("gemini-2.5-flash"));
    assert_alias(
        &gemini,
        &["tools", "0", "functionDeclarations", "0", "name"],
        &alias,
    );
    assert_alias(
        &gemini,
        &["contents", "0", "parts", "0", "functionCall", "name"],
        &alias,
    );

    let bedrock = body(BedrockConverse, bedrock_frozen_config("claude-3-5"));
    assert_alias(
        &bedrock,
        &["toolConfig", "tools", "0", "toolSpec", "name"],
        &alias,
    );
    assert_alias(
        &bedrock,
        &["messages", "0", "content", "0", "toolUse", "name"],
        &alias,
    );
}

#[test]
fn canonical_name_map_restores_a_model_echo_before_dispatch() {
    let map = ToolNameMap::from_names([CANONICAL]);
    let wire = map.wire_name(CANONICAL);
    assert_eq!(map.canonical_name(wire), CANONICAL);
}

#[test]
fn a_tool_name_gemini_cant_take_first_gets_a_letter_first_alias_there_only() {
    // Gemini's function names start with a letter or an underscore. A declared tool named
    // `7day` renders unchanged where any first character is taken, and under an alias that
    // starts with `_` in Gemini, in both its declaration and its history call; the alias maps
    // back to the tool's own name.
    use broca_provider::tool_name_alias::{normalize_in, NameGrammar};
    let mut opts = options();
    std::sync::Arc::make_mut(&mut opts.tools)[0].name = "7day".into();
    let ContentBlock::ToolCall(call) = &mut opts.prompt[0].content[0] else {
        unreachable!()
    };
    call.tool_name = "7day".into();
    let render = |family: &dyn Fn() -> Vec<u8>| -> Value {
        serde_json::from_slice(&family()).expect("rendered JSON")
    };
    let responses =
        render(&|| OpenAiResponses.render(&openai_responses_frozen_config("gpt-4o"), &opts));
    assert_alias(&responses, &["tools", "0", "name"], "7day");

    let alias = normalize_in("7day", NameGrammar::LetterFirst);
    assert!(alias.starts_with('_'), "{alias}");
    let gemini = render(&|| Gemini.render(&gemini_frozen_config("gemini-2.5-flash"), &opts));
    assert_alias(
        &gemini,
        &["tools", "0", "functionDeclarations", "0", "name"],
        &alias,
    );
    assert_alias(
        &gemini,
        &["contents", "0", "parts", "0", "functionCall", "name"],
        &alias,
    );
    // The transport restores echoed names from the same map the renderer used.
    let map = broca_provider::tool_name_alias::map_for(
        &gemini_frozen_config("gemini-2.5-flash"),
        &opts.tools,
        &opts.prompt,
    );
    assert_eq!(map.canonical_name(&alias), "7day");
}
