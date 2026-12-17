//! Tool schemas on xAI routes. xAI constrains a function tool's arguments to its parameter
//! schema even when the tool is sent with `strict: false`, and it reads `pattern` as a match of
//! the whole string: grok filled every field patterned `"\\S"` with the single letter `F`. A
//! config frozen for an xAI route therefore carries `drop_tool_schema_patterns`, and the OpenAI
//! Responses and OpenAI Chat renders send tool schemas without the keyword. Every other route,
//! and an xAI run frozen before the flag existed, renders exactly the bytes it did.

use std::sync::Arc;

use broca_protocol::content::{ContentBlock, Message, Role};
use broca_protocol::request::{CallOptions, Tool};
use broca_protocol::structured_output::{Mode, StructuredOutput};
use broca_provider::families::{
    anthropic_frozen_config, bedrock_frozen_config, openai_chat_frozen_config,
    openai_responses_frozen_config, AnthropicMessages, BedrockConverse, OpenAiChat,
    OpenAiResponses,
};
use broca_provider::spec::CapabilityFlag;
use broca_provider::wire::{FrozenRenderConfig, WireFamily};
use serde_json::{json, Value};

/// A tool whose schema has `pattern` at the root of a property, inside array items, inside
/// `additionalProperties`, in a nested object, in an `anyOf` branch and in `$defs`, and one
/// property that is itself NAMED `pattern`.
fn declared_schema() -> Value {
    json!({
        "type": "object",
        "properties": {
            "pattern": {"type": "string", "description": "regex to search", "pattern": "\\S"},
            "path": {"type": "string", "pattern": "^/"},
            "plain": {"type": "string"},
            "files": {"type": "array", "items": {"type": "string", "pattern": "\\S"}},
            "options": {
                "type": "object",
                "properties": {"glob": {"type": "string", "pattern": "\\S"}},
                "additionalProperties": {"type": "string", "pattern": "\\S"}
            },
            "target": {"anyOf": [{"type": "string", "pattern": "\\S"}, {"$ref": "#/$defs/id"}]}
        },
        "required": ["pattern"],
        "$defs": {"id": {"type": "string", "pattern": "^[a-z]+$"}}
    })
}

/// The schema an xAI request must send for [`declared_schema`], with every `pattern` keyword
/// removed. Written out by hand, not computed by the code under test.
fn schema_without_patterns() -> Value {
    json!({
        "type": "object",
        "properties": {
            "pattern": {"type": "string", "description": "regex to search"},
            "path": {"type": "string"},
            "plain": {"type": "string"},
            "files": {"type": "array", "items": {"type": "string"}},
            "options": {
                "type": "object",
                "properties": {"glob": {"type": "string"}},
                "additionalProperties": {"type": "string"}
            },
            "target": {"anyOf": [{"type": "string"}, {"$ref": "#/$defs/id"}]}
        },
        "required": ["pattern"],
        "$defs": {"id": {"type": "string"}}
    })
}

fn request() -> CallOptions {
    let mut opts = CallOptions::new(vec![Message::new(
        Role::User,
        vec![ContentBlock::Text {
            text: "Find the TODOs.".into(),
        }],
    )]);
    opts.tools = Arc::new(vec![Tool {
        name: "grep".into(),
        description: "Search file contents.".into(),
        input_schema: declared_schema().into(),
        module: None,
        execution_mode: Default::default(),
        reply: None,
    }]);
    opts
}

/// An xAI Responses config frozen by a run started before `drop_tool_schema_patterns` existed.
fn xai_responses_pre_flag() -> FrozenRenderConfig {
    let mut frozen = openai_responses_frozen_config("grok-4.7");
    frozen.base_url = Some("https://api.x.ai/v1".into());
    frozen.static_options = json!({"store": false, "include": ["reasoning.encrypted_content"]});
    frozen.responses_tools_non_strict = true;
    frozen
}

/// An xAI Chat config frozen by a run started before `drop_tool_schema_patterns` existed.
fn xai_chat_pre_flag() -> FrozenRenderConfig {
    let mut frozen = openai_chat_frozen_config("grok-4.20-0309-non-reasoning");
    frozen.base_url = Some("https://api.x.ai/v1".into());
    frozen
}

fn flagged(mut frozen: FrozenRenderConfig) -> FrozenRenderConfig {
    frozen.drop_tool_schema_patterns = true;
    frozen
}

fn body(family: &dyn WireFamily, frozen: &FrozenRenderConfig, opts: &CallOptions) -> Value {
    serde_json::from_slice(&family.render(frozen, opts)).expect("rendered body is JSON")
}

/// The xAI configs with the family that renders them and the path of the tool's parameters.
fn xai_cases() -> [(&'static dyn WireFamily, FrozenRenderConfig, &'static str); 2] {
    [
        (
            &OpenAiResponses,
            xai_responses_pre_flag(),
            "/tools/0/parameters",
        ),
        (
            &OpenAiChat,
            xai_chat_pre_flag(),
            "/tools/0/function/parameters",
        ),
    ]
}

#[test]
fn an_xai_route_sends_tool_schemas_without_pattern_at_every_level() {
    for (family, pre_flag, parameters) in xai_cases() {
        let opts = request();
        let frozen = flagged(pre_flag.clone());
        let sent = body(family, &frozen, &opts);
        assert_eq!(
            sent.pointer(parameters).unwrap(),
            &schema_without_patterns(),
            "{:?}",
            frozen.family_id
        );
        // The property named `pattern` is a property definition, not the keyword: it stays,
        // and stays required.
        let schema = sent.pointer(parameters).unwrap();
        assert_eq!(
            schema["properties"]["pattern"]["description"],
            "regex to search"
        );
        assert_eq!(schema["required"], json!(["pattern"]));

        // Only the schema changes: with the declared schema put back, the body is the body the
        // same config renders without the flag.
        let mut restored = sent.clone();
        *restored.pointer_mut(parameters).unwrap() = declared_schema();
        assert_eq!(restored, body(family, &pre_flag, &opts));

        // The stored tool keeps its declared schema, byte for byte.
        assert_eq!(
            opts.tools[0].input_schema,
            broca_protocol::json::Json::from_value(&declared_schema())
        );
    }
}

#[test]
fn routes_without_the_flag_keep_tool_schema_patterns() {
    let opts = request();
    let mut openai_responses = openai_responses_frozen_config("gpt-6.1-sol");
    openai_responses.responses_tools_non_strict = true;
    let cases: [(&dyn WireFamily, FrozenRenderConfig, &str); 4] = [
        (&OpenAiResponses, openai_responses, "/tools/0/parameters"),
        (
            &OpenAiChat,
            openai_chat_frozen_config("gpt-4o"),
            "/tools/0/function/parameters",
        ),
        (
            &AnthropicMessages,
            anthropic_frozen_config("claude-sonnet-5-5"),
            "/tools/0/input_schema",
        ),
        (
            &BedrockConverse,
            bedrock_frozen_config("anthropic.claude-sonnet-5-5"),
            "/toolConfig/tools/0/toolSpec/inputSchema/json",
        ),
    ];
    for (family, frozen, parameters) in cases {
        assert!(!frozen.drop_tool_schema_patterns);
        let sent = body(family, &frozen, &opts);
        assert_eq!(
            sent.pointer(parameters),
            Some(&declared_schema()),
            "{:?} must send the declared schema",
            frozen.family_id
        );
    }
}

/// The bytes an xAI Responses run started before the flag existed rendered for [`request`],
/// pinned from the renderer before the flag was added.
const XAI_RESPONSES_PRE_FLAG_BODY: &str = r##"{"include":["reasoning.encrypted_content"],"input":[{"content":"Find the TODOs.","role":"user","type":"message"}],"max_output_tokens":2048,"model":"grok-4.7","store":false,"stream":true,"tool_choice":"auto","tools":[{"description":"Search file contents.","name":"grep","parameters":{"$defs":{"id":{"pattern":"^[a-z]+$","type":"string"}},"properties":{"files":{"items":{"pattern":"\\S","type":"string"},"type":"array"},"options":{"additionalProperties":{"pattern":"\\S","type":"string"},"properties":{"glob":{"pattern":"\\S","type":"string"}},"type":"object"},"path":{"pattern":"^/","type":"string"},"pattern":{"description":"regex to search","pattern":"\\S","type":"string"},"plain":{"type":"string"},"target":{"anyOf":[{"pattern":"\\S","type":"string"},{"$ref":"#/$defs/id"}]}},"required":["pattern"],"type":"object"},"strict":false,"type":"function"}]}"##;

/// The same for an xAI Chat run.
const XAI_CHAT_PRE_FLAG_BODY: &str = r##"{"max_tokens":2048,"messages":[{"content":"Find the TODOs.","role":"user"}],"model":"grok-4.20-0309-non-reasoning","stream":true,"stream_options":{"include_usage":true},"tool_choice":"auto","tools":[{"function":{"description":"Search file contents.","name":"grep","parameters":{"$defs":{"id":{"pattern":"^[a-z]+$","type":"string"}},"properties":{"files":{"items":{"pattern":"\\S","type":"string"},"type":"array"},"options":{"additionalProperties":{"pattern":"\\S","type":"string"},"properties":{"glob":{"pattern":"\\S","type":"string"}},"type":"object"},"path":{"pattern":"^/","type":"string"},"pattern":{"description":"regex to search","pattern":"\\S","type":"string"},"plain":{"type":"string"},"target":{"anyOf":[{"pattern":"\\S","type":"string"},{"$ref":"#/$defs/id"}]}},"required":["pattern"],"type":"object"}},"type":"function"}]}"##;

#[test]
fn an_xai_run_frozen_before_the_flag_renders_its_recorded_bytes() {
    let opts = request();
    for ((family, pre_flag, _), pinned) in xai_cases()
        .into_iter()
        .zip([XAI_RESPONSES_PRE_FLAG_BODY, XAI_CHAT_PRE_FLAG_BODY])
    {
        // The config as it was recorded: the member is absent and decodes as off.
        let recorded = serde_json::to_value(&pre_flag).unwrap();
        assert!(recorded.get("drop_tool_schema_patterns").is_none());
        let resumed: FrozenRenderConfig = serde_json::from_value(recorded.clone()).unwrap();
        assert!(!resumed.drop_tool_schema_patterns);
        assert_eq!(serde_json::to_value(&resumed).unwrap(), recorded);
        let bytes = String::from_utf8(family.render(&resumed, &opts)).unwrap();
        assert_eq!(bytes, pinned, "{:?}", resumed.family_id);
    }
}

#[test]
fn a_config_with_the_flag_records_it_and_one_without_records_nothing() {
    for (_, pre_flag, _) in xai_cases() {
        let recorded = serde_json::to_value(flagged(pre_flag)).unwrap();
        assert_eq!(recorded["drop_tool_schema_patterns"], json!(true));
        let decoded: FrozenRenderConfig = serde_json::from_value(recorded).unwrap();
        assert!(decoded.drop_tool_schema_patterns);
    }
}

/// Structured-output schemas are decided and reported by the structured-output admission, so
/// the `submit_result` tool keeps its schema even on a config that drops patterns from the
/// run's own tools.
#[test]
fn the_structured_output_submit_tool_keeps_its_schema() {
    let submit_schema = json!({
        "type": "object",
        "properties": {"answer": {"type": "string", "pattern": "^[A-Z]"}},
        "required": ["answer"],
        "additionalProperties": false
    });
    let mut frozen = flagged(xai_responses_pre_flag());
    let decided = broca_provider::structured_output::decide(
        frozen.family_id,
        "xai",
        frozen.base_url.as_deref(),
        CapabilityFlag::Known(true),
        &StructuredOutput::new(Mode::SubmitTool, submit_schema.clone()),
    )
    .unwrap();
    frozen.structured_output = Some(decided);
    let sent = body(&OpenAiResponses, &frozen, &request());
    let tools = sent["tools"].as_array().unwrap();
    let named = |name: &str| {
        tools
            .iter()
            .find(|tool| tool["name"] == name)
            .unwrap_or_else(|| panic!("no tool {name} in {tools:?}"))
    };
    assert_eq!(named("submit_result")["parameters"], submit_schema);
    assert_eq!(named("grep")["parameters"], schema_without_patterns());
}
