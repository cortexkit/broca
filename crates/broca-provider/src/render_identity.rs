//! A run's identity inside its frozen render config: the members whose values belong to one run
//! or one session, such as the prompt cache key or a Claude Code persona's prompt id.
//!
//! A run start stores its render config as a setup part, which every run with the same bytes
//! shares, and keeps these members in its own record (`RunStart::render_identity`). Splitting
//! them out is what lets runs on one route share a part: left in, every run of a Claude
//! subscription, ChatGPT login or Code Assist route would store a part of its own.

use serde_json::{Map, Value};

/// The top-level members of a [`FrozenRenderConfig`](crate::wire::FrozenRenderConfig) whose
/// values depend on the run or its session. A new member that does belongs here too, or every
/// run stores its own render config part again.
pub const RENDER_IDENTITY_MEMBERS: [&str; 4] = [
    "prompt_cache_key",
    "claude_code_persona",
    "chatgpt_wire",
    "codeassist_identity",
];

/// Splits `config`, a frozen render config as JSON, into the part runs share and the run's
/// identity: an object holding whichever [`RENDER_IDENTITY_MEMBERS`] it has. The identity is
/// `None` when it has none, and a config that isn't an object comes back whole.
pub fn split(config: &Value) -> (Value, Option<Value>) {
    let Value::Object(members) = config else {
        return (config.clone(), None);
    };
    let mut shared = members.clone();
    let mut identity = Map::new();
    for member in RENDER_IDENTITY_MEMBERS {
        if let Some(value) = shared.remove(member) {
            identity.insert(member.into(), value);
        }
    }
    let identity = (!identity.is_empty()).then_some(Value::Object(identity));
    (Value::Object(shared), identity)
}

/// Members that end up beside the tool list and the system text in a request, never in them.
const REQUEST_ONLY_MEMBERS: [&str; 9] = [
    "max_output_tokens",
    "caller_max_output_tokens",
    "cache",
    "reasoning_effort",
    "service_tier",
    "service_tier_request",
    "service_tier_requested",
    "service_tier_applied",
    "speed",
];

/// What of `config`, a frozen render config as JSON, decides how a request's tool list and system
/// text are written. Two runs with the same shape turn the same tools and the same system text
/// into the same bytes, except for cache markers and the billing line that opens a Claude
/// subscription's system text, which is new with every run and which Anthropic leaves out of its
/// cache key.
///
/// A member that isn't known here stays in the shape, so a new one can make equal requests look
/// different, but never different ones equal.
pub fn prefix_shape(config: &Value) -> Value {
    let (mut shape, identity) = split(config);
    let Value::Object(members) = &mut shape else {
        return shape;
    };
    for member in REQUEST_ONLY_MEMBERS {
        members.remove(member);
    }
    // Which client a request speaks as can decide how its tools are written.
    let identity = identity.unwrap_or_default();
    for (member, client) in [
        ("claude_code_persona", "version"),
        ("chatgpt_wire", "profile"),
    ] {
        if let Some(value) = identity.get(member).and_then(|value| value.get(client)) {
            members.insert(member.into(), value.clone());
        }
    }
    shape
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::chatgpt_wire::ChatgptWire;
    use crate::families::{anthropic_frozen_config, openai_responses_frozen_config};
    use crate::wire::{ClaudeCodePersona, CodeAssistIdentity, FrozenRenderConfig};

    /// The configs of two runs of each identity-bearing route: the same route, model and
    /// options, with the identity a run and its session give it.
    fn runs(run: u64, session: &str) -> Vec<FrozenRenderConfig> {
        let mut claude = anthropic_frozen_config("claude-opus-4-8");
        claude.claude_code_persona = Some(ClaudeCodePersona {
            version: "2.1.280".into(),
            device_id: "0".repeat(64),
            account_uuid: Some("acct1".into()),
            session_id: ClaudeCodePersona::derive_session_id(session),
            prompt_id: Some(format!("prompt-{run}")),
            cc_version_suffix: Some("abc".into()),
            prompt_ordinal: Some(run),
        });
        let mut chatgpt = openai_responses_frozen_config("gpt-6.2-sol");
        chatgpt.prompt_cache_key = Some(format!("cache-{session}"));
        chatgpt.chatgpt_wire = Some(ChatgptWire {
            profile: crate::chatgpt_wire::ChatgptWireProfile::Codex0163,
            user_agent: "codex_cli_rs/0.163.0".into(),
            originator: ChatgptWire::ORIGINATOR.into(),
            session_id: format!("session-{session}"),
            thread_id: format!("thread-{session}"),
            installation_id: "install".into(),
            window_id: format!("window-{session}"),
            turn_id: format!("turn-{run}"),
            turn_started_at_unix_ms: 1_000 + run,
            reasoning_summary: Some("auto".into()),
        });
        let mut code_assist = anthropic_frozen_config("gemini-3-pro");
        code_assist.codeassist_identity = Some(CodeAssistIdentity::for_session(
            session,
            run * 10,
            5_000 + run,
        ));
        vec![claude, chatgpt, code_assist]
    }

    fn json(config: &FrozenRenderConfig) -> Value {
        serde_json::to_value(config).unwrap()
    }

    /// Runs on one route share one part, across runs of a session and across sessions; only
    /// their identities differ. A member that varies by run or session and isn't listed in
    /// [`RENDER_IDENTITY_MEMBERS`] fails this.
    #[test]
    fn runs_on_one_route_share_the_split_part() {
        let configs: Vec<Vec<FrozenRenderConfig>> = vec![
            runs(1, "session-a"),
            runs(2, "session-a"),
            runs(3, "session-b"),
        ];
        for route in 0..configs[0].len() {
            let parts: Vec<(Value, Option<Value>)> = configs
                .iter()
                .map(|runs| split(&json(&runs[route])))
                .collect();
            assert_ne!(json(&configs[0][route]), json(&configs[1][route]));
            for (part, identity) in &parts {
                assert_eq!(part, &parts[0].0, "route {route}");
                assert!(identity.is_some(), "route {route}");
            }
            assert_ne!(parts[0].1, parts[1].1, "route {route}");
        }
    }

    /// Putting the identity back on top of the part gives the config that was split, member
    /// for member, and it still reads as the same frozen render config.
    #[test]
    fn the_identity_joined_onto_the_part_is_the_whole_config() {
        for config in runs(4, "session-c") {
            let whole = json(&config);
            let (part, identity) = split(&whole);
            let mut joined = part.as_object().unwrap().clone();
            for (member, value) in identity.unwrap().as_object().unwrap() {
                joined.insert(member.clone(), value.clone());
            }
            assert_eq!(Value::Object(joined.clone()), whole);
            let read: FrozenRenderConfig = serde_json::from_value(Value::Object(joined)).unwrap();
            assert_eq!(read, config);
        }
    }

    /// A config without an identity member keeps no identity.
    #[test]
    fn a_config_without_identity_members_splits_into_itself() {
        let config = json(&openai_responses_frozen_config("gpt-5"));
        assert_eq!(split(&config), (config.clone(), None));
        assert_eq!(split(&Value::Null), (Value::Null, None));
    }

    /// The parts of a rendered request that hold its tool list and system text, without cache
    /// markers and the Claude billing line.
    fn prefix(value: &Value) -> Vec<Value> {
        const NAMES: [&str; 4] = ["tools", "system", "instructions", "systemInstruction"];
        let system = |value: &Value| {
            matches!(
                value.get("role").and_then(Value::as_str),
                Some("system" | "developer")
            )
        };
        match value {
            Value::Object(members) => members
                .iter()
                .flat_map(|(name, value)| match NAMES.contains(&name.as_str()) {
                    true => vec![unmarked(value)],
                    false => prefix(value),
                })
                .collect(),
            Value::Array(items) => items
                .iter()
                .flat_map(|item| match system(item) {
                    true => vec![unmarked(item)],
                    false => prefix(item),
                })
                .collect(),
            _ => Vec::new(),
        }
    }

    fn unmarked(value: &Value) -> Value {
        match value {
            Value::Object(members) => members
                .iter()
                .filter(|(name, _)| *name != "cache_control")
                .map(|(name, value)| (name.clone(), unmarked(value)))
                .collect::<Map<_, _>>()
                .into(),
            Value::Array(items) => items
                .iter()
                .filter(|item| {
                    let text = item.get("text").and_then(Value::as_str);
                    !text.is_some_and(|text| text.starts_with("x-anthropic-billing-header"))
                })
                .map(unmarked)
                .collect(),
            value => value.clone(),
        }
    }

    fn request() -> broca_protocol::request::CallOptions {
        use broca_protocol::content::{ContentBlock, Message, Role};
        let text =
            |role, text: &str| Message::new(role, vec![ContentBlock::Text { text: text.into() }]);
        let mut request = broca_protocol::request::CallOptions::new(vec![
            text(Role::System, "Answer briefly."),
            text(Role::User, "What is in the file?"),
        ]);
        request.tools = std::sync::Arc::new(vec![broca_protocol::request::Tool {
            name: "read".into(),
            description: "Reads a file.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {"path": {"type": "string"}},
                "required": ["path"]
            })
            .into(),
            module: None,
            execution_mode: Default::default(),
            reply: None,
        }]);
        // Code Assist names a request by its run and step.
        request.step_context = Some(broca_protocol::request::StepContext {
            run_id: "run-1".into(),
            step_index: 1,
            session_address: None,
            credential_id: None,
            account_ref: None,
            max_output_tokens: None,
        });
        request
    }

    fn sent_prefix(config: &Value) -> Vec<Value> {
        let frozen: FrozenRenderConfig = serde_json::from_value(config.clone()).unwrap();
        let family = crate::registry::wire_family(frozen.family_id).unwrap();
        prefix(&serde_json::from_slice(&family.render(&frozen, &request())).unwrap())
    }

    /// What the shape leaves out changes nothing in the tool list and system text a provider
    /// receives, on any family: neither another run of the session nor another output limit,
    /// effort, speed or cache lifetime.
    #[test]
    fn requests_of_one_shape_have_the_same_tools_and_system_text() {
        use crate::families as f;
        let mut configs: Vec<Value> = vec![
            json(&f::anthropic_apikey_frozen_config("claude-opus-5-6")),
            json(&f::openai_chat_frozen_config("kimi-k3.1-pro")),
            json(&f::openai_responses_frozen_config("gpt-6.2-sol")),
            json(&f::gemini_frozen_config("gemini-4-hydrogen")),
            json(&f::bedrock_frozen_config("claude-opus-5-6")),
            json(&FrozenRenderConfig {
                project_id: Some("project-1".into()),
                ..f::google_codeassist_frozen_config("gemini-4-hydrogen")
            }),
        ];
        let (first, second) = (runs(1, "session-a"), runs(2, "session-a"));
        for (first, second) in first.iter().zip(&second).take(2) {
            let (first, second) = (json(first), json(second));
            assert_ne!(first, second);
            assert_eq!(prefix_shape(&first), prefix_shape(&second));
            assert_eq!(sent_prefix(&first), sent_prefix(&second));
            configs.push(first);
        }
        let others = [
            ("max_output_tokens", serde_json::json!(4_321)),
            ("caller_max_output_tokens", serde_json::json!(4_321)),
            ("reasoning_effort", serde_json::json!("low")),
            ("service_tier", serde_json::json!("priority")),
            ("service_tier_requested", serde_json::json!("fast")),
            ("service_tier_applied", serde_json::json!("fast")),
            ("speed", serde_json::json!("fast")),
            ("cache", Value::Null),
        ];
        for config in &configs {
            let sent = sent_prefix(config);
            assert!(sent.len() >= 2, "tools and system text: {sent:?}");
            for (member, value) in &others {
                let mut other = config.clone();
                other[*member] = value.clone();
                let case = format!("{} with another {member}", config["family_id"]);
                assert_eq!(prefix_shape(&other), prefix_shape(config), "{case}");
                assert_eq!(sent_prefix(&other), sent, "{case}");
            }
        }
    }

    /// What decides how tools and system text are written stays in the shape, and so does a
    /// member this version doesn't know.
    #[test]
    fn a_shape_differs_by_what_writes_the_tools_and_system_text() {
        let claude = json(&runs(1, "session-a")[0]);
        let shape = prefix_shape(&claude);
        let mut version = claude.clone();
        version["claude_code_persona"]["version"] = "9.9.9".into();
        let mut client = json(&runs(1, "session-a")[1]);
        let chatgpt = prefix_shape(&client);
        client["chatgpt_wire"]["profile"] = "another".into();
        assert_ne!(prefix_shape(&client), chatgpt);
        assert_ne!(prefix_shape(&version), shape);
        for (member, value) in [
            ("renderer_version", serde_json::json!(999)),
            ("wire_model_id", serde_json::json!("another-model")),
            ("tool_name_aliases", serde_json::json!({"read": "read_1"})),
            ("a_member_of_a_later_version", serde_json::json!(true)),
        ] {
            let mut other = claude.clone();
            other[member] = value;
            assert_ne!(prefix_shape(&other), shape, "{member}");
        }
        assert_eq!(prefix_shape(&Value::Null), Value::Null);
    }
}
