use broca_module_serve::{cache_routing::default_cache_policy, claude_code_identity, state_root};
use broca_module_serve::{AuthMethod, CredentialId};
use broca_protocol::{request::Tool, BindIdentity};
use broca_provider::{
    claude_code_persona::BILLING_HEADER_PREFIX,
    families::{anthropic_apikey_frozen_config, anthropic_frozen_config},
    wire::{AuthHandle, ClaudeCodePersona, FrozenRenderConfig, HttpRequest},
};
use serde_json::{json, Value};

const INLINE_TOOLS_BETA: &str = "inline-tools-2026-09-15";

pub(super) fn frozen(model: &str, persona: Option<ClaudeCodePersona>) -> FrozenRenderConfig {
    let mut frozen = if persona.is_some() {
        anthropic_frozen_config(model)
    } else {
        anthropic_apikey_frozen_config(model)
    };
    frozen.base_url = Some("https://api.anthropic.com".into());
    frozen.cache = default_cache_policy(frozen.family_id, "anthropic");
    frozen.claude_code_persona = persona;
    frozen
}

/// Opt this measurement into the two capabilities under test. The standalone helpers normally
/// disable thinking for API-key authentication; they also leave mid-conversation system messages
/// off until broca's model catalog explicitly marks that capability supported. This probe
/// deliberately exercises thinking and a mid-conversation system message with either auth method.
pub(super) fn after_tool_result_frozen(
    model: &str,
    persona: Option<ClaudeCodePersona>,
) -> FrozenRenderConfig {
    let thinking = anthropic_frozen_config(model).reasoning;
    let mut frozen = frozen(model, persona);
    frozen.reasoning = thinking;
    frozen.anthropic_turn_system = true;
    frozen
}

pub(super) fn method(id: &CredentialId) -> Result<AuthMethod, &'static str> {
    if id.provider == "anthropic" && matches!(id.method, AuthMethod::ApiKey | AuthMethod::Oauth) {
        Ok(id.method)
    } else {
        Err("--provider anthropic requires an apikey:anthropic or oauth:anthropic credential")
    }
}

pub(super) fn auth(method: AuthMethod, token: String) -> AuthHandle {
    match method {
        AuthMethod::Oauth => AuthHandle::Bearer(token),
        AuthMethod::ApiKey => AuthHandle::ApiKeyHeader {
            header: "x-api-key".into(),
            value: token,
        },
        _ => unreachable!("validated Anthropic credential method"),
    }
}

pub(super) fn persona(
    id: &CredentialId,
    account: Option<&str>,
    bind: &BindIdentity,
) -> Result<ClaudeCodePersona, &'static str> {
    let root = state_root::resolve_state_root().map_err(|_| "state root unavailable")?;
    let install = claude_code_identity::load_or_create_install_id(&root)
        .map_err(|_| "installation identity unavailable")?;
    claude_code_identity::fresh_persona(&install, account, &id.to_id_string(), bind, None, 1)
        .map_err(|_| "Claude Code persona unavailable")
}

/// A tool declaration and its optional text note share a system message.
pub(super) fn tool_addition(tool: &Tool, note: Option<&str>) -> Value {
    let addition = json!({"type":"tool_addition", "tool":{
        "type":"tool_definition", "definition":{
            "name":tool.name, "description":tool.description, "input_schema":tool.input_schema,
        }
    }});
    let content = if let Some(note) = note {
        json!([{"type":"text", "text":note}, addition])
    } else {
        json!([addition])
    };
    json!({"role":"system", "content":content})
}

pub(super) fn add_beta(request: &mut HttpRequest) {
    if let Some((_, betas)) = request
        .headers
        .iter_mut()
        .find(|(key, _)| key.eq_ignore_ascii_case("anthropic-beta"))
    {
        if !betas
            .split(',')
            .any(|beta| beta.trim() == INLINE_TOOLS_BETA)
        {
            if !betas.is_empty() {
                betas.push(',');
            }
            betas.push_str(INLINE_TOOLS_BETA);
        }
    } else {
        request
            .headers
            .push(("anthropic-beta".into(), INLINE_TOOLS_BETA.into()));
    }
}

pub(super) fn redact_persona(body: &mut Value) {
    if let Some(object) = body.as_object_mut() {
        object.remove("metadata");
    }
    if let Some(system) = body.get_mut("system").and_then(Value::as_array_mut) {
        system.retain(|block| {
            !block["text"]
                .as_str()
                .is_some_and(|text| text.starts_with(BILLING_HEADER_PREFIX))
        });
    }
}
