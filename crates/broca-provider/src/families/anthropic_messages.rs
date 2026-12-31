//! The Anthropic Messages wire family — `/v1/messages`.
//!
//! Render and normalize are feature-free (no transport): the request body is built
//! from the frozen render config, and the response normalizer wraps the existing
//! incremental SSE splitter + `AnthropicNormalizer`. The live HTTP/SSE driver
//! (the `live` feature) attaches a token and reqwest around this family.

use broca_protocol::wire_node::{Node, NodeRef};
use broca_protocol::{
    content::{ContentBlock, Message, Role, ToolOutput},
    request::{CallOptions, Tool, ToolChoice},
    NormalizedEvent, StepId,
};
use serde_json::{json, Value};

use crate::cache_markers::{
    plan_markers, DeclaredMarker, MarkerPlan, MarkerTarget, MarkerViewMessage,
};
use crate::claude_code_persona::{self as persona_rules, PersonaFormat};
use crate::families::apply_generation_controls;
use crate::normalize::AnthropicNormalizer;
use crate::policy::{ReasoningPolicy, SystemPromptPolicy};
use crate::sse::SseDecoder;
use crate::wire::{
    AuthHandle, CacheClass, CacheTail, CacheTtl, ClaudeCodePersona, FrozenRenderConfig, HttpMethod,
    HttpRequest, MarkerSyntax, NormalizeError, StreamNormalizer, WireFamily,
};

/// The default API base (no `base_url` override). The family's `/v1/messages` path
/// is appended; a base_url override (an Anthropic-compatible host, or a mock server
/// in tests) replaces only the base. base_url lives in the endpoint, not the rendered
/// body, so it's outside the cache/resume hash — overriding it never changes a golden.
const DEFAULT_BASE: &str = "https://api.anthropic.com";
use cortexkit_anthropic_policy::{
    credential_header, header_policy, AuthKind, Features, HeaderPolicy, ANTHROPIC_VERSION,
};
/// The Claude Code client identity, sent (with `x-app: cli`) ONLY on the OAuth identity-lead
/// shape (`SystemPromptPolicy::RequiredIdentityLead`), where broca speaks as Claude Code. Every
/// other Anthropic Messages request, such as a plain api-key one, identifies as broca instead
/// (see `user_agent_headers`). ANTHROPIC GATES MODEL ACCESS ON THIS VERSION for the OAuth shape,
/// so it is a live compatibility constant rather than cosmetic telemetry.
///
/// Measured 2026-09-23: at 2.1.177 `claude-opus-5-5` was refused with a 400,
/// `claude_code_version_too_old`, "Claude Code 2.1.177 does not support this model; version
/// 2.1.280 or newer is required" — while `claude-opus-5` on the same identity kept serving.
/// So the gate is PER MODEL, not a blanket floor: an older constant fails silently for exactly
/// the newest models and looks like a model problem rather than a client one.
///
/// SYNAPSE reported it as an `anthropic-auth` version, which is the natural reading because
/// that crate has a `CLAUDE_CODE_VERSION` too. broca does not link it — 0 occurrences in
/// Cargo.lock — and builds this header itself, so bumping anything there fixes nothing here.
///
/// The same shape cost a day on the Antigravity route in August, where `cloudcode-pa` gated on
/// the client version in the User-Agent and a 404 read as a dead endpoint.
///
/// The header is outside the request body, so it is not in the cache or resume hash and a bump
/// changes no golden.
const USER_AGENT: &str = "claude-cli/2.1.280 (external, cli)";
/// broca's own client identity, sent on every Anthropic Messages request that is not the OAuth
/// identity-lead shape. Carries the workspace release version.
const BROCA_USER_AGENT: &str = concat!("broca/", env!("CARGO_PKG_VERSION"));

/// Broca's user-agent follows its generated body identity. Native Claude Code gateways
/// retain their own client's user-agent instead of copying either Broca identity.
fn user_agent_headers(frozen: &FrozenRenderConfig) -> Vec<(String, String)> {
    if frozen.opencode_go_session_id.is_some() {
        return Vec::new();
    }
    if matches!(
        frozen.system_prompt,
        SystemPromptPolicy::RequiredIdentityLead { .. }
    ) {
        vec![("user-agent".to_string(), USER_AGENT.to_string())]
    } else {
        vec![("user-agent".to_string(), BROCA_USER_AGENT.to_string())]
    }
}

/// Map Broca's frozen body shape onto shared header inputs. A required Claude Code
/// system-identity lead selects the OAuth beta and x-app, even in token-free render
/// tests. Interleaved thinking also requests reports of failed signed-block prefix
/// checks, but never opts the body into prefix-mismatch enforcement. A run frozen at
/// [`ANTHROPIC_THINKING_BINDING_RENDERER_VERSION`] sends the thinking-binding beta on every
/// request, also when it thinks only on later requests, so its headers stay the same.
fn anthropic_header_policy(frozen: &FrozenRenderConfig) -> HeaderPolicy {
    let auth_kind = if matches!(
        frozen.system_prompt,
        SystemPromptPolicy::RequiredIdentityLead { .. }
    ) {
        AuthKind::OAuth
    } else {
        AuthKind::ApiKey
    };
    let thinking = matches!(
        frozen.reasoning,
        ReasoningPolicy::AnthropicInterleaved { .. }
    );
    header_policy(
        auth_kind,
        Features {
            interleaved_thinking: thinking,
            thinking_binding_controls: thinking || binds_signed_thinking(frozen),
            fast_mode: frozen.speed.is_some(),
        },
    )
}

/// The Anthropic renderer version a fresh run on Claude Opus 5.6 or Sonnet 5.6 is frozen at
/// when it reaches Anthropic directly, with a Claude sign-in or an Anthropic API key. It renders
/// everything version 5 does and, on a request that sends earlier signed reasoning back, asks
/// Anthropic to drop a signed block whose earlier context no longer matches its signature
/// instead of refusing the request (`thinking.block_binding.prefix_mismatch_behavior:
/// "drop_block"`). The default version stays 5, so every other run keeps its bytes, and an older
/// build refuses to resume a run frozen here rather than send it without the binding.
pub const ANTHROPIC_THINKING_BINDING_RENDERER_VERSION: u32 = 6;

/// The Anthropic renderer version of a run whose request choices follow the model catalog's facts
/// and no model name: `effort_change_cache` decides the per-message effort and its beta, and
/// `preserved_reasoning` the binding of signed reasoning. It renders everything else as version 5
/// does. Versions 5 and 6 keep their model names, so a recorded run renders the bytes it sent, and
/// an older build refuses to resume a run frozen here.
pub const ANTHROPIC_CATALOG_FACTS_RENDERER_VERSION: u32 = 7;

/// Whether `frozen` is an Anthropic run at [`ANTHROPIC_CATALOG_FACTS_RENDERER_VERSION`].
pub(crate) fn follows_catalog_facts(frozen: &FrozenRenderConfig) -> bool {
    frozen.family_id == crate::spec::WireFamilyId::AnthropicMessages
        && frozen.renderer_version == ANTHROPIC_CATALOG_FACTS_RENDERER_VERSION
}

/// [`ANTHROPIC_CATALOG_FACTS_RENDERER_VERSION`] on Anthropic Messages, which
/// [`super::reproduces_renderer_version`] accepts besides the family's default.
pub(crate) fn catalog_facts_renderer_version(family: crate::spec::WireFamilyId) -> Option<u32> {
    (family == crate::spec::WireFamilyId::AnthropicMessages)
        .then_some(ANTHROPIC_CATALOG_FACTS_RENDERER_VERSION)
}

/// The capability-specific version [`super::reproduces_renderer_version`] accepts besides the
/// family's default: [`ANTHROPIC_THINKING_BINDING_RENDERER_VERSION`] on Anthropic Messages.
pub(crate) fn thinking_binding_renderer_version(family: crate::spec::WireFamilyId) -> Option<u32> {
    (family == crate::spec::WireFamilyId::AnthropicMessages)
        .then_some(ANTHROPIC_THINKING_BINDING_RENDERER_VERSION)
}

/// The wire models admission freezes at [`ANTHROPIC_THINKING_BINDING_RENDERER_VERSION`]:
/// exactly Claude Opus 5.6 and Claude Sonnet 5.6.
pub fn binds_signed_thinking_model(wire_model_id: &str) -> bool {
    matches!(wire_model_id, "claude-opus-5-6" | "claude-sonnet-5-6")
}

/// Whether requests rendered from `frozen` bind the signed reasoning they send back. The model
/// is checked as well as version 6, so no other model's request can change.
fn binds_signed_thinking(frozen: &FrozenRenderConfig) -> bool {
    if follows_catalog_facts(frozen) {
        return frozen.preserved_reasoning == Some(true);
    }
    frozen.family_id == crate::spec::WireFamilyId::AnthropicMessages
        && frozen.renderer_version == ANTHROPIC_THINKING_BINDING_RENDERER_VERSION
        && binds_signed_thinking_model(&frozen.wire_model_id)
}

/// Whether the assistant messages of an outgoing request hold signed reasoning: a `thinking`
/// block with a nonempty `signature` or a `redacted_thinking` block with nonempty `data`. Only
/// the messages as rendered count, after the reasoning the request leaves out was removed.
fn sends_signed_reasoning(messages: &[Node<'_>]) -> bool {
    let nonempty = |member: Option<NodeRef<'_, '_>>| {
        member
            .and_then(NodeRef::as_str)
            .is_some_and(|text| !text.is_empty())
    };
    messages
        .iter()
        .filter(|message| message.get("role").and_then(NodeRef::as_str) == Some("assistant"))
        .filter_map(content_of)
        .flatten()
        .any(|block| match block.get("type").and_then(NodeRef::as_str) {
            Some("thinking") => nonempty(block.get("signature")),
            Some("redacted_thinking") => nonempty(block.get("data")),
            _ => false,
        })
}

/// Ask Anthropic to drop, rather than refuse, a signed block whose earlier context changed. Only
/// adaptive thinking takes the binding, and a binding the request already names is kept. A
/// request without `thinking` is left alone: it sends no signed reasoning back either.
fn bind_signed_thinking(rest: &mut Value) {
    if let Some(Value::Object(thinking)) = rest.get_mut("thinking") {
        if thinking.get("type").and_then(Value::as_str) == Some("adaptive")
            && !thinking.contains_key("block_binding")
        {
            thinking.insert(
                "block_binding".into(),
                json!({ "prefix_mismatch_behavior": "drop_block" }),
            );
        }
    }
}

/// The persona's `anthropic-beta` value for a request body. A run that binds signed reasoning
/// names the thinking-binding beta on every request, so the list does not change on the first
/// request that sends reasoning back; the selectors keep a beta they already list only once.
fn persona_betas(frozen: &FrozenRenderConfig, persona: &ClaudeCodePersona, body: &Value) -> String {
    let host: &[&str] = if binds_signed_thinking(frozen) {
        &[cortexkit_anthropic_policy::THINKING_BINDING_BETA]
    } else {
        &[]
    };
    let per_turn_control = if follows_catalog_facts(frozen) {
        crate::effort_change::keeps_cache(frozen)
    } else {
        persona_rules::sends_per_turn_control(&frozen.wire_model_id)
    };
    persona_rules::select_betas(
        PersonaFormat::of(&persona.version),
        body,
        &frozen.wire_model_id,
        per_turn_control,
        host,
    )
}

fn anthropic_beta_header(frozen: &FrozenRenderConfig) -> Option<String> {
    anthropic_header_policy(frozen).beta
}

/// The frozen Claude Code persona, when this run speaks as one: an OAuth identity-lead run
/// admitted with a persona. A run recorded without one, and every api-key run, renders the
/// shape it always had.
fn persona(frozen: &FrozenRenderConfig) -> Option<&ClaudeCodePersona> {
    match frozen.system_prompt {
        SystemPromptPolicy::RequiredIdentityLead { .. } => frozen.claude_code_persona.as_ref(),
        _ => None,
    }
}

/// The unsigned billing block for `messages`, or `None` when they hold no user message (the
/// reference client adds the block only then). Its text depends only on the frozen persona
/// (with the session's pinned `cc_version` suffix) and, for a persona recorded before the
/// suffix was pinned, the first user message, so it is the same on every step of a run.
fn billing_block<'a>(persona: &ClaudeCodePersona, messages: &[Node<'_>]) -> Option<Node<'a>> {
    let first_user = messages
        .iter()
        .find(|message| message.get("role").and_then(NodeRef::as_str) == Some("user"))?;
    let suffix = match &persona.cc_version_suffix {
        Some(pinned) => pinned.clone(),
        // Only a persona recorded before the suffix was pinned reads the message, and only the
        // first user message: that one is copied into a JSON value, never the transcript.
        None => persona_rules::cc_version_suffix(
            &persona_rules::first_user_message_text(std::slice::from_ref(&first_user.to_value())),
            &persona.version,
        ),
    };
    let text = persona_rules::billing_header_text(
        &persona.version,
        &suffix,
        persona_rules::CCH_PLACEHOLDER,
        None,
        persona.prompt_id.as_deref(),
        match PersonaFormat::of(&persona.version) {
            PersonaFormat::V2_1_280 => None,
            PersonaFormat::V2_1_302 | PersonaFormat::Current => persona.prompt_ordinal,
        },
    );
    Some(text_block(Node::string(text)))
}

/// The `cc_version` suffix for a transcript under client `version`: computed from its first user
/// message exactly as the renderer reads that message off the wire, or `None` when the
/// transcript holds no user message. Admission uses it to pin a session's suffix from the
/// session's first durable user message.
pub fn cc_version_suffix_for_transcript(messages: &[Message], version: &str) -> Option<String> {
    let first_user = messages.iter().find(|message| message.role == Role::User)?;
    let single = std::slice::from_ref(first_user);
    let id_map = crate::tool_id_alias::ToolIdMap::build(single, &id_grammar());
    let name_map = crate::tool_name_alias::ToolNameMap::build(&[], single);
    // The first user message carries no handoff block, so the fallback echo decision is moot.
    let wire = convert_message(first_user, 0, false, false, &id_map, &name_map, None).to_value();
    Some(persona_rules::cc_version_suffix(
        &persona_rules::first_user_message_text(std::slice::from_ref(&wire)),
        version,
    ))
}

/// A persona body's bytes: written in the persona's key order, then signed (`cch`). These are
/// the bytes the run records, retries and dumps, so every copy carries the same signature.
fn persona_bytes(body: &Node<'_>) -> Vec<u8> {
    signed(persona_rules::to_persona_json_node(body))
}

/// A persona body signed in place, its buffer sized to its bytes: the request keeps them for
/// as long as it can be retried.
fn signed(mut body: String) -> Vec<u8> {
    persona_rules::sign_body_in_place(&mut body);
    body.shrink_to_fit();
    body.into_bytes()
}

fn render_body(frozen: &FrozenRenderConfig, opts: &CallOptions, body: &Node<'_>) -> Vec<u8> {
    let fragments: Vec<_> = if frozen.server_side_fallback {
        opts.prompt
            .iter()
            .filter(|message| message.role == Role::Assistant)
            .flat_map(|message| &message.content)
            .filter_map(|block| match block {
                ContentBlock::ProviderFallback { raw, .. } => Some(raw.as_deref()),
                _ => None,
            })
            .collect()
    } else {
        Vec::new()
    };
    if fragments.iter().all(Option::is_none) {
        return if persona(frozen).is_some() {
            persona_bytes(body)
        } else {
            body.canonical_bytes()
        };
    }
    if persona(frozen).is_some() {
        // Sign only after restoring the raw blocks: cch covers the body actually sent.
        let bytes = raw_fallback::splice(
            persona_rules::to_persona_json_node(body).into_bytes(),
            &fragments,
        );
        signed(String::from_utf8(bytes).expect("serialized JSON is UTF-8"))
    } else {
        raw_fallback::splice(body.canonical_bytes(), &fragments)
    }
}

/// The SDK package and Node runtime versions the reference client of `format` names in its
/// headers. Only the OS and architecture beside them come from this machine.
fn stainless_versions(format: PersonaFormat) -> (&'static str, &'static str) {
    match format {
        PersonaFormat::V2_1_280 => ("0.112.1", "v26.3.0"),
        PersonaFormat::V2_1_302 => ("0.128.0", "v26.3.0"),
        PersonaFormat::Current => ("0.128.0", "v26.12.1"),
    }
}

fn stainless_os() -> &'static str {
    match std::env::consts::OS {
        "macos" => "MacOS",
        "windows" => "Windows",
        "linux" => "Linux",
        "freebsd" => "FreeBSD",
        _ => "Unknown",
    }
}

fn stainless_arch() -> &'static str {
    match std::env::consts::ARCH {
        "aarch64" => "arm64",
        "x86_64" => "x64",
        "x86" => "x32",
        other => other,
    }
}

/// A fresh v4 UUID for `x-client-request-id`, a per-request correlation id. It is drawn from
/// the standard library's randomly keyed SipHash over a process counter: unpredictable enough
/// for a correlation id, which guards nothing, and available without the `live` feature.
fn client_request_id() -> String {
    use std::hash::{BuildHasher, Hasher};
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let state = std::collections::hash_map::RandomState::new();
    let count = COUNTER.fetch_add(1, Ordering::Relaxed);
    let mut bytes = [0u8; 16];
    for (half, chunk) in bytes.chunks_mut(8).enumerate() {
        let mut hasher = state.build_hasher();
        hasher.write_u64(count);
        hasher.write_usize(half);
        chunk.copy_from_slice(&hasher.finish().to_le_bytes());
    }
    crate::wire::uuid_v4_text(bytes)
}

/// The request a persona run sends: the reference client's URL (`?beta=true`) and headers,
/// in the order its runtime writes them to the wire, with the beta list chosen from the final
/// signed body.
fn persona_endpoint(
    frozen: &FrozenRenderConfig,
    persona: &ClaudeCodePersona,
    auth: &AuthHandle,
    body: Vec<u8>,
) -> HttpRequest {
    let base = frozen.base_url.as_deref().unwrap_or(DEFAULT_BASE);
    let url = format!("{}/v1/messages?beta=true", base.trim_end_matches('/'));
    // The betas depend only on the body's other members, never its transcript.
    let mut parsed = persona_rules::body_without_messages(&body);
    // A client-mode episode retries refusals itself, so its requests advertise the fallback
    // beta, as a server-mode request does, but without asking Anthropic to hand a refusal on
    // (no `fallbacks` member). The beta list is chosen from this view only, never sent.
    if frozen.refusal_fallback_mode
        == Some(broca_core::refusal_fallback::RefusalFallbackMode::Client)
        && frozen.refusal_fallback_plan.is_some()
        && parsed.get("fallbacks").is_none()
    {
        if let Some(view) = parsed.as_object_mut() {
            view.insert("fallbacks".into(), Value::String("default".into()));
        }
    }
    let format = PersonaFormat::of(&persona.version);
    let (package_version, runtime_version) = stainless_versions(format);
    let betas = persona_betas(frozen, persona, &parsed);
    let mut headers = vec![("accept".to_string(), "application/json".to_string())];
    attach_auth(&mut headers, auth);
    headers.extend([
        ("content-type".to_string(), "application/json".to_string()),
        (
            "user-agent".to_string(),
            format!("claude-cli/{} (external, cli)", persona.version),
        ),
        ("anthropic-beta".to_string(), betas),
        (
            "anthropic-dangerous-direct-browser-access".to_string(),
            "true".to_string(),
        ),
        (
            "anthropic-version".to_string(),
            ANTHROPIC_VERSION.to_string(),
        ),
        ("x-app".to_string(), "cli".to_string()),
    ]);
    // Every request broca sends, a cache warm included, is a main request of its conversation, so
    // both request-class headers say `main`.
    if format == PersonaFormat::Current {
        headers.push(("x-claude-1p-request-class".into(), "main".into()));
    }
    if format != PersonaFormat::V2_1_280 {
        if let Some(prompt_id) = &persona.prompt_id {
            headers.push(("x-claude-code-prompt-id".into(), prompt_id.clone()));
        }
        headers.push(("x-claude-code-request-class".into(), "main".into()));
    }
    headers.extend([
        (
            "x-claude-code-session-id".to_string(),
            persona.session_id.clone(),
        ),
        ("x-client-request-id".to_string(), client_request_id()),
        ("x-stainless-arch".to_string(), stainless_arch().to_string()),
        ("x-stainless-lang".to_string(), "js".to_string()),
        ("x-stainless-os".to_string(), stainless_os().to_string()),
        (
            "x-stainless-package-version".to_string(),
            package_version.to_string(),
        ),
        ("x-stainless-retry-count".to_string(), "0".to_string()),
        ("x-stainless-runtime".to_string(), "node".to_string()),
        (
            "x-stainless-runtime-version".to_string(),
            runtime_version.to_string(),
        ),
        ("x-stainless-timeout".to_string(), "600".to_string()),
    ]);
    HttpRequest {
        method: HttpMethod::Post,
        url,
        headers,
        body,
    }
}

/// Attach the credential. Auth attaches after render and never enters the rendered bytes.
fn attach_auth(headers: &mut Vec<(String, String)>, auth: &AuthHandle) {
    match auth {
        AuthHandle::Bearer(token) => {
            let credential = credential_header(AuthKind::OAuth);
            headers.push((
                credential.name.to_string(),
                format!("{}{token}", credential.prefix),
            ));
        }
        AuthHandle::ApiKeyHeader { header, value } => {
            // AuthHandle also supports compatible hosts with nonstandard key headers.
            headers.push((header.clone(), value.clone()));
        }
        AuthHandle::Headers(hs) => headers.extend(hs.iter().cloned()),
        AuthHandle::None => {}
    }
}

/// The Anthropic Messages family. Stateless — all per-run config is in the frozen
/// render config passed to each method.
pub struct AnthropicMessages;

mod credited_retry;
mod raw_fallback;
pub use credited_retry::{credited_retry_body, exact_prefill_blocks, prefill_blocks, RetryTarget};

impl WireFamily for AnthropicMessages {
    fn shape(&self, frozen: &FrozenRenderConfig, opts: &CallOptions) -> Value {
        build_request_body(frozen, opts)
    }

    fn rendered_len(&self, frozen: &FrozenRenderConfig, opts: &CallOptions) -> usize {
        with_request_body(frozen, None, opts, None, None, |body| body.canonical_len())
    }

    fn shape_with_provenance(
        &self,
        frozen: &FrozenRenderConfig,
        opts: &CallOptions,
        provenance: Option<&mut broca_protocol::render_provenance::RenderProvenance>,
    ) -> Value {
        with_request_body(frozen, None, opts, None, provenance, |body| body.to_value())
    }

    fn shape_with_media(
        &self,
        frozen: &FrozenRenderConfig,
        opts: &CallOptions,
        media: &[crate::media_render::InlineMedia<'_>],
    ) -> Value {
        self.shape_with_media_and_provenance(frozen, opts, media, None)
    }

    fn shape_with_media_and_provenance(
        &self,
        frozen: &FrozenRenderConfig,
        opts: &CallOptions,
        media: &[crate::media_render::InlineMedia<'_>],
        provenance: Option<&mut broca_protocol::render_provenance::RenderProvenance>,
    ) -> Value {
        crate::media_render::tracked(frozen, media, provenance, |media, provenance| {
            with_request_body(
                frozen,
                None,
                opts,
                frozen.media.as_ref().map(|_| media),
                provenance,
                |body| body.to_value(),
            )
        })
    }

    fn render_with_media(
        &self,
        frozen: &FrozenRenderConfig,
        opts: &CallOptions,
        media: &[crate::media_render::InlineMedia<'_>],
    ) -> Vec<u8> {
        self.render_with_media_and_provenance(frozen, opts, media, None)
    }

    fn render_with_media_and_provenance(
        &self,
        frozen: &FrozenRenderConfig,
        opts: &CallOptions,
        media: &[crate::media_render::InlineMedia<'_>],
        provenance: Option<&mut broca_protocol::render_provenance::RenderProvenance>,
    ) -> Vec<u8> {
        crate::media_render::tracked(frozen, media, provenance, |media, provenance| {
            with_request_body(
                frozen,
                None,
                opts,
                frozen.media.as_ref().map(|_| media),
                provenance,
                |body| render_body(frozen, opts, body),
            )
        })
    }

    /// A persona run's bytes are the persona's key order with the `cch` signature written in;
    /// every other run keeps the canonical JSON of its shape.
    fn render(&self, frozen: &FrozenRenderConfig, opts: &CallOptions) -> Vec<u8> {
        self.render_with_provenance(frozen, opts, None)
    }

    fn render_with_provenance(
        &self,
        frozen: &FrozenRenderConfig,
        opts: &CallOptions,
        provenance: Option<&mut broca_protocol::render_provenance::RenderProvenance>,
    ) -> Vec<u8> {
        with_request_body(frozen, None, opts, None, provenance, |body| {
            render_body(frozen, opts, body)
        })
    }

    fn render_with_shared_name_map(
        &self,
        frozen: &FrozenRenderConfig,
        opts: &CallOptions,
        provenance: Option<&mut broca_protocol::render_provenance::RenderProvenance>,
        name_map: &crate::tool_name_alias::ToolNameMap,
    ) -> Vec<u8> {
        with_request_body(frozen, Some(name_map), opts, None, provenance, |body| {
            render_body(frozen, opts, body)
        })
    }

    fn endpoint(
        &self,
        frozen: &FrozenRenderConfig,
        auth: &AuthHandle,
        body: Vec<u8>,
    ) -> HttpRequest {
        if let Some(persona) = persona(frozen) {
            return persona_endpoint(frozen, persona, auth, body);
        }
        let base = frozen.base_url.as_deref().unwrap_or(DEFAULT_BASE);
        let url = format!("{}/v1/messages", base.trim_end_matches('/'));
        let mut headers = crate::opencode_go::request_headers(frozen);
        headers.extend([
            (
                "anthropic-version".to_string(),
                ANTHROPIC_VERSION.to_string(),
            ),
            ("content-type".to_string(), "application/json".to_string()),
            ("accept".to_string(), "application/json".to_string()),
        ]);
        headers.extend(user_agent_headers(frozen));
        // The anthropic-beta header is policy-driven: the OAuth beta only on the OAuth
        // (identity-lead) shape, never on a plain api-key request.
        let policy = anthropic_header_policy(frozen);
        if let Some(x_app) = policy.x_app {
            headers.push(("x-app".to_string(), x_app.to_string()));
        }
        // A run that may send a per-message effort carries its beta on every request, so the
        // header doesn't change when the first change arrives.
        let per_message_effort = crate::effort_change::keeps_cache(frozen)
            .then_some(crate::effort_change::PER_MESSAGE_EFFORT_BETA);
        let beta = match (anthropic_beta_header(frozen), per_message_effort) {
            (Some(beta), Some(effort)) => Some(format!("{beta},{effort}")),
            (beta, effort) => beta.or(effort.map(str::to_owned)),
        };
        if let Some(beta) = beta {
            headers.push(("anthropic-beta".to_string(), beta));
        }
        // Auth attaches HERE, after render — never on the rendered/hashed bytes.
        attach_auth(&mut headers, auth);
        HttpRequest {
            method: HttpMethod::Post,
            url,
            headers,
            body,
        }
    }

    fn normalizer(
        &self,
        frozen: &FrozenRenderConfig,
        step_id: StepId,
    ) -> Box<dyn StreamNormalizer> {
        Box::new(AnthropicStreamNormalizer {
            transformations_unmeasured: !asks_for_input_transformations(frozen),
            sse: SseDecoder::for_content_family(crate::content_progress::ContentFamily::Anthropic),
            // The body renders `max_tokens` from this same field, so an output-ceiling error
            // names the cap the provider actually enforced.
            inner: AnthropicNormalizer::new(step_id)
                .with_max_output_tokens(frozen.max_output_tokens)
                // A response naming another model is reported as served by a server-side
                // fallback; the requested id is the only thing that makes it "another".
                .with_requested_model(frozen.wire_model_id.clone())
                // Only an episode that froze a refusal fallback commits a refusal after a
                // tool call as a tool step; every other episode assembles it as before.
                .with_refusal_tool_use_trim(frozen.refusal_fallback.is_some()),
        })
    }

    fn warm_body(&self, frozen: &FrozenRenderConfig, base: &[u8]) -> Result<Vec<u8>, String> {
        let warm = crate::cache_warm::anthropic_warm_body(base)?;
        let fragments: Vec<_> = raw_fallback::blocks(base).into_iter().map(Some).collect();
        if persona(frozen).is_none() {
            return Ok(raw_fallback::splice(warm, &fragments));
        }
        // The warm body changes the sent body, so a persona warm is re-emitted in the persona's
        // key order and signed again; its billing block is otherwise the one `base` carried.
        let body: Value = serde_json::from_slice(&warm)
            .map_err(|error| format!("the warm body is not JSON: {error}"))?;
        let bytes = raw_fallback::splice(
            persona_rules::to_persona_json(&body).into_bytes(),
            &fragments,
        );
        Ok(
            persona_rules::sign_body(
                std::str::from_utf8(&bytes).expect("serialized JSON is UTF-8"),
            )
            .into_bytes(),
        )
    }
}

/// Wraps the incremental SSE splitter + `AnthropicNormalizer` behind the
/// grammar-generic `StreamNormalizer` interface.
struct AnthropicStreamNormalizer {
    sse: SseDecoder,
    inner: AnthropicNormalizer,
    /// The request went out without the thinking-binding beta, so the response carries no
    /// `input_transformations` report whatever the provider did.
    transformations_unmeasured: bool,
}

/// Whether requests rendered from `frozen` carry the thinking-binding beta, under which the
/// response reports its input transformations. The selected beta list is authoritative,
/// including on resumed personas whose older list did not request these reports.
fn asks_for_input_transformations(frozen: &FrozenRenderConfig) -> bool {
    let betas = match persona(frozen) {
        Some(persona) => {
            let body = build_request_body(frozen, &CallOptions::new(Vec::new()));
            Some(persona_betas(frozen, persona, &body))
        }
        None => anthropic_beta_header(frozen),
    };
    betas.is_some_and(|betas| {
        betas
            .split(',')
            .any(|beta| beta.trim() == cortexkit_anthropic_policy::THINKING_BINDING_BETA)
    })
}

impl AnthropicStreamNormalizer {
    fn push_payload(
        &mut self,
        payload: crate::sse::SsePayload,
    ) -> Result<Vec<NormalizedEvent>, crate::wire::NormalizeError> {
        let (raw, parsed) = payload.into_parts();
        let value =
            parsed.map_err(|error| crate::normalize::NormalizeError::Json(error).into_wire())?;
        self.inner
            .push_parsed_json(&raw, &value)
            .map_err(crate::normalize::NormalizeError::into_wire)
    }
}

impl StreamNormalizer for AnthropicStreamNormalizer {
    fn observe_error_response(&mut self, response: &Value) {
        self.inner.observe_error_response(response);
    }
    fn set_response_evidence(&mut self, evidence: crate::normalize::SharedResponseEvidence) {
        self.inner.set_response_evidence(evidence);
    }
    fn content_progress(&self) -> broca_protocol::provider::ContentProgress {
        self.sse.content_progress()
    }
    fn push(&mut self, chunk: &[u8]) -> Result<Vec<NormalizedEvent>, NormalizeError> {
        let mut out = Vec::new();
        for payload in self.sse.push_parsed(chunk)? {
            self.inner.record_starts(out.len());
            out.extend(self.push_payload(payload)?);
        }
        Ok(out)
    }

    fn progress_marker(&self) -> u64 {
        self.sse.data_records()
    }

    fn last_event_type(&self) -> Option<&str> {
        self.sse.last_event_type()
    }

    fn keepalives_after_content(&self) -> Option<u64> {
        Some(self.sse.keepalives_after_content())
    }

    fn event_type_counts(&self) -> Option<&[(String, u64)]> {
        Some(self.sse.event_type_counts())
    }

    fn liveness_marker(&self) -> Option<u64> {
        Some(self.sse.liveness_records())
    }

    fn input_transformations(&self) -> Option<Vec<broca_protocol::InputTransformation>> {
        self.inner.input_transformations()
    }

    fn input_transformations_unmeasured(&self) -> bool {
        self.transformations_unmeasured
    }

    fn finish(&mut self) -> Result<Vec<NormalizedEvent>, NormalizeError> {
        let mut out = Vec::new();
        for payload in self.sse.flush_parsed()? {
            out.extend(self.push_payload(payload)?);
        }
        Ok(out)
    }
}

// ───────────────────────── request body ─────────────────────────

/// The Anthropic Messages request body for the frozen config and this step's `CallOptions`, as
/// a JSON value. A pure function of its inputs. The render paths don't build it: they write
/// bytes from [`with_request_body`] directly.
fn build_request_body(frozen: &FrozenRenderConfig, opts: &CallOptions) -> Value {
    with_request_body(frozen, None, opts, None, None, |body| body.to_value())
}

/// Hands `use_body` the request body, written as a [`Node`] that borrows the prompt's content:
/// its texts, signatures and tool inputs are written from the messages themselves, never
/// copied into a JSON tree first. The body only lives inside this call, because the options the
/// step's preparations derive from `opts` live here too.
fn with_request_body<R>(
    frozen: &FrozenRenderConfig,
    shared_name_map: Option<&crate::tool_name_alias::ToolNameMap>,
    opts: &CallOptions,
    media: Option<&crate::media_render::MediaRender<'_>>,
    provenance: Option<&mut broca_protocol::render_provenance::RenderProvenance>,
    use_body: impl FnOnce(&Node<'_>) -> R,
) -> R {
    // A run with structured output adds its submit tool or schema instructions here; a run
    // without renders from `opts` unchanged.
    let turn_system = crate::turn_system::prepare(frozen, opts);
    let opts = turn_system.as_ref();
    let prepared = crate::structured_output::prepare(frozen, opts);
    let opts = prepared.as_ref();
    let view = crate::families::compaction_view(frozen, opts);
    // Templates are placed in `render_placed`, against the messages that actually render: a
    // message rendered empty (a reply holding only reasoning that can't be echoed) is left out,
    // so placing against the whole prompt first could turn into a user note a template whose
    // real neighbours Anthropic accepts, and a user note is never placed again.
    let opts = view.as_ref();
    let owned_name_map;
    let name_map = match shared_name_map {
        Some(name_map) => name_map,
        None => {
            owned_name_map = crate::tool_name_alias::map_for(frozen, &opts.tools, &opts.prompt);
            &owned_name_map
        }
    };
    render_placed(frozen, opts, name_map, media, provenance, use_body)
}

/// The conversation messages that actually reach the wire, including whether each reply has
/// anything the renderer can send. Native-note placement uses the same visibility check.
fn rendered_conversation<'a>(
    frozen: &FrozenRenderConfig,
    opts: &'a CallOptions,
    id_map: &'a crate::tool_id_alias::ToolIdMap,
    name_map: &'a crate::tool_name_alias::ToolNameMap,
    media: Option<&'a crate::media_render::MediaRender<'_>>,
) -> Vec<(Node<'a>, Option<u32>, usize)> {
    let echo = matches!(
        frozen.reasoning,
        ReasoningPolicy::AnthropicInterleaved {
            last_turn_only: true,
            ..
        }
    );
    // Whose signed thinking may be echoed to the request's model is frozen too (see
    // `CrossModelThinking`). A config recorded before that rule existed reads back as the
    // original same-model-only rule, so a resumed run keeps its recorded bytes.
    let cross_model = match frozen.reasoning {
        ReasoningPolicy::AnthropicInterleaved { cross_model, .. } => cross_model,
        _ => crate::policy::CrossModelThinking::SameModelOnly,
    };
    opts.prompt
        .iter()
        .enumerate()
        .filter(|(_, m)| m.role != Role::System || m.turn_system)
        .map(|(prompt_index, m)| {
            // Echo each retained reply's signed thinking while its origin fits the run's
            // cross-model policy. Compaction, not reply position, prunes older thinking.
            let echo_safe = crate::families::anthropic_thinking_is_echo_safe(
                cross_model,
                m.origin.as_ref(),
                opts.target_model.as_ref(),
            );
            (
                convert_message(
                    m,
                    prompt_index,
                    echo && echo_safe,
                    frozen.server_side_fallback,
                    id_map,
                    name_map,
                    media,
                ),
                m.cache_prefix_blocks,
                prompt_index,
            )
        })
        // A cross-model reasoning gate can strip a turn's only block; Anthropic rejects an
        // empty message, so marker planning must see the filtered rendered-message indices.
        .filter(
            |(message, _, _)| !matches!(content_of(message), Some(content) if content.is_empty()),
        )
        .collect()
}

pub(crate) fn rendered_note_positions(
    frozen: &FrozenRenderConfig,
    opts: &CallOptions,
) -> Vec<usize> {
    let names = crate::tool_name_alias::map_for(frozen, &opts.tools, &opts.prompt);
    let ids = crate::tool_id_alias::ToolIdMap::build(&opts.prompt, &id_grammar());
    rendered_conversation(frozen, opts, &ids, &names, None)
        .into_iter()
        .map(|(_, _, position)| position)
        .collect()
}

/// The rest of [`with_request_body`]. Templates are placed against the messages that render:
/// when leaving out the messages that render empty puts a template next to something Anthropic
/// refuses beside it, that template becomes a user note and the request is rendered from that.
fn render_placed<R>(
    frozen: &FrozenRenderConfig,
    opts: &CallOptions,
    name_map: &crate::tool_name_alias::ToolNameMap,
    media: Option<&crate::media_render::MediaRender<'_>>,
    mut provenance: Option<&mut broca_protocol::render_provenance::RenderProvenance>,
    use_body: impl FnOnce(&Node<'_>) -> R,
) -> R {
    let marker_policy = anthropic_marker_policy(frozen);

    // System: a required identity may lead (an OAuth requirement), then any system
    // messages from the prompt.
    let mut system = build_system(frozen, opts, marker_policy.is_some());

    // Alias canonical tool-call IDs at the wire edge without changing their stored form.
    let id_map = crate::tool_id_alias::ToolIdMap::build(&opts.prompt, &id_grammar());
    let rendered_messages = rendered_conversation(frozen, opts, &id_map, name_map, media);
    let mut renders = vec![false; opts.prompt.len()];
    for (_, _, prompt_index) in &rendered_messages {
        renders[*prompt_index] = true;
    }
    if let std::borrow::Cow::Owned(replaced) =
        crate::turn_system::place(frozen, opts, |index| renders[index])
    {
        // Each pass turns at least one more template into a user note, so this ends.
        drop(rendered_messages);
        return render_placed(frozen, &replaced, name_map, media, provenance, use_body);
    }
    let effort_plan = crate::effort_change::anthropic_plan(frozen, opts);
    let positions: Vec<_> = rendered_messages
        .iter()
        .map(|(_, _, index)| *index)
        .collect();
    let mut efforts =
        crate::effort_change::anthropic_slots(frozen, opts, &positions, effort_plan.as_ref())
            .into_iter();
    let mut placed: Vec<(Node<'_>, Option<u32>, Option<usize>)> =
        Vec::with_capacity(rendered_messages.len());
    for ((message, prefix_blocks, prompt_index), before) in
        rendered_messages.into_iter().zip(&mut efforts)
    {
        placed.extend(
            before
                .into_iter()
                .map(|effort| (effort_message(effort), None, None)),
        );
        placed.push((message, prefix_blocks, Some(prompt_index)));
    }
    placed.extend(
        efforts
            .flatten()
            .map(|effort| (effort_message(effort), None, None)),
    );

    // Keep only surviving message identities. System messages are coalesced into the
    // separate system field, and an empty rendered message has no wire-message index.
    let mut rendered_indices = vec![None; opts.prompt.len()];
    let (mut messages, cache_prefix_blocks): (Vec<Node<'_>>, Vec<Option<u32>>) = placed
        .into_iter()
        .enumerate()
        .map(|(wire_index, (message, prefix_blocks, prompt_index))| {
            if let Some(prompt_index) = prompt_index {
                rendered_indices[prompt_index] = Some(wire_index);
            }
            if let Some(sink) = provenance.as_deref_mut() {
                sink.record_message(
                    wire_index,
                    prompt_index.and_then(|index| opts.prompt[index].ordinal),
                );
            }
            (message, prefix_blocks)
        })
        .unzip();

    // A persona run leads the system with the billing block, which carries the `cc_version`
    // suffix of the first user message and the unsigned `cch` placeholder; `render` signs it.
    // It is added before markers are planned so the system tail is counted after it.
    if let Some(persona) = persona(frozen) {
        if let Some(block) = billing_block(persona, &messages) {
            system.insert(0, block);
        }
    }

    if let Some((ttl, max_breakpoints, lookback_blocks, tail)) = marker_policy {
        // Marker positions are based on the rendered message blocks, not canonical
        // content, so stripped reasoning and empty text cannot move breakpoints.
        let note_indices: std::collections::BTreeSet<_> = opts
            .prompt
            .iter()
            .zip(&rendered_indices)
            .filter_map(|(message, wire_index)| {
                (message.tool_addition.is_some()
                    || (message.tags.plan_note && !message.tags.legacy_plan_note))
                    .then_some(*wire_index)
                    .flatten()
            })
            .collect();
        let marker_view = anthropic_marker_view(&messages, &cache_prefix_blocks, &note_indices);
        debug_assert_eq!(marker_view.len(), messages.len());
        let system_tail_blocks = system_tail_block_count(frozen, &system);
        let declared: Vec<DeclaredMarker> = opts
            .declared_markers
            .iter()
            .filter_map(|marker| {
                let message_index = rendered_indices
                    .get(marker.message_index)
                    .copied()
                    .flatten()?;
                Some(DeclaredMarker {
                    message_index,
                    // Compaction ranks increase with stability; the planner's priority
                    // ranks decrease. Inversion keeps equal ranks in declaration order.
                    stability_rank: u32::MAX - marker.rank,
                })
            })
            .collect();
        let plan = plan_markers(
            lookback_blocks,
            max_breakpoints,
            system_tail_blocks,
            tail,
            &marker_view,
            opts.marker_order_version,
            &declared,
        );
        apply_anthropic_marker_plan(&mut system, &mut messages, frozen, ttl, &plan);
    }

    // Every other member is small: built as a JSON object, so the controls and structured
    // output shared with the other families shape it as they shape theirs.
    let mut rest = json!({
        "model": frozen.wire_model_id,
        "max_tokens": frozen.max_output_tokens,
        "stream": true,
    });

    if let ReasoningPolicy::AnthropicInterleaved { budget_tokens, .. } = frozen.reasoning {
        rest["thinking"] = json!({ "type": "enabled", "budget_tokens": budget_tokens });
    }
    // A caller's reasoning variant replaces the policy's default thinking request outright:
    // its own `thinking` object, or none at all, plus the effort when it sets one.
    if let Some(crate::variant::FrozenVariant {
        request: crate::variant::VariantRequest::Anthropic { thinking, effort },
        ..
    }) = &frozen.variant
    {
        match thinking {
            Some(thinking) => rest["thinking"] = thinking.clone(),
            None => {
                rest.as_object_mut()
                    .expect("Anthropic body is an object")
                    .remove("thinking");
            }
        }
        // With per-message efforts, the top level keeps the effort they change from.
        let top_level = match &effort_plan {
            Some(plan) => plan.top_level.as_ref(),
            None => effort.as_ref(),
        };
        if let Some(effort) = top_level {
            rest["output_config"] = json!({ "effort": effort });
        }
    }
    if binds_signed_thinking(frozen) && sends_signed_reasoning(&messages) {
        bind_signed_thinking(&mut rest);
    }

    let reduce_tool_schemas = frozen.renderer_version
        >= broca_protocol::anthropic_tool_schema::ROOT_COMBINATOR_RENDERER_VERSION;
    let mut tools: Vec<_> = opts
        .tools
        .iter()
        .map(|tool| convert_tool(tool, name_map, reduce_tool_schemas))
        .collect();
    if !tools.is_empty()
        || (*opts.tool_choice == ToolChoice::None
            && opts
                .prompt
                .iter()
                .any(|message| message.tool_addition.is_some()))
    {
        rest["tool_choice"] = convert_tool_choice(&opts.tool_choice, name_map);
    }
    apply_generation_controls(
        rest.as_object_mut()
            .expect("Anthropic request body must stay a JSON object"),
        opts,
        "temperature",
        "top_p",
        Some("stop_sequences"),
    );
    // Fast mode, which is how a caller's `priority` tier renders on Anthropic. The matching
    // beta header is added in `anthropic_beta_header`. Absent leaves the body unchanged.
    if let Some(speed) = &frozen.speed {
        rest["speed"] = Value::String(speed.clone());
    }
    // A run admitted with server-side fallback asks the runtime to hand a content-filter
    // refusal to another model itself. The persona then appends the fallback beta and places
    // the key after `speed`; a config without the flag renders neither. Admission freezes the
    // flag and the version together (see `families::anthropic_renderer_version`), so a recorded
    // config never pairs an opt-in with a version that does not describe these bytes.
    if frozen.server_side_fallback {
        rest["fallbacks"] = Value::String("default".into());
    }
    if let Some(persona) = persona(frozen) {
        rest["metadata"] = json!({
            "user_id": persona_rules::metadata_user_id(
                &persona.device_id,
                persona.account_uuid.as_deref(),
                &persona.session_id,
            )
        });
    }
    crate::structured_output::finish(
        frozen,
        &mut rest,
        &mut tools,
        name_map.wire_name(broca_protocol::structured_output::SUBMIT_RESULT_TOOL),
    );
    let Value::Object(rest) = rest else {
        unreachable!("the Anthropic body is built as an object");
    };
    let mut members: Vec<(std::borrow::Cow<'_, str>, Node<'_>)> = rest
        .into_iter()
        .map(|(key, value)| (std::borrow::Cow::Owned(key), Node::value(value)))
        .collect();
    if !tools.is_empty() {
        members.push(("tools".into(), Node::Array(tools)));
    }
    members.push(("system".into(), Node::Array(system)));
    members.push(("messages".into(), Node::Array(messages)));
    use_body(&Node::Object(members))
}

/// The items of a rendered message's `content`, when it is an array.
fn content_of<'n, 'a>(message: &'n Node<'a>) -> Option<&'n [Node<'a>]> {
    match message.get("content") {
        Some(NodeRef::Node(node)) => node.as_array(),
        _ => None,
    }
}

/// An empty system message that sets the effort from its position on (Anthropic's per-message
/// effort).
fn effort_message(effort: &str) -> Node<'static> {
    Node::value(json!({ "role": "system", "content": [], "output_config": { "effort": effort } }))
}

/// A `{"type":"text","text":...}` block.
fn text_block(text: Node<'_>) -> Node<'_> {
    Node::object([("type", Node::str("text")), ("text", text)])
}

fn build_system<'a>(
    frozen: &'a FrozenRenderConfig,
    opts: &'a CallOptions,
    coalesce_instruction_tail: bool,
) -> Vec<Node<'a>> {
    let mut system = Vec::new();
    if let SystemPromptPolicy::RequiredIdentityLead { identity } = &frozen.system_prompt {
        system.push(text_block(Node::str(identity)));
    }
    for m in &opts.prompt {
        if m.role == Role::System && !m.turn_system {
            for b in &m.content {
                // Drop an empty text part — Anthropic rejects a `{type:text, text:""}` block.
                // Defensive against foreign input; this codebase's own normalizers never
                // emit empty text, so it changes no current render.
                if let ContentBlock::Text { text } | ContentBlock::TextWithState { text, .. } = b {
                    if !text.is_empty() {
                        system.push(text_block(Node::str(text)));
                    }
                }
            }
        }
    }

    if coalesce_instruction_tail {
        coalesce_system_tail(frozen, &mut system);
    }
    system
}

fn coalesce_system_tail(frozen: &FrozenRenderConfig, system: &mut Vec<Node<'_>>) {
    let tail_start = system_tail_start(frozen, system);
    if tail_start >= system.len().saturating_sub(1) {
        return;
    }

    let merged = system[tail_start..]
        .iter()
        .filter_map(|block| block.get("text").and_then(NodeRef::as_str))
        .collect::<Vec<_>>()
        .join("\n");
    if merged.is_empty() {
        return;
    }

    system.truncate(tail_start);
    system.push(text_block(Node::string(merged)));
}

/// Where the caller's system text starts: after the required identity block and, on a
/// persona run, after the billing block before it. Neither lead block ever carries a cache
/// breakpoint or is merged into the caller's text.
fn system_tail_start(frozen: &FrozenRenderConfig, system: &[Node<'_>]) -> usize {
    if !matches!(
        frozen.system_prompt,
        SystemPromptPolicy::RequiredIdentityLead { .. }
    ) {
        return 0;
    }
    let billing_leads = persona(frozen).is_some()
        && system
            .first()
            .and_then(|block| block.get("text"))
            .and_then(NodeRef::as_str)
            .is_some_and(|text| text.starts_with(persona_rules::BILLING_HEADER_PREFIX));
    1 + usize::from(billing_leads)
}

fn system_tail_block_count(frozen: &FrozenRenderConfig, system: &[Node<'_>]) -> usize {
    system
        .get(system_tail_start(frozen, system)..)
        .unwrap_or_default()
        .iter()
        .filter(|block| is_anthropic_cacheable_block(block))
        .count()
}

fn anthropic_marker_view(
    messages: &[Node<'_>],
    cache_prefix_blocks: &[Option<u32>],
    native_notes: &std::collections::BTreeSet<usize>,
) -> Vec<MarkerViewMessage> {
    messages
        .iter()
        .zip(cache_prefix_blocks)
        .enumerate()
        .map(|(index, (message, cache_prefix_blocks))| {
            let role = match message.get("role").and_then(NodeRef::as_str) {
                Some("user") => Role::User,
                Some("assistant") => Role::Assistant,
                _ => Role::Assistant,
            };
            // Inline tool notes, like text-only system turns, must not move markers placed
            // on the preexisting prefix.
            let block_count = content_of(message)
                .filter(|_| !native_notes.contains(&index))
                .map(|content| {
                    content
                        .iter()
                        .filter(|block| is_anthropic_cacheable_block(block))
                        .count()
                })
                .unwrap_or(0);
            MarkerViewMessage {
                role,
                block_count,
                has_cacheable: block_count > 0,
                cache_prefix_blocks: *cache_prefix_blocks,
            }
        })
        .collect()
}

fn is_anthropic_cacheable_block(block: &Node<'_>) -> bool {
    matches!(
        block.get("type").and_then(NodeRef::as_str),
        Some("text" | "tool_use" | "tool_result")
    )
}

/// The frozen marker policy as the renderer consumes it. The first element is the `ttl` to
/// write on each marker, or `None` to write none and take the provider's default lifetime.
fn anthropic_marker_policy(
    frozen: &FrozenRenderConfig,
) -> Option<(Option<CacheTtl>, u32, u32, Option<CacheTail>)> {
    let cache = frozen.cache.as_ref()?;
    match &cache.class {
        CacheClass::Markers {
            syntax: MarkerSyntax::AnthropicCacheControl,
            ttl,
            max_breakpoints,
            lookback_blocks,
            tail,
            omit_ttl,
        } => Some((
            (!omit_ttl).then_some(*ttl),
            *max_breakpoints,
            *lookback_blocks,
            *tail,
        )),
        _ => None,
    }
}

fn apply_anthropic_marker_plan(
    system: &mut [Node<'_>],
    messages: &mut [Node<'_>],
    frozen: &FrozenRenderConfig,
    ttl: Option<CacheTtl>,
    plan: &MarkerPlan,
) {
    if plan.system_tail {
        let tail_start = system_tail_start(frozen, system);
        if let Some(block) = system
            .get_mut(tail_start..)
            .and_then(|tail| tail.last_mut())
        {
            set_anthropic_cache_control(block, ttl);
        }
    }

    if let Some(target) = plan.bridge_message {
        set_anthropic_message_marker(messages, target, ttl);
    }
    for target in &plan.message_anchors {
        set_anthropic_message_marker(messages, *target, ttl);
    }
}

fn set_anthropic_message_marker(
    messages: &mut [Node<'_>],
    target: MarkerTarget,
    ttl: Option<CacheTtl>,
) {
    let Some(content) = messages
        .get_mut(target.message_index)
        .and_then(|message| message.get_mut("content"))
        .and_then(Node::as_array_mut)
    else {
        return;
    };
    let block = match target.cacheable_block_index {
        Some(index) => content
            .iter_mut()
            .filter(|block| is_anthropic_cacheable_block(block))
            .nth(index),
        None => content
            .iter_mut()
            .rev()
            .find(|block| is_anthropic_cacheable_block(block)),
    };
    if let Some(block) = block {
        set_anthropic_cache_control(block, ttl);
    }
}

/// Write one breakpoint. With no `ttl` the marker is the bare `{"type":"ephemeral"}`, which
/// Anthropic reads as its default 5-minute lifetime.
fn set_anthropic_cache_control(block: &mut Node<'_>, ttl: Option<CacheTtl>) {
    if block.is_object() {
        block.remove("cacheControl");
        block.remove("cache_control");
        let marker = match ttl {
            Some(ttl) => json!({ "type": "ephemeral", "ttl": ttl.as_str() }),
            None => json!({ "type": "ephemeral" }),
        };
        block.insert("cache_control", Node::value(marker));
    }
}

fn convert_tool<'a>(
    t: &'a Tool,
    name_map: &'a crate::tool_name_alias::ToolNameMap,
    reduce_schema: bool,
) -> Node<'a> {
    let mut input_schema = Node::Json(&t.input_schema);
    if reduce_schema {
        let mut schema = t.input_schema.parse();
        if broca_protocol::anthropic_tool_schema::reduce_root(&mut schema) {
            input_schema = Node::value(schema);
        }
    }
    Node::object([
        ("name", Node::str(name_map.wire_name(&t.name))),
        ("description", Node::str(&t.description)),
        ("input_schema", input_schema),
    ])
}

fn convert_tool_choice(tc: &ToolChoice, name_map: &crate::tool_name_alias::ToolNameMap) -> Value {
    match tc {
        ToolChoice::Auto => json!({ "type": "auto" }),
        ToolChoice::None => json!({ "type": "none" }),
        ToolChoice::Required => json!({ "type": "any" }),
        ToolChoice::Tool { name } => {
            json!({ "type": "tool", "name": name_map.wire_name(name) })
        }
    }
}

/// Anthropic's tool-call-id grammar — `^[a-zA-Z0-9_-]+$`, ≤ 64 chars. A canonical id that
/// violates it is aliased (see [`crate::tool_id_alias`]).
fn id_grammar() -> crate::tool_id_alias::IdGrammar {
    crate::tool_id_alias::IdGrammar::anthropic()
}

/// Convert one canonical message to an Anthropic message. A `Tool` role becomes a
/// USER turn carrying `tool_result` blocks (Anthropic's shape). `keep_thinking` is
/// true only for assistant messages of the current turn (the interleaved-thinking rule). `id_map` gives
/// the Anthropic wire id of each tool call and result of the prompt, in which `m` is the message
/// at `prompt_index`.
/// `echo_fallback` is true only when the request's frozen config opted into server-side
/// fallback, which is the only case Anthropic's handoff block may be echoed back.
fn convert_message<'a>(
    m: &'a Message,
    prompt_index: usize,
    keep_thinking: bool,
    echo_fallback: bool,
    id_map: &'a crate::tool_id_alias::ToolIdMap,
    name_map: &'a crate::tool_name_alias::ToolNameMap,
    media: Option<&'a crate::media_render::MediaRender<'_>>,
) -> Node<'a> {
    if let Some(addition) = &m.tool_addition {
        return crate::turn_system::tool_addition::render(addition, name_map);
    }
    if m.turn_system && m.tags.plan_note && !m.tags.legacy_plan_note && m.role == Role::System {
        let content = m
            .content
            .iter()
            .filter_map(|part| match part {
                ContentBlock::Text { text } => Some(text_block(Node::str(text))),
                _ => None,
            })
            .collect();
        return Node::object([
            ("role", Node::str("system")),
            ("content", Node::Array(content)),
        ]);
    }
    if m.turn_system {
        return Node::object([
            (
                "role",
                Node::str(if m.role == Role::System {
                    "system"
                } else {
                    "user"
                }),
            ),
            ("content", Node::string(crate::turn_system::text(m))),
        ]);
    }
    let (role, content) = match m.role {
        Role::Tool => {
            let mut content: Vec<Node<'a>> = m
                .content
                .iter()
                .enumerate()
                .filter_map(|(block, b)| match b {
                    ContentBlock::ToolResult(tr) => {
                        Some(tool_result_block(tr, (prompt_index, block), id_map, media))
                    }
                    _ => None,
                })
                .collect();
            // Only runs admitted while the 12 November trial switch was on carry
            // `after_results`; new runs never get it. Keep their text blocks after the results
            // until those stored runs no longer need rendering. Other runs hold no such tags.
            content.extend(
                m.tags
                    .rides_after_results()
                    .iter()
                    .map(|text| text_block(Node::str(text))),
            );
            ("user", content)
        }
        Role::User => (
            "user",
            convert_user_content(&m.content, prompt_index, id_map, name_map, media),
        ),
        Role::Assistant => (
            "assistant",
            convert_content(
                &m.content,
                (prompt_index, 0),
                keep_thinking,
                echo_fallback,
                id_map,
                name_map,
                None,
            ),
        ),
        Role::System => (
            "user",
            convert_content(
                &m.content,
                (prompt_index, 0),
                false,
                echo_fallback,
                id_map,
                name_map,
                None,
            ),
        ),
    };
    Node::object([("role", Node::str(role)), ("content", Node::Array(content))])
}

fn tool_result_block<'a>(
    tr: &'a broca_protocol::ToolResult,
    at: crate::tool_id_alias::BlockAt,
    id_map: &'a crate::tool_id_alias::ToolIdMap,
    media: Option<&'a crate::media_render::MediaRender<'_>>,
) -> Node<'a> {
    Node::object([
        ("type", Node::str("tool_result")),
        (
            "tool_use_id",
            Node::str(id_map.wire_id(at, &tr.tool_call_id.0)),
        ),
        ("content", tool_output_content(&tr.output, media)),
        ("is_error", Node::value(Value::Bool(tr.is_error))),
    ])
}

fn convert_user_content<'a>(
    blocks: &'a [ContentBlock],
    prompt_index: usize,
    id_map: &'a crate::tool_id_alias::ToolIdMap,
    name_map: &'a crate::tool_name_alias::ToolNameMap,
    media: Option<&'a crate::media_render::MediaRender<'_>>,
) -> Vec<Node<'a>> {
    let mut content = Vec::new();
    for (index, block) in blocks.iter().enumerate() {
        let at = (prompt_index, index);
        match block {
            ContentBlock::ToolResult(tr) => content.push(tool_result_block(tr, at, id_map, media)),
            _ => content.extend(convert_content(
                std::slice::from_ref(block),
                at,
                false,
                // A `tool_result`-carrying user turn never holds a handoff block, so the
                // fallback echo decision cannot matter here.
                false,
                id_map,
                name_map,
                media,
            )),
        }
    }
    content
}

/// `first` is where the first of `blocks` stands in the prompt.
fn convert_content<'a>(
    blocks: &'a [ContentBlock],
    first: crate::tool_id_alias::BlockAt,
    keep_thinking: bool,
    echo_fallback: bool,
    id_map: &'a crate::tool_id_alias::ToolIdMap,
    name_map: &'a crate::tool_name_alias::ToolNameMap,
    media: Option<&'a crate::media_render::MediaRender<'_>>,
) -> Vec<Node<'a>> {
    use crate::reasoning::{decide_reasoning, ReasoningDecision, SerializerProfile};
    blocks
        .iter()
        .enumerate()
        .filter_map(|(idx, b)| match b {
            ContentBlock::Media(reference) => Some(media_block(reference, media, false)),
            // Drop an empty text part (Anthropic rejects `text:""`). Defensive against
            // foreign input; the owned normalizers never produce empty text.
            ContentBlock::Text { text } | ContentBlock::TextWithState { text, .. }
                if text.is_empty() =>
            {
                None
            }
            ContentBlock::Text { text } | ContentBlock::TextWithState { text, .. } => {
                Some(text_block(Node::str(text)))
            }
            // The reasoning keep/clear decision routes through the SHARED decide_reasoning so
            // the reordering plugin/MITM legs inherit the §6.1.1 segmentation guard from the
            // same locus. This family's render is SOURCE-ORDER (it never reorders tool_use by
            // a thinking boundary), so the guard is a no-op here: the decision is exactly the
            // caller's `keep_thinking` (current-turn AND same-model echo-safe), and
            // the rendered bytes are unchanged. A signed thinking block is echoed
            // byte-verbatim; an unsigned one is never emitted (the provider rejects it).
            ContentBlock::Reasoning { text, signature } => {
                let keep = decide_reasoning(
                    keep_thinking,
                    signature.is_some(),
                    idx,
                    blocks,
                    SerializerProfile::SourceOrder,
                ) == ReasoningDecision::Keep;
                if keep {
                    signature.as_ref().map(|sig| {
                        Node::object([
                            ("type", Node::str("thinking")),
                            ("thinking", Node::str(text)),
                            ("signature", Node::str(sig)),
                        ])
                    })
                } else {
                    None
                }
            }
            ContentBlock::RedactedReasoning {
                data,
                provider_format,
            } => {
                let keep = provider_format.is_none()
                    && decide_reasoning(
                        keep_thinking,
                        true,
                        idx,
                        blocks,
                        SerializerProfile::SourceOrder,
                    ) == ReasoningDecision::Keep;
                keep.then(|| {
                    Node::object([
                        ("type", Node::str("redacted_thinking")),
                        ("data", Node::str(data)),
                    ])
                })
            }
            ContentBlock::ToolCall(tc) => Some(Node::object([
                ("type", Node::str("tool_use")),
                (
                    "id",
                    Node::str(id_map.wire_id((first.0, first.1 + idx), &tc.tool_call_id.0)),
                ),
                ("name", Node::str(name_map.wire_name(&tc.tool_name))),
                ("input", Node::Json(&tc.input)),
            ])),
            // A tool_result inside a non-Tool message is unusual; the Tool-role path
            // above handles results.
            ContentBlock::ToolResult(_) => None,
            // Anthropic's server-side fallback handoff is echoed only to a request whose frozen
            // config opted into server-side fallback, and restored at the position it held in
            // the response. It is neither signed nor reasoning, so the echo-scope and
            // cross-model rules above do not apply to it. Every other target drops it: a request
            // that did not ask for the handoff cannot use it.
            ContentBlock::ProviderFallback {
                from_model,
                to_model,
                raw,
            } => echo_fallback
                .then(|| Node::value(raw_fallback::shape(from_model, to_model, raw.as_deref()))),
            // OpenAI's persistent-reasoning timing items mean nothing to this API: dropped.
            ContentBlock::ProviderItem { .. } => None,
        })
        .collect()
}

fn tool_output_content<'a>(
    out: &'a ToolOutput,
    media: Option<&'a crate::media_render::MediaRender<'_>>,
) -> Node<'a> {
    match (out, media) {
        (ToolOutput::Parts { parts }, Some(media)) => Node::Array(
            parts
                .iter()
                .filter_map(|part| match part {
                    broca_protocol::ToolOutputPart::Text { text } if text.is_empty() => None,
                    broca_protocol::ToolOutputPart::Text { text } => {
                        Some(text_block(Node::str(text)))
                    }
                    broca_protocol::ToolOutputPart::Media { media: reference } => {
                        Some(media_block(reference, Some(media), true))
                    }
                })
                .collect(),
        ),
        // The two outputs that carry their text as it is: written from the message, not
        // copied.
        (ToolOutput::Text { text }, _) => Node::str(text),
        (ToolOutput::Json { value }, _) => Node::str(value.text()),
        _ => Node::string(out.model_text()),
    }
}

fn media_block<'a>(
    reference: &'a broca_protocol::MediaRef,
    media: Option<&'a crate::media_render::MediaRender<'_>>,
    tool: bool,
) -> Node<'a> {
    use broca_protocol::{MediaKind, MediaMarkerReason};
    let payload = media
        .ok_or(MediaMarkerReason::Carrier)
        .and_then(|media| media.native(reference, tool));
    let reason = match payload {
        Ok(base64) => {
            let kind = match reference.kind {
                MediaKind::Image => "image",
                MediaKind::Document => "document",
                MediaKind::Audio | MediaKind::Video => {
                    return text_block(Node::string(
                        broca_protocol::content::media_not_shown_marker(
                            reference,
                            MediaMarkerReason::Carrier,
                        ),
                    ))
                }
            };
            if let Some(media) = media {
                media.carried(reference, base64.len());
            }
            return Node::object([
                ("type", Node::str(kind)),
                (
                    "source",
                    Node::object([
                        ("type", Node::str("base64")),
                        ("media_type", Node::str(&reference.mime)),
                        ("data", Node::str(base64)),
                    ]),
                ),
            ]);
        }
        Err(reason) => reason,
    };
    text_block(Node::string(
        broca_protocol::content::media_not_shown_marker(reference, reason),
    ))
}

#[cfg(test)]
mod tests {
    use broca_protocol::{request::ModelHandle, StepContext};

    use super::*;

    #[test]
    fn the_marker_lookback_excludes_only_the_newly_inserted_note() {
        let system = || {
            Node::object([
                ("role", Node::str("system")),
                (
                    "content",
                    Node::Array(vec![text_block(Node::str("anchor"))]),
                ),
            ])
        };
        let counted = anthropic_marker_view(
            &[system(), system()],
            &[None, None],
            &[1].into_iter().collect(),
        );
        assert_eq!(
            counted
                .iter()
                .map(|message| message.block_count)
                .collect::<Vec<_>>(),
            [1, 0]
        );
    }
    use crate::families::{anthropic_apikey_frozen_config, anthropic_frozen_config};
    use broca_protocol::{content::ToolOutput, ToolCallId};

    /// An attributed module-outage error reaches the model with the module, the code
    /// and the retry guidance; a plain error renders as its message alone.
    #[test]
    fn attributed_outage_error_renders_attribution_for_the_model() {
        let text = ToolOutput::module_unavailable(
            "aft",
            "target_unavailable",
            "supervised_not_registered",
        )
        .model_text();
        assert!(text.starts_with("tool plane unavailable\n"), "{text}");
        for line in [
            "module: aft",
            "code: target_unavailable",
            "detail: supervised_not_registered",
            "nothing was sent",
        ] {
            assert!(text.contains(line), "{text}");
        }
        assert_eq!(ToolOutput::error("boom").model_text(), "boom");
    }

    fn persona_frozen() -> FrozenRenderConfig {
        let mut frozen = anthropic_frozen_config("claude-opus-4-8");
        frozen.claude_code_persona = Some(ClaudeCodePersona {
            version: "2.1.280".into(),
            device_id: "0".repeat(64),
            account_uuid: None,
            session_id: "11111111-1111-4111-8111-111111111111".into(),
            prompt_id: None,
            cc_version_suffix: None,
            prompt_ordinal: None,
        });
        // Adaptive thinking, so the request can be warmed (a manual budget cannot).
        frozen.variant = Some(crate::variant::FrozenVariant {
            name: "adaptive".into(),
            request: crate::variant::VariantRequest::Anthropic {
                thinking: Some(json!({ "type": "adaptive" })),
                effort: None,
            },
        });
        frozen
    }

    /// A run sends the headers of the version it was admitted under on every kind of request it
    /// makes: a step, a cache warm and a credited retry, each from the frozen config read back
    /// from its record as a resume reads it. The whole list is spelled out per version, in wire
    /// order, so 2.1.302 runs stay as they were when the current version changes.
    #[test]
    fn every_request_of_a_run_keeps_its_versions_headers() {
        const PROMPT: &str = "33333333-3333-4333-8333-333333333333";
        const OLD_BETAS: &str = "claude-code-20250219,oauth-2025-04-20,interleaved-thinking-2025-05-14,thinking-token-count-2026-05-13,context-management-2025-06-27,prompt-caching-scope-2026-01-05,mid-conversation-tool-changes-2026-07-01,advanced-tool-use-2025-11-20,mid-conversation-system-clear-at-2026-08-21,effort-2025-11-24,thinking-binding-controls-2026-08-01,thinking-display-updates-2026-08-18,extended-cache-ttl-2025-04-11,cache-diagnosis-2026-04-07";
        const BETAS: &str = "claude-code-20250219,oauth-2025-04-20,interleaved-thinking-2025-05-14,context-management-2025-06-27,prompt-caching-scope-2026-01-05,mid-conversation-tool-changes-2026-07-01,tool-provenance-2026-10-26,thinking-token-count-2026-05-13,advanced-tool-use-2025-11-20,mid-conversation-system-clear-at-2026-08-21,effort-2025-11-24,thinking-binding-controls-2026-08-01,thinking-display-updates-2026-08-18,extended-cache-ttl-2025-04-11,cache-diagnosis-2026-04-07";
        for (version, betas, runtime, first_party_class) in [
            ("2.1.302", OLD_BETAS, "v26.3.0", None),
            (
                "2.1.358",
                BETAS,
                "v26.12.1",
                Some(("x-claude-1p-request-class", "main")),
            ),
        ] {
            let mut frozen = persona_frozen();
            let persona = frozen.claude_code_persona.as_mut().unwrap();
            persona.version = version.into();
            persona.prompt_id = Some(PROMPT.into());
            persona.prompt_ordinal = Some(3);
            let frozen: FrozenRenderConfig =
                serde_json::from_value(serde_json::to_value(&frozen).unwrap()).unwrap();

            let step = AnthropicMessages.render(&frozen, &opts(vec![user_message("hello")]));
            let warm = AnthropicMessages.warm_body(&frozen, &step).unwrap();
            let target = RetryTarget {
                model: &frozen.wire_model_id,
                max_output_tokens: frozen.max_output_tokens,
                context_limit: None,
                input_tokens: 1,
            };
            let retry = credited_retry_body(&frozen, &step, target, None, None, false).unwrap();
            let user_agent = format!("claude-cli/{version} (external, cli)");
            let mut expected = vec![
                ("accept", "application/json"),
                ("content-type", "application/json"),
                ("user-agent", user_agent.as_str()),
                ("anthropic-beta", betas),
                ("anthropic-dangerous-direct-browser-access", "true"),
                ("anthropic-version", "2023-06-01"),
                ("x-app", "cli"),
            ];
            expected.extend(first_party_class);
            expected.extend([
                ("x-claude-code-prompt-id", PROMPT),
                ("x-claude-code-request-class", "main"),
                (
                    "x-claude-code-session-id",
                    "11111111-1111-4111-8111-111111111111",
                ),
                ("x-client-request-id", "<fresh per request>"),
                ("x-stainless-arch", stainless_arch()),
                ("x-stainless-lang", "js"),
                ("x-stainless-os", stainless_os()),
                ("x-stainless-package-version", "0.128.0"),
                ("x-stainless-retry-count", "0"),
                ("x-stainless-runtime", "node"),
                ("x-stainless-runtime-version", runtime),
                ("x-stainless-timeout", "600"),
            ]);
            for (kind, body) in [("step", step), ("warm", warm), ("retry", retry)] {
                let mut request = AnthropicMessages.endpoint(&frozen, &AuthHandle::None, body);
                for (name, value) in &mut request.headers {
                    if name == "x-client-request-id" {
                        *value = "<fresh per request>".into();
                    }
                }
                let sent: Vec<(&str, &str)> = request
                    .headers
                    .iter()
                    .map(|(name, value)| (name.as_str(), value.as_str()))
                    .collect();
                assert_eq!(sent, expected, "{version} {kind}");
                assert!(
                    String::from_utf8(request.body)
                        .unwrap()
                        .contains(&format!("cc_version={version}.")),
                    "{version} {kind}: the billing block names the same version"
                );
            }
        }
    }

    /// A persona warm request changes the sent body, so it is re-emitted in the persona's key
    /// order and signed again, keeping the billing text it was based on.
    #[test]
    fn persona_warm_body_is_reordered_and_signed_again() {
        let frozen = persona_frozen();
        let base = AnthropicMessages.render(&frozen, &opts(vec![user_message("warm me")]));
        let warm = AnthropicMessages
            .warm_body(&frozen, &base)
            .expect("an adaptive persona request can be warmed");
        let warm_text = String::from_utf8(warm).unwrap();
        let parsed: Value = serde_json::from_str(&warm_text).unwrap();
        assert_eq!(persona_rules::to_persona_json(&parsed), warm_text);
        assert_eq!(persona_rules::sign_body(&warm_text), warm_text);
        assert_eq!(parsed["max_tokens"], 0);
        assert!(parsed.get("stream").is_none());
        let base_parsed: Value = serde_json::from_slice(&base).unwrap();
        let without_cch = |value: &Value| {
            let text = value["system"][0]["text"].as_str().unwrap().to_string();
            let at = text.find("cch=").unwrap();
            format!("{}{}", &text[..at], &text[at + 10..])
        };
        assert_eq!(without_cch(&parsed), without_cch(&base_parsed));
        assert_ne!(
            parsed["system"][0], base_parsed["system"][0],
            "a new body, a new cch"
        );
    }

    #[test]
    fn raw_fallbacks_are_restored_before_persona_signing_and_survive_warming() {
        let mut frozen = persona_frozen();
        frozen.server_side_fallback = true;
        frozen.renderer_version = crate::families::anthropic_renderer_version(true);
        let raw = r#"{ "to":{"model":"claude-opus-4-8"}, "type":"fallback", "from":{"model":"claude-opus-5-5"}, "trigger":{"type":"refusal","number":1.00e+2} }"#;
        let request = opts(vec![
            user_message("Synthetic prompt"),
            Message::assistant_from(
                vec![ContentBlock::ProviderFallback {
                    from_model: "claude-opus-5-5".into(),
                    to_model: "claude-opus-4-8".into(),
                    raw: Some(raw.into()),
                }],
                ModelHandle::new("anthropic", "claude-opus-4-8"),
            ),
            user_message("Synthetic follow-up"),
        ]);
        let base = AnthropicMessages.render(&frozen, &request);
        let base = std::str::from_utf8(&base).unwrap();
        assert!(base.contains(raw));
        assert_eq!(persona_rules::sign_body(base), base);
        let warm = AnthropicMessages
            .warm_body(&frozen, base.as_bytes())
            .unwrap();
        let warm = std::str::from_utf8(&warm).unwrap();
        assert!(warm.contains(raw));
        assert_eq!(persona_rules::sign_body(warm), warm);
        assert_ne!(base, warm);
    }

    /// The persona applies only to the OAuth identity-lead shape: an api-key config carrying a
    /// persona renders and addresses exactly as it does without one.
    #[test]
    fn an_api_key_config_ignores_a_persona() {
        let mut with = anthropic_apikey_frozen_config("claude-opus-4-8");
        with.claude_code_persona = persona_frozen().claude_code_persona;
        let without = anthropic_apikey_frozen_config("claude-opus-4-8");
        let request = opts(vec![user_message("hello")]);
        assert_eq!(
            AnthropicMessages.render(&with, &request),
            AnthropicMessages.render(&without, &request)
        );
        let auth = AuthHandle::ApiKeyHeader {
            header: "x-api-key".into(),
            value: "k".into(),
        };
        let with_request = AnthropicMessages.endpoint(&with, &auth, Vec::new());
        let without_request = AnthropicMessages.endpoint(&without, &auth, Vec::new());
        assert_eq!(with_request.url, without_request.url);
        assert_eq!(with_request.headers, without_request.headers);
    }

    fn system_message(text: &str) -> Message {
        Message {
            turn_system: false,
            tool_addition: None,
            cache_prefix_blocks: None,
            origin: None,
            ordinal: None,
            tags: Default::default(),
            role: Role::System,
            content: vec![ContentBlock::Text { text: text.into() }],
        }
    }

    fn user_message(text: &str) -> Message {
        Message {
            turn_system: false,
            tool_addition: None,
            cache_prefix_blocks: None,
            origin: None,
            ordinal: None,
            tags: Default::default(),
            role: Role::User,
            content: vec![ContentBlock::Text { text: text.into() }],
        }
    }

    fn opts(prompt: Vec<Message>) -> CallOptions {
        let mut opts = CallOptions::new(prompt);
        opts.step_context = Some(StepContext {
            session_address: None,
            credential_id: None,
            account_ref: None,
            run_id: "run-1".into(),
            step_index: 1,
            max_output_tokens: None,
        });
        opts
    }

    #[test]
    fn cross_model_reasoning_only_turn_does_not_render_an_empty_message() {
        let frozen = anthropic_frozen_config("claude-opus-4-8");
        let mut opts = opts(vec![
            user_message("first question"),
            Message::assistant_from(
                vec![ContentBlock::RedactedReasoning {
                    data: "opaque-signature-only-thought".into(),
                    provider_format: None,
                }],
                ModelHandle::new("google", "gemini-3.5-flash-low"),
            ),
            user_message("continue"),
        ]);
        opts.target_model = Some(ModelHandle::new("anthropic", "claude-opus-4-8"));

        let fixed = build_request_body(&frozen, &opts);
        let messages = fixed["messages"].as_array().unwrap();
        assert_eq!(messages.len(), 2);
        assert!(messages.iter().all(|message| {
            message["content"]
                .as_array()
                .is_some_and(|content| !content.is_empty())
        }));
    }

    #[test]
    fn deduped_append_prompt_keeps_one_anthropic_system_entry() {
        let frozen = anthropic_apikey_frozen_config("claude-test");
        let old_way = build_request_body(
            &frozen,
            &opts(vec![
                system_message("system rules"),
                user_message("first question"),
                system_message("system rules"),
                user_message("second question"),
            ]),
        );
        let deduped = build_request_body(
            &frozen,
            &opts(vec![
                system_message("system rules"),
                user_message("first question"),
                user_message("second question"),
            ]),
        );

        assert_eq!(old_way["system"].as_array().unwrap().len(), 2);
        assert_eq!(deduped["system"].as_array().unwrap().len(), 1);
    }

    #[test]
    fn deduped_append_prompt_preserves_oauth_identity_lead_plus_one_system_entry() {
        let frozen = anthropic_frozen_config("claude-test");
        let deduped = build_request_body(
            &frozen,
            &opts(vec![
                system_message("system rules"),
                user_message("first question"),
                user_message("second question"),
            ]),
        );
        let system = deduped["system"].as_array().unwrap();

        assert_eq!(
            system.len(),
            2,
            "identity lead plus one user-supplied system entry"
        );
        assert_eq!(system[1]["text"], Value::String("system rules".into()));
    }

    fn reasoning_tool_step(n: usize) -> [Message; 2] {
        let call_id = ToolCallId(format!("toolu_{n}"));
        [
            Message::assistant_from(
                vec![
                    ContentBlock::Reasoning {
                        text: format!("thinking before tick {n}").into(),
                        signature: Some(format!("sig-{n}").into()),
                    },
                    ContentBlock::ToolCall(broca_protocol::content::ToolCall {
                        thought_signature: None,
                        provider_state: None,
                        tool_call_id: call_id.clone(),
                        tool_name: "tick".into(),
                        input: json!({ "n": n }).into(),
                    }),
                ],
                ModelHandle::new("anthropic", "claude-opus-4-8"),
            ),
            Message {
                turn_system: false,
                tool_addition: None,
                cache_prefix_blocks: None,
                origin: None,
                ordinal: None,
                tags: Default::default(),
                role: Role::Tool,
                content: vec![ContentBlock::ToolResult(
                    broca_protocol::content::ToolResult {
                        tool_call_id: call_id,
                        output: ToolOutput::Text {
                            text: format!("tick {n}").into(),
                        },
                        cut: None,
                        provider_error_code: None,
                        refused: false,
                        is_error: false,
                    },
                )],
            },
        ]
    }

    /// Render every request of a tool loop in which each assistant message reasons and calls
    /// a tool, as the run loop would: request k carries steps 1..k-1.
    fn tool_loop_requests(frozen: &FrozenRenderConfig, steps: usize) -> Vec<Value> {
        let mut prompt = vec![
            system_message("system rules"),
            user_message("earlier question"),
            Message::assistant_from(
                vec![
                    ContentBlock::Reasoning {
                        text: "earlier turn thinking".into(),
                        signature: Some("sig-earlier".into()),
                    },
                    ContentBlock::Text {
                        text: "earlier answer".into(),
                    },
                ],
                ModelHandle::new("anthropic", "claude-opus-4-8"),
            ),
            user_message("call tick until told to stop"),
        ];
        let mut requests = Vec::new();
        for n in 1..=steps {
            let mut request = opts(prompt.clone());
            request.target_model = Some(ModelHandle::new("anthropic", "claude-opus-4-8"));
            requests.push(build_request_body(frozen, &request));
            prompt.extend(reasoning_tool_step(n));
        }
        requests
    }

    /// Under the keep-all scope every assistant message keeps its thinking, INCLUDING the
    /// earlier turn's -- the renderer never strips thinking by position. So each step's prefix
    /// through its last assistant message is byte-identical in the next step, and the earlier
    /// turn's thinking is still present in the final request.
    #[test]
    fn keep_all_scope_keeps_each_step_prefix_and_the_earlier_turn_thinking() {
        let frozen = anthropic_frozen_config("claude-opus-4-8");
        assert!(matches!(
            frozen.reasoning,
            ReasoningPolicy::AnthropicInterleaved { .. }
        ));
        let requests = tool_loop_requests(&frozen, 6);
        for (k, pair) in requests.windows(2).enumerate() {
            let (this, next) = (&pair[0], &pair[1]);
            assert_eq!(this["system"], next["system"]);
            assert_eq!(this["tools"], next["tools"]);
            let this_messages = this["messages"].as_array().unwrap();
            let next_messages = next["messages"].as_array().unwrap();
            let last_assistant = this_messages
                .iter()
                .rposition(|m| m["role"] == "assistant")
                .unwrap();
            let prefix = serde_json::to_vec(&this_messages[..=last_assistant]).unwrap();
            let next_prefix = serde_json::to_vec(&next_messages[..=last_assistant]).unwrap();
            assert!(
                prefix == next_prefix,
                "step {} messages through its last assistant message changed bytes in step {}",
                k + 1,
                k + 2
            );
        }

        // Every assistant message kept its thinking: the earlier turn plus steps 1..=5.
        let last = requests.last().unwrap()["messages"].as_array().unwrap();
        let thinking_messages = last
            .iter()
            .filter(|m| {
                m["content"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|block| block["type"] == "thinking")
            })
            .count();
        assert_eq!(
            thinking_messages, 6,
            "the earlier turn plus steps 1..=5 all keep their thinking under keep-all"
        );
        assert!(serde_json::to_string(last)
            .unwrap()
            .contains("earlier turn thinking"));
    }

    /// Render every request of a conversation with TWO user turns, each followed by a tool
    /// loop in which every assistant message reasons and calls a tool, as the run loop would:
    /// request k carries steps 1..k-1. The second user message carries text (not tool
    /// results), so it starts a fresh tool loop -- the boundary a per-loop scope strips
    /// across. `first_steps` steps follow the first user turn, `second_steps` the second.
    fn two_user_turn_requests(
        frozen: &FrozenRenderConfig,
        first_steps: usize,
        second_steps: usize,
    ) -> Vec<Value> {
        let target = ModelHandle::new("anthropic", "claude-opus-4-8");
        let mut prompt = vec![
            system_message("system rules"),
            user_message("first user turn"),
        ];
        let mut requests = Vec::new();
        let mut n = 0;
        for _ in 0..first_steps {
            n += 1;
            let mut request = opts(prompt.clone());
            request.target_model = Some(target.clone());
            requests.push(build_request_body(frozen, &request));
            prompt.extend(reasoning_tool_step(n));
        }
        // A real user message (text, not tool results) opens the second turn.
        prompt.push(user_message("second user turn"));
        for _ in 0..second_steps {
            n += 1;
            let mut request = opts(prompt.clone());
            request.target_model = Some(target.clone());
            requests.push(build_request_body(frozen, &request));
            prompt.extend(reasoning_tool_step(n));
        }
        requests
    }

    /// Every request's message prefix, up to and including its last assistant message, must be
    /// byte-identical to the same-length prefix of the final (longest) request. Returns the
    /// first offending request when the prefix moved, so a caller can assert either direction.
    fn first_unstable_prefix(requests: &[Value]) -> Option<usize> {
        let reference = requests.last().unwrap()["messages"].as_array().unwrap();
        for (k, request) in requests.iter().enumerate() {
            let messages = request["messages"].as_array().unwrap();
            let Some(last_assistant) = messages.iter().rposition(|m| m["role"] == "assistant")
            else {
                // The very first request precedes any assistant message; nothing to pin yet.
                continue;
            };
            let prefix = serde_json::to_vec(&messages[..=last_assistant]).unwrap();
            let reference_prefix = serde_json::to_vec(&reference[..=last_assistant]).unwrap();
            if prefix != reference_prefix {
                return Some(k);
            }
        }
        None
    }

    /// The prompt cache can only be read at a later step if everything an earlier step sent, up
    /// to its last assistant message, is sent again byte-for-byte later. Under the keep-all
    /// scope every assistant message keeps its thinking forever, so this holds for every
    /// request -- across the user-turn boundary too, where an earlier tool loop's assistant
    /// messages are compared against the final request of the SECOND loop.
    #[test]
    fn keep_all_scope_prefix_is_byte_stable_across_two_user_turns() {
        let frozen = anthropic_frozen_config("claude-opus-4-8");
        assert!(matches!(
            frozen.reasoning,
            ReasoningPolicy::AnthropicInterleaved { .. }
        ));
        let requests = two_user_turn_requests(&frozen, 4, 4);
        // The final request must carry both loops' assistant messages, so the comparison
        // reaches back across the second user turn.
        let final_messages = requests.last().unwrap()["messages"].as_array().unwrap();
        let thinking = final_messages
            .iter()
            .filter(|m| {
                m["content"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|block| block["type"] == "thinking")
            })
            .count();
        assert_eq!(
            thinking, 7,
            "steps 1..=7 all echo thinking in the final request"
        );
        assert_eq!(
            first_unstable_prefix(&requests),
            None,
            "every request's prefix through its last assistant message is byte-stable"
        );
    }

    #[test]
    fn anthropic_stream_normalizer_flushes_final_record_ending_in_bare_cr() {
        let mut normalizer = AnthropicStreamNormalizer {
            sse: SseDecoder::default(),
            inner: AnthropicNormalizer::new(StepId(1)),
            transformations_unmeasured: false,
        };
        let p1 = normalizer.push(b"event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"type\":\"message\",\"role\":\"assistant\",\"content\":[],\"model\":\"claude-3-5-sonnet\",\"stop_reason\":null,\"stop_sequence\":null,\"usage\":{\"input_tokens\":10,\"output_tokens\":1}}}\n\n").unwrap();
        assert!(!p1.is_empty());
        let p2 = normalizer
            .push(b"event: message_stop\r\ndata: {\"type\":\"message_stop\"}\r\r")
            .unwrap();
        assert!(p2.is_empty());
        let final_events = normalizer.finish().unwrap();
        assert!(final_events.iter().any(|e| matches!(
            e,
            NormalizedEvent::Control(broca_protocol::ProviderControl::Finished { .. })
        )));
    }
}

#[cfg(test)]
mod append_only_tests;
