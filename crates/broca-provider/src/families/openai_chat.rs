//! The OpenAI Chat Completions wire family — `/v1/chat/completions`.
//!
//! The big bucket and the long-tail unlocker: most "OpenAI-compatible" providers
//! speak this grammar with only config differences. It is deliberately the FIRST
//! family after Anthropic, because it is the MOST different grammar — proving the
//! `WireFamily`/`ProviderSpec`/`Policies` seam generalizes here means it generalizes.
//!
//! Differences from Anthropic Messages (all handled as data/policy, no provider
//! branches):
//!  - the system prompt is a LEADING `role:"system"` message, not a top-level field;
//!  - a tool call lives in `assistant.tool_calls[]` as
//!    `{id, type:"function", function:{name, arguments}}`, and `arguments` is a
//!    JSON-encoded STRING, not an object;
//!  - a tool result is a `role:"tool"` message with `tool_call_id` + string content;
//!  - tools are `{type:"function", function:{name, description, parameters}}` (the
//!    schema key is `parameters`, not `input_schema`);
//!  - the output-token limit field is `max_tokens` or `max_completion_tokens`
//!    (a typed policy);
//!  - the stream is delta-accumulated (`choices[].delta`) with index-keyed
//!    tool-call argument fragments, ends with a `[DONE]` sentinel, and has no
//!    in-band terminal event — the assembled message is emitted on `finish()`.

use crate::spec::WireFamilyId;
use broca_protocol::wire_node::Node;
use broca_protocol::{
    content::{
        AssistantMessage, ContentBlock, EncryptedReasoningFormat, FinishReason, Message, Role,
        ToolCall, ToolOutput,
    },
    display::DisplayEvent,
    error::{ErrorClass, ProviderError},
    ids::{MessageId, ToolCallId},
    provider::{NormalizedEvent, ProviderControl},
    request::{CallOptions, Tool, ToolChoice},
    usage::Usage,
    StepId,
};
use serde_json::{json, Value};
use std::borrow::Cow;

use crate::families::{
    apply_generation_controls, merge_inclusive_input_tokens,
    merge_inclusive_input_tokens_with_writes, TextRun,
};
use crate::normalize::classify_error_with_status_defaults;
use crate::policy::{ReasoningEchoFormat, ReasoningEchoPolicy, ReasoningEchoTurns, UsagePolicy};
use crate::sse::SseDecoder;
use crate::wire::{
    AuthHandle, CacheClass, FrozenRenderConfig, HttpMethod, HttpRequest, NormalizeError,
    StreamNormalizer, WireFamily, MOONSHOT_HOUR_RETENTION,
};

/// The default base URL (no `base_url` override). The `/chat/completions` path is
/// appended; an OpenAI-compatible provider supplies its own base (e.g.
/// `https://api.deepseek.com/v1`) via `FrozenRenderConfig.base_url`.
const DEFAULT_BASE_URL: &str = "https://api.openai.com/v1";

/// The OpenAI Chat Completions family. Stateless — per-run config is in the frozen
/// render config passed to each method.
pub struct OpenAiChat;

impl WireFamily for OpenAiChat {
    fn shape(&self, frozen: &FrozenRenderConfig, opts: &CallOptions) -> Value {
        self.shape_with_provenance(frozen, opts, None)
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

    fn render_with_provenance(
        &self,
        frozen: &FrozenRenderConfig,
        opts: &CallOptions,
        provenance: Option<&mut broca_protocol::render_provenance::RenderProvenance>,
    ) -> Vec<u8> {
        with_request_body(frozen, None, opts, None, provenance, |body| {
            body.canonical_bytes()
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
            body.canonical_bytes()
        })
    }

    fn shape_with_media(
        &self,
        frozen: &FrozenRenderConfig,
        opts: &CallOptions,
        payloads: &[crate::media_render::InlineMedia<'_>],
    ) -> Value {
        self.shape_with_media_and_provenance(frozen, opts, payloads, None)
    }

    fn shape_with_media_and_provenance(
        &self,
        frozen: &FrozenRenderConfig,
        opts: &CallOptions,
        payloads: &[crate::media_render::InlineMedia<'_>],
        provenance: Option<&mut broca_protocol::render_provenance::RenderProvenance>,
    ) -> Value {
        crate::media_render::tracked(frozen, payloads, provenance, |media, provenance| {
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

    fn render_with_media_and_provenance(
        &self,
        frozen: &FrozenRenderConfig,
        opts: &CallOptions,
        payloads: &[crate::media_render::InlineMedia<'_>],
        provenance: Option<&mut broca_protocol::render_provenance::RenderProvenance>,
    ) -> Vec<u8> {
        crate::media_render::tracked(frozen, payloads, provenance, |media, provenance| {
            with_request_body(
                frozen,
                None,
                opts,
                frozen.media.as_ref().map(|_| media),
                provenance,
                |body| body.canonical_bytes(),
            )
        })
    }

    fn endpoint(
        &self,
        frozen: &FrozenRenderConfig,
        auth: &AuthHandle,
        body: Vec<u8>,
    ) -> HttpRequest {
        let mut headers = crate::opencode_go::request_headers(frozen);
        headers.extend([
            ("content-type".to_string(), "application/json".to_string()),
            ("accept".to_string(), "application/json".to_string()),
        ]);
        match auth {
            AuthHandle::Bearer(token) => {
                headers.push(("authorization".to_string(), format!("Bearer {token}")));
            }
            AuthHandle::ApiKeyHeader { header, value } => {
                headers.push((header.clone(), value.clone()));
            }
            AuthHandle::Headers(hs) => headers.extend(hs.iter().cloned()),
            AuthHandle::None => {}
        }
        // The base URL is config (an OpenAI-compatible provider points the same
        // family at its own host); the `/chat/completions` path is the family's.
        let base = frozen.base_url.as_deref().unwrap_or(DEFAULT_BASE_URL);
        let url = format!("{}/chat/completions", base.trim_end_matches('/'));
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
        Box::new(
            OpenAiChatNormalizer::new(step_id, frozen.usage)
                .with_arrival_order(frozen.arrival_order)
                .with_reasoning_echo(frozen.reasoning_echo)
                // The body renders the token-limit field from this same value.
                .with_max_output_tokens(frozen.max_output_tokens)
                .with_frozen_wire_mode(frozen)
                .with_moonshot_writes(frozen),
        )
    }
}

// ───────────────────────── request body ─────────────────────────

/// Hands `use_body` the request body, its messages written as nodes that borrow the prompt's
/// content. Every other member is small and is shaped as one JSON object. The body only lives
/// inside this call, because the options the step prepares from `opts` live here too.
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
    let opts = view.as_ref();
    let owned_name_map;
    let name_map = match shared_name_map {
        Some(name_map) => name_map,
        None => {
            owned_name_map = crate::tool_name_alias::map_for(frozen, &opts.tools, &opts.prompt);
            &owned_name_map
        }
    };
    let messages = convert_messages_with_provenance(
        &opts.prompt,
        frozen.reasoning_echo.or(frozen
            .reasoning_content_required
            .then_some(ReasoningEchoPolicy::DEEPSEEK)),
        frozen.tool_call_content_empty_string,
        frozen.opencode_go_reasoning_signature,
        name_map,
        media,
        provenance,
    );

    let mut body = json!({
        "model": frozen.wire_model_id,
        "stream": true,
        // OpenAI-compatible servers only append the final usage-only chunk when the
        // request opts in. Without this, some providers stream a clean answer but report
        // zero tokens at step/run finish.
        "stream_options": { "include_usage": true },
    });
    // The output-token limit field name is a typed policy (max_tokens vs
    // max_completion_tokens for reasoning models).
    body[frozen.token_limit_field.key()] = json!(frozen.max_output_tokens);
    // A caller's reasoning variant, resolved at admission from the model's catalog options.
    if let Some(crate::variant::FrozenVariant {
        request: crate::variant::VariantRequest::OpenAiChat { effort },
        ..
    }) = &frozen.variant
    {
        body["reasoning_effort"] = json!(effort);
    }
    if frozen.opencode_go_qwen_thinking {
        // Pi's Go Qwen routes send enable_thinking even when reasoning is turned off.
        body["enable_thinking"] = json!(frozen.variant.is_some());
    }
    if frozen.opencode_go_deepseek_thinking {
        // DeepSeek Go routes require an explicit thinking mode on every turn.
        body["thinking"] = json!({
            "type": if frozen.variant.is_some() { "enabled" } else { "disabled" }
        });
    }

    if !opts.tools.is_empty() {
        body["tool_choice"] = convert_tool_choice(&opts.tool_choice, name_map);
    }
    apply_generation_controls(
        body.as_object_mut()
            .expect("OpenAI Chat request body must stay a JSON object"),
        opts,
        "temperature",
        "top_p",
        Some("stop"),
    );
    apply_prompt_cache_hints(&mut body, frozen);
    if let Some(cache_key) = &frozen.prompt_cache_key {
        body["prompt_cache_key"] = Value::String(cache_key.clone());
    }
    // The caller's service tier, set only where the admitted provider maps a tier to this field
    // (first-party OpenAI and xAI); never for the OpenAI-compatible long tail. Absent leaves
    // the body exactly as before the field existed.
    if let Some(service_tier) = &frozen.service_tier {
        body["service_tier"] = Value::String(service_tier.clone());
    }
    crate::structured_output::finish(frozen, &mut body, &mut [], "");
    let Value::Object(rest) = body else {
        unreachable!("the OpenAI Chat body is built as an object");
    };
    let mut members: Vec<(Cow<'_, str>, Node<'_>)> = rest
        .into_iter()
        .map(|(key, value)| (Cow::Owned(key), Node::value(value)))
        .collect();
    if !opts.tools.is_empty() {
        let tools = opts
            .tools
            .iter()
            .map(|tool| {
                convert_tool(
                    tool,
                    name_map,
                    frozen.moonshot_schema_types,
                    crate::tool_schema_patterns::drops_patterns(frozen, tool),
                )
            })
            .collect();
        members.push(("tools".into(), Node::Array(tools)));
    }
    members.push(("messages".into(), Node::Array(messages)));
    use_body(&Node::Object(members))
}

fn apply_prompt_cache_hints(body: &mut Value, frozen: &FrozenRenderConfig) {
    let Some(cache) = &frozen.cache else {
        return;
    };
    let CacheClass::Hints {
        cache_key,
        retention,
    } = &cache.class
    else {
        return;
    };
    // On OpenCode Go's Kimi K2.6 route, omit the 24-hour prompt-cache hint and its cache key.
    if frozen.opencode_go_long_cache_retention_unsupported && retention.as_deref() == Some("24h") {
        return;
    }
    body["prompt_cache_key"] = Value::String(cache_key.clone());
    // Moonshot's paid API takes a cache lifetime as `prompt_cache_options`, in place of OpenAI's
    // `prompt_cache_retention`. `implicit` is the only mode it has.
    if frozen.asks_moonshot_hour() {
        body["prompt_cache_options"] =
            json!({ "mode": "implicit", "ttl": MOONSHOT_HOUR_RETENTION });
        return;
    }
    if let Some(retention) = retention
        .as_deref()
        .and_then(crate::cache_hints::openai_prompt_cache_retention_wire_value)
    {
        body["prompt_cache_retention"] = Value::String(retention.to_owned());
    }
}

/// Count user rows and the last row of each contiguous tool-result group strictly after the
/// first history difference, without drawing a second body for the preview.
/// Chat's conversion emits one row per non-tool message, and one per result for tool messages.
/// Without native media there is no synthetic follow-up user row at the seam. Tool-name alias
/// changes affect payloads, not these row positions. A fit check can still reject the joined
/// request, and structured schema placement can depend on the appended messages; leave those
/// cases to the full renderer.
pub fn appended_endings_after(
    frozen: &FrozenRenderConfig,
    opts: &CallOptions,
    input: &[Message],
    candidate: &broca_core::request_shape::RequestShape,
    change: &broca_core::request_shape::Difference,
) -> Option<usize> {
    if frozen.family_id != WireFamilyId::OpenAiChat
        || frozen.structured_output.is_some()
        || opts.media_fit.managed()
        || broca_core::media_provenance::find_supplied_media(&opts.prompt).is_some()
        || broca_core::media_provenance::find_supplied_media(input).is_some()
    {
        return None;
    }
    let rows = |message: &Message| {
        if message.turn_system || message.tool_addition.is_some() {
            return None;
        }
        let count = if message.role == Role::Tool {
            message
                .content
                .iter()
                .filter(|block| matches!(block, ContentBlock::ToolResult(_)))
                .count()
        } else {
            1
        };
        Some(count)
    };
    let mut at = candidate.messages.len();
    let mut count = change.endings_after;
    let mut tool_end = None;
    let mut at_seam = true;
    for message in input {
        let n = rows(message)?;
        if n == 0 {
            continue;
        }
        if message.role == Role::Tool {
            if at_seam && at.checked_sub(1).is_some_and(|last| last > change.at) {
                for tail in opts.prompt.iter().rev() {
                    if rows(tail)? != 0 {
                        // The final history ending moves to the last result in the new group.
                        count = count.checked_sub(usize::from(tail.role == Role::Tool))?;
                        break;
                    }
                }
            }
            tool_end = Some(at + n - 1);
        } else {
            count += usize::from(tool_end.take().is_some_and(|end| end > change.at));
            count += usize::from(message.role == Role::User && at > change.at);
        }
        at += n;
        at_seam = false;
    }
    Some(count + usize::from(tool_end.is_some_and(|end| end > change.at)))
}

fn convert_messages_with_provenance<'a>(
    prompt: &'a [Message],
    reasoning_echo: Option<ReasoningEchoPolicy>,
    tool_call_content_empty_string: bool,
    opencode_go: bool,
    name_map: &crate::tool_name_alias::ToolNameMap,
    media: Option<&crate::media_render::MediaRender<'_>>,
    mut provenance: Option<&mut broca_protocol::render_provenance::RenderProvenance>,
) -> Vec<Node<'a>> {
    let mut out = Vec::new();
    let mut follow_up = Vec::new();
    let mut follow_up_origins = Vec::new();
    for m in prompt {
        // Finish every result in a parallel tool round before inserting a synthetic user turn.
        if m.role != Role::Tool && !follow_up.is_empty() {
            if let Some(sink) = provenance.as_deref_mut() {
                sink.record_message(out.len(), None);
                for (start, end, ordinal) in follow_up_origins.drain(..) {
                    sink.record_parts(out.len(), start, end, ordinal);
                }
            }
            out.push(follow_up_message(std::mem::take(&mut follow_up)));
        }
        let origin_start = provenance.as_ref().map(|_| out.len());
        match m.role {
            Role::System if m.tool_addition.is_some() => {
                out.push(crate::turn_system::tool_addition::render(
                    m.tool_addition.as_ref().unwrap(),
                    name_map,
                ))
            }
            Role::System => out.push(Node::object([
                ("role", Node::str("system")),
                ("content", text_content(&m.content)),
            ])),
            Role::User => out.push(Node::object([
                ("role", Node::str("user")),
                ("content", user_text_content(&m.content, media)),
            ])),
            Role::Assistant => out.push(convert_assistant(
                m,
                reasoning_echo,
                tool_call_content_empty_string,
                opencode_go,
                name_map,
            )),
            Role::Tool => {
                for b in &m.content {
                    if let ContentBlock::ToolResult(tr) = b {
                        let part_start = provenance.as_ref().map(|_| follow_up.len());
                        out.push(Node::object([
                            ("role", Node::str("tool")),
                            ("tool_call_id", Node::str(&tr.tool_call_id.0)),
                            ("content", tool_output_with_media(tr, media, &mut follow_up)),
                        ]));
                        if let Some(start) = part_start.filter(|start| *start < follow_up.len()) {
                            follow_up_origins.push((start, follow_up.len(), m.ordinal));
                        }
                    }
                }
            }
        }
        if let Some((sink, start)) = provenance.as_deref_mut().zip(origin_start) {
            sink.record_messages(start, out.len(), m.ordinal);
        }
    }
    if !follow_up.is_empty() {
        if let Some(sink) = provenance {
            sink.record_message(out.len(), None);
            for (start, end, ordinal) in follow_up_origins {
                sink.record_parts(out.len(), start, end, ordinal);
            }
        }
        out.push(follow_up_message(follow_up));
    }
    out
}

/// The user message that carries a tool round's media, which a tool message can't.
fn follow_up_message<'a>(content: Vec<Value>) -> Node<'a> {
    Node::object([
        ("role", Node::str("user")),
        ("content", Node::value(Value::Array(content))),
    ])
}

fn tool_output_with_media<'a>(
    result: &'a broca_protocol::ToolResult,
    media: Option<&crate::media_render::MediaRender<'_>>,
    follow_up: &mut Vec<Value>,
) -> Node<'a> {
    let (ToolOutput::Parts { parts }, Some(media)) = (&result.output, media) else {
        // The two outputs that carry their text as it is are written from the message, not
        // copied.
        return match &result.output {
            ToolOutput::Text { text } => Node::str(text),
            ToolOutput::Json { value } => Node::str(value.text()),
            output => Node::string(output.model_text()),
        };
    };
    let grammar = super::openai_media::Grammar::Chat;
    let mut text = Vec::new();
    let mut blocks = Vec::new();
    for part in parts {
        match part {
            broca_protocol::ToolOutputPart::Text { text: part } => text.push(part.clone()),
            broca_protocol::ToolOutputPart::Media { media: reference } => {
                let reason = match grammar.block(
                    reference,
                    Some(media),
                    true,
                    crate::media_profile::MediaCarrier::FollowUpUserMessage,
                ) {
                    Ok(block) => {
                        blocks.push(block);
                        broca_protocol::MediaMarkerReason::Carrier
                    }
                    Err(reason) => reason,
                };
                text.push(
                    broca_protocol::content::media_not_shown_marker(reference, reason).into(),
                );
            }
        }
    }
    if !blocks.is_empty() {
        follow_up.push(grammar.text(&format!("Media from tool call {}:", result.tool_call_id.0)));
        follow_up.extend(blocks);
    }
    Node::string(text.join("\n"))
}

/// An assistant turn: text content (or null) + any tool calls. Reasoning blocks are
/// dropped for the default OpenAI-Chat shape. Under DeepSeek's echo policy,
/// EVERY assistant turn carries `reasoning_content`: the stored reasoning text verbatim, or `""`
/// when the turn has none -- with tool calls or without.
///
/// DeepSeek's thinking-mode guide says a request with `tools` must pass `reasoning_content` back
/// for all previous assistant turns, including turns without a tool call. Leaving it out does not
/// fail immediately, which is why this was once believed optional, but measured on a production
/// DeepSeek session it costs the model its reasoning:
///  - a recorded request with no `reasoning_content` counted about 37k more prompt tokens than
///    its bytes hold, with the prompt cache warm and with the first byte changed (cache cold)
///    alike: DeepSeek restored each turn's thinking from its own store;
///  - the same request with every tool-call id renamed was refused HTTP 400 "The
///    `reasoning_content` in the thinking mode must be passed back to the API.": the store is
///    keyed by DeepSeek's own tool-call ids, and without a match the request is invalid;
///  - the step after a new user message counted fewer tokens than a smaller earlier body: the
///    thinking from before that message was no longer restored.
///
/// So without the echo every turn boundary drops the model's earlier reasoning, and a run resumed
/// after DeepSeek's store expires is refused. Sending the text ourselves makes the request
/// complete on its own.
///
/// No renderer_version bump: resumed runs restore their recorded policy or legacy scalar flag,
/// including an absent flag. New provider defaults therefore cannot move old request bytes.
///
/// When `tool_call_content_empty_string` is set (ollama OpenAI-compat), a text-less turn uses
/// `"content": ""` instead of `null`.
fn convert_assistant<'a>(
    m: &'a Message,
    reasoning_echo: Option<ReasoningEchoPolicy>,
    tool_call_content_empty_string: bool,
    opencode_go: bool,
    name_map: &crate::tool_name_alias::ToolNameMap,
) -> Node<'a> {
    let mut text = TextRun::default();
    let mut reasoning = TextRun::default();
    let mut opencode_go_reasoning = false;
    let mut tool_calls: Vec<Node<'a>> = Vec::new();
    let reasoning_is_only_shown = m.reasoning_is_only_shown();
    for b in &m.content {
        match b {
            ContentBlock::Reasoning { .. } if reasoning_is_only_shown => {}
            ContentBlock::Text { text: t } | ContentBlock::TextWithState { text: t, .. } => {
                text.push(Cow::Borrowed(t))
            }
            ContentBlock::Reasoning { text, .. }
                if reasoning_echo
                    .is_some_and(|p| p.format == ReasoningEchoFormat::ReasoningContent) =>
            {
                reasoning.push(Cow::Borrowed(text));
            }
            ContentBlock::Reasoning { text, signature }
                if opencode_go && signature.as_deref() == Some("reasoning") =>
            {
                reasoning.push(Cow::Borrowed(text));
                opencode_go_reasoning = true;
            }
            ContentBlock::ToolCall(tc) => tool_calls.push(Node::object([
                ("id", Node::str(&tc.tool_call_id.0)),
                ("type", Node::str("function")),
                (
                    "function",
                    Node::object([
                        (
                            "name",
                            Node::string(name_map.wire_name(&tc.tool_name).to_owned()),
                        ),
                        // OpenAI wants the arguments as a JSON-encoded STRING: the input's
                        // JSON text, which is what serializing the input writes.
                        ("arguments", Node::str(tc.input.text())),
                    ]),
                ),
            ])),
            // Structured continuation state is handled separately under its own format tag;
            // tool results never belong in an assistant message.
            _ => {}
        }
    }
    let mut msg: Vec<(Cow<'a, str>, Node<'a>)> = vec![("role".into(), Node::str("assistant"))];
    // OpenAI requires `content` present; it is null when the turn is only tool calls (unless
    // the provider opts into an empty string for that case).
    let content = if text.is_empty() {
        // The quirk is NOT scoped to tool-call turns, though it was written that way. What the
        // opted-in providers reject is `content: null` at all, and an assistant turn can be
        // empty with no tool calls: a step that bills output tokens and assembles neither text
        // nor a call. That turn is durable, replay carries it into the next episode, and the
        // continuation was rendered with a bare `{"role":"assistant","content":null}` --
        // rejected 400 "invalid message content type: <nil>", so the whole next episode died
        // on a turn the model produced. Found in production: 32 completed OpenAI-Chat episodes
        // hold a genuinely empty assistant turn, and all 5 that were ever continued failed
        // with exactly that 400.
        //
        // No renderer_version bump. Bytes move only for a provider that opted into the quirk,
        // and only for the empty-turn shape whose every previous render was refused by the
        // provider -- so no run that ever worked renders differently, and the failure mode of
        // not bumping is a resumed run that now succeeds where it used to 400.
        if tool_call_content_empty_string {
            Node::str("")
        } else {
            Node::value(Value::Null)
        }
    } else {
        text.take()
    };
    msg.push(("content".into(), content));
    let has_tool_calls = !tool_calls.is_empty();
    if has_tool_calls {
        msg.push(("tool_calls".into(), Node::Array(tool_calls)));
    }
    // Coverage belongs to the frozen policy, not the current turn's contents. Scalar APIs
    // receive an empty string when no reasoning was stored; OpenRouter omits missing details.
    if let Some(policy) =
        reasoning_echo.filter(|p| p.turns == ReasoningEchoTurns::EveryAssistant || has_tool_calls)
    {
        match policy.format {
            ReasoningEchoFormat::ReasoningContent => {
                msg.push(("reasoning_content".into(), reasoning.take()));
            }
            ReasoningEchoFormat::OpenRouterDetails => {
                if let Some((key, value)) = openrouter_details(m) {
                    msg.push((key.into(), Node::value(value)));
                }
            }
        }
    } else if opencode_go_reasoning {
        // OpenCode Go's OpenAI-compatible endpoint expects Pi's `reasoning` signature as
        // `reasoning_content` on the next request, rather than under the original field name.
        msg.push(("reasoning_content".into(), reasoning.take()));
    }
    Node::Object(msg)
}

/// OpenRouter: "pass the reasoning_details array back ... without any modifications".
/// https://openrouter.ai/docs/guides/best-practices/reasoning-tokens#preserving-reasoning-blocks
/// The format tag prevents encrypted gateway state from becoming another API's signed thinking.
/// The member to echo, when the message holds any.
fn openrouter_details(message: &Message) -> Option<(&'static str, Value)> {
    let mut details = Vec::new();
    let mut reasoning = String::new();
    for block in &message.content {
        if let ContentBlock::RedactedReasoning {
            data,
            provider_format: Some(EncryptedReasoningFormat::OpenRouter),
        } = block
        {
            if let Ok(envelope) = serde_json::from_str::<Value>(data) {
                if let Some(text) = envelope.get("reasoning").and_then(Value::as_str) {
                    reasoning.push_str(text);
                }
                if let Some(items) = envelope.get("reasoning_details").and_then(Value::as_array) {
                    details.extend(items.iter().cloned());
                }
            }
        }
    }
    if !details.is_empty() {
        Some(("reasoning_details", Value::Array(details)))
    } else if !reasoning.is_empty() {
        // OpenRouter also documents the scalar field for models returning only raw strings.
        Some(("reasoning", Value::String(reasoning)))
    } else {
        None
    }
}

// Preserve user block boundaries without changing the legacy scalar form for one text block.
fn user_text_content<'a>(
    blocks: &'a [ContentBlock],
    media: Option<&crate::media_render::MediaRender<'_>>,
) -> Node<'a> {
    let text_part =
        |text: &'a str| Node::object([("type", Node::str("text")), ("text", Node::str(text))]);
    if blocks
        .iter()
        .any(|block| matches!(block, ContentBlock::Media(_)))
    {
        return Node::Array(
            blocks
                .iter()
                .filter_map(|block| match block {
                    ContentBlock::Text { text } | ContentBlock::TextWithState { text, .. } => {
                        Some(text_part(text))
                    }
                    ContentBlock::Media(reference) => {
                        let grammar = super::openai_media::Grammar::Chat;
                        Some(Node::value(
                            grammar
                                .block(
                                    reference,
                                    media,
                                    false,
                                    crate::media_profile::MediaCarrier::Native,
                                )
                                .unwrap_or_else(|reason| grammar.marker(reference, reason)),
                        ))
                    }
                    ContentBlock::Reasoning { .. }
                    | ContentBlock::RedactedReasoning { .. }
                    | ContentBlock::ToolCall(_)
                    | ContentBlock::ToolResult(_) => None,
                    // Anthropic's server-side fallback handoff means nothing to this family's API: dropped.
                    ContentBlock::ProviderFallback { .. } | ContentBlock::ProviderItem { .. } => {
                        None
                    }
                })
                .collect(),
        );
    }
    let texts: Vec<&'a str> = blocks
        .iter()
        .filter_map(|block| match block {
            ContentBlock::Text { text } | ContentBlock::TextWithState { text, .. } => {
                Some(text.as_str())
            }
            _ => None,
        })
        .collect();
    if texts.len() > 1 {
        Node::Array(texts.into_iter().map(text_part).collect())
    } else {
        text_content(blocks)
    }
}

/// The text of `blocks`' text blocks, joined: borrowed when a single block holds it all.
fn text_content(blocks: &[ContentBlock]) -> Node<'_> {
    let mut run = TextRun::default();
    for b in blocks {
        if let ContentBlock::Text { text } | ContentBlock::TextWithState { text, .. } = b {
            run.push(Cow::Borrowed(text));
        }
    }
    run.take()
}

/// `type_enums` adds a `type` to each typeless `enum` node of the schema, for providers whose
/// validator refuses such a node (see `crate::tool_schema_enum_types`). `drop_patterns` removes
/// its `pattern` keywords, for providers that misread them (see `crate::tool_schema_patterns`).
fn convert_tool<'a>(
    t: &'a Tool,
    name_map: &'a crate::tool_name_alias::ToolNameMap,
    type_enums: bool,
    drop_patterns: bool,
) -> Node<'a> {
    let parameters = if type_enums {
        let mut typed = t.input_schema.parse();
        crate::tool_schema_enum_types::add_enum_types(&mut typed);
        if drop_patterns {
            crate::tool_schema_patterns::remove_patterns(&mut typed);
        }
        Node::value(typed)
    } else if drop_patterns {
        crate::tool_schema_patterns::without_patterns(&t.input_schema)
    } else {
        Node::Json(&t.input_schema)
    };
    Node::object([
        ("type", Node::str("function")),
        (
            "function",
            Node::object([
                ("name", Node::str(name_map.wire_name(&t.name))),
                ("description", Node::str(&t.description)),
                ("parameters", parameters),
            ]),
        ),
    ])
}

fn convert_tool_choice(tc: &ToolChoice, name_map: &crate::tool_name_alias::ToolNameMap) -> Value {
    match tc {
        ToolChoice::Auto => json!("auto"),
        ToolChoice::None => json!("none"),
        ToolChoice::Required => json!("required"),
        ToolChoice::Tool { name } => {
            json!({ "type": "function", "function": { "name": name_map.wire_name(name) } })
        }
    }
}

// ───────────────────────── stream normalizer ─────────────────────────

/// An in-progress tool call assembled from streamed deltas. The provider's `index`
/// identifies the current call when an id is absent; a non-empty id can open another
/// ordered entry when it conflicts with the latest call at that index, and so can the start of
/// another call under the same id ([`Self::is_followed_by`]).
#[derive(Default)]
struct ToolCallBuf {
    index: u64,
    id: String,
    name: String,
    arguments: String,
}

impl ToolCallBuf {
    /// Whether a delta that names this call by its id or index starts another one. A provider may
    /// repeat the name in every delta of a call. So the same name starts a call only when it
    /// brings a new JSON object after a complete one.
    fn is_followed_by(&self, name: &str, arguments: &str) -> bool {
        if name.is_empty() || self.name.is_empty() {
            return false;
        }
        name != self.name
            || (arguments.trim_start().starts_with('{')
                && self.arguments.trim_end().ends_with('}')
                && serde_json::from_str::<serde::de::IgnoredAny>(&self.arguments).is_ok())
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReplyPart {
    Reasoning,
    Text,
}

/// Streaming normalizer for one OpenAI chat completion (= one step). OpenAI streams
/// `choices[0].delta` fragments; content and refusal text accumulate in source order,
/// and tool-call argument fragments normally accumulate by index (id+name arrive in the
/// first fragment, `arguments`
/// stream as string fragments). Some OpenAI-compatible providers reuse an index for
/// parallel calls, so non-empty ids take precedence over that index when they differ. Others give
/// two calls one id. They stay two calls, and the run answers the second with an error.
/// The assembled message is emitted on `finish()` (EOF), after either a non-null
/// finish reason or the `[DONE]` sentinel confirms the response completed. Usage is
/// taken from the optional trailing usage chunk.
pub struct OpenAiChatNormalizer {
    /// How to tell a cache write's lifetime, on Moonshot's paid API only.
    moonshot_writes: Option<MoonshotWrites>,
    response_evidence: Option<crate::normalize::SharedResponseEvidence>,
    display_parts: crate::display_parts::DisplayParts,
    arrival_order: bool,
    first_part: Option<ReplyPart>,
    arguments_guard: crate::wire::ToolArgsGuard,
    step_id: StepId,
    sse: SseDecoder,
    message_id: Option<MessageId>,
    reasoning: String,
    openrouter: bool,
    reasoning_details: Vec<Value>,
    text: String,
    saw_refusal: bool,
    tool_calls: Vec<ToolCallBuf>,
    usage: Usage,
    /// The last `completion_tokens` a reasoning-separate stream reported, kept for a later
    /// usage object that carries only the reasoning count.
    visible_output: Option<u64>,
    usage_policy: UsagePolicy,
    finish_reason: Option<FinishReason>,
    /// The provider's `finish_reason`, verbatim, for naming an output-ceiling cut.
    raw_finish_reason: Option<String>,
    /// The output cap the request was rendered with, when known.
    max_output_tokens: Option<u32>,
    started: bool,
    terminal_observed: bool,
    emitted_final: bool,
    /// The chunks' top-level `service_tier`, verbatim; the last non-null value wins. OpenAI and
    /// xAI put it on every chunk; servers that don't report one (or send `null`) leave it `None`.
    service_tier_used: Option<String>,
    /// The model a route serves the fast mode at, when the request went to it.
    mode_model: Option<String>,
    logical_twin_level: Option<broca_protocol::LogicalServiceTier>,
    /// `fast` once a chunk names [`Self::mode_model`] as the model that served the step.
    speed_used: Option<String>,
}

/// Moonshot's usage object counts written tokens without saying how long they are kept. Its
/// response headers do, and without them the lifetime the request asked for does: one hour under
/// the run's frozen policy, five minutes when the request names none. None of this holds on the
/// Kimi coding plan, which ignores the requested lifetime, so its writes name none.
#[derive(Debug, Clone, Copy)]
struct MoonshotWrites {
    asked_hour: bool,
    header_5m: Option<u64>,
    header_1h: Option<u64>,
}

impl MoonshotWrites {
    /// `written` tokens as (five-minute, one-hour) counts that sum to it. `None` when the headers
    /// disagree with the total: then neither lifetime is known.
    fn split(self, written: u64) -> Option<(u64, u64)> {
        let (five, hour) = match (self.header_5m, self.header_1h) {
            (Some(five), Some(hour)) => (five, hour),
            (Some(five), None) => (five, written.checked_sub(five)?),
            (None, Some(hour)) => (written.checked_sub(hour)?, hour),
            (None, None) if self.asked_hour => (0, written),
            (None, None) => (written, 0),
        };
        (five.checked_add(hour) == Some(written)).then_some((five, hour))
    }
}

impl OpenAiChatNormalizer {
    pub fn new(step_id: StepId, usage_policy: UsagePolicy) -> Self {
        Self {
            moonshot_writes: None,
            response_evidence: None,
            display_parts: Default::default(),
            arrival_order: false,
            first_part: None,
            arguments_guard: Default::default(),
            step_id,
            sse: SseDecoder::for_content_family(crate::content_progress::ContentFamily::Chat),
            message_id: None,
            reasoning: String::new(),
            openrouter: false,
            reasoning_details: Vec::new(),
            text: String::new(),
            saw_refusal: false,
            tool_calls: Vec::new(),
            usage: Usage::default(),
            visible_output: None,
            usage_policy,
            finish_reason: None,
            raw_finish_reason: None,
            max_output_tokens: None,
            started: false,
            terminal_observed: false,
            emitted_final: false,
            service_tier_used: None,
            mode_model: None,
            logical_twin_level: None,
            speed_used: None,
        }
    }

    /// A request sent to the model a route serves a mode at (`FrozenRenderConfig::wire_mode`,
    /// such as Kimi's `-highspeed` twin) was served at that mode when the response names that
    /// model: it serves nothing else. Its step then reports the speed, as Anthropic reports fast
    /// mode in its usage. A response naming another model reports none.
    pub fn with_wire_mode(mut self, wire_model_id: &str, mode: Option<&str>) -> Self {
        self.mode_model = mode
            .and_then(crate::service_tier::tier_for_mode)
            .filter(|tier| *tier == crate::service_tier::ServiceTier::Priority)
            .map(|_| wire_model_id.to_owned());
        self
    }

    fn with_moonshot_writes(mut self, frozen: &FrozenRenderConfig) -> Self {
        self.moonshot_writes = frozen.on_moonshot_paid_api().then(|| MoonshotWrites {
            asked_hour: frozen.asks_moonshot_hour(),
            header_5m: None,
            header_1h: None,
        });
        self
    }

    fn with_frozen_wire_mode(mut self, frozen: &FrozenRenderConfig) -> Self {
        if frozen.service_tier_applied.is_none() {
            return self.with_wire_mode(&frozen.wire_model_id, frozen.wire_mode.as_deref());
        }
        self.logical_twin_level = crate::service_tier::levels::frozen_twin_level(frozen);
        if self.logical_twin_level.is_some() {
            self.mode_model = Some(frozen.wire_model_id.clone());
        }
        self
    }

    fn observe_twin(&mut self, response: &Value) {
        let Some(level) = self.logical_twin_level else {
            return;
        };
        if let Some(model) = response.get("model").and_then(Value::as_str) {
            self.speed_used =
                (Some(model) == self.mode_model.as_deref()).then(|| level.as_str().into());
        }
        if let Some(evidence) = &self.response_evidence {
            evidence
                .lock()
                .unwrap()
                .speed_used
                .clone_from(&self.speed_used);
        }
    }

    /// Record the rendered output cap so an output-ceiling error can name it.
    pub fn with_max_output_tokens(mut self, max_output_tokens: u32) -> Self {
        self.max_output_tokens = Some(max_output_tokens);
        self
    }

    pub fn with_reasoning_echo(mut self, policy: Option<ReasoningEchoPolicy>) -> Self {
        self.openrouter =
            policy.is_some_and(|p| p.format == ReasoningEchoFormat::OpenRouterDetails);
        self
    }

    fn with_arrival_order(mut self, enabled: bool) -> Self {
        self.arrival_order = enabled;
        self
    }

    /// Calls always use group 2. In an arrival-ordered reply the first non-call block to start
    /// takes group 0, even if an earlier call already streamed in position 0 and must move.
    fn reply_key(&mut self, part: ReplyPart) -> (u64, u64) {
        let first = if self.arrival_order {
            *self.first_part.get_or_insert(part)
        } else {
            ReplyPart::Reasoning
        };
        (u64::from(part != first), 0)
    }

    fn handle_chunk(
        &mut self,
        v: &Value,
        out: &mut Vec<NormalizedEvent>,
    ) -> Result<(), NormalizeError> {
        if let Some(evidence) = &self.response_evidence {
            let mut evidence = evidence.lock().unwrap();
            evidence.record_starts(out.len());
            evidence.observe_response(v);
        }

        if let Some(error) = openai_chat_stream_error(v) {
            self.observe_error_response(v);
            out.push(NormalizedEvent::Control(ProviderControl::Error {
                error,
                retries_used: 0,
            }));
            return Ok(());
        }

        if !self.started {
            self.started = true;
            if let Some(id) = v.get("id").and_then(Value::as_str) {
                self.message_id = Some(MessageId(id.to_owned()));
            }
            out.push(NormalizedEvent::Control(ProviderControl::StreamStart {
                warnings: Vec::new(),
            }));
            out.push(NormalizedEvent::Control(ProviderControl::StepStarted {
                step_id: self.step_id,
            }));
        }

        if let Some(tier) = v.get("service_tier").and_then(Value::as_str) {
            self.service_tier_used = Some(tier.to_owned());
        }
        if self.logical_twin_level.is_none() {
            if let (Some(mode_model), Some(served)) =
                (&self.mode_model, v.get("model").and_then(Value::as_str))
            {
                self.speed_used = (served == mode_model).then(|| "fast".to_owned());
            }
        }

        // A trailing usage-only chunk has `choices: []` + a `usage` object.
        if let Some(u) = v.get("usage").filter(|u| !u.is_null()) {
            self.merge_usage(u);
        }
        self.observe_twin(v);

        let choice = match v
            .get("choices")
            .and_then(|c| c.as_array())
            .and_then(|a| a.first())
        {
            Some(c) => c,
            None => return Ok(()),
        };

        if let Some(fr) = choice.get("finish_reason").and_then(Value::as_str) {
            self.finish_reason = Some(map_finish_reason(fr));
            if let Some(evidence) = &self.response_evidence {
                evidence.lock().unwrap().finish_reason = self.finish_reason;
            }
            self.raw_finish_reason = Some(fr.to_owned());
            self.terminal_observed = true;
        }

        let delta = match choice.get("delta") {
            Some(d) => d,
            None => return Ok(()),
        };
        let mid = self
            .message_id
            .clone()
            .unwrap_or_else(|| MessageId(String::new()));

        if self.openrouter {
            if let Some(details) = delta.get("reasoning_details").and_then(Value::as_array) {
                self.reasoning_details.extend(details.iter().cloned());
                if !details.is_empty() {
                    let key = self.reply_key(ReplyPart::Reasoning);
                    self.display_parts
                        .reserve(key, "openai_chat", self.step_id, out);
                }
            }
        }
        let reasoning_key = if self.openrouter {
            "reasoning"
        } else {
            "reasoning_content"
        };
        if let Some(reasoning) = delta.get(reasoning_key).and_then(Value::as_str) {
            if !reasoning.is_empty() {
                self.reasoning.push_str(reasoning);
                let key = self.reply_key(ReplyPart::Reasoning);
                self.display_parts.delta(
                    key,
                    DisplayEvent::ReasoningDelta {
                        mid: None,
                        part: None,
                        message_id: mid.clone(),
                        delta: reasoning.to_owned(),
                    },
                    "openai_chat",
                    self.step_id,
                    out,
                );
            }
        }

        if let Some(content) = delta.get("content").and_then(Value::as_str) {
            if !content.is_empty() {
                self.text.push_str(content);
                let key = self.reply_key(ReplyPart::Text);
                self.display_parts.delta(
                    key,
                    DisplayEvent::TextDelta {
                        mid: None,
                        part: None,
                        message_id: mid.clone(),
                        tool_call_id: None,
                        delta: content.to_owned(),
                    },
                    "openai_chat",
                    self.step_id,
                    out,
                );
            }
        }

        if let Some(refusal) = delta.get("refusal").and_then(Value::as_str) {
            self.saw_refusal = true;
            if !refusal.is_empty() {
                self.text.push_str(refusal);
                let key = self.reply_key(ReplyPart::Text);
                self.display_parts.delta(
                    key,
                    DisplayEvent::TextDelta {
                        mid: None,
                        part: None,
                        message_id: mid.clone(),
                        tool_call_id: None,
                        delta: refusal.to_owned(),
                    },
                    "openai_chat",
                    self.step_id,
                    out,
                );
            }
        }

        if let Some(tcs) = delta.get("tool_calls").and_then(|t| t.as_array()) {
            for tc in tcs {
                // A delta without an index belongs to the first call.
                let index = tc.get("index").and_then(Value::as_u64).unwrap_or(0);
                let id = tc
                    .get("id")
                    .and_then(Value::as_str)
                    .filter(|id| !id.is_empty());
                let function = |member: &str| {
                    tc.get("function")
                        .and_then(|function| function.get(member))
                        .and_then(Value::as_str)
                };
                let name = function("name").unwrap_or_default();
                let arguments = function("arguments");
                let slot = self.tool_call_slot(index, id, name, arguments.unwrap_or_default());
                self.display_parts
                    .reserve((2, slot as u64), "openai_chat", self.step_id, out);
                let buf = &mut self.tool_calls[slot];
                if let Some(id) = id {
                    buf.id = id.to_owned();
                }
                if !name.is_empty() {
                    buf.name = name.to_owned();
                }
                if let Some(args) = arguments {
                    buf.arguments.push_str(args);
                    self.arguments_guard.stream(
                        slot as u64,
                        &buf.id,
                        &buf.name,
                        &buf.arguments,
                        args,
                    );
                    let tcid = ToolCallId(buf.id.clone());
                    self.display_parts.delta(
                        (2, slot as u64),
                        DisplayEvent::ToolInputDelta {
                            mid: None,
                            part: None,
                            tool_call_id: tcid,
                            tool_name: crate::normalize::known_name(&buf.name),
                            delta: args.to_owned(),
                        },
                        "openai_chat",
                        self.step_id,
                        out,
                    );
                }
            }
        }

        Ok(())
    }

    /// The position of the call that a delta continues or starts.
    fn tool_call_slot(
        &mut self,
        index: u64,
        id: Option<&str>,
        name: &str,
        arguments: &str,
    ) -> usize {
        let calls = &self.tool_calls;
        let same_index = calls.iter().rposition(|call| call.index == index);
        let continued = match id {
            None => same_index,
            // By the protocol the index says which call a delta belongs to. So a tool named under
            // an index that no call has yet is another call, also with the id of an earlier one:
            // taken for that one, it would give it arguments that the model meant for this call.
            _ if same_index.is_none() && !name.is_empty() => None,
            // The id wins over a wrong index. Where two calls have the same id, the index tells
            // them apart. An id can also arrive after the first delta of its call.
            Some(id) => calls
                .iter()
                .rposition(|call| call.id == id && call.index == index)
                .or_else(|| calls.iter().rposition(|call| call.id == id))
                .or_else(|| same_index.filter(|slot| calls[*slot].id.is_empty())),
        };
        if let Some(slot) = continued.filter(|slot| !calls[*slot].is_followed_by(name, arguments)) {
            return slot;
        }
        self.tool_calls.push(ToolCallBuf {
            index,
            ..ToolCallBuf::default()
        });
        self.tool_calls.len() - 1
    }

    fn merge_usage(&mut self, u: &Value) {
        let g = |k: &str| u.get(k).and_then(Value::as_u64);
        let prompt_details = u.get("prompt_tokens_details");
        let cached = prompt_details
            .and_then(|d| d.get("cached_tokens"))
            .and_then(Value::as_u64)
            // DeepSeek's prompt total already includes its top-level cache-hit count.
            //
            // PROVENANCE: this field name comes from a bug report, not from a wire capture taken
            // here. No fixture in tests/fixtures/ carries it; the coverage below is an inline
            // test whose JSON was written from the same report that motivated the parse. So the
            // parser and its test share one belief and cannot disagree with each other -- if the
            // real field is spelled differently, or appears only in some response class, both are
            // wrong together and nothing in this repo would say so.
            //
            // Production has barely exercised it either: 6 deepseek facts total at the time of
            // writing. Closing this needs a captured response, not a better-constructed fixture,
            // which would only restate the belief more confidently.
            .or_else(|| g("prompt_cache_hit_tokens"));
        // PROVENANCE, same caveat as the cache-hit field above: `cache_write_tokens`
        // (OpenRouter) has no captured fixture here and is covered only by an inline test
        // written from the same report that motivated the parse. `cache_creation_input_tokens`
        // (Alibaba) does appear in one fixture, so it is the better-evidenced of the two.
        //
        // Reading a zero here is also uninformative on its own: broca's whole corpus shows
        // cache-write present only under EXPLICIT markers and absent under automatic prefix
        // caching, so absence is the normal shape for most providers rather than a signal.
        //
        // MEASURED NEGATIVE RESULT, and it is why the absent arm below stays an `Option` rather
        // than collapsing to 0. An external contributor mined 288,327 assistant messages from a
        // foreign harness corpus looking for the MISSING-KEY shape -- a response omitting the
        // cache-write key entirely while reporting cache reads -- and did not find it. Every
        // provider in that corpus either reports the class or omits the whole details object.
        //
        // So the branch distinguishing "key absent" from "key present and zero" is currently
        // exercised by NO observed traffic, here or there. It is kept because the distinction is
        // free and the cost of being wrong is asymmetric: collapsing absent to 0 would make an
        // unreported class indistinguishable from a reported zero, permanently and silently,
        // across every provider added later. Recorded rather than removed so the next reader
        // knows it is unexercised BY MEASUREMENT rather than by oversight.
        //
        // Reopen if a provider is seen reporting cache reads with the write key absent: that is
        // the observation this note says has never been made.
        // PLACEMENT, and it is why this looks in two places rather than one.
        //
        // `cache_creation_input_tokens` is ANTHROPIC'S spelling, and anthropic reports it at
        // the TOP LEVEL of its usage object rather than inside a prompt-details sub-object.
        // A gateway speaking openai-chat shape can carry it either way, and looking only
        // under `prompt_tokens_details` would miss the top-level form SILENTLY -- no error,
        // no zero to notice, just a counter that never appears.
        //
        // Downstream evidence that this is the live shape rather than a hypothetical:
        // alibaba-token-plan shows 110,711,808 cached-read tokens across 743 events and has
        // never once reported a write. The cache is demonstrably being populated and nothing
        // counts what filled it, which is what a wrong-placement lookup produces.
        //
        // Widening is safe in the direction that matters: a nested key still wins, and both
        // names are unambiguous cache-write counters wherever they appear. If the count stays
        // zero after this, the placement hypothesis is dead and "the provider does not report
        // it" is what remains -- which turns an unanswerable question into a measurement.
        let at = |k: &str| {
            prompt_details
                .and_then(|d| d.get(k))
                .and_then(Value::as_u64)
                .or_else(|| u.get(k).and_then(Value::as_u64))
        };
        // INCLUSIVE, SO SUBTRACTED: both spellings of the cache-write count are part of
        // `prompt_tokens`, exactly like `cached_tokens`, so each must come out of fresh input or
        // every written token is counted twice -- once as fresh input, once as a cache write.
        //
        // `cache_write_tokens` (OpenAI, OpenRouter): measured live on 2026-09-28 against metered
        // chat completions with `gpt-6-luna` and one ~3.2k-token prompt. The writing call
        // reported prompt_tokens 3173 with cache_write_tokens 3170 and total_tokens 3177 (prompt
        // plus 4 completion), and the reading call prompt_tokens 3173 with cached_tokens 3170.
        // The openai-python type lists it in the prompt-token breakdown ("The unadjusted number
        // of prompt tokens written to cache"), and OpenRouter's documented example (prompt 194,
        // write 100, total 196) fits the same reading.
        //
        // `cache_creation_input_tokens` (Alibaba / DashScope Model Studio) counts inside
        // `prompt_tokens` too, per the provider's own documentation:
        //
        // - Context Cache (<https://www.alibabacloud.com/help/en/model-studio/context-cache>),
        //   explicit-cache usage example: the first request reports prompt_tokens 2174 with cache
        //   creation 2156 and cache hits 0, and the next request reports prompt_tokens 2174 with
        //   creation 0 and hits 2156. The same page computes uncached input as prompt_tokens
        //   minus creation minus hits, and its FAQ says tokens after the cache marker count in
        //   the input total but in neither creation nor hits. Billing treats creation (about
        //   125% of input), hits (10%) and the rest (standard) as three prices for ONE token
        //   class, not as charges on top of each other.
        // - Chat Completions reference
        //   (<https://www.alibabacloud.com/help/en/model-studio/qwen-api-via-openai-chat-completions>):
        //   `total_tokens = prompt_tokens + completion_tokens`, and
        //   `cache_creation_input_tokens` is listed as a detail OF `prompt_tokens`.
        //
        // WHEN BOTH SPELLINGS APPEAR, `cache_write_tokens` wins and the two are never added:
        // they name the same counter, so summing them would report one write twice. A response
        // carrying both is a gateway translating between spellings, not a provider counting two
        // separate kinds of writes.
        //
        // A later usage object that leaves the write out (a trailing usage-only chunk) keeps
        // the write an earlier object reported for this completion, and takes it out of fresh
        // input again: the counters are cumulative, so the write didn't go away, and counting it
        // as fresh too would report more input than the prompt held.
        let written = at("cache_write_tokens")
            .or_else(|| at("cache_creation_input_tokens"))
            .or(self.usage.cache_write_tokens);
        match written {
            Some(written) => merge_inclusive_input_tokens_with_writes(
                &mut self.usage,
                g("prompt_tokens"),
                cached,
                Some(written),
            ),
            None => merge_inclusive_input_tokens(&mut self.usage, g("prompt_tokens"), cached),
        }
        if let Some(writes) = self.moonshot_writes {
            let split = self
                .usage
                .cache_write_tokens
                .and_then(|written| writes.split(written));
            self.usage.cache_write_5m_tokens = split.map(|(five, _)| five);
            self.usage.cache_write_1h_tokens = split.map(|(_, hour)| hour);
        }
        let completion = g("completion_tokens");
        let reasoning = u
            .get("completion_tokens_details")
            .and_then(|d| d.get("reasoning_tokens"))
            .and_then(Value::as_u64);
        if let Some(x) = reasoning {
            self.usage.reasoning_tokens = Some(x);
        }
        match self.usage_policy {
            UsagePolicy::OpenAiUsageReasoningSeparate => {
                // Live xAI traffic falsifies inclusive completion semantics in one turn: the
                // prompt "Think briefly, then reply with exactly: ok" produced
                // `completion_tokens = 1` beside `reasoning_tokens = 21`. Canonical reasoning
                // is a subset of output, so xAI's sibling counts must be added; otherwise
                // reasoning exceeds output immediately.
                if let Some(completion) = completion {
                    self.visible_output = Some(completion);
                }
                if completion.is_some() || reasoning.is_some() {
                    self.usage.output_tokens = broca_protocol::usage::sum_reported(
                        self.visible_output,
                        self.usage.reasoning_tokens,
                    );
                }
            }
            _ => {
                if let Some(x) = completion {
                    self.usage.output_tokens = Some(x);
                }
            }
        }
        if let Some(evidence) = &self.response_evidence {
            evidence.lock().unwrap().observe_usage(u, self.usage);
        }
    }

    fn step_finished(&mut self, finish_reason: FinishReason) -> NormalizedEvent {
        NormalizedEvent::Control(ProviderControl::StepFinished {
            raw_finish_reason: self.raw_finish_reason.take(),
            step_id: self.step_id,
            usage: self.usage,
            finish_reason,
            service_tier_used: self.service_tier_used.clone(),
            speed_used: self.speed_used.clone(),
            // No non-Anthropic family reports a server-side fallback or per-model usage.
            served_model: None,
            usage_iterations: None,
        })
    }

    fn assemble_message(
        &mut self,
        out: &mut Vec<NormalizedEvent>,
    ) -> Result<AssistantMessage, NormalizeError> {
        for buf in &self.tool_calls {
            self.arguments_guard
                .terminal(&buf.id, &buf.name, &buf.arguments);
        }
        let mut content = Vec::new();
        let mut keys = Vec::new();
        if !self.reasoning.is_empty() || (self.openrouter && !self.reasoning_details.is_empty()) {
            keys.push(self.reply_key(ReplyPart::Reasoning));
        }
        if !self.text.is_empty() {
            keys.push(self.reply_key(ReplyPart::Text));
        }
        if self.openrouter && (!self.reasoning.is_empty() || !self.reasoning_details.is_empty()) {
            content.push(ContentBlock::RedactedReasoning {
                data: serde_json::to_string(&json!({
                    "reasoning": std::mem::take(&mut self.reasoning),
                    "reasoning_details": std::mem::take(&mut self.reasoning_details),
                }))
                .expect("reasoning envelope is JSON")
                .into(),
                provider_format: Some(EncryptedReasoningFormat::OpenRouter),
            });
        } else if !self.reasoning.is_empty() {
            content.push(ContentBlock::Reasoning {
                text: std::mem::take(&mut self.reasoning).into(),
                signature: None,
            });
        }
        if !self.text.is_empty() {
            content.push(ContentBlock::Text {
                text: std::mem::take(&mut self.text).into(),
            });
        }
        // The text and reasoning accumulators stay whole. Only their two positions can swap.
        if self.first_part == Some(ReplyPart::Text) && content.len() == 2 {
            content.swap(0, 1);
        }
        // Tool arguments are parsed here, from `finish()` at EOF, which is after the chunk that
        // carried `finish_reason`. So a `length` finish is already known when a buffer fails to
        // parse, and it proves the ceiling cut the call rather than the stream being malformed.
        let ceiling = (self.finish_reason == Some(FinishReason::Length))
            .then_some(self.raw_finish_reason.as_deref())
            .flatten()
            .map(|provider_stop_reason| crate::wire::CeilingStop {
                provider_stop_reason,
                max_output_tokens: self.max_output_tokens,
                output_tokens: self.usage.output_tokens,
            });
        for (slot, buf) in std::mem::take(&mut self.tool_calls).into_iter().enumerate() {
            let input =
                self.arguments_guard
                    .decode(&buf.id, &buf.arguments, &buf.name, ceiling, false)?;
            content.push(ContentBlock::ToolCall(ToolCall {
                tool_call_id: ToolCallId(buf.id),
                tool_name: buf.name,
                input: input.into(),
                thought_signature: None,
                provider_state: None,
            }));
            keys.push((2, slot as u64));
        }
        self.display_parts
            .retain(&keys, "openai_chat", self.step_id, out);
        Ok(AssistantMessage {
            message_id: self.message_id.clone().unwrap_or(MessageId(String::new())),
            content,
        })
    }
}

impl StreamNormalizer for OpenAiChatNormalizer {
    fn observe_response_headers(&mut self, headers: &crate::wire::ResponseHeaders) {
        if let Some(writes) = &mut self.moonshot_writes {
            let count = |name| {
                headers
                    .get(name)
                    .and_then(|value| value.trim().parse().ok())
            };
            writes.header_5m = count("msh-usage-cache-write-tokens-5m");
            writes.header_1h = count("msh-usage-cache-write-tokens-1h");
        }
    }
    fn observe_error_response(&mut self, response: &Value) {
        if self.response_evidence.is_none() {
            return;
        }
        let previous = self.usage;
        if let Some(usage) = response.get("usage") {
            self.merge_usage(usage);
        }
        self.usage = previous;
        if let Some(evidence) = &self.response_evidence {
            evidence.lock().unwrap().observe_response(response);
        }
        self.observe_twin(response);
    }
    fn set_response_evidence(&mut self, evidence: crate::normalize::SharedResponseEvidence) {
        self.response_evidence = Some(evidence);
    }
    fn content_progress(&self) -> broca_protocol::provider::ContentProgress {
        self.sse.content_progress()
    }
    fn push(&mut self, chunk: &[u8]) -> Result<Vec<NormalizedEvent>, NormalizeError> {
        if self.emitted_final {
            return Ok(Vec::new());
        }
        let mut out = Vec::new();
        let payloads = self.sse.push_parsed(chunk)?;
        if self.sse.saw_done() {
            self.terminal_observed = true;
        }
        for payload in payloads {
            self.handle_chunk(payload.value()?, &mut out)?;
            if self.arguments_guard.fired() {
                self.terminal_observed = true;
                self.finish_reason = Some(FinishReason::Length);
                out.extend(self.finish()?);
                break;
            }
        }
        Ok(out)
    }

    fn progress_marker(&self) -> u64 {
        self.sse.data_records()
    }

    fn last_event_type(&self) -> Option<&str> {
        self.sse.last_event_type()
    }

    /// `[DONE]` is the stream's last word: the SSE decoder delivers nothing after it, so the
    /// step it ends is whole even if the body then fails instead of closing cleanly. A finish
    /// reason alone is not enough, since a usage chunk may still follow it.
    fn step_ended(&self) -> bool {
        self.sse.saw_done()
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

    fn finish(&mut self) -> Result<Vec<NormalizedEvent>, NormalizeError> {
        let mut out = Vec::new();
        if !self.arguments_guard.fired() {
            for payload in self.sse.flush_parsed()? {
                self.handle_chunk(payload.value()?, &mut out)?;
            }
        }
        if self.sse.saw_done() {
            self.terminal_observed = true;
        }
        if self.emitted_final || !self.started {
            return Ok(out);
        }
        if !self.terminal_observed {
            // A body that ended before the stream's terminal chunk was cut in transit, not
            // decoded wrongly: assemble nothing, and the transport's completion check reports
            // the missing step as a transport fault, as it does for every other family.
            return Ok(out);
        }
        self.emitted_final = true;
        let finish_reason = match self.finish_reason {
            Some(FinishReason::Stop) | None if self.saw_refusal => FinishReason::ContentFilter,
            Some(finish_reason) => finish_reason,
            None => FinishReason::Other,
        };
        if finish_reason == FinishReason::Error {
            // The provider says that it broke the answer off. Without a message and `Finished`
            // the transport asks again, as for a stream that was cut in transit.
            out.push(self.step_finished(finish_reason));
            return Ok(out);
        }
        let message = self.assemble_message(&mut out)?;
        let finish_reason = if self.arguments_guard.fired() {
            FinishReason::Length
        } else {
            finish_reason
        };
        out.extend(self.arguments_guard.events(&self.response_evidence));
        out.extend([
            NormalizedEvent::Control(ProviderControl::AssistantMessage { message }),
            self.step_finished(finish_reason),
            NormalizedEvent::Control(ProviderControl::Finished {
                usage: self.usage,
                finish_reason,
                retries_used: 0,
            }),
        ]);
        Ok(out)
    }
}

fn openai_chat_stream_error(envelope: &Value) -> Option<ProviderError> {
    let error = envelope.get("error")?.as_object()?;
    let code = error.get("code").and_then(Value::as_str);
    let error_type = error.get("type").and_then(Value::as_str);
    // OpenRouter's mid-stream error puts the upstream HTTP status in a numeric `code` and its
    // typed reason in `metadata.error_type`.
    let metadata_type = error
        .get("metadata")
        .and_then(|metadata| metadata.get("error_type"))
        .and_then(Value::as_str);
    // An exhausted prepaid balance is about the credential, not this request: relabel it so the
    // run's terminal names the credential and routing stops using it.
    let provider_code = if crate::normalize::openai_billing_exhausted(code, error_type) {
        Some(broca_protocol::error::BILLING_EXHAUSTED)
    } else {
        code.or(error_type).or(metadata_type)
    };
    let status = error_status(error, envelope);
    let retry_after_secs = retry_after_secs(error, envelope);
    let message = error
        .get("message")
        .and_then(Value::as_str)
        .unwrap_or("OpenAI Chat stream reported an error")
        .to_owned();
    // A prompt that is too long is recognized as it is over HTTP, before any generic code.
    let overflow_code = crate::normalize::context_overflow_code(
        WireFamilyId::OpenAiChat,
        provider_code,
        &message,
        status,
    );
    // A stated status classifies the error as the same refusal over HTTP would be. Without one,
    // a code or type the shared table knows keeps its class (an `invalid_request_error` type
    // with an unfamiliar code is still a request fault), and any other code follows the
    // Responses stream rule: transient unless known to be unrecoverable.
    let class = match status {
        _ if overflow_code.is_some() => ErrorClass::ContextOverflow,
        Some(_) => classify_error_with_status_defaults(provider_code, status),
        None => crate::normalize::classify_error(provider_code, None)
            .or_else(|| crate::normalize::classify_error(error_type, None))
            .unwrap_or_else(|| crate::normalize::openai_stream_error_class(provider_code)),
    };
    let provider_code = overflow_code.or(provider_code);

    Some(ProviderError {
        provider_details: None,
        cause: None,
        provider_subcode: None,
        refusal: None,
        class,
        message,
        status,
        retry_after_secs,
        provider_code: provider_code.map(str::to_owned),
        resets_at_ms: None,
        resets_at_source: None,
        limit_window: None,
        account_ref: None,
        credential_id: None,
        affordable_max_tokens: None,
        account_continue: None,
        media_failure: None,
        pool_reset: None,
    })
}

fn error_status(error: &serde_json::Map<String, Value>, envelope: &Value) -> Option<u16> {
    ["status", "status_code"]
        .into_iter()
        .find_map(|key| {
            error
                .get(key)
                .or_else(|| envelope.get(key))
                .and_then(|value| {
                    value
                        .as_u64()
                        .and_then(|status| u16::try_from(status).ok())
                        .or_else(|| value.as_str()?.parse::<u16>().ok())
                })
        })
        // OpenRouter's numeric `code` is the upstream HTTP status. Only the error-status range
        // is read that way, so a provider's own numeric code is never taken for a status.
        .or_else(|| {
            error
                .get("code")
                .and_then(Value::as_u64)
                .and_then(|code| u16::try_from(code).ok())
                .filter(|code| (400..600).contains(code))
        })
}

fn retry_after_secs(error: &serde_json::Map<String, Value>, envelope: &Value) -> Option<f64> {
    for source in [Some(error), envelope.as_object()].into_iter().flatten() {
        for key in ["retry_after_secs", "retry_after", "retryAfter"] {
            if let Some(seconds) = source.get(key).and_then(nonnegative_number_or_string) {
                return Some(seconds);
            }
        }
        for key in ["retry_after_ms", "retryAfterMs"] {
            if let Some(milliseconds) = source.get(key).and_then(nonnegative_number_or_string) {
                return Some(milliseconds / 1_000.0);
            }
        }
    }
    None
}

fn number_or_string(value: &Value) -> Option<f64> {
    value
        .as_f64()
        .or_else(|| value.as_str()?.parse::<f64>().ok())
        .filter(|value| value.is_finite())
}

fn nonnegative_number_or_string(value: &Value) -> Option<f64> {
    number_or_string(value).filter(|value| *value >= 0.0)
}

fn map_finish_reason(fr: &str) -> FinishReason {
    match fr {
        // DeepSeek (the first two) and Z.ai document these for an answer they had to break off.
        // They come on a 200 stream, where an HTTP status can't say it any more.
        "insufficient_system_resource" | "aborted" | "network_error" => FinishReason::Error,
        "stop" => FinishReason::Stop,
        "length" => FinishReason::Length,
        "tool_calls" | "function_call" => FinishReason::ToolCalls,
        "content_filter" => FinishReason::ContentFilter,
        _ => FinishReason::Other,
    }
}

#[cfg(test)]
mod openai_chat_cache_write_tests {
    use super::OpenAiChatNormalizer;
    use serde_json::json;

    /// EXERCISE THE CACHE-WRITE EXTRACTION, WHICH PRODUCTION HAS NEVER EXERCISED.
    ///
    /// This family reads two cache-write spellings, and downstream those have produced a
    /// nonzero measurement EXACTLY ZERO TIMES: 21,432 openai rows, 1,625 alibaba-token-plan
    /// and 6 openrouter -- the two gateways the extra spelling was added for -- all zero.
    /// So "the parser reads both spellings" was a claim about SOURCE. A defect that read a
    /// key into a local which never reached the output would produce the same all-zero
    /// table and survive the same inspection, because its only evidence is an absence.
    ///
    /// Input-determined, so no provider capture is needed to assert what the parser does
    /// with a body it is handed.
    /// Both SPELLINGS and both PLACEMENTS. The anthropic-spelled key is reported by anthropic
    /// at the top level of the usage object, so a gateway can carry it either way and a
    /// nested-only lookup misses the top-level form silently.
    #[test]
    fn cache_write_extraction_fires_at_the_top_level_as_well_as_nested() {
        for key in ["cache_write_tokens", "cache_creation_input_tokens"] {
            let mut n =
                OpenAiChatNormalizer::new(super::StepId(1), crate::policy::UsagePolicy::default());
            n.merge_usage(&json!({
                "prompt_tokens": 100,
                "completion_tokens": 5,
                key: 23,
                "prompt_tokens_details": { "cached_tokens": 80 },
            }));
            assert_eq!(
                n.usage.cache_write_tokens,
                Some(23),
                "the top-level `{key}` placement was not read"
            );
        }
    }

    /// A NESTED key still wins over a top-level one, so widening cannot change what a
    /// provider that already reported correctly produces.
    #[test]
    fn a_nested_cache_write_still_takes_precedence_over_a_top_level_one() {
        let mut n =
            OpenAiChatNormalizer::new(super::StepId(1), crate::policy::UsagePolicy::default());
        n.merge_usage(&json!({
            "prompt_tokens": 100,
            "completion_tokens": 5,
            "cache_write_tokens": 99,
            "prompt_tokens_details": { "cached_tokens": 80, "cache_write_tokens": 17 },
        }));
        assert_eq!(
            n.usage.cache_write_tokens,
            Some(17),
            "the nested value must win"
        );
    }

    /// A write on Moonshot's paid API names its lifetime from the response headers, else from the
    /// lifetime the run froze. The two counts always sum to the reported total, or are both absent.
    #[test]
    fn a_kimi_write_names_its_lifetime() {
        use crate::wire::{CacheClass, CachePolicy, ResponseHeaders, WireFamily as _};
        const FIVE: &str = "Msh-Usage-Cache-Write-Tokens-5m";
        const HOUR: &str = "Msh-Usage-Cache-Write-Tokens-1h";
        let usage =
            |paid: bool, hour_policy: bool, headers: &[(&str, &str)], written: Option<u64>| {
                let mut frozen = crate::families::openai_chat_frozen_config("k3.1-pro");
                frozen.moonshot_schema_types = true;
                let paid_api = "https://api.moonshot.ai/v1";
                let plan = "https://api.kimi.ai/coding/v1";
                frozen.base_url = Some(if paid { paid_api } else { plan }.into());
                frozen.cache = hour_policy.then(|| CachePolicy {
                    version: 1,
                    class: CacheClass::Hints {
                        cache_key: "k".into(),
                        retention: Some(super::MOONSHOT_HOUR_RETENTION.into()),
                    },
                });
                let mut n = super::OpenAiChat.normalizer(&frozen, super::StepId(1));
                n.observe_response_headers(&ResponseHeaders::new(headers.iter().copied()));
                let mut details = json!({ "cached_tokens": 10 });
                if let Some(written) = written {
                    details["cache_write_tokens"] = json!(written);
                }
                let chunks = [
                    json!({"id": "c", "choices": [{"index": 0, "delta": {"content": "OK"},
                    "finish_reason": "stop"}]}),
                    json!({"id": "c", "choices": [], "usage": {"prompt_tokens": 100,
                    "completion_tokens": 1, "prompt_tokens_details": details}}),
                ];
                let mut events = Vec::new();
                for chunk in chunks {
                    events.extend(n.push(format!("data: {chunk}\n\n").as_bytes()).unwrap());
                }
                events.extend(n.push(b"data: [DONE]\n\n").unwrap());
                events.extend(n.finish().unwrap());
                let usage = events
                    .into_iter()
                    .find_map(|event| match event {
                        broca_protocol::NormalizedEvent::Control(
                            broca_protocol::ProviderControl::Finished { usage, .. },
                        ) => Some(usage),
                        _ => None,
                    })
                    .expect("the stream finishes with usage");
                (
                    usage.cache_write_tokens,
                    usage.cache_write_5m_tokens,
                    usage.cache_write_1h_tokens,
                )
            };
        let all = |total, five, hour| (Some(total), Some(five), Some(hour));
        // Without headers the policy decides.
        assert_eq!(usage(true, true, &[], Some(80)), all(80, 0, 80));
        assert_eq!(usage(true, false, &[], Some(80)), all(80, 80, 0));
        // A prefix first written for five minutes keeps that lifetime, whatever the run asks.
        let headers = [(FIVE, "80"), (HOUR, "0")];
        assert_eq!(usage(true, true, &headers, Some(80)), all(80, 80, 0));
        let headers = [(FIVE, "30"), (HOUR, "50")];
        assert_eq!(usage(true, false, &headers, Some(80)), all(80, 30, 50));
        assert_eq!(usage(true, false, &headers[1..], Some(80)), all(80, 30, 50));
        assert_eq!(
            usage(true, true, &headers, Some(81)),
            (Some(81), None, None),
            "headers that disagree with the total leave the lifetime unknown"
        );
        // Nothing reported stays absent, even when a header carries a count.
        for headers in [&[][..], &[(HOUR, "80")][..]] {
            assert_eq!(usage(true, true, headers, None), (None, None, None));
        }
        // The coding plan's writes name no lifetime, whatever the run froze.
        for headers in [&[][..], &[(HOUR, "80")][..]] {
            for hour_policy in [false, true] {
                assert_eq!(
                    usage(false, hour_policy, headers, Some(80)),
                    (Some(80), None, None)
                );
            }
        }
    }

    /// Kimi's usage as its caching guide defines it: reads, writes and the uncached remainder
    /// are separate parts of `prompt_tokens`, and a full hit reports a write of zero.
    #[test]
    fn a_kimi_usage_splits_reads_writes_and_fresh_input() {
        for (cached, written, fresh) in [(0, 8_000, 200), (8_000, 0, 200), (6_000, 2_000, 200)] {
            let mut n =
                OpenAiChatNormalizer::new(super::StepId(1), crate::policy::UsagePolicy::default());
            n.merge_usage(&json!({
                "prompt_tokens": 8_200,
                "completion_tokens": 5,
                "total_tokens": 8_205,
                "cached_tokens": cached,
                "prompt_tokens_details": {
                    "cached_tokens": cached, "cache_write_tokens": written
                },
            }));
            assert_eq!(n.usage.cached_input_tokens, Some(cached));
            assert_eq!(n.usage.cache_write_tokens, Some(written));
            assert_eq!(n.usage.input_tokens, Some(fresh));
        }
    }

    #[test]
    fn cache_write_extraction_fires_for_each_spelling_it_claims_to_read() {
        for key in ["cache_write_tokens", "cache_creation_input_tokens"] {
            let mut n =
                OpenAiChatNormalizer::new(super::StepId(1), crate::policy::UsagePolicy::default());
            n.merge_usage(&json!({
                "prompt_tokens": 100,
                "completion_tokens": 5,
                "prompt_tokens_details": { "cached_tokens": 80, key: 17 },
            }));
            assert_eq!(
                n.usage.cache_write_tokens,
                Some(17),
                "the `{key}` spelling is read at source but did not reach the output"
            );
        }
    }
}
