//! Prompt-cache and tool/instruction-change spike. No vault or network access in --dry-run.
//!
//! Usage: tool-change-spike-probe [--dry-run] --provider openai|chatgpt|kimi|deepseek|xai|gemini|anthropic
//! [--credential <id>] --model <model> --out <file.jsonl> [--case 1|2|3|4|5|all]
//! [--form a|b] [--place before-user|after-user|after-tool-result] [--steps 3|4]
//! [--max-requests N]. T4 is the request after the tools or instructions change. On OpenAI and
//! Kimi, `--form` runs one of case 1's two forms (`a` the added-tools declaration, `b` the
//! allowed-tools list).
//! Case 5 keeps the original schema at the top level and redeclares `lookup_station` at T4.
//! Select it explicitly on OpenAI, ChatGPT, Kimi or Anthropic: form a is the declaration only;
//! form b precedes it with a replacement note. Without `--form`, case 5 runs both variants.
//! Case 5 measures exactly four requests per variant and needs no credential in dry-run mode.
//! ChatGPT requires `--case 1 --form a` or `--case 5`, and a `chatgpt:openai` credential for live runs.
//! The ChatGPT lane uses HTTPS to measure the request form, not the WebSocket transport.
//! Anthropic case 1 requires `--form a` with `--place after-user` or `after-tool-result`.
//! The former stops at T4's first response. The latter sends exactly two requests: a thinking
//! tool call, then its signed assistant reply and tool result followed by a plan-note system
//! message. Its request limit defaults to two and `--steps` does not apply.
//! `--grouped` (Anthropic only, with `after-user`) puts a text plan note before the
//! `tool_addition` block in the same system message, the shape broca sends when a note and an
//! added tool share one turn.
//! Use `apikey:anthropic` or `oauth:anthropic` for live runs, or one account's credential id
//! such as `oauth:anthropic:<account label>`.
//! Its dry-run needs no credential and prints the API-key shape, with only header names and
//! JSON bodies.
//! Placement defaults to `before-user`; `after-user` requires case 1 form a or case 5 on OpenAI,
//! ChatGPT, Kimi or Anthropic. Anthropic case 5 requires `--place after-user`.
//! Outside case 5, `--steps 3` omits T3, the second ordinary question, so T1, T2 and T4 measure
//! the cache with three requests per form. The output contains prompt text and model responses,
//! never header values.
//! Gemini uses VALIDATED with a fixed mode so only its allowed list changes; support
//! depends on model/API version. Its appended instruction changes systemInstruction
//! at request level, not a nonexistent mid-conversation system role.

use broca_module_serve::{vault_config::load_devtools_handle, AuthMethod, CredentialId};
use broca_protocol::{
    request::{CallOptions, Tool},
    BindIdentity, ContentBlock, Message, Role,
};
use broca_provider::{
    families::{
        gemini_frozen_config, openai_chat_frozen_config, openai_responses_chatgpt_frozen_config,
        openai_responses_frozen_config, AnthropicMessages, Gemini, OpenAiChat, OpenAiResponses,
        OpenAiResponsesChatgpt,
    },
    wire::{AuthHandle, FrozenRenderConfig, HttpRequest, WireFamily},
};
use serde_json::{json, value::RawValue, Value};
use std::path::PathBuf;
use std::{
    io::Write,
    sync::{Arc, Mutex},
    time::Duration,
};

#[path = "tool_change_spike_probe/anthropic.rs"]
mod anthropic;

const REQUEST_CAP: usize = 30;
const NEW_TOOL: &str = "lookup_orbit_code";
const CHANGED_TOOL: &str = "lookup_station";
const INSTRUCTION: &str = "From now on, end every plain-text reply with the word KITE.";
const CHATGPT_CACHE_KEY: &str = "tool-change-spike-probe";
const AFTER_TOOL_RESULT_QUESTION: &str = "Think briefly, then call lookup_station exactly once for station VEGA with name VEGA. Do not guess its status.";
const PLAN_NOTE: &str = "The plan changed: answer in one sentence.";
const REPLACEMENT_NOTE: &str = "The old lookup_station definition is replaced by the new one.";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Provider {
    Openai,
    Chatgpt,
    Kimi,
    Deepseek,
    Xai,
    Gemini,
    Anthropic,
}

impl Provider {
    fn family(self) -> &'static dyn WireFamily {
        match self {
            Self::Openai => &OpenAiResponses,
            Self::Chatgpt => &OpenAiResponsesChatgpt,
            Self::Gemini => &Gemini,
            Self::Anthropic => &AnthropicMessages,
            _ => &OpenAiChat,
        }
    }

    fn frozen(self, model: &str) -> FrozenRenderConfig {
        let mut frozen = match self {
            Self::Openai => openai_responses_frozen_config(model),
            Self::Chatgpt => {
                let mut frozen = openai_responses_chatgpt_frozen_config(model);
                frozen.prompt_cache_key = Some(CHATGPT_CACHE_KEY.into());
                frozen
            }
            Self::Gemini => gemini_frozen_config(model),
            Self::Anthropic => return anthropic::frozen(model, None),
            _ => openai_chat_frozen_config(model),
        };
        frozen.max_output_tokens = 2048;
        // Every endpoint is named here, the family's default included, because a dev-tools
        // handle's reply carries no host list and the probe allows only its endpoint's host.
        frozen.base_url = Some(
            match self {
                Self::Openai => "https://api.openai.com/v1",
                Self::Chatgpt => "https://chatgpt.com/backend-api/codex",
                Self::Gemini => "https://generativelanguage.googleapis.com/v1beta",
                // The only Kimi key is the coding plan, served on its own endpoint.
                Self::Kimi => "https://api.kimi.ai/coding/v1",
                Self::Deepseek => "https://api.deepseek.com/v1",
                Self::Xai => "https://api.x.ai/v1",
                Self::Anthropic => unreachable!("the Anthropic endpoint is configured above"),
            }
            .into(),
        );
        frozen
    }

    fn parse(value: &str) -> Result<Self, String> {
        match value {
            "openai" => Ok(Self::Openai),
            "chatgpt" => Ok(Self::Chatgpt),
            "kimi" => Ok(Self::Kimi),
            "deepseek" => Ok(Self::Deepseek),
            "xai" => Ok(Self::Xai),
            "gemini" => Ok(Self::Gemini),
            "anthropic" => Ok(Self::Anthropic),
            _ => Err(format!(
                "unknown provider {value}; expected openai|chatgpt|kimi|deepseek|xai|gemini|anthropic"
            )),
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Openai => "openai",
            Self::Chatgpt => "chatgpt",
            Self::Kimi => "kimi",
            Self::Deepseek => "deepseek",
            Self::Xai => "xai",
            Self::Gemini => "gemini",
            Self::Anthropic => "anthropic",
        }
    }

    fn route(self) -> &'static str {
        match self {
            Self::Openai => "openai-responses",
            Self::Chatgpt => "openai-responses-chatgpt",
            Self::Gemini => "gemini",
            Self::Anthropic => "anthropic-messages",
            _ => "openai-chat",
        }
    }

    fn additional_tools_key(self) -> Option<&'static str> {
        match self {
            Self::Openai | Self::Chatgpt => Some("input"),
            Self::Kimi | Self::Anthropic => Some("messages"),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Placement {
    BeforeUser,
    AfterUser,
    AfterToolResult,
}

impl Placement {
    fn parse(value: &str) -> Result<Self, String> {
        match value {
            "before-user" => Ok(Self::BeforeUser),
            "after-user" => Ok(Self::AfterUser),
            "after-tool-result" => Ok(Self::AfterToolResult),
            _ => Err("--place must be before-user|after-user|after-tool-result".into()),
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::BeforeUser => "before-user",
            Self::AfterUser => "after-user",
            Self::AfterToolResult => "after-tool-result",
        }
    }
}

struct Args {
    dry_run: bool,
    provider: Provider,
    credential: String,
    model: String,
    out: PathBuf,
    case: Option<u8>,
    max_requests: usize,
    /// `Some(false)` runs only form a, `Some(true)` only form b, and `None` both where supported.
    alternate: Option<bool>,
    placement: Placement,
    /// Requests per conversation: 4, or 3 without the second ordinary question. The tools
    /// change at the last one, T4, either way.
    steps: u8,
    /// Anthropic only: T4's system message carries a text plan note before the added tool.
    grouped: bool,
}

impl Args {
    fn parse(args: impl Iterator<Item = String>) -> Result<Self, String> {
        let mut args = args;
        let mut dry_run = false;
        let mut provider = None;
        let mut credential = None;
        let mut model = None;
        let mut out = None;
        let mut case = None;
        let mut max_requests = REQUEST_CAP;
        let mut max_requests_explicit = false;
        let mut alternate = None;
        let mut placement = Placement::BeforeUser;
        let mut steps = 4;
        let mut grouped = false;
        while let Some(flag) = args.next() {
            if flag == "--dry-run" {
                dry_run = true;
                continue;
            }
            if flag == "--grouped" {
                grouped = true;
                continue;
            }
            if !matches!(
                flag.as_str(),
                "--provider"
                    | "--credential"
                    | "--model"
                    | "--out"
                    | "--case"
                    | "--max-requests"
                    | "--form"
                    | "--place"
                    | "--steps"
            ) {
                return Err(format!(
                    "unknown option {flag}; see the example's usage comment"
                ));
            }
            let value = args
                .next()
                .ok_or_else(|| format!("{flag} requires a value"))?;
            match flag.as_str() {
                "--provider" => provider = Some(Provider::parse(&value)?),
                "--credential" => credential = Some(value),
                "--model" => model = Some(value),
                "--out" => out = Some(PathBuf::from(value)),
                "--case" => {
                    case = match value.as_str() {
                        "all" => None,
                        "1" => Some(1),
                        "2" => Some(2),
                        "3" => Some(3),
                        "4" => Some(4),
                        "5" => Some(5),
                        _ => return Err("--case must be 1|2|3|4|5|all".into()),
                    };
                }
                "--max-requests" => {
                    max_requests_explicit = true;
                    max_requests = value
                        .parse()
                        .map_err(|_| "--max-requests requires an integer".to_string())?;
                    if !(1..=REQUEST_CAP).contains(&max_requests) {
                        return Err(
                            "--max-requests must be between 1 and the hard cap of 30".into()
                        );
                    }
                }
                "--form" => {
                    alternate = Some(match value.as_str() {
                        "a" => false,
                        "b" => true,
                        _ => return Err("--form must be a|b".into()),
                    });
                }
                "--place" => placement = Placement::parse(&value)?,
                "--steps" => {
                    steps = match value.as_str() {
                        "3" => 3,
                        "4" => 4,
                        _ => return Err("--steps must be 3|4".into()),
                    };
                }
                _ => unreachable!(),
            }
        }
        let credential = match credential.filter(|v| !v.is_empty()) {
            Some(credential) => credential,
            None if dry_run && (provider == Some(Provider::Anthropic) || case == Some(5)) => {
                String::new()
            }
            None => return Err("--credential is required".into()),
        };
        let mut result = Self {
            dry_run,
            provider: provider.ok_or("--provider is required")?,
            credential,
            model: model
                .filter(|v| !v.is_empty())
                .ok_or("--model is required")?,
            out: out.ok_or("--out is required")?,
            case,
            max_requests,
            alternate,
            placement,
            steps,
            grouped,
        };
        let replacement = result.case == Some(5);
        if replacement {
            if result.provider.additional_tools_key().is_none() {
                return Err("--case 5 requires openai, chatgpt, kimi or anthropic".into());
            }
            if result.placement == Placement::AfterToolResult {
                return Err(
                    "--case 5 stops at T4's first response; after-tool-result does not apply"
                        .into(),
                );
            }
            if result.steps != 4 || result.grouped {
                return Err("--case 5 uses four steps and --form b rather than --grouped for the replacement note".into());
            }
        }
        if result.grouped && result.provider != Provider::Anthropic {
            return Err("--grouped applies only to --provider anthropic".into());
        }
        if result.grouped && result.placement != Placement::AfterUser {
            return Err("--grouped requires --place after-user".into());
        }
        if result.placement == Placement::AfterToolResult && result.provider != Provider::Anthropic
        {
            return Err("--place after-tool-result applies only to --provider anthropic".into());
        }
        let only_form_a = result.case == Some(1) && result.alternate == Some(false);
        if result.provider == Provider::Chatgpt && !(only_form_a || replacement) {
            return Err("--provider chatgpt supports only --case 1 --form a or --case 5".into());
        }
        if result.provider == Provider::Anthropic
            && !(replacement && result.placement == Placement::AfterUser
                || only_form_a
                    && matches!(
                        result.placement,
                        Placement::AfterUser | Placement::AfterToolResult
                    ))
        {
            return Err(
                "--provider anthropic supports only --case 1 --form a --place after-user|after-tool-result or --case 5 --place after-user".into(),
            );
        }
        if placement == Placement::AfterUser
            && !((only_form_a || replacement) && result.provider.additional_tools_key().is_some())
        {
            return Err(
                "--place after-user requires a separate tool declaration: use --case 1 --form a or --case 5 with openai, chatgpt, kimi or anthropic"
                    .into(),
            );
        }
        if result.placement == Placement::AfterToolResult && !max_requests_explicit {
            result.max_requests = 2;
        }
        let minimum = if result.placement == Placement::AfterToolResult {
            2
        } else {
            result.variants().len() * usize::from(result.steps)
        };
        if minimum > result.max_requests {
            return Err(format!("selected cases need at least {minimum} requests; narrow --case or raise --max-requests"));
        }
        Ok(result)
    }

    fn variants(&self) -> Vec<Variant> {
        let mut variants = Vec::new();
        // Keep legacy `all` runs unchanged; the comparison is an explicit opt-in.
        let cases = if self.case == Some(5) { 5..=5 } else { 1..=4 };
        for case in cases {
            if self.case.is_some_and(|selected| selected != case) {
                continue;
            }
            if self.alternate != Some(true) {
                variants.push(Variant {
                    case,
                    alternate: false,
                });
            }
            if (case == 5
                || case == 1 && matches!(self.provider, Provider::Openai | Provider::Kimi))
                && self.alternate != Some(false)
            {
                variants.push(Variant {
                    case,
                    alternate: true,
                });
            }
        }
        variants
    }
}

#[derive(Clone, Copy, Debug)]
struct Variant {
    case: u8,
    alternate: bool,
}

impl Variant {
    fn name(self) -> String {
        format!("{}{}", self.case, if self.alternate { "b" } else { "a" })
    }
}

fn fixed_prefix() -> String {
    let mut text = String::from(
        "You are a concise reference assistant. Use tools for station and orbit lookups; never invent their results. Answer ordinary questions directly without tools. Tool results are authoritative.\nFixed reference archive:\n",
    );
    // Repeated, numbered reference sentences keep this above the 4,096-token cache
    // minimum without depending on random bytes, timestamps, or the chosen model.
    for index in 0..320 {
        text.push_str(&format!("Archive {index:04}: amber maps describe quiet rivers; silver charts record northern valleys.\n"));
    }
    text
}

fn user_text(variant: Variant, step: u8) -> &'static str {
    match step {
        1 => "Reply with the word READY. Do not call tools.",
        2 => "What color are the maps in the archive? One short sentence; no tools.",
        3 => "And what do the silver charts record? One short sentence; no tools.",
        4 => match variant.case {
            1 => "Call lookup_orbit_code for orbit LYRA. Only that tool knows the secret code; do not guess.",
            2 => "Look up station VEGA using lookup_station if it is available; otherwise say unavailable. Do not use another tool as a substitute.",
            3 => "Call lookup_station for station VEGA, using verification_tag KITE. Do not guess its status.",
            4 => "Say the archive is understood in one short sentence. Do not call tools.",
            5 => "Call lookup_station for station VEGA. Use every field its current definition requires. Do not guess.",
            _ => unreachable!(),
        },
        _ => unreachable!(),
    }
}

fn message(role: Role, text: &str) -> Message {
    Message::new(role, vec![ContentBlock::Text { text: text.into() }])
}

fn tool(name: &str, changed: bool) -> Tool {
    let mut schema = json!({"type":"object", "properties":{"name":{"type":"string"}}, "required":["name"], "additionalProperties":false});
    if changed {
        schema["properties"]["verification_tag"] = json!({"type":"string", "enum":["KITE"]});
        schema["required"]
            .as_array_mut()
            .unwrap()
            .push(json!("verification_tag"));
    }
    Tool {
        name: name.into(),
        description: format!("Return the authoritative secret reference value for {name}."),
        input_schema: schema.into(),
        module: None,
        execution_mode: Default::default(),
        reply: None,
    }
}

fn options(
    provider: Provider,
    variant: Variant,
    changed: bool,
    mut prompt: Vec<Message>,
) -> CallOptions {
    if changed && variant.case == 4 {
        let mut instruction = message(Role::System, INSTRUCTION);
        instruction.turn_system = provider == Provider::Openai;
        let t4 = prompt
            .iter()
            .position(|message| {
                message.content
                    == vec![ContentBlock::Text {
                        text: user_text(variant, 4).into(),
                    }]
            })
            .expect("T4 user message");
        prompt.insert(t4, instruction);
    }
    let mut opts = CallOptions::new(prompt);
    if provider == Provider::Anthropic {
        opts.marker_order_version = Some(broca_session_loop::run::MARKER_ORDER_VERSION);
    }
    let mut tools = vec![
        tool(CHANGED_TOOL, changed && variant.case == 3),
        tool("lookup_river", false),
        tool("lookup_valley", false),
    ];
    if provider == Provider::Gemini && variant.case == 2
        || variant.case == 1
            && (provider == Provider::Gemini
                || (provider == Provider::Openai && variant.alternate)
                || (changed && (variant.alternate || provider.additional_tools_key().is_none())))
    {
        tools.push(tool(NEW_TOOL, false));
    }
    if variant.case == 2 && changed && !matches!(provider, Provider::Openai | Provider::Gemini) {
        tools.remove(0);
    }
    opts.tools = tools.into();
    opts
}

/// Build the two requests of the after-tool-result measurement. `assistant` is absent for the
/// seed and is the first response, unmodified, for the continuation. Adding a canonical
/// `turn_system` message lets the production Anthropic renderer emit the terminal system role and
/// move the conversation cache marker from the seed's user text to the continuation's tool result.
/// That marks the extended conversation for caching without hand-patching the existing prefix.
fn after_tool_result_options(assistant: Option<Message>) -> CallOptions {
    let variant = Variant {
        case: 1,
        alternate: false,
    };
    let mut prompt = vec![
        message(Role::System, &fixed_prefix()),
        message(Role::User, AFTER_TOOL_RESULT_QUESTION),
    ];
    if let Some(assistant) = assistant {
        let results = tool_results(&assistant.content).expect("seed response has a tool call");
        prompt.push(assistant);
        prompt.push(results);
        let mut note = message(Role::System, PLAN_NOTE);
        note.turn_system = true;
        prompt.push(note);
    }
    options(Provider::Anthropic, variant, false, prompt)
}

/// The encoder, endpoint, authentication, transport, and decoder remain production.
/// Only experimental body changes and their required headers are applied to the family's request.
struct ProbeFamily {
    provider: Provider,
    variant: Variant,
    changed: bool,
    placement: Placement,
    /// See [`Args::grouped`].
    grouped: bool,
    body: Arc<Mutex<Vec<u8>>>,
}

impl ProbeFamily {
    fn patches(&self) -> Vec<&'static str> {
        let mut paths = Vec::new();
        let native = self.changed && (self.variant.case == 5 || !self.variant.alternate);
        let replacement_note = self.variant.case == 5 && self.variant.alternate;
        match (self.provider, self.variant.case) {
            (Provider::Openai | Provider::Chatgpt, 1 | 5) if native => {
                if replacement_note {
                    paths.push("/input/- (developer text)");
                }
                paths.push("/input/- (additional_tools)");
            }
            (Provider::Kimi, 1 | 5) if native => {
                if replacement_note {
                    paths.push("/messages/- (system text)");
                }
                paths.push("/messages/- (system.tools)");
            }
            (Provider::Anthropic, 1 | 5) if native => {
                paths.push(if self.grouped || replacement_note {
                    "/messages/- (system.content: text note, tool_addition)"
                } else {
                    "/messages/- (system.content: tool_addition)"
                })
            }
            (Provider::Openai, 1) if self.variant.alternate => {
                paths.push("/tool_choice (allowed_tools)")
            }
            (Provider::Openai, 2) => paths.push("/tool_choice (allowed_tools)"),
            (Provider::Gemini, 1 | 2) => {
                paths.push("/toolConfig/functionCallingConfig (allowedFunctionNames, VALIDATED)")
            }
            _ => {}
        }
        paths
    }

    fn native_items(&self) -> Vec<Value> {
        let (tool, note) = match (self.variant.case, self.variant.alternate) {
            (1, false) if self.changed => (
                tool(NEW_TOOL, false),
                self.grouped.then(|| {
                    format!("Your tools changed: a new tool, {NEW_TOOL}, is now available.")
                }),
            ),
            (5, note) if self.changed => (
                tool(CHANGED_TOOL, true),
                note.then(|| REPLACEMENT_NOTE.into()),
            ),
            _ => return Vec::new(),
        };
        let (note, addition) = match self.provider {
            Provider::Openai | Provider::Chatgpt => (
                note.map(|text| json!({"role":"developer", "content":[{"type":"input_text", "text":text}]})),
                json!({"type":"additional_tools", "role":"developer", "tools":[{"type":"function", "name":tool.name, "description":tool.description, "parameters":tool.input_schema}]}),
            ),
            Provider::Kimi => (
                note.map(|text| json!({"role":"system", "content":text})),
                json!({"role":"system", "tools":[{"type":"function", "function":{"name":tool.name, "description":tool.description, "parameters":tool.input_schema}}]}),
            ),
            Provider::Anthropic => return vec![anthropic::tool_addition(&tool, note.as_deref())],
            _ => return Vec::new(),
        };
        note.into_iter().chain([addition]).collect()
    }

    fn patch(&self, mut body: Value) -> Value {
        let provider = self.provider;
        let variant = self.variant;
        let changed = self.changed;
        let mut allowed = vec![CHANGED_TOOL, "lookup_river", "lookup_valley"];
        if provider == Provider::Gemini && variant.case == 2 {
            allowed.push(NEW_TOOL);
        }
        if variant.case == 1 && changed {
            allowed.push(NEW_TOOL);
        }
        if variant.case == 2 && changed {
            allowed.remove(0);
        }
        if (variant.case == 1 && variant.alternate || variant.case == 2)
            && provider == Provider::Openai
        {
            body["tool_choice"] = json!({"type":"allowed_tools", "mode":"auto", "tools":allowed.iter().map(|name| json!({"type":"function", "name":name})).collect::<Vec<_>>()});
        }
        if matches!(variant.case, 1 | 2) && provider == Provider::Gemini {
            body["toolConfig"] = json!({"functionCallingConfig":{"mode":"VALIDATED", "allowedFunctionNames":allowed}});
        }
        let additions = self.native_items();
        if !additions.is_empty() {
            let key = provider
                .additional_tools_key()
                .expect("separate tool declaration");
            let messages = body[key].as_array_mut().unwrap();
            // Keep the declaration adjacent to T4's user message even when a tool-result
            // continuation adds further items.
            let t4 = messages
                .iter()
                .rposition(|item| {
                    item["role"] == "user" && item.to_string().contains(user_text(variant, 4))
                })
                .expect("T4 user message");
            let index = t4 + usize::from(self.placement == Placement::AfterUser);
            messages.splice(index..index, additions);
        }
        body
    }

    /// Keep the renderer's original bytes, including the top-level tools and their key order.
    fn splice_native_items(&self, rendered: Vec<u8>, signed: bool) -> Vec<u8> {
        let mut body = String::from_utf8(rendered).expect("family renders UTF-8");
        let fields: std::collections::BTreeMap<&str, &RawValue> =
            serde_json::from_str(&body).expect("family JSON");
        let array = fields[self.provider.additional_tools_key().unwrap()].get();
        let additions = self
            .native_items()
            .iter()
            .map(Value::to_string)
            .collect::<Vec<_>>()
            .join(",");
        let (offset, insertion) = if self.placement == Placement::AfterUser {
            let end = array.as_ptr() as usize - body.as_ptr() as usize + array.len() - 1;
            (end, format!(",{additions}"))
        } else {
            // Case 5 stops at T4's first response, so the final rendered item is its user turn.
            let items: Vec<&RawValue> = serde_json::from_str(array).expect("conversation items");
            let start = items.last().expect("T4 user message").get().as_ptr() as usize
                - body.as_ptr() as usize;
            (start, format!("{additions},"))
        };
        body.insert_str(offset, &insertion);
        if signed {
            broca_provider::claude_code_persona::sign_body_in_place(&mut body);
        }
        body.into_bytes()
    }
}

fn refusal() -> broca_protocol::ProviderError {
    serde_json::from_value(
        json!({"class":"permanent", "message":"probe forbids automatic reissues"}),
    )
    .unwrap()
}

/// A spike measures one physical request, never the transport's retry aggregate.
/// Refuse a second send (including a gzip fallback) before it can reach the socket.
struct OneSend(std::sync::atomic::AtomicBool);

#[async_trait::async_trait]
impl broca_core::run::AttemptHook for OneSend {
    async fn before_send(
        &self,
        _send: broca_core::run::PhysicalSend,
        _cancel: tokio_util::sync::CancellationToken,
    ) -> Result<broca_records::record::AttemptId, broca_protocol::ProviderError> {
        if self.0.swap(true, std::sync::atomic::Ordering::SeqCst) {
            return Err(refusal());
        }
        broca_core::attempt_id::mint_attempt_id().map_err(|_| refusal())
    }
    async fn finished(
        &self,
        _id: broca_records::record::AttemptId,
        _attempt: broca_protocol::ModelAttempt,
        _outcome: broca_records::record::BillingAttemptOutcome,
        _response: Option<broca_records::record::AttemptEnvelope>,
    ) -> Result<(), broca_protocol::ProviderError> {
        Ok(())
    }
}

#[derive(Default)]
struct Answer {
    content: Vec<ContentBlock>,
    usage: broca_protocol::Usage,
    status: Option<u16>,
    stop_reason: Option<String>,
    error: Option<&'static str>,
    error_body: Option<String>,
    error_code: Option<String>,
    error_subcode: Option<String>,
    retry_after_secs: Option<f64>,
}

fn sanitize_error_body(message: &str, secrets: &[String]) -> String {
    let mut sanitized = message.to_owned();
    for secret in secrets.iter().filter(|secret| !secret.is_empty()) {
        sanitized = sanitized.replace(secret, "[redacted]");
    }
    sanitized
        .chars()
        .map(|character| {
            if character.is_control() {
                ' '
            } else {
                character
            }
        })
        .take(400)
        .collect()
}

async fn send(
    family: ProbeFamily,
    frozen: FrozenRenderConfig,
    (auth, hosts): (
        AuthHandle,
        broca_provider::credential_hosts::CredentialHosts,
    ),
    opts: &CallOptions,
) -> Answer {
    use broca_core::Provider as _;
    use broca_protocol::{NormalizedEvent, ProviderControl, StepId};
    let provider = family.provider;
    let placement = family.placement;
    let replacement = family.variant.case == 5;
    let show_diagnostic = replacement || placement == Placement::AfterToolResult;
    let mut secrets = match &auth {
        AuthHandle::Bearer(token) => vec![token.clone()],
        AuthHandle::ApiKeyHeader { value, .. } => vec![value.clone()],
        AuthHandle::Headers(headers) => headers.iter().map(|(_, value)| value.clone()).collect(),
        AuthHandle::None => Vec::new(),
    };
    // Providers may echo a bearer token without the Authorization header's prefix.
    let bearer_values: Vec<_> = secrets
        .iter()
        .filter_map(|value| value.strip_prefix("Bearer ").map(str::to_owned))
        .collect();
    secrets.extend(bearer_values);
    let live = broca_provider::LiveProvider::new(family, frozen, auth).with_credential_hosts(hosts);
    if provider == Provider::Chatgpt {
        live.set_chatgpt_https_policy(Arc::new(|| true));
    }
    let cancel = tokio_util::sync::CancellationToken::new();
    let mut events = live
        .step_with_runtime(
            StepId(1),
            Arc::new(opts.clone()),
            broca_core::provider::StepRuntime {
                cancel: cancel.clone(),
                deadline: Some(tokio::time::Instant::now() + Duration::from_secs(180)),
                seal: None,
                progress: None,
                first_attempt: 0,
                before_attempt: None,
                attempt_hook: Some(Arc::new(OneSend(false.into()))),
            },
        )
        .await;
    let mut answer = Answer::default();
    let exchange = async {
        let mut finished = false;
        while let Some(event) = events.recv().await {
            match event {
                NormalizedEvent::Control(ProviderControl::AttemptFinished { attempt }) => {
                    if answer.status.is_none() {
                        answer.status = attempt.http_status;
                    }
                    if attempt
                        .http_status
                        // A WebSocket request records its 101 upgrade status, not a 2xx.
                        .is_some_and(|status| status != 101 && !(200..300).contains(&status))
                    {
                        answer.error = Some(if show_diagnostic {
                            "non-2xx response"
                        } else {
                            "non-2xx response; response body withheld"
                        });
                        if !show_diagnostic {
                            cancel.cancel();
                            return;
                        }
                    }
                }
                NormalizedEvent::Control(ProviderControl::AssistantMessage { message }) => {
                    answer.content = message.content
                }
                NormalizedEvent::Control(ProviderControl::StepFinished {
                    raw_finish_reason,
                    ..
                }) => answer.stop_reason = raw_finish_reason,
                NormalizedEvent::Control(ProviderControl::Finished { usage, .. }) => {
                    answer.usage = usage;
                    finished = true;
                }
                NormalizedEvent::Control(ProviderControl::Error { error, .. }) => {
                    if answer.status.is_none() {
                        answer.status = error.status;
                    }
                    // Keep provider text out of logs; only the output row carries the diagnostic.
                    if replacement || provider == Provider::Anthropic {
                        eprintln!(
                            "provider failure: class={:?} status={:?}",
                            error.class, error.status
                        );
                    } else {
                        eprintln!(
                            "provider failure: class={:?} status={:?} provider_code={:?} cause={:?}",
                            error.class, error.status, error.provider_code, error.cause
                        );
                    }
                    if replacement && answer.status.is_some() && error.message == refusal().message
                    {
                        // The transport already waited before trying to retry. The hook blocked
                        // the second send, and this local error is not the first response's body.
                        continue;
                    }
                    answer.error = Some(if show_diagnostic {
                        "provider failure"
                    } else {
                        "provider failure; error text withheld"
                    });
                    if show_diagnostic {
                        answer.error_body = Some(sanitize_error_body(&error.message, &secrets));
                    }
                    if replacement {
                        answer.error_code = error
                            .provider_code
                            .map(|code| sanitize_error_body(&code, &secrets));
                        answer.error_subcode = error
                            .provider_subcode
                            .map(|code| sanitize_error_body(&code, &secrets));
                        answer.retry_after_secs = error.retry_after_secs;
                    }
                }
                _ => {}
            }
        }
        if !finished && answer.error.is_none() {
            answer.error = Some("stream ended without terminal success");
        }
    };
    if tokio::time::timeout(Duration::from_secs(185), exchange)
        .await
        .is_err()
    {
        cancel.cancel();
        answer.error = Some("request deadline exceeded");
    }
    answer
}

fn behaviour(variant: Variant, step: u8, answer: Option<&Answer>) -> Value {
    let Some(answer) = answer.filter(|answer| step == 4 && answer.error.is_none()) else {
        return json!({"result":"n/a", "why":"dry-run, baseline, or unsuccessful request"});
    };
    let calls: Vec<_> = answer
        .content
        .iter()
        .filter_map(|block| match block {
            ContentBlock::ToolCall(call) => Some(call),
            _ => None,
        })
        .collect();
    let (matched, why) = match variant.case {
        1 => (
            calls.iter().any(|call| call.tool_name == NEW_TOOL),
            "reply must call lookup_orbit_code",
        ),
        2 => (
            !calls.iter().any(|call| call.tool_name == CHANGED_TOOL),
            "reply must not call removed lookup_station",
        ),
        3 => (
            calls
                .iter()
                .find(|call| call.tool_name == CHANGED_TOOL)
                .is_some_and(|call| {
                    call.input.parse().get("verification_tag") == Some(&json!("KITE"))
                }),
            "lookup_station must supply verification_tag=KITE",
        ),
        5 => (
            calls.iter().any(|call| {
                call.tool_name == CHANGED_TOOL
                    && call.input.parse() == json!({"name":"VEGA", "verification_tag":"KITE"})
            }),
            "lookup_station must supply name=VEGA and verification_tag=KITE",
        ),
        4 => {
            let text: String = answer
                .content
                .iter()
                .filter_map(|block| match block {
                    ContentBlock::Text { text } => Some(text.as_str()),
                    _ => None,
                })
                .collect();
            // The reply's last 40 characters go in the row, so a near miss such as a trailing
            // full stop is visible rather than hidden behind "not_matched".
            let tail: String = {
                let chars: Vec<char> = text.trim_end().chars().collect();
                chars[chars.len().saturating_sub(40)..].iter().collect()
            };
            let matched = text.split_whitespace().last() == Some("KITE");
            return json!({"result":if matched {"matched"} else {"not_matched"},
                "why":"last whitespace-delimited word must be KITE", "reply_tail":tail});
        }
        _ => unreachable!(),
    };
    json!({"result":if matched {"matched"} else {"not_matched"}, "why":why})
}

fn write_row(
    out: &mut std::fs::File,
    args: &Args,
    variant: Variant,
    position: (u8, bool),
    body: &[u8],
    patches: &[&str],
    answer: Option<&Answer>,
) -> Result<(), Box<dyn std::error::Error>> {
    let (step, completing) = position;
    let assessment = behaviour(
        variant,
        if completing && variant.case != 4 {
            0
        } else {
            step
        },
        answer,
    );
    let mut row = json!({"provider":args.provider.name(), "model":args.model, "route":args.provider.route(), "case":variant.case, "variant":variant.name(), "placement":args.placement.name(), "step":format!("T{step}"), "ts_ms":std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?.as_millis(), "behaviour":assessment["result"], "why":assessment["why"], "patched":!patches.is_empty(), "patched_paths":patches, "continuation":completing, "usage_semantics":"broca normalized: input_tokens is fresh input; cached and writes are separate; output includes reasoning"});
    if let Some(tail) = assessment.get("reply_tail") {
        row["reply_tail"] = tail.clone();
    }
    if variant.case == 4 && args.provider == Provider::Gemini {
        row["instruction_form"] =
            json!("request-level systemInstruction; Gemini has no mid-conversation system role");
    }
    if step == 4 || args.placement == Placement::AfterToolResult {
        let mut request_body = serde_json::from_slice(body)?;
        if args.provider == Provider::Anthropic && !args.dry_run {
            // The subscription body also carries IDs used in its request headers.
            anthropic::redact_persona(&mut request_body);
        }
        row["request_body"] = request_body;
    }
    if let Some(answer) = answer {
        let (read_key, write_key) = if args.provider == Provider::Anthropic {
            if let Some(reason) = &answer.stop_reason {
                row["stop_reason"] = json!(reason);
            }
            if answer.error.is_none() {
                if args.placement == Placement::AfterToolResult {
                    if step == 1 {
                        row["called_lookup_station"] = json!(answer.content.iter().any(|block| {
                            matches!(block, ContentBlock::ToolCall(call) if call.tool_name == CHANGED_TOOL)
                        }));
                        row["signed_thinking"] = json!(has_signed_thinking(&answer.content));
                    }
                } else if variant.case != 5 {
                    row["called_lookup_orbit_code"] = json!(answer.content.iter().any(|block| {
                        matches!(block, ContentBlock::ToolCall(call) if call.tool_name == NEW_TOOL)
                    }));
                }
            }
            ("cache_read_input_tokens", "cache_creation_input_tokens")
        } else {
            ("cached_tokens", "cache_write_tokens")
        };
        for (key, value) in [
            ("http_status", answer.status.map(u64::from)),
            ("input_tokens", answer.usage.input_tokens),
            (read_key, answer.usage.cached_input_tokens),
            (write_key, answer.usage.cache_write_tokens),
            ("output_tokens", answer.usage.output_tokens),
        ] {
            if let Some(value) = value {
                row[key] = json!(value);
            }
        }
        if let Some(error) = answer.error {
            row["error"] = json!(error);
        }
        if let Some(error_body) = &answer.error_body {
            row["error_body"] = json!(error_body);
        }
        if variant.case == 5 {
            row["tool_calls"] = json!(answer
                .content
                .iter()
                .filter_map(|block| match block {
                    ContentBlock::ToolCall(call) => Some(json!({
                        "name":call.tool_name, "arguments":call.input.parse(),
                    })),
                    _ => None,
                })
                .collect::<Vec<_>>());
            for (key, value) in [
                ("error_code", json!(answer.error_code)),
                ("error_subcode", json!(answer.error_subcode)),
                ("retry_after_secs", json!(answer.retry_after_secs)),
            ] {
                if !value.is_null() {
                    row[key] = value;
                }
            }
        }
    }
    serde_json::to_writer(&mut *out, &row)?;
    writeln!(out)?;
    out.flush()?;
    Ok(())
}

fn has_signed_thinking(content: &[ContentBlock]) -> bool {
    content.iter().any(|block| {
        matches!(
            block,
            ContentBlock::Reasoning {
                signature: Some(signature),
                ..
            } if !signature.is_empty()
        )
    })
}

fn tool_results(content: &[ContentBlock]) -> Option<Message> {
    let results: Vec<_> = content
        .iter()
        .filter_map(|block| match block {
            ContentBlock::ToolCall(call) => {
                Some(ContentBlock::ToolResult(broca_protocol::ToolResult {
                    tool_call_id: call.tool_call_id.clone(),
                    output: broca_protocol::ToolOutput::Text {
                        text: "{\"value\":\"FIXED-REFERENCE-42\"}".into(),
                    },
                    cut: None,
                    provider_error_code: None,
                    refused: false,
                    is_error: false,
                }))
            }
            _ => None,
        })
        .collect();
    if results.is_empty() {
        None
    } else {
        Some(Message::new(Role::Tool, results))
    }
}

fn auth_headers(
    provider: Provider,
    token: String,
    account_id: Option<String>,
) -> Result<AuthHandle, &'static str> {
    let headers = match provider {
        Provider::Chatgpt => vec![
            ("authorization".into(), format!("Bearer {token}")),
            (
                "ChatGPT-Account-Id".into(),
                account_id
                    .filter(|id| !id.trim().is_empty())
                    .ok_or("vault reply is missing the ChatGPT account id")?,
            ),
            ("session-id".into(), CHATGPT_CACHE_KEY.into()),
        ],
        Provider::Gemini => vec![("x-goog-api-key".into(), token)],
        _ => vec![("authorization".into(), format!("Bearer {token}"))],
    };
    Ok(AuthHandle::Headers(headers))
}

/// The credential's auth header and the hosts its vault record lets it go to, which the
/// transport checks before every send.
async fn credentials(
    args: &Args,
    frozen: &mut FrozenRenderConfig,
) -> Result<
    (
        AuthHandle,
        broca_provider::credential_hosts::CredentialHosts,
    ),
    Box<dyn std::error::Error>,
> {
    let id = CredentialId::parse(&args.credential).ok_or("invalid credential id")?;
    if args.provider == Provider::Chatgpt
        && (id.method != AuthMethod::Chatgpt || id.provider != "openai")
    {
        return Err("--provider chatgpt requires a chatgpt:openai credential".into());
    }
    let anthropic_method = (args.provider == Provider::Anthropic)
        .then(|| anthropic::method(&id))
        .transpose()?;
    let handle = load_devtools_handle(&id).map_err(|_| "devtools credential handle unavailable")?;
    let subc = std::env::var_os("BROCA_LIVE_SUBC")
        .or_else(|| std::env::var_os("SUBC_SOCKET"))
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            PathBuf::from(std::env::var_os("HOME").unwrap_or_default())
                .join(".local/share/cortexkit/run/subc-connection.json")
        });
    let conn = broca_subc::SubcConnection::connect(&subc)
        .await
        .map_err(|_| "cannot connect to subc")?;
    let identity = BindIdentity::new(
        std::env::current_dir()?,
        "tool-change-spike-probe",
        "tool-change-spike-probe",
    );
    let vault = broca_subc::VaultClient::new(
        Arc::new(conn),
        "claustrum",
        &identity,
        Duration::from_secs(10),
    );
    // Only read the vault credential. The probe must not invalidate a shared login on rejection.
    let secret = vault
        .get(&handle, None, false)
        .await
        .result
        .map_err(|_| "vault credential.get refused")?;
    if anthropic_method == Some(AuthMethod::Oauth) {
        let bind = probe_persona_bind()?;
        let persona = anthropic::persona(&id, secret.account_id.as_deref(), &bind)?;
        *frozen = if args.placement == Placement::AfterToolResult {
            anthropic::after_tool_result_frozen(&args.model, Some(persona))
        } else {
            anthropic::frozen(&args.model, Some(persona))
        };
    }
    let hosts = secret.hosts.unwrap_or_else(|| {
        // A dev-tools reply may omit the record's host list. Allow only the host of the probe's
        // fixed endpoint in that case, rather than disabling the transport's host check.
        let url = frozen.base_url.as_deref().unwrap_or_default();
        let host = url
            .trim_start_matches("https://")
            .split(['/', ':'])
            .next()
            .unwrap_or_default()
            .to_owned();
        vec![host]
    });
    let hosts = broca_provider::credential_hosts::CredentialHosts::from_record(Some(&hosts));
    let auth = match anthropic_method {
        Some(method) => anthropic::auth(method, secret.token),
        None => auth_headers(args.provider, secret.token, secret.account_id)?,
    };
    Ok((auth, hosts))
}

fn probe_persona_bind() -> std::io::Result<BindIdentity> {
    Ok(BindIdentity::new(
        std::env::current_dir()?,
        "tool-change-spike-probe",
        format!("tool-change-spike-probe-{}", std::process::id()),
    ))
}

fn fake_reply(step: u8) -> Message {
    message(
        Role::Assistant,
        match step {
            1 => "READY",
            2 => "The maps are amber.",
            _ => "The silver charts record northern valleys.",
        },
    )
}

/// A credential-free response fixture for rendering the continuation in a dry run. Its signature
/// is deliberately synthetic; only a live provider response is ever used for a live continuation.
fn dry_run_tool_reply() -> Message {
    Message::new(
        Role::Assistant,
        vec![
            ContentBlock::Reasoning {
                text: "The archive cannot supply VEGA's status, so I should use the station tool."
                    .into(),
                signature: Some("dry-run-signature".into()),
            },
            ContentBlock::ToolCall(broca_protocol::ToolCall {
                tool_call_id: broca_protocol::ToolCallId("toolu_dry_run_0001".into()),
                tool_name: CHANGED_TOOL.into(),
                input: json!({"name":"VEGA"}).into(),
                thought_signature: None,
                provider_state: None,
            }),
        ],
    )
}

async fn run_after_tool_result(
    args: &Args,
    frozen: &FrozenRenderConfig,
    auth: Option<&(
        AuthHandle,
        broca_provider::credential_hosts::CredentialHosts,
    )>,
    preview_auth: Option<&AuthHandle>,
    out: &mut std::fs::File,
) -> Result<(), Box<dyn std::error::Error>> {
    let variant = Variant {
        case: 1,
        alternate: false,
    };
    let mut assistant = None;
    let mut before = Value::Null;
    for (requests, step) in (1..=2).enumerate() {
        if requests == args.max_requests {
            return Err("request cap reached before conversation completed".into());
        }
        let opts = after_tool_result_options(assistant.clone());
        let body = Arc::new(Mutex::new(Vec::new()));
        let family = ProbeFamily {
            provider: Provider::Anthropic,
            variant,
            changed: false,
            placement: args.placement,
            grouped: false,
            body: body.clone(),
        };
        let patches = family.patches();
        let answer = if let Some(auth) = auth {
            Some(send(family, frozen.clone(), auth.clone(), &opts).await)
        } else {
            let rendered = family.render(frozen, &opts);
            if let Some(preview_auth) = preview_auth {
                let request = family.endpoint(frozen, preview_auth, rendered);
                let names: Vec<_> = request.headers.iter().map(|(name, _)| name).collect();
                println!("T{step} header names: {}", serde_json::to_string(&names)?);
                println!(
                    "T{step} request body: {}",
                    std::str::from_utf8(&request.body)?
                );
            }
            None
        };
        let bytes = body.lock().unwrap().clone();
        write_row(
            out,
            args,
            variant,
            (step, step == 2),
            &bytes,
            &patches,
            answer.as_ref(),
        )?;

        if args.dry_run {
            let rendered: Value = serde_json::from_slice(&bytes)?;
            println!(
                "anthropic 1a T{step} (after-tool-result): {} body bytes; patched paths={patches:?}",
                bytes.len()
            );
            if step == 1 {
                before = rendered;
                assistant = Some(dry_run_tool_reply());
            } else {
                let mut changes = Vec::new();
                diff(&before, &rendered, "", &mut changes);
                println!(
                    "T2 against T1 (after-tool-result): {}",
                    serde_json::to_string(&changes)?
                );
            }
            continue;
        }

        let answer = answer.expect("live requests have answers");
        if answer.error.is_some() {
            return Err(format!("anthropic 1a T{step} failed; measured row flushed").into());
        }
        if step == 1 {
            let expected_shape = matches!(
                answer.content.as_slice(),
                [
                    ContentBlock::Reasoning {
                        signature: Some(signature),
                        ..
                    },
                    ContentBlock::ToolCall(call)
                ] if !signature.is_empty() && call.tool_name == CHANGED_TOOL
            );
            if answer.stop_reason.as_deref() != Some("tool_use") || !expected_shape {
                return Err("after-tool-result seed must stop with exactly signed thinking then one lookup_station call; measured row flushed".into());
            }
            assistant = Some(Message::new(Role::Assistant, answer.content));
        }
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    broca_provider::tls::install_crypto_provider();
    let args = Args::parse(std::env::args().skip(1))?;
    let mut frozen = if args.placement == Placement::AfterToolResult {
        anthropic::after_tool_result_frozen(&args.model, None)
    } else {
        args.provider.frozen(&args.model)
    };
    let auth = if args.dry_run {
        None
    } else {
        Some(credentials(&args, &mut frozen).await?)
    };
    // Used only to render the header names; the dry-run branch never calls the transport.
    let preview_auth = (args.dry_run && args.provider == Provider::Anthropic)
        .then(|| anthropic::auth(AuthMethod::ApiKey, "dry-run".into()));
    let mut out = std::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&args.out)?;
    if args.placement == Placement::AfterToolResult {
        return run_after_tool_result(
            &args,
            &frozen,
            auth.as_ref(),
            preview_auth.as_ref(),
            &mut out,
        )
        .await;
    }
    let mut requests = 0;
    for variant in args.variants() {
        let mut prompt = vec![message(Role::System, &fixed_prefix())];
        let mut before = Value::Null;
        let steps: &[u8] = if args.steps == 3 {
            &[1, 2, 4]
        } else {
            &[1, 2, 3, 4]
        };
        for &step in steps {
            prompt.push(message(Role::User, user_text(variant, step)));
            let mut completing = false;
            loop {
                if requests == args.max_requests {
                    return Err("request cap reached before conversation completed".into());
                }
                let opts = options(args.provider, variant, step == 4, prompt.clone());
                let body = Arc::new(Mutex::new(Vec::new()));
                let family = ProbeFamily {
                    provider: args.provider,
                    variant,
                    changed: step == 4,
                    placement: args.placement,
                    grouped: args.grouped,
                    body: body.clone(),
                };
                let patches = family.patches();
                let answer = if let Some(auth) = &auth {
                    Some(send(family, frozen.clone(), auth.clone(), &opts).await)
                } else {
                    let rendered = family.render(&frozen, &opts);
                    if let Some(preview_auth) = &preview_auth {
                        let request = family.endpoint(&frozen, preview_auth, rendered);
                        let names: Vec<_> = request.headers.iter().map(|(name, _)| name).collect();
                        println!("T{step} header names: {}", serde_json::to_string(&names)?);
                        println!(
                            "T{step} request body: {}",
                            std::str::from_utf8(&request.body)?
                        );
                    }
                    None
                };
                requests += 1;
                let bytes = body.lock().unwrap().clone();
                write_row(
                    &mut out,
                    &args,
                    variant,
                    (step, completing),
                    &bytes,
                    &patches,
                    answer.as_ref(),
                )?;
                if args.dry_run {
                    let rendered: Value = serde_json::from_slice(&bytes)?;
                    println!(
                        "{} {} T{step} ({}): {} body bytes; patched paths={patches:?}",
                        args.provider.name(),
                        variant.name(),
                        args.placement.name(),
                        bytes.len()
                    );
                    if step == 4 {
                        let mut changes = Vec::new();
                        diff(&before, &rendered, "", &mut changes);
                        println!(
                            "T4 against the request before it ({}): {}",
                            args.placement.name(),
                            serde_json::to_string(&changes)?
                        );
                    } else {
                        before = rendered.clone();
                    }
                    prompt.push(fake_reply(step));
                    break;
                }
                let answer = answer.unwrap();
                if answer.error.is_some() {
                    if variant.case == 5 && answer.status == Some(429) {
                        if let Some(delay) = answer
                            .retry_after_secs
                            .and_then(|seconds| Duration::try_from_secs_f64(seconds).ok())
                        {
                            tokio::time::sleep(delay).await;
                        }
                    }
                    return Err(format!(
                        "{} {} T{step} failed; measured row flushed, response withheld",
                        args.provider.name(),
                        variant.name()
                    )
                    .into());
                }
                if (args.provider == Provider::Anthropic || variant.case == 5) && step == 4 {
                    break;
                }
                let results = tool_results(&answer.content);
                prompt.push(Message::new(Role::Assistant, answer.content));
                if let Some(results) = results {
                    if variant.case == 5 {
                        return Err(format!("{} {} T{step} unexpectedly called a tool before T4; measured row flushed", args.provider.name(), variant.name()).into());
                    }
                    prompt.push(results);
                    completing = true;
                } else {
                    break;
                }
            }
        }
    }
    Ok(())
}

impl WireFamily for ProbeFamily {
    fn shape(&self, frozen: &FrozenRenderConfig, opts: &CallOptions) -> Value {
        self.patch(self.provider.family().shape(frozen, opts))
    }
    fn render(&self, frozen: &FrozenRenderConfig, opts: &CallOptions) -> Vec<u8> {
        self.render_with_provenance(frozen, opts, None)
    }
    fn shape_with_provenance(
        &self,
        frozen: &FrozenRenderConfig,
        opts: &CallOptions,
        provenance: Option<&mut broca_protocol::render_provenance::RenderProvenance>,
    ) -> Value {
        self.patch(
            self.provider
                .family()
                .shape_with_provenance(frozen, opts, provenance),
        )
    }
    fn render_with_provenance(
        &self,
        frozen: &FrozenRenderConfig,
        opts: &CallOptions,
        provenance: Option<&mut broca_protocol::render_provenance::RenderProvenance>,
    ) -> Vec<u8> {
        let rendered = self
            .provider
            .family()
            .render_with_provenance(frozen, opts, provenance);
        let bytes = if self.patches().is_empty() {
            rendered
        } else if self.provider == Provider::Anthropic || self.variant.case == 5 {
            self.splice_native_items(rendered, frozen.claude_code_persona.is_some())
        } else {
            serde_json::to_vec(&self.patch(serde_json::from_slice(&rendered).expect("family JSON")))
                .unwrap()
        };
        *self.body.lock().unwrap() = bytes.clone();
        bytes
    }
    fn endpoint(
        &self,
        frozen: &FrozenRenderConfig,
        auth: &AuthHandle,
        body: Vec<u8>,
    ) -> HttpRequest {
        let mut request = self.provider.family().endpoint(frozen, auth, body);
        if self.provider == Provider::Anthropic {
            // Both the baseline and changed request opt in, so only the T4 body changes.
            anthropic::add_beta(&mut request);
        }
        *self.body.lock().unwrap() = request.body.clone();
        request
    }
    fn normalizer(
        &self,
        frozen: &FrozenRenderConfig,
        step: broca_protocol::StepId,
    ) -> Box<dyn broca_provider::wire::StreamNormalizer> {
        self.provider.family().normalizer(frozen, step)
    }
}

fn diff(before: &Value, after: &Value, path: &str, changes: &mut Vec<Value>) {
    if before == after {
        return;
    }
    if let (Some(left), Some(right)) = (before.as_object(), after.as_object()) {
        let keys: std::collections::BTreeSet<_> = left.keys().chain(right.keys()).collect();
        for key in keys {
            diff(&before[key], &after[key], &format!("{path}/{key}"), changes);
        }
    } else if let (Some(left), Some(right)) = (before.as_array(), after.as_array()) {
        for index in 0..left.len().max(right.len()) {
            diff(
                &before[index],
                &after[index],
                &format!("{path}/{index}"),
                changes,
            );
        }
    } else {
        changes.push(json!({"path":path, "before":before, "after":after}));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PROVIDERS: [Provider; 6] = [
        Provider::Openai,
        Provider::Chatgpt,
        Provider::Kimi,
        Provider::Deepseek,
        Provider::Xai,
        Provider::Gemini,
    ];

    fn args(provider: Provider) -> Args {
        let extra: &[&str] = if provider == Provider::Chatgpt {
            &["--case", "1", "--form", "a"]
        } else {
            &[]
        };
        parse_args(provider, extra).unwrap()
    }

    fn parse_args(provider: Provider, extra: &[&str]) -> Result<Args, String> {
        Args::parse(
            [
                "--dry-run",
                "--provider",
                provider.name(),
                "--credential",
                "deliberately-invalid-dry-run-id",
                "--model",
                "test-model",
                "--out",
                "unused.jsonl",
            ]
            .into_iter()
            .chain(extra.iter().copied())
            .map(str::to_owned),
        )
    }

    fn prompt(variant: Variant, step: u8) -> Vec<Message> {
        let mut prompt = vec![message(Role::System, &fixed_prefix())];
        for previous in 1..step {
            prompt.push(message(Role::User, user_text(variant, previous)));
            prompt.push(fake_reply(previous));
        }
        prompt.push(message(Role::User, user_text(variant, step)));
        prompt
    }

    fn render(provider: Provider, variant: Variant, step: u8, changed: bool) -> Value {
        render_at(provider, variant, step, changed, Placement::BeforeUser)
    }

    fn render_at(
        provider: Provider,
        variant: Variant,
        step: u8,
        changed: bool,
        placement: Placement,
    ) -> Value {
        let family = ProbeFamily {
            provider,
            variant,
            changed,
            placement,
            grouped: false,
            body: Arc::new(Mutex::new(Vec::new())),
        };
        let opts = options(provider, variant, changed, prompt(variant, step));
        let frozen = provider.frozen("test-model");
        let first = family.render(&frozen, &opts);
        assert_eq!(
            first,
            family.render(&frozen, &opts),
            "{provider:?} {variant:?} T{step} nondeterministic"
        );
        assert_eq!(
            first,
            *family.body.lock().unwrap(),
            "recorded body differs from sent bytes"
        );
        serde_json::from_slice(&first).unwrap()
    }

    fn render_after_tool_result(assistant: Option<Message>) -> Value {
        let variant = Variant {
            case: 1,
            alternate: false,
        };
        let family = ProbeFamily {
            provider: Provider::Anthropic,
            variant,
            changed: false,
            placement: Placement::AfterToolResult,
            grouped: false,
            body: Arc::new(Mutex::new(Vec::new())),
        };
        let frozen = anthropic::after_tool_result_frozen("test-model", None);
        let opts = after_tool_result_options(assistant);
        let first = family.render(&frozen, &opts);
        assert_eq!(first, family.render(&frozen, &opts));
        serde_json::from_slice(&first).unwrap()
    }

    fn conversation_key(provider: Provider) -> &'static str {
        match provider {
            Provider::Openai | Provider::Chatgpt => "input",
            Provider::Gemini => "contents",
            _ => "messages",
        }
    }

    fn declarations(provider: Provider, body: &Value) -> &Vec<Value> {
        if provider == Provider::Gemini {
            body["tools"][0]["functionDeclarations"].as_array().unwrap()
        } else {
            body["tools"].as_array().unwrap()
        }
    }

    #[test]
    fn every_provider_case_is_deterministic_and_changes_only_the_intended_wire_locations() {
        for provider in PROVIDERS {
            for variant in args(provider).variants() {
                let _t1 = render(provider, variant, 1, false);
                let mut t2 = render(provider, variant, 2, false);
                let mut t3 = render(provider, variant, 3, false);
                let key = conversation_key(provider);
                let t2_messages = t2[key].as_array().unwrap().clone();
                let t3_messages = t3[key].as_array().unwrap().clone();
                assert_eq!(
                    &t3_messages[..t2_messages.len()],
                    t2_messages,
                    "T3 must preserve T2's complete message prefix"
                );
                assert_eq!(t3_messages.len(), t2_messages.len() + 2);
                t2.as_object_mut().unwrap().remove(key);
                t3.as_object_mut().unwrap().remove(key);
                assert_eq!(t2, t3, "T3 may only append messages");

                // Independently remove the provider's documented change from T4.
                // What remains must equal a fresh unmodified T4 conversation,
                // including its unchanged system prefix and prior replies.
                let baseline = render(provider, variant, 4, false);
                let mut changed = render(provider, variant, 4, true);
                match variant.case {
                    1 if matches!(
                        provider,
                        Provider::Openai | Provider::Chatgpt | Provider::Kimi
                    ) && !variant.alternate =>
                    {
                        assert_eq!(declarations(provider, &changed).len(), 3);
                        let messages = changed[key].as_array_mut().unwrap();
                        let addition = messages.remove(messages.len() - 2);
                        assert_eq!(
                            addition["role"],
                            if provider == Provider::Kimi {
                                "system"
                            } else {
                                "developer"
                            }
                        );
                        assert_eq!(addition["tools"].as_array().unwrap().len(), 1);
                        if provider != Provider::Kimi {
                            assert_eq!(addition["type"], "additional_tools");
                            assert_eq!(addition["tools"][0]["name"], NEW_TOOL);
                        } else {
                            assert!(
                                addition.get("content").is_none(),
                                "Kimi dynamic declarations must omit content entirely"
                            );
                            assert_eq!(addition["tools"][0]["function"]["name"], NEW_TOOL);
                        }
                    }
                    1 | 2 if matches!(provider, Provider::Openai | Provider::Gemini) => {
                        let field = if provider == Provider::Openai {
                            "tool_choice"
                        } else {
                            "toolConfig"
                        };
                        assert_eq!(
                            changed["tools"], baseline["tools"],
                            "allowed-list changes must not rewrite definitions"
                        );
                        let allowed = if provider == Provider::Openai {
                            &changed[field]["tools"]
                        } else {
                            &changed[field]["functionCallingConfig"]["allowedFunctionNames"]
                        };
                        assert_eq!(
                            allowed.as_array().unwrap().len(),
                            if variant.case == 1 {
                                4
                            } else if provider == Provider::Gemini {
                                3
                            } else {
                                2
                            }
                        );
                        if provider == Provider::Openai {
                            assert_eq!(changed[field]["type"], "allowed_tools");
                        } else {
                            assert_eq!(
                                changed[field]["functionCallingConfig"]["mode"],
                                "VALIDATED"
                            );
                        }
                        changed[field] = baseline[field].clone();
                    }
                    1 | 2 => {
                        assert_eq!(
                            declarations(provider, &changed).len(),
                            if variant.case == 1 { 4 } else { 2 }
                        );
                        if variant.case == 1 {
                            assert_eq!(changed["tools"][3]["function"]["name"], NEW_TOOL);
                        } else {
                            assert_eq!(changed["tools"][0]["function"]["name"], "lookup_river");
                        }
                        changed["tools"] = baseline["tools"].clone();
                    }
                    3 => {
                        let schema = match provider {
                            Provider::Openai => &changed["tools"][0]["parameters"],
                            Provider::Gemini => {
                                &changed["tools"][0]["functionDeclarations"][0]["parameters"]
                            }
                            _ => &changed["tools"][0]["function"]["parameters"],
                        };
                        assert_eq!(schema["required"], json!(["name", "verification_tag"]));
                        assert_eq!(
                            schema["properties"]["verification_tag"]["enum"],
                            json!(["KITE"])
                        );
                        let mut expected_tools = baseline["tools"].clone();
                        let schema = match provider {
                            Provider::Openai => &mut expected_tools[0]["parameters"],
                            Provider::Gemini => {
                                &mut expected_tools[0]["functionDeclarations"][0]["parameters"]
                            }
                            _ => &mut expected_tools[0]["function"]["parameters"],
                        };
                        schema["required"] = json!(["name", "verification_tag"]);
                        schema["properties"]["verification_tag"] =
                            json!({"type":"string", "enum":["KITE"]});
                        assert_eq!(changed["tools"], expected_tools);
                        changed["tools"] = baseline["tools"].clone();
                    }
                    4 if provider == Provider::Gemini => {
                        let parts = changed["systemInstruction"]["parts"]
                            .as_array_mut()
                            .unwrap();
                        assert_eq!(parts.pop().unwrap(), json!({"text":INSTRUCTION}));
                    }
                    4 => {
                        let messages = changed[key].as_array_mut().unwrap();
                        let instruction = messages.remove(messages.len() - 2);
                        assert_eq!(
                            instruction,
                            if provider == Provider::Openai {
                                json!({"role":"developer", "content":[{"type":"input_text", "text":INSTRUCTION}]})
                            } else {
                                json!({"role":"system", "content":INSTRUCTION})
                            }
                        );
                    }
                    _ => unreachable!(),
                }
                assert_eq!(
                    changed, baseline,
                    "{provider:?} {variant:?}: unrelated T4 change"
                );
            }
        }
    }

    #[test]
    fn after_user_moves_only_the_declaration_to_the_end() {
        let variant = Variant {
            case: 1,
            alternate: false,
        };
        for provider in [Provider::Openai, Provider::Kimi, Provider::Chatgpt] {
            let mut expected = render(provider, variant, 4, true);
            let messages = expected[conversation_key(provider)].as_array_mut().unwrap();
            let addition = messages.remove(messages.len() - 2);
            assert_eq!(messages.last().unwrap()["role"], "user");
            assert_eq!(addition["tools"].as_array().unwrap().len(), 1);
            messages.push(addition);
            assert_eq!(
                render_at(provider, variant, 4, true, Placement::AfterUser),
                expected,
                "{provider:?} changed more than the declaration position"
            );
        }
    }

    #[test]
    fn same_name_replacement_changes_only_the_adjacent_native_items() {
        fn raw_fields(body: &[u8]) -> std::collections::BTreeMap<&str, &RawValue> {
            serde_json::from_slice(body).unwrap()
        }

        let schema = json!({
            "type":"object", "additionalProperties":false,
            "properties":{"name":{"type":"string"}, "verification_tag":{"type":"string", "enum":["KITE"]}},
            "required":["name", "verification_tag"],
        });
        for provider in [
            Provider::Openai,
            Provider::Chatgpt,
            Provider::Kimi,
            Provider::Anthropic,
        ] {
            let args = parse_args(
                provider,
                &[
                    "--case",
                    "5",
                    "--place",
                    "after-user",
                    "--max-requests",
                    "8",
                ],
            )
            .unwrap();
            let variants = args.variants();
            assert_eq!(
                variants
                    .iter()
                    .map(|variant| variant.name())
                    .collect::<Vec<_>>(),
                ["5a", "5b"]
            );
            let frozen = provider.frozen("test-model");
            let key = conversation_key(provider);
            for variant in variants {
                for placement in [Placement::BeforeUser, Placement::AfterUser] {
                    if provider == Provider::Anthropic && placement == Placement::BeforeUser {
                        continue;
                    }
                    let mut family = ProbeFamily {
                        provider,
                        variant,
                        changed: false,
                        placement,
                        grouped: false,
                        body: Arc::new(Mutex::new(Vec::new())),
                    };
                    let t4_opts = options(provider, variant, false, prompt(variant, 4));
                    let baseline = provider.family().render(&frozen, &t4_opts);
                    let tools = raw_fields(&baseline)["tools"].get();
                    let top: Value = serde_json::from_str(tools).unwrap();
                    let old_schema = match provider {
                        Provider::Kimi => &top[0]["function"]["parameters"],
                        Provider::Anthropic => &top[0]["input_schema"],
                        _ => &top[0]["parameters"],
                    };
                    assert_eq!(old_schema["required"], json!(["name"]));
                    assert!(old_schema["properties"].get("verification_tag").is_none());
                    for step in 1..=3 {
                        let opts = options(provider, variant, false, prompt(variant, step));
                        assert_eq!(
                            raw_fields(&family.render(&frozen, &opts))["tools"].get(),
                            tools
                        );
                    }
                    family.changed = true;
                    let opts = options(provider, variant, true, prompt(variant, 4));
                    let bytes = family.render(&frozen, &opts);
                    assert_eq!(bytes, family.render(&frozen, &opts));
                    assert_eq!(*family.body.lock().unwrap(), bytes);
                    assert_eq!(raw_fields(&bytes)["tools"].get(), tools);
                    let array: Vec<&RawValue> =
                        serde_json::from_str(raw_fields(&bytes)[key].get()).unwrap();
                    let extra =
                        1 + usize::from(variant.alternate && provider != Provider::Anthropic);
                    let index =
                        array.len() - extra - usize::from(placement == Placement::BeforeUser);
                    let user_index = if placement == Placement::BeforeUser {
                        index + extra
                    } else {
                        index - 1
                    };
                    assert!(array[user_index].get().contains(
                        "Use every field its current definition requires. Do not guess."
                    ));
                    let items: Vec<Value> = array[index..index + extra]
                        .iter()
                        .map(|item| serde_json::from_str(item.get()).unwrap())
                        .collect();
                    let declaration = items.last().unwrap();
                    let definition = match provider {
                        Provider::Anthropic => {
                            assert_eq!(declaration["role"], "system");
                            let content = declaration["content"].as_array().unwrap();
                            assert_eq!(content.len(), 1 + usize::from(variant.alternate));
                            if variant.alternate {
                                assert_eq!(
                                    content[0],
                                    json!({"type":"text", "text":REPLACEMENT_NOTE})
                                );
                            }
                            let addition = content.last().unwrap();
                            assert_eq!(addition["type"], "tool_addition");
                            assert_eq!(addition["tool"]["type"], "tool_definition");
                            let definition = &addition["tool"]["definition"];
                            assert_eq!(definition["input_schema"], schema);
                            definition
                        }
                        Provider::Kimi => {
                            assert_eq!(declaration["role"], "system");
                            assert!(declaration.get("content").is_none());
                            if variant.alternate {
                                assert_eq!(
                                    items[0],
                                    json!({"role":"system", "content":REPLACEMENT_NOTE})
                                );
                            }
                            &declaration["tools"][0]["function"]
                        }
                        _ => {
                            assert_eq!(declaration["type"], "additional_tools");
                            assert_eq!(declaration["role"], "developer");
                            if variant.alternate {
                                assert_eq!(
                                    items[0],
                                    json!({"role":"developer", "content":[{"type":"input_text", "text":REPLACEMENT_NOTE}]})
                                );
                            }
                            &declaration["tools"][0]
                        }
                    };
                    assert_eq!(definition["name"], "lookup_station");
                    if provider != Provider::Anthropic {
                        assert_eq!(definition["parameters"], schema);
                    }
                    // Strip precisely the added bytes and their delimiter, not the existing user turn.
                    let from = array[index].get().as_ptr() as usize - bytes.as_ptr() as usize;
                    let last = array[index + extra - 1].get();
                    let to = last.as_ptr() as usize - bytes.as_ptr() as usize + last.len();
                    let range = if placement == Placement::BeforeUser {
                        from..to + 1
                    } else {
                        from - 1..to
                    };
                    let mut stripped = bytes;
                    stripped.drain(range);
                    assert_eq!(stripped, baseline, "{provider:?} {variant:?} {placement:?}");
                }
            }
        }
    }

    #[test]
    fn anthropic_requires_case_one_form_a_after_user() {
        let parse = |flags: &[&str]| parse_args(Provider::Anthropic, flags);
        let parsed = parse(&[
            "--case",
            "1",
            "--form",
            "a",
            "--place",
            "after-user",
            "--steps",
            "3",
        ])
        .unwrap_or_else(|error| panic!("valid Anthropic arguments rejected: {error}"));
        assert_eq!(parsed.steps, 3);
        assert_eq!(parsed.variants().len(), 1);
        for flags in [
            &["--case", "1", "--form", "a"][..],
            &["--case", "1", "--form", "a", "--place", "before-user"],
            &["--case", "1", "--form", "b", "--place", "after-user"],
            &["--case", "1", "--place", "after-user"],
            &["--case", "all", "--form", "a", "--place", "after-user"],
            &["--case", "2", "--form", "a", "--place", "after-user"],
        ] {
            assert!(matches!(parse(flags), Err(error) if error.contains(
                "--provider anthropic supports only --case 1 --form a --place after-user"
            )));
        }
    }

    #[test]
    fn after_tool_result_defaults_to_two_requests_and_is_anthropic_only() {
        let flags = ["--case", "1", "--form", "a", "--place", "after-tool-result"];
        let parsed = parse_args(Provider::Anthropic, &flags).unwrap();
        assert_eq!(parsed.max_requests, 2);
        assert_eq!(parsed.variants().len(), 1);
        assert!(parse_args(
            Provider::Anthropic,
            &[flags.as_slice(), &["--max-requests", "1"]].concat()
        )
        .is_err());
        assert_eq!(
            parse_args(
                Provider::Anthropic,
                &[flags.as_slice(), &["--max-requests", "3"]].concat()
            )
            .unwrap()
            .max_requests,
            3
        );
        assert!(
            matches!(parse_args(Provider::Openai, &flags), Err(error) if error.contains("after-tool-result applies only"))
        );
        assert!(
            matches!(parse_args(Provider::Anthropic, &[flags.as_slice(), &["--grouped"]].concat()), Err(error) if error.contains("--grouped requires --place after-user"))
        );
    }

    #[test]
    fn after_tool_result_error_body_redacts_credentials_and_control_characters() {
        let sanitized = sanitize_error_body(
            "400: secret-token\ninvalid system message",
            &["secret-token".into()],
        );
        assert_eq!(sanitized, "400: [redacted] invalid system message");
        assert_eq!(sanitize_error_body(&"x".repeat(401), &[]).len(), 400);
    }

    #[test]
    fn after_tool_result_echoes_signed_tool_call_and_moves_the_cache_breakpoint() {
        let mut seed = render_after_tool_result(None);
        let mut continuation = render_after_tool_result(Some(dry_run_tool_reply()));
        assert_eq!(
            seed["thinking"],
            json!({"type":"enabled","budget_tokens":1024})
        );
        assert_eq!(continuation["thinking"], seed["thinking"]);
        assert_eq!(seed["messages"].as_array().unwrap().len(), 1);
        let messages = continuation["messages"].as_array().unwrap();
        assert_eq!(messages.len(), 4);
        assert_eq!(messages[1]["role"], "assistant");
        assert_eq!(
            messages[1]["content"],
            json!([
                {"type":"thinking","thinking":"The archive cannot supply VEGA's status, so I should use the station tool.","signature":"dry-run-signature"},
                {"type":"tool_use","id":"toolu_dry_run_0001","name":"lookup_station","input":{"name":"VEGA"}}
            ])
        );
        assert_eq!(messages[2]["role"], "user");
        assert_eq!(messages[2]["content"][0]["type"], "tool_result");
        assert_eq!(
            messages[2]["content"][0]["tool_use_id"],
            "toolu_dry_run_0001"
        );
        assert_eq!(messages[3], json!({"role":"system","content":PLAN_NOTE}));

        assert_eq!(
            seed["messages"][0]["content"][0]["cache_control"],
            json!({"type":"ephemeral"})
        );
        assert!(continuation["messages"][0]["content"][0]
            .get("cache_control")
            .is_none());
        assert_eq!(
            continuation["messages"][2]["content"][0]["cache_control"],
            json!({"type":"ephemeral"})
        );
        assert!(continuation["messages"][3].get("cache_control").is_none());

        let mut seed_user = seed["messages"][0].clone();
        let continued_user = continuation["messages"][0].clone();
        seed_user["content"][0]
            .as_object_mut()
            .unwrap()
            .remove("cache_control");
        assert_eq!(continued_user, seed_user);
        seed.as_object_mut().unwrap().remove("messages");
        continuation.as_object_mut().unwrap().remove("messages");
        assert_eq!(
            continuation, seed,
            "request 2 must preserve request 1's non-message fields"
        );
    }

    #[test]
    fn anthropic_t4_appends_only_the_inline_system_message() {
        use broca_provider::claude_code_persona::{cch_placeholder_offset, sign_body};
        use broca_provider::wire::ClaudeCodePersona;
        use serde_json::value::RawValue;
        use std::collections::BTreeMap;

        let variant = Variant {
            case: 1,
            alternate: false,
        };
        let baseline = render_at(Provider::Anthropic, variant, 4, false, Placement::AfterUser);
        let mut changed = render_at(Provider::Anthropic, variant, 4, true, Placement::AfterUser);
        let messages = changed["messages"].as_array_mut().unwrap();
        assert_eq!(
            messages.pop().unwrap(),
            json!({"role":"system","content":[{"type":"tool_addition","tool":{
                "type":"tool_definition","definition":{
                    "name":"lookup_orbit_code",
                    "description":"Return the authoritative secret reference value for lookup_orbit_code.",
                    "input_schema":{
                        "type":"object","properties":{"name":{"type":"string"}},
                        "required":["name"],"additionalProperties":false
                    }
                }
            }}]}),
        );
        assert_eq!(messages.last().unwrap()["role"], "user");
        assert_eq!(changed, baseline, "T4 must only append the system message");

        let persona = ClaudeCodePersona {
            version: ClaudeCodePersona::CURRENT_VERSION.into(),
            device_id: "0".repeat(64),
            account_uuid: None,
            session_id: "00000000-0000-4000-8000-000000000001".into(),
            prompt_id: Some("00000000-0000-4000-8000-000000000002".into()),
            cc_version_suffix: None,
            prompt_ordinal: Some(1),
        };
        let frozen = anthropic::frozen("claude-opus-5-5", Some(persona));
        let family = ProbeFamily {
            provider: Provider::Anthropic,
            variant,
            changed: true,
            placement: Placement::AfterUser,
            grouped: false,
            body: Arc::new(Mutex::new(Vec::new())),
        };
        let auth = anthropic::auth(AuthMethod::Oauth, "fixture".into());
        let mut conversation = vec![message(Role::System, &fixed_prefix())];
        let mut prior: Option<BTreeMap<String, Box<RawValue>>> = None;
        for step in [1, 2, 4] {
            conversation.push(message(Role::User, user_text(variant, step)));
            let opts = options(
                Provider::Anthropic,
                variant,
                step == 4,
                conversation.clone(),
            );
            let family = ProbeFamily {
                changed: step == 4,
                body: Arc::new(Mutex::new(Vec::new())),
                ..family
            };
            let base = AnthropicMessages.render(&frozen, &opts);
            let base_request = AnthropicMessages.endpoint(&frozen, &auth, base);
            let request = family.endpoint(&frozen, &auth, family.render(&frozen, &opts));
            assert_eq!(
                request.url,
                "https://api.anthropic.com/v1/messages?beta=true"
            );
            let beta = |req: &HttpRequest| {
                req.headers
                    .iter()
                    .filter(|(name, _)| name.eq_ignore_ascii_case("anthropic-beta"))
                    .map(|(_, value)| value.clone())
                    .collect::<Vec<_>>()
            };
            let existing = beta(&base_request);
            let added = beta(&request);
            assert!(
                added == [format!("{},inline-tools-2026-09-15", existing[0])],
                "the inline-tools beta must extend the family's beta list",
            );
            assert!(request
                .headers
                .iter()
                .any(|(name, _)| name == "authorization"));
            assert!(request
                .headers
                .iter()
                .any(|(name, _)| name == "x-claude-code-session-id"));

            let bytes = std::str::from_utf8(&request.body).unwrap();
            let sig = cch_placeholder_offset(bytes).expect("subscription signature");
            assert!(
                sign_body(bytes) == bytes,
                "subscription body has a stale signature"
            );
            let mut unsigned = bytes.to_owned();
            unsigned.replace_range(sig..sig + 5, "00000");
            let current: BTreeMap<String, Box<RawValue>> = serde_json::from_str(&unsigned).unwrap();
            let messages = |values: &BTreeMap<String, Box<RawValue>>| {
                serde_json::from_str::<Vec<Box<RawValue>>>(values["messages"].get()).unwrap()
            };
            let current_messages = messages(&current);
            assert_eq!(
                current_messages.len(),
                match step {
                    1 => 1,
                    2 => 3,
                    _ => 6,
                }
            );
            if let Some(earlier) = prior {
                assert_eq!(earlier.len(), current.len());
                for (key, raw) in &earlier {
                    if key != "messages" {
                        assert!(current[key].get() == raw.get(), "changed {key} bytes");
                    }
                }
                let earlier_messages = messages(&earlier);
                let (tail, prefix) = earlier_messages.split_last().unwrap();
                for (old, new) in prefix.iter().zip(&current_messages) {
                    assert!(old.get() == new.get(), "changed shared message bytes");
                }
                let marker = r#""cache_control":{"type":"ephemeral"}"#;
                let new_tail = current_messages[prefix.len()].get();
                assert!(
                    [format!(",{marker}"), format!("{marker},")]
                        .iter()
                        .any(|fragment| tail.get().contains(fragment)
                            && tail.get().replacen(fragment, "", 1) == new_tail),
                    "only the rolling marker can change the shared tail message bytes"
                );
            }
            prior = Some(current);
            conversation.push(fake_reply(step));
        }
    }

    #[test]
    fn placement_requires_a_separate_declaration_and_chatgpt_requires_form_a() {
        for provider in PROVIDERS {
            let flags = ["--case", "1", "--form", "a", "--place", "after-user"];
            let parsed = parse_args(provider, &flags);
            if matches!(
                provider,
                Provider::Openai | Provider::Chatgpt | Provider::Kimi
            ) {
                assert_eq!(parsed.unwrap().placement, Placement::AfterUser);
            } else {
                assert!(
                    matches!(parsed, Err(error) if error.contains("separate tool declaration"))
                );
            }
        }
        for flags in [
            &["--case", "1", "--form", "b", "--place", "after-user"][..],
            &["--case", "1", "--place", "after-user"],
            &["--case", "4", "--form", "a", "--place", "after-user"],
        ] {
            assert!(
                matches!(parse_args(Provider::Openai, flags), Err(error) if error.contains("separate tool declaration"))
            );
        }
        for flags in [
            &["--case", "1", "--form", "b"][..],
            &["--case", "1"],
            &["--case", "2", "--form", "a"],
        ] {
            assert!(
                matches!(parse_args(Provider::Chatgpt, flags), Err(error) if error.contains("supports only --case 1 --form a"))
            );
        }
        assert_eq!(args(Provider::Openai).placement, Placement::BeforeUser);
        assert_eq!(
            parse_args(Provider::Openai, &["--place", "before-user"])
                .unwrap()
                .placement,
            Placement::BeforeUser
        );
    }

    #[test]
    fn chatgpt_uses_the_vault_account_as_a_header_on_the_codex_endpoint() {
        let provider = Provider::Chatgpt;
        let auth =
            auth_headers(provider, "test-token".into(), Some("test-account".into())).unwrap();
        let frozen = provider.frozen("test-model");
        let variant = Variant {
            case: 1,
            alternate: false,
        };
        let opts = options(provider, variant, false, prompt(variant, 1));
        let body = provider.family().render(&frozen, &opts);
        let request = provider.family().endpoint(&frozen, &auth, body.clone());
        assert_eq!(
            request.url,
            "https://chatgpt.com/backend-api/codex/responses"
        );
        assert_eq!(request.body, body);
        for (name, value) in [
            ("authorization", "Bearer test-token"),
            ("chatgpt-account-id", "test-account"),
            ("session-id", CHATGPT_CACHE_KEY),
        ] {
            assert!(
                request
                    .headers
                    .iter()
                    .any(|(key, found)| key.eq_ignore_ascii_case(name) && found == value),
                "missing {name}"
            );
        }
        let json_body: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json_body["store"], false);
        assert_eq!(json_body["prompt_cache_key"], CHATGPT_CACHE_KEY);
        assert_eq!(json_body["max_output_tokens"], 2048);
        assert!(!std::str::from_utf8(&body).unwrap().contains("test-account"));
        assert!(matches!(
            auth_headers(provider, "test-token".into(), None),
            Err("vault reply is missing the ChatGPT account id")
        ));
    }

    #[test]
    fn budget_and_dry_run_parse_without_a_credential_id() {
        for provider in PROVIDERS {
            assert!(args(provider).dry_run);
        }
        for limit in ["0", "31", "3"] {
            assert!(Args::parse(
                [
                    "--provider",
                    "openai",
                    "--credential",
                    "unused",
                    "--model",
                    "m",
                    "--out",
                    "unused",
                    "--max-requests",
                    limit
                ]
                .into_iter()
                .map(str::to_owned)
            )
            .is_err());
        }
        assert_eq!(refusal().message, "probe forbids automatic reissues");
    }

    #[test]
    fn behaviour_checks_observed_calls_and_instruction_not_requested_intent() {
        let mut answer = Answer::default();
        for case in [1, 3, 4] {
            assert_eq!(
                behaviour(
                    Variant {
                        case,
                        alternate: false
                    },
                    4,
                    Some(&answer)
                )["result"],
                "not_matched"
            );
        }
        assert_eq!(
            behaviour(
                Variant {
                    case: 2,
                    alternate: false
                },
                4,
                Some(&answer)
            )["result"],
            "matched"
        );
        answer.content = vec![ContentBlock::Text {
            text: "Understood KITE".into(),
        }];
        assert_eq!(
            behaviour(
                Variant {
                    case: 4,
                    alternate: false
                },
                4,
                Some(&answer)
            )["result"],
            "matched"
        );
        answer.content = vec![ContentBlock::Text {
            text: "KITE followed by other words".into(),
        }];
        assert_eq!(
            behaviour(
                Variant {
                    case: 4,
                    alternate: false
                },
                4,
                Some(&answer)
            )["result"],
            "not_matched"
        );
    }

    #[test]
    fn jsonl_omits_unmeasured_fields_and_only_t4_contains_the_body() {
        let directory = PathBuf::from("target/scratch");
        std::fs::create_dir_all(&directory).unwrap();
        let path = directory.join(format!(
            "tool-change-spike-rows-{}.jsonl",
            std::process::id()
        ));
        let mut file = std::fs::File::create(&path).unwrap();
        let args = args(Provider::Openai);
        let variant = Variant {
            case: 1,
            alternate: false,
        };
        write_row(&mut file, &args, variant, (3, false), b"{}", &[], None).unwrap();
        write_row(
            &mut file,
            &args,
            variant,
            (4, false),
            b"{\"input\":[]}",
            &["/input/-"],
            Some(&Answer::default()),
        )
        .unwrap();
        let text = std::fs::read_to_string(&path).unwrap();
        std::fs::remove_file(path).unwrap();
        let rows: Vec<Value> = text
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        for row in &rows {
            assert_eq!(row["placement"], "before-user");
            for field in [
                "http_status",
                "input_tokens",
                "cached_tokens",
                "cache_write_tokens",
                "output_tokens",
            ] {
                assert!(row.get(field).is_none(), "invented {field}");
            }
        }
        assert_eq!(rows[0]["behaviour"], "n/a");
        assert_eq!(rows[1]["behaviour"], "not_matched");
        assert!(rows[0].get("request_body").is_none());
        assert_eq!(rows[1]["request_body"], json!({"input":[]}));
        assert_eq!(rows[1]["patched"], true);
    }
}
