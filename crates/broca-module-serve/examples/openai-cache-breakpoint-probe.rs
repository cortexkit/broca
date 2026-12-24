//! Measure Responses API cache breakpoints and a mid-thread tool addition, at most eight sends.
//! `openai-cache-breakpoint-probe --dry-run --out dry.jsonl` only renders synthetic requests.
//! Add `--only deep-history` to run a separate four-request breakpoint comparison instead.
//! Use `--route chatgpt --only deep-history` to target the Codex WebSocket backend.
//! Use `--only audio` on either route to send one synthetic WAV to GPT-6.3 Astra.
//! Use `--only persistent` on either route for one persistent-reasoning run of GPT-6.3 Astra, at
//! most three requests, built as Model Runner builds them: on `api`, the deadline request with
//! OpenAI's clock tool, its timing items (the `reasoning_deadline` item, clock calls) and, after a
//! tool round trip, the `configuration_update` renewal; on `chatgpt`, the texts read from the
//! sign-in's models endpoint, the instructions, budget and time reminder, a `clock.curr_time`
//! round trip answered as the runner answers it, and the 12-hour budget renewal. A dry run
//! reads nothing and uses synthetic texts.
//! For a live run use `--credential apikey:openai[:label] --out live.jsonl` with a devtools handle.
//! The ChatGPT route uses `--credential chatgpt:openai[:label]` instead.
//! Live rows contain usage, tool-call observations and scrubbed errors, not prompts or replies.

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use broca_core::{
    media_request::SessionMedia,
    media_store::{MediaBytes, MediaReadError},
    media_validation::validate_media,
    provider::{MediaRequestRenderer, StepRuntime},
    Provider as _,
};
use broca_module_serve::{
    chatgpt_identity, vault_config::load_devtools_handle, AuthMethod, CredentialId,
};
use broca_protocol::{
    media_event::{MediaEvent, MediaInput, MediaLimits, MediaMessage},
    tool_addition::{AdditionPart, ToolAddition, ToolAdditionForm, ToolDefinition},
    BindIdentity, CallOptions, ContentBlock, MediaRef, Message, NormalizedEvent, ProviderControl,
    ProviderError, Role, StepId, ToolCall, ToolCallId, ToolOutput, ToolResult, Usage,
};
use broca_provider::{
    credential_hosts::CredentialHosts,
    families::{
        default_quirks, openai_responses_chatgpt_frozen_config, openai_responses_frozen_config,
        OpenAiResponses, OpenAiResponsesChatgpt,
    },
    media_profile::freeze_media_profile,
    media_request::{MediaAging, MediaIndex},
    policy::{ReasoningPolicy, SystemPromptPolicy},
    spec::{AuthKind, InputModalities, ModelSpec, ProviderSpec, WireFamilyId},
    wire::{AuthHandle, FrozenRenderConfig, HttpRequest, StreamNormalizer, WireFamily},
    LiveProvider,
};
use clap::Parser;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    fs::{File, OpenOptions},
    io::Write as _,
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

const MODEL: &str = "gpt-6.2-sol";
const AUDIO_MODEL: &str = "gpt-6.3-astra";
const BASE: &str = "https://api.openai.com/v1";
const HOST: &str = "api.openai.com";
const CHATGPT_BASE: &str = "https://chatgpt.com/backend-api/codex";
const CHATGPT_HOST: &str = "chatgpt.com";
const CHATGPT_ENDPOINT: &str = "wss://chatgpt.com/backend-api/codex/responses";
const PROBE: &str = "openai-cache-breakpoint-probe";
const REQUEST_CAP: usize = 8;
const DEEP_REQUEST_CAP: usize = 4;
const DEEP_EXCHANGES: usize = 40;
const DEEP_EDIT_EXCHANGE: usize = 14; // Zero-based user/assistant exchange index.
const DEEP_MARKED_USER_ITEM: usize = 1 + 2 * (DEEP_EDIT_EXCHANGE - 1);
const FILLER: &str = " Amber birds circle quiet lakes while silver clouds drift over green hills.";
const TIMEOUT: Duration = Duration::from_secs(180);
const TOOL_A: &str = "lookup_station_status";
const TOOL_B: &str = "lookup_orbit_code";
const NO_REISSUE: &str = "probe forbids automatic reissues";

type ProbeResult<T> = Result<T, Box<dyn std::error::Error>>;

#[derive(Parser)]
struct Args {
    /// Render without accessing subc, the vault, or OpenAI.
    #[arg(long)]
    dry_run: bool,
    #[arg(long, required_unless_present = "dry_run")]
    credential: Option<String>,
    /// OpenAI platform Responses API or the ChatGPT sign-in route.
    #[arg(long, value_enum, default_value = "api")]
    route: Route,
    /// Run only the four-request deep-history comparison or the single-request WAV check.
    #[arg(long, value_enum)]
    only: Option<Only>,
    /// JSONL output; refuses to overwrite an existing file.
    #[arg(long)]
    out: PathBuf,
}

#[derive(Clone, Copy, clap::ValueEnum)]
enum Only {
    DeepHistory,
    Audio,
    /// One persistent-reasoning run on the chosen route, at most three requests.
    Persistent,
}

#[derive(Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
enum Route {
    Api,
    Chatgpt,
}

impl Route {
    fn family(self) -> &'static dyn WireFamily {
        match self {
            Self::Api => &OpenAiResponses,
            Self::Chatgpt => &OpenAiResponsesChatgpt,
        }
    }

    fn base(self) -> &'static str {
        match self {
            Self::Api => BASE,
            Self::Chatgpt => CHATGPT_BASE,
        }
    }

    fn host(self) -> &'static str {
        match self {
            Self::Api => HOST,
            Self::Chatgpt => CHATGPT_HOST,
        }
    }
}

fn frozen(
    route: Route,
    model: &str,
    cache_key: String,
    dry_run: bool,
) -> ProbeResult<FrozenRenderConfig> {
    let mut frozen = match route {
        Route::Api => openai_responses_frozen_config(model),
        Route::Chatgpt => openai_responses_chatgpt_frozen_config(model),
    };
    frozen.base_url = Some(route.base().into());
    frozen.max_output_tokens = 2048;
    frozen.system_prompt = SystemPromptPolicy::DeveloperMessage;
    frozen.reasoning = ReasoningPolicy::OpenAiResponsesReasoning {
        effort: "low".into(),
        summary: None,
    };
    frozen.static_options = json!({
        "parallel_tool_calls": false,
        "store": false,
    });
    match route {
        Route::Api => frozen.static_options["prompt_cache_options"] = json!({"mode": "implicit"}),
        Route::Chatgpt => {
            // Use the ordinary Codex body and headers. A synthetic identity keeps this probe
            // separate from existing sessions and stable across an arm's warm and edit requests.
            let bind = BindIdentity::new(PathBuf::from("."), PROBE, cache_key.clone());
            let started_at = if dry_run {
                0
            } else {
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)?
                    .as_millis() as u64
            };
            frozen.chatgpt_wire = Some(chatgpt_identity::fresh(
                &cache_key, &bind, &cache_key, started_at,
            )?);
        }
    }
    frozen.prompt_cache_key = Some(cache_key);
    Ok(frozen)
}

fn text(role: Role, text: impl Into<String>) -> Message {
    Message::new(
        role,
        vec![ContentBlock::Text {
            text: text.into().into(),
        }],
    )
}

fn prefix(cache_key: &str) -> Message {
    developer_prefix(cache_key, 920)
}

fn developer_prefix(cache_key: &str, filler_repetitions: usize) -> Message {
    text(
        Role::System,
        format!(
            "Synthetic cache experiment {cache_key}. Ignore the following filler. \
             Follow only the most recent user request.{}",
            FILLER.repeat(filler_repetitions),
        ),
    )
}

fn breakpoint_options(cache_key: &str, changed: bool) -> CallOptions {
    let marker = if changed { "SAPPHIRE" } else { "AMBER" };
    let mut prompt = vec![
        prefix(cache_key),
        text(Role::User, format!("Record the sample label {marker}.")),
        text(Role::Assistant, "Sample label recorded."),
    ];
    // Fourteen pairs after the edited exchange put the edit 30 items before the final user.
    for n in 1..=14 {
        prompt.push(text(Role::User, format!("Confirm checkpoint {n}.")));
        prompt.push(text(Role::Assistant, format!("Checkpoint {n} confirmed.")));
    }
    prompt.push(text(
        Role::User,
        "Ignore the history and reply only with OK.",
    ));
    CallOptions::new(prompt)
}

fn deep_history_options(cache_key: &str, changed: bool) -> CallOptions {
    // The developer block clears the 1,024-token threshold without dominating the history.
    let mut prompt = vec![developer_prefix(cache_key, 80)];
    let filler = FILLER.repeat(30);
    for exchange in 0..DEEP_EXCHANGES {
        let label = if changed && exchange == DEEP_EDIT_EXCHANGE {
            "SAPPHIRE"
        } else {
            "AMBER"
        };
        prompt.push(text(
            Role::User,
            format!("Record the sample label {label} for exchange {exchange}.{filler}"),
        ));
        prompt.push(text(
            Role::Assistant,
            format!("Sample label recorded for exchange {exchange}.{filler}"),
        ));
    }
    prompt.push(text(
        Role::User,
        "Ignore the history and reply only with OK.",
    ));
    CallOptions::new(prompt)
}

fn tool(name: &str, description: &str) -> ToolDefinition {
    ToolDefinition {
        name: name.into(),
        description: description.into(),
        input_schema: json!({
            "type": "object",
            "properties": {"station": {"type": "string"}},
            "required": ["station"],
            "additionalProperties": false,
        })
        .into(),
    }
}

fn tool_b_declaration() -> Message {
    let mut message = Message::new(Role::System, vec![]);
    message.turn_system = true;
    message.tool_addition = Some(ToolAddition {
        form: ToolAdditionForm::ResponsesAdditionalTools,
        parts: vec![AdditionPart::Tool(tool(
            TOOL_B,
            "Look up a station's orbit code.",
        ))],
    });
    message
}

fn tool_options(prompt: &[Message]) -> CallOptions {
    let mut opts = CallOptions::new(prompt.to_vec());
    opts.tools = vec![tool(TOOL_A, "Look up a station's operational status.").as_tool()].into();
    opts
}

#[derive(Clone, Copy)]
enum BreakpointPatch {
    Unmodified,
    DeveloperBreakpoint,
    HistoryUser { marked: bool },
}

/// Delegate to the selected production family, then add a breakpoint if the case calls for one.
struct ProbeFamily {
    route: Route,
    patch: BreakpointPatch,
}

impl WireFamily for ProbeFamily {
    fn shape(&self, frozen: &FrozenRenderConfig, opts: &CallOptions) -> Value {
        let mut body = self.route.family().shape(frozen, opts);
        let (index, role, marked) = match self.patch {
            BreakpointPatch::Unmodified => return body,
            BreakpointPatch::DeveloperBreakpoint => (0, "developer", true),
            BreakpointPatch::HistoryUser { marked } => (DEEP_MARKED_USER_ITEM, "user", marked),
        };
        let item = &mut body["input"][index];
        assert_eq!(item["role"], role);
        let content = &mut item["content"];
        // Use a content block in both arms even if the family renders the user text as a
        // string, so only the marker changes the representation sent to the backend.
        if let Some(text) = content.as_str() {
            *content = json!([{"type": "input_text", "text": text}]);
        }
        let block = &mut content[0];
        assert_eq!(block["type"], "input_text");
        if marked {
            block["prompt_cache_breakpoint"] = json!({"mode": "explicit"});
        }
        body
    }

    fn endpoint(
        &self,
        frozen: &FrozenRenderConfig,
        auth: &AuthHandle,
        body: Vec<u8>,
    ) -> HttpRequest {
        self.route.family().endpoint(frozen, auth, body)
    }

    fn normalizer(
        &self,
        frozen: &FrozenRenderConfig,
        step_id: StepId,
    ) -> Box<dyn StreamNormalizer> {
        self.route.family().normalizer(frozen, step_id)
    }
}

struct Credentials {
    /// The credential id the probe was given, which models answers are cached under.
    id: String,
    token: String,
    account: Option<String>,
    hosts: CredentialHosts,
}

fn chatgpt_account_id(account: Option<&str>, token: &str) -> Option<String> {
    if let Some(account) = account.filter(|s| !s.trim().is_empty()) {
        return Some(account.to_owned());
    }
    let payload = URL_SAFE_NO_PAD.decode(token.split('.').nth(1)?).ok()?;
    let value: Value = serde_json::from_slice(&payload).ok()?;
    [
        "/https:~1~1api.openai.com~1auth/chatgpt_account_id",
        "/chatgpt_account_id",
        "/organizations/0/id",
    ]
    .into_iter()
    .find_map(|path| {
        value
            .pointer(path)?
            .as_str()
            .filter(|s| !s.trim().is_empty())
    })
    .map(str::to_owned)
}

fn auth_handle(token: &str, account: Option<&str>) -> AuthHandle {
    match account {
        Some(account) => AuthHandle::Headers(vec![
            ("authorization".into(), format!("Bearer {token}")),
            ("chatgpt-account-id".into(), account.into()),
        ]),
        None => AuthHandle::Bearer(token.into()),
    }
}

impl Credentials {
    async fn load(route: Route, id: &str) -> ProbeResult<Self> {
        let raw_id = id.to_owned();
        let id = CredentialId::parse(id).ok_or("invalid credential id")?;
        let (method, credential_kind) = match route {
            Route::Api => (AuthMethod::ApiKey, "apikey:openai"),
            Route::Chatgpt => (AuthMethod::Chatgpt, "chatgpt:openai"),
        };
        if id.method != method || id.provider != "openai" {
            return Err(
                format!("the selected route requires a {credential_kind} credential").into(),
            );
        }
        let handle =
            load_devtools_handle(&id).map_err(|_| "devtools credential handle unavailable")?;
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
        let identity = BindIdentity::new(std::env::current_dir()?, PROBE, PROBE);
        let vault = broca_subc::VaultClient::new(
            Arc::new(conn),
            "claustrum",
            &identity,
            Duration::from_secs(10),
        );
        // The socket probe needs a token that remains valid through all four requests.
        let min_valid_ms = (route == Route::Chatgpt).then_some(35 * 60 * 1000);
        let secret = vault
            .get(&handle, min_valid_ms, false)
            .await
            .result
            .map_err(|_| "vault credential.get refused")?;
        if secret.token.trim().is_empty() {
            return Err("vault returned an empty credential".into());
        }
        // A devtools reply may omit hosts. Honor any explicit restriction, then allow only
        // the probe's fixed host, even if the vault record listed other hosts.
        if let Some(hosts) = secret.hosts {
            let endpoint = match route {
                Route::Api => BASE,
                Route::Chatgpt => CHATGPT_ENDPOINT,
            };
            CredentialHosts::from_record(Some(&hosts))
                .check_url(endpoint)
                .map_err(|_| format!("vault credential does not allow {}", route.host()))?;
        }
        let account = if route == Route::Chatgpt {
            Some(
                chatgpt_account_id(secret.account_id.as_deref(), &secret.token)
                    .ok_or("ChatGPT account id unavailable")?,
            )
        } else {
            None
        };
        Ok(Self {
            id: raw_id,
            token: secret.token,
            account,
            hosts: CredentialHosts::from_record(Some(&[route.host().into()])),
        })
    }

    fn scrub(&self, message: &str) -> String {
        let mut message = message
            .replace(&format!("Bearer {}", self.token), "[redacted]")
            .replace(&self.token, "[redacted]");
        if let Some(account) = &self.account {
            message = message.replace(account, "[redacted]");
        }
        message
            .chars()
            .map(|c| if c.is_control() { ' ' } else { c })
            .take(400)
            .collect()
    }

    // Keep unfamiliar counter names and nesting without recording free-form provider strings.
    fn scrub_usage(&self, value: Value) -> Option<Value> {
        match value {
            Value::String(_) => None,
            Value::Array(values) => Some(Value::Array(
                values
                    .into_iter()
                    .map(|value| self.scrub_usage(value).unwrap_or(Value::Null))
                    .collect(),
            )),
            Value::Object(fields) => Some(Value::Object(
                fields
                    .into_iter()
                    .filter_map(|(name, value)| {
                        self.scrub_usage(value)
                            .map(|value| (self.scrub(&name), value))
                    })
                    .collect(),
            )),
            value => Some(value),
        }
    }
}

fn no_reissue() -> ProviderError {
    serde_json::from_value(json!({"class":"permanent", "message":NO_REISSUE})).unwrap()
}

// Measure only the first physical send. Retries or a gzip fallback would change the cache state.
#[derive(Default)]
struct OneSend {
    sent: AtomicBool,
    usage_raw: Mutex<Option<Value>>,
}

#[async_trait::async_trait]
impl broca_core::run::AttemptHook for OneSend {
    async fn before_send(
        &self,
        _send: broca_core::run::PhysicalSend,
        _cancel: tokio_util::sync::CancellationToken,
    ) -> Result<broca_records::record::AttemptId, ProviderError> {
        if self.sent.swap(true, Ordering::SeqCst) {
            return Err(no_reissue());
        }
        broca_core::attempt_id::mint_attempt_id().map_err(|_| no_reissue())
    }

    async fn finished(
        &self,
        _id: broca_records::record::AttemptId,
        _attempt: broca_protocol::ModelAttempt,
        _outcome: broca_records::record::BillingAttemptOutcome,
        response: Option<broca_records::record::AttemptEnvelope>,
    ) -> Result<(), ProviderError> {
        if let Some(raw) = response.and_then(|envelope| envelope.usage_raw) {
            *self.usage_raw.lock().unwrap() = Some(raw);
        }
        Ok(())
    }
}

#[derive(Default)]
struct Answer {
    status: Option<u16>,
    transport: Option<String>,
    usage: Usage,
    usage_raw: Option<Value>,
    reply: Option<Message>,
    error: Option<String>,
    error_status: Option<u16>,
    error_code: Option<String>,
}

impl Answer {
    fn calls(&self) -> impl Iterator<Item = &ToolCall> {
        self.reply.iter().flat_map(|reply| {
            reply.content.iter().filter_map(|block| match block {
                ContentBlock::ToolCall(call) => Some(call),
                _ => None,
            })
        })
    }
}

async fn send(
    family: ProbeFamily,
    frozen: FrozenRenderConfig,
    opts: CallOptions,
    credentials: &Credentials,
    media: Option<Arc<MediaRequestRenderer>>,
) -> Answer {
    let provider = LiveProvider::new(
        family,
        frozen,
        auth_handle(&credentials.token, credentials.account.as_deref()),
    )
    .with_credential_hosts(credentials.hosts.clone());
    if let Some(renderer) = media {
        provider.set_media_request_renderer(renderer);
    }
    let cancel = tokio_util::sync::CancellationToken::new();
    let one_send = Arc::new(OneSend::default());
    let mut answer = Answer::default();
    let exchange = async {
        let mut finished = false;
        let mut events = provider
            .step_with_runtime(
                StepId(1),
                Arc::new(opts),
                StepRuntime {
                    cancel: cancel.clone(),
                    deadline: Some(tokio::time::Instant::now() + TIMEOUT),
                    first_attempt: 0,
                    seal: None,
                    progress: None,
                    before_attempt: None,
                    attempt_hook: Some(one_send.clone()),
                },
            )
            .await;
        while let Some(event) = events.recv().await {
            match event {
                NormalizedEvent::Control(ProviderControl::AttemptFinished { attempt }) => {
                    answer.status = answer.status.or(attempt.http_status);
                    if answer.transport.is_none() {
                        answer.transport = attempt.transport;
                    }
                }
                NormalizedEvent::Control(ProviderControl::AssistantMessage { message }) => {
                    answer.reply = Some(Message::new(Role::Assistant, message.content));
                }
                NormalizedEvent::Control(ProviderControl::Finished { usage, .. }) => {
                    answer.usage = usage;
                    finished = true;
                }
                NormalizedEvent::Control(ProviderControl::Error { error, .. }) => {
                    answer.status = answer.status.or(error.status);
                    answer.error_status = error.status;
                    answer.error_code = error
                        .provider_code
                        .as_deref()
                        .map(|code| credentials.scrub(code));
                    answer.error =
                        Some(if error.message == NO_REISSUE && answer.status.is_some() {
                            "provider request failed; transport retry refused".into()
                        } else {
                            credentials.scrub(&error.message)
                        });
                }
                _ => {}
            }
        }
        if !finished && answer.error.is_none() {
            answer.error = Some("stream ended without terminal success".into());
        }
    };
    if tokio::time::timeout(TIMEOUT + Duration::from_secs(5), exchange)
        .await
        .is_err()
    {
        answer.error = Some("request deadline exceeded".into());
    }
    cancel.cancel();
    answer.usage_raw = one_send
        .usage_raw
        .lock()
        .unwrap()
        .take()
        .and_then(|usage| credentials.scrub_usage(usage));
    answer
}

struct Probe {
    route: Route,
    credentials: Option<Credentials>,
    out: File,
    requests: usize,
    request_cap: usize,
}

impl Probe {
    async fn request(
        &mut self,
        step: &str,
        frozen: &FrozenRenderConfig,
        opts: CallOptions,
        patch: BreakpointPatch,
        dry_reply: Option<Message>,
    ) -> ProbeResult<Answer> {
        if self.requests >= self.request_cap {
            return Err("probe request cap reached".into());
        }
        self.requests += 1;
        let family = ProbeFamily {
            route: self.route,
            patch,
        };
        let mut row = json!({
            "dry_run": self.credentials.is_none(),
            "request": self.requests,
            "step": step,
            "model": MODEL,
        });
        if self.route == Route::Chatgpt {
            row["route"] = json!("chatgpt");
        }
        let answer = match &self.credentials {
            None => {
                let request = family.endpoint(
                    frozen,
                    &auth_handle(
                        "dry-run",
                        (self.route == Route::Chatgpt).then_some("dry-run-account"),
                    ),
                    family.render(frozen, &opts),
                );
                let mut names: Vec<_> = request
                    .headers
                    .iter()
                    .map(|(name, _)| name.as_str())
                    .collect();
                let mut body: Value = serde_json::from_slice(&request.body)?;
                if self.route == Route::Chatgpt {
                    // Preview the frame without live-only upgrade and stream-start state.
                    names.retain(|name| !matches!(*name, "content-type" | "accept"));
                    names.push("openai-beta");
                    body["type"] = json!("response.create");
                    row["url"] = json!(CHATGPT_ENDPOINT);
                    row["transport"] = json!("websocket");
                } else {
                    row["url"] = json!(request.url);
                }
                row["header_names"] = json!(names);
                row["request_body"] = body;
                Answer {
                    reply: dry_reply,
                    ..Answer::default()
                }
            }
            Some(credentials) => {
                let answer = send(family, frozen.clone(), opts, credentials, None).await;
                if self.route == Route::Chatgpt {
                    for (key, value) in [
                        ("transport", json!(answer.transport)),
                        ("error_status", json!(answer.error_status)),
                        ("error_code", json!(answer.error_code)),
                        ("usage_raw", json!(answer.usage_raw)),
                    ] {
                        if !value.is_null() {
                            row[key] = value;
                        }
                    }
                }
                for (key, value) in [
                    ("http_status", answer.status.map(u64::from)),
                    ("fresh_input_tokens", answer.usage.input_tokens),
                    ("cached_tokens", answer.usage.cached_input_tokens),
                    ("cache_write_tokens", answer.usage.cache_write_tokens),
                    ("output_tokens", answer.usage.output_tokens),
                ] {
                    if let Some(value) = value {
                        row[key] = json!(value);
                    }
                }
                if let Some(error) = &answer.error {
                    row["error"] = json!(error);
                } else {
                    row["tool_call_count"] = json!(answer.calls().count());
                    row["called_tool_a"] =
                        json!(answer.calls().any(|call| call.tool_name == TOOL_A));
                    row["called_tool_b"] =
                        json!(answer.calls().any(|call| call.tool_name == TOOL_B));
                }
                answer
            }
        };
        serde_json::to_writer(&mut self.out, &row)?;
        writeln!(self.out)?;
        self.out.flush()?;
        Ok(answer)
    }
}

#[derive(Clone, Copy)]
enum BreakpointCase {
    InitialDeveloper,
    DeepHistory,
}

async fn run_breakpoints(
    probe: &mut Probe,
    key: &str,
    case: BreakpointCase,
    marked: bool,
) -> ProbeResult<bool> {
    let frozen = frozen(probe.route, MODEL, key.into(), probe.credentials.is_none())?;
    let (steps, family) = match (case, marked) {
        (BreakpointCase::InitialDeveloper, false) => (
            ["no_breakpoint_warm", "no_breakpoint_edit"],
            BreakpointPatch::Unmodified,
        ),
        (BreakpointCase::InitialDeveloper, true) => (
            ["breakpoint_warm", "breakpoint_edit"],
            BreakpointPatch::DeveloperBreakpoint,
        ),
        (BreakpointCase::DeepHistory, false) => (
            ["deep_no_breakpoint_warm", "deep_no_breakpoint_edit"],
            BreakpointPatch::HistoryUser { marked },
        ),
        (BreakpointCase::DeepHistory, true) => (
            ["deep_breakpoint_warm", "deep_breakpoint_edit"],
            BreakpointPatch::HistoryUser { marked },
        ),
    };
    for (step, changed) in steps.into_iter().zip([false, true]) {
        let opts = match case {
            BreakpointCase::InitialDeveloper => breakpoint_options(key, changed),
            BreakpointCase::DeepHistory => deep_history_options(key, changed),
        };
        if probe
            .request(step, &frozen, opts, family, None)
            .await?
            .error
            .is_some()
        {
            return Ok(false);
        }
    }
    Ok(true)
}

// Only dry runs supply a fixed call. Live continuations echo the provider's actual reply and ID.
fn fixture_call(tool_name: &str, id: &str) -> Message {
    Message::new(
        Role::Assistant,
        vec![ContentBlock::ToolCall(ToolCall {
            tool_call_id: ToolCallId(id.into()),
            tool_name: tool_name.into(),
            input: json!({"station":"VEGA"}).into(),
            thought_signature: None,
            provider_state: None,
        })],
    )
}

fn append_tool_result(prompt: &mut Vec<Message>, answer: Answer, tool: &str, value: &str) -> bool {
    let call_id = {
        let mut calls = answer.calls();
        let Some(call) = calls
            .next()
            .filter(|call| call.tool_name == tool && answer.error.is_none())
        else {
            return false;
        };
        if calls.next().is_some() {
            return false;
        }
        call.tool_call_id.clone()
    };
    let result = ToolResult {
        tool_call_id: call_id,
        output: ToolOutput::Text { text: value.into() },
        cut: None,
        provider_error_code: None,
        refused: false,
        is_error: false,
    };
    prompt.extend([
        answer
            .reply
            .expect("a tool call must come from an assistant reply"),
        Message::new(Role::Tool, vec![ContentBlock::ToolResult(result)]),
    ]);
    true
}

async fn run_tools(probe: &mut Probe, key: &str) -> ProbeResult<bool> {
    let frozen = frozen(probe.route, MODEL, key.into(), probe.credentials.is_none())?;
    let mut prompt = vec![
        prefix(key),
        text(Role::User, format!("Call {TOOL_A} exactly once for station VEGA. After receiving its result, reply only with the status.")),
    ];
    let a = probe
        .request(
            "tools_a_call",
            &frozen,
            tool_options(&prompt),
            BreakpointPatch::Unmodified,
            Some(fixture_call(TOOL_A, "call_dry_run_a")),
        )
        .await?;
    if !append_tool_result(&mut prompt, a, TOOL_A, "operational") {
        return Ok(false);
    }
    let before = probe
        .request(
            "tools_a_result_before_addition",
            &frozen,
            tool_options(&prompt),
            BreakpointPatch::Unmodified,
            Some(text(Role::Assistant, "operational")),
        )
        .await?;
    if before.error.is_some() || before.calls().next().is_some() {
        return Ok(false);
    }
    let Some(reply) = before.reply else {
        return Ok(false);
    };
    prompt.extend([
        reply,
        tool_b_declaration(),
        text(Role::User, format!("Call {TOOL_B} exactly once for station VEGA. After receiving its result, reply only with the orbit code.")),
    ]);
    let b = probe
        .request(
            "tools_b_call_after_addition",
            &frozen,
            tool_options(&prompt),
            BreakpointPatch::Unmodified,
            Some(fixture_call(TOOL_B, "call_dry_run_b")),
        )
        .await?;
    if !append_tool_result(&mut prompt, b, TOOL_B, "VGA-42") {
        return Ok(false);
    }
    let done = probe
        .request(
            "tools_b_result",
            &frozen,
            tool_options(&prompt),
            BreakpointPatch::Unmodified,
            None,
        )
        .await?;
    Ok(done.error.is_none() && done.calls().next().is_none())
}

fn tone_wav() -> Vec<u8> {
    let sample_rate = 16_000u32;
    let sample_count = sample_rate * 3 / 2;
    let data_len = sample_count * 2;
    let mut wav = b"RIFF".to_vec();
    wav.extend_from_slice(&(36 + data_len).to_le_bytes());
    wav.extend_from_slice(b"WAVEfmt \x10\0\0\0\x01\0\x01\0"); // PCM mono
    wav.extend_from_slice(&sample_rate.to_le_bytes());
    wav.extend_from_slice(&(sample_rate * 2).to_le_bytes());
    wav.extend_from_slice(b"\x02\0\x10\0data"); // 16-bit samples
    wav.extend_from_slice(&data_len.to_le_bytes());
    for i in 0..sample_count {
        // Two tones separated by half a second of silence.
        let amplitude = if (sample_rate / 2..sample_rate).contains(&i) {
            0i16
        } else if (i / 20).is_multiple_of(2) {
            8_000i16
        } else {
            -8_000i16
        };
        wav.extend_from_slice(&amplitude.to_le_bytes());
    }
    wav
}

#[derive(Debug)]
struct ProbeRecording(MediaRef, Vec<u8>);

impl MediaBytes for ProbeRecording {
    fn read_verified(&self, reference: &MediaRef) -> Result<Vec<u8>, MediaReadError> {
        if reference == &self.0 {
            Ok(self.1.clone())
        } else {
            Err(MediaReadError::Missing(reference.sha256.clone()))
        }
    }
}

async fn run_audio(
    route: Route,
    run: &str,
    credentials: Option<&Credentials>,
    mut out: File,
) -> ProbeResult<()> {
    let key = format!("{PROBE}-{run}-audio");
    let mut frozen = frozen(route, AUDIO_MODEL, key, credentials.is_none())?;
    let family_id = WireFamilyId::OpenAiResponses;
    let provider = ProviderSpec {
        id: "openai".into(),
        wire_family: family_id,
        base_url: BASE.into(),
        auth_kind: AuthKind::Bearer,
        static_headers: Default::default(),
        static_options: Value::Null,
        quirks: default_quirks(family_id),
        raw: Value::Null,
    };
    let mut model: ModelSpec = serde_json::from_value(json!({"id": AUDIO_MODEL}))?;
    model.input_modalities = InputModalities::from_value(&json!(["audio", "image", "pdf", "text"]));
    freeze_media_profile(&mut frozen, &provider, &model);

    let wav = tone_wav();
    let reference = validate_media(&wav, "audio/wav").map_err(|why| why.as_str())?;
    let mut user = text(
        Role::User,
        "Count the tones in this recording. Reply ONE or TWO.",
    );
    user.ordinal = Some(0);
    user.content.push(ContentBlock::Media(reference.clone()));
    let input = MediaInput {
        message: 0,
        ordinal: 0,
        skeleton: MediaMessage::of(&user),
    };
    let mut index = MediaIndex::new(
        SessionMedia::new(ProbeRecording(reference.clone(), wav)),
        MediaAging::default(),
        None,
        false,
    );
    let config = serde_json::to_value(&frozen)?;
    index.apply(&MediaEvent::RunStart {
        record: 1,
        inputs: vec![input],
        limits: Some(MediaLimits(config["media"].clone())),
    })?;
    let opts = CallOptions::new(vec![user]);
    let body = index
        .render_with_provenance(&config, &opts, false, None)
        .map_err(|error| error.message)?;
    let parsed: Value = serde_json::from_slice(&body)?;
    let part = &parsed["input"][0]["content"][1];
    let url = part["audio_url"]
        .as_str()
        .filter(|url| url.starts_with("data:audio/wav;base64,"))
        .ok_or("the production renderer did not send the WAV data URL")?;
    if part["type"] != "input_audio" {
        return Err("the production renderer did not use an input_audio part".into());
    }
    let mut row = json!({
        "dry_run": credentials.is_none(),
        "request": 1,
        "request_cap": 1,
        "route": if route == Route::Api { "api" } else { "chatgpt" },
        "model": AUDIO_MODEL,
        "renderer_version": frozen.renderer_version,
        "part": part["type"],
        "field": "audio_url",
        "mime": reference.mime,
        "decoded_bytes": reference.byte_size,
        "data_url_bytes": url.len(),
        "request_body_bytes": body.len(),
        "request_body_sha256": format!("{:x}", Sha256::digest(&body)),
    });
    let mut passed = true;
    if let Some(credentials) = credentials {
        let renderer: Arc<MediaRequestRenderer> =
            Arc::new(move |config, opts, tagged, _, provenance| {
                index.render_with_provenance(config, opts, tagged, provenance)
            });
        let family = ProbeFamily {
            route,
            patch: BreakpointPatch::Unmodified,
        };
        let answer = send(family, frozen, opts, credentials, Some(renderer)).await;
        row["status"] = json!(answer.status);
        row["transport"] = json!(answer.transport);
        row["usage"] = json!(answer.usage);
        row["error_code"] = json!(answer.error_code);
        let heard_two = answer.reply.as_ref().is_some_and(|reply| reply.content.iter().any(|block| {
            matches!(block, ContentBlock::Text { text } if text.as_str().trim().eq_ignore_ascii_case("two"))
        }));
        row["heard_two"] = json!(heard_two);
        passed = answer.error.is_none() && heard_two;
    }
    serde_json::to_writer(&mut out, &row)?;
    writeln!(out)?;
    out.flush()?;
    println!(
        "{} 1",
        if credentials.is_none() {
            "rendered"
        } else {
            "measured"
        }
    );
    if !passed {
        return Err("audio probe did not recognize both tones; see the JSONL observation".into());
    }
    Ok(())
}

/// The persistent-reasoning texts a dry run uses in place of ChatGPT's models endpoint.
fn synthetic_models() -> Value {
    json!({"models": [{"slug": AUDIO_MODEL, "model_messages": {
        "persistent_turn_budget": {
            "instructions": "Synthetic budget instructions.",
            "deadline_template": "The task deadline is {{ deadline }}.",
            "budget_seconds": 86400,
            "refresh_interval_seconds": 43200
        }
    }}]})
}

/// The persistent-reasoning input item types and tool calls in `reply`.
fn persistent_observations(reply: Option<&Message>) -> Value {
    let mut items = Vec::new();
    let mut calls = Vec::new();
    for block in reply.iter().flat_map(|reply| &reply.content) {
        match block {
            ContentBlock::ProviderItem { data, .. } => items.push(
                serde_json::from_str::<Value>(data)
                    .ok()
                    .and_then(|item| item["type"].as_str().map(str::to_owned))
                    .unwrap_or_else(|| "unreadable".into()),
            ),
            ContentBlock::ToolCall(call) => calls.push(call.tool_name.clone()),
            _ => {}
        }
    }
    json!({"provider_items": items, "tool_calls": calls})
}

/// One request of the persistent probe, `(step, number)`, as a JSONL row and its answer: the
/// rendered body on a dry run, what came back on a live one.
async fn persistent_request(
    route: Route,
    (step, number): (&str, usize),
    frozen: &FrozenRenderConfig,
    opts: CallOptions,
    credentials: Option<&Credentials>,
) -> ProbeResult<(Value, Answer)> {
    let family = ProbeFamily {
        route,
        patch: BreakpointPatch::Unmodified,
    };
    let mut row = json!({
        "dry_run": credentials.is_none(),
        "request": number,
        "request_cap": 2,
        "step": step,
        "route": if route == Route::Api { "api" } else { "chatgpt" },
        "model": AUDIO_MODEL,
        "renderer_version": frozen.renderer_version,
    });
    let answer = match credentials {
        None => {
            row["request_body"] = serde_json::from_slice(&family.render(frozen, &opts))?;
            Answer::default()
        }
        Some(credentials) => {
            let answer = send(family, frozen.clone(), opts, credentials, None).await;
            row["status"] = json!(answer.status);
            row["transport"] = json!(answer.transport);
            row["usage"] = json!(answer.usage);
            row["error_code"] = json!(answer.error_code);
            row["error"] = json!(answer.error);
            row["reply"] = persistent_observations(answer.reply.as_ref());
            answer
        }
    };
    Ok((row, answer))
}

/// One persistent-reasoning run of GPT-6.3 Astra on `route`, as Model Runner renders it: at most
/// three requests, each written as one JSONL row (the request body on a dry run; status, usage,
/// the reply's timing item types and tool calls on a live one).
async fn run_persistent(
    route: Route,
    run: &str,
    credentials: Option<&Credentials>,
    mut out: File,
) -> ProbeResult<()> {
    use broca_provider::persistent_reasoning as persistent;
    let mut frozen = frozen(
        route,
        AUDIO_MODEL,
        format!("{PROBE}-{run}-persistent"),
        credentials.is_none(),
    )?;
    let now_ms = || {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |elapsed| elapsed.as_millis() as u64)
    };
    let start_ms = if credentials.is_none() { 0 } else { now_ms() };
    let mode = match route {
        Route::Api => persistent::PersistentReasoning::Api {
            deadline: persistent::API_DEADLINE.into(),
        },
        Route::Chatgpt => {
            // The texts come from the sign-in's own models endpoint, read as admission reads
            // them: with the run's credential, checked against its hosts.
            let models = match credentials {
                None => synthetic_models(),
                Some(credentials) => {
                    let reader = LiveProvider::new(
                        OpenAiResponsesChatgpt,
                        frozen.clone(),
                        auth_handle(&credentials.token, credentials.account.as_deref()),
                    )
                    .with_credential_hosts(credentials.hosts.clone());
                    // Answers are cached under the credential the probe was given.
                    let credential = credentials.id.as_str();
                    match reader.read_chatgpt_models(credential).await {
                        Some(Ok(models)) => models,
                        Some(Err(failure)) => {
                            return Err(credentials.scrub(&failure.message).into())
                        }
                        None => return Err("the ChatGPT provider read no models".into()),
                    }
                }
            };
            let texts = persistent::served_persistent_texts(&models, AUDIO_MODEL)?;
            let row = json!({"step": "models_endpoint", "route": "chatgpt",
                "vendored_instructions": texts.vendored_instructions,
                "budget_seconds": texts.turn_budget.budget_seconds,
                "refresh_interval_seconds": texts.turn_budget.refresh_interval_seconds});
            serde_json::to_writer(&mut out, &row)?;
            writeln!(out)?;
            persistent::PersistentReasoning::Chatgpt(texts.freeze(start_ms))
        }
    };
    if !persistent::freeze(&mut frozen, mode) {
        return Err("the route does not serve persistent reasoning".into());
    }
    let family_id = frozen.family_id;
    let mut requests = 0;
    let mut user = text(
        Role::User,
        match route {
            Route::Api => {
                "Check the current time with your clock, then call lookup_station_status for \
                 station ALPHA once, and reply with one word."
            }
            Route::Chatgpt => "Call clock.curr_time once, then reply with the word DONE.",
        },
    );
    user.ordinal = Some(0);
    // A ChatGPT run's first request carries the instructions, the budget and a reminder, right
    // after the run's input, as the runner records them.
    let mut notes: Vec<(u64, Value)> = Vec::new();
    if let Some(chatgpt) = persistent::chatgpt(&frozen) {
        if !chatgpt.instructions.is_empty() {
            notes.push((
                1,
                persistent::developer_message(&persistent::mode_instructions_text(
                    &chatgpt.instructions,
                    false,
                )),
            ));
        }
        notes.push((
            1,
            persistent::developer_message(&persistent::turn_budget_text(
                &chatgpt.turn_budget,
                chatgpt.budget_start_ms,
            )),
        ));
        notes.push((
            1,
            persistent::developer_message(&persistent::time_reminder_text(start_ms)),
        ));
    }
    let with_notes = |prompt: Vec<Message>, notes: &[(u64, Value)]| {
        let mut opts = CallOptions::new(prompt);
        if route == Route::Api {
            opts.tools =
                vec![tool(TOOL_A, "Look up a station's operational status.").as_tool()].into();
        }
        persistent::notes_view(&opts, notes.iter().cloned(), family_id).unwrap_or(opts)
    };
    requests += 1;
    let (row, first) = persistent_request(
        route,
        ("persistent_start", requests),
        &frozen,
        with_notes(vec![user.clone()], &notes),
        credentials,
    )
    .await?;
    serde_json::to_writer(&mut out, &row)?;
    writeln!(out)?;
    out.flush()?;
    // The tool round trip: the model's call answered, then the renewal after the result.
    let wanted = match route {
        Route::Api => TOOL_A,
        Route::Chatgpt => persistent::CURR_TIME_TOOL,
    };
    let reply = match continue_from(&first, credentials.is_some(), wanted) {
        Ok(reply) => reply,
        Err(why) => {
            println!("stopped: {why}; nothing more was sent");
            return Err("the persistent probe stopped; see the JSONL observation".into());
        }
    };
    let Some(call) = reply.content.iter().find_map(|block| match block {
        ContentBlock::ToolCall(call) if call.tool_name == wanted => Some(call.clone()),
        _ => None,
    }) else {
        unreachable!("continue_from returns a reply with the wanted call");
    };
    let output = match route {
        Route::Api => "Station ALPHA is operational.".to_owned(),
        Route::Chatgpt => persistent::current_time_sentence(now_ms()),
    };
    let mut answered = reply;
    answered.ordinal = Some(1);
    let mut result = Message::new(
        Role::Tool,
        vec![ContentBlock::ToolResult(ToolResult {
            tool_call_id: call.tool_call_id.clone(),
            output: ToolOutput::Text {
                text: output.into(),
            },
            cut: None,
            provider_error_code: None,
            refused: false,
            is_error: false,
        })],
    );
    result.ordinal = Some(2);
    let renewal = match persistent::chatgpt(&frozen) {
        None => persistent::api_renewal_item(persistent::API_DEADLINE),
        Some(chatgpt) => {
            persistent::developer_message(&persistent::renewal_text(&chatgpt.turn_budget, now_ms()))
        }
    };
    notes.push((3, renewal));
    requests += 1;
    let (row, second) = persistent_request(
        route,
        ("persistent_renewal", requests),
        &frozen,
        with_notes(vec![user, answered, result], &notes),
        credentials,
    )
    .await?;
    serde_json::to_writer(&mut out, &row)?;
    writeln!(out)?;
    out.flush()?;
    println!(
        "{} {requests}",
        if credentials.is_none() {
            "rendered"
        } else {
            "measured"
        }
    );
    if credentials.is_some() && (first.error.is_some() || second.error.is_some()) {
        return Err("a persistent request was refused; see the JSONL observations".into());
    }
    Ok(())
}

/// The reply the probe's second request continues from: the first request's reply when it
/// made the `wanted` call. A live request that failed, answered nothing or made no such call
/// stops the probe, so a second paid request follows only a real call; only a dry run (`live`
/// false, nothing sent) continues with the call the model would make.
fn continue_from(first: &Answer, live: bool, wanted: &str) -> Result<Message, &'static str> {
    if live && first.error.is_some() {
        return Err("the first persistent request failed");
    }
    let reply = match (&first.reply, live) {
        (Some(reply), _) => reply.clone(),
        (None, true) => return Err("the first persistent request had no reply"),
        (None, false) => Message::new(
            Role::Assistant,
            vec![ContentBlock::ToolCall(ToolCall {
                tool_call_id: ToolCallId("call_dry_run".into()),
                tool_name: wanted.into(),
                input: json!({}).into(),
                thought_signature: None,
                provider_state: None,
            })],
        ),
    };
    let made_call = reply
        .content
        .iter()
        .any(|block| matches!(block, ContentBlock::ToolCall(call) if call.tool_name == wanted));
    if made_call {
        Ok(reply)
    } else {
        Err("the model made no call to the tool the probe asked for")
    }
}

#[cfg(test)]
mod persistent_probe_tests {
    use super::*;

    /// A live first request that failed or answered nothing never leads to a second one; a dry
    /// run continues with the call the model would make.
    #[test]
    fn a_failed_live_request_stops_the_probe() {
        let failed = Answer {
            error: Some("401".into()),
            ..Answer::default()
        };
        assert!(continue_from(&failed, true, TOOL_A).is_err());
        assert!(continue_from(&Answer::default(), true, TOOL_A).is_err());
        let text_only = Answer {
            reply: Some(text(Role::Assistant, "no call")),
            ..Answer::default()
        };
        assert!(continue_from(&text_only, true, TOOL_A).is_err());
        let dry = continue_from(&Answer::default(), false, TOOL_A).unwrap();
        assert!(
            matches!(&dry.content[0], ContentBlock::ToolCall(call) if call.tool_name == TOOL_A)
        );
    }
}

#[tokio::main]
async fn main() -> ProbeResult<()> {
    let args = Args::parse();
    if args.route == Route::Chatgpt && args.only.is_none() {
        return Err("--route chatgpt requires --only deep-history, audio or persistent".into());
    }
    let (credentials, run) = if args.dry_run {
        (None, "dry-run".into())
    } else {
        broca_provider::tls::install_crypto_provider();
        let mut nonce = [0; 8];
        getrandom::fill(&mut nonce).map_err(|_| "cannot generate a cache isolation key")?;
        let id = args
            .credential
            .as_deref()
            .ok_or("live runs require --credential")?;
        (
            Some(Credentials::load(args.route, id).await?),
            format!("{:016x}", u64::from_le_bytes(nonce)),
        )
    };
    let out = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(args.out)?;
    let (case, lane, request_cap) = match args.only {
        Some(Only::DeepHistory) => (BreakpointCase::DeepHistory, "deep-", DEEP_REQUEST_CAP),
        Some(Only::Audio) => return run_audio(args.route, &run, credentials.as_ref(), out).await,
        Some(Only::Persistent) => {
            return run_persistent(args.route, &run, credentials.as_ref(), out).await
        }
        None => (BreakpointCase::InitialDeveloper, "", REQUEST_CAP),
    };
    let mut probe = Probe {
        route: args.route,
        credentials,
        out,
        requests: 0,
        request_cap,
    };
    // Both the cache key and the start of the prefix differ between arms and live runs so a
    // write from one arm cannot serve as the other's warmup.
    let control = run_breakpoints(
        &mut probe,
        &format!("{PROBE}-{run}-{lane}control"),
        case,
        false,
    )
    .await?;
    let marked = run_breakpoints(
        &mut probe,
        &format!("{PROBE}-{run}-{lane}marked"),
        case,
        true,
    )
    .await?;
    let tools = if args.only.is_none() {
        run_tools(&mut probe, &format!("{PROBE}-{run}-tools")).await?
    } else {
        true
    };
    println!(
        "{} {}",
        if args.dry_run { "rendered" } else { "measured" },
        probe.requests
    );
    if !(control && marked && tools) {
        return Err("a probe case did not complete; see the JSONL observations".into());
    }
    Ok(())
}
