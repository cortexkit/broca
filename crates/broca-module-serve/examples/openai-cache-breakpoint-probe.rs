//! Measure Responses API cache breakpoints and a mid-thread tool addition, at most eight sends.
//! `openai-cache-breakpoint-probe --dry-run --out dry.jsonl` only renders synthetic requests.
//! Add `--only deep-history` to run a separate four-request breakpoint comparison instead.
//! Use `--route chatgpt --only deep-history` to target the Codex WebSocket backend.
//! For a live run use `--credential apikey:openai[:label] --out live.jsonl` with a devtools handle.
//! The ChatGPT route uses `--credential chatgpt:openai[:label]` instead.
//! Live rows contain usage, tool-call observations and scrubbed errors, not prompts or replies.

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use broca_core::{provider::StepRuntime, Provider as _};
use broca_module_serve::{
    chatgpt_identity, vault_config::load_devtools_handle, AuthMethod, CredentialId,
};
use broca_protocol::{
    tool_addition::{AdditionPart, ToolAddition, ToolAdditionForm, ToolDefinition},
    BindIdentity, CallOptions, ContentBlock, Message, NormalizedEvent, ProviderControl,
    ProviderError, Role, StepId, ToolCall, ToolCallId, ToolOutput, ToolResult, Usage,
};
use broca_provider::{
    credential_hosts::CredentialHosts,
    families::{
        openai_responses_chatgpt_frozen_config, openai_responses_frozen_config, OpenAiResponses,
        OpenAiResponsesChatgpt,
    },
    policy::{ReasoningPolicy, SystemPromptPolicy},
    wire::{AuthHandle, FrozenRenderConfig, HttpRequest, StreamNormalizer, WireFamily},
    LiveProvider,
};
use clap::Parser;
use serde_json::{json, Value};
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
    /// Run only the four-request deep-history comparison instead of the original cases.
    #[arg(long, value_enum)]
    only: Option<Only>,
    /// JSONL output; refuses to overwrite an existing file.
    #[arg(long)]
    out: PathBuf,
}

#[derive(Clone, Copy, clap::ValueEnum)]
enum Only {
    DeepHistory,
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

fn frozen(route: Route, cache_key: String, dry_run: bool) -> ProbeResult<FrozenRenderConfig> {
    let mut frozen = match route {
        Route::Api => openai_responses_frozen_config(MODEL),
        Route::Chatgpt => openai_responses_chatgpt_frozen_config(MODEL),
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
) -> Answer {
    let provider = LiveProvider::new(
        family,
        frozen,
        auth_handle(&credentials.token, credentials.account.as_deref()),
    )
    .with_credential_hosts(credentials.hosts.clone());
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
                let answer = send(family, frozen.clone(), opts, credentials).await;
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
    let frozen = frozen(probe.route, key.into(), probe.credentials.is_none())?;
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
    let frozen = frozen(probe.route, key.into(), probe.credentials.is_none())?;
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

#[tokio::main]
async fn main() -> ProbeResult<()> {
    let args = Args::parse();
    if args.route == Route::Chatgpt && args.only.is_none() {
        return Err("--route chatgpt requires --only deep-history".into());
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
