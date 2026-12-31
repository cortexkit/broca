//! Persistent reasoning: OpenAI's mode in which a model works against a time budget instead of
//! a reasoning effort, for runs that may last hours or days.
//!
//! Two routes serve it, and a run freezes which one at admission
//! ([`FrozenRenderConfig::persistent_reasoning`]):
//!
//! - **OpenAI API keys** (the Responses family). The request asks for a 24-hour deadline in its
//!   `reasoning` object and offers OpenAI's hosted `clock` tool. The model's timing items
//!   (`reasoning_deadline`, `current_time_reminder`, `clock_call`, `clock_call_output`) are stored
//!   as raw provider items in reply order and sent back unchanged; the clock is never dispatched
//!   by Model Runner. When the latest deadline has passed, a `configuration_update` renews it.
//! - **ChatGPT sign-ins** (the ChatGPT Responses family). The server runs no loop, so Model
//!   Runner does what Codex `rust-v0.177.4` does: `reasoning.effort` is `"disabled"`, the
//!   persistent instructions and the task deadline go in as developer messages, the deadline is
//!   renewed every `refresh_interval_seconds`, current-time reminders are added, and Model
//!   Runner serves the `clock.curr_time` and `clock.sleep` tools itself. Every text here is
//!   Codex's, byte for byte.
//!
//! Every developer message and renewal a run adds after its start is recorded as a
//! `PersistentNote` before the request that carries it, and requests replay the recorded notes
//! (see [`notes_view`]), so a resumed run sends exactly the bytes it sent before.
//!
//! A send asks for the mode with `reasoning_mode: "persistent"` (`broca_protocol::reasoning_mode`);
//! admission freezes it with [`freeze`] where the catalog says the served model takes it.

#[cfg(any(test, feature = "live"))]
use broca_core::clock::SleepAwareInstant;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::spec::WireFamilyId;
use crate::wire::FrozenRenderConfig;

pub mod cost_budget;

/// The Responses renderer version a persistent API-key run is frozen at. It is the version after
/// audio input's, and renders everything that version does. An older build refuses to resume such
/// a run (`renderer_version_drift`) rather than drop the mode and change its requests.
pub const RESPONSES_PERSISTENT_RENDERER_VERSION: u32 = 8;
/// The ChatGPT Responses renderer version a persistent ChatGPT run is frozen at, likewise the
/// version after audio input's.
pub const CHATGPT_PERSISTENT_RENDERER_VERSION: u32 = 11;

/// The deadline an API-key request asks for, and renews with.
pub const API_DEADLINE: &str = "24h";

/// The `incomplete_details.reason` of a reply cut off because the run's deadline passed.
pub const DEADLINE_EXCEEDED_INCOMPLETE_REASON: &str = "reasoning_deadline_exceeded";

/// The `provider_code` a run ends with (as an `error` of class `permanent`, keeping the partial
/// reply) when its reasoning deadline passed. Kept in one place so the run-end contract can
/// rename it without touching the code that detects the cut.
pub const REASONING_DEADLINE_PROVIDER_CODE: &str = "reasoning_deadline";

/// The output item types of the API-key route that are stored as raw provider items.
pub const API_TIMING_ITEM_TYPES: [&str; 4] = [
    "reasoning_deadline",
    "current_time_reminder",
    "clock_call",
    "clock_call_output",
];

/// The largest provider item a run stores. OpenAI's timing items are a few hundred bytes; a
/// larger one ends the run with a visible error rather than grow every later request.
pub const MAX_PROVIDER_ITEM_BYTES: usize = 64 * 1024;

/// A stored provider item's text, when it is one JSON object within the size bound: what a
/// request sends back, byte for byte, as the provider spelled it.
pub fn raw_item(data: &str) -> Option<&str> {
    (data.len() <= MAX_PROVIDER_ITEM_BYTES
        && serde_json::from_str::<Value>(data).is_ok_and(|item| item.is_object()))
    .then_some(data)
}

/// The error a step ends with when the provider sent a timing item larger than
/// [`MAX_PROVIDER_ITEM_BYTES`]: permanent, so the run ends visibly rather than store an item
/// every later request would carry.
pub fn oversized_item_error(kind: &str, bytes: usize) -> broca_protocol::error::ProviderError {
    broca_protocol::error::ProviderError {
        provider_details: None,
        cause: None,
        provider_subcode: None,
        refusal: None,
        class: broca_protocol::error::ErrorClass::Permanent,
        message: format!(
            "the provider sent a {kind} item of {bytes} bytes, over the {MAX_PROVIDER_ITEM_BYTES}-byte limit"
        ),
        status: None,
        retry_after_secs: None,
        provider_code: Some("provider_item_too_large".into()),
        resets_at_ms: None,
        resets_at_source: None,
        limit_window: None,
        account_ref: None,
        credential_id: None,
        affordable_max_tokens: None,
        account_continue: None,
        media_failure: None,
        pool_reset: None,
    }
}

/// Whether a step's provider terminal token (`StepFinished::raw_finish_reason`, written by the
/// Responses normalizer as `incomplete:<reason>`) says the reply was cut off because the run's
/// deadline passed.
pub fn deadline_exceeded(raw_finish_reason: Option<&str>) -> bool {
    raw_finish_reason.and_then(|reason| reason.strip_prefix("incomplete:"))
        == Some(DEADLINE_EXCEEDED_INCOMPLETE_REASON)
}

/// The persistent mode a run was admitted with, frozen in its render config.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "route", rename_all = "snake_case")]
pub enum PersistentReasoning {
    /// An OpenAI API-key run: the request asks for `deadline` (always [`API_DEADLINE`] today).
    Api { deadline: String },
    /// A ChatGPT sign-in run, with the texts read from ChatGPT's models endpoint at admission.
    Chatgpt(ChatgptPersistent),
}

/// What a ChatGPT persistent run froze at admission: the persistent texts its sign-in's models
/// endpoint served, and when its budget started.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChatgptPersistent {
    /// The persistent-mode instructions, with Codex's placeholders already filled in and the
    /// template trimmed, exactly as the `<persistent_mode>` message carries them.
    pub instructions: String,
    pub turn_budget: TurnBudget,
    /// How long after one current-time reminder the next one is due. Codex's default is one
    /// second, which makes a reminder due before nearly every request.
    pub reminder_interval_seconds: u64,
    /// When the run's budget started, in milliseconds since the Unix epoch: the run's start.
    pub budget_start_ms: u64,
}

/// ChatGPT's `persistent_turn_budget`, as its models endpoint serves it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnBudget {
    /// The text inside `<developer_instructions>` on a run's first budget message.
    pub instructions: String,
    /// The text after it; `{{ deadline }}` expands to the deadline in UTC.
    pub deadline_template: String,
    pub budget_seconds: u32,
    /// Renew the deadline on the first request at least this many seconds after the budget
    /// started or was last renewed. Absent or zero keeps the deadline fixed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refresh_interval_seconds: Option<u32>,
}

impl TurnBudget {
    /// The renewal interval, when the budget renews at all.
    pub fn refresh_interval_seconds(&self) -> Option<u32> {
        self.refresh_interval_seconds.filter(|seconds| *seconds > 0)
    }
}

/// The persistent renderer version of `family`, when the family serves the mode.
pub fn renderer_version(family: WireFamilyId) -> Option<u32> {
    match family {
        WireFamilyId::OpenAiResponses => Some(RESPONSES_PERSISTENT_RENDERER_VERSION),
        WireFamilyId::OpenAiResponsesChatgpt => Some(CHATGPT_PERSISTENT_RENDERER_VERSION),
        _ => None,
    }
}

/// Freezes `mode` into `frozen`, with the renderer version that renders it. Returns `false`, and
/// leaves `frozen` unchanged, when the family or route doesn't serve the mode.
pub fn freeze(frozen: &mut FrozenRenderConfig, mode: PersistentReasoning) -> bool {
    let serves = matches!(
        (&mode, frozen.family_id),
        (
            PersistentReasoning::Api { .. },
            WireFamilyId::OpenAiResponses
        ) | (
            PersistentReasoning::Chatgpt(_),
            WireFamilyId::OpenAiResponsesChatgpt
        )
    );
    let Some(version) = renderer_version(frozen.family_id).filter(|_| serves) else {
        return false;
    };
    if matches!(mode, PersistentReasoning::Chatgpt(_)) {
        frozen.reasoning_effort = Some("disabled".into());
    }
    frozen.renderer_version = version;
    frozen.persistent_reasoning = Some(mode);
    true
}

/// The mode `frozen` renders, when the config is frozen at the renderer version that renders
/// it. A config carrying the member at another version renders as a non-persistent run would.
pub fn mode(frozen: &FrozenRenderConfig) -> Option<&PersistentReasoning> {
    frozen
        .persistent_reasoning
        .as_ref()
        .filter(|_| renderer_version(frozen.family_id) == Some(frozen.renderer_version))
}

/// The API-key mode of `frozen`, when it has one.
pub fn api_deadline(frozen: &FrozenRenderConfig) -> Option<&str> {
    match mode(frozen)? {
        PersistentReasoning::Api { deadline }
            if frozen.family_id == WireFamilyId::OpenAiResponses =>
        {
            Some(deadline)
        }
        _ => None,
    }
}

/// The ChatGPT mode of `frozen`, when it has one.
pub fn chatgpt(frozen: &FrozenRenderConfig) -> Option<&ChatgptPersistent> {
    match mode(frozen)? {
        PersistentReasoning::Chatgpt(chatgpt)
            if frozen.family_id == WireFamilyId::OpenAiResponsesChatgpt =>
        {
            Some(chatgpt)
        }
        _ => None,
    }
}

/// The `reasoning` object of an API-key request: the deadline, and no effort.
pub fn api_reasoning(deadline: &str) -> Value {
    json!({"experimental": {"persistent": {"deadline": deadline}}})
}

/// OpenAI's hosted clock tool, which an API-key request always offers.
pub fn api_clock_tool() -> Value {
    json!({"type": "clock"})
}

/// The input item that renews an API-key run's deadline.
pub fn api_renewal_item(deadline: &str) -> Value {
    json!({
        "type": "configuration_update",
        "reasoning": {"experimental": {"persistent": {"deadline": deadline}}},
    })
}

/// A developer message carrying `text`, as Codex sends its context fragments.
pub fn developer_message(text: &str) -> Value {
    json!({
        "type": "message",
        "role": "developer",
        "content": [{"type": "input_text", "text": text}],
    })
}

/// Codex's notice that new persistent-mode instructions replace the earlier ones.
pub const REPLACEMENT_NOTICE: &str = "These persistent-mode instructions replace all previously provided persistent-mode instructions.";

/// The `<persistent_mode>` message text. `replaces` adds Codex's replacement notice, for a run
/// whose instructions differ from those an earlier run of the session sent.
pub fn mode_instructions_text(instructions: &str, replaces: bool) -> String {
    let body = if replaces {
        format!("{REPLACEMENT_NOTICE}\n\n{instructions}")
    } else {
        instructions.to_owned()
    };
    format!("<persistent_mode>\n{body}\n</persistent_mode>")
}

/// Codex's persistent instructions with its placeholders filled in: no approval-request channel
/// (Model Runner offers no asynchronous user-message tool) and `async_message_tool` named.
pub fn resolve_instructions(template: &str, async_message_tool: &str) -> String {
    template
        .trim()
        .replace("{{ approval_request_channel }}", "")
        .replace("{{ async_message_tool }}", async_message_tool)
}

fn deadline_message(budget: &TurnBudget, start_ms: u64) -> String {
    let deadline_ms = start_ms.saturating_add(u64::from(budget.budget_seconds) * 1000);
    budget
        .deadline_template
        .replace("{{ deadline }}", &format_utc(deadline_ms))
}

/// A run's first budget message, for a budget starting at `start_ms`.
pub fn turn_budget_text(budget: &TurnBudget, start_ms: u64) -> String {
    format!(
        "<developer_instructions>{}</developer_instructions>\n\n{}",
        budget.instructions,
        deadline_message(budget, start_ms)
    )
}

/// The renewal message for a budget renewed at `renewed_at_ms`.
pub fn renewal_text(budget: &TurnBudget, renewed_at_ms: u64) -> String {
    format!(
        "<developer_instructions>{} This replaces the previous task deadline.</developer_instructions>",
        deadline_message(budget, renewed_at_ms)
    )
}

/// The `It is … UTC.` sentence `clock.curr_time` answers with and a reminder carries.
pub fn current_time_sentence(at_ms: u64) -> String {
    format!("It is {}.", format_utc(at_ms))
}

/// A current-time reminder's message text.
pub fn time_reminder_text(at_ms: u64) -> String {
    format!(
        "<current_time_reminder>{}</current_time_reminder>",
        current_time_sentence(at_ms)
    )
}

/// `at_ms` as Codex prints a time: `YYYY-MM-DD HH:MM:SS UTC`, the seconds truncated.
pub fn format_utc(at_ms: u64) -> String {
    let seconds = at_ms / 1000;
    let (days, of_day) = (seconds / 86_400, seconds % 86_400);
    let (year, month, day) = civil_from_days(days as i64);
    format!(
        "{year:04}-{month:02}-{day:02} {:02}:{:02}:{:02} UTC",
        of_day / 3600,
        of_day % 3600 / 60,
        of_day % 60
    )
}

/// An RFC 3339 timestamp (`2026-12-08T14:00:00Z`, with optional fractional seconds and a
/// numeric offset), as milliseconds since the Unix epoch. `None` when it doesn't parse.
pub fn parse_rfc3339_ms(text: &str) -> Option<u64> {
    let bytes = text.as_bytes();
    let number = |range: std::ops::Range<usize>| -> Option<i64> {
        let digits = text.get(range)?;
        digits
            .bytes()
            .all(|b| b.is_ascii_digit())
            .then(|| digits.parse().ok())?
    };
    if bytes.len() < 20
        || bytes[4] != b'-'
        || bytes[7] != b'-'
        || !matches!(bytes[10], b'T' | b't' | b' ')
        || bytes[13] != b':'
        || bytes[16] != b':'
    {
        return None;
    }
    let (year, month, day) = (number(0..4)?, number(5..7)?, number(8..10)?);
    let (hour, minute, second) = (number(11..13)?, number(14..16)?, number(17..19)?);
    if !(1..=12).contains(&month)
        || !(1..=days_in_month(year, month as u32)).contains(&day)
        || hour > 23
        || minute > 59
    {
        return None;
    }
    if second > 60 {
        return None;
    }
    let mut at = 19;
    let mut millis = 0i64;
    if bytes.get(at) == Some(&b'.') {
        let start = at + 1;
        at = start;
        while bytes.get(at).is_some_and(u8::is_ascii_digit) {
            at += 1;
        }
        if at == start {
            return None;
        }
        let fraction = &text[start..at.min(start + 3)];
        millis = fraction.parse::<i64>().ok()? * 10i64.pow(3 - fraction.len() as u32);
    }
    let offset_seconds = match text.get(at..)? {
        "Z" | "z" => 0,
        rest if rest.len() == 6 && matches!(rest.as_bytes()[0], b'+' | b'-') => {
            if rest.as_bytes()[3] != b':' {
                return None;
            }
            let hours = number(at + 1..at + 3)?;
            let minutes = number(at + 4..at + 6)?;
            if hours > 23 || minutes > 59 {
                return None;
            }
            let sign = if rest.starts_with('-') { -1 } else { 1 };
            sign * (hours * 3600 + minutes * 60)
        }
        _ => return None,
    };
    let days = days_from_civil(year, month as u32, day as u32);
    let seconds = days * 86_400 + hour * 3600 + minute * 60 + second - offset_seconds;
    u64::try_from(seconds * 1000 + millis).ok()
}

/// The namespace of the clock tools Model Runner serves on a ChatGPT persistent run.
pub const CLOCK_NAMESPACE: &str = "clock";
/// `clock.curr_time` as a stored call names it: the namespace and the tool's own name.
pub const CURR_TIME_TOOL: &str = "clock.curr_time";
/// `clock.sleep` as a stored call names it.
pub const SLEEP_TOOL: &str = "clock.sleep";
/// The longest sleep `clock.sleep` accepts: 12 hours.
pub const MAX_SLEEP_DURATION_MS: u64 = 12 * 60 * 60 * 1000;

/// Whether `tool_name` is one of the clock tools Model Runner serves itself.
pub fn is_clock_tool(tool_name: &str) -> bool {
    tool_name == CURR_TIME_TOOL || tool_name == SLEEP_TOOL
}

/// The `clock` namespace a ChatGPT persistent request offers, as Codex declares it: both tools,
/// in name order, with Codex's descriptions and schemas.
pub fn chatgpt_clock_tools() -> Value {
    json!({
        "type": "namespace",
        "name": CLOCK_NAMESPACE,
        "description": "Tools for reading and waiting on time.",
        "tools": [
            {
                "type": "function",
                "name": "curr_time",
                "description": "Return the current time in UTC.",
                "strict": false,
                "parameters": {
                    "type": "object",
                    "properties": {},
                    "additionalProperties": false,
                },
            },
            {
                "type": "function",
                "name": "sleep",
                "description": "Pause execution for a specified duration. The sleep ends early when new input arrives for the active turn. Returns the elapsed wall-clock time.",
                "strict": false,
                "parameters": {
                    "type": "object",
                    "properties": {
                        "duration_ms": {
                            "type": "number",
                            "description": format!("How long to sleep in milliseconds. Must be between 1 and {MAX_SLEEP_DURATION_MS}."),
                        },
                    },
                    "required": ["duration_ms"],
                    "additionalProperties": false,
                },
            },
        ],
    })
}

/// The wire `name` and `namespace` of a stored clock call, or `None` for any other tool.
pub fn clock_wire_name(tool_name: &str) -> Option<(&'static str, &'static str)> {
    match tool_name {
        CURR_TIME_TOOL => Some(("curr_time", CLOCK_NAMESPACE)),
        SLEEP_TOOL => Some(("sleep", CLOCK_NAMESPACE)),
        _ => None,
    }
}

/// `clock.sleep`'s answer after `elapsed_ms` of waiting.
pub fn sleep_output(elapsed_ms: u64, interrupted: bool) -> String {
    let message = if interrupted {
        "Sleep interrupted by new input."
    } else {
        "Sleep completed."
    };
    let seconds = elapsed_ms as f64 / 1000.0;
    format!("Wall time: {seconds:.4} seconds\n{message}")
}

/// `clock.sleep`'s answer when the run stopped (a cancel, a shutdown or a restart) before it
/// woke. Codex has no such case, as its turn ends with the sleep; the wall time is kept in its
/// form.
pub fn sleep_stopped_output(elapsed_ms: u64) -> String {
    let seconds = elapsed_ms as f64 / 1000.0;
    format!("Wall time: {seconds:.4} seconds\nSleep ended because the run stopped.")
}

/// The error text for a sleep whose `duration_ms` is out of range.
pub fn sleep_range_error() -> String {
    format!("duration_ms must be between 1 and {MAX_SLEEP_DURATION_MS}")
}

/// The requested duration of a `clock.sleep` call's input, when it is a whole number of
/// milliseconds in range. Codex rejects unknown fields too.
pub fn sleep_duration_ms(input: &Value) -> Option<u64> {
    let fields = input.as_object()?;
    if fields.len() != 1 {
        return None;
    }
    let duration = fields.get("duration_ms")?;
    let ms = duration.as_u64().or_else(|| {
        duration
            .as_f64()
            .filter(|ms| ms.fract() == 0.0 && *ms >= 0.0)
            .map(|ms| ms as u64)
    })?;
    (1..=MAX_SLEEP_DURATION_MS).contains(&ms).then_some(ms)
}

/// The `output` of a `clock.curr_time` result as the request carries it: Codex answers with a
/// one-part content list, not a string.
pub fn curr_time_wire_output(text: &str) -> Value {
    json!([{"type": "input_text", "text": text}])
}

/// `opts` with a persistent run's recorded notes placed in its prompt: each `(anchor, item)`
/// right after the message whose conversation ordinal is `anchor`, after any note before it at
/// the same anchor, as a system message holding only the input item (see
/// `families::openai_responses`). A note anchored before the first message the prompt holds (0,
/// or a note a compaction cut carried to the window's start) renders before that message. A note
/// whose message is missing from inside the prompt is left out. `None` when there are no notes
/// or the family takes none, so the prompt is unchanged.
pub fn notes_view(
    opts: &broca_protocol::request::CallOptions,
    notes: impl IntoIterator<Item = (u64, Value)>,
    family: WireFamilyId,
) -> Option<broca_protocol::request::CallOptions> {
    use broca_protocol::content::{ContentBlock, EncryptedReasoningFormat, Message, Role};
    let format = match family {
        WireFamilyId::OpenAiResponses => EncryptedReasoningFormat::OpenAiResponses,
        WireFamilyId::OpenAiResponsesChatgpt => EncryptedReasoningFormat::OpenAiResponsesChatgpt,
        _ => return None,
    };
    let mut placed: Vec<(usize, Message)> = Vec::new();
    // The first conversation message the prompt holds, and its 0-based ordinal.
    let first = opts
        .prompt
        .iter()
        .enumerate()
        .find_map(|(at, message)| message.ordinal.map(|ordinal| (at, ordinal)));
    for (anchor, item) in notes {
        // The prompt position to insert before: after the anchored message, or before the first
        // conversation message for a note anchored at or before the message preceding it.
        let at = match first {
            Some((at, ordinal)) if anchor <= ordinal => Some(at),
            _ => opts
                .prompt
                .iter()
                .position(|message| message.ordinal.is_some_and(|ordinal| ordinal + 1 == anchor))
                .map(|at| at + 1),
        };
        let Some(at) = at else { continue };
        placed.push((
            at,
            Message::new(
                Role::System,
                vec![ContentBlock::ProviderItem {
                    data: item.to_string().into(),
                    provider_format: format,
                }],
            ),
        ));
    }
    if placed.is_empty() {
        return None;
    }
    let mut view = opts.clone();
    // Insert from the back, keeping notes at one position in record order.
    placed.sort_by_key(|(at, _)| *at);
    for (at, message) in placed.into_iter().rev() {
        view.prompt.insert(at, message);
    }
    Some(view)
}

/// A developer message a ChatGPT persistent run adds before a request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DueMessage {
    /// A `<current_time_reminder>`.
    TimeReminder(String),
    /// The budget renewal, naming a deadline counted from the request's time.
    DeadlineRenewal(String),
}

/// The developer messages a ChatGPT persistent run adds before a request sent at `now_ms`, in
/// the order Codex records them: the reminder, then the renewal. `budget_start_ms` is when the
/// run's budget started or was last renewed, `last_reminder_ms` when the session's last reminder
/// was sent. Like Codex, one clock reading serves both, and a renewal after a long sleep starts
/// one fresh budget from now rather than catching up on the intervals it missed.
pub fn chatgpt_due(
    mode: &ChatgptPersistent,
    budget_start_ms: u64,
    last_reminder_ms: Option<u64>,
    now_ms: u64,
) -> Vec<DueMessage> {
    let mut due = Vec::new();
    // Codex compares the whole seconds elapsed between two clock readings.
    let elapsed_seconds = |since: u64| now_ms.saturating_sub(since) / 1000;
    if last_reminder_ms.is_none_or(|last| {
        mode.reminder_interval_seconds == 0
            || elapsed_seconds(last) >= mode.reminder_interval_seconds
    }) {
        due.push(DueMessage::TimeReminder(time_reminder_text(now_ms)));
    }
    if let Some(seconds) = mode.turn_budget.refresh_interval_seconds() {
        if elapsed_seconds(budget_start_ms) >= u64::from(seconds) {
            due.push(DueMessage::DeadlineRenewal(renewal_text(
                &mode.turn_budget,
                now_ms,
            )));
        }
    }
    due
}

/// The deadline a stored `reasoning_deadline` item names, in milliseconds since the Unix epoch.
/// `Err` carries the item's id (never its content) when the item is one but its deadline doesn't
/// parse; `Ok(None)` for any other item.
pub fn reasoning_deadline_ms(item: &str) -> Result<Option<u64>, String> {
    let Ok(item) = serde_json::from_str::<Value>(item) else {
        return Ok(None);
    };
    if item.get("type").and_then(Value::as_str) != Some("reasoning_deadline") {
        return Ok(None);
    }
    item.get("deadline")
        .and_then(Value::as_str)
        .and_then(parse_rfc3339_ms)
        .map(Some)
        .ok_or_else(|| {
            item.get("id")
                .and_then(Value::as_str)
                .unwrap_or("(no id)")
                .to_owned()
        })
}

/// Codex's built-in persistent-mode instructions (`codex-rs/prompts/templates/persistent_mode.md`
/// at `rust-v0.177.4`, Apache-2.0), used when ChatGPT's models endpoint serves none.
pub const CODEX_PERSISTENT_INSTRUCTIONS: &str =
    include_str!("persistent_reasoning/codex_persistent_mode.md");

/// The tool Codex names in its persistent instructions for sending the person a message.
/// Model Runner has no such tool, so it names Codex's default as Codex does for a model without
/// deferred message tools.
pub const ASYNC_MESSAGE_TOOL: &str = "functions.send_user_message_async";

/// The Codex release whose models-endpoint request Model Runner makes: the endpoint serves a
/// model's persistent texts only to clients at or after the version the model names.
pub const CHATGPT_MODELS_CLIENT_VERSION: &str = crate::chatgpt_wire::ChatgptWire::VERSION;

/// How long one sign-in's models-endpoint answer is reused: Codex's models cache lifetime.
#[cfg(any(test, feature = "live"))]
pub const CHATGPT_MODELS_CACHE_TTL: std::time::Duration = std::time::Duration::from_secs(300);

/// The persistent texts ChatGPT's models endpoint serves for one model, before a run freezes
/// them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServedPersistentTexts {
    /// The instructions template; Codex's built-in one when the endpoint serves none. Empty
    /// disables the `<persistent_mode>` message, as in Codex.
    pub instructions_template: String,
    pub turn_budget: TurnBudget,
    /// Whether the endpoint served no instructions, so `instructions_template` is Codex's
    /// built-in text ([`CODEX_PERSISTENT_INSTRUCTIONS`]).
    pub vendored_instructions: bool,
}

/// The models-endpoint URL for ChatGPT's codex backend at `base_url`
/// (`https://chatgpt.com/backend-api/codex`).
pub fn chatgpt_models_url(base_url: &str) -> String {
    format!(
        "{}/models?client_version={CHATGPT_MODELS_CLIENT_VERSION}",
        base_url.trim_end_matches('/')
    )
}

/// The entry of the model `slug` in the models endpoint's answer `models`.
fn served_model<'a>(models: &'a Value, slug: &str) -> Result<&'a Value, String> {
    models
        .get("models")
        .and_then(Value::as_array)
        .ok_or("the models endpoint answered without a model list")?
        .iter()
        .find(|model| model.get("slug").and_then(Value::as_str) == Some(slug))
        .ok_or_else(|| format!("the models endpoint does not list {slug}"))
}

/// The persistent texts the models endpoint's answer `models` serves for the model `slug`
/// (`model_messages.persistent_instructions` and `model_messages.persistent_turn_budget`).
/// `Err` names what is missing: a model without a turn budget can't run in persistent mode, not
/// even with a cost budget in its place (see [`cost_budget`]).
pub fn served_persistent_texts(
    models: &Value,
    slug: &str,
) -> Result<ServedPersistentTexts, String> {
    let messages = served_model(models, slug)?
        .get("model_messages")
        .unwrap_or(&Value::Null);
    let Some(budget) = messages
        .get("persistent_turn_budget")
        .filter(|budget| !budget.is_null())
    else {
        return Err(match cost_budget::served_cost_budget(models, slug)? {
            Some(_) => format!(
                "the models endpoint serves {slug} a persistent_cost_budget and no \
                 persistent_turn_budget, and Model Runner can't keep a cost budget yet"
            ),
            None => format!("the models endpoint serves no persistent_turn_budget for {slug}"),
        });
    };
    let turn_budget: TurnBudget = serde_json::from_value(budget.clone())
        .map_err(|_| format!("{slug}'s persistent_turn_budget is not a valid turn budget"))?;
    let (instructions_template, vendored_instructions) =
        match messages.get("persistent_instructions") {
            None | Some(Value::Null) => (CODEX_PERSISTENT_INSTRUCTIONS.to_owned(), true),
            Some(Value::String(text)) => (text.clone(), false),
            Some(_) => return Err(format!("{slug}'s persistent_instructions is not a string")),
        };
    Ok(ServedPersistentTexts {
        instructions_template,
        turn_budget,
        vendored_instructions,
    })
}

impl ServedPersistentTexts {
    /// What a run admitted at `budget_start_ms` freezes: the instructions with Codex's
    /// placeholders filled in, the budget, and Codex's default reminder interval of one second.
    pub fn freeze(&self, budget_start_ms: u64) -> ChatgptPersistent {
        ChatgptPersistent {
            instructions: resolve_instructions(&self.instructions_template, ASYNC_MESSAGE_TOOL),
            turn_budget: self.turn_budget.clone(),
            reminder_interval_seconds: 1,
            budget_start_ms,
        }
    }
}

/// Models-endpoint answers, keyed by the sign-in's credential and the endpoint URL they were
/// read from (see [`chatgpt_models_cache_key`]): a sign-in sees only its own models, and the
/// URL carries the base and the client version. An answer is reused for
/// [`CHATGPT_MODELS_CACHE_TTL`]; after that it is read again, and the last answer stands in only
/// while the endpoint can't be read, for at most [`CHATGPT_MODELS_STALE_AFTER`]. At most
/// [`CHATGPT_MODELS_CACHE_ENTRIES`] answers are kept: the least recently used goes first. An
/// answer ages while the computer sleeps, too.
#[cfg(any(test, feature = "live"))]
#[derive(Default)]
pub struct ChatgptModelsCache {
    entries: std::sync::Mutex<std::collections::HashMap<String, CachedModels>>,
}

#[cfg(any(test, feature = "live"))]
struct CachedModels {
    read_at: SleepAwareInstant,
    used_at: SleepAwareInstant,
    models: Value,
}

/// The most answers [`ChatgptModelsCache`] keeps: one per sign-in in use, with room to spare.
#[cfg(any(test, feature = "live"))]
pub const CHATGPT_MODELS_CACHE_ENTRIES: usize = 64;

/// How long an answer may stand in while the endpoint can't be read. Older answers are dropped.
#[cfg(any(test, feature = "live"))]
pub const CHATGPT_MODELS_STALE_AFTER: std::time::Duration =
    std::time::Duration::from_secs(24 * 60 * 60);

/// The cache key of the answer `url` gives the sign-in whose credential is `credential` (its
/// resolved credential id: stable across token refreshes, and distinct for each sign-in).
pub fn chatgpt_models_cache_key(credential: &str, url: &str) -> String {
    format!("{credential} {url}")
}

#[cfg(any(test, feature = "live"))]
impl ChatgptModelsCache {
    fn lock(&self) -> std::sync::MutexGuard<'_, std::collections::HashMap<String, CachedModels>> {
        self.entries
            .lock()
            .unwrap_or_else(|error| error.into_inner())
    }

    /// The answer kept under `key` when it was read less than `within` before `now`, marked used.
    fn read(
        &self,
        key: &str,
        now: SleepAwareInstant,
        within: std::time::Duration,
    ) -> Option<Value> {
        let mut entries = self.lock();
        let entry = entries
            .get_mut(key)
            .filter(|entry| now.saturating_duration_since(entry.read_at) < within)?;
        entry.used_at = now;
        Some(entry.models.clone())
    }

    /// The answer kept under `key` when it was read less than the cache lifetime before `now`.
    pub fn get(&self, key: &str, now: SleepAwareInstant) -> Option<Value> {
        self.read(key, now, CHATGPT_MODELS_CACHE_TTL)
    }

    /// The last answer kept under `key`, when it was read less than a day before `now`: what
    /// stands in while the endpoint can't be read.
    pub fn last(&self, key: &str, now: SleepAwareInstant) -> Option<Value> {
        self.read(key, now, CHATGPT_MODELS_STALE_AFTER)
    }

    /// Keeps `models`, read under `key` at `now`, in place of the answer kept before. Answers
    /// older than a day are dropped, and past [`CHATGPT_MODELS_CACHE_ENTRIES`] the least recently
    /// used one goes.
    pub fn put(&self, key: &str, now: SleepAwareInstant, models: Value) {
        let mut entries = self.lock();
        entries.retain(|_, entry| {
            now.saturating_duration_since(entry.read_at) < CHATGPT_MODELS_STALE_AFTER
        });
        entries.insert(
            key.to_owned(),
            CachedModels {
                read_at: now,
                used_at: now,
                models,
            },
        );
        while entries.len() > CHATGPT_MODELS_CACHE_ENTRIES {
            let Some(oldest) = entries
                .iter()
                .filter(|(kept, _)| kept.as_str() != key)
                .min_by_key(|(_, entry)| entry.used_at)
                .map(|(kept, _)| kept.clone())
            else {
                break;
            };
            entries.remove(&oldest);
        }
    }

    /// Drops the answer kept under `key`: its sign-in was rejected, so it must never stand in.
    pub fn remove(&self, key: &str) {
        self.lock().remove(key);
    }

    /// How many answers are kept.
    pub fn len(&self) -> usize {
        self.lock().len()
    }

    /// Whether no answer is kept.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// The process's models-endpoint cache.
#[cfg(any(test, feature = "live"))]
pub fn chatgpt_models_cache() -> &'static ChatgptModelsCache {
    static CACHE: std::sync::OnceLock<ChatgptModelsCache> = std::sync::OnceLock::new();
    CACHE.get_or_init(ChatgptModelsCache::default)
}

/// Reads the models endpoint at `url` with the run's own sign-in headers (`Authorization` and
/// `ChatGPT-Account-Id`, as the codex backend's requests carry them), reusing an answer
/// `cache` holds for `credential` and `url`. When the endpoint can't be read (unreachable, or an
/// error status such as a 429 or a 5xx, or `client`'s send check holds the read back), the last
/// answer the cache holds stands in; with none, the failure names the endpoint and, on a 429, how
/// long it asked callers to wait. A sign-in the endpoint rejects (401 or 403) never falls back,
/// and the answer kept for it is dropped, so a later failure can't serve what was read before the
/// rejection.
#[cfg(feature = "live")]
pub async fn read_chatgpt_models(
    client: &crate::transport::ProviderHttpClient,
    url: &str,
    headers: &[(String, String)],
    credential: &str,
    cache: &ChatgptModelsCache,
) -> Result<Value, broca_core::provider::ModelsReadFailure> {
    let key = chatgpt_models_cache_key(credential, url);
    let asked_at = SleepAwareInstant::now();
    if let Some(models) = cache.get(&key, asked_at) {
        return Ok(models);
    }
    match fetch_chatgpt_models(client, url, headers).await {
        Ok(models) => {
            cache.put(&key, asked_at, models.clone());
            Ok(models)
        }
        Err(failure) if failure.auth_rejected => {
            cache.remove(&key);
            Err(failure)
        }
        Err(failure) => match cache.last(&key, SleepAwareInstant::now()) {
            Some(models) => {
                tracing::warn!(
                    error = %failure.message,
                    "persistent reasoning: using the last ChatGPT models answer read for this \
                     sign-in, since the endpoint can't be read now"
                );
                Ok(models)
            }
            None => Err(failure),
        },
    }
}

/// The models list of the ChatGPT sign-in a run with `frozen` holds (`auth`, whose record lists
/// `hosts`, and whose resolved credential id is `credential`), read from the run's own base
/// through the process's models cache. `None` for a run on any other route. A run holding no
/// credential reads nothing: the endpoint is never asked anonymously.
#[cfg(feature = "live")]
pub(crate) async fn read_for_run(
    frozen: &FrozenRenderConfig,
    auth: &crate::wire::AuthHandle,
    hosts: &crate::credential_hosts::CredentialHosts,
    client: &crate::transport::ProviderHttpClient,
    credential: &str,
) -> Option<Result<Value, broca_core::provider::ModelsReadFailure>> {
    use crate::wire::AuthHandle;
    if frozen.family_id != WireFamilyId::OpenAiResponsesChatgpt {
        return None;
    }
    let base = frozen
        .base_url
        .as_deref()
        .unwrap_or(crate::families::openai_responses_chatgpt::DEFAULT_BASE);
    let url = chatgpt_models_url(base);
    let headers = match auth {
        AuthHandle::Headers(headers) => headers.clone(),
        AuthHandle::Bearer(token) => vec![("authorization".into(), format!("Bearer {token}"))],
        _ => Vec::new(),
    };
    let signed_in = headers
        .iter()
        .any(|(name, _)| name.eq_ignore_ascii_case("authorization"));
    if credential.trim().is_empty() || !signed_in {
        return Some(Err(broca_core::provider::ModelsReadFailure {
            message: "the run holds no ChatGPT sign-in to read the models endpoint with".into(),
            retry_after_secs: None,
            auth_rejected: true,
            withheld: None,
        }));
    }
    // The credential goes only to a host its record lists, as on every request a run sends.
    if let Err(error) = hosts.check(auth, &url) {
        return Some(Err(broca_core::provider::ModelsReadFailure {
            message: error.message,
            retry_after_secs: None,
            auth_rejected: false,
            withheld: None,
        }));
    }
    Some(read_chatgpt_models(client, &url, &headers, credential, chatgpt_models_cache()).await)
}

#[cfg(feature = "live")]
async fn fetch_chatgpt_models(
    client: &crate::transport::ProviderHttpClient,
    url: &str,
    headers: &[(String, String)],
) -> Result<Value, broca_core::provider::ModelsReadFailure> {
    use broca_core::provider::ModelsReadFailure;
    let failed = |message: String| ModelsReadFailure {
        message,
        retry_after_secs: None,
        auth_rejected: false,
        withheld: None,
    };
    let mut request = client.for_host(false).get(url);
    for (name, value) in headers {
        request = request.header(name, value);
    }
    client
        .ask_send_check()
        .await
        .map_err(|error| ModelsReadFailure {
            withheld: Some(Box::new(error.clone())),
            ..failed(error.message)
        })?;
    let response = request.send().await.map_err(|error| {
        failed(format!(
            "the ChatGPT models endpoint is unreachable: {}",
            crate::proxy::describe(&error)
        ))
    })?;
    let status = response.status();
    if !status.is_success() {
        let retry_after_secs = (status == reqwest::StatusCode::TOO_MANY_REQUESTS)
            .then(|| crate::transport::retry_after::parse_retry_after_header(response.headers()))
            .flatten()
            .map(|seconds| seconds.ceil() as u64);
        return Err(ModelsReadFailure {
            message: format!("the ChatGPT models endpoint answered {status}"),
            retry_after_secs,
            auth_rejected: matches!(
                status,
                reqwest::StatusCode::UNAUTHORIZED | reqwest::StatusCode::FORBIDDEN
            ),
            withheld: None,
        });
    }
    // A decode error can quote the answer, so only the fact is kept.
    response
        .json()
        .await
        .map_err(|_| failed("the ChatGPT models endpoint's answer is not JSON".into()))
}

fn days_in_month(year: i64, month: u32) -> i64 {
    match month {
        2 if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

// Howard Hinnant's civil-date algorithms (public domain), for the proleptic Gregorian calendar.
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let year = yoe + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let yoe = year.rem_euclid(400);
    let month = i64::from(month);
    let doy = (153 * (if month > 2 { month - 3 } else { month + 9 }) + 2) / 5 + i64::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

#[cfg(test)]
mod tests;
