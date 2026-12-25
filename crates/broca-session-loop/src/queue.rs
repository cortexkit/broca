//! A queued send in the store's shape: built from the request a caller sent, and rebuilt into
//! that request when the send drains into a run or a retry is compared with it. Also a
//! steer's record, which keeps its messages and a receipt the same way.
//!
//! A send queued by the store actor and one converted from the old log format's `Queued`
//! record are the same record: its messages are typed, its tool list is a setup part, and the rest of
//! the request is kept whole. The receipt holds what accompanies the request, such as who
//! sent it, its title and its identity digest.

use broca_protocol::request::SubmissionRequest;
use broca_session_store::record::{PartKind, PartRef, QueuedSend, Steer};
use cortexkit_role_llm_runner::awaits::RunAwaits;
use serde::Serialize;
use serde_json::Value;

use crate::parts::Parts;

const SERVICE_TIER_LEVEL: &str = "service_tier_level";
const IDLE_SERVICE_TIER_LEVEL: &str = "idle_service_tier_level";

/// The `Queued` record's fields that have no typed home in [`QueuedSend`], under the same
/// names. Each is left out when absent.
#[derive(Debug, Clone, Default, Serialize)]
pub struct Receipt {
    /// A class an unlabelled session may adopt when this queued send starts its run.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_class: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sent_by: Option<broca_protocol::BindPrincipal>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retention: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub keep_warm: Option<broca_protocol::request::KeepWarm>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub conversation_key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_identity_digest: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub principal: Option<broca_protocol::BindPrincipal>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hooks: Option<Box<broca_records::record::Hooks>>,
    /// The scope an ordered send was admitted under, when its admission froze the session's
    /// scope or reopened it at a later epoch: the run it starts records that scope, even when
    /// the process stops between this record and the run's start. Absent when the send runs
    /// under the scope the session already froze. A reader looks it up by name, so one that
    /// predates it drains the send under the frozen scope.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scope: Option<broca_protocol::SessionScope>,
    /// The plan manifest an ordered send was admitted with on a session no run has frozen one
    /// for yet, as [`receipt_manifest`] stores it: the run it starts freezes it, as a send
    /// starting the session's first run does. Absent otherwise.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub manifest: Option<Value>,
    /// What holds this send before its run can start. A consuming or ending record takes
    /// the send out of pending, so readers no longer report this wait from the receipt.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub send_awaits: Option<RunAwaits>,
}

/// Where a queued send sits in time and how it asked to be delivered.
#[derive(Debug, Clone, Copy, Default)]
pub struct Queued {
    /// When its message was accepted, which the message keeps when it is placed.
    pub written_at_ms: Option<u64>,
    /// When a session with a retention policy admitted it.
    pub ts_ms: Option<u64>,
    /// `None` for a plain queued send, whose record names no mode.
    pub delivery: Option<broca_protocol::Delivery>,
    /// Keep a planless creating send's cache policy until its queued request starts a run.
    pub keep_creating_cache: bool,
}

/// The record for `request`, queued as `submission_id`, with the display marks its admission
/// kept (`message_marks`). Its tool list, when it carries one, is stored in `parts` first.
pub fn queued_send(
    submission_id: &str,
    send_id: Option<&str>,
    request: &SubmissionRequest,
    receipt: &Receipt,
    at: Queued,
    message_marks: Option<&broca_protocol::MessageMarks>,
    parts: &mut dyn Parts,
) -> Result<QueuedSend, String> {
    let json = |error: serde_json::Error| format!("a queued send: {error}");
    let Value::Object(mut rest) = serde_json::to_value(request).map_err(json)? else {
        return Err("a queued send's request does not serialize as an object".into());
    };
    if let Some(cache) = request.cache.as_ref().filter(|_| at.keep_creating_cache) {
        // An older reader can still open this record, but will use its default policy if
        // rolled back before the queued send starts. Ordinary queued request bytes stay the same.
        rest.insert("cache".into(), serde_json::to_value(cache).map_err(json)?);
    }
    let input = match rest.remove("input") {
        Some(input) => serde_json::from_value(input).map_err(json)?,
        None => Vec::new(),
    };
    let mut setup = Vec::new();
    if let Some(tools) = rest.remove("tools") {
        setup.push(parts.put(PartKind::Tools, &tools)?);
    }
    let receipt = match serde_json::to_value(receipt).map_err(json)? {
        Value::Object(receipt) if receipt.is_empty() => None,
        receipt => Some(receipt),
    };
    let delivery = match at.delivery {
        Some(delivery) => match serde_json::to_value(delivery).map_err(json)? {
            Value::String(name) => Some(name),
            other => return Err(format!("a delivery mode serializes as {other}, not a name")),
        },
        None => None,
    };
    // Stored so the drained run's start, a ride's notice and reads serve them alike.
    let message_marks = message_marks
        .map(serde_json::to_value)
        .transpose()
        .map_err(json)?;
    Ok(QueuedSend {
        // Filled as the record is appended, by the append that stores the media's bytes
        // (`Session::append_input_media`).
        media: Vec::new(),
        submission_id: submission_id.to_owned(),
        send_id: send_id.map(str::to_owned),
        input,
        setup,
        written_at_ms: at.written_at_ms,
        ts_ms: at.ts_ms,
        request: (!rest.is_empty()).then_some(Value::Object(rest).into()),
        receipt: receipt.map(Into::into),
        delivery,
        named_speaker: broca_session_store::record::marks_name_speaker(message_marks.as_ref()),
        kept_notice: broca_session_store::record::marks_kept_notice(message_marks.as_ref()),
        message_marks,
    })
}

/// Freeze a start-only send's selection. Explicit null means Standard by omission, not
/// an explicit Standard request and not a legacy record whose choice is still unresolved.
/// Require the `record-fields/v15` floor before appending the send so a reader cannot discard
/// the frozen choice and consult a later plan instead.
pub fn freeze_queued_tier(send: &mut QueuedSend, level: Option<&str>) -> Result<(), String> {
    freeze_tier(send, SERVICE_TIER_LEVEL, level)
}

/// Freeze the level a send with both joining and `idle_start` modes will use if it starts a
/// run. The separate choice leaves its joining modes unchanged. The same reader floor applies.
pub fn freeze_idle_tier(send: &mut QueuedSend, level: Option<&str>) -> Result<(), String> {
    freeze_tier(send, IDLE_SERVICE_TIER_LEVEL, level)
}

fn freeze_tier(send: &mut QueuedSend, key: &str, level: Option<&str>) -> Result<(), String> {
    if let Some(level) = level {
        if broca_protocol::LogicalServiceTier::parse(level).is_none() {
            return Err(format!(
                "the queued send has an unknown service tier {level:?}"
            ));
        }
    }
    let mut request = queued_request_fields(send)?;
    request.insert(
        key.to_owned(),
        level.map_or(Value::Null, |v| Value::String(v.into())),
    );
    send.request = Some(Value::Object(request).into());
    Ok(())
}

/// Whether the stored choice is fixed for a new run, including a stored null.
pub fn has_frozen_tier(send: &QueuedSend) -> bool {
    send.request.as_ref().is_some_and(|request| {
        let value = request.parse();
        value.get(IDLE_SERVICE_TIER_LEVEL).is_some() || value.get(SERVICE_TIER_LEVEL).is_some()
    })
}

/// A joining mode needs just the caller's tier, not the queued input or tools. Keep
/// unknown levels distinct from absence so they cannot inherit a different tier.
pub fn service_tier_level(send: &QueuedSend) -> Result<Option<String>, String> {
    #[derive(serde::Deserialize)]
    struct Choice {
        service_tier_level: Option<String>,
    }
    let Some(request) = &send.request else {
        return Ok(None);
    };
    serde_json::from_str::<Choice>(request.text())
        .map(|choice| choice.service_tier_level)
        .map_err(|error| format!("the queued send's service tier: {error}"))
}

/// The request `send` was queued with: its messages and its tool list back in place.
pub fn request_of(send: &QueuedSend, parts: &dyn Parts) -> Result<SubmissionRequest, String> {
    let mut request = queued_request_fields(send)?;
    request.remove(IDLE_SERVICE_TIER_LEVEL);
    rebuild_request(send, parts, request)
}

/// Rebuild the request for a new run. Only this path uses a mixed delivery send's
/// idle selection; joining and send-identity checks keep the original request.
pub fn request_of_for_idle(
    send: &QueuedSend,
    parts: &dyn Parts,
) -> Result<SubmissionRequest, String> {
    let mut request = queued_request_fields(send)?;
    if let Some(level) = request.remove(IDLE_SERVICE_TIER_LEVEL) {
        request.insert(SERVICE_TIER_LEVEL.into(), level);
    }
    rebuild_request(send, parts, request)
}

fn queued_request_fields(send: &QueuedSend) -> Result<serde_json::Map<String, Value>, String> {
    match send.request.as_ref().map(broca_protocol::json::Json::parse) {
        Some(Value::Object(rest)) => Ok(rest),
        Some(other) => Err(format!("a queued send's request is {other}, not an object")),
        None => Ok(serde_json::Map::new()),
    }
}

fn rebuild_request(
    send: &QueuedSend,
    parts: &dyn Parts,
    mut request: serde_json::Map<String, Value>,
) -> Result<SubmissionRequest, String> {
    let json = |error: serde_json::Error| format!("a queued send: {error}");
    request.insert(
        "input".into(),
        serde_json::to_value(&send.input).map_err(json)?,
    );
    for part in &send.setup {
        match part.kind {
            PartKind::Tools => {
                request.insert("tools".into(), crate::parts::value(parts, part)?);
            }
            other => return Err(format!("a queued send names a {other:?} part")),
        }
    }
    let cache = request
        .remove("cache")
        .map(serde_json::from_value)
        .transpose()
        .map_err(json)?;
    let mut request: SubmissionRequest =
        serde_json::from_value(Value::Object(request)).map_err(json)?;
    request.cache = cache;
    Ok(request)
}

/// The `Steered` record's fields beside its messages, time and part numbers, under the same
/// names. Each is left out when absent.
#[derive(Debug, Clone, Default, Serialize)]
pub struct SteerReceipt {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sent_by: Option<broca_protocol::BindPrincipal>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retention: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ts_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub send_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_identity_digest: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delivery: Option<broca_protocol::Delivery>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hooks: Option<Box<broca_records::record::Hooks>>,
}

/// The record of a steer into a running run: its messages, accepted at `written_at_ms`, with the
/// display marks its admission kept (`message_marks`). The run places them at its next step
/// boundary, so the record carries no part numbers yet.
pub fn steer(
    input: Vec<broca_protocol::Message>,
    written_at_ms: Option<u64>,
    receipt: &SteerReceipt,
    message_marks: Option<&broca_protocol::MessageMarks>,
) -> Result<Steer, String> {
    let receipt = match serde_json::to_value(receipt).map_err(|e| format!("a steer: {e}"))? {
        Value::Object(receipt) if receipt.is_empty() => None,
        receipt => Some(receipt),
    };
    // Stored on the steer record.
    let message_marks = message_marks
        .map(serde_json::to_value)
        .transpose()
        .map_err(|e| format!("a steer's marks: {e}"))?;
    Ok(Steer {
        // Filled as the record is appended, by the append that stores the media's bytes.
        media: Vec::new(),
        input,
        written_at_ms,
        tags_v1: None,
        receipt: receipt.map(Into::into),
        named_speaker: broca_session_store::record::marks_name_speaker(message_marks.as_ref()),
        kept_notice: broca_session_store::record::marks_kept_notice(message_marks.as_ref()),
        message_marks,
    })
}

/// The receipt field `name` of `send`, if its receipt has it.
pub fn receipt_field(send: &QueuedSend, name: &str) -> Option<Value> {
    send.receipt
        .as_ref()?
        .parse()
        .get_mut(name)
        .map(Value::take)
}

/// Returns the pending send's recorded wait when present and readable.
pub fn send_awaits(send: &QueuedSend) -> Option<RunAwaits> {
    serde_json::from_value(receipt_field(send, "send_awaits")?).ok()
}

/// `manifest` as a queued send's receipt keeps it: stored as setup parts in `parts`, as a run's
/// start stores the manifest it froze, and named by each part's kind and digest beside the rest
/// of its members. The plan's text is never inlined.
pub fn receipt_manifest(
    manifest: &broca_records::record::PlanManifest,
    parts: &mut dyn Parts,
) -> Result<Value, String> {
    let mut setup = Vec::new();
    let rest = crate::run::manifest_parts(manifest, parts, &mut setup)
        .map_err(|error| format!("a queued send's manifest: {error:?}"))?;
    Ok(serde_json::json!({ "parts": setup, "rest": rest }))
}

/// The manifest `send` was admitted with, as its receipt keeps it ([`receipt_manifest`]),
/// rebuilt from its setup parts in `parts`; `None` when its receipt keeps none.
pub fn queued_manifest(
    send: &QueuedSend,
    parts: &dyn Parts,
) -> Result<Option<std::sync::Arc<broca_records::record::PlanManifest>>, String> {
    receipt_field(send, "manifest")
        .map(|kept| kept_manifest(&kept, parts))
        .transpose()
}

/// The manifest that [`receipt_manifest`] stored as `kept`.
pub(crate) fn kept_manifest(
    kept: &Value,
    parts: &dyn Parts,
) -> Result<std::sync::Arc<broca_records::record::PlanManifest>, String> {
    let refs = kept
        .get("parts")
        .and_then(Value::as_array)
        .ok_or("a queued send's manifest names no parts")?
        .iter()
        .map(part_ref)
        .collect::<Result<Vec<_>, _>>()?;
    let manifest = broca_session_store::fold::operations::ManifestRef {
        parts: refs,
        rest: kept.get("rest").filter(|rest| !rest.is_null()).cloned(),
    };
    crate::run::stored_manifest(&manifest, parts)
        .map_err(|error| format!("a queued send's manifest: {error:?}"))
}

/// A setup part's reference as [`receipt_manifest`] writes it: its kind as the kind serializes,
/// and its digest in hex.
fn part_ref(value: &Value) -> Result<PartRef, String> {
    let unnamed = || format!("a queued send's manifest names the part {value}");
    let kind = [
        PartKind::Tools,
        PartKind::ProviderAnswer,
        PartKind::SystemText,
        PartKind::Plan,
        PartKind::RoutedPlan,
        PartKind::Declarations,
        PartKind::ResponseFormat,
        PartKind::GlobalSystem,
        PartKind::RenderConfig,
    ]
    .into_iter()
    .find(|kind| serde_json::to_value(kind).ok().as_ref() == value.get("kind"))
    .ok_or_else(unnamed)?;
    let hex = value
        .get("digest")
        .and_then(Value::as_str)
        .filter(|hex| hex.len() == 64)
        .ok_or_else(unnamed)?;
    let mut digest = [0; 32];
    for (byte, pair) in digest.iter_mut().zip(hex.as_bytes().chunks(2)) {
        *byte = std::str::from_utf8(pair)
            .ok()
            .and_then(|pair| u8::from_str_radix(pair, 16).ok())
            .ok_or_else(unnamed)?;
    }
    Ok(PartRef {
        kind,
        digest: broca_session_store::codec::Digest(digest),
    })
}

#[cfg(test)]
mod tests;
