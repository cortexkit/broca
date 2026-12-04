//! The body of an in-request retry of a refused Claude step on a fallback target.
//!
//! Anthropic bills the retry's prompt as a cache read when the refusal carried a credit and the
//! retry is the refused request with nothing else changed. So the retry is built from the
//! refused body's own bytes: every member is kept as it was sent but the few the retry must
//! change.

use super::*;
use std::borrow::Cow;

/// What a retry's body must fit: the target's wire model id, its output ceiling and context
/// window, and the refused attempt's measured input.
#[derive(Debug, Clone, Copy)]
pub struct RetryTarget<'a> {
    pub model: &'a str,
    pub max_output_tokens: u32,
    pub context_limit: Option<u64>,
    pub input_tokens: u64,
}

/// The retry of `base`, the exact request a step was refused on, on `target`. Every member of
/// `base` is kept but these: `model` becomes the target's, `max_tokens` the refused request's
/// own cap clamped to the target's ceiling, `fallbacks` goes, `credit` (when there is one) is
/// added as `fallback_credit_token`, and for a continuation the refused answer's streamed blocks
/// (`prefill`, in wire form) are appended as the last, assistant, message. A persona body is
/// re-emitted in the persona's key order and signed again, as a warm body is.
///
/// `Err` when the target can't take the request: the refused input and the clamped cap exceed
/// its window, the thinking budget leaves no room for an answer, or the body carries per-message
/// effort the target doesn't take. With `folded`, those efforts are folded into the request's
/// top-level effort instead (and `Err` when there are none to fold); a folded retry is a
/// different body, so it never carries the credit or a prefill.
///
/// Anthropic's own client also turns a `thread` member of `continue` into `create` on a retry.
/// broca never sends a `thread` member, so a `base` it rendered has none and this keeps whatever
/// `base` holds there unchanged.
pub fn credited_retry_body(
    frozen: &FrozenRenderConfig,
    base: &[u8],
    target: RetryTarget<'_>,
    credit: Option<&str>,
    prefill: Option<&[Value]>,
    folded: bool,
) -> Result<Vec<u8>, String> {
    let parsed: Value =
        serde_json::from_slice(base).map_err(|_| "the refused request is not JSON")?;
    let requested = parsed
        .get("max_tokens")
        .and_then(Value::as_u64)
        .filter(|cap| *cap >= 1)
        .ok_or("the refused request has no output cap")?;
    let max_tokens = requested.min(u64::from(target.max_output_tokens));
    if parsed
        .pointer("/thinking/budget_tokens")
        .and_then(Value::as_u64)
        .is_some_and(|budget| budget >= max_tokens)
    {
        return Err("the thinking budget leaves the target no room to answer".into());
    }
    if target
        .context_limit
        .is_some_and(|limit| target.input_tokens.saturating_add(max_tokens) > limit)
    {
        return Err("the refused request does not fit the target's window".into());
    }
    let markers = has_effort_markers(&parsed);
    let folded_text;
    let (base, credit, prefill) = if folded {
        if !markers {
            return Err("the refused request has no per-message effort to fold".into());
        }
        folded_text = serde_json::to_vec(&fold_effort(parsed)).expect("a JSON value serializes");
        (folded_text.as_slice(), None, None)
    } else {
        if markers && !takes_per_message_effort(target.model, &parsed) {
            return Err("the target does not take per-message effort".into());
        }
        (base, credit, prefill)
    };
    let text = std::str::from_utf8(base).map_err(|_| "the refused request is not UTF-8")?;
    let members = crate::json_text::top_level_members(text)
        .ok_or("the refused request is not a JSON object")?;
    let quoted = |value: &str| serde_json::to_string(value).expect("a string serializes");
    let messages = match prefill {
        Some(prefill) if !prefill.is_empty() => {
            let current = members
                .iter()
                .find(|(key, _)| crate::json_text::key_name(key) == "messages")
                .and_then(|(_, value)| crate::json_text::array_items(value))
                .ok_or("the refused request has no messages")?;
            let continued = serde_json::json!({"role": "assistant", "content": prefill});
            let mut items: Vec<String> = current.into_iter().map(str::to_owned).collect();
            items.push(continued.to_string());
            Some(format!("[{}]", items.join(",")))
        }
        _ => None,
    };
    let replaced = ["model", "max_tokens", "fallbacks", "fallback_credit_token"];
    let mut written: Vec<(Cow<'_, str>, Cow<'_, str>)> = members
        .iter()
        .map(|(key, value)| (crate::json_text::key_name(key), Cow::Borrowed(*value)))
        .filter(|(key, _)| {
            !replaced.contains(&key.as_ref()) && !(messages.is_some() && key == "messages")
        })
        .collect();
    written.push(("model".into(), quoted(target.model).into()));
    written.push(("max_tokens".into(), max_tokens.to_string().into()));
    if let Some(credit) = credit {
        written.push(("fallback_credit_token".into(), quoted(credit).into()));
    }
    if let Some(messages) = messages {
        written.push(("messages".into(), messages.into()));
    }
    let edited = crate::json_text::object_bytes(written, &[]);
    let fragments: Vec<_> = raw_fallback::blocks(base).into_iter().map(Some).collect();
    if persona(frozen).is_none() {
        return Ok(raw_fallback::splice(edited, &fragments));
    }
    let body: Value = serde_json::from_slice(&edited)
        .map_err(|error| format!("the retry body is not JSON: {error}"))?;
    let bytes = raw_fallback::splice(
        persona_rules::to_persona_json(&body).into_bytes(),
        &fragments,
    );
    Ok(
        persona_rules::sign_body(std::str::from_utf8(&bytes).expect("serialized JSON is UTF-8"))
            .into_bytes(),
    )
}

/// The per-message effort of `message`, when it carries one.
fn effort_marker(message: &Value) -> Option<&serde_json::Map<String, Value>> {
    message
        .get("output_config")
        .and_then(Value::as_object)
        .filter(|config| config.contains_key("effort"))
}

fn has_effort_markers(body: &Value) -> bool {
    body.get("messages")
        .and_then(Value::as_array)
        .is_some_and(|messages| {
            messages
                .iter()
                .any(|message| effort_marker(message).is_some())
        })
}

/// Whether `model` takes per-message effort under the request's thinking: only while it thinks
/// adaptively, and only on a model whose requests send the per-turn control.
fn takes_per_message_effort(model: &str, body: &Value) -> bool {
    body.pointer("/thinking/type").and_then(Value::as_str) == Some("adaptive")
        && persona_rules::sends_per_turn_control(model)
}

/// `body` with its per-message efforts folded into the top-level effort: each message's effort
/// is removed (with an `output_config` it leaves empty, and a system message it leaves with
/// nothing), and the top level takes the effort in force at the newest user turn, else the one
/// it had.
fn fold_effort(mut body: Value) -> Value {
    let mut active: Option<String> = None;
    let mut newest_user: Option<String> = None;
    if let Some(messages) = body.get_mut("messages").and_then(Value::as_array_mut) {
        let taken = std::mem::take(messages);
        for mut message in taken {
            let Some(effort) = effort_marker(&message)
                .and_then(|config| config.get("effort"))
                .cloned()
            else {
                if message.get("role").and_then(Value::as_str) == Some("user") {
                    newest_user.clone_from(&active);
                }
                messages.push(message);
                continue;
            };
            if let Some(effort) = effort.as_str() {
                active = Some(effort.to_owned());
            }
            if message.get("role").and_then(Value::as_str) == Some("user") {
                newest_user.clone_from(&active);
            }
            let object = message
                .as_object_mut()
                .expect("a marker message is an object");
            let config = object
                .get_mut("output_config")
                .and_then(Value::as_object_mut)
                .expect("a marker message has an output_config");
            config.remove("effort");
            if config.is_empty() {
                object.remove("output_config");
                let empty_system = object.get("role").and_then(Value::as_str) == Some("system")
                    && object
                        .get("content")
                        .and_then(Value::as_array)
                        .is_some_and(Vec::is_empty)
                    && object.len() == 2;
                if empty_system {
                    continue;
                }
            }
            messages.push(message);
        }
    }
    let top = body
        .pointer("/output_config/effort")
        .and_then(Value::as_str)
        .map(str::to_owned);
    if let Some(effort) = newest_user.or(top) {
        if let Some(object) = body.as_object_mut() {
            let config = object
                .entry("output_config")
                .or_insert_with(|| Value::Object(Default::default()));
            if let Some(config) = config.as_object_mut() {
                config.insert("effort".into(), Value::String(effort));
            }
        }
    }
    body
}

/// A refused answer's streamed blocks in Anthropic's wire form, for a continuation's last,
/// assistant, message: its text, and its thinking as it was signed. Blocks a continuation
/// can't carry (see [`prefill_block`]) are left out; a continuation is only sent when
/// [`exact_prefill_blocks`] says none are.
pub fn prefill_blocks(blocks: &[ContentBlock]) -> Vec<Value> {
    blocks.iter().filter_map(prefill_block).collect()
}

/// `blocks` in Anthropic's wire form when every one of them can be sent back exactly as it was
/// streamed, else `None`: the one rule both the decision to continue a refused answer and the
/// continuation's body use, so a continuation never sends fewer blocks than the answer showed.
pub fn exact_prefill_blocks(blocks: &[ContentBlock]) -> Option<Vec<Value>> {
    blocks.iter().map(prefill_block).collect()
}

/// One streamed block in Anthropic's wire form, when it can be sent back exactly: plain text
/// that isn't empty (Anthropic refuses an empty text block), thinking with its signature, and
/// redacted thinking in Anthropic's own encoding with its data. Anything else can't, text with
/// provider state included, since the wire form would drop that state.
fn prefill_block(block: &ContentBlock) -> Option<Value> {
    match block {
        ContentBlock::Text { text } if !text.is_empty() => {
            Some(serde_json::json!({"type": "text", "text": text.as_ref()}))
        }
        ContentBlock::Reasoning {
            text,
            signature: Some(signature),
        } if !signature.is_empty() => Some(serde_json::json!({
            "type": "thinking",
            "thinking": text,
            "signature": signature,
        })),
        ContentBlock::RedactedReasoning {
            data,
            provider_format: None,
        } if !data.is_empty() => {
            Some(serde_json::json!({"type": "redacted_thinking", "data": data}))
        }
        _ => None,
    }
}
