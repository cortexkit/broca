//! DISPLAY lane payload — lossy, coalesced, droppable under backpressure.
//! The runner also uses DisplayReset plus re-streaming after a write-time hook changes a
//! completed message; all other provider deltas remain passthrough.
//! Sent on the lower-priority background lane. Each delta
//! carries the id linking it to its authoritative control unit.
//!
//! Because the provider module COALESCES deltas pre-enqueue, a frame here is a
//! coalesced chunk, not one-token-one-frame — so a JSON body on this lane is not
//! a per-token cost.

use serde::{Deserialize, Serialize};

use crate::ids::{MessageId, ToolCallId};

pub use cortexkit_role_llm_runner::display::{DisplayRow, Limits};
/// The display kinds a block announcement names (llm-runner's `live::block_kinds`).
pub use cortexkit_role_llm_runner::live::block_kinds;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum DisplayEvent {
    /// Advisory run state between provider attempts. Never a durable resume position.
    RunStatus {
        run_id: crate::RunId,
        state: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        deadline_ms: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        awaits: Option<Box<cortexkit_role_llm_runner::awaits::RunAwaits>>,
    },
    /// Coalesced assistant text for live rendering.
    TextDelta {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        mid: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none", with = "part_key")]
        part: Option<u64>,
        message_id: MessageId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tool_call_id: Option<ToolCallId>,
        delta: String,
    },
    /// Coalesced reasoning text for live rendering.
    ReasoningDelta {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        mid: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none", with = "part_key")]
        part: Option<u64>,
        message_id: MessageId,
        delta: String,
    },
    /// Coalesced partial tool-call input JSON (rendering only; the authoritative
    /// assembled input arrives on the control lane).
    ToolInputDelta {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        mid: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none", with = "part_key")]
        part: Option<u64>,
        tool_call_id: ToolCallId,
        /// The called tool's name, so a live view can show which tool a call is before it
        /// finishes. The wire carries it only on the chunk that begins a call's input after a
        /// display reset (llm-runner's `tool_input_delta.tool_name`): providers name every
        /// fragment they know the name for, and the run loop drops it from each later chunk.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tool_name: Option<String>,
        delta: String,
    },
    /// Announces a block of an assistant message before its deltas (llm-runner's
    /// `block_started`). `order` is the block's position in the message as it will be stored, and
    /// the deltas of an announced block carry the same number as their `part`. `kind` is the type
    /// the stored part takes in the display row (`text`, `reasoning`, `tool_call`, `tool_result`,
    /// `file` or `other`). A provider sends it with no `mid`; the run loop keeps the announcements
    /// in order and holds a block's deltas until its announcement goes out. Only a subscriber that
    /// opted in to block order receives it.
    BlockStarted {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        mid: Option<String>,
        order: u32,
        kind: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tool_call_id: Option<ToolCallId>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
    },
    /// Backpressure marker: `dropped` display frames were coalesced/dropped
    /// before this point, so the renderer knows the live text has a gap.
    DisplayGap { dropped: u64 },
    /// Discard all live display state for the in-flight step. A retried generation may use
    /// different message ids, so consumers must treat this as a full-generation wipe rather than
    /// resetting state for one message id.
    ///
    /// Also emitted after a post_assistant hook changes a completed message, followed by
    /// its final reasoning/text/tool-input deltas in content order. It is not emitted for a
    /// message every hook left unchanged. This reset belongs to
    /// the step whose deltas preceded it on the display lane, not the control lane's latest
    /// step. Non-empty message ids bound that re-stream when the next id differs. Gemini
    /// uses empty ids, so the re-stream/next-step boundary is unmarked on this lossy lane.
    /// Unknown future display events use the same conservative reset fallback.
    #[serde(other)]
    DisplayReset,
}

impl DisplayEvent {
    /// Transcript coordinates are independent of provider message and tool-call ids.
    pub fn coordinates(&self) -> Option<(Option<&str>, u64)> {
        match self {
            Self::TextDelta {
                mid,
                part: Some(part),
                ..
            }
            | Self::ReasoningDelta {
                mid,
                part: Some(part),
                ..
            }
            | Self::ToolInputDelta {
                mid,
                part: Some(part),
                ..
            } => Some((mid.as_deref(), *part)),
            _ => None,
        }
    }

    /// The id of the message a delta or block announcement belongs to, when it names one.
    pub fn mid(&self) -> Option<&str> {
        match self {
            Self::TextDelta { mid, .. }
            | Self::ReasoningDelta { mid, .. }
            | Self::ToolInputDelta { mid, .. }
            | Self::BlockStarted { mid, .. } => mid.as_deref(),
            _ => None,
        }
    }

    pub fn set_mid(&mut self, value: Option<String>) {
        match self {
            Self::TextDelta { mid, .. }
            | Self::ReasoningDelta { mid, .. }
            | Self::ToolInputDelta { mid, .. }
            | Self::BlockStarted { mid, .. } => *mid = value,
            _ => {}
        }
    }

    /// The mutable message id of a delta or block announcement, for code that rewrites it.
    pub fn mid_mut(&mut self) -> Option<&mut Option<String>> {
        match self {
            Self::TextDelta { mid, .. }
            | Self::ReasoningDelta { mid, .. }
            | Self::ToolInputDelta { mid, .. }
            | Self::BlockStarted { mid, .. } => Some(mid),
            _ => None,
        }
    }

    /// The stored position of the block a delta streams, when it names one.
    pub fn part(&self) -> Option<u64> {
        match self {
            Self::TextDelta { part, .. }
            | Self::ReasoningDelta { part, .. }
            | Self::ToolInputDelta { part, .. } => *part,
            _ => None,
        }
    }

    pub fn set_part(&mut self, value: u64) {
        match self {
            Self::TextDelta { part, .. }
            | Self::ReasoningDelta { part, .. }
            | Self::ToolInputDelta { part, .. } => *part = Some(value),
            _ => {}
        }
    }

    pub fn delta(&self) -> Option<&str> {
        match self {
            Self::TextDelta { delta, .. }
            | Self::ReasoningDelta { delta, .. }
            | Self::ToolInputDelta { delta, .. } => Some(delta),
            _ => None,
        }
    }

    pub fn append_delta(&mut self, text: &str) {
        match self {
            Self::TextDelta { delta, .. }
            | Self::ReasoningDelta { delta, .. }
            | Self::ToolInputDelta { delta, .. } => delta.push_str(text),
            _ => {}
        }
    }

    /// Owned string bytes retained by a coalesced delta, including its provider identities.
    pub fn retained_bytes(&self) -> usize {
        match self {
            Self::TextDelta {
                mid,
                message_id,
                tool_call_id,
                delta,
                ..
            } => mid
                .as_ref()
                .map_or(0, String::len)
                .saturating_add(message_id.0.len())
                .saturating_add(tool_call_id.as_ref().map_or(0, |id| id.0.len()))
                .saturating_add(delta.len()),
            Self::ReasoningDelta {
                mid,
                message_id,
                delta,
                ..
            } => mid
                .as_ref()
                .map_or(0, String::len)
                .saturating_add(message_id.0.len())
                .saturating_add(delta.len()),
            Self::ToolInputDelta {
                mid,
                tool_call_id,
                tool_name,
                delta,
                ..
            } => mid
                .as_ref()
                .map_or(0, String::len)
                .saturating_add(tool_call_id.0.len())
                .saturating_add(tool_name.as_ref().map_or(0, String::len))
                .saturating_add(delta.len()),
            _ => 0,
        }
    }
}

/// Project a canonical stored message into the schema-neutral display row.
///
/// This contains only facts in the message, its ordinal and its stable part keys. A runner that
/// records dispatch or envelope facts elsewhere overlays those after this projection.
pub fn row(
    message: &crate::Message,
    ordinal: u64,
    part_keys: Option<&[String]>,
    limits: Option<&Limits>,
) -> DisplayRow {
    use crate::content::{ContentBlock, MediaRef, Role, ToolOutput, ToolOutputPart};
    use cortexkit_role_llm_runner::{
        display::{DisplayPart, FilePart, OtherPart, TextPart, ToolCallPart, ToolResultPart},
        read::descriptors::Reference,
    };

    fn media(media: &MediaRef) -> Reference {
        Reference::MediaRef {
            part: None,
            kind: media.kind.as_str().into(),
            mime: media.mime.clone(),
            byte_size: media.byte_size,
            sha256: media.sha256.clone(),
            width: media.width.map(u64::from),
            height: media.height.map(u64::from),
        }
    }

    let exposed = crate::tags::exposed_message(message);
    let parts = exposed
        .content
        .iter()
        .enumerate()
        .map(|(index, block)| {
            let key = part_keys
                .and_then(|keys| keys.get(index))
                .cloned()
                .unwrap_or_else(|| crate::tags::part_key(ordinal.saturating_sub(1), index));
            match block {
                ContentBlock::Text { text } | ContentBlock::TextWithState { text, .. } => {
                    DisplayPart::Text(TextPart::new(key, text))
                }
                ContentBlock::Reasoning { text, .. } => {
                    DisplayPart::Reasoning(TextPart::new(key, text))
                }
                // A Responses reasoning item shows its readable summary as reasoning, as
                // llm-runner's shared projections do; without one it stays an opaque placeholder.
                ContentBlock::RedactedReasoning { .. } => match reasoning_summary(block) {
                    Some(summary) => DisplayPart::Reasoning(TextPart::new(key, summary)),
                    None => DisplayPart::Other(OtherPart::new(key, "redacted_reasoning")),
                },
                // Anthropic's server-side fallback handoff: shown as a typed placeholder so the
                // part keys of the parts after it do not shift.
                ContentBlock::ProviderFallback { .. } => {
                    DisplayPart::Other(OtherPart::new(key, "provider_fallback"))
                }
                // A persistent-reasoning timing item, kept in place the same way.
                ContentBlock::ProviderItem { .. } => {
                    DisplayPart::Other(OtherPart::new(key, "provider_item"))
                }
                ContentBlock::Media(value) => DisplayPart::File(FilePart::media(key, media(value))),
                ContentBlock::ToolCall(call) => DisplayPart::ToolCall(ToolCallPart::new(
                    key,
                    &call.tool_call_id.0,
                    &call.tool_name,
                    &(call.input).parse(),
                    limits,
                )),
                ContentBlock::ToolResult(result) => {
                    let (text, files) = match &result.output {
                        ToolOutput::Text { text } => (text.to_string(), vec![]),
                        ToolOutput::Json { value } => (value.to_string(), vec![]),
                        ToolOutput::Denied { reason } => (reason.clone(), vec![]),
                        ToolOutput::Error {
                            message,
                            module,
                            code,
                            detail,
                            nothing_sent,
                            retry,
                        } => (
                            ToolOutput::error_model_text(
                                message,
                                module.as_deref(),
                                code.as_deref(),
                                detail.as_deref(),
                                *nothing_sent,
                                retry.as_deref(),
                            ),
                            vec![],
                        ),
                        ToolOutput::Parts { parts } => (
                            cortexkit_role_llm_runner::run::join_text_parts(
                                parts.iter().filter_map(|part| match part {
                                    ToolOutputPart::Text { text } => Some(text.as_str()),
                                    _ => None,
                                }),
                            ),
                            parts
                                .iter()
                                .filter_map(|part| match part {
                                    ToolOutputPart::Media { media: value } => {
                                        Some(FilePart::media("", media(value)))
                                    }
                                    _ => None,
                                })
                                .collect(),
                        ),
                    };
                    let mut part = ToolResultPart::new(
                        key,
                        &result.tool_call_id.0,
                        result.is_error,
                        &text,
                        files,
                        limits,
                    );
                    part.cut = result.cut;
                    DisplayPart::ToolResult(part)
                }
            }
        })
        .collect();
    let role = match message.role {
        Role::System => "system",
        Role::User => "user",
        Role::Assistant => "assistant",
        Role::Tool => "tool",
    };
    let mut row = DisplayRow::new(role, parts);
    if let Some(origin) = message.made_by() {
        row = row.with_model(format!("{}/{}", origin.provider_module_id, origin.model_id));
    }
    row
}

/// The readable summary of an OpenAI Responses or ChatGPT Responses reasoning item stored opaque,
/// read by llm-runner's shared `display::reasoning_summary`. `None` for any other part, and for an
/// item with no non-empty summary text.
pub fn reasoning_summary(block: &crate::content::ContentBlock) -> Option<String> {
    use crate::content::{ContentBlock, EncryptedReasoningFormat};
    match block {
        ContentBlock::RedactedReasoning {
            provider_format:
                Some(
                    EncryptedReasoningFormat::OpenAiResponses
                    | EncryptedReasoningFormat::OpenAiResponsesChatgpt,
                ),
            ..
        } => cortexkit_role_llm_runner::display::reasoning_summary(
            &serde_json::to_value(block).ok()?,
        ),
        _ => None,
    }
}

/// The kind a stored assistant part has in the display row (llm-runner's `live::block_kinds`), as
/// the history projection shows it: a Responses reasoning item with a readable summary is
/// `reasoning`; other hidden or opaque parts (encrypted reasoning with no summary, a server-side
/// fallback handoff, a provider item) are `other`, which a reader doesn't draw.
pub fn block_kind(block: &crate::content::ContentBlock) -> &'static str {
    use crate::content::ContentBlock;
    use block_kinds as kinds;
    match block {
        ContentBlock::Text { .. } | ContentBlock::TextWithState { .. } => kinds::TEXT,
        ContentBlock::Reasoning { .. } => kinds::REASONING,
        ContentBlock::ToolCall(_) => kinds::TOOL_CALL,
        ContentBlock::ToolResult(_) => kinds::TOOL_RESULT,
        ContentBlock::Media(_) => kinds::FILE,
        ContentBlock::RedactedReasoning { .. } if reasoning_summary(block).is_some() => {
            kinds::REASONING
        }
        ContentBlock::RedactedReasoning { .. }
        | ContentBlock::ProviderFallback { .. }
        | ContentBlock::ProviderItem { .. } => kinds::OTHER,
    }
}

/// The announcement of `block`, the stored part at `order`: its display kind, and for a tool call
/// the call's id and tool name.
pub fn block_started(block: &crate::content::ContentBlock, order: u32) -> DisplayEvent {
    let (tool_call_id, name) = match block {
        crate::content::ContentBlock::ToolCall(call) => (
            Some(call.tool_call_id.clone()),
            Some(call.tool_name.clone()),
        ),
        _ => (None, None),
    };
    DisplayEvent::BlockStarted {
        mid: None,
        order,
        kind: block_kind(block).to_owned(),
        tool_call_id,
        name,
    }
}

mod part_key {
    use serde::{Deserialize, Serialize};
    pub fn serialize<S: serde::Serializer>(
        value: &Option<u64>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        value.map(|v| v.to_string()).serialize(serializer)
    }
    pub fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<u64>, D::Error> {
        Option::<String>::deserialize(deserializer)?
            .map(|v| v.parse().map_err(serde::de::Error::custom))
            .transpose()
    }
}

#[cfg(test)]
mod tests {
    use super::DisplayEvent;

    #[test]
    fn unknown_display_event_uses_the_reset_fallback() {
        let event: DisplayEvent = serde_json::from_value(serde_json::json!({
            "type": "future_display_delta",
            "payload": "ignored by this reader"
        }))
        .unwrap();
        assert_eq!(event, DisplayEvent::DisplayReset);
    }
}
