use cortexkit_role_llm_runner::read::descriptors::PartDigest;
use serde::Serialize;
use serde_json::Value;

use crate::{ContentBlock, MediaRef, Message, ToolOutput, ToolOutputPart};

/// How a stored message's media and payloads appear to a caller.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServedMedia {
    /// Stored media becomes not-requested text markers.
    Inline,
    /// Expose stored media blocks without adding content identities.
    Blocks,
    /// Expose stored media blocks and identify the served content. A message without media or
    /// structured tool output carries no identities.
    BlocksWithIdentity,
    /// Replace top-level media with references; optionally preserve media-bearing tool outputs.
    /// Only a message with top-level media carries identities.
    Refs { tool_media: bool },
    /// Replace large payloads with references and identify the original inline content.
    Descriptors {
        /// The compact JSON size of everything around the message's value in its read row,
        /// including the `"message":` member name and colon, its separating comma, and the
        /// `digest` and `part_digests` members, but excluding the message value itself. Measure
        /// the full row with those identities present and the inline message in place, then
        /// subtract that message value's compact JSON size. The result comes off the per-message
        /// budget.
        envelope_bytes: u64,
    },
}

/// A stored message as a read serves it, with identities when the selected mode carries them.
#[derive(Debug, Clone, PartialEq)]
pub struct Served {
    /// The message member as the read serves it.
    pub message: Value,
    pub digest: Option<String>,
    pub part_digests: Option<Vec<PartDigest>>,
}

impl Served {
    fn inline(message: &Message, media_blocks: bool) -> Self {
        Self {
            message: serde_json::to_value(ReadMessageRef::new(message, media_blocks))
                .expect("a stored message serializes"),
            digest: None,
            part_digests: None,
        }
    }
}

/// Serve one stored message without consulting any session or run state.
///
/// `Err` carries the ordinal when a descriptor message's structure alone exceeds its budget.
pub fn served(message: &Message, ordinal: u64, media: ServedMedia) -> Result<Served, u64> {
    match media {
        ServedMedia::Inline => Ok(Served::inline(message, false)),
        ServedMedia::Blocks => Ok(blocks(message, ordinal, false)),
        ServedMedia::BlocksWithIdentity => Ok(blocks(message, ordinal, true)),
        ServedMedia::Refs { tool_media } => Ok(media_refs(message, ordinal, tool_media)),
        ServedMedia::Descriptors { envelope_bytes } => {
            Identified::of(message, ordinal).describe(envelope_bytes)
        }
    }
}

fn has_media_grammar(message: &Message) -> bool {
    message.content.iter().any(|block| {
        matches!(block, ContentBlock::Media(_))
            || matches!(block, ContentBlock::ToolResult(result)
                if matches!(result.output, ToolOutput::Parts { .. }))
    })
}

fn blocks(message: &Message, ordinal: u64, identity: bool) -> Served {
    let mut served = Served::inline(message, has_media_grammar(message));
    if identity && has_media_grammar(message) {
        let digest = cortexkit_role_llm_runner::content_digest::content_digest(&served.message);
        served.digest = Some(digest);
        served.part_digests = Some(identify_parts(&served.message, ordinal));
    }
    served
}

fn media_refs(message: &Message, ordinal: u64, tool_media: bool) -> Served {
    let top_level_media = message
        .content
        .iter()
        .any(|part| matches!(part, ContentBlock::Media(_)));
    let mut served = Served::inline(message, false);
    if top_level_media {
        let stored = Identified::of(message, ordinal);
        let stored_parts = stored.inline["content"]
            .as_array()
            .expect("message content is an array");
        let served_parts = served.message["content"]
            .as_array_mut()
            .expect("message content is an array");
        // Tool-result media refs have no defined wire position. Keep their inline text
        // and markers instead of introducing a multi-part tool-output shape.
        for (index, part) in stored_parts.iter().enumerate() {
            if part.get("type").and_then(Value::as_str) == Some("media") {
                served_parts[index] = serde_json::to_value(media_reference(
                    part,
                    Some(crate::tags::part_key(ordinal.saturating_sub(1), index)),
                ))
                .expect("a stored media reference serializes");
            }
        }
        served.digest = Some(stored.digest);
        served.part_digests = Some(stored.part_digests);
    }

    if tool_media {
        let results: Vec<usize> = message
            .content
            .iter()
            .enumerate()
            .filter(|(_, part)| match part {
                ContentBlock::ToolResult(result) => match &result.output {
                    ToolOutput::Parts { parts } => parts
                        .iter()
                        .any(|part| matches!(part, ToolOutputPart::Media { .. })),
                    _ => false,
                },
                _ => false,
            })
            .map(|(index, _)| index)
            .collect();
        if !results.is_empty() {
            let blocks = serde_json::to_value(ReadMessageRef::new(message, true))
                .expect("a stored message serializes");
            for index in results {
                served.message["content"][index] = blocks["content"][index].clone();
            }
        }
    }
    served
}

/// The digest of each top-level part of an inline message, keyed by stored position.
fn identify_parts(inline: &Value, ordinal: u64) -> Vec<PartDigest> {
    inline
        .get("content")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .enumerate()
        .map(|(index, part)| {
            PartDigest::new(
                crate::tags::part_key(ordinal.saturating_sub(1), index),
                part,
            )
        })
        .collect()
}

/// A stored message with its content identities, ready to be described.
///
/// The descriptor budget counts the read row around the message, and that row holds these
/// identities. So a caller takes them from here, measures its row, and then calls
/// [`Identified::describe`]. Encoding and hashing a large message is the expensive part, and this
/// way it happens once.
pub struct Identified {
    ordinal: u64,
    /// The message before media markers or payload references.
    pub inline: Value,
    pub digest: String,
    pub part_digests: Vec<PartDigest>,
}

impl Identified {
    pub fn of(message: &Message, ordinal: u64) -> Self {
        // The same digest anchors a compaction notice's `through_digest`, so the notice and a
        // descriptor read always agree. Part digests come from the same bytes.
        let super::MessageContentIdentity { inline, digest } =
            super::message_content_identity(message);
        let part_digests = identify_parts(&inline, ordinal);
        Self {
            ordinal,
            inline,
            digest,
            part_digests,
        }
    }

    /// The message with large payloads replaced by references, largest first, until it fits the
    /// per-message budget less `envelope_bytes` (see [`ServedMedia::Descriptors`]). `Err` carries
    /// the ordinal when the message's structure alone is over the budget.
    pub fn describe(&self, envelope_bytes: u64) -> Result<Served, u64> {
        Ok(Served {
            message: describe(&self.inline, self.ordinal, envelope_bytes)?,
            digest: Some(self.digest.clone()),
            part_digests: Some(self.part_digests.clone()),
        })
    }
}

fn describe(inline: &Value, ordinal: u64, envelope_bytes: u64) -> Result<Value, u64> {
    use cortexkit_role_llm_runner::read::descriptors::{
        describe, Payload, Reference, DESCRIPTOR_MESSAGE_MAX,
    };

    let parts = inline.get("content").and_then(Value::as_array);
    let mut payloads = Vec::new();
    for (index, part) in parts.into_iter().flatten().enumerate() {
        let at = |field: &str| format!("/content/{index}/{field}");
        let text = |value: &Value| value.as_str().map(str::to_owned);
        match part.get("type").and_then(Value::as_str) {
            Some("media") => payloads.push((
                format!("/content/{index}"),
                media_reference(
                    part,
                    Some(crate::tags::part_key(ordinal.saturating_sub(1), index)),
                ),
            )),
            Some("text") => {
                if let Some(text) = text(&part["text"]) {
                    payloads.push((at("text"), Reference::text(None, &text)));
                }
            }
            Some("reasoning") => {
                if let Some(text) = text(&part["text"]) {
                    payloads.push((at("text"), Reference::reasoning(None, text.as_bytes())));
                }
            }
            Some("redacted_reasoning") => {
                if let Some(data) = text(&part["data"]) {
                    payloads.push((at("data"), Reference::reasoning(None, data.as_bytes())));
                }
            }
            Some("tool_call") => {
                let name = part["tool_name"].as_str().unwrap_or_default();
                let bytes = serde_json::to_vec(&part["input"]).expect("JSON");
                payloads.push((at("input"), Reference::arguments(None, name, &bytes)));
            }
            Some("tool_result") => {
                let output = &part["output"];
                for field in ["text", "message", "reason"] {
                    if let Some(text) = text(&output[field]) {
                        payloads
                            .push((at(&format!("output/{field}")), Reference::text(None, &text)));
                    }
                }
                if let Some(value) = output.get("value") {
                    let encoded = serde_json::to_string(value).expect("JSON");
                    payloads.push((at("output/value"), Reference::text(None, &encoded)));
                }
                if let Some(parts) = output.get("parts").and_then(Value::as_array) {
                    for (j, part) in parts.iter().enumerate() {
                        if let Some(text) = text(&part["text"]) {
                            payloads.push((
                                at(&format!("output/parts/{j}/text")),
                                Reference::text(None, &text),
                            ));
                        }
                        if let Some(media) = part.get("media") {
                            payloads.push((
                                at(&format!("output/parts/{j}/media")),
                                media_reference(media, None),
                            ));
                        }
                    }
                }
            }
            _ => {}
        }
    }
    let payloads: Vec<Payload> = payloads
        .into_iter()
        .map(|(pointer, reference)| Payload {
            pointer,
            required: matches!(reference, Reference::MediaRef { .. }),
            reference,
        })
        .collect();
    let envelope_bytes = usize::try_from(envelope_bytes).unwrap_or(usize::MAX);
    let budget = DESCRIPTOR_MESSAGE_MAX.saturating_sub(envelope_bytes);
    describe(inline, &payloads, budget).map_err(|_| ordinal)
}

/// A borrowed message serializer for read rows. `media_blocks` selects stored media references;
/// false serves not-requested text markers without allocating a JSON value.
pub struct ReadMessageRef<'a> {
    message: &'a Message,
    media_blocks: bool,
}

impl<'a> ReadMessageRef<'a> {
    pub fn new(message: &'a Message, media_blocks: bool) -> Self {
        Self {
            message,
            media_blocks,
        }
    }
}

impl Serialize for ReadMessageRef<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        // The model's text as every exposure shows it: assistant text is cleaned of tag notation
        // when its writing run's tag rules require cleaning. The stored message keeps the raw text.
        let exposed = crate::tags::exposed_message(self.message);
        let mut exposed = exposed;
        if exposed.content.iter().any(|block| {
            !self.media_blocks
                && matches!(
                    block,
                    ContentBlock::Media(_)
                        | ContentBlock::ToolResult(crate::ToolResult {
                            output: ToolOutput::Parts { .. },
                            ..
                        })
                )
        }) {
            use crate::content::{media_not_shown_marker, media_parts_text};
            use crate::MediaMarkerReason::NotRequested;
            for block in &mut exposed.to_mut().content {
                match block {
                    ContentBlock::Media(media) => {
                        *block = ContentBlock::Text {
                            text: media_not_shown_marker(media, NotRequested).into(),
                        };
                    }
                    ContentBlock::ToolResult(result) => {
                        if let ToolOutput::Parts { parts } = &result.output {
                            result.output = ToolOutput::Text {
                                text: media_parts_text(parts, NotRequested).into(),
                            };
                        }
                    }
                    _ => {}
                }
            }
        }
        super::CallerMessageRef(&exposed).serialize(serializer)
    }
}

fn media_reference(
    value: &Value,
    part: Option<String>,
) -> cortexkit_role_llm_runner::read::descriptors::Reference {
    let mut value = value.clone();
    value.as_object_mut().expect("media object").remove("type");
    let media: MediaRef =
        serde_json::from_value(value).expect("stored media has validated reference metadata");
    cortexkit_role_llm_runner::read::descriptors::Reference::MediaRef {
        part,
        kind: media.kind.as_str().into(),
        mime: media.mime,
        byte_size: media.byte_size,
        sha256: media.sha256,
        width: media.width.map(u64::from),
        height: media.height.map(u64::from),
    }
}
