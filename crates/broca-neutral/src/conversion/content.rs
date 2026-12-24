//! Parts and results as the store's content blocks.

use broca_protocol::content::{
    ContentBlock, MediaKind, MediaRef, ToolCall, ToolOutput, ToolOutputPart, ToolResult,
};
use broca_protocol::ids::ToolCallId;
use broca_protocol::json::Json;
use cortexkit_role_compaction::part::{
    Attachment, AttachmentItem, FileMedia, OutputFormat, Part, PartBody, ToolInput, ToolPart,
    ToolStatus, Transport,
};
use serde_json::{json, Value};

use super::marks::Marks;
use super::{Row, RowMedium};
use crate::normalize::unsupported;
use crate::{signatures, ConvertError, Medium, NeutralMessage, ResultItem};

pub(super) fn encode_part(
    ordinal: u64,
    part: &Part,
    media: &[Medium],
    block: usize,
    marks: &mut Marks,
) -> Result<(ContentBlock, Option<RowMedium>), ConvertError> {
    let refuse = |why: &str| unsupported(ordinal, why);
    let content = match &part.body {
        PartBody::Text { text } => ContentBlock::Text {
            text: text.as_str().into(),
        },
        PartBody::Reasoning {
            text: Some(text), ..
        } => ContentBlock::Reasoning {
            text: text.as_str().into(),
            signature: None,
        },
        // The provider showed no words for this reasoning, only a signature.
        PartBody::Reasoning {
            text: None,
            text_bytes: Some(0),
        } => ContentBlock::Reasoning {
            text: "".into(),
            signature: None,
        },
        // The provider withheld it. What it sent instead is only of use to the provider itself.
        PartBody::Reasoning {
            text: None,
            text_bytes: None,
        } => ContentBlock::RedactedReasoning {
            data: "".into(),
            provider_format: None,
        },
        PartBody::Reasoning { .. } => return Err(refuse("reasoning text is missing")),
        PartBody::Tool(tool) => {
            if tool.provider_executed {
                marks.set_tool(block, "provider_executed", Value::Bool(true));
            }
            ContentBlock::ToolCall(ToolCall {
                tool_call_id: ToolCallId(tool.call_id.clone()),
                tool_name: tool.name.clone(),
                // ToolInput equality compares JSON values, not the spelling a reader can see.
                input: Json::from_canonical_text(tool.input.as_str()).ok_or_else(|| {
                    refuse("tool input uses a JSON spelling the store cannot preserve")
                })?,
                thought_signature: None,
                provider_state: None,
            })
        }
        PartBody::File(file) => {
            let (reference, bytes) =
                encode_medium(ordinal, &part.id, None, file, media, block, None)?;
            if let Some(name) = &file.name {
                marks.add_file_name(block, name);
            }
            return Ok((ContentBlock::Media(reference), Some(bytes)));
        }
        _ => return Err(refuse("opaque or unknown part kind has no imported block")),
    };
    Ok((content, None))
}

/// A call that never got a result.
pub(super) fn check_unanswered(ordinal: u64, tool: &ToolPart) -> Result<(), ConvertError> {
    if tool.status != ToolStatus::Error {
        return Err(unsupported(
            ordinal,
            "a call without a result has the status of an answered one",
        ));
    }
    if !tool.attachments().is_empty() {
        return Err(unsupported(
            ordinal,
            "a call has files that belong to no result",
        ));
    }
    Ok(())
}

pub(super) fn encode_result(
    ordinal: u64,
    part: &Part,
    tool: &ToolPart,
    caller: &NeutralMessage,
    block: usize,
    marks: &mut Marks,
) -> Result<(ToolResult, Vec<RowMedium>), ConvertError> {
    let refuse = |why: &str| unsupported(ordinal, why);
    let mut forms = caller.result_forms.iter();
    let form = forms.find(|form| form.part == part.id);
    let order = form.map_or(&[][..], |form| &form.order);
    if tool.approval().is_some() {
        return Err(refuse("a person's approval of a call has no stored form"));
    }
    let text = tool
        .output
        .as_ref()
        .ok_or_else(|| refuse("tool result is missing its full output"))?
        .as_str();
    let is_error = match tool.status {
        ToolStatus::Completed => false,
        ToolStatus::Error | ToolStatus::Denied => true,
        _ => return Err(refuse("tool result has no final status")),
    };
    let is_json = match tool.output_format {
        OutputFormat::Text => false,
        OutputFormat::Json => true,
        _ => return Err(refuse("unknown tool result format")),
    };
    let has_parts = !order.is_empty() || !tool.attachments().is_empty();
    let json_value = (is_json && !is_error && !has_parts)
        .then(|| canonical_json(text))
        .flatten();
    if is_json && json_value.is_none() {
        marks.set_tool(block, "output_format", json!("json"));
    }
    let mut attachments = Vec::new();
    let output = if has_parts {
        if tool.status == ToolStatus::Denied {
            return Err(refuse("a denied result with files has no stored form"));
        }
        let mut parts = Vec::new();
        let mut attached = tool.attachments().iter();
        let mut texts = order.iter();
        if order.is_empty() && !text.is_empty() {
            parts.push(ToolOutputPart::Text { text: text.into() });
        }
        loop {
            // Normalizing has checked that the order names every file, in the attachments' order.
            if let Some(ResultItem::Text(text)) = texts.next() {
                parts.push(ToolOutputPart::Text {
                    text: text.as_str().into(),
                });
                continue;
            }
            let Some(attachment) = attached.next() else {
                break;
            };
            let AttachmentItem::File(file) = &attachment.item else {
                return Err(refuse("tool result attachment is not a file"));
            };
            let (reference, bytes) = encode_medium(
                ordinal,
                &part.id,
                Some(&attachment.id),
                file,
                &caller.media,
                block,
                Some(parts.len()),
            )?;
            parts.push(ToolOutputPart::Media { media: reference });
            attachments.push(bytes);
        }
        ToolOutput::Parts { parts }
    } else if let Some(value) = json_value {
        ToolOutput::Json { value }
    } else {
        match tool.status {
            ToolStatus::Denied => ToolOutput::Denied {
                reason: text.to_owned(),
            },
            ToolStatus::Error => ToolOutput::error(text),
            _ => ToolOutput::Text { text: text.into() },
        }
    };
    Ok((
        ToolResult {
            tool_call_id: ToolCallId(tool.call_id.clone()),
            output,
            is_error,
            cut: form.and_then(|form| form.cut),
            provider_error_code: None,
            refused: false,
        },
        attachments,
    ))
}

/// `text` as a JSON value, when that is the text a reader of the value would get.
fn canonical_json(text: &str) -> Option<Json> {
    let value = Json::from_text(text).ok()?;
    (serde_jcs::to_string(&value).ok()? == text).then_some(value)
}

fn encode_medium(
    ordinal: u64,
    id: &str,
    attachment: Option<&str>,
    file: &FileMedia,
    media: &[Medium],
    block: usize,
    part: Option<usize>,
) -> Result<(MediaRef, RowMedium), ConvertError> {
    let refuse = |why: &str| unsupported(ordinal, why);
    let medium = media
        .iter()
        .find(|medium| medium.part == id && medium.attachment.as_deref() == attachment)
        .ok_or_else(|| refuse("medium has no bytes"))?;
    let kind = match file.mime.split_once('/').map(|(top, _)| top) {
        // An SVG, for example, has no size in pixels. The type still says that it is an image.
        Some("image") if file.width.is_none() && file.height.is_none() => MediaKind::Document,
        Some("image") => MediaKind::Image,
        Some("video") => MediaKind::Video,
        Some("audio") => MediaKind::Audio,
        Some(_) if !file.mime.is_empty() => MediaKind::Document,
        _ => return Err(refuse("file MIME is missing or invalid")),
    };
    let width = file
        .width
        .map(u32::try_from)
        .transpose()
        .map_err(|_| refuse("image width is too large"))?;
    let height = file
        .height
        .map(u32::try_from)
        .transpose()
        .map_err(|_| refuse("image height is too large"))?;
    if (kind == MediaKind::Image && (width.is_none() || height.is_none()))
        || (kind != MediaKind::Image && (width.is_some() || height.is_some()))
    {
        return Err(refuse("the file dimensions have no stored form"));
    }
    let reference = MediaRef {
        kind,
        mime: file.mime.clone(),
        byte_size: medium.bytes.size(),
        sha256: medium.bytes.sha256(),
        width,
        height,
    };
    let input = RowMedium {
        block: u32::try_from(block).map_err(|_| refuse("too many blocks"))?,
        part: part
            .map(u32::try_from)
            .transpose()
            .map_err(|_| refuse("too many result blocks"))?,
        bytes: medium.bytes.clone(),
    };
    Ok((reference, input))
}

/// `words` are those the message's facts keep for the block, where the block has no place for them.
pub(super) fn decode_part(
    ordinal: u64,
    block: &ContentBlock,
    words: Option<&str>,
) -> Result<PartBody, ConvertError> {
    Ok(match block {
        ContentBlock::Text { text } | ContentBlock::TextWithState { text, .. } => PartBody::Text {
            text: text.as_str().into(),
        },
        ContentBlock::Reasoning { text, .. } => PartBody::Reasoning {
            text: (!text.is_empty()).then(|| text.as_str().into()),
            text_bytes: Some(text.len() as u64),
        },
        ContentBlock::RedactedReasoning { .. } => {
            let words = signatures::hides_words(block).then_some(words).flatten();
            PartBody::Reasoning {
                text: words.map(Into::into),
                text_bytes: words.map(|words| words.len() as u64),
            }
        }
        _ => return Err(unsupported(ordinal, "a stored block has no neutral form")),
    })
}

/// A stored call as a part without a result: one that ended without an answer.
pub(super) fn decode_call(ordinal: u64, call: &ToolCall) -> Result<ToolPart, ConvertError> {
    let input = ToolInput::from_text(call.input.shared_text())
        .map_err(|_| unsupported(ordinal, "stored tool input is not JSON"))?;
    Ok(ToolPart::new(
        &call.tool_call_id.0,
        &call.tool_name,
        input,
        ToolStatus::Error,
    ))
}

/// `tool` with its result, which stands in the row and block `place`. `format` is the stored format, where the result doesn't say it itself.
pub(super) fn decode_result(
    ordinal: u64,
    id: &str,
    mut tool: ToolPart,
    result: &ToolResult,
    place: (usize, usize),
    format: Option<String>,
) -> Result<(ToolPart, Vec<NamedFile>), ConvertError> {
    let mut files = Vec::new();
    let mut attachments = Vec::new();
    tool.output_format = format.map_or(OutputFormat::Text, OutputFormat::from);
    tool.status = if result.is_error {
        ToolStatus::Error
    } else {
        ToolStatus::Completed
    };
    let output = match &result.output {
        ToolOutput::Text { text } => text.to_string(),
        ToolOutput::Json { value } => {
            tool.output_format = OutputFormat::Json;
            serde_jcs::to_string(value)
                .map_err(|_| unsupported(ordinal, "stored result is not canonicalizable JSON"))?
        }
        ToolOutput::Denied { reason } => {
            tool.status = ToolStatus::Denied;
            reason.clone()
        }
        ToolOutput::Error {
            message,
            module,
            code,
            detail,
            nothing_sent,
            retry,
        } => {
            tool.status = ToolStatus::Error;
            ToolOutput::error_model_text(
                message,
                module.as_deref(),
                code.as_deref(),
                detail.as_deref(),
                *nothing_sent,
                retry.as_deref(),
            )
        }
        ToolOutput::Parts { parts } => {
            let mut text = vec![];
            for (at, part) in parts.iter().enumerate() {
                match part {
                    ToolOutputPart::Text { text: part } => text.push(part.as_str()),
                    ToolOutputPart::Media { media: reference } => {
                        files.push(NamedFile::new(id, place, Some(at), reference));
                        attachments.push(Attachment::new(
                            at.to_string(),
                            AttachmentItem::File(project_file(reference)),
                        ));
                    }
                }
            }
            text.join("\n")
        }
    };
    let tool = tool
        .with_output_bytes(output.len() as u64)
        .with_output(output)
        .with_attachments(attachments);
    Ok((tool, files))
}

/// A picture or file of a decoded message, before its bytes are looked up.
pub(super) struct NamedFile {
    /// The id of the message's part.
    id: String,
    mime: String,
    /// Its place in the page: the row, the block and, in a result, the position there.
    row: usize,
    block: usize,
    part: Option<usize>,
}

impl NamedFile {
    pub fn new(
        id: &str,
        (row, block): (usize, usize),
        part: Option<usize>,
        reference: &MediaRef,
    ) -> Self {
        Self {
            id: id.to_owned(),
            mime: reference.mime.clone(),
            row,
            block,
            part,
        }
    }

    /// The file with its bytes, for the message with the number `ordinal`.
    pub fn medium(self, ordinal: u64, rows: &[Row]) -> Result<Medium, ConvertError> {
        let mut media = rows[self.row].media.iter();
        let is_its = |medium: &&RowMedium| {
            medium.block as usize == self.block
                && medium.part.map(|part| part as usize) == self.part
        };
        let medium = media
            .find(is_its)
            .ok_or_else(|| unsupported(ordinal, "stored medium was not read"))?;
        Ok(Medium {
            part: self.id,
            attachment: self.part.map(|part| part.to_string()),
            mime: self.mime,
            bytes: medium.bytes.clone(),
        })
    }
}

pub(super) fn project_file(reference: &MediaRef) -> FileMedia {
    let mut file = FileMedia::inline(&reference.mime, Some(reference.byte_size));
    file.transport = Transport::Reference;
    file.width = reference.width.map(u64::from);
    file.height = reference.height.map(u64::from);
    file
}
