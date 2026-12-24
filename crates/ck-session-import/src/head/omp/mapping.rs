use std::fs::{self, File};
use std::io::{self, Read};
use std::path::{Path, PathBuf};

use broca_protocol::{
    ContentBlock, MediaKind, MediaRef, Message, Role, ToolCall, ToolCallId, ToolOutput,
    ToolOutputPart, ToolResult,
};
use serde_json::Value;

use super::context::{truthy, Context, Selected, NOTEBOOK};
use super::execution;
use super::journal::{id, timestamp};
use super::{summary, EntryFacts, Refusal, Row};
use crate::head::{base64_bytes, HeadMedium, HeadMessage, MediaCheck};

const BLOB_PREFIX: &str = "blob:sha256:";

fn is_digest(digest: &str) -> bool {
    digest.len() == 64
        && digest
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

/// A canonical blob must be a direct child of the canonical agent's actual `blobs/`
/// directory, not of a symlinked directory outside it. Use the checked path for I/O.
fn blob_path(blobs: &Path, digest: &str) -> io::Result<PathBuf> {
    let refused = || io::Error::from(io::ErrorKind::PermissionDenied);
    let is_link = |path| fs::symlink_metadata(path).is_ok_and(|meta| meta.is_symlink());
    // Resolving a symlink or junction here would admit its target instead of the blob directory.
    if broca_owner_only::is_reparse(&fs::symlink_metadata(blobs)?) {
        return Err(refused());
    }
    let blobs = blobs.canonicalize()?;
    let candidate = blobs.join(digest);
    let path = candidate.canonicalize().map_err(|error| {
        if is_link(&candidate) {
            refused()
        } else {
            error
        }
    })?;
    if path.parent() != Some(blobs.as_path())
        || !path
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(is_digest)
    {
        return Err(refused());
    }
    Ok(path)
}

/// Snapcompact prices the image middle from metadata. Never open or decode an archive frame.
pub(super) fn frame_cost(blobs: &Path, data: &str) -> Option<u64> {
    if let Some(digest) = data.strip_prefix(BLOB_PREFIX) {
        if !is_digest(digest) {
            return None;
        }
        let metadata = fs::metadata(blob_path(blobs, digest).ok()?).ok()?;
        metadata
            .is_file()
            .then(|| metadata.len().div_ceil(3).saturating_mul(4))
    } else {
        Some(data.encode_utf16().count() as u64)
    }
}

pub(super) struct Converter<'a, 'b> {
    blobs: &'a Path,
    max_bytes: u64,
    check: &'a mut MediaCheck<'b>,
    pub dropped_system_messages: usize,
    pub dropped_blocks: usize,
}

impl<'a, 'b> Converter<'a, 'b> {
    pub fn new(blobs: &'a Path, max_bytes: u64, check: &'a mut MediaCheck<'b>) -> Self {
        Self {
            blobs,
            max_bytes,
            check,
            dropped_system_messages: 0,
            dropped_blocks: 0,
        }
    }

    pub fn convert(
        &mut self,
        row: &Selected<'_>,
        path: &[&Value],
        context: &Context<'_>,
    ) -> Result<Option<Row>, Refusal> {
        let entry = row.entry;
        let mid = id(entry);
        let source = row.message();
        let entry_type = entry["type"]
            .as_str()
            .ok_or_else(|| Refusal::new("unknown_entry", mid, "unrecognized journal entry type"))?;
        let source_role = if entry_type == "message" {
            source["role"].as_str()
        } else {
            None
        };
        let mut content = Vec::new();
        let mut media = Vec::new();
        let mut source_parts = None;
        let mut source_text_ordinals = Vec::new();
        let role = if row.summary {
            content = summary::blocks(path, row.index, self.blobs);
            Role::User
        } else {
            match entry_type {
                "custom_message" => {
                    if let Some(text) = self.custom_text(mid, entry)? {
                        content.push(text_block(text));
                    }
                    Role::User
                }
                "branch_summary" => {
                    content.push(text_block(format!(
                        "Branch-return summary:\n\n<summary>\n{}\n</summary>",
                        text(&entry["summary"])
                    )));
                    Role::User
                }
                "message" => match source_role {
                    Some("developer") => {
                        self.dropped_system_messages += 1;
                        return Ok(None);
                    }
                    Some("user" | "assistant") => {
                        let assistant = source_role == Some("assistant");
                        let mut positions = Vec::new();
                        let mut next_text = 0u32;
                        for (index, block) in (0u32..).zip(value_blocks(mid, &source["content"])?) {
                            let before = content.len();
                            let block_kind = kind(block);
                            let text_ordinal = (block_kind == "text").then(|| {
                                let ordinal = next_text;
                                next_text += 1;
                                ordinal
                            });
                            match block_kind {
                                "text" => content.push(text_block(
                                    block.as_str().unwrap_or_else(|| text(&block["text"])),
                                )),
                                "thinking" if assistant => content.push(ContentBlock::Reasoning {
                                    text: text(&block["thinking"]).into(),
                                    signature: None,
                                }),
                                "toolCall" if assistant && context.keeps_call(block) => {
                                    content.push(ContentBlock::ToolCall(to_call(mid, block)?))
                                }
                                "toolCall" if assistant => {}
                                "image" => self.push_image(mid, block, &mut content, &mut media)?,
                                kind if dropped(kind) => self.dropped_blocks += 1,
                                _ => return Err(unknown_block(mid)),
                            }
                            if content.len() > before {
                                positions.push(index);
                                source_text_ordinals.push(text_ordinal);
                            }
                        }
                        if assistant && content.is_empty() {
                            return Ok(None);
                        }
                        source_parts = Some(positions);
                        if assistant {
                            Role::Assistant
                        } else {
                            Role::User
                        }
                    }
                    Some("toolResult") => {
                        let tool_call_id = tool_id(mid, &source["toolCallId"])?;
                        let mut parts = Vec::new();
                        for block in value_blocks(mid, &source["content"])? {
                            match kind(block) {
                                "text" => parts.push(ToolOutputPart::Text {
                                    text: block
                                        .as_str()
                                        .unwrap_or_else(|| text(&block["text"]))
                                        .into(),
                                }),
                                "image" => {
                                    let (reference, bytes) = self.image(mid, block)?;
                                    media.push(HeadMedium {
                                        block: 0,
                                        part: Some(parts.len() as u32),
                                        bytes,
                                    });
                                    parts.push(ToolOutputPart::Media { media: reference });
                                }
                                kind if dropped(kind) => self.dropped_blocks += 1,
                                _ => return Err(unknown_block(mid)),
                            }
                        }
                        content.push(ContentBlock::ToolResult(ToolResult {
                            tool_call_id,
                            output: ToolOutput::Parts { parts },
                            cut: None,
                            provider_error_code: None,
                            refused: false,
                            is_error: source["isError"] == true,
                        }));
                        Role::Tool
                    }
                    Some("custom") => {
                        if let Some(text) = self.custom_text(mid, source)? {
                            content.push(text_block(text));
                        }
                        Role::User
                    }
                    Some("bashExecution" | "pythonExecution") => {
                        if truthy(&source["excludeFromContext"]) {
                            return Ok(None);
                        }
                        content.push(text_block(execution::render(source)));
                        Role::User
                    }
                    Some("fileMention") => {
                        let files = source["files"]
                            .as_array()
                            .ok_or_else(|| unknown_block(mid))?;
                        let rendered = files
                            .iter()
                            .map(|file| {
                                let mut body = text(&file["content"]).to_owned();
                                if !body.is_empty() {
                                    body.push('\n');
                                }
                                format!("<file path=\"{}\">\n{body}</file>", text(&file["path"]))
                            })
                            .collect::<Vec<_>>()
                            .join("\n");
                        content.push(text_block(rendered));
                        for image in files
                            .iter()
                            .filter_map(|file| file.get("image"))
                            .filter(|image| !image.is_null())
                        {
                            if kind(image) != "image" {
                                return Err(unknown_block(mid));
                            }
                            self.push_image(mid, image, &mut content, &mut media)?;
                        }
                        Role::User
                    }
                    _ => {
                        return Err(Refusal::new(
                            "unknown_entry",
                            mid,
                            "the message has an unrecognized role",
                        ))
                    }
                },
                _ => {
                    return Err(Refusal::new(
                        "unknown_entry",
                        mid,
                        "unrecognized journal entry type",
                    ))
                }
            }
        };
        if content.is_empty() && (entry_type != "message" || source_role == Some("custom")) {
            return Ok(None);
        }
        let mid =
            mid.ok_or_else(|| Refusal::new("unknown_entry", None, "a placed entry has no id"))?;
        let written_at_ms = timestamp(&entry["timestamp"]);
        let created_at_ms = (role != Role::Tool)
            .then(|| source["timestamp"].as_u64().or(written_at_ms))
            .flatten();
        Ok(Some(Row {
            source_entry: row.index as u64 + 1,
            finished_summary: row.summary,
            source_parts,
            source_text_ordinals,
            pi: EntryFacts {
                entry_type: entry_type.to_owned(),
                role: source_role.map(str::to_owned),
                has_tool_call_id: (source_role == Some("toolResult"))
                    .then(|| nonempty_tool_id(&source["toolCallId"]).is_some()),
            },
            message: HeadMessage {
                mid: Some(mid.to_owned()),
                message: Message::new(role, content),
                written_at_ms,
                created_at_ms,
                usage: None,
                media,
                calls: Vec::new(),
                send: None,
                rides: Vec::new(),
            },
        }))
    }

    fn custom_text(
        &mut self,
        mid: Option<&str>,
        source: &Value,
    ) -> Result<Option<String>, Refusal> {
        if truthy(&source["excludeFromContext"]) || source["customType"] == NOTEBOOK {
            return Ok(None);
        }
        let mut texts = Vec::new();
        for block in value_blocks(mid, &source["content"])? {
            match kind(block) {
                "text" => texts.push(block.as_str().unwrap_or_else(|| text(&block["text"]))),
                "image" => {}
                kind if dropped(kind) => self.dropped_blocks += 1,
                _ => return Err(unknown_block(mid)),
            }
        }
        Ok(Some(texts.join("\n")))
    }

    fn push_image(
        &mut self,
        mid: Option<&str>,
        block: &Value,
        out: &mut Vec<ContentBlock>,
        media: &mut Vec<HeadMedium>,
    ) -> Result<(), Refusal> {
        let (reference, bytes) = self.image(mid, block)?;
        media.push(HeadMedium {
            block: out.len() as u32,
            part: None,
            bytes,
        });
        out.push(ContentBlock::Media(reference));
        Ok(())
    }

    fn image(&mut self, mid: Option<&str>, block: &Value) -> Result<(MediaRef, Vec<u8>), Refusal> {
        let too_large =
            || Refusal::new("too_large", mid, "the image exceeds the media store limit");
        let data = block["data"].as_str().ok_or_else(|| unknown_block(mid))?;
        let mime = block["mimeType"]
            .as_str()
            .ok_or_else(|| unknown_block(mid))?;
        let bytes = if let Some(digest) = data.strip_prefix(BLOB_PREFIX) {
            if !is_digest(digest) {
                return Err(unknown_block(mid));
            }
            let failed = |error: io::Error| match error.kind() {
                io::ErrorKind::NotFound => {
                    Refusal::new("blob_missing", mid, "the image blob is missing")
                }
                io::ErrorKind::PermissionDenied => Refusal::new(
                    "import_path_refused",
                    mid,
                    "the image blob is outside admission or cannot be opened",
                ),
                _ => Refusal::new(
                    "import_source_unreadable",
                    mid,
                    "cannot read the image blob",
                ),
            };
            let path = blob_path(self.blobs, digest).map_err(failed)?;
            let metadata = fs::metadata(&path).map_err(failed)?;
            if metadata.len() > self.max_bytes {
                return Err(too_large());
            }
            if !metadata.is_file() {
                return Err(Refusal::new(
                    "import_path_refused",
                    mid,
                    "the blob is not a regular file",
                ));
            }
            let mut bytes = Vec::new();
            File::open(path)
                .map_err(failed)?
                .take(self.max_bytes.saturating_add(1))
                .read_to_end(&mut bytes)
                .map_err(failed)?;
            bytes
        } else {
            if data.len() as u64 > self.max_bytes.div_ceil(3).saturating_mul(4) {
                return Err(too_large());
            }
            base64_bytes(data).map_err(|_| unknown_block(mid))?
        };
        if bytes.len() as u64 > self.max_bytes {
            return Err(too_large());
        }
        let reference = (self.check)(&bytes, mime).map_err(|_| unknown_block(mid))?;
        if reference.kind != MediaKind::Image {
            return Err(unknown_block(mid));
        }
        Ok((reference, bytes))
    }
}

fn unknown_block(mid: Option<&str>) -> Refusal {
    Refusal::new(
        "unknown_block",
        mid,
        "the message carries an unrecognized or malformed content block",
    )
}

fn nonempty_tool_id(value: &Value) -> Option<&str> {
    value.as_str().filter(|id| !id.is_empty())
}

fn tool_id(mid: Option<&str>, value: &Value) -> Result<ToolCallId, Refusal> {
    nonempty_tool_id(value)
        .map(|id| ToolCallId(id.to_owned()))
        .ok_or_else(|| unknown_block(mid))
}

fn to_call(mid: Option<&str>, value: &Value) -> Result<ToolCall, Refusal> {
    Ok(ToolCall {
        tool_call_id: tool_id(mid, &value["id"])?,
        tool_name: value["name"]
            .as_str()
            .ok_or_else(|| unknown_block(mid))?
            .to_owned(),
        input: value["arguments"].clone().into(),
        thought_signature: None,
        provider_state: None,
    })
}

fn dropped(kind: &str) -> bool {
    matches!(
        kind,
        "redactedThinking" | "anthropicServerTool" | "fallback"
    )
}

fn value_blocks<'a>(mid: Option<&str>, value: &'a Value) -> Result<&'a [Value], Refusal> {
    match value {
        Value::Array(values) => Ok(values),
        Value::String(_) => Ok(std::slice::from_ref(value)),
        _ => Err(unknown_block(mid)),
    }
}

fn kind(value: &Value) -> &str {
    if value.is_string() {
        "text"
    } else {
        text(&value["type"])
    }
}

pub(super) fn text(value: &Value) -> &str {
    value.as_str().unwrap_or_default()
}

pub(super) fn text_block(value: impl Into<broca_protocol::text::Text>) -> ContentBlock {
    ContentBlock::Text { text: value.into() }
}
