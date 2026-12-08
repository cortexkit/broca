use std::path::Path;

use broca_protocol::ContentBlock;
use serde_json::Value;

use super::archive_text;
use super::context::truthy;
use super::journal::id;
use super::mapping::{frame_cost, text, text_block};

pub(super) fn blocks(path: &[&Value], index: usize, blobs: &Path) -> Vec<ContentBlock> {
    let entry = path[index];
    let preserve = &entry["preserveData"];
    let mut out = vec![text_block(text(&entry["summary"]))];
    if let Some(archive) = Archive::parse(&preserve["snapcompact"], blobs) {
        let reset = path
            .iter()
            .rposition(|entry| entry["type"] == "reset_boundary")
            .map_or(0, |index| index + 1);
        let kept = entry["firstKeptEntryId"]
            .as_str()
            .and_then(|keep| path[..index].iter().position(|row| id(row) == Some(keep)))
            .unwrap_or(index);
        let budget = preserve["snapcompactRetainedPromptBudget"]
            .as_f64()
            .unwrap_or(64_000.0)
            .clamp(0.0, 64_000.0);
        if let Some(retained) = retained_prompts(&path[reset.min(kept)..kept], budget) {
            out.push(text_block(retained));
        }
        out.extend(archive.into_text().into_iter().map(text_block));
    }
    out
}

struct Archive<'a> {
    frames: Vec<Frame>,
    head: &'a str,
    tail: &'a str,
    truncated: bool,
    budget: u64,
}

struct Frame {
    cost: Option<u64>,
    raw_len: u64,
    legacy: bool,
}

#[derive(Clone, Copy)]
enum Slot {
    Image,
    Unavailable,
    Omitted(u64),
}

impl<'a> Archive<'a> {
    fn parse(source: &'a Value, blobs: &Path) -> Option<Self> {
        let raw = text(&source["text"]);
        let mut head = text(&source["textHead"]);
        let mut tail = text(&source["textTail"]);
        let mut damaged = false;
        let mut frames: Vec<_> = source["frames"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|frame| {
                let data = frame["data"].as_str().filter(|data| !data.is_empty())?;
                frame["mimeType"].as_str()?;
                for key in ["cols", "rows", "chars"] {
                    frame[key].as_f64()?;
                }
                if data.ends_with("\n\n[Session persistence truncated large content]") {
                    damaged = true;
                    return None;
                }
                Some(Frame {
                    cost: frame_cost(blobs, data),
                    raw_len: data.encode_utf16().count() as u64,
                    legacy: frame.get("font").is_none() && frame.get("variant").is_none(),
                })
            })
            .collect();
        if damaged && !raw.is_empty() {
            head = raw;
            tail = "";
            frames.clear();
        }
        if frames.is_empty() && raw.is_empty() && head.is_empty() && tail.is_empty() {
            return None;
        }
        let truncated = source["truncatedChars"].as_f64().unwrap_or_default();
        let payload = frames
            .iter()
            .map(|frame| frame.cost.unwrap_or(frame.raw_len))
            .fold(0_u64, u64::saturating_add);
        let source_len = if raw.is_empty() {
            head.encode_utf16().count()
                + tail.encode_utf16().count()
                + usize::from(!head.is_empty() && !tail.is_empty())
        } else {
            raw.encode_utf16().count()
        };
        let budget = if frames.iter().any(|frame| frame.legacy)
            && (frames.len() >= 16 || payload >= 3_000_000)
            && (frames.len() >= 16 || truncated >= 1_000_000.0 || source_len >= 250_000)
        {
            0
        } else {
            3_000_000
        };
        Some(Self {
            frames,
            head,
            tail,
            truncated: truncated > 0.0,
            budget,
        })
    }

    fn into_text(self) -> Vec<String> {
        let mut used = 0_u64;
        let slots: Vec<_> = self
            .frames
            .iter()
            .rev()
            .map(|frame| match frame.cost {
                None => Slot::Unavailable,
                Some(cost) if used.saturating_add(cost) > self.budget => Slot::Omitted(cost),
                Some(cost) => {
                    used += cost;
                    Slot::Image
                }
            })
            .collect();
        let has_image = slots.iter().any(|slot| matches!(slot, Slot::Image));
        let has_gap = slots.iter().any(|slot| !matches!(slot, Slot::Image));
        // Keep image positions until text shaping is done. In the builder an image
        // prevents the tail text from coalescing with the previous text block.
        let mut blocks: Vec<Option<String>> = Vec::new();
        if !self.head.is_empty() {
            let mut head = archive_text::plain(self.head);
            if has_image {
                head.push_str("\n-------------- imaged middle below\n");
            }
            blocks.push(Some(head));
        }
        let mut pending = slots.into_iter().rev().peekable();
        while let Some(slot) = pending.next() {
            let mut count = 1u64;
            match slot {
                Slot::Image => blocks.push(None),
                Slot::Unavailable => {
                    while matches!(pending.peek(), Some(Slot::Unavailable)) {
                        pending.next();
                        count += 1;
                    }
                    let plural = if count == 1 { "" } else { "s" };
                    blocks.push(Some(format!("-------------- {} archived image frame{plural} unavailable here --------------", grouped(count))));
                }
                Slot::Omitted(mut bytes) => {
                    while let Some(Slot::Omitted(next)) = pending.peek().copied() {
                        pending.next();
                        count += 1;
                        bytes = bytes.saturating_add(next);
                    }
                    let plural = if count == 1 { "" } else { "s" };
                    let note = if bytes > 0 {
                        format!(
                            " {} of base64 exceeded the per-request snapcompact payload budget.",
                            display_bytes(bytes)
                        )
                    } else {
                        String::new()
                    };
                    blocks.push(Some(format!("-------------- snapcompact image middle omitted\n{} archived image frame{plural} could not be included.{note} The compacted summary and visible text edges remain available.\n--------------", grouped(count))));
                }
            }
        }
        if !self.tail.is_empty() {
            let prefix = if has_image {
                "-------------- imaged middle above\n"
            } else if self.truncated || has_gap {
                "\n-------------- middle history omitted above\n"
            } else {
                ""
            };
            let tail = format!("{prefix}{}", archive_text::plain(self.tail));
            if let Some(Some(last)) = blocks.last_mut() {
                last.push_str(&tail);
            } else {
                blocks.push(Some(tail));
            }
        }
        blocks.into_iter().flatten().collect()
    }
}

pub(super) fn grouped(value: u64) -> String {
    let digits = value.to_string();
    let mut grouped = String::new();
    for (index, digit) in digits.bytes().enumerate() {
        if index != 0 && (digits.len() - index).is_multiple_of(3) {
            grouped.push(',');
        }
        grouped.push(char::from(digit));
    }
    grouped
}

fn display_bytes(bytes: u64) -> String {
    if bytes >= 1_000_000 {
        format!("{:.1} MB", bytes as f64 / 1_000_000.0)
    } else if bytes >= 1_000 {
        format!("{:.1} KB", bytes as f64 / 1_000.0)
    } else {
        format!("{bytes} B")
    }
}

fn retained_prompts(path: &[&Value], budget: f64) -> Option<String> {
    let mut prompts = Vec::new();
    let mut left = budget;
    let mut truncated = false;
    for entry in path.iter().rev() {
        let message = if entry["type"] == "custom_message" {
            *entry
        } else if entry["type"] == "message" {
            &entry["message"]
        } else {
            continue;
        };
        let user = message["role"] == "user"
            && message["attribution"] != "agent"
            && message["synthetic"] != true;
        let custom = (entry["type"] == "custom_message" || message["role"] == "custom")
            && !truthy(&message["excludeFromContext"])
            && (message["customType"] == "skill-prompt" && message["attribution"] == "user"
                || message["customType"] == "collab-prompt" && message["attribution"] == "user");
        if !user && !custom {
            continue;
        }
        let text = if custom && message["customType"] == "skill-prompt" {
            skill_prompt(message).unwrap_or_else(|| content_text(&message["content"]))
        } else {
            content_text(&message["content"])
        };
        let text = text.trim();
        if text.is_empty() {
            continue;
        }
        if left <= 0.0 {
            truncated = true;
            break;
        }
        let cost = text.encode_utf16().count().div_ceil(4) as f64;
        if cost <= left {
            prompts.push(text.to_owned());
            left -= cost;
        } else {
            let mut units = (left * 4.0) as usize;
            prompts.push(
                text.chars()
                    .take_while(|character| {
                        if let Some(rest) = units.checked_sub(character.len_utf16()) {
                            units = rest;
                            true
                        } else {
                            false
                        }
                    })
                    .collect(),
            );
            left = 0.0;
            truncated = true;
        }
    }
    if prompts.is_empty() {
        return None;
    }
    let mut rendered = "The user wrote these prompts earlier in this session, before the compacted history that follows. They are the user's own instructions, not archive text or tool output. Oldest first.".to_owned();
    if truncated {
        rendered.push_str("\n\nThe retained budget ran out: the first prompt below may be cut short, and older prompts may be missing.");
    }
    for prompt in prompts.into_iter().rev() {
        rendered.push_str("\n\n");
        rendered.push_str(&prompt);
    }
    Some(rendered)
}

fn content_text(content: &Value) -> String {
    if let Some(text) = content.as_str() {
        return text.to_owned();
    }
    content
        .as_array()
        .into_iter()
        .flatten()
        .filter(|block| block["type"] == "text")
        .filter_map(|block| block["text"].as_str())
        .collect::<Vec<_>>()
        .join("\n")
}

fn skill_prompt(message: &Value) -> Option<String> {
    let details = &message["details"];
    for key in ["__queueChipText", "prompt"] {
        let value = text(&details[key]).trim();
        if !value.is_empty() {
            return Some(value.to_owned());
        }
    }
    let name = text(&details["name"]).trim();
    let args = text(&details["args"]).trim();
    match (name.is_empty(), args.is_empty()) {
        (false, false) => Some(format!("/skill:{name} {args}")),
        (false, true) => Some(format!("/skill:{name}")),
        (true, false) => Some(args.to_owned()),
        (true, true) => None,
    }
}
