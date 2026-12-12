use super::{
    super::{layout, object_without, Source},
    RequestShape, WireFamilyId,
};
use serde_json::value::RawValue;
use sha2::{Digest, Sha256};

type Hash = [u8; 32];

/// Walk the envelope and the containers that carry shape metadata in place. Let serde_json
/// consume each opaque value once; the cursor also lets us hash the original row byte range
/// without capturing and then reparsing that row as a RawValue.
struct Cursor<'a>(&'a [u8]);

impl<'a> Cursor<'a> {
    fn peek(&mut self) -> Option<u8> {
        while let [b' ' | b'\n' | b'\r' | b'\t', rest @ ..] = self.0 {
            self.0 = rest;
        }
        self.0.first().copied()
    }

    fn take(&mut self, byte: u8) -> bool {
        if self.peek() != Some(byte) {
            return false;
        }
        self.0 = &self.0[1..];
        true
    }

    fn raw(&mut self) -> Result<&'a RawValue, String> {
        let mut values = serde_json::Deserializer::from_slice(self.0).into_iter();
        let raw = values
            .next()
            .ok_or("missing rendered value")?
            .map_err(|e| e.to_string())?;
        self.0 = &self.0[values.byte_offset()..];
        Ok(raw)
    }

    fn members(
        &mut self,
        open: u8,
        close: u8,
        mut member: impl FnMut(&mut Self) -> Result<(), String>,
    ) -> Result<(), String> {
        if !self.take(open) {
            return Err(format!(
                "expected '{}' in rendered request",
                char::from(open)
            ));
        }
        if !self.take(close) {
            loop {
                member(self)?;
                if self.take(close) {
                    break;
                }
                if !self.take(b',') {
                    return Err("missing separator in rendered request".into());
                }
            }
        }
        Ok(())
    }

    fn object(
        &mut self,
        mut field: impl FnMut(&str, &mut Self) -> Result<(), String>,
    ) -> Result<(), String> {
        self.members(b'{', b'}', |cursor| {
            let key = cursor.raw()?.get();
            if !cursor.take(b':') {
                return Err("missing separator after rendered field name".into());
            }
            if key.as_bytes().first() == Some(&b'"') && !key.as_bytes().contains(&b'\\') {
                field(&key[1..key.len() - 1], cursor)
            } else {
                let key: String = serde_json::from_str(key).map_err(|e| e.to_string())?;
                field(&key, cursor)
            }
        })
    }

    fn array(&mut self, item: impl FnMut(&mut Self) -> Result<(), String>) -> Result<(), String> {
        self.members(b'[', b']', item)
    }

    fn span(&mut self) -> &'a [u8] {
        self.peek();
        self.0
    }

    fn consumed(&self, span: &'a [u8]) -> &'a [u8] {
        &span[..span.len() - self.0.len()]
    }
}

pub(super) fn shape(family: WireFamilyId, body: &[u8]) -> Result<RequestShape, String> {
    let mut cursor = Cursor(body);
    let shape = if family == WireFamilyId::GoogleCodeAssist {
        let mut shape = None;
        cursor.object(|key, cursor| {
            if key == "request" {
                shape = Some(envelope(family, cursor)?);
            } else {
                cursor.raw()?;
            }
            Ok(())
        })?;
        shape.ok_or("missing Code Assist request")?
    } else {
        envelope(family, &mut cursor)?
    };
    if cursor.peek().is_some() {
        return Err("trailing bytes in rendered request".into());
    }
    Ok(shape)
}

fn envelope(family: WireFamilyId, cursor: &mut Cursor<'_>) -> Result<RequestShape, String> {
    let layout = layout(family);
    let bedrock = family == WireFamilyId::BedrockConverse;
    let marker_route = bedrock || family == WireFamilyId::AnthropicMessages;
    let mut scratch = MarkerScratch::default();
    let (mut system, mut tools) = (Sha256::digest([]).into(), Sha256::digest([]).into());
    let mut rows = None;
    cursor.object(|key, cursor| {
        if key == layout.messages {
            rows = Some(rows_shape(family, layout.content, cursor, &mut scratch)?);
        } else if key == layout.system {
            system = if marker_route {
                scratch
                    .parts
                    .read(cursor, bedrock, &mut scratch.normalized)?;
                scratch.parts.surface(true, &mut scratch.normalized)?
            } else {
                Sha256::digest(cursor.raw()?.get()).into()
            };
        } else if key == layout.tools {
            tools = if bedrock {
                scratch.bedrock_tools(cursor)?
            } else if marker_route {
                scratch
                    .parts
                    .read(cursor, bedrock, &mut scratch.normalized)?;
                scratch.parts.surface(false, &mut scratch.normalized)?
            } else {
                Sha256::digest(cursor.raw()?.get()).into()
            };
        } else {
            cursor.raw()?;
        }
        Ok(())
    })?;
    let mut shape = rows.ok_or("missing rendered messages")?;
    let mut leading = Sha256::new();
    leading.update(tools);
    leading.update(system);
    shape.leading = leading.finalize().into();
    Ok(shape)
}

fn rows_shape<'a>(
    family: WireFamilyId,
    content: &str,
    cursor: &mut Cursor<'a>,
    scratch: &mut MarkerScratch<'a>,
) -> Result<RequestShape, String> {
    let bedrock = family == WireFamilyId::BedrockConverse;
    let marker_route = bedrock || family == WireFamilyId::AnthropicMessages;
    let gemini = matches!(
        family,
        WireFamilyId::Gemini | WireFamilyId::GoogleCodeAssist
    );
    let (mut messages, mut markers, mut endings) = (Vec::new(), Vec::new(), Vec::new());
    let (mut first_history, mut tool_end) = (None, None);
    cursor.array(|cursor| {
        let at = messages.len();
        let start = cursor.span();
        let mut role = None;
        let (mut output, mut tool_parts, mut has_parts) = (false, false, false);
        scratch.header.clear();
        cursor.object(|key, cursor| {
            if marker_route && key == content {
                has_parts = true;
                scratch
                    .parts
                    .read(cursor, bedrock, &mut scratch.normalized)?;
            } else if gemini && key == "parts" {
                tool_parts = gemini_tool_parts(cursor)?;
            } else {
                let raw = cursor.raw()?.get();
                if key == "role" {
                    role = Some(raw);
                } else if key == "type" {
                    output = raw == "\"function_call_output\"";
                }
                if marker_route {
                    field_bytes(&mut scratch.header, key, raw)?;
                }
            }
            Ok(())
        })?;
        let system = matches!(role, Some("\"system\"" | "\"developer\""));
        if !system {
            first_history.get_or_insert(at);
        }
        if marker_route {
            let mut row = Sha256::new();
            row.update(object_hash(&mut scratch.header));
            if has_parts {
                scratch
                    .parts
                    .update(&mut row, system, &mut scratch.normalized)?;
                if scratch.parts.marked && first_history.is_some() {
                    markers.push(at);
                }
            }
            messages.push(row.finalize().into());
        } else {
            messages.push(Sha256::digest(cursor.consumed(start)).into());
            if role == Some("\"tool\"") || output || tool_parts {
                tool_end = Some(at);
            } else {
                endings.extend(tool_end.take());
                if role == Some("\"user\"") {
                    endings.push(at);
                }
            }
        }
        Ok(())
    })?;
    endings.extend(tool_end);
    Ok(RequestShape {
        leading: [0; 32],
        first_history: first_history.unwrap_or(messages.len()),
        messages: messages.into_boxed_slice(),
        markers: markers.into_boxed_slice(),
        endings: endings.into_boxed_slice(),
        marker_route,
    })
}

fn gemini_tool_parts(cursor: &mut Cursor<'_>) -> Result<bool, String> {
    let (mut any, mut all) = (false, true);
    cursor.array(|cursor| {
        any = true;
        let mut response = false;
        cursor.object(|key, cursor| {
            response |= key == "functionResponse";
            cursor.raw()?;
            Ok(())
        })?;
        all &= response;
        Ok(())
    })?;
    Ok(any && all)
}

#[derive(Default)]
struct MarkerScratch<'a> {
    header: Vec<u8>,
    normalized: Vec<u8>,
    parts: Parts<'a>,
}

impl<'a> MarkerScratch<'a> {
    fn bedrock_tools(&mut self, cursor: &mut Cursor<'a>) -> Result<Hash, String> {
        self.header.clear();
        let mut has_tools = false;
        cursor.object(|key, cursor| {
            if key == "tools" {
                has_tools = true;
                self.parts.read(cursor, true, &mut self.normalized)
            } else {
                field_bytes(&mut self.header, key, cursor.raw()?.get())
            }
        })?;
        let mut hash = Sha256::new();
        hash.update(object_hash(&mut self.header));
        if has_tools {
            self.parts.update(&mut hash, false, &mut self.normalized)?;
        }
        Ok(hash.finalize().into())
    }
}

// Keep part digests until the row's header and role are known. A system part may also need
// its borrowed bytes to normalize a rotating billing header.
#[derive(Default)]
struct Parts<'a> {
    array: bool,
    marked: bool,
    hashes: Vec<(Hash, &'a [u8])>,
}

impl<'a> Parts<'a> {
    fn read(
        &mut self,
        cursor: &mut Cursor<'a>,
        bedrock: bool,
        scratch: &mut Vec<u8>,
    ) -> Result<(), String> {
        self.array = cursor.peek() == Some(b'[');
        self.marked = false;
        self.hashes.clear();
        if self.array {
            cursor.array(|cursor| self.part(cursor, bedrock, scratch))
        } else {
            self.part(cursor, bedrock, scratch)
        }
    }

    fn part(
        &mut self,
        cursor: &mut Cursor<'a>,
        bedrock: bool,
        scratch: &mut Vec<u8>,
    ) -> Result<(), String> {
        let start = cursor.span();
        let mut marker = false;
        let mut cache_control = false;
        if cursor.peek() == Some(b'{') {
            cursor.object(|key, cursor| {
                cursor.raw()?;
                cache_control |= key == "cache_control";
                marker |= key
                    == if bedrock {
                        "cachePoint"
                    } else {
                        "cache_control"
                    };
                Ok(())
            })?;
        } else {
            cursor.raw()?;
        }
        self.marked |= marker;
        if bedrock && marker {
            return Ok(());
        }
        let bytes = cursor.consumed(start);
        // Only marked parts need to be rewritten. Ordinary parts hash the original slice.
        let digest = if cache_control {
            let raw = serde_json::from_slice::<&RawValue>(bytes).map_err(|e| e.to_string())?;
            if bedrock {
                Source::Part(raw, false).hash(scratch)?
            } else {
                object_without(raw, &["cache_control"], scratch)?;
                Sha256::digest(&*scratch).into()
            }
        } else {
            Sha256::digest(bytes).into()
        };
        self.hashes.push((digest, bytes));
        Ok(())
    }

    fn update(&self, hash: &mut Sha256, system: bool, scratch: &mut Vec<u8>) -> Result<(), String> {
        hash.update([u8::from(self.array)]);
        for (digest, bytes) in &self.hashes {
            if system
                && bytes
                    .windows(b"x-anthropic-billing-header:".len())
                    .any(|window| window == b"x-anthropic-billing-header:")
            {
                let raw = serde_json::from_slice::<&RawValue>(bytes).map_err(|e| e.to_string())?;
                hash.update(Source::Part(raw, true).hash(scratch)?);
            } else {
                hash.update(digest);
            }
        }
        Ok(())
    }

    fn surface(&self, system: bool, scratch: &mut Vec<u8>) -> Result<Hash, String> {
        let mut hash = Sha256::new();
        self.update(&mut hash, system, scratch)?;
        Ok(hash.finalize().into())
    }
}

fn field_bytes(bytes: &mut Vec<u8>, key: &str, raw: &str) -> Result<(), String> {
    bytes.push(if bytes.is_empty() { b'{' } else { b',' });
    serde_json::to_writer(&mut *bytes, key).map_err(|e| e.to_string())?;
    bytes.push(b':');
    bytes.extend_from_slice(raw.as_bytes());
    Ok(())
}

fn object_hash(bytes: &mut Vec<u8>) -> Hash {
    if bytes.is_empty() {
        return Sha256::digest(b"{}").into();
    }
    bytes.push(b'}');
    Sha256::digest(bytes).into()
}
