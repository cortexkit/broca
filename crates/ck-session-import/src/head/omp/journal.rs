use std::collections::{HashMap, HashSet};
use std::io::{self, BufRead};

use serde_json::Value;

use super::{Metadata, Refusal, MAX_JOURNAL_BYTES};
use crate::head::pi::rfc3339_ms;

pub(super) struct Journal {
    pub metadata: Metadata,
    pub malformed_lines: usize,
    entries: Vec<Value>,
}

fn title_slot(value: &Value) -> Option<&str> {
    if value["type"] != "title" || value["v"] != 1 {
        return None;
    }
    value["updatedAt"].as_str()?;
    value["pad"].as_str()?;
    if let Some(source) = value.get("source") {
        if source != "auto" && source != "user" {
            return None;
        }
    }
    value["title"].as_str()
}

pub(super) fn timestamp(value: &Value) -> Option<u64> {
    value.as_str().and_then(rfc3339_ms)
}

fn read_header_line(reader: &mut impl BufRead, line: &mut Vec<u8>) -> io::Result<Option<Value>> {
    // Both records must be objects. Reject an invalid prefix without buffering the rest
    // of a possibly enormous line, such as a sparse file with no header at all.
    loop {
        let chunk = reader.fill_buf()?;
        match chunk
            .iter()
            .copied()
            .find(|&byte| !matches!(byte, b' ' | b'\r' | b'\t'))
        {
            Some(b'{') => break,
            Some(_) => return Ok(None),
            None if chunk.is_empty() => return Ok(None),
            None => {
                let len = chunk.len();
                reader.consume(len);
            }
        }
    }
    line.clear();
    reader.read_until(b'\n', line)?;
    Ok(serde_json::from_slice(line).ok())
}

pub(super) fn parse_header(reader: &mut impl BufRead) -> io::Result<Option<(Metadata, u64)>> {
    let mut line = Vec::new();
    let Some(first) = read_header_line(reader, &mut line)? else {
        return Ok(None);
    };
    let slot = title_slot(&first);
    let second;
    let header = if slot.is_some() {
        let Some(header) = read_header_line(reader, &mut line)? else {
            return Ok(None);
        };
        second = header;
        &second
    } else {
        &first
    };
    let Some(session) = header["id"]
        .as_str()
        .filter(|_| header["type"] == "session")
    else {
        return Ok(None);
    };
    let created_at_ms = timestamp(&header["timestamp"]);
    let metadata = Metadata {
        session: session.to_owned(),
        title: slot
            .or_else(|| header["title"].as_str())
            .filter(|title| !title.is_empty())
            .map(str::to_owned),
        folder: header["cwd"].as_str().map(str::to_owned),
        created_at_ms,
        updated_at_ms: created_at_ms,
        writer_version: None,
        parent_session: header["parentSession"].as_str().map(str::to_owned),
    };
    Ok(Some((metadata, header["version"].as_u64().unwrap_or(1))))
}

pub(super) fn parse(mut bytes: &[u8], expected_session: Option<&str>) -> Result<Journal, Refusal> {
    if bytes.len() as u64 > MAX_JOURNAL_BYTES {
        return Err(Refusal::new("too_large", None, "the journal exceeds 1 GiB"));
    }
    let (mut metadata, version) = parse_header(&mut bytes).ok().flatten().ok_or_else(|| {
        Refusal::new(
            "header_invalid",
            None,
            "the leading session header is missing or malformed",
        )
    })?;
    if expected_session.is_some_and(|expected| expected != metadata.session) {
        return Err(Refusal {
            code: "import_source_unreadable",
            entry: None,
            detail: "the journal header id does not match source.session",
            field: "source.session",
        });
    }
    let mut malformed_lines = 0;
    let mut entries = Vec::new();
    for line in bytes.split(|byte| *byte == b'\n') {
        if line.iter().all(u8::is_ascii_whitespace) {
            continue;
        }
        match serde_json::from_slice::<Value>(line) {
            Ok(entry) if entry.is_object() => {
                if line.first() == Some(&b'{') && moves_conversation(&entry) {
                    if let Some(time) = timestamp(&entry["timestamp"]) {
                        metadata.updated_at_ms = Some(time);
                    }
                }
                entries.push(entry);
            }
            _ => malformed_lines += 1,
        }
    }
    migrate(&mut entries, version);
    Ok(Journal {
        metadata,
        malformed_lines,
        entries,
    })
}

fn moves_conversation(entry: &Value) -> bool {
    match entry["type"].as_str() {
        Some("custom_message") => entry["customType"] != "eval-state-context",
        Some("message" | "branch_summary" | "reset_boundary") => {
            entry["message"]["customType"] != "eval-state-context"
        }
        _ => false,
    }
}

fn migrate(entries: &mut [Value], version: u64) {
    let unindexed = entries.iter().all(|entry| id(entry).is_none());
    if version < 2 || unindexed {
        // The original migrator mints random short ids. Use stable short ids so repeated reads
        // of the same legacy snapshot still name the same rows.
        for index in 0..entries.len() {
            let (prefix, rest) = entries.split_at_mut(index);
            let entry = &mut rest[0];
            entry["id"] = format!("{:08x}", index + 1).into();
            entry["parentId"] = prefix.last().map_or(Value::Null, |row| row["id"].clone());
            if entry["type"] == "compaction" {
                // firstKeptEntryIndex is an index in the logical array including the header.
                // Like Oh My Pi, do not resolve a forward reference in a second pass.
                if let Some(prior) = entry["firstKeptEntryIndex"]
                    .as_u64()
                    .and_then(|index| usize::try_from(index).ok())
                    .and_then(|index| index.checked_sub(1))
                    .and_then(|index| prefix.get(index))
                {
                    entry["firstKeptEntryId"] = prior["id"].clone();
                }
            }
        }
    }
    if version < 3 || unindexed {
        for entry in entries {
            if entry["type"] == "message" && entry["message"]["role"] == "hookMessage" {
                entry["message"]["role"] = "custom".into();
            }
        }
    }
}

pub(super) fn id(entry: &Value) -> Option<&str> {
    entry["id"].as_str().filter(|id| !id.is_empty())
}

fn entry_leaf(entry: &Value) -> Option<&str> {
    entry
        .get("activeLeafId")
        .map_or_else(|| id(entry), Value::as_str)
}

impl Journal {
    pub(super) fn path(&self) -> Result<Vec<&Value>, Refusal> {
        let Some(last) = self.entries.last() else {
            return Ok(Vec::new());
        };
        let Some(leaf) = entry_leaf(last) else {
            return Ok(Vec::new());
        };
        let by_id: HashMap<_, _> = self
            .entries
            .iter()
            .filter_map(|row| Some((id(row)?, row)))
            .collect();
        let mut current = by_id.get(leaf).copied().or_else(|| {
            let fallback = self
                .entries
                .iter()
                .rev()
                .find_map(|row| id(row).filter(|id| entry_leaf(row) == Some(id)))?;
            by_id.get(fallback).copied()
        });
        let mut seen = HashSet::new();
        let mut path = Vec::new();
        while let Some(entry) = current {
            let mid = entry["id"].as_str().unwrap_or_default();
            if !seen.insert(mid) {
                return Err(Refusal::new(
                    "unknown_entry",
                    Some(mid),
                    "the selected branch revisits an entry",
                ));
            }
            path.push(entry);
            current = entry["parentId"]
                .as_str()
                .filter(|id| !id.is_empty())
                .and_then(|id| by_id.get(id))
                .copied();
        }
        path.reverse();
        Ok(path)
    }
}

impl Metadata {
    pub(super) fn with_writer(mut self, path: &[&Value]) -> Self {
        self.writer_version = path
            .iter()
            .rev()
            .find_map(|row| row["runtime"]["version"].as_str())
            .map(str::to_owned);
        self
    }
}
