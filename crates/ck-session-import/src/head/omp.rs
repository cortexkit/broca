//! Read-only Oh My Pi 19.4.9 head imports. Replay the repaired leaf, then select and
//! clean the model context before looking at content that might need a blob read.
//! Preserve snapcompact's text projection, but never read its frame blobs or replay
//! the provider-native replacement and continuation payloads in `preserveData`.

mod archive_text;
mod context;
mod execution;
mod journal;
mod mapping;
mod summary;
#[cfg(test)]
mod tests;

use std::fmt;
use std::fs::{self, File, Metadata as FileMetadata};
use std::io::{self, BufRead, Read};
use std::path::Path;

use super::{HeadMessage, MediaCheck};

pub const MAX_JOURNAL_BYTES: u64 = 1 << 30;

/// A refusal shared by imports and the per-file survey. Details never quote message content.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusal {
    pub code: &'static str,
    pub entry: Option<String>,
    pub detail: &'static str,
    field: &'static str,
}

impl Refusal {
    fn new(code: &'static str, entry: Option<&str>, detail: &'static str) -> Self {
        Self {
            code,
            entry: entry.map(str::to_owned),
            detail,
            field: "source.path",
        }
    }

    pub fn field(&self) -> &'static str {
        self.field
    }
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code, self.detail)?;
        if let Some(entry) = &self.entry {
            write!(f, " (entry {entry})")?;
        }
        Ok(())
    }
}

impl std::error::Error for Refusal {}

/// Journal facts for discovery. The newest writer is taken from the whole selected path,
/// while the activity time follows physical append order, including abandoned branches.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Metadata {
    pub session: String,
    pub title: Option<String>,
    pub folder: Option<String>,
    pub created_at_ms: Option<u64>,
    pub updated_at_ms: Option<u64>,
    pub writer_version: Option<String>,
    pub parent_session: Option<String>,
}

/// A placed row, in conversation order. Its source position includes bookkeeping entries
/// and need not rise: a compaction summary precedes its own retained tail.
#[derive(Debug, Clone, PartialEq)]
pub struct Row {
    pub source_entry: u64,
    pub finished_summary: bool,
    /// The original content index of each top-level block copied from a user or assistant
    /// message, counting even dropped source blocks. Absent for tool results (whose parts
    /// are nested), rendered wrappers and summaries, which have no top-level block mapping.
    pub source_parts: Option<Vec<u32>>,
    /// The ordinal among source text blocks for each copied text part (indexed by placed part
    /// position). Non-text parts have no ordinal, and rendered or joined text has no mapping.
    pub source_text_ordinals: Vec<Option<u32>>,
    pub pi: EntryFacts,
    /// `mid` always holds the Oh My Pi entry id, including on summaries.
    pub message: HeadMessage,
}

/// Journal facts used for Pi numbering even when the imported message's role differs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EntryFacts {
    pub entry_type: String,
    pub role: Option<String>,
    pub has_tool_call_id: Option<bool>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Import {
    pub metadata: Metadata,
    pub rows: Vec<Row>,
    pub dropped_system_messages: usize,
    pub dropped_blocks: usize,
    pub malformed_lines: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Survey {
    pub metadata: Option<Metadata>,
    /// `None` when a complete placed row count cannot be computed.
    pub message_count: Option<usize>,
    pub supported: bool,
    pub unsupported: Option<Refusal>,
    pub malformed_lines: usize,
}

/// Read only the title slot and header. `None` means the header is invalid; I/O failures
/// are separate so a discovery scan can skip journals it couldn't actually open or read.
pub fn read_header(reader: impl BufRead) -> io::Result<Option<Metadata>> {
    journal::parse_header(&mut reader.take(MAX_JOURNAL_BYTES))
        .map(|header| header.map(|(metadata, _)| metadata))
}

/// Read the admitted journal once so the caller can hash and replay the very same bytes.
pub fn read_journal(path: &Path) -> Result<Vec<u8>, Refusal> {
    let unreadable = || Refusal::new("import_source_unreadable", None, "cannot read the journal");
    let oversized = || Refusal::new("too_large", None, "the journal exceeds 1 GiB");
    let check = |metadata: FileMetadata| {
        if metadata.len() > MAX_JOURNAL_BYTES {
            Err(oversized())
        } else if !metadata.is_file() {
            Err(unreadable())
        } else {
            Ok(())
        }
    };
    check(fs::metadata(path).map_err(|_| unreadable())?)?;
    let file = File::open(path).map_err(|_| unreadable())?;
    check(file.metadata().map_err(|_| unreadable())?)?;
    let mut bytes = Vec::new();
    file.take(MAX_JOURNAL_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| unreadable())?;
    if bytes.len() as u64 > MAX_JOURNAL_BYTES {
        return Err(oversized());
    }
    Ok(bytes)
}

/// Import an admitted journal snapshot. `blobs` is the canonical agent directory's
/// `blobs/` path. Pass the media store's image byte limit and its read-only validator.
pub fn read(
    bytes: &[u8],
    blobs: &Path,
    image_max_bytes: u64,
    check: &mut MediaCheck<'_>,
) -> Result<Import, Refusal> {
    read_snapshot(bytes, None, blobs, image_max_bytes, check)
}

/// Import a snapshot only if its header names the expected session.
pub fn read_session(
    bytes: &[u8],
    session: &str,
    blobs: &Path,
    image_max_bytes: u64,
    check: &mut MediaCheck<'_>,
) -> Result<Import, Refusal> {
    read_snapshot(bytes, Some(session), blobs, image_max_bytes, check)
}

fn read_snapshot(
    bytes: &[u8],
    session: Option<&str>,
    blobs: &Path,
    image_max_bytes: u64,
    check: &mut MediaCheck<'_>,
) -> Result<Import, Refusal> {
    let journal = journal::parse(bytes, session)?;
    let path = journal.path()?;
    let context = context::select(&path);
    let mut converter = mapping::Converter::new(blobs, image_max_bytes, check);
    let rows = context
        .rows()
        .iter()
        .filter_map(|row| converter.convert(row, &path, &context).transpose())
        .collect::<Result<_, _>>()?;
    Ok(Import {
        metadata: journal.metadata.clone().with_writer(&path),
        rows,
        dropped_system_messages: converter.dropped_system_messages,
        dropped_blocks: converter.dropped_blocks,
        malformed_lines: journal.malformed_lines,
    })
}

/// Survey one admitted journal snapshot using the same row selection and media checks as import.
pub fn survey(
    bytes: &[u8],
    blobs: &Path,
    image_max_bytes: u64,
    check: &mut MediaCheck<'_>,
) -> Survey {
    let mut survey = Survey {
        metadata: None,
        message_count: None,
        supported: false,
        unsupported: None,
        malformed_lines: 0,
    };
    let result: Result<usize, Refusal> = (|| {
        let journal = journal::parse(bytes, None)?;
        survey.malformed_lines = journal.malformed_lines;
        let selected = journal.path();
        survey.metadata = Some(if let Ok(path) = &selected {
            journal.metadata.clone().with_writer(path)
        } else {
            journal.metadata.clone()
        });
        let path = selected?;
        let context = context::select(&path);
        let mut converter = mapping::Converter::new(blobs, image_max_bytes, check);
        let mut count = 0;
        for row in context.rows() {
            count += usize::from(converter.convert(row, &path, &context)?.is_some());
        }
        Ok(count)
    })();
    match result {
        Ok(count) => {
            survey.supported = true;
            survey.message_count = Some(count);
        }
        Err(refusal) => survey.unsupported = Some(refusal),
    }
    survey
}
