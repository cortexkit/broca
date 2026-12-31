//! Reading a chat's package: its pages, its header and its entries, each checked before anything
//! is used.

use std::collections::BTreeMap;

use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cortexkit_role_compaction::view::View;
use cortexkit_role_llm_runner::errors;
use cortexkit_role_llm_runner::harness_move::{
    Attachment, DecodedEntry, Decoder, Header, Part, ResultPart,
};
use cortexkit_role_llm_runner::sealed::ImportRequest;
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use super::{invalid_package, MoveInError};
use crate::store_import::ImportRefusal;

/// The largest package taken in. It is held in memory, and holds no media.
pub const MAX_BYTES: u64 = 64 * 1024 * 1024;

/// The most bytes a page is asked for, which is the most any runner serves.
const PAGE_BYTES: u64 = 1024 * 1024;

/// How often a page whose bytes aren't the ones it says is read.
const PAGE_TRIES: usize = 3;

/// The highest part number that leaves room for one above it: the numbers travel in JSON.
const MAX_TAG_FLOOR: u64 = 9_007_199_254_740_990;

/// Names a page of a package, or of one medium that the package's entries name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PageRead<'a> {
    pub package_id: &'a str,
    pub media_ref: Option<&'a str>,
    pub offset: u64,
    /// The most bytes to answer. The page may have fewer.
    pub limit: u64,
}

/// A page as its runner served it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Page {
    pub bytes: Vec<u8>,
    /// The digest the runner says the bytes have, in lowercase hex.
    pub sha256: String,
    /// Where the next page starts, or `None` for the last one.
    pub next_offset: Option<u64>,
}

/// Why a page wasn't served.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PageError {
    /// The runner can't be reached, or says that the same request may succeed later.
    Unavailable(String),
    /// The runner refused, and would again.
    Refused { code: String, message: String },
}

/// Serves the pages of a runner's packages.
#[async_trait]
pub trait PackageSource: Send + Sync {
    async fn page(&self, read: PageRead<'_>) -> Result<Page, PageError>;
}

impl Page {
    /// A page read in this module, whose digest nobody had to send.
    pub(crate) fn new(bytes: Vec<u8>, next_offset: Option<u64>) -> Self {
        Self {
            sha256: digest(&bytes),
            bytes,
            next_offset,
        }
    }

    /// The page in `answer`, which is what a runner answers to a request for `read`.
    pub fn from_answer(read: PageRead<'_>, answer: Value) -> Result<Self, PageError> {
        #[derive(Deserialize)]
        struct Answer {
            package_id: String,
            #[serde(default)]
            media_ref: Option<String>,
            offset: u64,
            data_base64: String,
            sha256: String,
            next_offset: Option<u64>,
        }
        let refused = |message: String| PageError::Refused {
            code: errors::HARNESS_MOVE_PACKAGE_INVALID.into(),
            message,
        };
        let answer: Answer =
            serde_json::from_value(answer).map_err(|error| refused(error.to_string()))?;
        let named = (
            answer.package_id.as_str(),
            answer.media_ref.as_deref(),
            answer.offset,
        );
        if named != (read.package_id, read.media_ref, read.offset) {
            return Err(refused(
                "the answer is another page than the one asked for".into(),
            ));
        }
        Ok(Self {
            bytes: STANDARD
                .decode(&answer.data_base64)
                .map_err(|error| refused(error.to_string()))?,
            sha256: answer.sha256,
            next_offset: answer.next_offset,
        })
    }
}

impl From<PageError> for MoveInError {
    fn from(error: PageError) -> Self {
        let (code, message) = match error {
            PageError::Unavailable(message) => (errors::HARNESS_MOVE_SOURCE_UNAVAILABLE, message),
            PageError::Refused { code, message } => {
                // The two that tell the mover what to do next. No other says more than that the
                // package can't be read.
                let known = [
                    errors::HARNESS_MOVE_PACKAGE_GONE,
                    errors::HARNESS_MOVE_NOT_PERMITTED,
                ];
                match known.into_iter().find(|known| *known == code) {
                    Some(known) => (known, message),
                    None => {
                        tracing::warn!(target: "store_import", %code, detail = %message,
                            "a page of a chat's package was refused");
                        return invalid_package("read_failed").into();
                    }
                }
            }
        };
        ImportRefusal::new(code, message).into()
    }
}

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

/// Reads `size` bytes with the digest `sha256`. Only a medium can be refused as gone.
async fn read_whole(
    source: &dyn PackageSource,
    package_id: &str,
    media_ref: Option<&str>,
    (size, sha256): (u64, &str),
) -> Result<Option<Vec<u8>>, MoveInError> {
    let mut bytes = Vec::new();
    let mut tries = 0;
    loop {
        let offset = bytes.len() as u64;
        let read = PageRead {
            package_id,
            media_ref,
            offset,
            limit: PAGE_BYTES,
        };
        let page = match source.page(read).await {
            Err(PageError::Refused { code, .. })
                if media_ref.is_some() && code == errors::HARNESS_MOVE_MEDIA_GONE =>
            {
                return Ok(None);
            }
            answer => answer?,
        };
        if digest(&page.bytes) != page.sha256 {
            tries += 1;
            if tries < PAGE_TRIES {
                continue;
            }
            return Err(invalid_package("page_digest_mismatch").into());
        }
        tries = 0;
        bytes.extend_from_slice(&page.bytes);
        let end = bytes.len() as u64;
        // A runner that goes on past the size it named could fill the memory.
        if end > size || page.bytes.len() as u64 > PAGE_BYTES {
            return Err(invalid_package("size_mismatch").into());
        }
        match page.next_offset {
            None if end == size => break,
            Some(next) if next == end && !page.bytes.is_empty() => {}
            _ => return Err(invalid_package("size_mismatch").into()),
        }
    }
    if digest(&bytes) != sha256 {
        return Err(invalid_package("digest_mismatch").into());
    }
    Ok(Some(bytes))
}

/// A checked package.
#[derive(Debug, Clone)]
pub(crate) struct Package {
    pub header: Header,
    /// The highest part number the chat ever gave, also to messages that are gone.
    pub tag_floor: u64,
    /// The view that the source applied last, from the header's `compaction`.
    pub view: Option<View>,
    /// The messages in use, oldest first, with the place of every result.
    pub entries: Vec<DecodedEntry>,
}

/// Reads and checks the package that `request` names.
pub(crate) async fn read(
    source: &dyn PackageSource,
    request: &ImportRequest,
) -> Result<Package, MoveInError> {
    let named = &request.package;
    let size = (named.bytes, named.sha256.as_str());
    let bytes = read_whole(source, &named.package_id, None, size)
        .await?
        .ok_or_else(|| invalid_package("read_failed"))?;
    let request = request.clone();
    let decoded = tokio::task::spawn_blocking(move || decode(&bytes, &request)).await;
    Ok(decoded.map_err(|error| MoveInError::Transient(error.to_string()))??)
}

fn decode(bytes: &[u8], request: &ImportRequest) -> Result<Package, ImportRefusal> {
    let refused = |error: cortexkit_role_llm_runner::harness_move::CodecError| {
        invalid_package(error.reason.as_str()).with_line(error.line)
    };
    let mut decoder = Decoder::new(bytes).map_err(refused)?;
    let mut entries = Vec::new();
    while let Some(entry) = decoder.next_entry().map_err(refused)? {
        entries.push(entry);
    }
    let header = decoder.header().clone();
    decoder.finish().map_err(refused)?;

    if header.package_id != request.package.package_id
        || header.source.runner_module != request.package.runner_module
    {
        return Err(invalid_package("header_mismatch"));
    }
    if header.sealed != request.sealed {
        return Err(invalid_package("sealed_mismatch"));
    }
    // The compaction provider finds what it knows of the chat only by the name that its session had.
    if header.sealed.is_some() || header.compaction.is_some() {
        header.source_session().map_err(refused)?;
    }
    // Only an older exporter leaves the number out beside sealed parts. What the chat gave then
    // isn't known, so a new message could get a number that an old one had.
    let tag_floor = match (header.tag_floor, &header.sealed) {
        (Some(floor), _) if floor <= MAX_TAG_FLOOR => floor,
        (None, None) => 0,
        _ => return Err(invalid_package("invalid_tag_floor")),
    };
    let view = header.compaction.as_ref();
    let view = view.and_then(|compaction| compaction.view.clone());
    let view = view
        .map(serde_json::from_value)
        .transpose()
        .map_err(|_| invalid_package("invalid_compaction"))?;
    Ok(Package {
        header,
        tag_floor,
        view,
        entries,
    })
}

impl ImportRefusal {
    /// Adds the package's line, which counts from 1.
    fn with_line(mut self, line: u64) -> Self {
        let detail = self.detail.get_or_insert_with(|| json!({}));
        detail["line"] = json!(line);
        self
    }
}

/// The media that the entries name: for each digest, a reference to read it by and its size.
fn media_of(entries: &[DecodedEntry]) -> BTreeMap<&str, (&str, u64)> {
    let mut media = BTreeMap::new();
    let mut name = |sha256, media_ref, bytes| {
        media.entry(sha256).or_insert((media_ref, bytes));
    };
    for part in entries.iter().flat_map(|decoded| &decoded.entry.parts) {
        match part {
            Part::File(file) => name(&*file.sha256, &*file.media_ref, file.bytes),
            Part::Tool(tool) => {
                for attachment in tool.attachments.iter().flatten() {
                    if let Attachment::File(file) = attachment {
                        name(&file.sha256, &file.media_ref, file.bytes);
                    }
                }
                for part in tool.output_parts.iter().flatten() {
                    if let ResultPart::File(file) = part {
                        name(&file.sha256, &file.media_ref, file.bytes);
                    }
                }
            }
            _ => {}
        }
    }
    media
}

/// Media by digest. An entry without bytes is a medium the source explicitly refused as gone.
pub(crate) type Media = BTreeMap<String, Option<Vec<u8>>>;

/// Reads every medium the entries name, each content once, by its digest.
pub(crate) async fn read_media(
    source: &dyn PackageSource,
    package: &Package,
) -> Result<Media, MoveInError> {
    let mut media = BTreeMap::new();
    for (sha256, (media_ref, size)) in media_of(&package.entries) {
        let id = &package.header.package_id;
        let bytes = read_whole(source, id, Some(media_ref), (size, sha256)).await?;
        media.insert(sha256.to_owned(), bytes);
    }
    Ok(media)
}
