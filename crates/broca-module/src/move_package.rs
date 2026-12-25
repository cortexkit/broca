//! The package in which a frozen session's messages in use go to another runner: the contract's
//! `harness-move/v1` lines, made from the session and cut into pages.
//!
//! A package isn't stored. A frozen session can't change, so its bytes follow from the session,
//! the few values its receipt keeps (`HarnessPackage`) and this build. Whoever reads a page makes
//! the package again and compares its digest with the receipt's. That leaves no second copy of a
//! chat on disk, and nothing half written after a crash.
//!
//! [`build`] reads a few messages at a time and stops at the size limit, so a chat that is too
//! large is refused without ever being in memory as a whole.

use std::collections::HashMap;
use std::io::{self, Write};

use broca_core::compaction_v2::received::ReceivedView;
use broca_core::compaction_v2::views::cut_through;
use broca_neutral::package::to_package;
use broca_neutral::{ConvertError, Fetch};
use broca_protocol::BindIdentity;
use broca_session_loop::parts::Parts;
use broca_session_store::backend::SessionBackend;
use broca_session_store::codec::hex;
use broca_session_store::session::{self, NoPartRef, Session};
use cortexkit_role_llm_runner::harness_move::{
    Attachment, CodecError, Compaction, Decoder, Entry, Header, MediaTotals, Model, Part,
    ResultPart, Source, Through,
};
use cortexkit_role_llm_runner::sealed::{PartRef, SealedPart, SealedParts, SealedThrough};
use sha2::{Digest, Sha256};

use crate::chat_border::Served;
use crate::store_export::{Export, ExportError};
use crate::store_open::PART_STORE;

mod kept;
pub(crate) use kept::{Held, MadeFrom, Packages};

/// The harness whose chats this runner hands over, as coordinators call it.
pub const HARNESS: &str = "broca";

/// The most bytes of one package, and of all packages in memory together.
pub const MAX_BYTES: usize = 64 * 1024 * 1024;

/// The most bytes one page carries.
pub const PAGE_MAX: u64 = 1_048_576;

/// How many messages are read and turned into lines at a time.
const CHUNK: usize = 64;

/// What a package is made from besides the session.
#[derive(Debug, Clone)]
pub struct Order {
    pub package_id: String,
    /// This runner's module id.
    pub runner_module: String,
    /// The parts that hold the messages which stay behind, none if nothing is sealed yet. `None`
    /// for a package of the whole chat, which says nothing of parts.
    pub sealed: Option<Vec<SealedPart>>,
    pub created_at_ms: u64,
}

/// A file that the package names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PackageMedium {
    pub sha256: String,
    pub bytes: u64,
    /// The first message that shows it.
    pub ordinal: u64,
}

/// A package in memory.
#[derive(Debug)]
pub struct Package {
    /// The first line. It holds totals that are known only after the last message, so it stands
    /// apart from the lines after it.
    header: Vec<u8>,
    entries: Vec<u8>,
    pub sha256: String,
    /// How many messages it holds.
    pub count: u64,
    /// The newest message of the session.
    pub through_mid: String,
    /// By the names the package gives them.
    pub media: HashMap<String, PackageMedium>,
    pub media_bytes: u64,
}

/// Why a package wasn't made.
#[derive(Debug)]
pub enum BuildError {
    TooLarge,
    /// The session holds no message to go through.
    Empty,
    /// The chat's plan names a compaction provider without the preset it runs under.
    NoPreset,
    Export(ExportError),
    Convert(ConvertError),
    /// The contract's own reader refuses the lines.
    Refused(CodecError),
    /// Something of the session couldn't be read.
    Read(String),
}

impl From<ExportError> for BuildError {
    fn from(error: ExportError) -> Self {
        Self::Export(error)
    }
}

impl From<ConvertError> for BuildError {
    fn from(error: ConvertError) -> Self {
        Self::Convert(error)
    }
}

/// The parts of the chat that `session` runs, oldest first: those of earlier sessions and its own
/// sealed messages. Empty when nothing of the chat is sealed.
pub async fn sealed_parts<B: SessionBackend>(
    session: &Session<B>,
) -> Result<Vec<SealedPart>, NoPartRef> {
    let earlier = session.earlier().iter();
    let mut parts: Vec<_> = earlier
        .map(|earlier| part_ref(&earlier.store, &earlier.part))
        .collect();
    let own = session.sealed_part().await?;
    parts.extend(own.map(|own| part_ref(PART_STORE, &own)));
    Ok(parts)
}

/// The contract's name of a closed part. A freeze and the package both say it, and the runner that
/// takes the chat in compares the two.
pub(crate) fn part_ref(store: &str, part: &session::PartRef) -> SealedPart {
    let through = &part.through;
    SealedPart::new(
        PartRef::new(store, &part.locator, &part.incarnation),
        &part.position,
        part.first,
        part.tag_before,
        SealedThrough::new(through.ordinal, &through.mid, through.tag_checkpoint),
    )
}

/// What the header of a package with sealed parts says beside them.
struct Beside {
    /// The highest part number (`§N§`) the chat ever gave, also to messages that are gone.
    tag_floor: u64,
    compaction: Option<Compaction>,
}

/// Makes the package of the messages after the last of `order.sealed`, or of all messages.
/// `parts` holds the setup of the session's runs. `room` is told how many bytes the package holds,
/// whenever it has grown.
///
/// Reads what [`Export`] reads for the range, and the open log once more for the applied view.
pub async fn build<B: SessionBackend>(
    session: &Session<B>,
    parts: &dyn Parts,
    order: &Order,
    room: &(dyn Fn(usize) + Sync),
) -> Result<Package, BuildError> {
    let border = order.sealed.iter().flatten().last();
    let border = border.map(|part| &part.through);
    let after = border.map_or(0, |border| border.ordinal);
    let newest = Served::of(session).newest;
    let fetch: Fetch = std::sync::Arc::new(|_: &str| {
        Err(io::Error::other("no file is read while a package is made"))
    });
    let mut package = Package {
        header: Vec::new(),
        entries: Vec::new(),
        sha256: String::new(),
        count: 0,
        through_mid: border.map(|border| border.mid.clone()).unwrap_or_default(),
        media: HashMap::new(),
        media_bytes: 0,
    };
    let mut through = after;
    let mut export = Export::new(session, parts, after, newest, &fetch)?;
    while let Some(messages) = export.next(CHUNK).await? {
        for entry in to_package(&as_exported(messages))? {
            package.add(&entry)?;
            through = entry.source_entry;
            package.through_mid = entry.source_mid;
        }
        room(package.entries.len());
        // One session's package must not hold up the others that share this thread.
        tokio::task::yield_now().await;
    }
    if package.count == 0 && border.is_none() {
        return Err(BuildError::Empty);
    }
    package.entries.shrink_to_fit();
    // A package of the whole chat needs neither: its reader counts the numbers of all messages, and
    // the contract knows no list of moved messages without sealed parts.
    let beside = match order.sealed {
        Some(_) => Some(beside(session, parts, border).await?),
        None => None,
    };
    package.finish(source(session, order), through, order, beside)?;
    Ok(package)
}

/// Whether a package names the modules that changed a message (`changed_by`). A package's facts are
/// strict, so a runner that doesn't know the member refuses the whole chat. This version reads it;
/// writing it waits until every runner that a chat can move to does.
const EXPORTS_CHANGED_BY: bool = false;

fn as_exported(
    mut messages: Vec<broca_neutral::NeutralMessage>,
) -> Vec<broca_neutral::NeutralMessage> {
    if !EXPORTS_CHANGED_BY {
        for message in &mut messages {
            message.facts.remove("changed_by");
        }
    }
    messages
}

fn source<B: SessionBackend>(session: &Session<B>, order: &Order) -> Source {
    let triple = &session.head().triple;
    let run = session.operations.run.as_ref();
    let start = run.and_then(|run| run.start.as_ref());
    let start = start.or(session.operations.owner.first_start.as_ref());
    let model = start.map_or_else(
        || Model::new(String::new(), String::new()),
        |start| {
            let model = &start.model;
            Model::new(model.provider_module_id.clone(), model.model_id.clone())
        },
    );
    let source = Source::new(
        order.runner_module.clone(),
        HARNESS.into(),
        broca_wire::agent_data::session_ref(&triple.harness, &triple.project_root, &triple.session),
        model,
    );
    // The chat's compaction provider knows the session by its name only. A reader that knows
    // nothing of sealed parts may not know this member either, and would refuse the package.
    match order.sealed {
        Some(_) => source.with_session(&*triple.session),
        None => source,
    }
}

async fn beside<B: SessionBackend>(
    session: &Session<B>,
    parts: &dyn Parts,
    border: Option<&SealedThrough>,
) -> Result<Beside, BuildError> {
    let given =
        broca_session_loop::entries::lifetime_tag_high(&session.conversation, &session.operations)
            .map_err(BuildError::Read)?;
    let item = crate::store_entries::frozen_compaction(parts, session).map_err(BuildError::Read)?;
    let compaction = match item {
        None => None,
        Some((provider, preset, ..)) => {
            let compaction = Compaction::new(provider, preset.ok_or(BuildError::NoPreset)?);
            Some(match applied_view(session).await? {
                None => compaction,
                Some(view) => {
                    let view = serde_json::to_value(view);
                    compaction.with_view(view.map_err(|error| BuildError::Read(error.to_string()))?)
                }
            })
        }
    };
    Ok(Beside {
        tag_floor: given
            .max(session.tag_before())
            .max(border.map_or(0, |border| border.tag_checkpoint)),
        compaction,
    })
}

/// Whether the view that `session` applies cuts older messages away. Then a list of the chat's parts
/// has to end at a border: a provider can't read a cut in a chat that begins with its first
/// message. A cut within the chat's first call and its results leaves nothing to seal before it.
pub(crate) async fn view_cuts<B: SessionBackend>(session: &Session<B>) -> Result<bool, BuildError> {
    let view = applied_view(session).await?;
    Ok(view.is_some_and(|view| cut_through(view.view()).is_some()))
}

/// Reads the open log when a view applies.
async fn applied_view<B: SessionBackend>(
    session: &Session<B>,
) -> Result<Option<ReceivedView>, BuildError> {
    if session.operations.view_applied.is_none() {
        return Ok(None);
    }
    let triple = &session.head().triple;
    let key = BindIdentity::new(&triple.project_root, &triple.harness, &triple.session);
    let records = session.open_log_records().await;
    let records = records.map_err(|error| BuildError::Read(format!("{error:?}")))?;
    let state = broca_session_loop::compaction::restore(&records, &key, &session.operations)
        .map_err(BuildError::Read)?;
    Ok(state.applied_received().cloned())
}

impl Package {
    /// The package's length.
    pub fn length(&self) -> u64 {
        (self.header.len() + self.entries.len()) as u64
    }

    /// What it holds in memory, but for the names of its files.
    fn held(&self) -> usize {
        self.header.capacity() + self.entries.capacity()
    }

    fn add(&mut self, entry: &Entry) -> Result<(), BuildError> {
        for part in &entry.parts {
            self.name_media(entry.source_entry, part);
        }
        let mut line = Limited(&mut self.entries);
        serde_json::to_writer(&mut line, entry).map_err(|_| BuildError::TooLarge)?;
        line.write_all(b"\n").map_err(|_| BuildError::TooLarge)?;
        self.count += 1;
        Ok(())
    }

    fn name_media(&mut self, ordinal: u64, part: &Part) {
        let mut name = |reference: &str, sha256: &str, bytes: u64| {
            if !self.media.contains_key(reference) {
                self.media_bytes += bytes;
                let medium = PackageMedium {
                    sha256: sha256.to_owned(),
                    bytes,
                    ordinal,
                };
                self.media.insert(reference.to_owned(), medium);
            }
        };
        match part {
            Part::File(file) => name(&file.media_ref, &file.sha256, file.bytes),
            Part::Tool(tool) => {
                for attachment in tool.attachments.iter().flatten() {
                    if let Attachment::File(file) = attachment {
                        name(&file.media_ref, &file.sha256, file.bytes);
                    }
                }
                for item in tool.output_parts.iter().flatten() {
                    if let ResultPart::File(file) = item {
                        name(&file.media_ref, &file.sha256, file.bytes);
                    }
                }
            }
            _ => {}
        }
    }

    /// Writes the first line and takes the digest of all of them.
    fn finish(
        &mut self,
        source: Source,
        through: u64,
        order: &Order,
        beside: Option<Beside>,
    ) -> Result<(), BuildError> {
        let mut header = Header::new(
            order.package_id.clone(),
            source,
            Through::new(self.through_mid.clone(), through),
            self.count,
            MediaTotals::new(self.media.len() as u64, self.media_bytes),
            i64::try_from(order.created_at_ms).unwrap_or(i64::MAX),
        );
        if let Some(sealed) = &order.sealed {
            header = header.with_sealed(SealedParts::new(sealed.clone()));
        }
        if let Some(beside) = beside {
            header = header.with_tag_floor(beside.tag_floor);
            if let Some(compaction) = beside.compaction {
                header = header.with_compaction(compaction);
            }
        }
        let line = serde_json::to_vec(&header);
        let mut line = line.map_err(|error| BuildError::Read(error.to_string()))?;
        line.push(b'\n');
        self.header = line;
        if self.length() > MAX_BYTES as u64 {
            return Err(BuildError::TooLarge);
        }
        let mut digest = Sha256::new();
        digest.update(&self.header);
        digest.update(&self.entries);
        self.sha256 = hex(&digest.finalize());
        Ok(())
    }

    /// Reads the whole package with the contract's reader, as the runner that gets it will. An
    /// export does this once; the same bytes need it no second time.
    pub fn check(&self) -> Result<(), BuildError> {
        let lines = io::Read::chain(self.header.as_slice(), self.entries.as_slice());
        let read = Decoder::new(lines).and_then(Decoder::finish);
        read.map_err(BuildError::Refused)
    }

    /// At most `limit` bytes from `offset`, and where the next page starts, or `None` for an
    /// offset past the end.
    pub fn page(&self, offset: u64, limit: u64) -> Option<(Vec<u8>, Option<u64>)> {
        let (from, to, next) = cut(self.length(), offset, limit)?;
        let (header, entries) = (&self.header, &self.entries);
        let split = header.len();
        let mut bytes = Vec::with_capacity(to - from);
        bytes.extend_from_slice(&header[from.min(split)..to.min(split)]);
        bytes.extend_from_slice(&entries[from.max(split) - split..to.max(split) - split]);
        Some((bytes, next))
    }
}

/// Where a page of something `len` bytes long begins and ends, and where the next one begins.
/// `None` for an offset past the end.
pub fn cut(len: u64, offset: u64, limit: u64) -> Option<(usize, usize, Option<u64>)> {
    if offset > len {
        return None;
    }
    let end = offset.saturating_add(limit.min(PAGE_MAX)).min(len);
    Some((
        usize::try_from(offset).ok()?,
        usize::try_from(end).ok()?,
        (end < len).then_some(end),
    ))
}

/// Lines that stop growing at the package's size limit.
struct Limited<'a>(&'a mut Vec<u8>);

impl Write for Limited<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.0.len() + bytes.len() > MAX_BYTES {
            return Err(io::Error::other("the package is too large"));
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
pub(crate) mod tests;
