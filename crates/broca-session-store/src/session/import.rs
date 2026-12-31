//! Appending an import's seeded history: the history of a session another runner hosted, written
//! as the first records of a new session.
//!
//! An import may hold more records than one log batch can (its frame header counts them in 16
//! bits, [`MAX_BATCH_RECORDS`]), so it is appended in as many batches as it needs. A crash between
//! them would leave part of it, so an import is never appended to a session anything reads: it
//! is written into a replacement of the empty session ([`Session::stage_replacement`]) in a
//! private place, which is published whole over the empty session once every batch is durable.
//! Until then the live session stays empty, so a crash at any point leaves no part of the import.
//!
//! What the batches name is stored first, each as a session object under the open log, made
//! durable before the first batch, as a tool result's media is:
//! - the bytes of every medium the imported messages carry;
//! - the id map: each imported message's source id with its ordinal, which the first batch's
//!   seeded run start names. A message id broca mints names where its message is
//!   (`find_message`), and an imported id doesn't, so reads resolve an imported id through the map;
//! - the receipt: what the import answered, so a retry is answered the same after the source
//!   it read is gone.
//!
//! An archive (a session from [`Session::create_at_ordinal`]) takes every import this way too,
//! not only its first, and its seal ([`Session::seal_import_end`]): the archive is written in a
//! private place nothing else reads until it is whole. An import that stopped between batches
//! can't be continued, taken back or sealed, and reads don't hide the rows it wrote, so its
//! private copy is thrown away. In return an archive checks each import whole before it stores
//! any of it (see `archive`), and appends only what it checked. Each import's id map names every
//! id so far; the next seal lets go of those a later import replaced, and they are deleted with
//! the log it replaces, after the grace period.

use std::collections::BTreeSet;
use std::sync::Arc;

use broca_protocol::json::Json;
use broca_records::floor::SEALED_IMPORT_FEATURE;

use super::media::MediaError;
use super::{AppendSource, Appended, Session, SessionError};
use crate::backend::{SessionAddr, SessionBackend, Version};
use crate::codec::{hex, Message as _};
use crate::fold::conversation::Conversation;
use crate::head::{self, EarlierParts, Head, PendingDeletion, Residence, SessionBeginning};
use crate::keys::{random_id, DeploymentKey};
use crate::record::{
    ImportReceipt, ImportedId, ImportedIdMap, ImportedIds, Placement, Record, SealedMove,
};

mod archive;
pub(super) mod calls;
pub(super) mod numbers;

/// The most records one log batch holds: a frame's header counts its batch's records in 16 bits.
pub const MAX_BATCH_RECORDS: usize = u16::MAX as usize;

/// The bytes of one medium of a message in a batch about to be appended: an input message's, or
/// one of the messages a queued send or a steer carries.
#[derive(Debug, Clone)]
pub struct NewInputMedia {
    /// The record's position in the batch.
    pub record: usize,
    /// The message's position in the record's messages: 0 for an `Input`, which holds one.
    pub message: u32,
    /// The message's content block holding the medium.
    pub block: u32,
    /// For a medium inside a tool result block: its position in the result's parts.
    pub part: Option<u32>,
    pub bytes: Vec<u8>,
}

/// Whether `mid` has the form of an id broca mints or converts (`g<generation>.<seq>`,
/// `m<position>`), which `find_message` resolves by where it points. An imported id of that form
/// could meet one broca mints later, so an import refuses it.
pub fn is_broca_id_form(mid: &str) -> bool {
    if let Some(rest) = mid.strip_prefix('g') {
        return rest
            .split_once('.')
            .is_some_and(|(_, seq)| super::read::canonical_u64(seq).is_some());
    }
    if let Some(rest) = mid.strip_prefix('m') {
        let digits = rest.split_once('.').map_or(rest, |(_, digits)| digits);
        return super::read::canonical_u64(digits).is_some();
    }
    false
}

/// A session's loaded id map, kept once read: it never changes after the import wrote it.
pub(crate) type IdMapCache = std::sync::Mutex<Option<Arc<ImportedIdMap>>>;

/// The name of the id map object `ids` points at.
pub(crate) fn id_map_name(ids: &ImportedIds) -> String {
    format!(
        "{}/a/{}.{}-imported-ids",
        hex(&ids.log.0),
        &hex(&ids.generation.0)[..16],
        ids.seq,
    )
}

/// The id maps of an archive that a later import replaced: those named by the state its open log
/// started from (`before`) and by the imports in the log's `records`, but for `current`, the
/// session's only map now. Once a seal takes the records out of the open log, no check compares
/// one map with the next again, so nothing reads these any more.
pub(super) fn replaced_id_maps<'a>(
    before: Option<&'a ImportedIds>,
    records: &'a [(u64, Record)],
    current: Option<&'a ImportedIds>,
) -> impl Iterator<Item = String> + 'a {
    let imports = records.iter().filter_map(|(_, record)| match record {
        Record::RunStart(start) => start.imported_ids.as_ref(),
        _ => None,
    });
    before
        .into_iter()
        .chain(imports)
        .filter(move |ids| Some(*ids) != current)
        .map(id_map_name)
}

/// The name of the receipt object beside the id map `ids` points at.
pub(crate) fn receipt_name(ids: &ImportedIds) -> String {
    format!(
        "{}/a/{}.{}-import-receipt",
        hex(&ids.log.0),
        &hex(&ids.generation.0)[..16],
        ids.seq,
    )
}

/// A page decrypts only the chunks it crosses, rather than the whole imported list.
pub(crate) const MOVE_LIST_CHUNK_BYTES: usize = 1_048_576;

pub(crate) fn move_list_name(ids: &ImportedIds, chunk: u64) -> String {
    format!("{}-move-list-{chunk}", receipt_name(ids))
}

/// The media of an import's messages: those it brings, and those nobody has any more.
#[derive(Debug, Default)]
pub struct ImportMedia {
    pub brought: Vec<NewInputMedia>,
    /// The SHA-256, in hex, of each medium whose bytes are gone for good, for example because
    /// somebody deleted the harness's own file. Its message keeps the reference, and a read says
    /// that there are no bytes. Leaving one out here refuses the import, so that a caller that
    /// only forgot the bytes finds out.
    pub lost: BTreeSet<String>,
}

impl From<Vec<NewInputMedia>> for ImportMedia {
    fn from(brought: Vec<NewInputMedia>) -> Self {
        Self {
            brought,
            lost: BTreeSet::new(),
        }
    }
}

/// An import ready to append (see [`Session::prepare_import`]).
pub struct PreparedImport {
    /// The seq the import's first record takes.
    pub first: u64,
    /// The import's records as they are appended.
    pub records: Vec<Record>,
    map: Arc<ImportedIdMap>,
    /// In an archive, the same records as they were checked. The session that checked them
    /// holds them too (see [`Checked`]), and appends no others.
    checked: Option<Arc<[Record]>>,
}

/// The import an archive checked last, and how much of it is appended.
pub(super) struct Checked {
    records: Arc<[Record]>,
    /// The seq its first record takes.
    first: u64,
    written: usize,
}

/// Why an archive refuses an import, or a batch of one. Nothing was written.
fn check_import_media_locations(
    records: &[Record],
    media: &[NewInputMedia],
) -> Result<(), SessionError> {
    if let Some(new) = media
        .iter()
        .find(|new| !matches!(records.get(new.record), Some(Record::Input(_))))
    {
        return Err(SessionError::Media(MediaError::NotMedia {
            record: new.record,
            part: new.block as usize,
        }));
    }
    Ok(())
}

fn refused(reason: impl std::fmt::Display) -> SessionError {
    SessionError::Fold(format!(
        "the import can't be added to this archive: {reason}"
    ))
}

/// Whether `move_list` is the sealed move list `receipt` describes, or both have none.
fn move_list_matches(receipt: &ImportReceipt, move_list: Option<&[u8]>) -> bool {
    match (&receipt.sealed_move, move_list) {
        (None, None) => true,
        (Some(meta), Some(bytes)) => meta.bytes == bytes.len() as u64 && !bytes.is_empty(),
        _ => false,
    }
}

impl<B: SessionBackend> Session<B> {
    /// Reads the authenticated staged head for publication, returning its exact bytes, its
    /// version and whether it names selected turns. For a selected-turn head, also validate the
    /// staged view under that same head before any of the staged data is installed.
    pub async fn read_staged_import_head(
        backend: B,
        addr: SessionAddr,
        deployment: &DeploymentKey,
    ) -> Result<(Vec<u8>, Version, bool), SessionError> {
        let (stored, version) = backend
            .read_head(&addr)
            .await?
            .ok_or(SessionError::Missing)?;
        let (head, key) = head::open(&stored, deployment).map_err(SessionError::Head)?;
        let selected = head.names(broca_records::floor::SELECTED_TURN_FEATURE);
        if selected {
            if !matches!(head.residence, Residence::Local(())) {
                return Err(refused("the staged session isn't held here"));
            }
            Box::pin(Self::read_under(
                backend,
                addr,
                (head, key, version),
                None,
                false,
            ))
            .await?;
        }
        Ok((stored, version, selected))
    }

    /// The name of the id map object `ids` points at.
    fn id_map_name(&self, ids: &ImportedIds) -> String {
        id_map_name(ids)
    }

    /// The name of the receipt object beside the id map `ids` points at.
    fn receipt_name(&self, ids: &ImportedIds) -> String {
        receipt_name(ids)
    }

    /// Appends an import's seeded history, each batch synced, after storing what it names (see
    /// [`Session::prepare_import`]). It takes as many batches as it needs, each of at most
    /// [`MAX_BATCH_RECORDS`] records, so a crash may leave only some of them: an import is
    /// appended to a replacement in staging (see [`Session::stage_replacement`]), never to a
    /// session anything reads. Returns the seq of the first record and the records as appended.
    pub async fn append_import(
        &mut self,
        records: &[Record],
        media: impl Into<ImportMedia>,
        ids: Vec<(String, u64)>,
        receipt: &ImportReceipt,
    ) -> Result<(u64, Vec<Record>), SessionError> {
        let generation = self.take_payer_generation_for(records);
        let prepared = self
            .prepare_import(records, media, ids, receipt, None)
            .await?;
        for batch in prepared.records.chunks(MAX_BATCH_RECORDS) {
            self.append_import_batch(&prepared, batch).await?;
        }
        self.payer_generation = generation;
        Ok((prepared.first, prepared.records))
    }

    /// Stores, synced, what an import's records name: each medium `media` lists, checked against
    /// the reference its message holds; the id map of `ids` (source id and ordinal); and the
    /// import's `receipt` and optional sealed move list. Appends nothing: the records come back with the first, the seeded run
    /// start, naming where the id map and receipt are, and each input naming its stored media,
    /// for [`Session::append_import_batch`] to append in order from the session's next seq.
    ///
    /// `ids` replaces the session's id map, so it names the messages of every import so far. For
    /// a session from [`Session::create_at_ordinal`] everything about the import is checked
    /// before anything is stored, its media and calls included, and an import that breaks a rule
    /// is refused (see `archive`). Such a session appends only the import it prepared last.
    ///
    /// It also has to come with the bytes of every medium its messages name. They may be left out
    /// only where another message of the same import brings them, or one still in the open log
    /// has them. For a medium that only a sealed message has, the caller brings the bytes again:
    /// nothing but the messages themselves says which media sealed history holds, and the store
    /// doesn't search a chat's whole history for an import. They are then stored again. A medium
    /// whose bytes are gone for good is named in [`ImportMedia::lost`].
    pub async fn prepare_import(
        &mut self,
        records: &[Record],
        media: impl Into<ImportMedia>,
        ids: Vec<(String, u64)>,
        receipt: &ImportReceipt,
        move_list: Option<&[u8]>,
    ) -> Result<PreparedImport, SessionError> {
        self.prepare(records, media.into(), ids, Some((receipt, move_list)))
            .await
    }

    /// [`Session::prepare_import`] for an import whose receipt says how the appended messages are
    /// served, and so can only be made from them: [`Session::store_import_receipt`] stores it
    /// once they are appended. The session names a receipt from its first batch on, so until then
    /// it is damaged for every reader. Only a replacement in staging may be in that state.
    pub async fn prepare_import_without_receipt(
        &mut self,
        records: &[Record],
        media: impl Into<ImportMedia>,
        ids: Vec<(String, u64)>,
    ) -> Result<PreparedImport, SessionError> {
        self.prepare(records, media.into(), ids, None).await
    }

    /// Stores, synced, the receipt of the import whose records were appended last, and the sealed
    /// move list it describes.
    pub async fn store_import_receipt(
        &self,
        receipt: &ImportReceipt,
        move_list: Option<&[u8]>,
    ) -> Result<(), SessionError> {
        if self.poisoned {
            return Err(SessionError::Poisoned);
        }
        let Some(pointer) = self.operations.imported_ids.clone() else {
            return Err(refused("no import was appended"));
        };
        if self.import_unfinished() {
            return Err(refused("its import isn't finished"));
        }
        self.put_receipt(&pointer, receipt, move_list).await?;
        self.backend
            .sync_objects(&self.addr, &self.log, self.version)
            .await?;
        Ok(())
    }

    async fn put_receipt(
        &self,
        pointer: &ImportedIds,
        receipt: &ImportReceipt,
        move_list: Option<&[u8]>,
    ) -> Result<(), SessionError> {
        if !move_list_matches(receipt, move_list) {
            return Err(SessionError::Fold(
                "the sealed move list does not match the import receipt".into(),
            ));
        }
        for (index, chunk) in move_list
            .unwrap_or_default()
            .chunks(MOVE_LIST_CHUNK_BYTES)
            .enumerate()
        {
            self.put_import_object(&move_list_name(pointer, index as u64), chunk)
                .await?;
        }
        self.put_import_object(&self.receipt_name(pointer), &receipt.encode())
            .await
    }

    async fn prepare(
        &mut self,
        records: &[Record],
        media: ImportMedia,
        ids: Vec<(String, u64)>,
        receipt: Option<(&ImportReceipt, Option<&[u8]>)>,
    ) -> Result<PreparedImport, SessionError> {
        let ImportMedia {
            brought: media,
            lost,
        } = media;
        if self.poisoned {
            return Err(SessionError::Poisoned);
        }
        super::store_features::reject_imported_step_spend_questions(records)?;
        let (private, prepaid_refusal) = self.check_private_preparation(records, false, 0).await?;
        if private {
            super::media::check_input_media(records, &media)?;
            check_import_media_locations(records, &media)?;
        }
        super::store_features::reject_spend_resume_marks(
            records,
            "an import cannot supply a spending-resume mark",
        )?;
        let first = self.next_seq();
        let mut records = records.to_vec();
        let pointer = ImportedIds {
            log: self.log,
            generation: self.head.generation,
            seq: first,
        };
        let mut ids: Vec<ImportedId> = ids
            .into_iter()
            .map(|(mid, ordinal)| ImportedId { mid, ordinal })
            .collect();
        let archive = self.head.start.is_some();
        if archive {
            if let Some(Record::RunStart(start)) = records.first_mut() {
                start.imported_ids = Some(pointer.clone());
            }
            if !self.head.takes_imported_displays() {
                super::store_features::reject_imported_displays(&records)?;
            }
            let mut second_version = false;
            for (at, display) in self.check_archive_import(&records, &ids).await? {
                second_version |= crate::imported_display::needs_second_version(&display);
                if let Record::EntryFacts(facts) = &mut records[at] {
                    Arc::make_mut(facts).imported_display = Some(Box::new(display));
                }
            }
            super::media::check_input_media(&records, &media)?;
            self.check_media_brought(&records, &media, &lost)?;
            if receipt.is_some_and(|(receipt, list)| !move_list_matches(receipt, list)) {
                return Err(refused("the sealed move list doesn't match its receipt"));
            }
            // This import's id map takes the name an import prepared before it and not appended
            // gave its own, so that one can't be appended any more, even if storing this fails.
            self.checked_import = None;
            // Before the first byte of the import, its media included.
            if second_version {
                self.require_import_features(true).await?;
            }
        }
        // An import's media are its messages' only; the objects are synced with the id map's
        // and receipt's below.
        check_import_media_locations(&records, &media)?;
        if !archive {
            super::store_features::reject_imported_displays(&records)?;
            // Legacy imports accept ledger records outside the archive's checked group shape.
            // Check the whole import before it stores objects or publishes any of its chunks.
            self.check_billing_bindings(&records)?;
        }
        self.fence_prepaid_refusal_records(prepaid_refusal).await?;
        self.store_input_media(
            &mut records,
            first,
            media,
            &std::collections::HashMap::new(),
        )
        .await?;
        if archive {
            self.point_at_stored_media(&mut records);
        }
        let Some(Record::RunStart(start)) = records.first_mut() else {
            return Err(SessionError::Fold(
                "an import's batch starts with its seeded run start".into(),
            ));
        };
        ids.sort_by(|a, b| a.mid.cmp(&b.mid));
        if ids.windows(2).any(|pair| pair[0].mid == pair[1].mid) {
            return Err(SessionError::Fold("an imported message id repeats".into()));
        }
        let map = ImportedIdMap { ids };
        if let Some((receipt, move_list)) = receipt {
            self.put_receipt(&pointer, receipt, move_list).await?;
        }
        self.put_import_object(&self.id_map_name(&pointer), &map.encode())
            .await?;
        start.imported_ids = Some(pointer);
        self.backend
            .sync_objects(&self.addr, &self.log, self.version)
            .await?;
        let checked: Option<Arc<[Record]>> = archive.then(|| records.as_slice().into());
        self.checked_import = checked.clone().map(|records| Checked {
            records,
            first,
            written: 0,
        });
        Ok(PreparedImport {
            first,
            records,
            map: Arc::new(map),
            checked,
        })
    }

    /// Checks an import into an archive session, whose run start already names its id map,
    /// before anything of it is stored (see `archive`). Returns the display facts to store, each
    /// with the position of the record that carries them.
    async fn check_archive_import(
        &self,
        records: &[Record],
        ids: &[ImportedId],
    ) -> Result<Vec<(usize, Json)>, SessionError> {
        if self.operations.open_change.is_some() {
            return Err(SessionError::ChangeOpen);
        }
        // The open turn's assistant message holds the next ordinal but isn't placed yet.
        if self.conversation.open_tool_turn().is_some() {
            return Err(refused("a tool turn is open"));
        }
        let run = self.operations.run.as_ref();
        if run.is_some_and(|run| run.finished.is_none()) {
            return Err(refused("an earlier run isn't finished"));
        }
        if !matches!(records.first(), Some(Record::RunStart(start)) if start.seeded == Some(true)) {
            return Err(refused("it doesn't start with its seeded run start"));
        }
        let previous = self.imported_map().await?;
        let marks = self.placed_high_marks()?;
        let numbered = (self.next_seq()..).zip(records);
        let kind = if self.goes_on {
            archive::Kind::GoesOn
        } else {
            archive::Kind::Archive
        };
        let mut groups =
            archive::groups(kind, self.conversation.placed, marks, numbered).map_err(refused)?;
        let ([group], Some(Record::RunEnd(_))) = (groups.as_mut_slice(), records.last()) else {
            return Err(refused("it isn't one imported group"));
        };
        let first_ordinal = self.head.first_ordinal();
        let minting = self.goes_on.then(|| self.message_id_prefix());
        archive::check_ids(
            first_ordinal,
            previous.as_deref(),
            group,
            ids,
            minting.as_deref(),
        )
        .map_err(refused)?;
        Ok(std::mem::take(&mut group.displays))
    }

    /// Refuses an import into an archive that names a medium without bringing its bytes, unless
    /// another of its messages brings them, the open log names them, or `lost` says they are gone.
    fn check_media_brought(
        &self,
        records: &[Record],
        media: &[NewInputMedia],
        lost: &BTreeSet<String>,
    ) -> Result<(), SessionError> {
        let ordinal = |at: usize| {
            let rows = records[..=at].iter();
            let rows = rows.filter(|record| matches!(record, Record::Input(_)));
            self.conversation.placed + rows.count() as u64
        };
        let located =
            |record: &Record| matches!(record, Record::Input(input) if !input.media.is_empty());
        if let Some(at) = records.iter().position(located) {
            return Err(refused(format!(
                "message {} says itself where its media are stored",
                ordinal(at)
            )));
        }
        match self.medium_without_bytes(records, media, lost)? {
            Some((at, digest)) => Err(refused(format!(
                "message {} names the medium {digest} without its bytes",
                ordinal(at)
            ))),
            None => Ok(()),
        }
    }

    /// Checks an archive's open log again by the rules its imports were checked by, with the
    /// id maps they stored: `records` after a checkpoint with the conversation `before`, which
    /// named the id map `ids`. Returns the last imported group's run and last ordinal, or the
    /// error `refused` makes of what is wrong.
    pub(super) async fn check_archive_log(
        &self,
        before: &Conversation,
        ids: Option<&ImportedIds>,
        records: &[(u64, Record)],
        refused: impl Fn(String) -> SessionError,
    ) -> Result<(String, u64), SessionError> {
        let numbered = records.iter().map(|(seq, record)| (*seq, record));
        let marks = super::read::kept_marks(before)?;
        let groups = archive::groups(archive::Kind::Archive, before.placed, marks, numbered)
            .map_err(&refused)?;
        let Some(last) = groups.last() else {
            return Err(refused("the open log holds no imported group".into()));
        };
        let mut previous = match ids {
            Some(ids) => Some(self.read_id_map(ids).await?),
            None => None,
        };
        for group in &groups {
            let map = self.read_id_map(group.ids).await?;
            let first_ordinal = self.head.first_ordinal();
            archive::check_ids(first_ordinal, previous.as_ref(), group, &map.ids, None)
                .map_err(&refused)?;
            previous = Some(map);
        }
        let through = last
            .last()
            .expect("an archive takes no group without a row");
        Ok((last.run_id.to_owned(), through))
    }

    /// Whether the session holds the start of an import but not its end. In an archive nothing
    /// but the rest of that import may follow.
    pub(super) fn import_unfinished(&self) -> bool {
        let run = self.operations.run.as_ref();
        run.is_some_and(|run| run.seeded && run.finished.is_none())
    }

    /// Refuses records an archive takes only from [`Session::append_import_batch`], before
    /// anything of them is written.
    pub(super) fn check_archive_append(&self, records: &[Record]) -> Result<(), SessionError> {
        if self.head.start.is_none() {
            return Ok(());
        }
        let imported = |record: &Record| match record {
            Record::Input(input) => input.placement == Placement::Imported,
            Record::RunStart(start) => start.seeded == Some(true),
            _ => false,
        };
        // Opening the writer again and undoing a change say nothing about the import.
        let writer =
            |record: &Record| matches!(record, Record::WriterOpened(_) | Record::ChangeAborted(_));
        let refused = |reason: &str| {
            SessionError::Fold(format!(
                "the records can't be added to this archive: {reason}"
            ))
        };
        if records.iter().any(imported) {
            return Err(refused("only a prepared import appends imported records"));
        }
        if self.import_unfinished() && !records.iter().all(writer) {
            return Err(refused("an import isn't finished"));
        }
        Ok(())
    }

    async fn put_import_object(&self, name: &str, body: &[u8]) -> Result<(), SessionError> {
        let sealed = self.key.frame_key().seal_unit(name.as_bytes(), body);
        self.backend
            .put_object(&self.addr, name, &sealed, self.version)
            .await?;
        Ok(())
    }

    /// Appends `batch`, synced: the next records of `prepared` (`prepared.records` in order, at
    /// most [`MAX_BATCH_RECORDS`] at a time). Returns the seq of its first record. An archive
    /// refuses, with nothing written, any other batch, a change to a prepared record, and an
    /// import it didn't prepare itself since it was opened.
    pub async fn append_import_batch(
        &mut self,
        prepared: &PreparedImport,
        batch: &[Record],
    ) -> Result<u64, SessionError> {
        // Legacy imports do not compare the supplied batch with the records they prepared.
        super::store_features::reject_imported_step_spend_questions(batch)?;
        super::store_features::reject_spend_resume_marks(
            batch,
            "an import cannot supply a spending-resume mark",
        )?;
        let generation = self.take_payer_generation_for(batch);
        let at = if self.head.start.is_some() {
            self.append_checked_batch(prepared, batch).await?
        } else {
            self.append(batch, true).await?
        };
        *self.imported.lock().expect("id map cache") = Some(Arc::clone(&prepared.map));
        self.payer_generation = generation;
        Ok(at)
    }

    /// [`Session::append_import_batch`] in an archive.
    async fn append_checked_batch(
        &mut self,
        prepared: &PreparedImport,
        batch: &[Record],
    ) -> Result<u64, SessionError> {
        if self.poisoned {
            return Err(SessionError::Poisoned);
        }
        let Some(import) = self.checked_import.as_ref().filter(|import| {
            prepared
                .checked
                .as_ref()
                .is_some_and(|checked| Arc::ptr_eq(checked, &import.records))
        }) else {
            return Err(refused("this session didn't prepare it last"));
        };
        let from = import.written;
        let to = from + batch.len();
        if batch.is_empty()
            || self.next_seq() != import.first + from as u64
            || import.records.get(from..to) != Some(batch)
        {
            return Err(refused("the batch isn't its next records"));
        }
        let records = Arc::clone(&import.records);
        let at = self
            .append_from(AppendSource::Import, &records[from..to], true)
            .await?;
        if let Some(import) = self.checked_import.as_mut() {
            import.written = to;
        }
        Ok(at)
    }

    /// The version of the head this writer last committed.
    pub fn head_version(&self) -> Version {
        self.version
    }

    /// A replacement for this session, created in `staging`, a private backend nothing else
    /// reads, for an import to be written into before it is published over this session (see
    /// the module doc). It is this session as identified and keyed (session id, bind triple,
    /// incarnation, data key, mode and conversation layout) with an empty log of its own; its
    /// head lists this session's open log, which the replacement no longer names, for deletion
    /// from `now_ms` on, after the usual grace period. Only a session that never sealed or
    /// changed its log is replaced: everything else it stores would be left unnamed.
    ///
    /// `beginning` is where the replacement starts in its chat, and the parts holding the messages
    /// before it: an import that continues a chat publishes both together with its rows. `None`
    /// keeps what this session's head says. A session that already says where it starts keeps it,
    /// so another `beginning` is refused, as is one that can't be true, with nothing written.
    pub async fn stage_replacement<S: SessionBackend>(
        &self,
        staging: S,
        now_ms: u64,
        beginning: Option<SessionBeginning>,
    ) -> Result<Session<S>, SessionError> {
        let head = &self.head;
        if head.last_change.is_some()
            || head.transcript_dir.is_some()
            || head.ledger_dir.is_some()
            || head.id_index.is_some()
            || !head.pending.is_empty()
        {
            return Err(SessionError::Fold(
                "only a session that never changed its log is replaced".into(),
            ));
        }
        let (start, earlier) = match beginning {
            None => (head.start, head.earlier.clone()),
            Some(SessionBeginning { start, earlier }) => {
                let parts = (!earlier.is_empty()).then_some(EarlierParts { parts: earlier });
                (Some(start), parts)
            }
        };
        if head.start.is_some() && (head.start, &head.earlier) != (start, &earlier) {
            return Err(SessionError::Fold(
                "the session already starts somewhere else in its chat".into(),
            ));
        }
        let mut features = head.features.clone();
        if start.is_some() && !features.iter().any(|name| name == SEALED_IMPORT_FEATURE) {
            features.push(SEALED_IMPORT_FEATURE.to_owned());
        }
        let log = random_id();
        let replacement = Head {
            format: head.format,
            session_id: head.session_id,
            triple: head.triple.clone(),
            incarnation: head.incarnation,
            history_version: self.operations.history_version,
            residence: Residence::Creating(log),
            features,
            keys: head.keys.clone(),
            generation: random_id(),
            next_seq: 1,
            open_log: None,
            last_change: None,
            transcript_dir: None,
            ledger_dir: None,
            pending: vec![PendingDeletion {
                change: random_id(),
                unreferenced_at_ms: now_ms,
                logs: vec![self.log],
                objects: Vec::new(),
                retired_index: None,
                abandoned: None,
            }],
            id_index: None,
            cold_since_ms: None,
            appends_in_conversation: head.appends_in_conversation,
            cipher: head.cipher,
            start,
            earlier,
            billing_uncertain: head.billing_uncertain,
            history_identity: head.history_identity,
        };
        let mut staged =
            Session::create_from_head(staging, self.addr.clone(), replacement, &self.key, log)
                .await?;
        if let Some(binding) = self.operations.owner.billing_binding() {
            staged.append(&binding.replacement_records(), true).await?;
        }
        // Its chat goes on here. An archive is written where it stays, never as a replacement.
        staged.goes_on = true;
        Ok(staged)
    }

    /// Takes `reloaded`, this session loaded again after its head moved to a history written
    /// elsewhere (an import's replacement published over it), in this writer's place. What the
    /// load can't know carries over: the observer of this writer's appends with the place where it
    /// leaves what they wait for, and the retired-tag floor (the tag floor the address's expiry
    /// markers carry across a deletion, which the opener raised on this writer). The observer is
    /// told the history was replaced, since none of the new history's records were appended through
    /// it.
    pub fn replace_with(&mut self, reloaded: Session<B>) {
        drop(self.payer_generation.take());
        let observer = self.observer.take();
        let waits = std::mem::take(&mut self.append_waits);
        let floor = self.retired_tag_floor;
        *self = reloaded;
        self.observer = observer;
        self.append_waits = waits;
        self.raise_retired_tag_floor(floor);
        self.observed(Appended::Replaced);
    }

    /// The receipt the session's import kept, or `None` for a session that imported nothing. A
    /// receipt the session names but can't read is damage.
    pub async fn import_receipt(&self) -> Result<Option<ImportReceipt>, SessionError> {
        let Some(pointer) = self.operations.imported_ids.clone() else {
            return Ok(None);
        };
        let name = self.receipt_name(&pointer);
        let bytes = self.read_import_object(&name).await?;
        ImportReceipt::decode(&bytes)
            .map(Some)
            .map_err(|error| SessionError::ImportedIdsDamaged(format!("{name}: {error}")))
    }

    /// Reads the half-open byte range of the sealed list described by this session's receipt.
    pub async fn import_move_bytes(
        &self,
        list: &SealedMove,
        mut offset: u64,
        end: u64,
    ) -> Result<Vec<u8>, SessionError> {
        let chunk_size = MOVE_LIST_CHUNK_BYTES as u64;
        let Some(ids) = self.operations.imported_ids.as_ref() else {
            return Err(SessionError::ImportedIdsDamaged(
                "no import for the sealed move list".into(),
            ));
        };
        if end > list.bytes || offset > end || end - offset > chunk_size {
            return Err(SessionError::Fold(
                "invalid sealed move list byte range".into(),
            ));
        }
        let mut bytes = Vec::with_capacity((end - offset) as usize);
        while offset < end {
            let index = offset / chunk_size;
            let chunk_start = index * chunk_size;
            let name = move_list_name(ids, index);
            let chunk = self.read_import_object(&name).await?;
            if chunk.len() as u64 != (list.bytes - chunk_start).min(chunk_size) {
                return Err(SessionError::ImportedIdsDamaged(format!(
                    "{name}: incorrect length"
                )));
            }
            let through = end.min(chunk_start.saturating_add(chunk_size));
            bytes.extend_from_slice(
                &chunk[(offset - chunk_start) as usize..(through - chunk_start) as usize],
            );
            offset = through;
        }
        Ok(bytes)
    }

    /// The decrypted bytes of an import's object `name`; missing or unopenable is damage.
    async fn read_import_object(&self, name: &str) -> Result<Vec<u8>, SessionError> {
        let damaged = |reason: &str| SessionError::ImportedIdsDamaged(format!("{name}: {reason}"));
        let sealed = self
            .backend
            .get_object(&self.addr, name)
            .await?
            .ok_or_else(|| damaged("missing"))?;
        self.key
            .frame_key()
            .open_unit(name.as_bytes(), &sealed)
            .ok_or_else(|| damaged("doesn't open under the session key"))
    }

    /// The ordinal the import's id map gives an imported message's source id, or `None` when
    /// the session imported nothing or no imported message had that id. A map the session names
    /// but can't read is damage.
    pub(super) async fn imported_ordinal(&self, mid: &str) -> Result<Option<u64>, SessionError> {
        Ok(self.imported_map().await?.and_then(|map| {
            map.ids
                .binary_search_by(|id| id.mid.as_str().cmp(mid))
                .ok()
                .map(|at| map.ids[at].ordinal)
        }))
    }

    /// The id map the session's newest import stored, read once and then kept, or `None` for a
    /// session that imported nothing. A map the session names but can't read is damage.
    async fn imported_map(&self) -> Result<Option<Arc<ImportedIdMap>>, SessionError> {
        let Some(pointer) = self.operations.imported_ids.clone() else {
            return Ok(None);
        };
        let cached = self.imported.lock().expect("id map cache").clone();
        if cached.is_some() {
            return Ok(cached);
        }
        self.storage_read()?;
        let map = Arc::new(self.read_id_map(&pointer).await?);
        *self.imported.lock().expect("id map cache") = Some(map.clone());
        Ok(Some(map))
    }

    /// The id map `ids` points at, read from its object.
    async fn read_id_map(&self, ids: &ImportedIds) -> Result<ImportedIdMap, SessionError> {
        let name = self.id_map_name(ids);
        let damaged = |reason: &str| SessionError::ImportedIdsDamaged(format!("{name}: {reason}"));
        let bytes = self.read_import_object(&name).await?;
        let map = ImportedIdMap::decode(&bytes)
            .map_err(|error| damaged(&format!("doesn't decode: {error}")))?;
        if map.ids.windows(2).any(|pair| pair[0].mid >= pair[1].mid) {
            return Err(damaged("not sorted by id"));
        }
        Ok(map)
    }

    /// The entry no view of a moved-in session may cut before.
    ///
    /// On a session that continues a chat, that is the last message of the earlier parts
    /// ([`Session::border`]), which the head names, wherever the first view cuts. On any other
    /// session an import moved in, it is the entry the move's first view cuts through
    /// (`Operations::move_cut`; the compaction contract's MV7). `None` on a session nothing was
    /// moved into, and when the session no longer holds that entry.
    pub async fn moved_through(&self) -> Result<Option<MovedThrough>, SessionError> {
        if let Some(border) = self.border() {
            return Ok(Some(MovedThrough {
                mid: border.mid.clone(),
                ordinal: border.ordinal,
                tag_checkpoint: Some(border.tag_checkpoint),
            }));
        }
        let Some(mid) = self.operations.move_cut.clone() else {
            return Ok(None);
        };
        Ok(self.entry_by_mid(&mid).await?.map(|entry| MovedThrough {
            mid,
            ordinal: entry.ordinal,
            tag_checkpoint: None,
        }))
    }
}

/// The entry no view may cut before (see [`Session::moved_through`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MovedThrough {
    pub mid: String,
    pub ordinal: u64,
    /// The highest part number up to and including the entry, when it is the last message of the
    /// chat's earlier parts. `None` when the session holds the entry itself.
    pub tag_checkpoint: Option<u64>,
}

#[cfg(test)]
mod tests;
