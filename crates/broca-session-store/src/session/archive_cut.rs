//! Taking an archive back to an earlier import: the messages of the imports after it leave the
//! archive, and the next import gives their numbers to other messages.
//!
//! A chat's sealed messages can come back into use when a person undoes a turn. The runner then
//! writes that turn again and seals it later, as other messages at the same numbers. Building the
//! archive anew isn't possible once another part of the chat names it: that name holds the
//! archive's incarnation, which a new archive wouldn't have.
//!
//! The cut is a change like a revert (see `revert`), with the same steps and the same record of
//! what it dropped, but it starts no run and places nothing:
//!
//! - It falls only between two imports. An import is checked and appended whole, and a part of
//!   one couldn't be told from a whole one later.
//! - The messages it keeps are all sealed afterwards, and the new log holds only its checkpoint,
//!   as after [`Session::seal_import_end`]. When the cut falls in the open log, the messages
//!   before it are sealed by the same change.
//! - The newest import's id map stays the session's map, though it also names dropped messages.
//!   No lookup returns one: the entry at an id's number has to have that id. The next import has
//!   to repeat only the ids of the messages kept (see `import::archive::check_ids`).
//! - The part numbers of dropped messages may be given again by an import, which counts from the
//!   messages kept. A message broca places itself still counts on from the highest number the
//!   session ever gave, as after a revert.
//! - What only dropped messages named is deleted after the grace period: their segments, the
//!   directory pages that led there, and their media.

use std::collections::BTreeSet;

use crate::backend::SessionBackend;
use crate::checkpoint::Checkpoint;
use crate::codec::{hex, Id128, Message as _};
use crate::directory::{Pages, FANOUT};
use crate::fold::conversation::Conversation;
use crate::fold::operations::Operations;
use crate::head::Residence;
use crate::idindex::{self, OpenIds};
use crate::keys::random_id;
use crate::log::{ChainBase, LogEncoder};
use crate::placement::lifetime_tag_high;
use crate::record::{ChangeIntent, ChangeKind, Record, Stream, TranscriptReverted};

use super::media::{record_objects, OpenLogIndex};
use super::seal::{Carry, Created, OpenLogRead, Sealed};
use super::{log_bind, Appended, Session, SessionError};

/// Why [`Session::cut_import`] was refused. Nothing was written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CutRefusal {
    /// The session wasn't created by [`Session::create_at_ordinal`].
    NotAnArchive,
    /// The session's writer is leaving: a move holds it.
    NotHeldHere,
    /// An import has started and not ended.
    ImportUnfinished,
    /// The session holds a run of its own, whose work a cut would take away from it.
    NativeRun,
    /// Sends or other work wait to run or to be placed.
    WorkWaiting,
    /// The archive holds no message with the number to keep through.
    UnknownMessage,
    /// The message to keep through lies below the floor the caller gave.
    BelowFloor,
    /// The message to keep through isn't the last one of an import.
    NotImportEnd,
}

/// What a cut keeps and drops, read before it writes anything.
struct Plan {
    /// The seqs of the first record dropped, of the last one kept, and of the last one the
    /// branch held.
    from: u64,
    last_kept: u64,
    through: u64,
    /// The last message kept.
    keep_through: u64,
    /// The conversation after that message, without a window.
    conversation: Conversation,
    /// The open log's records of messages the cut keeps, which it seals.
    unsealed: Vec<(u64, Record)>,
    /// The media only dropped messages name.
    media: BTreeSet<String>,
}

fn refused<T>(refusal: CutRefusal) -> Result<T, SessionError> {
    Err(SessionError::CutRefused(refusal))
}

/// Where the message after `keep_through` was placed.
struct Split {
    from: u64,
    /// The conversation just before it, and the last transcript record before it.
    conversation: Conversation,
    last_kept: Option<u64>,
}

/// Folds the transcript records among `records` onto `conversation` until the one that places
/// the message after `keep_through`. `before` is the last transcript record before them.
fn split<'a>(
    mut conversation: Conversation,
    records: impl Iterator<Item = &'a (u64, Record)>,
    keep_through: u64,
    before: Option<u64>,
) -> Result<Option<Split>, SessionError> {
    let mut last_kept = before;
    for (seq, record) in records {
        if record.stream() != Stream::Transcript {
            continue;
        }
        let places = matches!(record, Record::Input(_) | Record::Assistant(_));
        if places && conversation.placed == keep_through {
            return Ok(Some(Split {
                from: *seq,
                conversation,
                last_kept,
            }));
        }
        conversation
            .apply(record)
            .map_err(|e| SessionError::Fold(format!("conversation: {e:?}")))?;
        last_kept = Some(*seq);
    }
    Ok(None)
}

impl<B: SessionBackend> Session<B> {
    /// Ends an archive after message `keep_through`, the last one of an import: every import
    /// after it leaves the archive, sealed or not. The next import continues from there and may
    /// use the dropped ids and part numbers for other messages. Afterwards every message kept is
    /// sealed, and the history version is one higher.
    ///
    /// A [`super::PartRef`] that ends at or before `keep_through` stays valid. One that names a
    /// dropped message is a mismatch from then on, whatever is imported there later.
    ///
    /// `floor` is the last message the caller can't let go of, because something outside the
    /// archive already relies on it, or 0. Only the caller knows it. Keeping every message does
    /// nothing and writes nothing; dropping every message isn't possible.
    ///
    /// Refuses with [`SessionError::CutRefused`], and nothing written, for each reason in
    /// [`CutRefusal`].
    pub async fn cut_import(
        &mut self,
        keep_through: u64,
        floor: u64,
        now_ms: u64,
    ) -> Result<(), SessionError> {
        // A cut holds the open log and several copies of folded state; keep that future off
        // callers' stacks.
        Box::pin(async move {
            let open = self.check_cut_import(keep_through, floor).await?;
            if keep_through == self.conversation.placed {
                return Ok(());
            }
            let plan = self.plan_cut(keep_through, &open).await?;
            let change = random_id();
            let intent = Record::ChangeIntent(ChangeIntent {
                change,
                kind: ChangeKind::Revert,
                cut: Some(plan.from),
            });
            let intent_seq = self.append(std::slice::from_ref(&intent), true).await?;
            let (mut records, _, checkpoint) = open;
            records.push((intent_seq, intent));
            let created = self
                .create_cut(change, intent_seq, plan, &records, &checkpoint, now_ms)
                .await;
            let created = match created.and_then(|created| self.check_enrollment_carried(created)) {
                Ok(created) => created,
                Err(error) => {
                    self.abort(change).await;
                    return Err(error);
                }
            };
            self.commit(change, intent_seq, created, now_ms).await?;
            // An import prepared before the cut counted the dropped messages.
            self.checked_import = None;
            self.observed(Appended::Replaced);
            Ok(())
        })
        .await
    }

    /// Refuses a session or a message no cut can start from. Returns the open log, which it
    /// had to read.
    async fn check_cut_import(
        &self,
        keep_through: u64,
        floor: u64,
    ) -> Result<OpenLogRead, SessionError> {
        if self.poisoned {
            return Err(SessionError::Poisoned);
        }
        if self.operations.open_change.is_some() {
            return Err(SessionError::ChangeOpen);
        }
        if self.head.start.is_none() {
            return refused(CutRefusal::NotAnArchive);
        }
        if !matches!(self.head.residence, Residence::Local(())) {
            return refused(CutRefusal::NotHeldHere);
        }
        if self.import_unfinished() {
            return refused(CutRefusal::ImportUnfinished);
        }
        if !(self.head.first_ordinal()..=self.conversation.placed).contains(&keep_through) {
            return refused(CutRefusal::UnknownMessage);
        }
        if keep_through < floor {
            return refused(CutRefusal::BelowFloor);
        }
        let open = self.read_imported_log().await?;
        if self.holds_native_run(&open.0).await? {
            return refused(CutRefusal::NativeRun);
        }
        if self.work_waits() {
            return refused(CutRefusal::WorkWaiting);
        }
        self.check_views_carried(&Carry::default())?;
        Ok(open)
    }

    /// Whether the session ever started a run that wasn't an import: it reads every ledger
    /// segment. The folded state only knows the latest run, and an import can follow a run.
    async fn holds_native_run(&self, open: &[(u64, Record)]) -> Result<bool, SessionError> {
        let native = |(_, record): &(u64, Record)| matches!(record, Record::RunStart(start) if start.seeded != Some(true));
        if self.operations.enrolled.is_some() || open.iter().any(native) {
            return Ok(true);
        }
        let key = self.key.frame_key();
        let pages = self.directory_pages(&key);
        let sealed = pages
            .entries_from(self.head.ledger_dir.as_ref(), 0)
            .await
            .map_err(SessionError::Directory)?;
        for entry in sealed {
            if self.segment_records(&entry).await?.1.iter().any(native) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn directory_pages<'a>(&'a self, key: &'a crate::frame::FrameKey) -> Pages<'a, B> {
        Pages {
            backend: &self.backend,
            addr: &self.addr,
            session: self.head.session_id,
            key,
            fanout: FANOUT,
        }
    }

    /// Finds where a cut after `keep_through`, a message before the last one, falls, and what it
    /// drops. It refuses a message that doesn't end an import.
    async fn plan_cut(
        &self,
        keep_through: u64,
        (records, _, checkpoint): &OpenLogRead,
    ) -> Result<Plan, SessionError> {
        let sealed_through = checkpoint.conversation.placed;
        let key = self.key.frame_key();
        let pages = self.directory_pages(&key);
        let root = self.head.transcript_dir.as_ref();
        let found = if keep_through >= sealed_through {
            split(
                checkpoint.conversation.clone(),
                records.iter(),
                keep_through,
                checkpoint.transcript_base,
            )?
        } else {
            let entry = pages
                .find_ordinal(root, keep_through + 1)
                .await
                .map_err(SessionError::Directory)?
                .ok_or_else(|| lost(keep_through + 1))?;
            // The segment before this one ends with the branch's last record before it.
            let before = pages
                .find_before(root, entry.first_seq)
                .await
                .map_err(SessionError::Directory)?
                .map(|before| before.last_seq);
            let (leading, sealed) = self.segment_records(&entry).await?;
            let leading = leading.ok_or_else(|| lost(keep_through + 1))?;
            split(leading, sealed.iter(), keep_through, before)?
        };
        let found = found.ok_or_else(|| lost(keep_through + 1))?;
        let last_kept = found.last_kept.ok_or_else(|| lost(keep_through))?;

        // An import's messages take seqs without a gap, while its end and the next one's start
        // are ledger records between them. A message no import brought can also stand between two:
        // the notice a recovery writes about lost records.
        let last = self.entries(keep_through, 1).await?;
        let imported = last.first().is_some_and(|entry| {
            let facts = entry.state.facts.as_ref();
            entry.ordinal == keep_through
                && facts.is_some_and(|facts| !facts.native && facts.run_id.is_none())
        });
        if !imported || found.from == last_kept + 1 {
            return refused(CutRefusal::NotImportEnd);
        }

        let of_transcript = |record: &Record| record.stream() == Stream::Transcript;
        let unsealed: Vec<(u64, Record)> = records
            .iter()
            .filter(|(seq, record)| *seq < found.from && of_transcript(record))
            .cloned()
            .collect();
        if !unsealed.is_empty() {
            // They leave the open log here, so they are checked as the seal of an archive checks
            // the rows it takes.
            self.check_archive_log(
                sealed_through,
                checkpoint.operational.imported_ids.as_ref(),
                records,
                |reason| SessionError::Fold(format!("the archive can't be cut: {reason}")),
            )
            .await?;
        }
        let mut media = BTreeSet::new();
        self.media_dropped(found.from, records, &mut media);
        for entry in pages
            .entries_from(root, found.from)
            .await
            .map_err(SessionError::Directory)?
        {
            let (_, sealed) = self.segment_records(&entry).await?;
            self.media_dropped(found.from, &sealed, &mut media);
        }
        let through = records
            .iter()
            .rev()
            .find(|(_, record)| of_transcript(record))
            .map(|(seq, _)| *seq)
            .or(root.map(|root| root.last_seq))
            .unwrap_or(found.from);
        let mut conversation = found.conversation;
        conversation
            .seal_window(keep_through + 1, None)
            .map_err(|error| SessionError::Fold(format!("conversation: {error:?}")))?;
        conversation.session = self.conversation.session;
        Ok(Plan {
            from: found.from,
            last_kept,
            through,
            keep_through,
            conversation,
            unsealed,
            media,
        })
    }

    /// Adds the media objects that the messages in `records` from seq `from` on stored. Imports
    /// into one log share the object of a medium they both carry. The first record to name it
    /// stored it, so an object from an earlier record is still named by a message kept.
    fn media_dropped(&self, from: u64, records: &[(u64, Record)], names: &mut BTreeSet<String>) {
        for (_, record) in records.iter().filter(|(seq, _)| *seq >= from) {
            for (sha256, object) in record_objects(record) {
                if object.seq >= from {
                    let (log, generation) = (&object.log, &object.generation);
                    names.insert(self.media_name_at(log, generation, object.seq, &sha256));
                }
            }
        }
    }

    async fn create_cut(
        &mut self,
        change: Id128,
        intent_seq: u64,
        plan: Plan,
        records: &[(u64, Record)],
        checkpoint: &Checkpoint,
        now_ms: u64,
    ) -> Result<Created, SessionError> {
        let name = hex(&change.0);
        let key = self.key.frame_key();
        let history_version = self.head.history_version + 1;
        let reverted_seq = intent_seq + 1;
        let tag_high = if self.operations.on_contract() {
            let high = lifetime_tag_high(&self.conversation, &self.operations);
            Some(high.map_err(SessionError::Fold)?)
        } else {
            None
        };
        let reverted = Record::TranscriptReverted(TranscriptReverted {
            change,
            from_seq: plan.from,
            through_seq: plan.through,
            ordinal: plan.keep_through + 1,
            history_version,
            tag_high,
        });
        let mut ledger: Vec<(u64, Record)> = records
            .iter()
            .filter(|(_, record)| record.stream() == Stream::Ledger)
            .cloned()
            .collect();
        ledger.push((reverted_seq, reverted.clone()));
        let mut settled = Operations::clone(&self.operations);
        settled.open_change = None;
        let (mut media, media_replaced) = self.media_commit();
        media.fold(reverted_seq, &reverted, &self.conversation, &settled);
        media.flush();
        media.after_revert(reverted_seq);
        settled
            .apply(&reverted)
            .map_err(|e| SessionError::Fold(format!("operations: {e:?}")))?;

        let mut replaced: Vec<String> = media_replaced.into_iter().collect();
        // This seals the open log's run starts, so nothing compares their id maps again.
        replaced.extend(super::import::replaced_id_maps(
            checkpoint.operational.imported_ids.as_ref(),
            records,
            settled.imported_ids.as_ref(),
        ));
        let mut dropped: Vec<String> = plan.media.into_iter().collect();
        let mut transcript_dir = self.head.transcript_dir.clone();
        let mut transcript_bytes = 0;
        if !plan.unsealed.is_empty() {
            let (bytes, appended) = self
                .seal_transcript(&name, &checkpoint.conversation, &plan.unsealed, now_ms)
                .await?;
            transcript_bytes = bytes;
            replaced.extend(appended.replaced);
            transcript_dir = Some(appended.root);
        } else if transcript_dir
            .as_ref()
            .is_some_and(|root| root.last_seq >= plan.from)
        {
            let (root, gone) = self
                .cut_directory(&name, plan.from, Some(plan.keep_through))
                .await?;
            transcript_dir = root;
            dropped.extend(gone);
        }
        let abandoned = if dropped.is_empty() {
            None
        } else {
            Some(self.list_abandoned(&name, dropped).await?)
        };

        self.fence_checkpoint(&settled)?;
        let activity_ms = self.window.newest_activity_ms;
        let next_seq = reverted_seq + 1;
        let checkpoint_body = Checkpoint {
            covers_through: reverted_seq,
            next_seq,
            conversation: plan.conversation.clone(),
            operational: settled.clone(),
            transcript_base: Some(plan.last_kept),
            ledger_base: Some(reverted_seq),
            activity_ms,
            media: media.member(),
        }
        .encode();
        let ledger_sealed = self
            .seal_ledger(
                &name,
                &ledger,
                &plan.unsealed,
                &settled,
                &checkpoint_body,
                now_ms,
            )
            .await?;
        replaced.extend(ledger_sealed.replaced);

        let mut encoder = LogEncoder::new(
            key.clone(),
            log_bind(&self.head.session_id, &change),
            next_seq,
            ChainBase {
                transcript: Some(plan.last_kept),
                ledger: Some(reverted_seq),
            },
        );
        self.backend
            .create_log(&self.addr, &change, self.version)
            .await?;
        let bytes = encoder
            .checkpoint(&checkpoint_body)?
            .into_written(&mut encoder);
        self.backend
            .append_log(&self.addr, &change, &bytes, 0, self.version, true)
            .await?;
        encoder.synced();
        self.backend
            .sync_objects(&self.addr, &change, self.version)
            .await?;
        let mut window = OpenLogIndex::from_checkpoint(activity_ms, next_seq);
        window.attempts.last_cut = self.window.attempts.last_cut;
        Ok(Created {
            sealed: Sealed {
                change,
                transcript_records: plan.unsealed.len(),
                ledger_records: ledger.len(),
                kept_records: 0,
                transcript_bytes,
                ledger_bytes: ledger_sealed.bytes,
                index_entries: ledger_sealed.index_entries,
                merged_entries: ledger_sealed.merged_entries,
                forced_merges: ledger_sealed.forced_merges,
            },
            encoder,
            conversation: plan.conversation,
            operations: settled,
            window,
            open_ids: OpenIds::new(idindex::hash_key(&self.key)),
            transcript_dir,
            ledger_dir: ledger_sealed.ledger_dir,
            id_index: ledger_sealed.id_index,
            retired_index: ledger_sealed.retired_index,
            replaced,
            history_version: Some(history_version),
            abandoned,
            cold_since_ms: None,
            media: Some(media),
        })
    }
}

fn lost(ordinal: u64) -> SessionError {
    SessionError::Fold(format!("no stored record places message {ordinal}"))
}
