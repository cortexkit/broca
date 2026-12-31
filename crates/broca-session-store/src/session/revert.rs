//! Revert: a person edits an earlier message of theirs and sends it again. The transcript branch
//! ends just before that message, and a new run starts there with the edited input. Nothing
//! sealed is rewritten, and the ledger is never cut: the runs a revert abandons keep their spend,
//! their tool side effects and their accepted sends.
//!
//! A revert is a change (see `seal`): intent in the old log, every new object created under the
//! change's id, then one compare-and-swap of the head.
//!
//! - **What it starts at.** The request names the message by id, never by ordinal, since an
//!   ordinal is taken again after a revert. The message must be a run's own input, the only place
//!   a run can start again.
//! - **Where it can't go.** A session that continues a chat holds none of the messages before its
//!   first one, so it can't undo them. Its head names the last of them, the border. An id the
//!   session doesn't hold may be an older one's, which only the earlier parts tell, and this
//!   library doesn't open those: that refusal says so, and the caller looks there.
//! - **What must be settled first.** No run active or paused, no tool turn waiting for results,
//!   no send in the queue. A revert never decides on its own what happens to open work; the
//!   caller ends, cancels or retracts it first.
//! - **The resend comes with it.** The new run's start, its input and the input's entry facts are
//!   written into the new log before the commit, so a crash can never leave the branch cut with no
//!   edited message. A retry finds the resend's send id already used and is answered from it.
//! - **The new log.** If the message is in the open log, the records before it are copied into
//!   the new log. If it's sealed, the transcript directory is cut at it (pages and segments after
//!   it dropped, the segment holding it ended just before it) and the new log starts with no
//!   window: the session is *window-pending* until a window can be copied back in, which isn't
//!   built yet.
//! - **Messages placed together.** A run can place several messages at once, and their entry facts
//!   follow the last of them. So an undo at a later one keeps the facts of the earlier ones, though
//!   they were written after it. In sealed history the directory is then cut before the first of
//!   them, and the kept ones go into the new log with their facts, as their only window.
//! - **The compaction views.** The new log starts with no view the session named, since a view is
//!   stored as changes against earlier ones, in records that stay behind. The caller brings a copy
//!   of each view that still applies on the shorter branch ([`Session::revert_carrying`]).
//! - **The ledger.** Every ledger record of the old log is sealed, as a ledger seal does, with a
//!   `TranscriptReverted` record that only the revert's own ledger segment holds. Its fold moves
//!   the history version and owes the compaction provider a `transcript_changed` notice.
//! - **Deletion.** The old log, and the objects the cut branch stopped naming, are deleted after
//!   the grace period. Ledger-named objects are never among them.

use super::media::OpenLogIndex;

use crate::backend::SessionBackend;
use crate::checkpoint::Checkpoint;
use crate::codec::{hex, Id128, Message as _};
use crate::directory::{DirEntry, PageRef, Pages, FANOUT};
use crate::fold::conversation::Conversation;
use crate::fold::operations::Resolution;
use crate::idindex::{self, IdKind, IndexPages, OpenIds, Retired};
use crate::keys::random_id;
use crate::log::{ChainBase, LogEncoder};
use crate::record::{ChangeIntent, ChangeKind, Placement, Record, Stream, TranscriptReverted};
use crate::segment::Segment;

use super::seal::{Created, Sealed};
use super::{apply, log_bind, PartThrough, Session, SessionError};

/// Why a revert was refused. Nothing was written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RevertRefusal {
    /// A run is active or paused, or a tool turn waits for results.
    RunOpen,
    /// Sends wait in the queue.
    QueueNotEmpty,
    /// No message on the current branch has the id, and no earlier part can have it.
    UnknownMessage,
    /// The message is this one, the last of the chat's earlier parts: the session starts after it.
    PastBorder(PartThrough),
    /// No message on the current branch has the id. The chat has older messages in earlier parts,
    /// which end with this one, and one of them may have it.
    NotInSession(PartThrough),
    /// The message isn't a run's own input.
    NotRunInput,
    /// The resend isn't a run start with a send id, the run's input, and its entry facts.
    BadResend(&'static str),
    /// The message was placed before the session enrolled in the current compaction contract.
    /// Its ordinal would be taken again by a message numbered on the contract, while what
    /// `session.entries` serves at that ordinal was decided at enrollment.
    BeforeEnrollment,
    /// The highest part number before the revert (`TranscriptReverted::tag_high`) was given for
    /// a session off the current compaction contract, or not given for one on it.
    TagHigh,
}

/// What a revert did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reverted {
    Applied {
        change: Id128,
        /// The edited message's ordinal: the reverted message's, now the resend's.
        ordinal: u64,
        history_version: u64,
        /// The resend's message id.
        mid: String,
        window_pending: bool,
    },
    /// A retry: the resend's send id already started a run, at this seq.
    Already { seq: u64 },
}

/// Where the message a revert starts at was placed.
struct Located {
    /// The seq of its input record: the first transcript record the branch drops.
    seq: u64,
    /// The first record of the messages placed together with it: `seq`, when it was placed alone or
    /// first.
    group_seq: u64,
    /// The conversation just before `group_seq`.
    before: Conversation,
    /// The branch's last transcript record before `group_seq`, which the new log's back-links
    /// continue.
    prev_transcript: Option<u64>,
    /// The records from `group_seq` on that the branch keeps: the messages placed together with it
    /// and before it, and their entry facts, which follow it.
    kept: Vec<(u64, Record)>,
    sealed: bool,
}

/// Folds transcript `records` onto `conversation` until the record that places message
/// `ordinal`, and returns where it is if it's a run's own input.
fn locate<'a>(
    mut conversation: Conversation,
    records: impl Iterator<Item = (u64, &'a Record)> + Clone,
    ordinal: u64,
    mut prev: Option<u64>,
    sealed: bool,
) -> Result<Option<Located>, SessionError> {
    let fold = |conversation: &mut Conversation, record: &Record| {
        conversation
            .apply(record)
            .map_err(|e| SessionError::Fold(format!("conversation: {e:?}")))
    };
    let mut records = records.filter(|(_, record)| record.stream() == Stream::Transcript);
    let (first, all) = (conversation.clone(), records.clone());
    // The messages whose entry facts are still to come, the seqs of the first of them and of the
    // record before it, and every record since.
    let mut waiting: Vec<u64> = Vec::new();
    let mut group = None;
    let mut since: Vec<(u64, Record)> = Vec::new();
    while let Some((seq, record)) = records.next() {
        let places_next =
            conversation.open_tool_turn().is_none() && conversation.placed + 1 == ordinal;
        if places_next {
            match record {
                Record::Input(input) => {
                    if input.placement != Placement::RunInput {
                        return Ok(None);
                    }
                    let mut kept = since;
                    let placed = kept.len();
                    for (seq, record) in records {
                        match record {
                            Record::EntryFacts(facts) if waiting.contains(&facts.ordinal) => {
                                waiting.retain(|ordinal| *ordinal != facts.ordinal);
                                kept.push((seq, record.clone()));
                            }
                            // The facts of messages placed together follow them at once.
                            Record::Input(_) | Record::EntryFacts(_) => {}
                            _ => break,
                        }
                    }
                    // A session from before entry facts existed has none to keep.
                    let found = (kept.len() > placed).then_some(group).flatten();
                    let (group_seq, prev_transcript) = found.unwrap_or((seq, prev));
                    let before = if group_seq == seq {
                        kept.clear();
                        conversation
                    } else {
                        let mut before = first;
                        for (_, record) in all.take_while(|(seq, _)| *seq < group_seq) {
                            fold(&mut before, record)?;
                        }
                        before
                    };
                    return Ok(Some(Located {
                        seq,
                        group_seq,
                        before,
                        prev_transcript,
                        kept,
                        sealed,
                    }));
                }
                // An assistant message places the ordinal, or reserves it while its calls wait.
                Record::Assistant(_) => return Ok(None),
                _ => {}
            }
        }
        if matches!(record, Record::Input(_)) && waiting.is_empty() {
            group = Some((seq, prev));
            since.clear();
        }
        fold(&mut conversation, record)?;
        match record {
            Record::Input(_) => waiting.push(conversation.placed),
            Record::EntryFacts(facts) => waiting.retain(|ordinal| *ordinal != facts.ordinal),
            // Nothing else comes between messages placed together, so none of these waits.
            _ => waiting.clear(),
        }
        if waiting.is_empty() {
            since.clear();
        } else {
            since.push((seq, record.clone()));
        }
        prev = Some(seq);
        if conversation.placed >= ordinal {
            return Ok(None);
        }
    }
    Ok(None)
}

/// The resend's send id, once its shape is checked.
fn check_resend(resend: &[Record]) -> Result<String, SessionError> {
    let bad = |why| SessionError::RevertRefused(RevertRefusal::BadResend(why));
    let [Record::RunStart(start), Record::Input(input), Record::EntryFacts(_)] = resend else {
        return Err(bad("a run start, its input and the input's entry facts"));
    };
    if input.placement != Placement::RunInput || input.run_id != start.run_id {
        return Err(bad("the input is the run's own"));
    }
    start
        .send_id
        .clone()
        .ok_or_else(|| bad("the run start has a send id"))
}

impl<B: SessionBackend> Session<B> {
    /// Ends the branch before the message `target` names, and starts the run `resend` describes
    /// there: its run start (with a send id), its input, and the input's entry facts, whose
    /// ordinal and id the revert fills in. On a session on the current compaction contract,
    /// `tag_high` is the highest part number any message took before the revert, which the
    /// caller counts (the store can't count a message's numbered parts) and the revert records;
    /// off the contract it is `None`. The session then names no compaction view, as after
    /// [`Session::revert_carrying`] with none.
    pub async fn revert(
        &mut self,
        target: &str,
        resend: Vec<Record>,
        tag_high: Option<u64>,
        now_ms: u64,
    ) -> Result<Reverted, SessionError> {
        self.revert_carrying(target, resend, &[], tag_high, now_ms)
            .await
    }

    /// [`Session::revert`], keeping the compaction views that `views` holds: a whole copy of each,
    /// as a seal carries them, and the `ViewApplied` of the applied one. The session names no
    /// other view afterwards. Which views the shorter branch can still render is the caller's to
    /// say, since the store doesn't read them.
    pub async fn revert_carrying(
        &mut self,
        target: &str,
        resend: Vec<Record>,
        views: &[Record],
        tag_high: Option<u64>,
        now_ms: u64,
    ) -> Result<Reverted, SessionError> {
        // Rebuilding the branch holds multiple folded states. Keep that future on the heap
        // rather than embedding it in every caller's async frame.
        Box::pin(self.revert_inner(target, resend, views, tag_high, now_ms)).await
    }

    async fn revert_inner(
        &mut self,
        target: &str,
        mut resend: Vec<Record>,
        views: &[Record],
        tag_high: Option<u64>,
        now_ms: u64,
    ) -> Result<Reverted, SessionError> {
        if self.poisoned {
            return Err(SessionError::Poisoned);
        }
        if self.operations.open_change.is_some() {
            return Err(SessionError::ChangeOpen);
        }
        let send_id = check_resend(&resend)?;
        let is_view = |record: &Record| matches!(record, Record::View(_) | Record::ViewApplied(_));
        if !views.iter().all(is_view) {
            return Err(SessionError::Fold(
                "an undo carries only compaction views".into(),
            ));
        }
        // A retry is answered before the target is resolved: after the commit, the target is
        // no longer on the branch.
        let used = self.find_id(IdKind::SendId, &send_id).await?;
        if let Some((seq, _)) = used
            .into_iter()
            .find(|(_, record)| matches!(record, Record::RunStart(_)))
        {
            return Ok(Reverted::Already { seq });
        }
        let refuse = |refusal| Err(SessionError::RevertRefused(refusal));
        let run_open = self
            .operations
            .run
            .as_ref()
            .is_some_and(|run| !matches!(run.resolution(), Resolution::Idle(_)));
        if run_open || self.conversation.open_tool_turn().is_some() {
            return refuse(RevertRefusal::RunOpen);
        }
        if !self.operations.queue.is_empty() {
            return refuse(RevertRefusal::QueueNotEmpty);
        }
        if self.operations.on_contract() != tag_high.is_some() {
            return refuse(RevertRefusal::TagHigh);
        }
        if let Some(border) = self.border().filter(|border| border.mid == target) {
            return refuse(RevertRefusal::PastBorder(border.clone()));
        }
        let Some(ordinal) = self.find_message(target).await? else {
            return refuse(match self.border() {
                Some(border) => RevertRefusal::NotInSession(border.clone()),
                None => RevertRefusal::UnknownMessage,
            });
        };
        if self
            .operations
            .enrolled
            .as_ref()
            .is_some_and(|enrolled| ordinal <= enrolled.through_ordinal)
        {
            return refuse(RevertRefusal::BeforeEnrollment);
        }
        let (records, batches, checkpoint) = self.read_open_log().await?;
        let located = if ordinal >= self.conversation.window_start() {
            locate(
                checkpoint.conversation.clone(),
                records.iter().map(|(seq, record)| (*seq, record)),
                ordinal,
                checkpoint.transcript_base,
                false,
            )?
        } else {
            self.locate_sealed(ordinal).await?
        };
        let Some(located) = located else {
            return refuse(RevertRefusal::NotRunInput);
        };
        // The replacement log includes the change intent and the revert before the resend.
        let (_, prepaid_refusal) = self.check_private_preparation(&resend, true, 2).await?;
        let through = records
            .iter()
            .rev()
            .find(|(_, record)| record.stream() == Stream::Transcript)
            .map(|(seq, _)| *seq)
            .or(self.head.transcript_dir.as_ref().map(|dir| dir.last_seq))
            .unwrap_or(located.seq);

        // The resend goes straight into the replacement log, without append's feature checks.
        let model_choice = super::store_features::check_model_choice_records(&resend)?;
        self.fence_queue_cut(&records).await?;
        if model_choice {
            self.require_record_feature(broca_records::floor::MODEL_CHOICE_FEATURE)
                .await?;
        }
        let change = random_id();
        let intent = Record::ChangeIntent(ChangeIntent {
            change,
            kind: ChangeKind::Revert,
            cut: Some(located.seq),
        });
        self.fence_prepaid_refusal_records(prepaid_refusal).await?;
        let intent_seq = self.append(std::slice::from_ref(&intent), true).await?;
        let mut records = records;
        records.push((intent_seq, intent));
        let created = self
            .create_revert(
                change,
                intent_seq,
                through,
                ordinal,
                located,
                &records,
                &batches,
                &checkpoint,
                &mut resend,
                views,
                tag_high,
                now_ms,
            )
            .await;
        let created = match created.and_then(|created| self.check_enrollment_carried(created)) {
            Ok(created) => created,
            Err(error) => {
                self.abort(change).await;
                return Err(error);
            }
        };
        let history_version = created.history_version.expect("a revert moves the version");
        let window_pending = created.conversation.window_pending;
        let Some(Record::EntryFacts(facts)) = resend.last() else {
            unreachable!("checked above");
        };
        let mid = facts.mid.clone();
        self.commit(change, intent_seq, created, now_ms).await?;
        self.observed(super::Appended::Replaced);
        Ok(Reverted::Applied {
            change,
            ordinal,
            history_version,
            mid,
            window_pending,
        })
    }

    /// Where a sealed message was placed: its segment's leading state folded up to it.
    async fn locate_sealed(&self, ordinal: u64) -> Result<Option<Located>, SessionError> {
        let key = self.key.frame_key();
        let pages = Pages {
            backend: &self.backend,
            addr: &self.addr,
            session: self.head.session_id,
            key: &key,
            fanout: FANOUT,
        };
        let damaged = || SessionError::Fold(format!("no sealed segment places message {ordinal}"));
        let root = self.head.transcript_dir.as_ref();
        let entry = pages
            .find_ordinal(root, ordinal)
            .await
            .map_err(SessionError::Directory)?
            .ok_or_else(damaged)?;
        let (leading, records) = self.segment_records(&entry).await?;
        let before = leading.ok_or_else(damaged)?;
        // The branch's last transcript record before this segment ends the segment before it.
        let prev = pages
            .find_before(root, entry.first_seq)
            .await
            .map_err(SessionError::Directory)?
            .map(|previous| previous.last_seq);
        locate(
            before,
            records.iter().map(|(seq, record)| (*seq, record)),
            ordinal,
            prev,
            true,
        )
    }

    /// The records of sealed segment `entry` that the branch keeps, and in a transcript segment
    /// the conversation they are folded onto. Reads the whole segment.
    pub(super) async fn segment_records(
        &self,
        entry: &DirEntry,
    ) -> Result<(Option<Conversation>, Vec<(u64, Record)>), SessionError> {
        let key = self.key.frame_key();
        let bytes = self
            .backend
            .get_object(&self.addr, &entry.object)
            .await?
            .ok_or_else(|| {
                SessionError::Fold(format!("sealed segment {} is missing", entry.object))
            })?;
        let segment =
            Segment::open(&bytes, &key, entry.object.as_bytes()).map_err(SessionError::Segment)?;
        let leading = match &segment.index.leading {
            Some(leading) => {
                let mut leading =
                    Conversation::decode(&leading.0).map_err(SessionError::Checkpoint)?;
                leading.session = self.conversation.session;
                Some(leading)
            }
            None => None,
        };
        let mut records = Vec::new();
        for position in 0..segment.index.blocks.len() {
            records.extend(
                segment
                    .block(position)
                    .map_err(SessionError::Segment)?
                    .into_iter()
                    .filter(|(seq, _)| entry.keeps(*seq)),
            );
        }
        Ok((leading, records))
    }

    /// The transcript directory cut before the record at `cut`, for the change `name`: its new
    /// root, `None` when nothing sealed is left, and the names of the pages and segments the cut
    /// branch no longer names. `last_kept` is the last message before the cut, if there is one.
    pub(super) async fn cut_directory(
        &self,
        name: &str,
        cut: u64,
        last_kept: Option<u64>,
    ) -> Result<(Option<PageRef>, Vec<String>), SessionError> {
        let key = self.key.frame_key();
        let pages = Pages {
            backend: &self.backend,
            addr: &self.addr,
            session: self.head.session_id,
            key: &key,
            fanout: FANOUT,
        };
        let old = self.head.transcript_dir.as_ref();
        let root = pages
            .truncate(old, cut, last_kept, &format!("{name}/dt"), self.version)
            .await
            .map_err(SessionError::Directory)?;
        let gone = pages
            .abandoned(old, cut)
            .await
            .map_err(SessionError::Directory)?;
        let mut refs = gone.segments;
        refs.extend(gone.pages);
        Ok((root, refs))
    }

    /// Stores the list of the objects the change `name` drops, which their deletion reads after
    /// the grace period. A list of its own keeps the head small however many they are.
    pub(super) async fn list_abandoned(
        &self,
        name: &str,
        refs: Vec<String>,
    ) -> Result<String, SessionError> {
        let list = format!("{name}/ab");
        let key = self.key.frame_key();
        IndexPages {
            backend: &self.backend,
            addr: &self.addr,
            session: self.head.session_id,
            key: &key,
        }
        .write(&list, &Retired { refs }, self.version)
        .await
        .map_err(SessionError::Index)?;
        Ok(list)
    }

    #[allow(clippy::too_many_arguments)]
    async fn create_revert(
        &mut self,
        change: Id128,
        intent_seq: u64,
        through: u64,
        ordinal: u64,
        located: Located,
        records: &[(u64, Record)],
        batches: &[std::ops::Range<usize>],
        checkpoint: &Checkpoint,
        resend: &mut [Record],
        views: &[Record],
        tag_high: Option<u64>,
        now_ms: u64,
    ) -> Result<Created, SessionError> {
        let name = hex(&change.0);
        let key = self.key.frame_key();
        let history_version = self.head.history_version + 1;
        let reverted_seq = intent_seq + 1;
        let reverted = Record::TranscriptReverted(TranscriptReverted {
            change,
            from_seq: located.seq,
            through_seq: through,
            ordinal,
            history_version,
            tag_high,
        });
        let (mut ledger, segment_features) = super::store_features::ledger_for_segment(records);
        ledger.push((reverted_seq, reverted.clone()));
        let mut settled = crate::fold::operations::Operations::clone(&self.operations);
        settled.open_change = None;
        // The undo's cut, folded into the media fold the new log starts from. It names no saved
        // index: the engine's state after the cut isn't the store's to compute.
        let (mut media, media_replaced) = self.media_commit();
        media.fold(reverted_seq, &reverted, &self.conversation, &settled);
        media.flush();
        media.after_revert(reverted_seq);
        settled
            .apply(&reverted)
            .map_err(|e| SessionError::Fold(format!("operations: {e:?}")))?;
        // The transcript: cut the directory at the message if it's sealed; otherwise keep the
        // open log's records before it.
        let (transcript_dir, abandoned, mut conversation, base) = if located.sealed {
            let last_kept = Some(located.before.placed).filter(|last| *last >= 1);
            let (root, gone) = self
                .cut_directory(&name, located.group_seq, last_kept)
                .await?;
            let list = self.list_abandoned(&name, gone).await?;
            let mut start = located.before;
            start.clear_window();
            start.window_pending = true;
            (root, Some(list), start, located.prev_transcript)
        } else {
            (
                self.head.transcript_dir.clone(),
                None,
                checkpoint.conversation.clone(),
                checkpoint.transcript_base,
            )
        };
        self.fence_checkpoint(&settled, segment_features).await?;
        let checkpoint_body = Checkpoint {
            covers_through: reverted_seq,
            next_seq: reverted_seq + 1,
            conversation: conversation.clone(),
            operational: settled.clone(),
            transcript_base: base,
            ledger_base: Some(reverted_seq),
            activity_ms: None,
            media: media.member(),
        }
        .encode();
        let ledger_sealed = self
            .seal_ledger(&name, &ledger, &[], &settled, &checkpoint_body, now_ms)
            .await?;
        let mut replaced = ledger_sealed.replaced;
        replaced.extend(media_replaced);

        let mut encoder = LogEncoder::new(
            key.clone(),
            log_bind(&self.head.session_id, &change),
            reverted_seq + 1,
            ChainBase {
                transcript: base,
                ledger: Some(reverted_seq),
            },
        );
        self.backend
            .create_log(&self.addr, &change, self.version)
            .await?;
        let mut bytes = encoder
            .checkpoint(&checkpoint_body)?
            .into_written(&mut encoder);
        let mut window = OpenLogIndex::default();
        let mut kept_records = 0;
        let kept_after = |seq: u64| located.kept.iter().any(|(kept, _)| *kept == seq);
        let kept_batches: Vec<Vec<(u64, &Record)>> = if located.sealed {
            let kept = located.kept.iter().map(|(seq, record)| (*seq, record));
            vec![kept.collect()]
        } else {
            let kept = batches.iter().map(|batch| {
                records[batch.clone()]
                    .iter()
                    .filter(|(seq, record)| {
                        record.stream() == Stream::Transcript
                            && (*seq < located.seq || kept_after(*seq))
                    })
                    .map(|(seq, record)| (*seq, record))
                    .collect()
            });
            kept.collect()
        };
        for kept in kept_batches.iter().filter(|kept| !kept.is_empty()) {
            for (seq, record) in kept {
                conversation
                    .apply(record)
                    .map_err(|e| SessionError::Fold(format!("conversation: {e:?}")))?;
                window.note(*seq, record);
            }
            kept_records += kept.len();
            bytes.extend(encoder.copy_batch(kept)?.into_written(&mut encoder));
        }
        let mut operations = settled;
        let mut open_ids = OpenIds::new(idindex::hash_key(&self.key));
        if !views.is_empty() {
            let first = encoder.next_seq();
            let encoded = encoder.batch(views)?;
            let places = encoded.places(encoder.offset());
            for ((offset, record), place) in views.iter().enumerate().zip(places) {
                let seq = first + offset as u64;
                media.fold(seq, record, &conversation, &operations);
                apply(&mut conversation, &mut operations, seq, record)
                    .map_err(SessionError::Fold)?;
                window.note(seq, record);
                open_ids.add(seq, record, place);
            }
            bytes.extend(encoded.into_written(&mut encoder));
        }
        // The resend, with its entry facts' ordinal and id, which only the revert knows.
        let first = encoder.next_seq();
        let generation = hex(&self.head.generation.0);
        for (offset, record) in resend.iter_mut().enumerate() {
            if let Record::EntryFacts(facts) = record {
                let facts = std::sync::Arc::make_mut(facts);
                facts.ordinal = ordinal;
                facts.mid = format!("g{}.{}", &generation[..16], first + offset as u64);
            }
        }
        for (offset, record) in resend.iter().enumerate() {
            let seq = first + offset as u64;
            media.fold(seq, record, &conversation, &operations);
            apply(&mut conversation, &mut operations, seq, record).map_err(SessionError::Fold)?;
            window.note(seq, record);
        }
        if conversation.placed != ordinal {
            return Err(SessionError::Fold(format!(
                "the resend placed message {}, not {ordinal}",
                conversation.placed
            )));
        }
        media.flush();
        let encoded = encoder.batch(resend)?;
        for ((offset, record), place) in resend
            .iter()
            .enumerate()
            .zip(encoded.places(encoder.offset()))
        {
            if record.stream() == Stream::Ledger {
                open_ids.add(first + offset as u64, record, place);
            } else {
                open_ids.place_transcript(first + offset as u64, record, place);
            }
        }
        bytes.extend(encoded.into_written(&mut encoder));
        self.backend
            .append_log(&self.addr, &change, &bytes, 0, self.version, true)
            .await?;
        encoder.synced();
        self.backend
            .sync_objects(&self.addr, &change, self.version)
            .await?;
        Ok(Created {
            sealed: Sealed {
                change,
                transcript_records: 0,
                ledger_records: ledger.len(),
                kept_records,
                transcript_bytes: 0,
                ledger_bytes: ledger_sealed.bytes,
                index_entries: ledger_sealed.index_entries,
                merged_entries: ledger_sealed.merged_entries,
                forced_merges: ledger_sealed.forced_merges,
            },
            encoder,
            conversation,
            operations,
            window,
            open_ids,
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

#[cfg(test)]
mod tests;
