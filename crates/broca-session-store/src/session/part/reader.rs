//! Reading a part's messages from the state it was opened at.

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex};

use broca_protocol::content::{ContentBlock, ToolOutput, ToolOutputPart, ToolResult};

use super::backend::ReadOnly;
use super::last::{LastMessage, SealedState};
use super::names::{self, Names};
use super::numbers::{block_with_number, highest_number};
use super::{CallLookup, NoPartRef, PageDirection, PartError, PartMedia, PartRef, SealedPart};
use super::{NumberLookup, NumberedBlock, PartResult};
use crate::backend::{BackendError, SessionBackend};
use crate::codec::{DecodeError, DecodeErrorKind, Id128, Message as _};
use crate::directory::{DirectoryError, PageMemo};
use crate::head::{self, Head, HeadError, Residence};
use crate::idindex::{self, IdKind, IndexError, IndexPages, IndexRoot};
use crate::keys::{DataKey, UnwrapError};
use crate::record::{EntryFacts, ImportedIdMap, Record};
use crate::segment::SegmentError;
use crate::session::import::numbers::{part_numbers, PartNumbers};
use crate::session::import::{id_map_name, is_broca_id_form};
use crate::session::media::{object_name, read_object, record_objects};
use crate::session::read::{
    canonical_u64, entry_matches_mid, minted_seq, FactsLookup, SealedRange,
};
use crate::session::stored::{Kept, Place};
use crate::session::{EnrollmentOverlay, SessionError, StoredEntry};

/// How many directory pages a part keeps between reads: the paths that one page of entries and
/// a lookup walk. Past it, the next read starts again with none.
const PAGES_KEPT: usize = 32;

/// How many entries the scan of a whole part holds at a time.
const SCAN_ENTRIES: usize = 128;

/// The ordinals of the messages carrying each call, by the call's carrier and key.
pub(super) type CallMap = HashMap<(Option<String>, String), BTreeSet<u64>>;

/// The session's sealed history as one head names it, checked against the part's reference.
/// Everything it names is immutable, so what a read keeps here is never stale.
pub(super) struct Pinned {
    /// The head's stored bytes: another head differs in them.
    stored: Vec<u8>,
    head: Head,
    key: DataKey,
    pub(super) state: SealedState,
    kept: Kept,
    pages: Mutex<PageMemo>,
    imported_ids: Mutex<Option<Arc<ImportedIdMap>>>,
    overlay: Mutex<Option<EnrollmentOverlay>>,
}

/// Stands for the open log in a [`Place`] over sealed history, which never reads one.
const NO_LOG: Id128 = Id128([0; 16]);

impl Pinned {
    /// Checks every member of `part` against the session whose head is `head`.
    pub(super) async fn check<B: SessionBackend>(
        backend: &ReadOnly<'_, B>,
        names: &Names,
        part: &PartRef,
        (stored, head, key): (Vec<u8>, Head, DataKey),
    ) -> PartResult<Self> {
        let known = |feature: &String| super::readable_features().contains(&feature.as_str());
        if !head.features.iter().all(known) {
            return Err(PartError::Unsupported);
        }
        check_head(&head, names, part)?;
        let kept = Kept::default();
        let place = Place {
            backend,
            addr: &names.addr,
            head: &head,
            key: &key,
            log: &NO_LOG,
            end: None,
            kept: Some(&kept),
        };
        let state = SealedState::read(place).await.map_err(refused)?;
        let mut memo = PageMemo::default();
        let last = LastMessage::read(place, &state, part.through.ordinal, &mut memo)
            .await
            .map_err(|error| match error {
                // Its reference was never given out by this library, which refuses to name such
                // a part. Its messages may all be there, so it isn't another part either: it is
                // a border no reader can continue from.
                NoPartRef::CallsUnanswered { .. } => PartError::Unsupported,
                NoPartRef::NoFacts { .. } | NoPartRef::EnrollmentNotSealed => PartError::Mismatch,
                NoPartRef::Session(error) => refused(error),
            })?;
        if last.through != part.through || last.seq != names.seq {
            return Err(PartError::Mismatch);
        }
        Ok(Self {
            stored,
            head,
            key,
            state,
            kept,
            pages: Mutex::new(memo),
            imported_ids: Mutex::default(),
            overlay: Mutex::default(),
        })
    }

    /// The part again, from the head as it is now, after an object that `stored` led to wasn't
    /// there. The owner deletes what a change replaced once a grace period is over, so a
    /// changed head explains it. The same head doesn't: the object is lost.
    ///
    /// Boxed: this is rare, and the reads that may come here keep their own futures small.
    pub(super) async fn again<B: SessionBackend>(
        backend: &B,
        names: &Names,
        part: &PartRef,
        stored: &[u8],
        key: &DataKey,
    ) -> PartResult<Self> {
        Box::pin(async {
            let backend = ReadOnly::new(backend);
            let (now, _) = backend
                .read_head(&names.addr)
                .await
                .map_err(storage)?
                .ok_or(PartError::Missing)?;
            if now == stored {
                return Err(PartError::Damaged);
            }
            // Another session at this address, or a repaired history, has another data key or
            // another incarnation. Say that rather than that the head is damaged.
            if head::stored_incarnation(&now)
                .is_ok_and(|now| names::incarnation(&now) != names.incarnation)
            {
                return Err(PartError::Mismatch);
            }
            let head = head::open_with_data_key(&now, key).map_err(no_head)?;
            Self::check(&backend, names, part, (now, head, key.clone())).await
        })
        .await
    }

    /// The formats that the part's session needs of a reader, as its head names them.
    pub(super) fn features(&self) -> &[String] {
        &self.head.features
    }

    pub(super) fn stored(&self) -> (&[u8], &DataKey) {
        (&self.stored, &self.key)
    }
}

/// Checks what the head alone says of `part`: that it is the session's, that the session can be
/// read, and that its sealed history reaches the part's end.
pub(super) fn check_head(head: &Head, names: &Names, part: &PartRef) -> PartResult<()> {
    match &head.residence {
        Residence::Local(()) | Residence::Moving(_) => {}
        // The owner finishes or repairs the session when it opens it; a reader can't.
        Residence::Creating(_) | Residence::Recovering(_) => return Err(PartError::Io),
        Residence::Moved(_) | Residence::Archived(_) => return Err(PartError::Missing),
    }
    if names::identity(&head.triple) != names.identity
        || names::incarnation(&head.incarnation) != names.incarnation
        || (part.first, part.tag_before) != (head.first_ordinal(), head.tag_before())
        || part.through.ordinal < part.first
    {
        return Err(PartError::Mismatch);
    }
    let sealed = head
        .transcript_dir
        .as_ref()
        .and_then(|root| root.last_ordinal);
    if sealed.is_none_or(|last| last < part.through.ordinal) {
        // An older copy of the session doesn't hold the part's end yet. In a session whose
        // history was cut back, a record it already gave a seq to was dropped, and that seq
        // is never given again.
        let dropped = head.history_version > 0 && names.seq < head.next_seq;
        return Err(if dropped {
            PartError::Mismatch
        } else {
            PartError::Missing
        });
    }
    Ok(())
}

/// One try of a read. A try that misses an object may be followed by one more, from the head as
/// it is then.
pub(super) struct Attempt<'p, B> {
    part: &'p SealedPart<B>,
    pinned: Arc<Pinned>,
    backend: ReadOnly<'p, B>,
    again: bool,
}

impl<'p, B: SessionBackend> Attempt<'p, B> {
    pub(super) fn first(part: &'p SealedPart<B>) -> Self {
        Self {
            part,
            pinned: Arc::clone(&part.pinned.lock().expect("a part's pinned head")),
            backend: ReadOnly::new(&part.backend),
            again: false,
        }
    }

    pub(super) fn reader(&self) -> Reader<'_, 'p, B> {
        Reader {
            place: Place {
                backend: &self.backend,
                addr: &self.part.names.addr,
                head: &self.pinned.head,
                key: &self.pinned.key,
                log: &NO_LOG,
                end: None,
                kept: Some(&self.pinned.kept),
            },
            pinned: &self.pinned,
            part: &self.part.part,
        }
    }

    /// The second try after `error`, or why there is none.
    pub(super) async fn after(self, error: SessionError) -> PartResult<Self> {
        if !self.backend.missed() || self.again {
            return Err(refused(error));
        }
        let (stored, key) = self.pinned.stored();
        let part = self.part;
        let pinned = Pinned::again(&part.backend, &part.names, &part.part, stored, key).await?;
        let pinned = Arc::new(pinned);
        *part.pinned.lock().expect("a part's pinned head") = Arc::clone(&pinned);
        Ok(Self {
            part,
            pinned,
            backend: ReadOnly::new(&part.backend),
            again: true,
        })
    }
}

/// The reads of a part, over one pinned head. Each stays within the part's messages.
pub(super) struct Reader<'a, 'p, B: SessionBackend> {
    pub(super) place: Place<'a, ReadOnly<'p, B>>,
    pub(super) pinned: &'a Pinned,
    pub(super) part: &'a PartRef,
}

impl<'a, 'p, B: SessionBackend> Reader<'a, 'p, B> {
    fn holds(&self, ordinal: u64) -> bool {
        (self.part.first..=self.part.through.ordinal).contains(&ordinal)
    }

    pub(super) fn range(&self) -> SealedRange<'a, ReadOnly<'p, B>> {
        SealedRange::ending(
            self.place,
            self.pinned.state.rules(&self.place),
            self.part.through.ordinal.saturating_add(1),
        )
    }

    pub(super) fn take_pages(&self) -> PageMemo {
        std::mem::take(&mut self.pinned.pages.lock().expect("a part's pages"))
    }

    pub(super) fn keep_pages(&self, pages: PageMemo) {
        if pages.len() <= PAGES_KEPT {
            *self.pinned.pages.lock().expect("a part's pages") = pages;
        }
    }

    pub(super) async fn entries(
        &self,
        from: u64,
        direction: PageDirection,
        limit: usize,
    ) -> Result<Vec<StoredEntry>, SessionError> {
        let (from, limit) = match direction {
            PageDirection::Forward => (from.max(self.part.first), limit),
            PageDirection::Backward => match self.back_from(from, limit) {
                Some((first, last)) => (first, (last - first + 1) as usize),
                None => return Ok(Vec::new()),
            },
        };
        let range = self.range();
        let mut memo = self.take_pages();
        let (read, _) = range.scan(from, limit, &mut memo).await?;
        self.keep_pages(memo);
        self.whole_turns(&range, read).await
    }

    /// The first and the last of the part's messages, at most `limit`, that end with message
    /// `from`. `None` when there is none.
    fn back_from(&self, from: u64, limit: usize) -> Option<(u64, u64)> {
        let last = from.min(self.part.through.ordinal);
        let held = (last + 1).checked_sub(self.part.first)?;
        let read = u64::try_from(limit).unwrap_or(u64::MAX).min(held);
        (read > 0).then_some((last + 1 - read, last))
    }

    pub(super) async fn facts_back(
        &self,
        from: u64,
        limit: usize,
    ) -> Result<Vec<Arc<EntryFacts>>, SessionError> {
        let Some((first, last)) = self.back_from(from, limit) else {
            return Ok(Vec::new());
        };
        let mut memo = self.take_pages();
        let facts = self.range().facts(first, last, &mut memo).await?;
        self.keep_pages(memo);
        Ok(facts)
    }

    /// `read` with each call joined to its results, as a session serves them, except that the
    /// part's last entry never brings the message after it. Each message comes with what a reader
    /// needs to show it (see `shown`).
    pub(super) async fn whole_turns(
        &self,
        range: &SealedRange<'_, ReadOnly<'p, B>>,
        read: Vec<StoredEntry>,
    ) -> Result<Vec<StoredEntry>, SessionError> {
        let mut entries = range.join_split_turns(read).await?;
        if let Some(last) = entries
            .last_mut()
            .filter(|last| last.ordinal >= self.part.through.ordinal)
        {
            last.next = None;
        }
        self.attach_tags(&mut entries)?;
        Ok(entries)
    }

    pub(super) async fn compaction_entries(
        &self,
        from: u64,
        direction: PageDirection,
        limit: usize,
    ) -> Result<Vec<StoredEntry>, SessionError> {
        let entries = self.entries(from, direction, limit).await?;
        let Some(first) = entries.first() else {
            return Ok(entries);
        };
        let overlay = self.overlay_for(first.ordinal).await?;
        Ok(EnrollmentOverlay::serve(overlay.as_ref(), entries))
    }

    pub(super) async fn entry(&self, ordinal: u64) -> Result<Option<StoredEntry>, SessionError> {
        if !self.holds(ordinal) {
            return Ok(None);
        }
        let entries = self.entries(ordinal, PageDirection::Forward, 1).await?;
        Ok(entries.into_iter().find(|entry| entry.ordinal == ordinal))
    }

    /// The enrollment's decisions, when they say anything about message `ordinal`. Read once.
    async fn overlay_for(&self, ordinal: u64) -> Result<Option<EnrollmentOverlay>, SessionError> {
        let state = &self.pinned.state;
        let covered =
            |enrolled: &crate::fold::operations::Enrollment| ordinal <= enrolled.through_ordinal;
        if !state.enrolled.as_ref().is_some_and(covered) {
            return Ok(None);
        }
        let kept = self
            .pinned
            .overlay
            .lock()
            .expect("a part's overlay")
            .clone();
        if kept.is_some() {
            return Ok(kept);
        }
        let read = state.overlay_for(&self.place, ordinal).await?;
        self.pinned
            .overlay
            .lock()
            .expect("a part's overlay")
            .clone_from(&read);
        Ok(read)
    }

    pub(super) async fn entry_by_mid(
        &self,
        mid: &str,
    ) -> Result<Option<StoredEntry>, SessionError> {
        // Where the import's map or the id itself says its message is, as `Session::find_message`
        // reads it.
        let form = is_broca_id_form(mid);
        let imported = if !form || self.place.head.takes_imported_displays() {
            self.imported_ordinal(mid).await?
        } else {
            None
        };
        let candidate = if imported.is_some() || !form {
            imported
        } else if let Some(seq) = minted_seq(mid) {
            let mut lookup = FactsLookup::with_pages(self.take_pages());
            let ordinal = self.range().facts_ordinal(seq, mid, &mut lookup).await?;
            self.keep_pages(lookup.pages);
            ordinal
        } else {
            mid.strip_prefix('m')
                .map(|rest| rest.split_once('.').map_or(rest, |(_, digits)| digits))
                .and_then(canonical_u64)
                .and_then(|position| position.checked_add(1))
        };
        let Some(ordinal) = candidate else {
            return Ok(None);
        };
        // Only the entry itself says whose id it has: the place may have been taken by another
        // message since.
        let entry = self.entry(ordinal).await?;
        Ok(entry.filter(|entry| entry_matches_mid(entry, mid)))
    }

    async fn imported_ordinal(&self, mid: &str) -> Result<Option<u64>, SessionError> {
        let Some(named) = &self.pinned.state.imported_ids else {
            return Ok(None);
        };
        let kept = self
            .pinned
            .imported_ids
            .lock()
            .expect("a part's ids")
            .clone();
        let map = match kept {
            Some(map) => map,
            None => {
                let name = id_map_name(named);
                let damaged =
                    |reason: &str| SessionError::ImportedIdsDamaged(format!("{name}: {reason}"));
                let sealed = self
                    .place
                    .backend
                    .get_object(self.place.addr, &name)
                    .await?
                    .ok_or_else(|| damaged("missing"))?;
                let bytes = self
                    .place
                    .key
                    .frame_key()
                    .open_unit(name.as_bytes(), &sealed)
                    .ok_or_else(|| damaged("doesn't open under the session key"))?;
                let map = ImportedIdMap::decode(&bytes).map_err(|_| damaged("doesn't decode"))?;
                // The search below relies on the order.
                if map.ids.windows(2).any(|pair| pair[0].mid >= pair[1].mid) {
                    return Err(damaged("not sorted by id"));
                }
                let map = Arc::new(map);
                *self.pinned.imported_ids.lock().expect("a part's ids") = Some(Arc::clone(&map));
                map
            }
        };
        Ok(map
            .ids
            .binary_search_by(|id| id.mid.as_str().cmp(mid))
            .ok()
            .map(|at| map.ids[at].ordinal))
    }

    pub(super) async fn block_by_number(
        &self,
        number: u64,
    ) -> Result<NumberLookup<NumberedBlock>, SessionError> {
        if number <= self.part.tag_before || number > self.part.through.tag_checkpoint {
            return Ok(NumberLookup::Absent);
        }
        // The enrollment counted the messages before it again; their own facts hold numbers
        // from before that.
        let overlay = self.overlay_for(self.part.first).await?;
        let recount = |entry: StoredEntry| match &overlay {
            Some(overlay) => overlay.apply(entry),
            None => entry,
        };
        let range = self.range();
        let mut memo = self.take_pages();
        let found = range
            .search_numbering(
                number,
                |entry| {
                    let decided = overlay
                        .as_ref()
                        .and_then(|overlay| overlay.entry(entry.ordinal));
                    match decided {
                        Some(decided) => Some(decided.tag_base),
                        None => entry.state.facts.as_ref().map(|facts| facts.tag_base),
                    }
                },
                &mut memo,
                self.part.through.ordinal.saturating_add(1),
            )
            .await?;
        self.keep_pages(memo);
        let next = if let Some(found) = found {
            let Some(entry) = self.whole_turns(&range, vec![found]).await?.pop() else {
                return Ok(NumberLookup::Absent);
            };
            let entry = recount(entry);
            match block_with_number(&entry, number) {
                NumberLookup::Found(block) => {
                    return Ok(NumberLookup::Found(NumberedBlock { entry, block }))
                }
                NumberLookup::NumbersUnknown => return Ok(NumberLookup::NumbersUnknown),
                // A hole inside a known list belongs to that row, not to the following gap.
                NumberLookup::Absent
                    if highest_number(&entry).is_some_and(|last| number <= last) =>
                {
                    return Ok(NumberLookup::Absent)
                }
                NumberLookup::Absent => entry.ordinal.checked_add(1),
            }
        } else {
            Some(self.part.first)
        };
        // An archive can mark every lost row with the *upper* checkpoint. The search for
        // a base strictly below the number then stops before the stretch, even for its last
        // number. Only the next row's facts distinguish that case from an undone number.
        if let Some(next) = next.filter(|&n| self.pinned.head.start.is_some() && self.holds(n)) {
            if self
                .facts_back(next, 1)
                .await?
                .first()
                .is_some_and(|facts| {
                    facts.tag_base >= number && part_numbers(facts) == PartNumbers::Unknown
                })
            {
                return Ok(NumberLookup::NumbersUnknown);
            }
        }
        Ok(NumberLookup::Absent)
    }

    pub(super) async fn entry_by_call_key(
        &self,
        call_key: &str,
        carrier: Option<&str>,
    ) -> Result<CallLookup, SessionError> {
        if self.pinned.head.start.is_some() {
            return self.archived_call(call_key, carrier).await;
        }
        // Another session's index holds the calls it dispatched. Whether an imported call, or
        // one answered without being dispatched, had this key is written only on the messages.
        if carrier.is_some() {
            return Ok(CallLookup::NotIndexed);
        }
        let mut dispatched = Vec::new();
        self.place
            .visit_indexed(IdKind::CallKey, call_key, |seq, kept, record| {
                if let Record::ToolIntent(intent) = record {
                    if kept && idindex::names(record, IdKind::CallKey, call_key) {
                        dispatched.push((seq, intent.tool_call_id.clone()));
                    }
                }
                Ok(())
            })
            .await?;
        if dispatched.is_empty() {
            return Ok(CallLookup::NotIndexed);
        }
        for (seq, call_id) in dispatched {
            // The dispatch lies between the message that made the call and the call's result, and
            // both are sources of that message. A dispatch whose message a revert dropped, or
            // whose message isn't sealed yet, lies in no sealed turn: the model's own call id
            // couldn't tell that, because models repeat them.
            let Some(block) = self.range().block_before(seq).await? else {
                continue;
            };
            let made = (block.first..=block.last).find(|ordinal| {
                let Some(message) = block.conversation.window_message(*ordinal) else {
                    return false;
                };
                let turn = message.sources().first().zip(message.sources().last());
                turn.is_some_and(|(asked, answered)| *asked < seq && seq < *answered)
                    && message.held().is_some_and(|message| {
                        message.content.iter().any(|block| {
                            matches!(block, ContentBlock::ToolCall(call)
                                if call.tool_call_id == call_id)
                        })
                    })
            });
            if let Some(ordinal) = made {
                if let Some(entry) = self.entry(ordinal).await? {
                    return Ok(CallLookup::Found(Box::new(entry)));
                }
            }
        }
        Ok(CallLookup::NotInPart)
    }

    /// An archive's call, through the keys its seals filed. A miss is a real one: every sealed
    /// call is filed.
    async fn archived_call(
        &self,
        call_key: &str,
        carrier: Option<&str>,
    ) -> Result<CallLookup, SessionError> {
        let Some(root) = &self.pinned.head.id_index else {
            return Ok(CallLookup::NotInPart);
        };
        let key = self.place.key.frame_key();
        let index = IndexPages {
            backend: self.place.backend,
            addr: self.place.addr,
            session: self.place.head.session_id,
            key: &key,
        };
        let root: IndexRoot = index.read(root).await.map_err(SessionError::Index)?;
        let hash =
            idindex::archived_call_hash(&idindex::hash_key(self.place.key), carrier, call_key);
        let seqs = index
            .lookup(&root, &hash)
            .await
            .map_err(SessionError::Index)?;
        let range = self.range();
        let mut memo = self.take_pages();
        let mut found = BTreeSet::new();
        for seq in seqs {
            // A revert that dropped the message left its entry behind.
            let Some(block) = range.block_at(seq, &mut memo).await? else {
                continue;
            };
            let turn = block.records.iter().find_map(|(at, record)| match record {
                Record::TurnFacts(turn) if *at == seq => Some(turn),
                _ => None,
            });
            let turn = turn.ok_or_else(|| {
                SessionError::Fold(format!("no sealed call facts at record {seq}"))
            })?;
            if !self.holds(turn.ordinal) {
                continue;
            }
            // Two different keys can have one hash, so the record itself has to name the call.
            let named = turn
                .calls
                .iter()
                .filter(|call| call.call_key == call_key && call.carrier.as_deref() == carrier)
                .count();
            if named > 1 {
                return Err(repeated(call_key));
            }
            if named == 1 {
                found.insert(turn.ordinal);
            }
        }
        self.keep_pages(memo);
        match one(found, call_key)? {
            Some(ordinal) => Ok(self
                .entry(ordinal)
                .await?
                .map_or(CallLookup::NotInPart, |entry| {
                    CallLookup::Found(Box::new(entry))
                })),
            None => Ok(CallLookup::NotInPart),
        }
    }

    /// Every call of the part, from its messages: a read of the whole part.
    pub(super) async fn all_calls(&self) -> Result<CallMap, SessionError> {
        let mut calls = CallMap::new();
        let mut from = self.part.first;
        while self.holds(from) {
            let entries = self
                .entries(from, PageDirection::Forward, SCAN_ENTRIES)
                .await?;
            let Some(last) = entries.last() else {
                break;
            };
            from = last.ordinal + 1;
            for entry in &entries {
                for call in entry.state.turn.iter().flat_map(|turn| &turn.calls) {
                    let carrier = call.carrier.as_deref().map(str::to_owned);
                    calls
                        .entry((carrier, call.call_key.clone()))
                        .or_default()
                        .insert(entry.ordinal);
                }
            }
        }
        Ok(calls)
    }

    pub(super) async fn media(
        &self,
        ordinal: u64,
        block: usize,
        part: Option<usize>,
    ) -> Result<Option<PartMedia>, SessionError> {
        if !self.holds(ordinal) {
            return Ok(None);
        }
        let mut memo = self.take_pages();
        let folded = self.range().block_of(ordinal, &mut memo).await?;
        self.keep_pages(memo);
        let window = folded.conversation.window_message(ordinal);
        let reference = window
            .and_then(|message| message.held())
            .and_then(|message| message.content.get(block))
            .and_then(|content| match (content, part) {
                (ContentBlock::Media(media), None) => Some(media),
                (ContentBlock::ToolResult(result), Some(part)) => match &result.output {
                    ToolOutput::Parts { parts } => match parts.get(part) {
                        Some(ToolOutputPart::Media { media }) => Some(media),
                        _ => None,
                    },
                    _ => None,
                },
                _ => None,
            });
        let Some(reference) = reference.cloned() else {
            return Ok(None);
        };
        // The records that placed this very message say where its bytes are.
        let sources = window.map_or(&[][..], |message| message.sources());
        let object = folded
            .records
            .iter()
            .filter(|(seq, _)| sources.contains(seq))
            .flat_map(|(_, record)| record_objects(record))
            .find(|(sha256, _)| *sha256 == reference.sha256)
            .map(|(_, object)| object);
        let bytes = match object {
            Some(object) => {
                let name = object_name(
                    self.place.key,
                    &object.log,
                    &object.generation,
                    object.seq,
                    &reference.sha256,
                );
                let (backend, addr, key) = (self.place.backend, self.place.addr, self.place.key);
                Some(read_object(backend, addr, key, name, &reference, None).await?)
            }
            None => None,
        };
        Ok(Some(PartMedia { reference, bytes }))
    }

    pub(super) async fn tool_output(
        &self,
        ordinal: u64,
        block: usize,
    ) -> Result<Option<ToolResult>, SessionError> {
        let entry = self.entry(ordinal).await?;
        Ok(
            entry.and_then(|entry| match entry.message.content.get(block) {
                Some(ContentBlock::ToolResult(result)) => Some(result.clone()),
                _ => None,
            }),
        )
    }
}

/// The one message that carries a call. A key names one call, so a second message with it means
/// that nothing says which was asked for.
pub(super) fn one(found: BTreeSet<u64>, call_key: &str) -> Result<Option<u64>, SessionError> {
    if found.len() > 1 {
        return Err(repeated(call_key));
    }
    Ok(found.first().copied())
}

fn repeated(call_key: &str) -> SessionError {
    SessionError::Fold(format!("call key {call_key} names more than one call"))
}

/// The reason for a failed read of sealed history. What isn't named here failed a check: the
/// stored history isn't what its writer stored.
pub(super) fn refused(error: SessionError) -> PartError {
    match error {
        SessionError::Backend(error)
        | SessionError::Directory(DirectoryError::Backend(error))
        | SessionError::Index(IndexError::Backend(error)) => storage(error),
        SessionError::Head(error) => no_head(error),
        SessionError::UnsupportedImportedDisplay => PartError::Unsupported,
        SessionError::Checkpoint(error) | SessionError::Segment(SegmentError::Decode(error)) => {
            undecoded(&error)
        }
        _ => PartError::Damaged,
    }
}

pub(super) fn storage(error: BackendError) -> PartError {
    match error {
        // A read of bytes the file should hold ran past its end: the file was cut short.
        BackendError::Io(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => {
            PartError::Damaged
        }
        BackendError::Io(_) => PartError::Io,
        error if error.restore_key_absent() => PartError::KeyUnavailable,
        BackendError::Corrupt(_) | BackendError::Fenced | BackendError::NoSuchLog => {
            PartError::Damaged
        }
    }
}

pub(super) fn no_head(error: HeadError) -> PartError {
    match error {
        HeadError::NoKey | HeadError::NotLoaded | HeadError::Unwrap(UnwrapError::NotLoaded) => {
            PartError::KeyUnavailable
        }
        HeadError::Format(_) | HeadError::UnsupportedFeature(_) => PartError::Unsupported,
        HeadError::Decode(error) => undecoded(&error),
        HeadError::Malformed | HeadError::Authentication | HeadError::Unwrap(_) => {
            PartError::Damaged
        }
    }
}

/// A newer writer's field or variant is told apart from bytes that no writer wrote.
fn undecoded(error: &DecodeError) -> PartError {
    match error.kind {
        DecodeErrorKind::MustUnderstand { .. } | DecodeErrorKind::UnknownVariant(_) => {
            PartError::Unsupported
        }
        _ => PartError::Damaged,
    }
}
