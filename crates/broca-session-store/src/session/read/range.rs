//! Range reads shared by a folded session, a parked page's pinned storage reader and the reader of
//! a sealed part.

use super::*;
use crate::directory::PageMemo;
use crate::record::EntryFacts;
use crate::session::stored::{read_block, read_layout, Place};
use crate::session::{StoredLedger, StoredRecords};

mod batch;
use batch::BlockBatch;

type BlockFacts = Arc<[(u64, Arc<EntryFacts>)]>;

/// A batch seeks announcing seqs in order. Keep the facts from a few adjacent blocks so that
/// candidates in the same block (including announcements just before it) share the decode.
/// Other records can be dropped as soon as the block is decoded.
#[derive(Default)]
pub(in crate::session) struct FactsLookup {
    pub(in crate::session) pages: PageMemo,
    recent: std::collections::VecDeque<(String, usize, BlockFacts)>,
}

impl FactsLookup {
    pub(in crate::session) fn with_pages(pages: PageMemo) -> Self {
        Self {
            pages,
            recent: Default::default(),
        }
    }
}

pub(in crate::session) struct SealedRange<'a, B: SessionBackend> {
    place: Place<'a, B>,
    rules: SealedConversation,
    window: u64,
    session: Option<&'a Session<B>>,
    /// Nothing at or after `window` may be read: the range belongs to a sealed part, whose
    /// segments and open log can hold later messages.
    ends: bool,
}

/// One sealed block, folded.
pub(in crate::session) struct FoldedBlock {
    /// The first and last ordinals the block places.
    pub(in crate::session) first: u64,
    pub(in crate::session) last: u64,
    /// The block's messages, each knowing the seqs of the records it came from.
    pub(in crate::session) conversation: Conversation,
    /// The block's records the branch keeps, in seq order.
    pub(in crate::session) records: Vec<(u64, Record)>,
}

impl<'a, B: SessionBackend> SealedRange<'a, B> {
    pub(super) fn folded(session: &'a Session<B>) -> Self {
        Self {
            place: session.place(),
            rules: session.sealed_conversation(),
            window: session.conversation.window_start(),
            session: Some(session),
            ends: false,
        }
    }

    fn stored(place: Place<'a, B>, rules: SealedConversation, window: u64) -> Self {
        Self {
            place,
            rules,
            window,
            session: None,
            ends: false,
        }
    }

    /// The messages before `window` as all there is to read. Segment layouts are kept with the
    /// place.
    pub(in crate::session) fn ending(
        place: Place<'a, B>,
        rules: SealedConversation,
        window: u64,
    ) -> Self {
        Self {
            place,
            rules,
            window,
            session: None,
            ends: true,
        }
    }

    async fn layout(
        &self,
        object: &str,
        key: &crate::frame::FrameKey,
    ) -> Result<Option<Arc<SegmentLayout>>, SessionError> {
        match self.session {
            Some(session) => session.sealed_layout(object, key).await,
            None if self.ends => self.place.layout(object, key).await.map(Some),
            None => read_layout(self.place.backend, self.place.addr, object, key)
                .await
                .map(|layout| layout.map(Arc::new)),
        }
    }

    /// The entries from ordinal `from` on, at most `limit` and all before the window, and the
    /// ordinal after the last one looked at.
    pub(in crate::session) async fn scan(
        &self,
        from: u64,
        limit: usize,
        memo: &mut PageMemo,
    ) -> Result<(Vec<StoredEntry>, u64), SessionError> {
        let next = from.max(self.place.head.first_ordinal());
        if next >= self.window || limit == 0 {
            return Ok((Vec::new(), next));
        }
        // A block can place messages at or after the window; those aren't this range's to give.
        let limit = limit.min(usize::try_from(self.window - next).unwrap_or(usize::MAX));
        // Reading a sealed block retains its conversation state across awaits. Keep that state
        // out of callers' futures, and allocate it only when the read reaches sealed history.
        Box::pin(self.scan_blocks(next, limit, memo)).await
    }

    async fn scan_blocks(
        &self,
        mut next: u64,
        limit: usize,
        memo: &mut PageMemo,
    ) -> Result<(Vec<StoredEntry>, u64), SessionError> {
        let mut out = Vec::new();
        let key = self.place.key.frame_key();
        let pages = Pages {
            backend: self.place.backend,
            addr: self.place.addr,
            session: self.place.head.session_id,
            key: &key,
            fanout: crate::directory::FANOUT,
        };
        // A request for all entries of a short transcript is still a small read.
        let batch_reads = limit >= 1024 && self.window - next >= 1024;
        while next < self.window && out.len() < limit {
            let sought = next;
            let damaged =
                || SessionError::Fold(format!("no sealed segment places message {sought}"));
            let entry = pages
                .find_ordinal_in(self.place.head.transcript_dir.as_ref(), next, memo)
                .await
                .map_err(SessionError::Directory)?
                .ok_or_else(damaged)?;
            let segment = self
                .layout(&entry.object, &key)
                .await?
                .ok_or_else(damaged)?;
            let mut position = segment.block_for_ordinal(next).ok_or_else(damaged)?;
            let mut batch: Option<BlockBatch> = None;
            // Read on through the segment's blocks while the page wants more.
            while position < segment.index.blocks.len() && next < self.window && out.len() < limit {
                let first = segment.index.blocks[position]
                    .first_ordinal
                    .expect("block_for_ordinal only answers when every block has an ordinal");
                let mut conversation = self.rules.empty();
                conversation.placed = first - 1;
                let records = if batch_reads {
                    if batch.as_ref().is_none_or(|batch| batch.end == position) {
                        let before = self
                            .window
                            .min(next.saturating_add((limit - out.len()) as u64));
                        batch = Some(
                            BlockBatch::read(
                                &self.place,
                                &entry.object,
                                &segment,
                                position,
                                before,
                            )
                            .await?,
                        );
                    }
                    batch
                        .as_ref()
                        .unwrap()
                        .block(&segment, position, &key, &entry.object)?
                } else {
                    read_block(
                        self.place.backend,
                        self.place.addr,
                        &entry.object,
                        &segment,
                        position,
                        &key,
                    )
                    .await?
                };
                let mut pruned = Vec::new();
                for (seq, record) in records.into_iter().filter(|(seq, _)| entry.keeps(*seq)) {
                    if holds_stubs(&record) {
                        pruned.push(seq);
                    }
                    conversation
                        .apply_at(Some(seq), &record)
                        .map_err(not_folded)?;
                }
                let mut read =
                    window_entries(&conversation, next, limit - out.len()).map_err(not_held)?;
                // A tool turn's results come from the same records as the message that called the
                // tools, but only that message had parts to remove.
                if !pruned.is_empty() {
                    for entry in &mut read {
                        if entry.message.role == broca_protocol::content::Role::Tool {
                            continue;
                        }
                        entry.pruned =
                            conversation
                                .window_message(entry.ordinal)
                                .is_some_and(|message| {
                                    message.sources().iter().any(|seq| pruned.contains(seq))
                                });
                    }
                }
                if let Some(last) = read.last() {
                    next = last.ordinal + 1;
                }
                out.extend(read);
                position += 1;
                // A block with only earlier messages advances to the next block.
                next = next.max(conversation.placed + 1);
            }
            if next == sought {
                return Err(damaged());
            }
        }
        Ok((out, next))
    }

    /// The facts of the messages `first` through `last` before the window, oldest first. No other
    /// record is decoded, so what the messages say isn't. Reads the blocks that hold them.
    pub(in crate::session) async fn facts(
        &self,
        first: u64,
        last: u64,
        memo: &mut PageMemo,
    ) -> Result<Vec<Arc<EntryFacts>>, SessionError> {
        let key = self.place.key.frame_key();
        let pages = self.pages(&key);
        let first = first.max(self.place.head.first_ordinal());
        let last = last.min(self.window.saturating_sub(1));
        let mut found = Vec::new();
        let mut next = first;
        while next <= last {
            let damaged = || SessionError::Fold(format!("no sealed segment places message {next}"));
            let segment = pages
                .find_ordinal_in(self.place.head.transcript_dir.as_ref(), next, memo)
                .await
                .map_err(SessionError::Directory)?
                .ok_or_else(damaged)?;
            let layout = self.present_layout(&segment, &key).await?;
            let blocks = &layout.index.blocks;
            let mut position = layout.block_for_ordinal(next).unwrap_or(0);
            while blocks
                .get(position)
                .is_some_and(|block| block.first_ordinal.is_none_or(|first| first <= last))
            {
                let batch =
                    BlockBatch::read(&self.place, &segment.object, &layout, position, last + 1)
                        .await?;
                for position in position..batch.end {
                    let select = |kind| kind == EntryFacts::KIND;
                    let records =
                        batch.selected(&layout, position, &key, &segment.object, select)?;
                    for (seq, record) in records {
                        if let Record::EntryFacts(facts) = record {
                            if segment.keeps(seq) && (first..=last).contains(&facts.ordinal) {
                                found.push(facts);
                            }
                        }
                    }
                }
                position = batch.end;
            }
            let end = segment.last_ordinal.filter(|end| *end >= next);
            next = end.ok_or_else(damaged)? + 1;
        }
        Ok(found)
    }

    pub(in crate::session) async fn facts_ordinal(
        &self,
        seq: u64,
        mid: &str,
        lookup: &mut FactsLookup,
    ) -> Result<Option<u64>, SessionError> {
        let key = self.place.key.frame_key();
        let pages = Pages {
            backend: self.place.backend,
            addr: self.place.addr,
            session: self.place.head.session_id,
            key: &key,
            fanout: crate::directory::FANOUT,
        };
        let mut read = 0;
        let mut seek = seq;
        while let Some(entry) = pages
            .first_at_or_after_in(
                self.place.head.transcript_dir.as_ref(),
                seek,
                &mut lookup.pages,
            )
            .await
            .map_err(SessionError::Directory)?
        {
            let segment = self.layout(&entry.object, &key).await?.ok_or_else(|| {
                SessionError::Fold(format!("directory names a missing segment for {seq}"))
            })?;
            // Blocks before the one holding `seq` hold nothing at or after it.
            let start = segment.block_for_seq(seq).unwrap_or(0);
            for position in start..segment.index.blocks.len() {
                let facts = self
                    .block_facts(&entry.object, &segment, position, &key, lookup)
                    .await?;
                let from = facts.partition_point(|(at, _)| *at < seq);
                for (at, facts) in &facts[from..] {
                    if !entry.keeps(*at) {
                        continue;
                    }
                    if *at == seq || facts.mid == mid {
                        return Ok(Some(facts.ordinal));
                    }
                    read += 1;
                    if read == ANNOUNCED_FACTS_READ {
                        return Ok(None);
                    }
                }
            }
            let Some(next) = entry.last_seq.checked_add(1) else {
                break;
            };
            seek = next;
        }
        Ok(None)
    }

    async fn block_facts(
        &self,
        object: &str,
        layout: &SegmentLayout,
        position: usize,
        key: &crate::frame::FrameKey,
        lookup: &mut FactsLookup,
    ) -> Result<BlockFacts, SessionError> {
        if let Some((_, _, facts)) = lookup
            .recent
            .iter()
            .find(|(name, block, _)| name == object && *block == position)
        {
            return Ok(Arc::clone(facts));
        }
        let facts: BlockFacts = read_block(
            self.place.backend,
            self.place.addr,
            object,
            layout,
            position,
            key,
        )
        .await?
        .into_iter()
        .filter_map(|(seq, record)| match record {
            Record::EntryFacts(facts) => Some((seq, facts)),
            _ => None,
        })
        .collect();
        if lookup.recent.len() == 4 {
            lookup.recent.pop_front();
        }
        lookup
            .recent
            .push_back((object.into(), position, Arc::clone(&facts)));
        Ok(facts)
    }
    /// Imported tool results can live outside their assistant's block. Keep the joined turn even
    /// when its results are beyond the selected range.
    ///
    /// An imported row of an archive session needs no such look: its result rows are sealed in
    /// its own block, so a tool row after it is already its `next`, and without one its calls
    /// were answered on the row itself or by a user row, or have a stored reason.
    pub(in crate::session) async fn join_split_turns(
        &self,
        mut entries: Vec<StoredEntry>,
    ) -> Result<Vec<StoredEntry>, SessionError> {
        let archive = self.place.head.start.is_some();
        for index in 0..entries.len() {
            let entry = &entries[index];
            if entry.open
                || (archive && imported(entry))
                || entry.next.is_some()
                || entry.ordinal >= self.window
                || !called_tools(&entry.message)
            {
                continue;
            }
            let ordinal = entry.ordinal + 1;
            let next = match entries
                .get(index + 1)
                .filter(|next| next.ordinal == ordinal)
            {
                Some(next) => Some(Arc::clone(&next.message)),
                None => {
                    let following = match self.session {
                        Some(session) => session.unjoined_entries(ordinal, 1).await?,
                        None if ordinal < self.window => {
                            self.scan(ordinal, 1, &mut PageMemo::default()).await?.0
                        }
                        None if self.ends => continue,
                        None => {
                            return Err(SessionError::Fold(
                                "split tool turn needs the open window".into(),
                            ))
                        }
                    };
                    following
                        .into_iter()
                        .find(|next| next.ordinal == ordinal)
                        .map(|next| next.message)
                }
            };
            entries[index].next =
                next.filter(|next| next.role == broca_protocol::content::Role::Tool);
        }
        Ok(entries)
    }

    /// The last sealed entry before ordinal `end`, which is no higher than the window's first,
    /// whose numbering base, as `base` reads it, is below `tag` (see [`Session::tagged_entry`]).
    /// Directory pages are read through `memo`.
    ///
    /// In an archive session any entry may lack a base of the runner's, so a block may hold
    /// none. Such a block doesn't tell on which side the entry is. The search then reads the
    /// blocks after it one by one, up to one that holds a base; if there is none, the entry is
    /// before the first of these blocks. It never reads a block twice, but in an archive whose
    /// entries have no such base at all it reads half of the blocks or more.
    pub(in crate::session) async fn search_numbering(
        &self,
        tag: u64,
        base: impl Fn(&StoredEntry) -> Option<u64>,
        memo: &mut PageMemo,
        end: u64,
    ) -> Result<Option<StoredEntry>, SessionError> {
        let below = |entry: &StoredEntry| base(entry).is_some_and(|base| base < tag);
        let key = self.place.key.frame_key();
        let pages = self.pages(&key);
        let start = self.place.head.first_ordinal();
        let (mut low, mut high) = (start, end.saturating_sub(1));
        // The last entry below `tag` in the sealed segments searched so far, all before `low`.
        let mut found = None;
        // While the search passes over blocks without a base: the first ordinal of the first
        // of them, and the ordinal after the last one read.
        let mut blank: Option<(u64, u64)> = None;
        while low <= high {
            if let Some(session) = self.session {
                session.storage_read()?;
            }
            let middle = blank.map_or(low + (high - low) / 2, |(_, next)| next);
            let damaged =
                || SessionError::Fold(format!("no sealed segment places message {middle}"));
            let segment = pages
                .find_ordinal_in(self.place.head.transcript_dir.as_ref(), middle, memo)
                .await
                .map_err(SessionError::Directory)?
                .ok_or_else(damaged)?;
            let (first, last, entries) = self.block_entries_at(&segment, middle, &key).await?;
            let numbered: Vec<&StoredEntry> = entries
                .iter()
                .filter(|entry| entry.ordinal < end && base(entry).is_some())
                .collect();
            let passed = blank.take();
            let first_blank = passed.map_or(first, |(from, _)| from);
            match (numbered.first(), numbered.last()) {
                // The segment's first base is already at or past `tag`: look before it, and
                // before the blocks without a base that led here.
                (Some(earliest), _) if !below(earliest) => {
                    if first_blank <= start {
                        break;
                    }
                    high = first_blank - 1;
                }
                // Its last base is below `tag`: the entry is its last, or one after it.
                (_, Some(latest)) if below(latest) => {
                    found = Some((*latest).clone());
                    low = last + 1;
                }
                // The segment holds the change from below `tag` to past it.
                (Some(_), Some(_)) => {
                    return Ok(numbered
                        .into_iter()
                        .rev()
                        .find(|entry| below(entry))
                        .cloned());
                }
                // Outside an archive the entries without a base are the oldest ones, imported or
                // written before the field, so every entry that has one is after them.
                _ if self.place.head.start.is_none() => low = last + 1,
                // No block up to `high` holds a base: only those before can.
                _ if last >= high => {
                    if first_blank <= start {
                        break;
                    }
                    high = first_blank - 1;
                }
                _ => blank = Some((first_blank, last + 1)),
            }
        }
        Ok(found)
    }

    /// The entries the one block of sealed transcript segment `segment` that places ordinal
    /// `ordinal` puts on the session's branch, with the first and last ordinals that block
    /// places. Only that block is fetched, so a search probe costs one block, not a segment.
    /// A segment none of whose blocks places a message gives no entries over the segment's own
    /// ordinals.
    async fn block_entries_at(
        &self,
        segment: &crate::directory::DirEntry,
        ordinal: u64,
        key: &crate::frame::FrameKey,
    ) -> Result<(u64, u64, Vec<StoredEntry>), SessionError> {
        let Some(block) = self.block_placing(segment, ordinal, key).await? else {
            return Ok((
                segment.first_ordinal.unwrap_or(ordinal),
                segment.last_ordinal.unwrap_or(ordinal),
                Vec::new(),
            ));
        };
        let entries =
            window_entries(&block.conversation, block.first, usize::MAX).map_err(not_held)?;
        Ok((block.first, block.last, entries))
    }

    /// The one block of sealed transcript segment `segment` that places ordinal `ordinal`,
    /// folded, or `None` when none of the segment's blocks places a message.
    async fn block_placing(
        &self,
        segment: &crate::directory::DirEntry,
        ordinal: u64,
        key: &crate::frame::FrameKey,
    ) -> Result<Option<FoldedBlock>, SessionError> {
        let layout = self.present_layout(segment, key).await?;
        // The last block whose first message is at or before `ordinal`; a block places the
        // ordinals from its first up to the next block's first.
        let mut placing = layout
            .index
            .blocks
            .iter()
            .enumerate()
            .filter(|(_, block)| block.first_ordinal.is_some())
            .map(|(position, _)| position);
        let Some(first) = placing.next() else {
            return Ok(None);
        };
        let position = placing
            .take_while(|position| {
                layout.index.blocks[*position]
                    .first_ordinal
                    .is_some_and(|first| first <= ordinal)
            })
            .last()
            .unwrap_or(first);
        self.fold_block(segment, &layout, position, key)
            .await
            .map(Some)
    }

    async fn present_layout(
        &self,
        segment: &crate::directory::DirEntry,
        key: &crate::frame::FrameKey,
    ) -> Result<Arc<SegmentLayout>, SessionError> {
        self.layout(&segment.object, key).await?.ok_or_else(|| {
            SessionError::Fold(format!("sealed segment {} is missing", segment.object))
        })
    }

    /// Block `position` of `segment`, which places a message, read and folded on its own.
    async fn fold_block(
        &self,
        segment: &crate::directory::DirEntry,
        layout: &SegmentLayout,
        position: usize,
        key: &crate::frame::FrameKey,
    ) -> Result<FoldedBlock, SessionError> {
        let blocks = &layout.index.blocks;
        let first = blocks[position].first_ordinal.ok_or_else(|| {
            SessionError::Fold(format!(
                "a block of sealed segment {} names no first message",
                segment.object
            ))
        })?;
        let last = blocks[position + 1..]
            .iter()
            .find_map(|block| block.first_ordinal)
            .or_else(|| segment.last_ordinal.map(|last| last.saturating_add(1)))
            .map_or(first, |next| next.saturating_sub(1));
        let mut conversation = self.rules.empty();
        conversation.placed = first.saturating_sub(1);
        let mut records = read_block(
            self.place.backend,
            self.place.addr,
            &segment.object,
            layout,
            position,
            key,
        )
        .await?;
        records.retain(|(seq, _)| segment.keeps(*seq));
        for (seq, record) in &records {
            conversation
                .apply_at(Some(*seq), record)
                .map_err(not_folded)?;
        }
        Ok(FoldedBlock {
            first,
            last,
            conversation,
            records,
        })
    }

    /// The block that places message `ordinal`, folded. The transcript directory places every
    /// message before the window, so a miss is damage.
    pub(in crate::session) async fn block_of(
        &self,
        ordinal: u64,
        memo: &mut PageMemo,
    ) -> Result<FoldedBlock, SessionError> {
        let damaged = || SessionError::Fold(format!("no sealed segment places message {ordinal}"));
        let key = self.place.key.frame_key();
        let segment = self
            .pages(&key)
            .find_ordinal_in(self.place.head.transcript_dir.as_ref(), ordinal, memo)
            .await
            .map_err(SessionError::Directory)?
            .ok_or_else(damaged)?;
        self.block_placing(&segment, ordinal, &key)
            .await?
            .filter(|block| block.conversation.window_message(ordinal).is_some())
            .ok_or_else(damaged)
    }

    /// The block holding the branch's transcript record at `seq`, folded, or `None` when the
    /// branch no longer keeps that record: a revert ended the branch before it.
    pub(in crate::session) async fn block_at(
        &self,
        seq: u64,
        memo: &mut PageMemo,
    ) -> Result<Option<FoldedBlock>, SessionError> {
        let key = self.place.key.frame_key();
        let Some(segment) = self
            .pages(&key)
            .find_in(self.place.head.transcript_dir.as_ref(), seq, memo)
            .await
            .map_err(SessionError::Directory)?
        else {
            return Ok(None);
        };
        self.block_reaching(&segment, seq, &key).await.map(Some)
    }

    /// The block holding the branch's last transcript record before `seq`, folded, or `None`
    /// when no sealed transcript record comes before it.
    pub(in crate::session) async fn block_before(
        &self,
        seq: u64,
    ) -> Result<Option<FoldedBlock>, SessionError> {
        let key = self.place.key.frame_key();
        let Some(segment) = self
            .pages(&key)
            .find_before(self.place.head.transcript_dir.as_ref(), seq)
            .await
            .map_err(SessionError::Directory)?
        else {
            return Ok(None);
        };
        let last = segment.last_seq.min(seq.saturating_sub(1));
        self.block_reaching(&segment, last, &key).await.map(Some)
    }

    async fn block_reaching(
        &self,
        segment: &crate::directory::DirEntry,
        seq: u64,
        key: &crate::frame::FrameKey,
    ) -> Result<FoldedBlock, SessionError> {
        let layout = self.present_layout(segment, key).await?;
        let position = layout.block_for_seq(seq).ok_or_else(|| {
            SessionError::Fold(format!("no block holds sealed transcript record {seq}"))
        })?;
        self.fold_block(segment, &layout, position, key).await
    }

    fn pages<'k>(&'k self, key: &'k crate::frame::FrameKey) -> Pages<'k, B> {
        Pages {
            backend: self.place.backend,
            addr: self.place.addr,
            session: self.place.head.session_id,
            key,
            fanout: crate::directory::FANOUT,
        }
    }
}

/// The session error for a sealed record that doesn't fold. Display facts this build can't read
/// are named apart: they come from a newer writer, not from damage.
fn not_folded(error: crate::fold::conversation::FoldError) -> SessionError {
    match error {
        crate::fold::conversation::FoldError::UnsupportedImportedDisplay => {
            SessionError::UnsupportedImportedDisplay
        }
        error => SessionError::Fold(format!("conversation: {error:?}")),
    }
}

/// Whether a seal removed opaque parts from the message of `record` (see `crate::prune`).
fn holds_stubs(record: &Record) -> bool {
    match record {
        Record::Assistant(assistant) => !assistant.pruned.is_empty(),
        Record::Input(input) => !input.pruned.is_empty(),
        _ => false,
    }
}

/// Whether an import placed the entry. The facts of every other row name the run that placed it
/// or say that a model step wrote it. A row without facts is not taken for an imported one.
fn imported(entry: &StoredEntry) -> bool {
    let facts = entry.state.facts.as_ref();
    facts.is_some_and(|facts| !facts.native && facts.run_id.is_none())
}

impl<R: SessionBackend> StoredRecords<R> {
    /// [`Session::entries`] for sealed messages alone, read apart from the session's writer:
    /// `rules` and `window` are the session's when this pin was taken. The tool results of the
    /// last sealed message can be in the open window, which this pin doesn't read, so asking for
    /// that message when they are is refused.
    pub async fn sealed_entries(
        &self,
        rules: SealedConversation,
        window: u64,
        from: u64,
        limit: usize,
    ) -> Result<Vec<StoredEntry>, SessionError> {
        let range = SealedRange::stored(self.place(), rules, window);
        let (entries, _) = range.scan(from, limit, &mut PageMemo::default()).await?;
        range.join_split_turns(entries).await
    }
}

impl<B: SessionBackend> StoredLedger<B> {
    /// Where the pinned session starts in the original conversation, as
    /// [`Session::session_start`] returns it.
    pub fn session_start(&self) -> Option<crate::head::SessionStart> {
        self.place().head.start
    }

    /// The number of the pinned session's first message, as [`Session::first_ordinal`] gives it.
    pub fn first_ordinal(&self) -> u64 {
        self.place().head.first_ordinal()
    }

    /// The highest part number before the pinned session's first message, as
    /// [`Session::tag_before`] gives it.
    pub fn tag_before(&self) -> u64 {
        self.place().head.tag_before()
    }

    /// The parts holding the chat's messages before the pinned session's first, as
    /// [`Session::earlier`] gives them.
    pub fn earlier(&self) -> &[crate::head::EarlierPart] {
        self.place().head.earlier()
    }

    /// Only a committed local position can reuse the closing actor's page facts.
    pub fn local_head(&self) -> Option<&crate::head::Head> {
        let head = self.place().head;
        matches!(head.residence, crate::head::Residence::Local(())).then_some(head)
    }

    /// Read a sealed ordinal range without loading the open log. `window` and `rules` must come
    /// from this pin's position. If a split tool turn needs the open window, the caller must use
    /// a full view instead of treating the results as absent. An imported row of an archive
    /// session never needs it.
    pub async fn sealed_entries(
        &self,
        rules: SealedConversation,
        window: u64,
        from: u64,
        limit: usize,
    ) -> Result<Vec<StoredEntry>, SessionError> {
        let range = SealedRange::stored(self.place(), rules, window);
        let (entries, _) = range.scan(from, limit, &mut PageMemo::default()).await?;
        range.join_split_turns(entries).await
    }

    /// Look up a run start through the sealed ledger index, without consulting the open log.
    pub async fn sealed_run_start(
        &self,
        run_id: &str,
    ) -> Result<Option<crate::record::RunStart>, SessionError> {
        self.place().find_indexed_run_start(run_id).await
    }

    /// Resolve a positional `m...` id or a native `g...` id (which names the record sequence
    /// that announced the message). An imported id or an open message may still resolve in
    /// the full view after a miss here.
    pub async fn sealed_message_ordinal(
        &self,
        rules: SealedConversation,
        window: u64,
        mid: &str,
    ) -> Result<Option<u64>, SessionError> {
        let range = SealedRange::stored(self.place(), rules, window);
        let ordinal = if let Some(seq) = minted_seq(mid) {
            range
                .facts_ordinal(seq, mid, &mut FactsLookup::default())
                .await?
        } else if let Some(rest) = mid.strip_prefix('m') {
            canonical_u64(rest.split_once('.').map_or(rest, |(_, digits)| digits))
                .and_then(|position| position.checked_add(1))
        } else {
            None
        };
        let Some(ordinal) = ordinal.filter(|ordinal| *ordinal < window) else {
            return Ok(None);
        };
        // Asked for a message before the session's first, the scan gives the first one, whose
        // number then differs.
        let (entries, _) = range.scan(ordinal, 1, &mut PageMemo::default()).await?;
        let matches = entries.first().is_some_and(|entry| {
            entry.ordinal == ordinal
                && match &entry.state.facts {
                    Some(facts) => facts.mid == mid,
                    None => mid
                        .strip_prefix('m')
                        .is_some_and(|rest| !rest.contains('.')),
                }
        });
        Ok(matches.then_some(ordinal))
    }
}
