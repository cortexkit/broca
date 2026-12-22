//! Range reads shared by a folded session and a parked page's pinned storage reader.

use super::*;
use crate::directory::PageMemo;
use crate::record::EntryFacts;
use crate::session::stored::{read_block, read_layout, Place};
use crate::session::StoredLedger;

mod batch;
use batch::BlockBatch;

type BlockFacts = Arc<[(u64, Arc<EntryFacts>)]>;

/// A batch seeks announcing seqs in order. Keep the facts from a few adjacent blocks so that
/// candidates in the same block (including announcements just before it) share the decode.
/// Other records can be dropped as soon as the block is decoded.
#[derive(Default)]
pub(super) struct FactsLookup {
    pub(super) pages: PageMemo,
    recent: std::collections::VecDeque<(String, usize, BlockFacts)>,
}

impl FactsLookup {
    pub(super) fn with_pages(pages: PageMemo) -> Self {
        Self {
            pages,
            recent: Default::default(),
        }
    }
}

pub(super) struct SealedRange<'a, B: SessionBackend> {
    place: Place<'a, B>,
    rules: SealedConversation,
    window: u64,
    session: Option<&'a Session<B>>,
}

impl<'a, B: SessionBackend> SealedRange<'a, B> {
    pub(super) fn folded(session: &'a Session<B>) -> Self {
        Self {
            place: session.place(),
            rules: session.sealed_conversation(),
            window: session.conversation.window_start(),
            session: Some(session),
        }
    }

    fn stored(ledger: &'a StoredLedger<B>, rules: SealedConversation, window: u64) -> Self {
        Self {
            place: ledger.place(),
            rules,
            window,
            session: None,
        }
    }

    async fn layout(
        &self,
        object: &str,
        key: &crate::frame::FrameKey,
    ) -> Result<Option<Arc<SegmentLayout>>, SessionError> {
        match self.session {
            Some(session) => session.sealed_layout(object, key).await,
            None => read_layout(self.place.backend, self.place.addr, object, key)
                .await
                .map(|layout| layout.map(Arc::new)),
        }
    }

    pub(super) async fn scan(
        &self,
        from: u64,
        limit: usize,
        memo: &mut PageMemo,
    ) -> Result<(Vec<StoredEntry>, u64), SessionError> {
        let next = from.max(self.place.head.first_ordinal());
        if next >= self.window || limit == 0 {
            return Ok((Vec::new(), next));
        }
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
                for (_, record) in records.into_iter().filter(|(seq, _)| entry.keeps(*seq)) {
                    conversation
                        .apply(&record)
                        .map_err(|e| SessionError::Fold(format!("conversation: {e:?}")))?;
                }
                let read =
                    window_entries(&conversation, next, limit - out.len()).map_err(not_held)?;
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

    pub(super) async fn facts_ordinal(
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
    pub(super) async fn join_split_turns(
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
}

/// Whether an import placed the entry. The facts of every other row name the run that placed it
/// or say that a model step wrote it. A row without facts is not taken for an imported one.
fn imported(entry: &StoredEntry) -> bool {
    let facts = entry.state.facts.as_ref();
    facts.is_some_and(|facts| !facts.native && facts.run_id.is_none())
}

impl<B: SessionBackend> StoredLedger<B> {
    /// Where the pinned session starts in the original conversation, as
    /// [`Session::session_start`] returns it.
    pub fn session_start(&self) -> Option<crate::head::SessionStart> {
        self.place().head.start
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
        let range = SealedRange::stored(self, rules, window);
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
        let range = SealedRange::stored(self, rules, window);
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
        let first = self.place().head.first_ordinal();
        let Some(ordinal) = ordinal.filter(|ordinal| (first..window).contains(ordinal)) else {
            return Ok(None);
        };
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
