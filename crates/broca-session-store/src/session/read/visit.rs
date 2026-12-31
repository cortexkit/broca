//! Blockwise record reads, without collecting the decoded history.

use super::*;

impl<B: SessionBackend> Session<B> {
    /// Walk a stopped chat's complete ledger batches before replacing it. A torn
    /// append above the synced length cannot contain an accepted send: sends are
    /// acknowledged only after syncing. Require the same file length and complete
    /// end as at open; the caller checks the source bytes under the replacement lock.
    pub async fn visit_complete_ledger(
        &self,
        visit: impl FnMut(&Record),
    ) -> Result<(), SessionError> {
        self.visit_ledger(true, visit).await
    }

    /// A move export must end at a complete batch; it carries transcript as well as sends.
    pub(in crate::session) async fn visit_intact_ledger(
        &self,
        visit: impl FnMut(&Record),
    ) -> Result<(), SessionError> {
        self.visit_ledger(false, visit).await
    }

    async fn visit_ledger(
        &self,
        allow_torn_end: bool,
        mut visit: impl FnMut(&Record),
    ) -> Result<(), SessionError> {
        self.storage_read()?;
        let mut last = 0;
        self.visit_sealed_with(0, u64::MAX, &[Stream::Ledger], None, true, |seq, record| {
            visit(&record);
            last = seq;
        })
        .await?;
        // A seal may leave copies of older records in the open log.
        let complete_end = self.position().len;
        let file_len = self.viewed_log_len.unwrap_or(complete_end);
        let log = self
            .place()
            .visit_open_batches_at_len(Some(file_len), |batch| {
                for (seq, record) in &batch.records {
                    if *seq > last && record.stream() == Stream::Ledger {
                        visit(record);
                    }
                }
            })
            .await?;
        if log.complete_through != complete_end
            || (!allow_torn_end && !matches!(log.end, crate::log::LogEnd::Clean))
        {
            return Err(SessionError::Fold(
                "the outgoing chat ledger is incomplete or changed".into(),
            ));
        }
        Ok(())
    }

    /// Visits the kept records of the ledger segments, transcript segments, then the open log.
    /// Sequence numbers can interleave between these streams. A visitor must not publish its
    /// results until the read succeeds: later blocks can still fail integrity checks.
    pub async fn visit_records(&self, visit: impl FnMut(u64, &Record)) -> Result<(), SessionError> {
        self.visit_selected_records(None, visit).await
    }

    pub(in crate::session) async fn visit_selected_records(
        &self,
        select: Option<fn(u32) -> bool>,
        mut visit: impl FnMut(u64, &Record),
    ) -> Result<(), SessionError> {
        if self.place().sealed_reach(0) {
            self.storage_read()?;
            self.scan_sealed(0, u64::MAX, select, |seq, record| visit(seq, &record))
                .await?;
        }
        if let Some(records) = self.reads_kept().then(|| self.kept.whole()).flatten() {
            for (seq, record) in records {
                if select.is_none_or(|select| select(record.kind())) {
                    visit(*seq, record);
                }
            }
        } else {
            self.storage_read()?;
            self.place()
                .visit_open_batches(|batch| {
                    for (seq, record) in &batch.records {
                        if select.is_none_or(|select| select(record.kind())) {
                            visit(*seq, record);
                        }
                    }
                })
                .await?;
        }
        Ok(())
    }

    /// Visits the sealed records of `first` through `last` whose kind `select` accepts, letting
    /// other tasks run before each block (see [`yield_once`]). For a scan that may read
    /// the whole history. It never completes in a single poll, so a read answered from memory
    /// can't use it.
    pub(in crate::session) async fn scan_sealed(
        &self,
        first: u64,
        last: u64,
        select: Option<fn(u32) -> bool>,
        visit: impl FnMut(u64, Record),
    ) -> Result<(), SessionError> {
        let streams = [Stream::Ledger, Stream::Transcript];
        self.visit_sealed_with(first, last, &streams, select, true, visit)
            .await
    }

    /// Visits the sealed records of `first` through `last` in `streams`. It yields to no other
    /// task, so over a backend that answers at once it completes in a single poll, which small
    /// reads answered between a writer's commands rely on.
    pub(in crate::session) async fn visit_sealed(
        &self,
        first: u64,
        last: u64,
        streams: &[Stream],
        visit: impl FnMut(u64, Record),
    ) -> Result<(), SessionError> {
        self.visit_sealed_with(first, last, streams, None, false, visit)
            .await
    }

    /// [`Self::visit_sealed`], decoding only the records of the kinds `select` accepts.
    pub(in crate::session) async fn visit_sealed_with(
        &self,
        first: u64,
        last: u64,
        streams: &[Stream],
        select: Option<fn(u32) -> bool>,
        yields: bool,
        mut visit: impl FnMut(u64, Record),
    ) -> Result<(), SessionError> {
        let key = self.key.frame_key();
        let pages = Pages {
            backend: &self.backend,
            addr: &self.addr,
            session: self.head.session_id,
            key: &key,
            fanout: crate::directory::FANOUT,
        };
        for stream in streams {
            let dir = match stream {
                Stream::Ledger => &self.head.ledger_dir,
                Stream::Transcript => &self.head.transcript_dir,
            };
            if dir.as_ref().is_none_or(|root| root.last_seq < first) {
                continue;
            }
            for entry in pages
                .entries_between(dir.as_ref(), first, last)
                .await
                .map_err(SessionError::Directory)?
            {
                let layout = self
                    .sealed_layout(&entry.object, &key)
                    .await?
                    .ok_or_else(|| {
                        SessionError::Fold(format!(
                            "the directory names a missing segment {}",
                            entry.object
                        ))
                    })?;
                let blocks = &layout.index.blocks;
                for position in 0..blocks.len() {
                    // A block whose successor starts at or before `first` ends before it, and a
                    // block that starts after `last` holds nothing in the range.
                    if blocks
                        .get(position + 1)
                        .is_some_and(|next| next.first_seq <= first)
                        || blocks[position].first_seq > last
                    {
                        continue;
                    }
                    if yields {
                        yield_once().await;
                    }
                    let records = if let Some(select) = select {
                        let (offset, len) =
                            layout.block_span(position).map_err(SessionError::Segment)?;
                        let sealed = self
                            .backend
                            .get_object_range(&self.addr, &entry.object, offset..offset + len)
                            .await?
                            .ok_or_else(|| {
                                SessionError::Fold(format!(
                                    "sealed segment {} is missing",
                                    entry.object
                                ))
                            })?;
                        layout
                            .selected_block(
                                position,
                                &sealed,
                                &key,
                                entry.object.as_bytes(),
                                select,
                            )
                            .map_err(SessionError::Segment)?
                    } else {
                        self.sealed_block(&entry.object, &layout, position, &key)
                            .await?
                    };
                    for (seq, record) in records {
                        if (first..=last).contains(&seq) && entry.keeps(seq) {
                            visit(seq, record);
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

/// Gives the thread back to the runtime once, so other tasks waiting for it run first.
///
/// The backend on disk reads files without ever waiting, so a scan of a long history would
/// otherwise keep its thread for as long as it takes, many seconds, and a task that only this
/// thread can run next would wait for all of it: a runtime may reserve the task a thread woke
/// last for that thread. Once per block is enough, because a block is little work: at most about
/// [`crate::segment::BLOCK_TARGET`] encoded bytes (16 KiB) to read, decrypt and decode, or a
/// single group of records when that alone is larger. It costs one poll.
async fn yield_once() {
    let mut yielded = false;
    std::future::poll_fn(|context| {
        if yielded {
            return std::task::Poll::Ready(());
        }
        yielded = true;
        context.waker().wake_by_ref();
        std::task::Poll::Pending
    })
    .await
}
