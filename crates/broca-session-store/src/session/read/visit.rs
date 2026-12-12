//! Blockwise record reads, without collecting the decoded history.

use super::*;

impl<B: SessionBackend> Session<B> {
    /// Visits the kept records of the ledger segments, transcript segments, then the open log.
    /// Sequence numbers can interleave between these streams. A visitor must not publish its
    /// results until the read succeeds: later blocks can still fail integrity checks.
    pub async fn visit_records(
        &self,
        mut visit: impl FnMut(u64, &Record),
    ) -> Result<(), SessionError> {
        if self.place().sealed_reach(0) {
            self.storage_read()?;
            self.visit_sealed(
                0,
                u64::MAX,
                &[Stream::Ledger, Stream::Transcript],
                |seq, record| {
                    visit(seq, &record);
                },
            )
            .await?;
        }
        if let Some(records) = self.reads_kept().then(|| self.kept.whole()).flatten() {
            for (seq, record) in records {
                visit(*seq, record);
            }
        } else {
            self.storage_read()?;
            self.place()
                .visit_open_batches(|batch| {
                    for (seq, record) in &batch.records {
                        visit(*seq, record);
                    }
                })
                .await?;
        }
        Ok(())
    }

    pub(super) async fn visit_sealed(
        &self,
        first: u64,
        last: u64,
        streams: &[Stream],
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
                    for (seq, record) in self
                        .sealed_block(&entry.object, &layout, position, &key)
                        .await?
                    {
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
