//! Ordinal pages that stop growing once they are full.

use broca_session_store::session::SEALED_ENTRIES_IN_MEMORY;

use super::*;

/// The page `full_request` asks for, a read of the entries after a number, which it asks for in
/// full and without a byte cap. `finish` counts a page's tokens and cuts it to what the caller
/// asked for.
///
/// Without a byte cap (`has_byte_cap`) the whole page is read before it is finished. With one the
/// page grows a step at a time until the bytes are full, the count limit is reached or nothing
/// follows: an entry can be large, so the entries up to the count limit can be many times what
/// the page has room for. A page ends before the first entry that doesn't fit, and each entry is
/// counted alone, so the page is the one that all of those entries would have made.
///
/// `in_memory` says that an open actor serves the page, which reads small steps only.
pub(super) async fn after<B: SessionBackend>(
    session: &Session<B>,
    full_request: &ReadRequest,
    has_byte_cap: bool,
    in_memory: bool,
    finish: impl Fn(ReadPage) -> ReadPage,
) -> Result<ReadPage, String> {
    let Select::After {
        after_ordinal,
        limit,
    } = full_request.select
    else {
        unreachable!("only ordinal pages use the chunked reader");
    };
    let _timing = broca_session_store::metrics::Phase::EntriesPage
        .start()
        .with_session(|| Some(session.address().0.clone()));
    let served = Served::of(session);
    let total = count_with_lookahead(limit);
    let mut from = page_start(after_ordinal.unwrap_or(0).saturating_add(1), served.first);
    let mut entries: Vec<Entry> = Vec::new();
    let mut stored_step = CAPPED_ENTRIES_FIRST;
    loop {
        let step_end = match (has_byte_cap, in_memory) {
            (false, _) => total,
            (true, true) => total.min(entries.len() + SEALED_ENTRIES_IN_MEMORY),
            (true, false) => total.min(stored_step),
        };
        stored_step = stored_step.saturating_mul(4);
        let count = if in_memory {
            session
                .compaction_page_chunk_size(entries.len(), Some(step_end))
                .map_err(|error| format!("{error:?}"))?
        } else {
            step_end - entries.len()
        };
        let stored = crate::store_read::served_compaction_entries(session, from, count)
            .await
            .map_err(|error| format!("{error:?}"))?;
        let stored = broca_session_loop::entries::join_split_turns(session, stored)
            .await
            .map_err(|error| format!("{error:?}"))?;
        let exhausted = stored.len() < count
            || stored
                .last()
                .is_some_and(|last| last.ordinal >= served.newest);
        for entry in &stored {
            entries.push(project(entry)?);
        }

        let whole = exhausted || entries.len() == total;
        if whole || has_byte_cap {
            // The entry past the count limit only says that the page goes on.
            let listed = &entries[..entries.len().min(total - 1)];
            let mut page = ReadPage::new(listed.to_vec(), Head::new());
            page.next_after = listed
                .last()
                .filter(|_| listed.len() < entries.len())
                .map(|last| last.ordinal);
            let mut page = finish(page);
            if whole || page.entries.len() < listed.len() {
                page.head = entries_head(session, served, entries.last()).await?;
                return Ok(page);
            }
        }
        from = entries.last().expect("a full batch has entries").ordinal + 1;
    }
}
