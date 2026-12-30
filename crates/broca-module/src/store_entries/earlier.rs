//! `session.entries` for the messages of a chat's earlier parts.
//!
//! A page by number comes from the place its first message is in, and ends at the border with
//! `next_after`. A read by ids or by part numbers names messages anywhere in the chat, so its
//! page holds what every place has, in the chat's order.

use broca_core::compaction_v2::protocol::read::ReadName;
use broca_core::compaction_v2::protocol::COMPACTION_LIMITS_PROVIDES;
use broca_core::compaction_v2::views;
use broca_session_store::session::{NumberLookup, PageDirection, SessionError};

use super::*;
use crate::chat_parts::{closed_rows, Earlier, PartRows, Rows};
use crate::serve::ServeError;

/// How many entries the first step of a page with a byte cap and no count limit reads; each
/// further one reads four times as many.
const FIRST_STEP: usize = 64;

/// The page `request` asks for, or `None` when the session's own messages answer it whole.
/// `request` asks for full entries without a byte cap; `finish` counts a page's tokens and cuts
/// it to what the caller asked for, which `max_bytes` is part of.
pub(super) async fn page<B: SessionBackend>(
    session: &Session<B>,
    store: Option<&StoreRuntime>,
    caller: Option<&str>,
    request: &ReadRequest,
    max_bytes: Option<u64>,
    finish: &impl Fn(ReadPage) -> ReadPage,
) -> Result<Option<ReadPage>, Refusal> {
    let served = Served::of(session);
    match &request.select {
        Select::After {
            after_ordinal,
            limit,
        } => {
            let from = after_ordinal.unwrap_or(0).saturating_add(1);
            if from >= served.first && served.last_ordinal().is_some() {
                return Ok(None);
            }
            let Some(earlier) = Earlier::of(session, store).map_err(own)? else {
                return Ok(None);
            };
            let mut page = match earlier.holding(from) {
                Some(named) => {
                    let rows = earlier.open(named).await.map_err(refusal)?;
                    let limit = limit.map(|limit| usize::try_from(limit).unwrap_or(usize::MAX));
                    after(&rows, from, limit, served.newest, max_bytes, finish)
                        .await
                        .map_err(|_| refusal(rows.refused()))?
                }
                None => finish(ReadPage::new(Vec::new(), Head::new())),
            };
            page.head = head(session, served, earlier).await?;
            Ok(Some(page))
        }
        Select::Mids { mids } => {
            let own_entries = crate::store_read::served_compaction_entries_by_mid(session, mids)
                .await
                .map_err(own)?;
            let has = |mid: &String| {
                let facts = own_entries.iter().filter_map(|e| e.state.facts.as_ref());
                facts.into_iter().any(|facts| facts.mid == *mid)
            };
            let missing: Vec<&String> = mids.iter().filter(|mid| !has(mid)).collect();
            if missing.is_empty() {
                return Ok(None);
            }
            let Some(earlier) = Earlier::of(session, store).map_err(own)? else {
                return Ok(None);
            };
            let mut named = Named::default();
            for mid in missing {
                let found =
                    crate::chat_parts::ask_parts!(earlier, rows => by_mid(&rows, mid).await);
                named.take(ReadName::Mid(mid.clone()), found);
            }
            let page = named.page(
                session,
                store,
                caller,
                earlier,
                request,
                own_entries,
                finish,
            );
            page.await.map(Some)
        }
        Select::Tags { tags } => {
            let before = session.tag_before();
            if !tags.iter().any(|tag| *tag <= before) {
                return Ok(None);
            }
            let Some(earlier) = Earlier::of(session, store).map_err(own)? else {
                return Ok(None);
            };
            let mut named = Named::default();
            let mut lost = Vec::new();
            for tag in tags {
                if let Some(part) = earlier.numbering(*tag) {
                    match by_number(earlier, part, *tag).await {
                        Ok(NumberLookup::Found(entry)) => named.entries.push(entry),
                        Ok(NumberLookup::Absent) => {}
                        Ok(NumberLookup::NumbersUnknown) => lost.push(*tag),
                        Err(error) => named.take(ReadName::Tag(*tag), Err(error)),
                    }
                }
            }
            if !lost.is_empty() {
                return Err(Refusal::numbers_unknown(lost));
            }
            let own_entries = crate::store_read::served_compaction_entries_by_tag(session, tags)
                .await
                .map_err(own)?;
            let page = named.page(
                session,
                store,
                caller,
                earlier,
                request,
                own_entries,
                finish,
            );
            page.await.map(Some)
        }
        _ => Ok(None),
    }
}

/// What a read by names found in the earlier parts.
#[derive(Default)]
struct Named {
    entries: Vec<Entry>,
    /// The names that a part which can't be read may hold, and the first refusal.
    unanswered: Vec<ReadName>,
    refused: Option<ServeError>,
}

impl Named {
    fn take(&mut self, name: ReadName, found: Result<Option<Entry>, ServeError>) {
        match found {
            Ok(found) => self.entries.extend(found),
            Err(refused) => {
                self.unanswered.push(name);
                self.refused.get_or_insert(refused);
            }
        }
    }

    /// The page of these entries and the session's own, in the chat's order. Names that couldn't
    /// be looked up are listed for a provider that knows that member, and refuse the page
    /// otherwise: leaving them out would say that nobody has them.
    #[allow(clippy::too_many_arguments)]
    async fn page<B: SessionBackend>(
        self,
        session: &Session<B>,
        store: Option<&StoreRuntime>,
        caller: Option<&str>,
        earlier: Earlier<'_>,
        request: &ReadRequest,
        own_entries: Vec<StoredEntry>,
        finish: &impl Fn(ReadPage) -> ReadPage,
    ) -> Result<ReadPage, Refusal> {
        if let Some(refused) = self.refused {
            if !lists_unanswered(store, caller).await {
                return Err(refusal(refused));
            }
        }
        let own_entries = broca_session_loop::entries::join_split_turns(session, own_entries)
            .await
            .map_err(own)?;
        let mut entries = self.entries;
        for stored in &own_entries {
            entries.push(project(stored).map_err(internal)?);
        }
        entries.sort_by_key(|entry| entry.ordinal);
        entries.dedup_by_key(|entry| entry.ordinal);
        let mut page = finish(views::page(&entries, request, Head::new()));
        page.head = head(session, Served::of(session), earlier).await?;
        if !self.unanswered.is_empty() {
            page = page.with_unanswered(self.unanswered, true);
        }
        Ok(page)
    }
}

/// A provider that cannot read `numbers_unknown` would mistake parts whose numbers
/// were lost for parts that never had numbers.
pub(super) async fn check_number_support(
    store: Option<&StoreRuntime>,
    caller: Option<&str>,
) -> Result<(), Refusal> {
    let plane = store.and_then(|store| store.executor().compaction_plane());
    if let (Some(plane), Some(caller)) = (plane, caller) {
        if let broca_core::ProviderCapabilities::Declared(provides) =
            plane.provider_capabilities(caller).await
        {
            if broca_core::compaction_v2::protocol::provides_numbers_unknown(&provides) {
                return Ok(());
            }
        }
    }
    Err(Refusal::new(
        "numbers_unknown",
        "the provider cannot read entries with unknown part numbers",
        None,
    ))
}

/// Whether the provider `caller` said that it reads `unanswered`.
async fn lists_unanswered(store: Option<&StoreRuntime>, caller: Option<&str>) -> bool {
    let plane = store.and_then(|store| store.executor().compaction_plane());
    let (Some(plane), Some(caller)) = (plane, caller) else {
        return false;
    };
    match plane.provider_capabilities(caller).await {
        broca_core::ProviderCapabilities::Declared(provides) => provides
            .iter()
            .any(|declared| declared == COMPACTION_LIMITS_PROVIDES),
        _ => false,
    }
}

/// The page of `rows` from message `from`. `newest` is the chat's newest message.
async fn after(
    rows: &PartRows,
    from: u64,
    limit: Option<usize>,
    newest: u64,
    max_bytes: Option<u64>,
    finish: &impl Fn(ReadPage) -> ReadPage,
) -> Result<ReadPage, SessionError> {
    let end = rows.served().newest;
    // A page has an entry even when none is asked for.
    let limit = limit.map(|limit| limit.max(1));
    let mut step = max_bytes.map(|_| FIRST_STEP);
    let mut entries: Vec<Entry> = Vec::new();
    loop {
        let next = entries.last().map_or(from, |last| last.ordinal + 1);
        let left = limit.map(|limit| limit - entries.len());
        let count = [step, left].into_iter().flatten().min();
        let read = entries_of(rows, next, count.unwrap_or(usize::MAX)).await?;
        let nothing_read = read.is_empty();
        entries.extend(read);
        let last = entries.last().map_or(end, |last| last.ordinal);
        let mut page = ReadPage::new(entries.clone(), Head::new());
        page.next_after = (last < newest).then_some(last);
        let page = finish(page);
        let whole = nothing_read || last >= end || limit == Some(entries.len());
        if whole || page.entries.len() < entries.len() {
            return Ok(page);
        }
        step = step.map(|step| step.saturating_mul(4));
    }
}

/// Up to `count` entries of `rows` from message `from`, as `session.entries` serves them in full.
pub(crate) async fn entries_of(
    rows: &PartRows,
    from: u64,
    count: usize,
) -> Result<Vec<Entry>, SessionError> {
    let stored = rows
        .compaction_entries(from, PageDirection::Forward, count)
        .await?;
    projected(rows, &stored).await
}

pub(crate) async fn projected(
    rows: &PartRows,
    stored: &[StoredEntry],
) -> Result<Vec<Entry>, SessionError> {
    if rows.closed {
        let read = closed_rows::read(rows, stored).await?;
        return Ok(read.into_iter().map(|message| message.entry).collect());
    }
    let entries: Result<_, _> = stored.iter().map(project).collect();
    entries.map_err(SessionError::Fold)
}

async fn by_mid(rows: &PartRows, mid: &str) -> Result<Option<Entry>, SessionError> {
    let Some(stored) = rows.by_mid(mid).await? else {
        return Ok(None);
    };
    Ok(projected(rows, &[stored]).await?.pop())
}

/// The entry with part number `number`, which `named` gave if anybody did.
async fn by_number(
    earlier: Earlier<'_>,
    named: &broca_session_store::head::EarlierPart,
    number: u64,
) -> Result<NumberLookup<Entry>, ServeError> {
    let rows = earlier.open(named).await?;
    match rows
        .lookup_number(number)
        .await
        .map_err(|_| rows.refused())?
    {
        NumberLookup::Found((ordinal, _)) => entries_of(&rows, ordinal, 1)
            .await
            .map_err(|_| rows.refused())?
            .pop()
            .map(NumberLookup::Found)
            .ok_or_else(|| rows.refused()),
        NumberLookup::Absent => Ok(NumberLookup::Absent),
        NumberLookup::NumbersUnknown => Ok(NumberLookup::NumbersUnknown),
    }
}

/// The head of a page: the chat's newest entry, which is the last part's when the session holds
/// no message yet.
async fn head<B: SessionBackend>(
    session: &Session<B>,
    served: Served,
    earlier: Earlier<'_>,
) -> Result<Head, Refusal> {
    let mut head = entries_head(session, served, None)
        .await
        .map_err(internal)?;
    if head.newest.is_none() {
        let rows = earlier.open(earlier.newest()).await.map_err(refusal)?;
        let last = entries_of(&rows, rows.served().newest, 1).await;
        let last = last.map_err(|_| refusal(rows.refused()))?;
        head.newest = last.last().map(cursor);
    }
    Ok(head)
}

fn own(error: SessionError) -> Refusal {
    internal(format!("{error:?}"))
}

/// A part's refusal as this route answers it.
fn refusal(error: ServeError) -> Refusal {
    match error.sealed_refusal() {
        Some(told) => Refusal::new(&told.code, told.message, told.detail),
        None => internal(format!("{error:?}")),
    }
}
