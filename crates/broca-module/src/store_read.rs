//! Reads of a session kept in the session store.
//!
//! A read is served by the session's store actor from the session it holds, or, for a session no
//! actor holds, from a read-only view (`Session::view_at`) kept while the session stays where it
//! was loaded (see `store_reads`). A view never takes the lease or writes, a torn tail reads as
//! not yet written, and a log that needs a recovery refuses until a writer repairs it. Each reply
//! is built from what the session decided when it placed each message (`EntryFacts`) and from its
//! operational fold, never from a replay. Cursors use the store's own record seqs, and the
//! replies and history version are exposed as `store_exposure` says.

use std::collections::BTreeMap;

#[cfg(test)]
mod step_stamps;
#[cfg(test)]
mod turn_end_stamp_tests;

use broca_core::{
    RunAttribution, SessionReadLineageState, SessionReadMessage, SessionReadPage,
    SessionReadReason, SessionReadStateKind,
};
use broca_protocol::content::Role;
use broca_session_loop::parts::Parts;
use broca_session_store::backend::SessionBackend;
use broca_session_store::fold::conversation::BlockKind;
use broca_session_store::record::{Record, RunStart};
use broca_session_store::session::{Session, SessionError, StoredEntry};

pub(crate) mod answer_check;
#[cfg(test)]
mod answer_check_tests;
mod came_along;
mod earlier;
mod model_fallback;
pub(crate) mod parked_page;
pub(crate) mod reply_model;
use parked_page::PageSource;

/// Why a store read refused.
#[derive(Debug)]
pub enum StoreReadError {
    /// The session couldn't be read: missing, damaged, or a backend failure.
    Session(SessionError),
    /// A message has no entry facts, so the page cannot provide the information those facts
    /// supply. Only a session converted from the old log format without entry facts can hold one.
    NoFacts { ordinal: u64 },
    /// A message's entry facts name a value no build of this format writes.
    BadFact { ordinal: u64, field: &'static str },
    /// A run's start, or a setup part it names, couldn't be read back.
    Setup(String),
}

impl From<SessionError> for StoreReadError {
    fn from(error: SessionError) -> Self {
        StoreReadError::Session(error)
    }
}

/// Whether the newest placed message holds the results of a tool batch that hasn't closed. The
/// session places a turn's results once every call has one, but its batch closes after: as it
/// closes, a delivered note may still join the last result, and the note's facts land with it.
/// Reads serve such results only once the batch is closed, so no entry they served changes
/// afterwards; until then the turn reads as still running.
pub fn results_await_close<B: SessionBackend>(session: &Session<B>) -> bool {
    let conversation = &session.conversation;
    let Some(batch) = session
        .operations
        .run
        .as_ref()
        .and_then(|run| run.open_batch.as_ref())
    else {
        return false;
    };
    if conversation.open_tool_turn().is_some() {
        return false;
    }
    conversation
        .window_message(conversation.placed)
        .is_some_and(|newest| {
            newest.role() == Role::Tool
                && newest.blocks().all(|block| {
                    block.kind() == BlockKind::ToolResult
                        && block
                            .tool_call_id()
                            .is_some_and(|id| batch.calls.iter().any(|call| &call.id == id))
                })
        })
}

/// Up to `limit` entries from message number `from`, as reads serve them: the
/// results of a batch that hasn't closed held back, and the turn they answer served as still
/// running (see [`results_await_close`]).
pub async fn served_entries<B: SessionBackend>(
    session: &Session<B>,
    from: u64,
    limit: usize,
) -> Result<Vec<StoredEntry>, SessionError> {
    let entries = session.entries(from, limit).await?;
    Ok(held_back(session, entries))
}

/// [`served_entries`] as compaction reads them (`Session::compaction_entries`): a session that
/// enrolled in the current compaction contract serves the messages placed before it as the
/// enrollment decided, the global system messages it suppressed as entries with no parts, at
/// their own ordinals. What `session.entries` serves and a view is checked against.
pub async fn served_compaction_entries<B: SessionBackend>(
    session: &Session<B>,
    from: u64,
    limit: usize,
) -> Result<Vec<StoredEntry>, SessionError> {
    let entries = session.compaction_entries(from, limit).await?;
    Ok(held_back(session, entries))
}

/// [`served_compaction_entries`] of the entries whose message ids `mids` lists, in ordinal order:
/// each found by its id (`Session::entries_by_mid`), so a read of a few named entries reads only
/// those, however long the session is.
pub async fn served_compaction_entries_by_mid<B: SessionBackend>(
    session: &Session<B>,
    mids: &[String],
) -> Result<Vec<StoredEntry>, SessionError> {
    let entries = crate::chat_border::entries_by_id(session, mids).await?;
    Ok(held_back(session, entries))
}

/// [`served_compaction_entries`] around the entries that number `tags` as `session.entries`
/// serves them, in ordinal order: for each part number, the message the search over the
/// numbering bases finds (`Session::compaction_tagged_entry`) and the one before it, since the
/// message found may be the results half of a tool turn, which is served with its call. Whether
/// an entry's parts take a number is the caller's to check, by projecting it.
pub async fn served_compaction_entries_by_tag<B: SessionBackend>(
    session: &Session<B>,
    tags: &[u64],
) -> Result<Vec<StoredEntry>, SessionError> {
    let mut ordinals = std::collections::BTreeSet::new();
    for tag in tags {
        if let Some(entry) = crate::chat_border::entry_by_part_number(session, *tag).await? {
            // Before the session's first message there is none: the read below then gives the first
            // one, whose number differs, and leaves it out.
            ordinals.insert(entry.ordinal - 1);
            ordinals.insert(entry.ordinal);
        }
    }
    let mut entries: Vec<StoredEntry> = Vec::with_capacity(ordinals.len());
    for ordinal in ordinals {
        if entries.last().is_some_and(|last| last.ordinal >= ordinal) {
            continue;
        }
        entries.extend(
            session
                .compaction_entries(ordinal, 1)
                .await?
                .into_iter()
                .filter(|entry| entry.ordinal == ordinal),
        );
    }
    Ok(held_back(session, entries))
}

/// `entries` with the results of a batch that hasn't closed held back, and the turn they answer
/// served as still running (see [`results_await_close`]).
fn held_back<B: SessionBackend>(
    session: &Session<B>,
    mut entries: Vec<StoredEntry>,
) -> Vec<StoredEntry> {
    if results_await_close(session) {
        let held = session.conversation.placed;
        entries.retain(|entry| entry.ordinal < held);
        if let Some(turn) = entries.iter_mut().find(|entry| entry.ordinal + 1 == held) {
            turn.next = None;
            turn.open = true;
        }
    }
    entries
}

/// A `session.read` page, each of its messages' stable id (`EntryFacts::mid`), in order, and
/// what an `include_display_facts` read serves about each message, by zero-based ordinal.
pub struct StorePage {
    pub page: SessionReadPage,
    pub mids: Vec<String>,
    /// What each message's tool calls are served from, in order (see
    /// `crate::store_calls::attribute_tool_calls`).
    pub turns: Vec<crate::store_calls::TurnOf>,
    pub facts: BTreeMap<u64, broca_core::display_facts::DisplayFacts>,
    /// The zero-based ordinals of the messages served without display facts
    /// (`EntryFacts::no_display_facts`).
    pub withheld: std::collections::BTreeSet<u64>,
    /// The reasoning summaries each message's entry facts recorded, by zero-based ordinal.
    pub summaries: crate::serve::RecordedSummaries,
    /// The Rich UI stamp each assistant message's entry facts recorded, by one-based ordinal.
    pub stamps: BTreeMap<u64, broca_protocol::RichUiStamp>,
    /// What the plan of each assistant message said about replies, by one-based ordinal.
    pub replies: BTreeMap<u64, broca_protocol::turn_end_stamp::PlanReply>,
    /// The model that wrote each assistant message, where it is known, by one-based ordinal.
    pub reply_models: BTreeMap<u64, cortexkit_role_llm_runner::read::ReplyModel>,
    /// The rows that came along when their chat moved into the session.
    pub(crate) came_along: came_along::CameAlong,
    /// For each message a run numbered under its computed part-number rules, by zero-based
    /// ordinal: that run's id and the number before the message's first part
    /// (`EntryFacts::runner_tag_base`).
    pub numbering: BTreeMap<u64, (String, u64)>,
    /// The zero-based ordinals of the page's assistant messages that a served read shows cleaned
    /// (`crate::store_exposure::clean_entry`).
    pub reply_cleaning:
        std::collections::BTreeMap<u64, (broca_protocol::tags::ReplyCleaning, bool)>,
    /// One-based ordinals whose stored notice marks an answer check.
    answer_checks: std::collections::BTreeSet<u64>,
    /// The page's messages as another module's rows are served, when they are such rows.
    pub(crate) closed: Vec<crate::chat_parts::closed_rows::ClosedMessage>,
}

/// A `session.read` page: up to `limit` messages from position `from_ordinal` (a message's number
/// less one), or the newest `limit` without one. Its dispatch facts, head cursor and lineage id are left to the
/// caller.
pub async fn read_page<B: SessionBackend>(
    session: &Session<B>,
    from_ordinal: Option<u64>,
    limit: Option<u64>,
) -> Result<StorePage, StoreReadError> {
    read_page_with_facts(&PageSource::Folded(session), from_ordinal, limit, None).await
}

/// The positions a page covers, the first and one past the last. A position is a message's number
/// less one, in a session that continues a chat too.
fn page_bounds(
    served: crate::chat_border::Served,
    from_ordinal: Option<u64>,
    limit: Option<u64>,
) -> (u64, u64) {
    let capped_limit = limit
        .unwrap_or(broca_core::SESSION_READ_DEFAULT_LIMIT)
        .clamp(1, broca_core::SESSION_READ_MAX_LIMIT);
    let start = match from_ordinal {
        Some(from) => from,
        None => served.newest.saturating_sub(capped_limit),
    };
    let from = crate::chat_border::page_start(start.saturating_add(1), served.first);
    let start = (from - 1).min(served.newest);
    let end = start.saturating_add(capped_limit).min(served.newest);
    (start, end)
}

async fn read_page_with_facts<B: SessionBackend>(
    source: &PageSource<'_, B>,
    from_ordinal: Option<u64>,
    limit: Option<u64>,
    page_from: Option<u64>,
) -> Result<StorePage, StoreReadError> {
    let served_range = source.served();
    let (start, end) = page_bounds(served_range, from_ordinal, limit);
    // One entry past the page, to tell whether the page's last message ends its run.
    let wanted = usize::try_from(end - start)
        .unwrap_or(usize::MAX)
        .saturating_add(1);
    let mut entries = source.served_entries(start + 1, wanted).await?;
    let after = (entries.len() as u64 > end - start)
        .then(|| entries.pop())
        .flatten();
    let latest = source.latest();
    let mut messages = Vec::with_capacity(entries.len());
    let mut mids = Vec::with_capacity(entries.len());
    let mut turns = Vec::with_capacity(entries.len());
    let mut facts = BTreeMap::new();
    let mut withheld = std::collections::BTreeSet::new();
    let mut summaries = crate::serve::RecordedSummaries::new();
    let mut stamps = BTreeMap::new();
    let mut replies = BTreeMap::new();
    let mut reply_models = BTreeMap::new();
    let mut numbering = BTreeMap::new();
    let clean_imports = source.cleans_imported_rows();
    let mut reply_cleaning = std::collections::BTreeMap::new();
    let mut answer_checks = std::collections::BTreeSet::new();
    for (index, entry) in entries.iter().enumerate() {
        let next = entries.get(index + 1).or(after.as_ref());
        let next_run = match next {
            Some(next) => next
                .state
                .facts
                .as_ref()
                .and_then(|facts| facts.run_id.as_deref()),
            None => source.next_run(),
        };
        messages.push(page_message(entry, next_run, latest)?);
        turns.push(crate::store_calls::TurnOf::of(entry));
        let mut served = display_facts(entry).served();
        served.notices.extend(
            imported_notices(
                source,
                entry,
                index.checked_sub(1).and_then(|at| entries.get(at)),
            )
            .await?
            .into_iter()
            .map(|fact| broca_core::projection::ProjectedNotice {
                fact,
                submission_id: String::new(),
            }),
        );
        // A turn whose results are placed has its facts, though reads still serve it as running
        // until its batch closes (`results_await_close`).
        if entry.open && entry.state.turn.is_none() {
            let session = source.folded().ok_or_else(|| {
                SessionError::Fold("an open tool turn needs the open window".into())
            })?;
            served.tool_times = open_turn_times(session, &entry.message).await?;
        }
        facts.insert(entry.ordinal - 1, served);
        if let Some(facts) = &entry.state.facts {
            if answer_check::marked(facts) {
                answer_checks.insert(entry.ordinal);
            }
            if facts.no_display_facts == Some(true) {
                withheld.insert(entry.ordinal - 1);
            }
            if let (Some(run), Some(base)) = (&facts.run_id, facts.runner_tag_base) {
                numbering.insert(entry.ordinal - 1, (run.to_string(), base));
            }
            if entry.message.role == Role::Assistant {
                reply_cleaning.insert(
                    entry.ordinal - 1,
                    (
                        facts.reply_cleaning.unwrap_or_default(),
                        facts.cleans_reply(clean_imports),
                    ),
                );
            }
            if facts.run_id.is_some() && entry.message.role == Role::Assistant {
                let stamp = facts.rich_ui.as_ref().and_then(|stamp| {
                    serde_json::from_value(serde_json::json!({
                        "dialect": stamp.dialect,
                        "catalog_digest": stamp.catalog_digest,
                    }))
                    .ok()
                });
                if let Some(stamp) = stamp {
                    stamps.insert(entry.ordinal, stamp);
                }
            }
            if entry.message.role == Role::Assistant {
                replies.insert(entry.ordinal, facts.reply());
            }
            if let Some(model) = broca_neutral::reply_model(&entry.message, facts) {
                reply_models.insert(entry.ordinal, model);
            }
            summaries.insert(
                entry.ordinal - 1,
                facts
                    .reasoning_summaries
                    .iter()
                    .map(|summary| {
                        cortexkit_role_llm_runner::read::ReasoningSummary::new(
                            summary.part,
                            summary.text.clone(),
                        )
                    })
                    .collect(),
            );
        }
        // `page_message` has refused an entry without facts.
        mids.push(
            entry
                .state
                .facts
                .as_ref()
                .map(|facts| facts.mid.clone())
                .unwrap_or_default(),
        );
    }
    let next_from_ordinal = (end < source.chat_newest()).then_some(end);
    let closed = match source {
        PageSource::Part { rows, .. } if rows.closed => {
            crate::chat_parts::closed_rows::show(rows, &entries).await?
        }
        _ => Vec::new(),
    };
    let came_along = came_along::rows(source, &entries, page_from).await?;
    let page = SessionReadPage {
        messages,
        next_from_ordinal,
        head: None,
        lineage_state: source.lineage(),
        prompt_len: served_range.count(),
    };
    Ok(StorePage {
        page,
        mids,
        turns,
        facts,
        withheld,
        summaries,
        stamps,
        replies,
        reply_models,
        came_along,
        numbering,
        reply_cleaning,
        answer_checks,
        closed,
    })
}

/// Imports keep riding sends beside the assistant call. Readers attach those notices to
/// the corresponding result part, including when a page starts at the results message. A chat that
/// moved has most of these sends twice, beside the call for the model and with the results for
/// readers, and the second copy says more. So what the results' own facts tell isn't told again.
async fn imported_notices<B: SessionBackend>(
    source: &PageSource<'_, B>,
    entry: &StoredEntry,
    previous: Option<&StoredEntry>,
) -> Result<Vec<cortexkit_role_llm_runner::read::NoticeFact>, SessionError> {
    if entry.message.role != Role::Tool
        || entry
            .state
            .facts
            .as_ref()
            .is_some_and(|facts| facts.run_id.is_some())
        || entry.ordinal <= source.served().first
    {
        return Ok(Vec::new());
    }
    let loaded;
    let previous = match previous {
        Some(previous) => previous,
        None => {
            loaded = source.entries(entry.ordinal - 1, 1).await?;
            let Some(previous) = loaded.first() else {
                return Ok(Vec::new());
            };
            previous
        }
    };
    let mut notices = Vec::new();
    for delivered in &previous.state.delivered {
        let Some(broca_protocol::ContentBlock::ToolCall(tool)) =
            previous.message.content.get(delivered.part as usize)
        else {
            continue;
        };
        let Some(call) = previous
            .state
            .turn
            .iter()
            .flat_map(|turn| &turn.calls)
            .find(|call| call.tool_call_id == tool.tool_call_id && call.carrier.is_some())
        else {
            continue;
        };
        let Some(part) = entry.message.content.iter().position(|block| {
            matches!(block, broca_protocol::ContentBlock::ToolResult(result) if result.tool_call_id == tool.tool_call_id)
        }) else {
            continue;
        };
        let told = entry.state.facts.iter().flat_map(|facts| &facts.notices);
        let mut told = told.filter(|told| told.call_key == call.call_key);
        if let (Some(send_id), Some(notice)) = (&delivered.send_id, &delivered.notice) {
            if told.any(|told| told.send_id == *send_id) {
                continue;
            }
            let mut fact = cortexkit_role_llm_runner::read::NoticeFact::new(
                part as u32,
                send_id,
                &notice.sender,
                &delivered.text,
            )
            .with_call_key(&call.call_key);
            fact.call_carrier = call.carrier.as_deref().map(str::to_owned);
            notices.push(fact);
        }
    }
    Ok(notices)
}

/// Serves `session.read` for a session kept in the session store. The reply is built from the
/// session's head, its folds and its entry facts.
///
/// A late-approval cursor is refused by name because the session store takes no approval
/// questions.
pub async fn serve_read(
    registry: &crate::LineageRegistry,
    store: &crate::store_open::StoreRuntime,
    req: crate::serve::SessionReadRequest,
) -> Result<broca_wire::SessionReadResponse, crate::serve::ServeError> {
    serve_read_ref(registry, store, &req).await
}

pub(crate) async fn serve_read_ref(
    registry: &crate::LineageRegistry,
    store: &crate::store_open::StoreRuntime,
    req: &crate::serve::SessionReadRequest,
) -> Result<broca_wire::SessionReadResponse, crate::serve::ServeError> {
    let _timing = broca_session_store::metrics::Phase::Read
        .start()
        .with_session(|| Some(broca_core::session_addr(&req.session)));
    use crate::serve::ServeError;
    use crate::store_reads::{query, PageRequest};
    if let Some(cursor) = req.late_after.as_deref() {
        let refusal = broca_wire::InvalidLateCursor::new(cursor);
        return Err(ServeError::InvalidParams {
            field: refusal.detail.field,
            message: refusal.message,
        });
    }
    let answer = match store
        .read(registry, &req.session, query::Page(PageRequest::of(req)))
        .await?
    {
        Some(answer) => answer?,
        None => {
            // The session's creation never committed, so it holds nothing: an empty transcript.
            let mut response = crate::serve::session_read_response(empty_page(), None);
            response.incarnation = "unwritten".into();
            return Ok(response);
        }
    };
    finish(answer, req)
}

/// The `session.read` reply for a session no send created: an empty transcript. A late cursor
/// names no read of it, and is refused as [`serve_read`] refuses it.
pub fn serve_unwritten(
    req: &crate::serve::SessionReadRequest,
) -> Result<broca_wire::SessionReadResponse, crate::serve::ServeError> {
    if let Some(cursor) = req.late_after.as_deref() {
        let refusal = broca_wire::InvalidLateCursor::new(cursor);
        return Err(crate::serve::ServeError::InvalidParams {
            field: refusal.detail.field,
            message: refusal.message,
        });
    }
    let mut response = crate::serve::session_read_response(empty_page(), None);
    response.incarnation = "unwritten".into();
    Ok(response)
}

/// The `session.read` reply for `req` from `session`, loaded by the caller, reading its run
/// starts' setup parts from `parts`: what [`serve_read`] serves once it has the session, built
/// by the same [`page`] the session's actor runs.
pub async fn serve_view<B: SessionBackend>(
    session: &Session<B>,
    parts: &dyn Parts,
    req: &crate::serve::SessionReadRequest,
) -> Result<broca_wire::SessionReadResponse, crate::serve::ServeError> {
    serve_view_with_head(session, parts, req, None).await
}

async fn serve_view_with_head<B: SessionBackend>(
    session: &Session<B>,
    parts: &dyn Parts,
    req: &crate::serve::SessionReadRequest,
    stream_head: Option<Option<broca_core::Cursor>>,
) -> Result<broca_wire::SessionReadResponse, crate::serve::ServeError> {
    let answer = page(
        session,
        parts,
        None,
        &crate::store_reads::PageRequest::of(req),
        stream_head,
    )
    .await?;
    finish(answer, req)
}

/// An immutable stored position and its control-stream head share one cache lifetime.
pub struct StoredView<B: SessionBackend> {
    view: Box<broca_session_store::session::SessionView<B>>,
    stream_head: tokio::sync::OnceCell<ViewHead>,
    position: broca_session_store::session::Position,
    sealed_bytes_at_load: u64,
    // The last Arc drops the view before signalling, even if it outlives its cache entry.
    relief: crate::memory_relief::AfterFree,
}

/// A local stored snapshot shared by expiry, recovery and page serving.
pub type StoredLocalView = std::sync::Arc<StoredView<broca_session_store::backend::LocalBackend>>;

impl<B: SessionBackend> StoredView<B> {
    pub async fn new(
        view: Box<broca_session_store::session::SessionView<B>>,
        position: broca_session_store::session::Position,
    ) -> Self {
        Self::with_stream_head(view, position, None).await
    }

    /// [`new`](Self::new), with the control stream's head at `position` when the caller knows
    /// it (an open session's actor holds it), so it isn't projected from the view again.
    pub async fn with_stream_head(
        view: Box<broca_session_store::session::SessionView<B>>,
        position: broca_session_store::session::Position,
        known: Option<Option<broca_core::Cursor>>,
    ) -> Self {
        let view = Self::lazy(view, position, known);
        let _ = view.stream_head().await;
        view
    }

    /// Keep the cursor projection lazy for stored reads that don't serve a subscribe cursor.
    pub(crate) fn lazy(
        view: Box<broca_session_store::session::SessionView<B>>,
        position: broca_session_store::session::Position,
        known: Option<Option<broca_core::Cursor>>,
    ) -> Self {
        let held = view.held_bytes();
        let relief = crate::memory_relief::AfterFree::new(
            std::mem::size_of_val(view.as_ref()) as u64 + held.total() as u64,
        );
        Self {
            view,
            stream_head: tokio::sync::OnceCell::new_with(known.map(|head| ViewHead(Ok(head)))),
            position,
            sealed_bytes_at_load: held.sealed_entries as u64,
            relief,
        }
    }

    /// A copy of what the session's actor holds at `position`. Nearly all of its memory is the
    /// actor's too, so letting the copy go frees nothing worth a signal.
    pub(crate) fn copied(
        view: Box<broca_session_store::session::SessionView<B>>,
        position: broca_session_store::session::Position,
        known: Option<Option<broca_core::Cursor>>,
    ) -> Self {
        Self {
            view,
            stream_head: tokio::sync::OnceCell::new_with(known.map(|head| ViewHead(Ok(head)))),
            position,
            sealed_bytes_at_load: 0,
            relief: crate::memory_relief::AfterFree::new(0),
        }
    }

    pub(crate) fn counted_load_bytes(&self) -> u64 {
        self.relief.bytes()
    }

    /// The probed byte position, including any harmless tail the decoder did not fold.
    pub fn position(&self) -> broca_session_store::session::Position {
        self.position
    }

    pub(crate) async fn stream_head(
        &self,
    ) -> Result<Option<broca_core::Cursor>, crate::serve::ServeError> {
        // Keep the projection's large folds off the caller's stack.
        self.stream_head
            .get_or_init(|| Box::pin(ViewHead::new(&self.view)))
            .await
            .get()
    }

    /// Serve a page using the snapshot's already-computed stream head.
    pub async fn serve_page(
        &self,
        parts: &dyn Parts,
        req: &crate::serve::SessionReadRequest,
    ) -> Result<broca_wire::SessionReadResponse, crate::serve::ServeError> {
        serve_view_with_head(self, parts, req, Some(self.stream_head().await?)).await
    }
}

impl<B: SessionBackend> std::ops::Deref for StoredView<B> {
    type Target = broca_session_store::session::SessionView<B>;

    fn deref(&self) -> &Self::Target {
        &self.view
    }
}

impl<B: SessionBackend> Drop for StoredView<B> {
    fn drop(&mut self) {
        // Replace the initial sealed-entry size with the size at the final drop.
        let other_bytes = self.relief.bytes() - self.sealed_bytes_at_load;
        self.relief
            .set_bytes(other_bytes + self.view.sealed_entries_bytes() as u64);
    }
}

struct ViewHead(Result<Option<broca_core::Cursor>, String>);

impl ViewHead {
    async fn new<B: SessionBackend>(session: &Session<B>) -> Self {
        Self(crate::store_fanout::last_cursor(session).await)
    }

    fn get(&self) -> Result<Option<broca_core::Cursor>, crate::serve::ServeError> {
        self.0
            .as_ref()
            .copied()
            .map_err(|error| stream_head_error(error))
    }
}

pub(crate) fn stream_head_error(error: &str) -> crate::serve::ServeError {
    crate::serve::ServeError::Open(
        format!("the session's control stream can't be projected: {error}"),
        Some(broca_protocol::ErrorClass::Permanent),
    )
}

/// What a reply takes besides the session: the media mode and the byte cap `req` asks for.
fn finish(
    answer: crate::store_reads::PageAnswer,
    req: &crate::serve::SessionReadRequest,
) -> Result<broca_wire::SessionReadResponse, crate::serve::ServeError> {
    let mut response = answer.response;
    crate::serve::apply_media_mode(
        &mut response,
        req.media,
        req.tool_media,
        &req.session.session,
    )?;
    if req.page_from.is_some() {
        // The reader of a longer page cuts it, when it has all of its steps.
        return Ok(response);
    }
    let cap = req
        .max_bytes
        .unwrap_or(broca_wire::READ_DEFAULT_MAX_BYTES)
        .min(broca_wire::READ_MAXIMUM_MAX_BYTES);
    crate::serve::cap_page_bytes(
        &mut response,
        cap,
        answer.from_ordinal.is_none(),
        &req.session.session,
    )?;
    Ok(response)
}

/// The cursor at `session`'s durable end, which a subscribe resumes from with nothing missed or
/// repeated: `known` when the caller holds it (an actor's maintained cursor, or a stored view's
/// shared projection; `Some(None)` when the session's control stream has no event yet, so there
/// is no cursor), else projected from the session's retained log.
pub(crate) async fn stream_head<B: SessionBackend>(
    session: &Session<B>,
    known: Option<Option<broca_core::Cursor>>,
) -> Result<Option<broca_core::Cursor>, crate::serve::ServeError> {
    match known {
        Some(known) => Ok(known),
        None => ViewHead::new(session).await.get(),
    }
}

/// The `session.read` reply `request` asks of `session`, as far as the session decides it: the
/// page, from the message `after_mid` names or the ordinal asked for, refused when the session's
/// history version isn't the one asked for (the version the llm-runner surface serves,
/// `store_exposure::served_history_version`); each message's part numbers attached as its run's
/// tag rules number it, and each model-written message marked for reply cleaning by them
/// (`store_entries::attach_part_tags`); each reply whose entry facts say its run cleans replies
/// served cleaned (`store_exposure::served_message`); each message's tool calls attributed from
/// its turn facts; and what
/// each opt-in adds, from the page's own entry and turn facts and the session's folds. The
/// session's actor runs this over the session it holds, so all of it reads from memory or none of
/// it is served there. What doesn't depend on the session (media mode, the byte cap) is the
/// caller's. A page that starts before the session's first message is one of an earlier part of
/// its chat, which `store` finds.
pub(crate) async fn page<B: SessionBackend>(
    session: &Session<B>,
    parts: &dyn broca_session_loop::parts::Parts,
    store: Option<&crate::store_open::StoreRuntime>,
    request: &crate::store_reads::PageRequest,
    stream_head: Option<Option<broca_core::Cursor>>,
) -> Result<crate::store_reads::PageAnswer, crate::serve::ServeError> {
    if !session.earlier().is_empty() {
        let page = earlier::page(session, parts, store, request, stream_head);
        return Box::pin(page).await;
    }
    Box::pin(page_from(
        &PageSource::Folded(session),
        parts,
        request,
        stream_head,
    ))
    .await
}

/// Refuses a read pinned to another history version than `served`.
fn check_history_version(
    request: &crate::store_reads::PageRequest,
    served: u64,
) -> Result<(), crate::serve::ServeError> {
    if request
        .history_version
        .is_some_and(|requested| requested != served)
    {
        return Err(crate::serve::ServeError::HistoryChanged);
    }
    Ok(())
}

async fn page_from<B: SessionBackend>(
    source: &PageSource<'_, B>,
    parts: &dyn Parts,
    request: &crate::store_reads::PageRequest,
    stream_head: Option<Option<broca_core::Cursor>>,
) -> Result<crate::store_reads::PageAnswer, crate::serve::ServeError> {
    use crate::serve::ServeError;
    let head = source.head();
    let run_id = source.latest().map(|(run, _)| run);
    // A page from a parked session's sealed facts is a first try: on any error the caller reads
    // the whole session instead, so a failure here isn't one worth a warning.
    let warn = source.folded().is_some();
    let read_failed = |error| {
        if warn {
            read_failed(&head.triple, run_id, error)
        } else {
            read_failed_quietly(error)
        }
    };
    let refused = |error| refused(&head.triple, run_id, error, warn);
    let served_version = crate::store_exposure::display_history_version(
        head.history_version,
        source.clean_imports(),
    );
    check_history_version(request, served_version)?;
    let from_ordinal = match &request.after_mid {
        Some(mid) => match source.find_message(mid).await.map_err(read_failed)? {
            // The 1-based ordinal of the message named, which is the 0-based start after it.
            Some(ordinal) => Some(ordinal),
            None => return Err(ServeError::UnknownMid(mid.clone())),
        },
        None => request.from_ordinal.map(|at| at.saturating_sub(1)),
    };
    let StorePage {
        mut page,
        mids,
        turns,
        facts,
        withheld,
        summaries,
        stamps,
        mut replies,
        reply_models,
        came_along,
        numbering,
        reply_cleaning,
        answer_checks,
        closed,
    } = read_page_with_facts(source, from_ordinal, request.limit, request.page_from)
        .await
        .map_err(refused)?;
    crate::store_entries::attach_part_tags(
        source,
        parts,
        &mut page.messages,
        &numbering,
        &reply_cleaning,
    )
    .await
    .map_err(|error| {
        // A backend failure and a damaged start read alike here, so no class is claimed.
        ServeError::Open(
            format!("the session's run settings can't be read: {error}"),
            None,
        )
    })?;
    // Number from the stored text using the same rule as the display. Some old or imported
    // messages have no computed tags to clean them when they are serialized.
    for message in &mut page.messages {
        if let Some(&(rule, true)) = reply_cleaning.get(&message.ordinal) {
            if rule != broca_protocol::tags::ReplyCleaning::LEGACY
                && broca_protocol::tags::cleans_model_text(&message.message)
            {
                // A section reference can look like an unfinished tag at the start of the
                // cleaned text. Let the response serializer clean the original once.
                continue;
            }
            let served = crate::store_exposure::served_message(&message.message, Some(rule));
            if let std::borrow::Cow::Owned(served) = served {
                message.message = served;
            }
        }
    }
    let times = request
        .include_display_facts
        .then(|| crate::serve::DisplayTimes::of(&page));
    let tools = if request.include_tools {
        latest_tools_from(source.latest_start(), parts).map_err(refused)?
    } else {
        None
    };
    let mut response = crate::serve::session_read_response(page, tools);
    response.history_version = served_version;
    response.incarnation = broca_session_store::codec::hex(&head.served_incarnation().0);
    // The cursor at the read's durable end (see `stream_head`).
    response.head = source
        .stream_head(stream_head)
        .await?
        .map(broca_wire::CursorWire::from);
    for (entry, mid) in response.messages.iter_mut().zip(mids) {
        entry.mid = mid;
    }
    if let Some(times) = &times {
        // A message served without display facts keeps the form it has before they are added.
        let before: Vec<_> = response
            .messages
            .iter()
            .filter(|entry| withheld.contains(&(entry.ordinal - 1)))
            .cloned()
            .collect();
        crate::serve::apply_display_facts(&mut response, times, &facts, Some(&summaries));
        for original in before {
            if let Some(entry) = response
                .messages
                .iter_mut()
                .find(|entry| entry.ordinal == original.ordinal)
            {
                *entry = original;
            }
        }
    }
    if request.include_rich_ui {
        crate::serve::apply_rich_ui(&mut response, &stamps);
    }
    for entry in &mut response.messages {
        let Some(reply) = replies.remove(&entry.ordinal) else {
            continue;
        };
        if request.include_reply_method {
            entry.reply_method = reply.reply_method;
        }
        if request.include_turn_end_word {
            entry.turn_end_word = reply.turn_end_word;
        }
    }
    if request.include_display_facts {
        reply_model::attach(&mut response, reply_models, &withheld);
        if let Some(session) = source.folded() {
            model_fallback::attach(session, &mut response, &withheld);
        }
        attach_part_orders(source, parts, &mut response, &withheld)
            .await
            .map_err(|error| {
                ServeError::Open(
                    format!("the session's run settings can't be read: {error}"),
                    None,
                )
            })?;
    }
    crate::store_calls::attribute_tool_calls(source, &mut response, &turns)
        .await
        .map_err(read_failed)?;
    // After every lookup that takes a message's run for one of the session's: the run that such a
    // message names is one of the session it came from.
    if !request.without_imported_facts {
        came_along::attach(came_along, &turns, &mut response, request).map_err(read_failed)?;
    }
    if let PageSource::Part { rows, .. } = source {
        if rows.closed {
            crate::chat_parts::closed_rows::serve(rows, &mut response, closed, request)
                .map_err(read_failed)?;
        }
    }
    if request.include_display_facts {
        answer_check::attach(&mut response.messages, &answer_checks);
    }
    Ok(crate::store_reads::PageAnswer {
        response,
        from_ordinal,
    })
}

/// Serves `part_orders` (llm-runner's `block_order`) on each assistant entry of `response` whose
/// run streamed its messages with their blocks announced in stored order. Every block such a
/// message held was announced at its stored position, so each part's order is its stored index.
/// An entry stored before this build announced its run's family reads the same way: its orders
/// are its stored positions, which no live block contradicts and nothing changes afterwards. An
/// entry served without display facts (`withheld`) gets none, as does one from a run whose family
/// streams unordered (OpenAI Chat) or with no run attribution.
async fn attach_part_orders<B: SessionBackend>(
    source: &PageSource<'_, B>,
    parts: &dyn Parts,
    response: &mut broca_wire::SessionReadResponse,
    withheld: &std::collections::BTreeSet<u64>,
) -> Result<(), String> {
    let mut runs: std::collections::HashMap<String, bool> = Default::default();
    for entry in &mut response.messages {
        if entry.message.role != broca_protocol::content::Role::Assistant
            || withheld.contains(&(entry.ordinal - 1))
        {
            continue;
        }
        let (Some(run), Some(keys)) = (&entry.run, &entry.part_keys) else {
            continue;
        };
        let ordered = match runs.get(&run.run_id) {
            Some(ordered) => *ordered,
            None => {
                let ordered = source.run_block_order(parts, &run.run_id).await;
                runs.insert(run.run_id.clone(), ordered);
                ordered
            }
        };
        if ordered {
            entry.part_orders = keys
                .iter()
                .enumerate()
                .map(|(order, key)| {
                    cortexkit_role_llm_runner::read::PartOrder::new(
                        key,
                        u32::try_from(order).unwrap_or(u32::MAX),
                    )
                })
                .collect();
        }
    }
    Ok(())
}

/// What an `include_display_facts` read serves about each tool call of `message`, the
/// assistant message whose calls are still running: its tool turn has no facts until its last
/// call is answered, so each call is served from the open batch the operational fold keeps,
/// with the key, dispatch time and schema pin its intent recorded (found through the session's
/// id lookup, as the run loop finds it, and as `store_calls` attributes the same call). A call
/// answered without an intent is named with the key its outcome recorded, and one without
/// either with none. A recorded display fact belongs to the same copy as its finish and key,
/// even if an unrouted intent put its key on every copy of the model id.
async fn open_turn_times<B: SessionBackend>(
    session: &Session<B>,
    message: &broca_protocol::Message,
) -> Result<Vec<cortexkit_role_llm_runner::read::ToolTime>, StoreReadError> {
    use cortexkit_role_llm_runner::read::ToolTime;
    let batch = session
        .operations
        .run
        .as_ref()
        .and_then(|run| run.open_batch.as_ref());
    let mut copies: BTreeMap<&str, usize> = BTreeMap::new();
    let mut times = Vec::new();
    for block in &message.content {
        let broca_protocol::ContentBlock::ToolCall(call) = block else {
            continue;
        };
        let copy = copies.entry(call.tool_call_id.0.as_str()).or_default();
        let position = batch.and_then(|batch| {
            (0..batch.calls.len())
                .filter(|position| batch.id(*position) == &call.tool_call_id)
                .nth(*copy)
        });
        *copy += 1;
        let mut time = ToolTime::new(&call.tool_call_id.0);
        // The fold marks every copy of an id with the intent that anchored its first copy
        // (`store_calls::open_call`): only that copy is the intent's.
        let (key, dispatched, fact) =
            batch
                .zip(position)
                .map_or((None, false, None), |(batch, position)| {
                    let first = (0..batch.calls.len())
                        .find(|at| batch.id(*at) == &call.tool_call_id && batch.calls[*at].intent);
                    let own = &batch.calls[position];
                    let dispatched = first == Some(position);
                    let fact = own.display_fact.as_ref();
                    let key = if dispatched {
                        batch.key(position)
                    } else {
                        own.outcome_call_key
                            .as_deref()
                            .filter(|_| fact.is_some())
                            .or_else(|| own.key.as_deref().filter(|_| !own.intent))
                    };
                    (key, dispatched, fact)
                });
        if let (Some(key), false) = (key, dispatched) {
            time = time.with_call_key(key);
        } else if let Some(key) = key {
            let intent = session
                .find_id(broca_session_store::idindex::IdKind::CallKey, key)
                .await?
                .into_iter()
                .find_map(|(_, record)| match record {
                    Record::ToolIntent(intent) => Some(intent),
                    _ => None,
                })
                .ok_or_else(|| {
                    StoreReadError::Setup(format!("no dispatch intent records the call key {key}"))
                })?;
            time = time.with_call_key(key);
            time.started_at = intent.dispatched_at_ms;
            if let Some(pin) = intent.schema_pin.as_ref().and_then(|pin| {
                broca_session_loop::entries::served_schema_pin(
                    intent.tool_name.as_deref().unwrap_or(&call.tool_name),
                    &(*pin).parse(),
                )
            }) {
                time = time.with_schema_pin(pin);
            }
        }
        if let Some(fact) = fact {
            time.finished_at = fact.finished_at_ms;
            time.unanswered = fact.unanswered.map(|why| why.as_str().to_owned());
            time.outcome.clone_from(&fact.outcome);
            time.output_bytes = fact.output_bytes;
        }
        times.push(time);
    }
    Ok(times)
}

/// The page of a session that holds nothing.
fn empty_page() -> SessionReadPage {
    SessionReadPage {
        messages: Vec::new(),
        next_from_ordinal: None,
        head: None,
        lineage_state: SessionReadLineageState {
            last_run_id: None,
            state: SessionReadStateKind::Idle,
            reason: None,
            error: None,
            usage: None,
        },
        prompt_len: 0,
    }
}

/// A store read that failed. Only a backend failure is worth a retry: anything else is the
/// session's stored bytes or state being wrong, which reading again won't change.
pub(crate) fn read_failed(
    session: &broca_session_store::head::SessionTriple,
    run_id: Option<&str>,
    error: SessionError,
) -> crate::serve::ServeError {
    // A read the session's owner tries from memory first refuses `NotInMemory` when it would
    // touch storage, and `answer_in_memory` then answers it from storage, so that reply is
    // discarded and the read hasn't failed. Only real failures are worth a warning.
    if !matches!(error, SessionError::NotInMemory) {
        tracing::warn!(
            ?session,
            ?run_id,
            ?error,
            "read records from the session store"
        );
    }
    read_failed_quietly(error)
}

/// [`read_failed`]'s reply, without its warning.
fn read_failed_quietly(error: SessionError) -> crate::serve::ServeError {
    if crate::store_open::needs_deployment_key(&error) {
        return crate::store_open::stored_key_unavailable().into();
    }
    let (class, message) = match error {
        SessionError::Backend(_) => (
            broca_protocol::ErrorClass::Transient,
            "broca could not read this session's history. Try again.",
        ),
        _ => (
            broca_protocol::ErrorClass::Permanent,
            "broca could not read this session's saved history. Retrying won't help.",
        ),
    };
    crate::serve::ServeError::Open(message.into(), Some(class))
}

/// The serve error for a store read that refused. `warn` is false for a first try whose caller
/// answers the read another way on any error.
fn refused(
    session: &broca_session_store::head::SessionTriple,
    run_id: Option<&str>,
    error: StoreReadError,
    warn: bool,
) -> crate::serve::ServeError {
    match error {
        StoreReadError::Session(error) if warn => read_failed(session, run_id, error),
        StoreReadError::Session(error) => read_failed_quietly(error),
        StoreReadError::Setup(error) if error == crate::store_open::SETUP_KEY_UNAVAILABLE => {
            crate::store_open::stored_key_unavailable().into()
        }
        error => {
            if warn {
                tracing::warn!(
                    ?session,
                    ?run_id,
                    ?error,
                    "read information stored with the session's messages"
                );
            }
            crate::serve::ServeError::Open(
                "broca could not read this session's saved messages. Retrying won't help.".into(),
                Some(broca_protocol::ErrorClass::Permanent),
            )
        }
    }
}

/// The tool list an `include_tools` read serves: the one the session's latest run was frozen
/// with, which its start names as a setup part, with that run's id. `None` before any run.
/// A resumed run continues its run without a new start, so the latest start is the current
/// episode's.
pub fn latest_tools<B: SessionBackend>(
    session: &Session<B>,
    parts: &dyn Parts,
) -> Result<Option<crate::registry::SessionReadTools>, StoreReadError> {
    latest_tools_from(PageSource::Folded(session).latest_start(), parts)
}

fn latest_tools_from(
    latest: Option<(&str, Option<&RunStart>)>,
    parts: &dyn Parts,
) -> Result<Option<crate::registry::SessionReadTools>, StoreReadError> {
    let Some((run_id, start)) = latest else {
        return Ok(None);
    };
    let start = start.ok_or_else(|| StoreReadError::Setup(format!("run {run_id} has no start")))?;
    let read_tools = || -> Result<Vec<broca_protocol::request::Tool>, String> {
        let (mut config, _) = broca_session_loop::run::run_config_members(
            start,
            broca_session_loop::run::SetupParts::Config,
            |part| broca_session_loop::parts::value(parts, part),
            || "a run's frozen choices aren't an object".into(),
        )?;
        match config.remove("tools") {
            Some(tools) => {
                serde_json::from_value(tools).map_err(|error| format!("tools part: {error}"))
            }
            None => Ok(Vec::new()),
        }
    };
    let tools = match parts.decoded().filter(|decoded| decoded.keeps_for_reads()) {
        Some(decoded) => {
            // Even a tools-only reply validates the other frozen config parts. Include them
            // and the carried choices in the key so a hit can't conceal a different start's
            // malformed config. The run id itself is taken from the start on every read.
            let carried = serde_json::to_vec(&(&start.run_choices, &start.render_identity))
                .expect("recorded JSON serializes");
            let key = broca_session_loop::parts::derived_key(
                "session.read tools",
                start.setup.iter().map(|part| (part.kind, &part.digest)),
                &carried,
            );
            decoded.get_or_decode_for_read(
                key,
                read_tools,
                broca_session_store::held::serde_heap_bytes,
            )
        }
        None => read_tools().map(std::sync::Arc::new),
    }
    .map_err(StoreReadError::Setup)?;
    Ok(Some(crate::registry::SessionReadTools {
        run_id: broca_protocol::RunId(start.run_id.clone()),
        tools,
    }))
}

#[cfg(test)]
thread_local! {
    /// How many messages this thread built for pages, so a test can count what a page cost.
    pub(crate) static PAGE_MESSAGES_BUILT: std::cell::Cell<usize> =
        const { std::cell::Cell::new(0) };
}

/// One page message from its entry. `next_run` is the run that placed the entry after it, if one
/// did; `latest` is the session's latest run.
fn page_message(
    entry: &StoredEntry,
    next_run: Option<&str>,
    latest: Option<(&str, bool)>,
) -> Result<SessionReadMessage, StoreReadError> {
    #[cfg(test)]
    PAGE_MESSAGES_BUILT.with(|built| built.set(built.get() + 1));
    let facts = entry.state.facts.as_ref().ok_or(StoreReadError::NoFacts {
        ordinal: entry.ordinal,
    })?;
    let ordinal = entry.ordinal - 1;
    let mut message = broca_protocol::Message::clone(&entry.message);
    message.ordinal = Some(ordinal);
    let completed_at = broca_core::compaction_v2::entries::project_completion(
        &message,
        entry.next.as_deref(),
        facts
            .written_at_ms
            .filter(|_| facts.native && message.role == Role::Assistant),
    );
    let delivery = delivery(facts)?;
    let run = facts.run_id.as_deref().map(|run_id| {
        // A run's messages are contiguous, so its last one is the one the next message doesn't
        // share. It is final once the run has ended: every run before the latest one has, since
        // a run starts only after the one before it ends.
        let ended = match latest {
            Some((id, ended)) if id == run_id => ended,
            _ => true,
        };
        RunAttribution {
            run_id: run_id.to_owned(),
            episode: run_id.to_owned(),
            is_final: next_run != Some(run_id) && ended,
            delivery: delivery.clone(),
            elsewhere: false,
        }
    });
    Ok(SessionReadMessage {
        created_at: facts.created_at_ms,
        written_at: facts.written_at_ms,
        completed_at,
        ordinal,
        changed_by: changed_by(&message, facts),
        message,
        run,
    })
}

/// The modules that changed `message` before it was stored. Only a person's message has any.
pub(crate) fn changed_by(
    message: &broca_protocol::Message,
    facts: &broca_session_store::record::EntryFacts,
) -> Vec<String> {
    match message.role {
        Role::User => facts.changed_by.clone(),
        _ => Vec::new(),
    }
}

/// How a delivered send reached the message, from its entry facts.
fn delivery(
    facts: &broca_session_store::record::EntryFacts,
) -> Result<Option<broca_protocol::tags::DeliveryAttribution>, StoreReadError> {
    let Some(mode) = facts.delivery_mode.as_deref() else {
        return Ok(None);
    };
    let mode =
        serde_json::from_value(serde_json::Value::String(mode.to_owned())).map_err(|_| {
            StoreReadError::BadFact {
                ordinal: facts.ordinal,
                field: "delivery_mode",
            }
        })?;
    Ok(Some(broca_protocol::tags::DeliveryAttribution {
        mode,
        tool_call_id: facts.delivery_tool_call_id.as_deref().map(str::to_owned),
    }))
}

/// The session's usage by model, as `session.head` serves it, from the fold that sums each
/// step's model shares. `None` until a step counted.
pub fn session_usage(
    fold: Option<&broca_session_store::fold::operations::SessionUsage>,
) -> Option<cortexkit_role_llm_runner::usage::SessionUsage> {
    use broca_session_store::fold::operations::UsageTotals;
    use cortexkit_role_llm_runner::usage::{ModelUsage, RunUsage, SessionUsage};
    let fold = fold?;
    fn counts(totals: &UsageTotals) -> [Option<u64>; 5] {
        [
            totals.input_tokens,
            totals.cached_input_tokens,
            totals.cache_write_tokens,
            totals.output_tokens,
            totals.reasoning_tokens,
        ]
    }
    let mut run = RunUsage::new();
    // Session totals omit lifetime splits because durable totals do not preserve whether every
    // counted step had a complete split. Scanning history on every head is too costly.
    run.steps = fold.totals.steps;
    run.unreported_steps = fold.totals.unreported_steps;
    [
        run.input_tokens,
        run.cached_input_tokens,
        run.cache_write_tokens,
        run.output_tokens,
        run.reasoning_tokens,
    ] = counts(&fold.totals);
    run.by_model = fold
        .by_model
        .iter()
        .map(|entry| {
            let mut model = ModelUsage::new(&entry.provider, &entry.model);
            if let Some(variant) = &entry.variant {
                model = model.with_variant(variant);
            }
            model.steps = entry.totals.steps;
            model.unreported_steps = entry.totals.unreported_steps;
            [
                model.input_tokens,
                model.cached_input_tokens,
                model.cache_write_tokens,
                model.output_tokens,
                model.reasoning_tokens,
            ] = counts(&entry.totals);
            model
        })
        .collect();
    let mut usage = SessionUsage::new(&fold.since);
    usage.totals = run;
    Some(usage)
}

/// The run that ended undelivered, when it is the session's latest: no started run is going or
/// paused.
pub(crate) fn latest_undelivered(
    operations: &broca_session_store::fold::operations::Operations,
) -> Option<&broca_session_store::fold::operations::Undelivered> {
    let open = operations
        .run
        .as_ref()
        .is_some_and(|run| run.finished.is_none());
    operations.undelivered.as_deref().filter(|_| !open)
}

/// The session's lifecycle beside a page: its latest run's state, and for an ended or paused
/// run the error and usage its end or pause recorded, which the operational fold keeps.
///
/// A queued send that ended undelivered ended a run too, though that run never started. It is the
/// latest one unless a started run is going or paused.
fn lineage_state<B: SessionBackend>(session: &Session<B>) -> SessionReadLineageState {
    if let Some(run) = latest_undelivered(&session.operations) {
        return SessionReadLineageState {
            last_run_id: Some(broca_protocol::RunId(run.run_id.clone())),
            state: SessionReadStateKind::Error,
            reason: Some(SessionReadReason::Terminal(
                broca_protocol::RunFinishReason::Error,
            )),
            error: serde_json::from_value(run.error.clone()).ok(),
            usage: None,
        };
    }
    let Some(run) = session.operations.run.as_ref() else {
        return SessionReadLineageState {
            last_run_id: None,
            state: SessionReadStateKind::Idle,
            reason: None,
            error: None,
            usage: None,
        };
    };
    let last_run_id = Some(broca_protocol::RunId(run.run_id.clone()));
    let error = || {
        run.end_error
            .clone()
            .and_then(|error| serde_json::from_value(error).ok())
    };
    // A resumed run goes on before its next step clears the pause.
    let going = broca_session_loop::freeze::run_goes_on(&session.operations);
    let paused = run.paused.filter(|_| !going);
    match (run.finished, paused) {
        (Some(reason), _) => SessionReadLineageState {
            last_run_id,
            state: broca_core::state_for_terminal(reason),
            reason: Some(SessionReadReason::Terminal(reason)),
            error: error(),
            usage: run.end_usage.filter(|_| run.completed_steps > 0),
        },
        (None, Some(reason)) => SessionReadLineageState {
            last_run_id,
            state: SessionReadStateKind::Paused,
            reason: Some(SessionReadReason::Pause(reason)),
            error: error(),
            usage: None,
        },
        (None, None) => SessionReadLineageState {
            last_run_id,
            state: SessionReadStateKind::Active,
            reason: None,
            error: None,
            usage: None,
        },
    }
}

/// What `session.read` serves about a message besides its page entry, from the facts the
/// session recorded when it placed the message: the send's id and marks for a user message, the
/// attested sender of whatever message a send placed, each tool call's key, and the text
/// delivered with the message's tool calls.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct DisplayFacts {
    /// The caller-visible id of the send that placed this message, when known.
    pub send_id: Option<String>,
    /// For a user message: the `client_message_id` of the send that placed it.
    pub client_message_id: Option<String>,
    /// The attested module id of the sender of the send that placed the message: every message
    /// of a run's input or of a steer.
    pub sender: Option<String>,
    /// The send's `speaks_for` mark, as stored.
    pub speaks_for: Option<serde_json::Value>,
    /// The send's positive notice mark.
    pub notice: bool,
    /// The scope owner marked the notice as carrying the person's own words (llm-runner
    /// `notice_keep`).
    pub keep: bool,
    /// One per tool call the message made, in call order.
    pub calls: Vec<CallDisplay>,
    /// Text delivered with the message's tool calls, in the order it was delivered.
    pub notices: Vec<NoticeDisplay>,
    /// For an assistant message whose tool turn has facts: one per tool call it made, in call
    /// order, as reads serve them (see [`turn_times`]). Empty otherwise.
    pub tool_times: Vec<cortexkit_role_llm_runner::read::ToolTime>,
    /// For a tool results message: each send that rode on one of its results with its envelope,
    /// in the order delivered, as its facts recorded it when the ride landed
    /// (`EntryFacts::notices`). These are the notices `session.read` serves.
    pub ride_notices: Vec<cortexkit_role_llm_runner::read::NoticeFact>,
}

/// A tool call's identity, as reads serve it.
#[derive(Debug, Clone, PartialEq)]
pub struct CallDisplay {
    pub tool_call_id: String,
    pub call_key: String,
    /// The runner that minted `call_key`, when it wasn't broca: a key is unique only within the
    /// runner that minted it.
    pub call_carrier: Option<String>,
    pub schema_pin: Option<serde_json::Value>,
}

/// Text delivered with one of a message's tool calls.
#[derive(Debug, Clone, PartialEq)]
pub struct NoticeDisplay {
    /// The tool call's position among the message's content blocks.
    pub part: u32,
    pub call_key: Option<String>,
    pub send_id: Option<String>,
    pub sender: Option<String>,
    pub text: String,
}

/// The display facts of `entry`.
pub fn display_facts(entry: &StoredEntry) -> DisplayFacts {
    let user = entry.message.role == Role::User;
    let facts = entry.state.facts.as_ref();
    let marks = facts.and_then(|facts| facts.marks.as_ref());
    let calls: Vec<CallDisplay> = entry
        .state
        .turn
        .iter()
        .flat_map(|turn| &turn.calls)
        .map(|call| CallDisplay {
            tool_call_id: call.tool_call_id.0.clone(),
            call_key: call.call_key.clone(),
            call_carrier: call.carrier.as_deref().map(str::to_owned),
            schema_pin: call.schema_pin.as_deref().cloned(),
        })
        .collect();
    let key_at = |part: u32| {
        let block = entry.message.content.get(part as usize)?;
        let broca_protocol::ContentBlock::ToolCall(call) = block else {
            return None;
        };
        calls
            .iter()
            .find(|known| known.tool_call_id == call.tool_call_id.0)
            .map(|known| known.call_key.clone())
    };
    let notices = entry
        .state
        .delivered
        .iter()
        .map(|delivered| NoticeDisplay {
            part: delivered.part,
            call_key: key_at(delivered.part),
            send_id: delivered.send_id.clone(),
            sender: delivered
                .notice
                .as_ref()
                .map(|notice| notice.sender.clone()),
            text: delivered.text.clone(),
        })
        .collect();
    DisplayFacts {
        send_id: facts.and_then(|facts| facts.send_id.clone()),
        client_message_id: facts
            .and_then(|facts| facts.client_message_id.clone())
            .filter(|_| user),
        sender: facts.and_then(|facts| facts.sender.as_deref().map(str::to_owned)),
        speaks_for: marks.and_then(|marks| marks.get("speaks_for").cloned()),
        notice: marks.and_then(|marks| marks.get("notice")) == Some(&serde_json::Value::Bool(true)),
        keep: marks.and_then(|marks| marks.get("keep")) == Some(&serde_json::Value::Bool(true)),
        calls,
        notices,
        tool_times: entry
            .state
            .turn
            .as_ref()
            .map(|turn| turn_times(&entry.message, turn))
            .unwrap_or_default(),
        ride_notices: facts
            .iter()
            .flat_map(|facts| &facts.notices)
            .map(|notice| {
                let fact = cortexkit_role_llm_runner::read::NoticeFact::new(
                    notice.part,
                    &notice.send_id,
                    &notice.sender,
                    &notice.text,
                )
                .with_call_key(&notice.call_key);
                match speaks_for(notice.speaks_for.as_ref()) {
                    Some(speaks_for) => fact.with_speaks_for(speaks_for),
                    None => fact,
                }
            })
            .collect(),
    }
}

/// What an `include_display_facts` read serves about each tool call of `message`, whose tool
/// turn recorded `turn`: one per call, in the order the message made them, with its key, schema
/// pin, dispatch and finish times and why it has no answer, as the turn recorded them (see
/// [`facts_by_call`]); a call the turn has no facts for is named with none. Imported calls
/// retain the key and carrier of the runner that recorded them.
pub fn turn_times(
    message: &broca_protocol::Message,
    turn: &broca_session_store::record::TurnFacts,
) -> Vec<cortexkit_role_llm_runner::read::ToolTime> {
    use cortexkit_role_llm_runner::read::ToolTime;
    let ids: Vec<&str> = message
        .content
        .iter()
        .filter_map(|block| match block {
            broca_protocol::ContentBlock::ToolCall(call) => Some(call.tool_call_id.0.as_str()),
            _ => None,
        })
        .collect();
    ids.iter()
        .zip(facts_by_call(&ids, turn))
        .map(|(id, call)| {
            let Some(call) = call else {
                return ToolTime::new(*id);
            };
            let mut time = ToolTime::new(*id).with_call_key(&call.call_key);
            time.call_carrier = call.carrier.as_deref().map(str::to_owned);
            time.started_at = call.dispatched_at_ms;
            time.finished_at = call.finished_at_ms;
            time.unanswered = call.unanswered.map(|why| why.as_str().to_owned());
            if let Some(fact) = &call.display_fact {
                time.finished_at = fact.finished_at_ms.or(time.finished_at);
                time.outcome.clone_from(&fact.outcome);
                time.output_bytes = fact.output_bytes;
            }
            if let Some(serde_json::Value::String(pin)) = call.schema_pin.as_deref() {
                time = time.with_schema_pin(pin);
            }
            time
        })
        .collect()
}

/// The facts `turn` recorded for each of a message's tool calls `ids`, in call order. A turn
/// records the facts of the calls that have them, in the order the message made the calls, so
/// each call takes the next facts naming its id: a model's repeated call id finds each copy's
/// own.
pub fn facts_by_call<'t>(
    ids: &[&str],
    turn: &'t broca_session_store::record::TurnFacts,
) -> Vec<Option<&'t broca_session_store::record::CallFacts>> {
    let mut facts = turn.calls.iter().peekable();
    ids.iter()
        .map(|id| facts.next_if(|call| call.tool_call_id.0 == *id))
        .collect()
}

impl DisplayFacts {
    /// What an `include_display_facts` read serves from these facts, in the form
    /// `crate::serve::apply_display_facts` builds for a page message: the sender and the
    /// send's marks, for a user message the send's `client_message_id`, each tool call's
    /// facts, and for a tool results message the notices of the sends that rode on its
    /// results.
    pub fn served(&self) -> broca_core::display_facts::DisplayFacts {
        broca_core::display_facts::DisplayFacts {
            send_id: self.send_id.clone(),
            message_marks: self.message_marks(),
            sender: self.sender.clone(),
            client_message_id: self.client_message_id.clone(),
            tool_times: self.tool_times.clone(),
            notices: self
                .ride_notices
                .iter()
                .map(|fact| broca_core::projection::ProjectedNotice {
                    fact: fact.clone(),
                    // A served notice names its send by the send's id alone.
                    submission_id: String::new(),
                })
                .collect(),
            ..Default::default()
        }
    }

    /// The send's marks are absent when the send carried neither a `speaks_for` nor a true
    /// `notice`.
    fn message_marks(&self) -> Option<broca_protocol::MessageMarks> {
        let speaks_for = speaks_for(self.speaks_for.as_ref());
        if speaks_for.is_none() && !self.notice {
            return None;
        }
        let mut marks = broca_protocol::MessageMarks::default();
        marks.speaks_for = speaks_for;
        marks.notice = self.notice;
        marks.keep = self.keep;
        Some(marks)
    }
}

/// A stored `speaks_for` mark (llm-runner's `SpeaksFor` JSON) as reads serve it, or `None` when
/// there is none or it doesn't decode.
pub(crate) fn speaks_for(stored: Option<&serde_json::Value>) -> Option<broca_protocol::SpeaksFor> {
    stored.and_then(|value| serde_json::from_value(value.clone()).ok())
}
