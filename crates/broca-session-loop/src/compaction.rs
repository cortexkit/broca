//! Compaction on the current contract: what a send's calls to the compaction provider read from
//! the session's state. Those calls are Setup, notices of new entries, and rides (a call made just
//! before a request is sent, asking for a newer view when something changed, such as the model
//! or the cache expiring).
//!
//! The decisions come from `broca_core::compaction_v2`. Their inputs come from the operational
//! fold, which keeps each as a latest value (see
//! `broca_session_store::fold::operations::Operations`).

use std::sync::Arc;

use broca_core::compaction::CompactionHistory;
use broca_core::compaction_v2::{
    self as v2,
    received::ReceivedView,
    state::{Journal, State},
};
use broca_protocol::BindIdentity;
use broca_session_store::fold::conversation::Delivered;
use broca_session_store::fold::operations::{Estimate, Operations};
use broca_session_store::record::{Marker, Record, View, ViewApplied};
use broca_session_store::session::COMPACTION_PAGE_ENTRIES_IN_MEMORY;

use crate::run::{Admission, LoopError, Seams};
use crate::writer::Writer;

mod between_runs;
pub(crate) mod media;
mod notes;
pub(crate) mod prompt;
mod window;
pub use between_runs::{apply_between_runs, cut_waits, seal_between_runs, NO_STEP};
pub use window::{WeakWindow, WindowTranscript};

#[cfg(test)]
thread_local! {
    /// How many entries this thread's compacted requests rendered rather than reused.
    pub(crate) static RENDERED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// What a run whose plan names a compaction provider needs for its calls to that provider.
pub struct Ctx {
    /// Per-session compaction state and call runtime, held for the session's life by whoever
    /// owns the session.
    pub session: Arc<v2::session::Session>,
    /// The compaction provider's module and the preset the plan asks for.
    pub provider: String,
    pub preset: String,
    /// The send context of the newest accepted request, when an earlier run made it: what this
    /// run's first ride compares with. Once this run's own request is accepted, its own context
    /// is the previous one. The context is `None` when that run started outside the current
    /// compaction contract, before the session enrolled: no request on the contract preceded
    /// this run's, so its first ride compares with none.
    pub earlier: Option<(String, Option<v2::conditions::SendContext>)>,
    /// The transcript the run's reads keep between them (see [`WindowTranscript`]). A new one
    /// keeps nothing.
    pub window: WindowTranscript,
}

/// The send context of the session's newest accepted request when an earlier run than
/// `admission`'s made it, rebuilt from that run's start, which the session's id lookup finds
/// sealed or open; `None` in place of the context when that run started outside the current
/// compaction contract. A run the fold names but the session can't find is damage.
///
/// That run may have moved to another account after its start, so the account comes from
/// `previous`, read before this run's start replaced it in the fold. Without it, as when this
/// run is resumed after a restart, the account is unknown and the compaction call names no
/// account change: one that didn't happen would have the provider rewrite a prompt whose cache
/// still lives.
pub async fn earlier_context<W: Writer>(
    writer: &W,
    admission: &Admission,
    parts: &dyn crate::parts::Parts,
    previous: Option<&EndedOn>,
) -> Result<Option<(String, Option<v2::conditions::SendContext>)>, LoopError> {
    let Some(run) = writer
        .operations()
        .last_send_run
        .clone()
        .filter(|run| *run != admission.run_id)
    else {
        return Ok(None);
    };
    let missing = || {
        LoopError::Parts(format!(
            "the session names run {run} as its newest request's, but holds no start for it"
        ))
    };
    let start = writer.run_start(&run).await?.ok_or_else(missing)?;
    if start.compaction_plan_version.is_none() {
        return Ok(Some((run, None)));
    }
    let earlier = crate::run::admission_of_start(&start, parts)?;
    let mut context = send_context(&earlier);
    context.account = previous
        .filter(|previous| previous.run == run)
        .and_then(|previous| previous.account.clone());
    Ok(Some((run, Some(context))))
}

/// The account a session's latest run last sent on, by the label a compaction call names it by.
pub struct EndedOn {
    run: String,
    /// `None` when the account is one the calls don't name (see
    /// [`broca_core::compaction::view::selection_account_label`]).
    account: Option<String>,
}

impl EndedOn {
    /// The session's latest run, moves to another account included. `None` before any run.
    pub fn of(operations: &Operations) -> Option<Self> {
        let run = operations.run.as_ref()?;
        let selection = run.refrozen_auth.as_ref().or_else(|| {
            run.start
                .as_ref()
                .and_then(|start| start.auth_selection.as_ref())
        });
        Some(Self {
            run: run.run_id.clone(),
            account: selection
                .and_then(|selection| serde_json::from_value(selection.clone()).ok())
                .and_then(|selection| {
                    broca_core::compaction::view::selection_account_label(&selection)
                }),
        })
    }
}

/// Compaction state is rebuilt from the open log's records (see
/// `Session::open_log_records`): each accepted view is rebuilt from its stored edits and checked
/// against its checksum, alongside the views applied by steps and the latest marker.
///
/// The operational fold names the accepted and applied views. Every seal carries whole copies of
/// them into the new log (`carried_views`), and the session store refuses a seal that doesn't,
/// so a view the fold names but the open log doesn't hold means the log is damaged.
pub fn restore(
    records: &[(u64, Record)],
    bind: &BindIdentity,
    operations: &Operations,
) -> Result<State, String> {
    let mut state = State::default();
    for (_, record) in records {
        match record {
            Record::RunStart(_) => state.begin_run(),
            Record::StepStart(step) => state.start_step(step.step_id),
            Record::View(view) => v2::fold::restore_view(
                &mut state,
                view.version,
                view.checksum.clone(),
                &serde_json::from_value::<Vec<broca_records::record::StoredViewEdit>>(
                    view.edits.clone().parse(),
                )
                .map_err(|error| format!("a stored compaction view's edits: {error}"))?,
                view.built_through.clone(),
                view.new_signed.clone(),
                view.applied_by.clone(),
            )?,
            Record::ViewApplied(applied) => v2::fold::restore_applied(
                &mut state,
                applied.step_id,
                applied.version,
                &applied.checksum,
            )?,
            Record::Marker(marker) => v2::fold::restore_marker(
                &mut state,
                marker
                    .harness
                    .as_deref()
                    .ok_or("a compaction marker names no session")?,
                marker
                    .session
                    .as_deref()
                    .ok_or("a compaction marker names no session")?,
                marker.view_version,
                bind,
            )?,
            _ => {}
        }
    }
    let accepted = operations
        .view_accepted
        .as_ref()
        .map(|slot| (slot.version, slot.checksum.as_str()));
    let applied = operations
        .view_applied
        .as_ref()
        .map(|slot| (slot.view.version, slot.view.checksum.as_str()));
    fn names(
        slot: Option<(u64, &str)>,
        view: Option<&cortexkit_role_compaction::view::View>,
    ) -> bool {
        match (slot, view) {
            (None, None) => true,
            (Some((version, checksum)), Some(view)) => {
                version == view.version && view.checksum == *checksum
            }
            _ => false,
        }
    }
    if !names(accepted, state.latest()) || !names(applied, state.applied()) {
        return Err(
            "a compaction view the session names is missing from its open log, which every seal \
             carries it into"
                .into(),
        );
    }
    Ok(state)
}

/// [`restore`] from `writer`'s open log, for a session about to accept or apply views: on a
/// session moved in by an import, the state also learns the entry the move cut through, so it
/// refuses a view cutting before it (`views::check_moved`). Rebuilding a past request uses
/// [`restore`] alone, since the views it replays were already accepted.
pub async fn restore_live<W: Writer>(writer: &W, bind: &BindIdentity) -> Result<State, LoopError> {
    let records = writer.open_log_records().await?;
    let mut state = restore(&records, bind, writer.operations()).map_err(LoopError::Parts)?;
    state.set_moved(writer.moved_through().await?.map(moved_in_view));
    Ok(state)
}

/// The entry no view of a session may cut before, in the form views are checked against.
fn moved_in_view(moved: broca_session_store::session::MovedThrough) -> v2::views::MovedThrough {
    v2::views::MovedThrough {
        mid: moved.mid,
        ordinal: moved.ordinal,
        tag_checkpoint: moved.tag_checkpoint,
    }
}

/// The future `make` gives, on the heap. A step's stack is nearly used up by the futures nested in
/// it, so a read that most steps don't make must take no room there. `Box::pin` in the step itself
/// would still build the future in the step's own frame before moving it.
#[inline(never)]
fn on_heap<F: std::future::Future>(make: impl FnOnce() -> F) -> std::pin::Pin<Box<F>> {
    Box::pin(make())
}

/// The compaction journal appends an accepted view, an applied view and a marker durably before
/// each call returns. The marker names the session it was written for.
pub struct StoreJournal<'w, W> {
    writer: tokio::sync::Mutex<&'w mut W>,
    bind: &'w BindIdentity,
    note_route: Option<(&'w Admission, Option<u64>)>,
}

impl<'w, W: Writer> StoreJournal<'w, W> {
    pub fn new(writer: &'w mut W, bind: &'w BindIdentity) -> Self {
        Self {
            writer: tokio::sync::Mutex::new(writer),
            bind,
            note_route: None,
        }
    }

    fn with_note_route(mut self, admission: &'w Admission, floor: Option<u64>) -> Self {
        self.note_route = Some((admission, floor));
        self
    }

    async fn commit(&self, record: Record) -> Result<(), String> {
        self.writer
            .lock()
            .await
            .append(&[record], true)
            .await
            .map(|_| ())
            .map_err(|error| format!("{error:?}"))
    }
}

/// Reads a stored prompt message's released blocks back from its window message, through the
/// step's journal, which holds the writer while the request is prepared. The stored prompt has
/// `front` sealed messages in front of the window's, whose first message has ordinal
/// `window_start`.
struct StoredReadBack<'j, 'w, W> {
    journal: &'j StoreJournal<'w, W>,
    front: usize,
    window_start: u64,
}

impl<W: Writer> v2::request::ReadBack for StoredReadBack<'_, '_, W> {
    async fn read_back(
        &self,
        stored: &[broca_protocol::Message],
        positions: &[usize],
    ) -> Result<Vec<broca_protocol::Message>, String> {
        let mut out = Vec::with_capacity(positions.len());
        for &position in positions {
            let at = position
                .checked_sub(self.front)
                .ok_or("a sealed message in front of the window holds released content")?;
            let ordinal = self.window_start + at as u64;
            let whole = self
                .journal
                .writer
                .lock()
                .await
                .window_message_whole(ordinal)
                .await
                .map_err(|error| format!("reading back window message {ordinal}: {error:?}"))?;
            let mut message = stored[position].clone();
            for (index, block) in message.content.iter_mut().enumerate() {
                if block.holds_released() {
                    *block = whole.content.get(index).cloned().ok_or_else(|| {
                        format!("window message {ordinal} read back with fewer blocks")
                    })?;
                }
            }
            out.push(message);
        }
        Ok(out)
    }
}

impl<W: Writer> Journal for StoreJournal<'_, W> {
    async fn check_restored_notes(
        &self,
        boundary: &v2::state::Boundary<'_>,
        previous: Option<&cortexkit_role_compaction::view::View>,
        next: &cortexkit_role_compaction::view::View,
    ) -> Result<(), cortexkit_role_compaction::view::ViewRefusal> {
        let writer = self.writer.lock().await;
        let Some((admission, floor)) = self.note_route else {
            return Ok(());
        };
        if !notes::has_marked_notes(writer.operations()) {
            return Ok(());
        }
        let opts = notes::restore_options(&**writer, admission, floor).await;
        notes::check_restore(
            writer.operations(),
            boundary,
            previous,
            next,
            opts.as_ref().ok().map(|opts| (admission, opts)),
        )
    }
    /// A view a run's step accepted. No provider handed it over through `session.apply_view`,
    /// so it records no provider.
    async fn accepted(
        &self,
        previous: Option<&ReceivedView>,
        received: &ReceivedView,
    ) -> Result<(), String> {
        self.commit(view_record(previous, received, None)?).await
    }

    async fn applied(
        &self,
        step: u64,
        view: &cortexkit_role_compaction::view::View,
        head_kept: bool,
    ) -> Result<(), String> {
        self.commit(Record::ViewApplied(ViewApplied {
            step_id: step,
            version: view.version,
            checksum: view.checksum.to_string(),
            head_kept: Some(head_kept),
        }))
        .await
    }

    async fn marker(
        &self,
        view: &cortexkit_role_compaction::view::View,
        first_kept_mid: &str,
        first_kept_ordinal: u64,
        checkpoint: u64,
    ) -> Result<(), String> {
        // When the cut covers every entry, the first kept entry is the next message, whose id
        // isn't minted until its record is written.
        if first_kept_mid == NEXT_MID {
            return Err(
                "a compaction cut through the newest entry needs the next message's id, which \
                 isn't minted yet"
                    .into(),
            );
        }
        self.commit(Record::Marker(Marker {
            view_version: view.version,
            first_kept_mid: first_kept_mid.into(),
            first_kept_ordinal,
            checkpoint,
            harness: Some(self.bind.harness.clone()),
            session: Some(self.bind.session.clone()),
        }))
        .await
    }

    async fn entry_ordinal(&self, mid: &str) -> Result<Option<u64>, String> {
        on_heap(|| async {
            let writer = self.writer.lock().await;
            let own = writer.entry_by_mid(mid).await;
            if let Some(entry) = own.map_err(|error| format!("{error:?}"))? {
                return Ok(Some(entry.ordinal));
            }
            if writer.conversation().first_ordinal() == 1 {
                return Ok(None);
            }
            // The caller asks only whether a cut there is early enough to be refused, and any
            // place before the border is: which one a message of an earlier part has doesn't
            // matter.
            let earlier = writer.in_earlier_part(mid).await;
            Ok(earlier.map_err(|error| format!("{error:?}"))?.then_some(0))
        })
        .await
    }
}

/// How a step's request came out of compaction.
pub enum Send {
    /// The request to send: the prompt the applied view renders, with the run's settings.
    Ready(Box<broca_protocol::request::CallOptions>),
    /// The provider can't serve the run (Setup failed with no view to fall back on, or the run
    /// froze no window to state conditions from), so the run ends `compaction_unavailable`.
    Unavailable(String),
    /// The request still doesn't fit the model's window after the provider's answer, so the run
    /// ends at the context ceiling without sending it. Carries the protocol's
    /// `ContextCeilingDetail`, as `run.status` reports it.
    Ceiling(serde_json::Value),
    /// Compaction did not answer the ride after a model length refusal.
    OverflowRideUnanswered,
}

/// The error a run ends with when its compaction provider can't serve it: permanent, with code
/// `compaction_unavailable`.
pub fn unavailable_error(message: &str) -> broca_protocol::ProviderError {
    broca_protocol::ProviderError {
        provider_details: None,
        cause: None,
        provider_subcode: None,
        refusal: None,
        class: broca_protocol::ErrorClass::Permanent,
        message: message.into(),
        status: None,
        retry_after_secs: None,
        provider_code: Some("compaction_unavailable".into()),
        resets_at_ms: None,
        resets_at_source: None,
        limit_window: None,
        account_ref: None,
        credential_id: None,
        affordable_max_tokens: None,
        account_continue: None,
        media_failure: None,
    }
}

/// What the compaction code reads from the session's transcript: the entries and the stored
/// messages they match position by position.
///
/// The entries are those in the window, plus the assistant message whose tool calls are still
/// running. After a seal at a cut, history before the window is sealed, but views may still name
/// entries there: the cut's target, and messages earlier edits drop, replace or anchor an insert
/// before, which a provider may carry into every later view. Each new view is checked against
/// the entries and rejected if it names a message the transcript does not hold. So each sealed
/// entry named by the applied or accepted view is read back and put in front, with its message.
/// Rendering changes nothing: each of these entries is before the cut, which leaves it out.
///
/// A session that continues a chat doesn't hold the messages before its first one, but a view may
/// cut through the last of them. So an entry with no parts stands in for that one, in front of
/// everything else and under every view, since a view the provider answers a step with is checked
/// against the transcript read before it ([`v2::views::MovedThrough::stand_in`]).
pub struct Transcript {
    pub entries: Arc<Vec<cortexkit_role_compaction::read::Entry>>,
    /// The sealed messages put in front of the window's, for the stored prompt, with ordinals.
    pub sealed: SealedMessages,
    /// The ride envelopes of the entries' delivered texts, for rendering each ride.
    pub rides: Arc<v2::entries::RideEnvelopes>,
}

/// Sealed messages a transcript puts in front of the window's, each with its ordinal, shared by
/// every holder of the transcript.
pub type SealedMessages = Arc<Vec<(u64, Arc<broca_protocol::Message>)>>;

/// What the transcript keeps, for the open session, of the sealed entries its views name: the
/// session holds it while it's open and drops it when its history version moves (see
/// `Session::keep_sealed_derived`). Sealed history never changes otherwise, so each named entry
/// is read and projected once, by the first run that needs it.
#[derive(Default)]
struct SealedTranscript(std::sync::Mutex<SealedParts>);

#[derive(Default)]
struct SealedParts {
    /// Each sealed entry the views last asked for name, by message id.
    by_mid: std::collections::HashMap<String, SealedEntry>,
}

/// One sealed entry as read: its projection, its ordinal and message, and the texts delivered
/// with its calls, which give their rides' envelopes.
struct SealedEntry {
    entry: cortexkit_role_compaction::read::Entry,
    message: (u64, Arc<broca_protocol::Message>),
    delivered: Vec<Delivered>,
}

/// What decides which sealed entries a transcript holds: where the window starts, and the
/// applied and accepted views, each by version and checksum.
#[derive(Clone, PartialEq)]
struct BuiltFor {
    window_start: u64,
    views: [Option<(u64, String)>; 2],
}

/// The session's [`SealedTranscript`], kept by the writer's session; a new one when it keeps
/// none, or keeps nothing at all.
async fn sealed_transcript<W: Writer>(writer: &W) -> Result<Arc<SealedTranscript>, LoopError> {
    if let Some(kept) = writer.sealed_derived().await? {
        if let Ok(kept) = kept.downcast::<SealedTranscript>() {
            return Ok(kept);
        }
    }
    let fresh = Arc::new(SealedTranscript::default());
    writer.keep_sealed_derived(fresh.clone()).await?;
    Ok(fresh)
}

/// The transcript a step's compaction reads (see [`Transcript`]). The window's entries are kept
/// by the run (see [`window`]), so each read projects only the messages placed since the last
/// one. A sealed entry is read back through the session's id lookup, which finds broca's own ids
/// and an import's source ids alike, named entries close together in one read. What it reads is
/// kept for the open session (see [`SealedTranscript`]), so a view naming hundreds of sealed
/// messages reads and projects them once, not at every step. A view's cut target the session
/// doesn't hold fails the step; any other named message it doesn't hold is left out, and the
/// check refuses a view naming it, by that id.
pub async fn transcript<W: Writer>(writer: &W, ctx: &Ctx) -> Result<Transcript, LoopError> {
    let conversation = writer.conversation();
    // A session that enrolled serves its earlier messages as its enrollment decided, the global
    // system messages it suppressed as entries with no parts, which render nothing.
    let enrollment = writer.enrollment().await?;
    // Projecting a message reads its content, so the released ones it projects are read back.
    let from = ctx.window.projects_from(conversation);
    let mut whole = std::collections::HashMap::new();
    for ordinal in conversation.released_ordinals() {
        if ordinal >= from {
            whole.insert(ordinal, writer.window_message_whole(ordinal).await?);
        }
    }
    ctx.window
        .update(conversation, enrollment.as_ref(), |ordinal| {
            whole.get(&ordinal).cloned()
        })
        .map_err(LoopError::Parts)?;
    let window_start = conversation.window_start();
    let first = conversation.first_ordinal();
    if window_start <= first && first == 1 {
        ctx.window
            .set_sealed(None, Vec::new(), Vec::new(), Vec::new());
    } else {
        let key = {
            let state = ctx.session.state.lock().await;
            BuiltFor {
                window_start,
                views: [state.applied(), state.latest()]
                    .map(|view| view.map(|view| (view.version, view.checksum.to_string()))),
            }
        };
        if ctx.window.sealed_for().as_ref() != Some(&key) {
            let (entries, messages, delivered) = on_heap(|| front_entries(writer, ctx)).await?;
            ctx.window
                .set_sealed(Some(key), entries, messages, delivered);
        }
    }
    let transcript = ctx.window.transcript();
    #[cfg(debug_assertions)]
    matches_full_projection(&transcript, ctx, conversation, enrollment.as_ref());
    Ok(transcript)
}

/// What a transcript puts in front of the window's entries: the entries, their messages with
/// ordinals, and the texts delivered with their calls.
type Front = (
    Vec<cortexkit_role_compaction::read::Entry>,
    Vec<(u64, Arc<broca_protocol::Message>)>,
    Vec<(String, Vec<Delivered>)>,
);

/// The entry that stands in for the last message before the session's first one, when an earlier
/// part of the chat holds it, then the sealed entries the applied and accepted views name, in
/// ordinal order.
async fn front_entries<W: Writer>(writer: &W, ctx: &Ctx) -> Result<Front, LoopError> {
    let conversation = writer.conversation();
    let border = if conversation.first_ordinal() == 1 {
        None
    } else {
        let moved = writer.moved_through().await?;
        moved.and_then(|moved| moved_in_view(moved).stand_in())
    };
    let (mut entries, mut messages, delivered) =
        if conversation.window_start() <= conversation.first_ordinal() {
            Front::default()
        } else {
            let border = border.as_ref().map(|border| border.mid.as_str());
            sealed_entries(writer, ctx, border).await?
        };
    if let Some(border) = border {
        // Rendering lines messages up with entries by position, so the entry has one too.
        let empty = broca_protocol::Message::new(broca_protocol::content::Role::System, Vec::new());
        messages.insert(0, (border.ordinal, Arc::new(empty)));
        entries.insert(0, border);
    }
    Ok((entries, messages, delivered))
}

/// The sealed entries the applied and accepted views name, in ordinal order, with their messages
/// and delivered texts. `border` is the message before the session's first one, which it doesn't
/// hold.
async fn sealed_entries<W: Writer>(
    writer: &W,
    ctx: &Ctx,
    border: Option<&str>,
) -> Result<Front, LoopError> {
    use cortexkit_role_compaction::view::{EditOp, InsertAt};
    let conversation = writer.conversation();
    let window_start = conversation.window_start();
    // Every message the views name, each once: the cut targets, and the rest.
    let (cuts, named) = {
        let state = ctx.session.state.lock().await;
        let mut cuts = std::collections::BTreeSet::new();
        let mut named = std::collections::BTreeSet::new();
        for edit in [state.applied(), state.latest()]
            .into_iter()
            .flatten()
            .flat_map(|view| &view.edits)
        {
            match &edit.op {
                EditOp::Cut { through } => {
                    cuts.insert(through.clone());
                }
                EditOp::Drop { mid, .. }
                | EditOp::Replace { mid, .. }
                | EditOp::Insert {
                    at: InsertAt::Before(mid),
                    ..
                } => {
                    named.insert(mid.clone());
                }
                _ => {}
            }
        }
        (cuts, named)
    };
    // The ids of the window's entries, the held assistant message's included.
    let in_window: std::collections::HashSet<&str> = conversation
        .entries
        .iter()
        .chain(conversation.open_entry().map(|(_, _, state)| state))
        .filter_map(|state| state.facts.as_ref())
        .map(|facts| facts.mid.as_str())
        .collect();
    let wanted: Vec<&String> = cuts
        .union(&named)
        .filter(|mid| !in_window.contains(mid.as_str()) && border != Some(mid.as_str()))
        .collect();
    let kept = sealed_transcript(writer).await?;
    let missing: Vec<String> = {
        let parts = kept.0.lock().expect("sealed transcript");
        wanted
            .iter()
            .filter(|mid| !parts.by_mid.contains_key(mid.as_str()))
            .map(|mid| (*mid).clone())
            .collect()
    };
    let mut read = Vec::new();
    // An imported tool turn's results can span several rows; the projection reads all of them.
    let named = crate::entries::join_read_turns(
        conversation.placed,
        writer.entries_by_mid(&missing).await?,
        move |ordinal| async move {
            Ok(writer.entry_at(ordinal).await?.map(|entry| entry.message))
        },
    )
    .await?;
    for stored in named {
        if stored.ordinal >= window_start {
            continue;
        }
        let Some(mid) = stored.state.facts.as_ref().map(|facts| facts.mid.clone()) else {
            continue;
        };
        let entry = crate::entries::project(&stored).map_err(LoopError::Parts)?;
        read.push((
            mid,
            SealedEntry {
                entry,
                message: (stored.ordinal, stored.message),
                delivered: stored.state.delivered,
            },
        ));
    }
    let mut parts = kept.0.lock().expect("sealed transcript");
    parts.by_mid.extend(read);
    // Only what the current views name is kept: an entry an earlier view named and these don't
    // would otherwise stay held for as long as the session is open.
    let named_now: std::collections::HashSet<&str> =
        wanted.iter().map(|mid| mid.as_str()).collect();
    parts
        .by_mid
        .retain(|mid, _| named_now.contains(mid.as_str()));
    if let Some(mid) = cuts.iter().find(|mid| {
        !in_window.contains(mid.as_str())
            && !parts.by_mid.contains_key(*mid)
            && border != Some(mid.as_str())
    }) {
        return Err(LoopError::Parts(format!(
            "a compaction view cuts through {mid}, which the session doesn't hold"
        )));
    }
    let mut sealed: Vec<_> = wanted
        .iter()
        .filter_map(|mid| parts.by_mid.get(mid.as_str()))
        .collect();
    sealed.sort_by_key(|named| named.message.0);
    sealed.dedup_by_key(|named| named.message.0);
    Ok((
        sealed.iter().map(|named| named.entry.clone()).collect(),
        sealed.iter().map(|named| named.message.clone()).collect(),
        sealed
            .iter()
            .map(|named| (named.entry.mid.clone(), named.delivered.clone()))
            .collect(),
    ))
}

/// Debug builds check the kept transcript against the window projected whole, as every read
/// projected it before the run kept it: the same entries behind the sealed ones, and the ride
/// envelopes of the texts delivered with these entries' calls and no others.
#[cfg(debug_assertions)]
fn matches_full_projection(
    transcript: &Transcript,
    ctx: &Ctx,
    conversation: &broca_session_store::fold::conversation::Conversation,
    enrollment: Option<&broca_session_store::session::EnrollmentOverlay>,
) {
    // A window whose content is partly released can't be projected whole from memory; the
    // kept transcript holds only the shapes of those parts, so there is nothing to compare.
    let Ok(mut served) = broca_session_store::session::served_window(conversation) else {
        return;
    };
    if crate::entries::join_window_turns(conversation, &mut served, |_| None).is_err() {
        return;
    }
    let window = broca_session_store::session::EnrollmentOverlay::serve(enrollment, served);
    let full: Vec<_> = window
        .iter()
        .map(|stored| crate::entries::project(stored).expect("the kept entries projected"))
        .collect();
    let (sealed, sealed_delivered) = ctx.window.sealed_front();
    assert!(
        transcript.entries[sealed..] == full[..],
        "the kept transcript's window entries differ from the window projected whole"
    );
    let mut rides = v2::entries::RideEnvelopes::default();
    for (mid, delivered) in sealed_delivered.iter() {
        crate::entries::push_rides(&mut rides, mid, delivered);
    }
    for entry in &window {
        if let Some(facts) = &entry.state.facts {
            crate::entries::push_rides(&mut rides, &facts.mid, &entry.state.delivered);
        }
    }
    assert!(
        *transcript.rides == rides,
        "the kept transcript's ride envelopes differ from those of its entries"
    );
}

/// `opts` with the sealed messages a [`Transcript`] put in front of the window's prepended to its
/// prompt, each stamped with its own position, so the stored prompt matches the entries.
fn with_sealed(
    mut opts: broca_protocol::request::CallOptions,
    transcript: &Transcript,
) -> broca_protocol::request::CallOptions {
    if transcript.sealed.is_empty() {
        return opts;
    }
    let mut prompt: Vec<_> = transcript
        .sealed
        .iter()
        .map(|(ordinal, message)| {
            let mut message = broca_protocol::Message::clone(message);
            message.ordinal = Some(ordinal - 1);
            message
        })
        .collect();
    prompt.extend(opts.prompt.iter().cloned());
    opts.prompt = prompt;
    opts
}

/// The ordinal to seal the session's history before, if any: its marker's first kept entry when
/// that lies above the window's start, or the newest placed message when the cut covers every
/// message (a log can't start at a message not yet placed). A cut waits for the end of the step
/// that applied it (see `run::waiting_cut`), so from the next step on an open session holds only
/// the window the requests render from.
///
/// The store seals at the nearest earlier entry a log can start at, so the window may still
/// start below the cut afterwards. The session remembers each cut it sealed at, with where the
/// window then started, and doesn't ask again for that cut until the window moves, so a cut the
/// store can't reach costs one look at the open log, not one per step.
pub fn cut_to_seal<W: Writer>(writer: &W, ctx: &Ctx) -> Option<u64> {
    // A seal carries the applied view into the new log (`carried_views`), so a cut is sealed
    // only while the view that made it is the applied one.
    writer.operations().view_applied.as_ref()?;
    let conversation = writer.conversation();
    let marker = conversation.marker.as_ref()?;
    let target = marker.first_kept_ordinal.min(conversation.placed);
    let start = conversation.window_start();
    (target > start && ctx.session.seal_due(target, start)).then_some(target)
}

/// Seals the session's history before an applied cut, and starts the new open log with full
/// copies of both view slots: a seal moves the ledger out, and a stored view is a
/// change against the views before it. The copies go applied view first, then the step that
/// applied it, then the accepted view, so the fold rebuilds both slots from them.
pub async fn seal_at_cut<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    ctx: &Ctx,
    first_kept_ordinal: u64,
    after_input: bool,
) -> Result<(), LoopError> {
    seal_before(
        writer,
        ctx,
        first_kept_ordinal,
        after_input,
        (seams.now_ms)(),
    )
    .await
}

/// The body of [`seal_at_cut`], for a caller with no run going.
async fn seal_before<W: Writer>(
    writer: &mut W,
    ctx: &Ctx,
    first_kept_ordinal: u64,
    after_input: bool,
    now_ms: u64,
) -> Result<(), LoopError> {
    if writer.operations().view_applied.is_none() {
        return Err(LoopError::Parts(
            "a cut was marked with no view applied".into(),
        ));
    }
    let carry = carried_views(&*ctx.session.state.lock().await, writer.operations())?;
    let first_kept_ordinal = turn_start(writer.conversation(), first_kept_ordinal);
    // The counters read the calls and results below the cut, so released content is read back.
    let whole;
    let conversation = if writer.conversation().released_ordinals().is_empty() {
        writer.conversation()
    } else {
        whole = crate::writer::whole_conversation(writer).await?;
        &whole
    };
    let window_repetition = spanning_repetition(
        conversation,
        first_kept_ordinal,
        after_input.then_some(writer.session_id()).as_deref(),
    )?;
    writer
        .seal_at_entry(
            first_kept_ordinal,
            &broca_session_store::session::Carry {
                records: &carry,
                window_repetition,
            },
            now_ms,
        )
        .await?;
    Ok(())
}

/// Seals an imported session's history before the cut of the view its owner installed, before the
/// session runs any step, as its first step would have sealed it: the window then starts at the
/// first kept entry, so the session is no larger to open, read or run than the history its
/// requests render. `carry` is the installed view and the record applying it, which the new open
/// log must hold. Repetition counters are kept as a run starting now counts them, from its first
/// model answer after its input, which an import's seeded run never has.
pub async fn seal_installed_cut<W: Writer>(
    writer: &mut W,
    first_kept_ordinal: u64,
    carry: &[Record],
    now_ms: u64,
) -> Result<(), LoopError> {
    let first_kept_ordinal = turn_start(writer.conversation(), first_kept_ordinal);
    let window_repetition = spanning_repetition(
        writer.conversation(),
        first_kept_ordinal,
        Some(writer.session_id()).as_deref(),
    )?;
    writer
        .seal_at_entry(
            first_kept_ordinal,
            &broca_session_store::session::Carry {
                records: carry,
                window_repetition,
            },
            now_ms,
        )
        .await?;
    Ok(())
}

/// The request step `step` sent, rebuilt from stored state without calling the compaction
/// provider: the views the session recorded replace its answers. The compaction state is restored
/// from the open log, and the prompt is rendered from the view the session recorded as applied for
/// that step, by the same render and finish as a live send's (see `prepare`). For checking requests
/// rebuilt from stored sessions against the bytes that were sent.
pub async fn offline_prompt<W: Writer>(
    writer: &W,
    admission: &Admission,
    bind: &BindIdentity,
    step: u64,
    opts: broca_protocol::request::CallOptions,
) -> Result<broca_protocol::request::CallOptions, LoopError> {
    offline_prompt_with_view(writer, admission, bind, step, opts, false).await
}

pub(crate) async fn offline_prompt_with_view<W: Writer>(
    writer: &W,
    admission: &Admission,
    bind: &BindIdentity,
    step: u64,
    opts: broca_protocol::request::CallOptions,
    prospective: bool,
) -> Result<broca_protocol::request::CallOptions, LoopError> {
    let records = writer.open_log_records().await?;
    let state = restore(&records, bind, writer.operations()).map_err(LoopError::Parts)?;
    let mut view = state.shared_view_for_step(step);
    let session = Arc::new(v2::session::Session::default());
    *session.state.lock().await = state;
    let ctx = Ctx {
        session,
        provider: String::new(),
        preset: String::new(),
        earlier: None,
        window: WindowTranscript::default(),
    };
    let transcript = transcript(writer, &ctx).await?;
    if prospective {
        let floor = floor_through(
            writer,
            &transcript.entries,
            opts.render_episodes.signed_floor,
        )
        .await?;
        if let Ok(conditions) = conditions_for(
            writer,
            admission,
            &transcript.entries,
            false,
            floor.as_deref(),
        ) {
            let state = ctx.session.state.lock().await;
            let plan_version = view_plan_version(admission);
            let next = v2::shown::next_request_view(
                &state,
                &transcript.entries,
                &conditions,
                plan_version,
                None,
            );
            let boundary = v2::state::Boundary {
                step,
                entries: &transcript.entries,
                rules: &conditions.rules,
                floor: v2::host::view_floor(&conditions),
                plan_version,
                next_mid: "",
            };
            view = next
                .filter(|next| {
                    notes::check_restore(
                        writer.operations(),
                        &boundary,
                        state.applied(),
                        next,
                        Some((admission, &opts)),
                    )
                    .is_ok()
                })
                .or_else(|| state.applied())
                .cloned()
                .map(Arc::new);
        }
    }
    let opts = with_sealed(opts, &transcript);
    let rides = placed_rides(&transcript.rides, admission);
    let prompt = v2::render::prompt_with_rides(
        &opts.prompt,
        &transcript.entries,
        &rides,
        view.as_ref().map_or(&[][..], |view| view.edits.as_slice()),
        // A view's inserted image is no medium the session captured: the prompt names it by
        // reference, and its bytes come from the view itself.
        v2::host::image_reference,
    )
    .map_err(LoopError::Parts)?;
    let media = view
        .as_deref()
        .map(v2::host::inserted_media)
        .unwrap_or_default();
    let mut request = finish(&opts, prompt, media, admission).map_err(LoopError::Parts)?;
    request.applied_view_version = view.as_ref().map_or(0, |view| view.version);
    Ok(request)
}

/// The ride envelopes a request of `admission`'s run renders with: the window's own, or, for a
/// run whose rides go after the turn's results (a probe placement, see
/// `crate::run::rides_after_results`), a copy that says so.
fn placed_rides(
    rides: &Arc<v2::entries::RideEnvelopes>,
    admission: &Admission,
) -> Arc<v2::entries::RideEnvelopes> {
    if !crate::run::rides_after_results(admission) {
        return Arc::clone(rides);
    }
    let mut placed = (**rides).clone();
    placed.set_after_results(true);
    Arc::new(placed)
}

/// Seals the session's ledger with no cut, carrying copies of its compaction views, as a seal
/// must (see `Carry::records`). `session` is the session's compaction state, as the actor holds
/// it.
pub async fn seal_ledger<W: Writer>(
    writer: &mut W,
    session: &v2::session::Session,
    now_ms: u64,
) -> Result<(), LoopError> {
    let carry = carried_views(&*session.state.lock().await, writer.operations())?;
    writer
        .seal_ledger(
            &broca_session_store::session::Carry {
                records: &carry,
                window_repetition: None,
            },
            now_ms,
        )
        .await?;
    Ok(())
}

/// Whole copies of the views a seal must carry into the new log: the applied view and a
/// `ViewApplied` naming it for the step that applied it, then the accepted view when it's a
/// newer one, stored as its change against the applied view carried just before it. Each copy
/// names the provider the state holds for it, so the new log restores who handed each view
/// over. Empty when the session names no view.
pub fn carried_views(state: &State, operations: &Operations) -> Result<Vec<Record>, LoopError> {
    carried(state, operations, |_| true)
}

/// What an undo at message `ordinal` carries into the new log (`Session::revert_carrying`): the
/// views of [`carried_views`] that cut nothing, or cut through a message the undo leaves or
/// through the last one before the session's first. A view that cuts through an undone message
/// can't be rendered any more, so the session drops it. An edit that names an undone message is
/// left out when the view is rendered.
pub async fn views_kept_by_undo<W: Writer>(
    writer: &W,
    bind: &BindIdentity,
    ordinal: u64,
) -> Result<Vec<Record>, LoopError> {
    let records = writer.open_log_records().await?;
    let state = restore(&records, bind, writer.operations()).map_err(LoopError::Parts)?;
    let mut gone = Vec::new();
    for view in [state.applied(), state.latest()].into_iter().flatten() {
        let Some(through) = v2::views::cut_through(view) else {
            continue;
        };
        let kept = match writer.entry_by_mid(through).await? {
            Some(entry) => entry.ordinal < ordinal,
            None => writer
                .moved_through()
                .await?
                .is_some_and(|moved| moved.mid == through),
        };
        if !kept {
            gone.push(view.version);
        }
    }
    carried(&state, writer.operations(), |version| {
        !gone.contains(&version)
    })
}

/// [`carried_views`], without those whose version `keeps` doesn't name.
fn carried(
    state: &State,
    operations: &Operations,
    keeps: impl Fn(u64) -> bool,
) -> Result<Vec<Record>, LoopError> {
    let record = |previous: Option<&ReceivedView>, view: &ReceivedView, by: Option<&str>| {
        view_record(previous, view, by).map_err(LoopError::Parts)
    };
    let mut carry = Vec::new();
    let applied = match (state.applied_received(), &operations.view_applied) {
        (Some(applied), Some(_)) if !keeps(applied.view().version) => None,
        (Some(applied), Some(slot)) => {
            carry.push(record(None, applied, state.applied_by())?);
            // A copy of a view the session already applied, which rebuilds nothing, so a plan
            // change waiting for a prefix rebuild never counts it.
            carry.push(Record::ViewApplied(ViewApplied {
                step_id: slot.step_id,
                version: applied.view().version,
                checksum: applied.view().checksum.to_string(),
                head_kept: Some(true),
            }));
            Some(applied)
        }
        (None, None) => None,
        _ => {
            return Err(LoopError::Parts(
                "the compaction state and the store disagree on the applied view".into(),
            ))
        }
    };
    if let Some(latest) = state.latest_received().filter(|latest| {
        let version = latest.view().version;
        let copied = applied.is_some_and(|applied| applied.view().version == version);
        !copied && keeps(version)
    }) {
        carry.push(record(applied, latest, state.accepted_by())?);
    }
    Ok(carry)
}

/// The `View` record of `view`, accepted after `previous`: its edits stored as their change
/// against `previous`, its build metadata as the provider sealed it, and `applied_by`, the
/// provider that handed it over through `session.apply_view` (`None` for a view a run's step
/// accepted).
pub fn view_record(
    previous: Option<&ReceivedView>,
    view: &ReceivedView,
    applied_by: Option<&str>,
) -> Result<Record, String> {
    let edits = serde_json::to_value(v2::storage::encode(previous, view))
        .map_err(|error| error.to_string())?;
    let sealed = view.view();
    Ok(Record::View(View {
        version: sealed.version,
        checksum: sealed.checksum.to_string(),
        edits: edits.into(),
        built_through: sealed.built_through.clone(),
        new_signed: sealed.new_signed.clone(),
        applied_by: applied_by.map(str::to_owned),
    }))
}

/// The ordinal a seal at `ordinal` keeps from. A log starts at an input or an assistant message,
/// never at a tool turn's results, so a cut whose first kept message is a tool turn's results
/// keeps from the assistant message whose calls they answer, as the store's seal does
/// (`seal_at_entry`). The repetition counters taken for the seal then end where the sealed
/// history ends: after a call's result, never between the two. Taken at the results instead,
/// they refuse, and every run of the session fails before its first request.
fn turn_start(
    conversation: &broca_session_store::fold::conversation::Conversation,
    ordinal: u64,
) -> u64 {
    let mut start = ordinal;
    while start > conversation.window_start()
        && conversation
            .window_message(start)
            .is_some_and(|message| message.role() == broca_protocol::content::Role::Tool)
    {
        start -= 1;
    }
    start
}

/// The repetition counters a cut before ordinal `first_kept` must keep: when the cut splits a
/// run that already took steps below it, that run's counters over those steps, continuing from
/// the counters the window already kept for it when it spanned the previous cut too. `None`
/// when no run's steps are split.
fn spanning_repetition(
    conversation: &broca_session_store::fold::conversation::Conversation,
    first_kept: u64,
    corrected_session: Option<&str>,
) -> Result<Option<serde_json::Value>, LoopError> {
    let window_start = conversation.window_start();
    let episodes = &conversation.episodes;
    let Some(at) = episodes
        .iter()
        .rposition(|episode| episode.start < first_kept)
    else {
        return Ok(None);
    };
    if episodes
        .get(at + 1)
        .is_some_and(|next| next.start <= first_kept)
    {
        return Ok(None);
    }
    let run = &episodes[at];
    // The run's window messages below the cut. When the run started before the window, its
    // earlier steps are counted in the counters the window kept.
    let from = run.start.max(window_start);
    // The counters read call inputs and results, so the messages must be held.
    let mut below = Vec::new();
    for ordinal in from..first_kept {
        if let Some(message) = conversation.held_message(ordinal).map_err(not_held)? {
            below.push(broca_protocol::Message::clone(message));
        }
    }
    let seed =
        match (run.start < window_start, &conversation.window_repetition) {
            (true, Some(seed)) => Some(serde_json::from_value(seed.clone()).map_err(|error| {
                LoopError::Parts(format!("stored repetition counters: {error}"))
            })?),
            _ => None,
        };
    // Counting starts at the run's first step; its input before that has nothing to count.
    let corrected_start = match corrected_session {
        Some(session) => {
            match crate::repetition::first_answer(conversation, run.start as usize - 1, session) {
                Some(first) => Some((first as u64 + 1).saturating_sub(from) as usize),
                None => return Ok(None),
            }
        }
        None => None,
    };
    let steps = match &seed {
        Some(_) => &below[..],
        None if corrected_start.is_some() => &below[corrected_start.unwrap().min(below.len())..],
        None => match below
            .iter()
            .position(|message| message.role == broca_protocol::content::Role::Assistant)
        {
            Some(first_step) => &below[first_step..],
            None => return Ok(None),
        },
    };
    use broca_core::repetition::RepetitionCheckpointTaken as Taken;
    match broca_core::repetition::repetition_checkpoint(steps, seed.as_ref()) {
        Taken::Taken(checkpoint) => serde_json::to_value(checkpoint)
            .map(Some)
            .map_err(|error| LoopError::Parts(error.to_string())),
        Taken::CallsWaiting => Err(LoopError::Unsupported(
            "a compaction cut between a tool call and its result",
        )),
        Taken::SeedRejected => Err(LoopError::Parts(
            "stored repetition counters were taken under other warning rules".into(),
        )),
    }
}

/// The run's frozen choices in the shape read by compaction conditions. The admission does not
/// include the model variant, service tier, or account choice, so those read as none.
/// What a ride compares between `admission`'s run and another: [`v2::host::context_of`], with
/// how the run's request sends an effort change, read from its render config
/// (`broca_provider::effort_change`). A config that doesn't read as one keeps no cache across a
/// change, so the change rides.
fn send_context(admission: &Admission) -> v2::conditions::SendContext {
    with_effort_facts(
        v2::host::context_of(&frozen(admission), admission.manifest.as_deref()),
        &admission.render_config,
    )
}

/// `context` with the effort facts of the run whose render config is `render_config`.
fn with_effort_facts(
    mut context: v2::conditions::SendContext,
    render_config: &serde_json::Value,
) -> v2::conditions::SendContext {
    if let Ok(config) =
        serde_json::from_value::<broca_provider::wire::FrozenRenderConfig>(render_config.clone())
    {
        context.thinking = broca_provider::effort_change::thinking_mode(&config);
        context.effort_keeps_cache = broca_provider::effort_change::keeps_cache(&config);
    }
    context
}

pub fn frozen(admission: &Admission) -> v2::host::Frozen<'_> {
    v2::host::Frozen {
        model: &admission.model,
        variant: admission.variant.as_deref(),
        service_tier: admission.service_tier,
        frozen_render_config: &admission.render_config,
        tools: &admission.tools,
        // A planned run's system text is its plan's, which the send context reads from the
        // manifest; only an unplanned run's own system text counts here.
        global_system: (admission.manifest.is_none() && !admission.global_system.is_empty())
            .then_some(admission.global_system.as_slice()),
        auth_selection: admission.auth_selection.as_ref(),
        context_limit: admission.context_limit,
        // The generation field still names the caller's input for repeated-send checks.
        // Leaving it out here makes Setup use the effective cap frozen in the renderer.
        max_output_tokens: if admission.routed_limits {
            None
        } else {
            admission.generation.max_output_tokens
        },
    }
}

/// The context of the newest request the provider accepted, which a ride compares with the
/// current run's. `None` before any.
fn previous<W: Writer>(
    writer: &W,
    admission: &Admission,
    ctx: &Ctx,
) -> Result<Option<v2::conditions::SendContext>, LoopError> {
    match writer.operations().last_send_run.as_deref() {
        None => Ok(None),
        Some(run) if run == admission.run_id => Ok(Some(send_context(admission))),
        Some(run) => match &ctx.earlier {
            Some((earlier, context)) if earlier == run => Ok(context.clone()),
            _ => Err(LoopError::Parts(format!(
                "the newest request's run {run} has no context loaded"
            ))),
        },
    }
}

/// The conditions a step's compaction calls state, as specified by `host::conditions_of`. On a
/// session that enrolled in the current compaction contract, the messages placed before it
/// report no usage, so until a step on the contract reports its own, the session's fill is the
/// prompt size the newest step before the enrollment reported
/// (`crate::enroll::last_prompt_tokens`).
///
/// Each reading names the view its request was rendered under (`last_prompt_view`), so the
/// provider can tell a reading taken before its newest view applied from one taken under it
/// ([`prompt_view`]). A reading that can't be tied to a view is not stated at all: it measured a
/// prompt broca didn't build, and a provider would read it as the size of the current one.
fn conditions_for<W: Writer>(
    writer: &W,
    admission: &Admission,
    entries: &[cortexkit_role_compaction::read::Entry],
    chained: bool,
    signed_floor: Option<&str>,
) -> Result<cortexkit_role_compaction::notice::Conditions, String> {
    let conversation = writer.conversation();
    let operations = writer.operations();
    let mut conditions = v2::host::conditions_of(
        &frozen(admission),
        entries,
        chained,
        None,
        signed_floor,
        &|entry| prompt_view(conversation, operations, entry),
        // Appended positions distinguish even unsynced states, unlike a durability frontier.
        // Seal/revert/recovery preserve their high-water (session/{seal,revert,recover}.rs).
        // A torn tail may rewind on reopen, but a fresh Runtime lane always sends Setup first,
        // replacing the provider's held stamp before any notice or ride (runtime::Lane::default).
        Some(writer.next_seq().saturating_sub(1)),
    )?;
    if conditions.last_prompt_view.is_none() {
        // Only an imported session's reading from before its own first step gets here: the
        // source runner measured it on its own prompt. Until a step of this session reports
        // one, the session states no reading rather than one a provider would misplace.
        conditions.last_prompt_tokens = None;
    }
    if conditions.last_prompt_tokens.is_none() && operations.enrolled.is_some() {
        conditions.last_prompt_tokens = crate::enroll::last_prompt_tokens(operations);
        // That step ran before the session was on the contract, when no compaction view
        // applied, so its request carried none.
        conditions.last_prompt_view = conditions.last_prompt_tokens.map(|_| 0);
    }
    Ok(conditions)
}

/// The id of the entry the session's signed floor goes through (`floor` is the floor's ordinal,
/// [`crate::run::signed_floor`]), wherever the session holds that entry: among `entries` when
/// they hold it, else read from the session, sealed history included. The floor is stated by
/// this id on every notice, ride and check. Were it looked for only among the entries a call
/// has in hand, the floor would come and go with them, and vanish once its entry is sealed;
/// a provider reads each such absence as no floor at all.
pub async fn floor_through<W: Writer>(
    writer: &W,
    entries: &[cortexkit_role_compaction::read::Entry],
    floor: Option<u64>,
) -> Result<Option<String>, LoopError> {
    let Some(through) = floor.filter(|floor| *floor > 0) else {
        return Ok(None);
    };
    if let Some(mid) = v2::host::floor_entry(Some(through), entries) {
        return Ok(Some(mid.to_owned()));
    }
    // A newer ID would exempt reasoning the wire can still echo. If this exact ID cannot
    // be resolved, the compaction provider gets no signed-reasoning exemption.
    Ok(match writer.entry_mid_at(through).await {
        Ok(Some(mid)) => Some(mid),
        _ => writer.entry_mid_at(through).await.ok().flatten(),
    })
}

/// The version of the view under which the request whose usage `entry` reports was rendered,
/// `0` when it was rendered under none. The step that wrote the message recorded that view in
/// the message's entry facts (`generated_under`, `crate::entries::written_under`), from the
/// view applied when the message was placed: the step's own `ViewApplied` goes in before its
/// request is sent, and no later step's can come before the message, so it is the view that
/// request carried. A message converted from the old log format carries facts projected by the
/// same rule, naming a view whenever one applied before the step.
///
/// A message with no view recorded was written under none, unless broca didn't write it: only
/// an import places messages that carry usage broca didn't measure (another runner's, under
/// views this session never numbered), and it records no view for them. On an imported
/// session such a message is told apart by its facts (`native`), which the window holds; one
/// the window no longer holds can't be tied to a view either. Both give `None`, and
/// [`conditions_for`] then states no reading.
fn prompt_view(
    conversation: &broca_session_store::fold::conversation::Conversation,
    operations: &broca_session_store::fold::operations::Operations,
    entry: &cortexkit_role_compaction::read::Entry,
) -> Option<u64> {
    if let Some(view) = &entry.generated_under {
        return Some(view.version);
    }
    // `Operations::imported_ids` is set exactly on a session an import seeded.
    if operations.imported_ids.is_none() {
        return Some(0);
    }
    conversation
        .entries
        .iter()
        .chain(conversation.open_entry.iter())
        .filter_map(|state| state.facts.as_ref())
        .find(|facts| facts.mid == entry.mid)?
        .native
        .then_some(0)
}

/// Completes a compacted prompt from `prompt`, using the run's settings, the rendering inputs and
/// the system text above it. `media` holds the bytes of the images the applied view inserted.
fn finish(
    boundary: &broca_protocol::request::CallOptions,
    prompt: Vec<broca_protocol::Message>,
    media: broca_protocol::request::ViewMedia,
    admission: &Admission,
) -> Result<broca_protocol::request::CallOptions, String> {
    let opts = v2::render::options(boundary, prompt);
    let mut opts = v2::systems::view(opts, &admission.global_system)?;
    opts.view_media = std::sync::Arc::new(media);
    Ok(opts)
}

/// The version the run's views are checked and planned at, from the plan version its admission
/// recorded (`v2::conditions::ViewPlanVersion`).
pub fn view_plan_version(admission: &Admission) -> v2::conditions::ViewPlanVersion {
    v2::conditions::ViewPlanVersion::of_run(admission.compaction_plan_version)
}

/// The plan version a new run records: broca's recorded version on the compaction contract
/// (`v2::conditions::RECORDED_PLAN_VERSION`), none off it.
pub(crate) fn recorded_plan_version(contract: bool) -> Option<u32> {
    contract.then_some(v2::conditions::RECORDED_PLAN_VERSION)
}

/// Applies at step `step`'s boundary the view the provider handed over, if it still fits the
/// transcript, and finishes a marker a crash left owed before the step starts. `Err` from the
/// inner result means the run must end `compaction_unavailable`.
pub async fn apply_boundary<W: Writer, P, T>(
    writer: &mut W,
    admission: &Admission,
    seams: &Seams<'_, P, T>,
    ctx: &Ctx,
    step: u64,
    signed_floor: Option<u64>,
) -> Result<Result<(), String>, LoopError> {
    let entries = transcript(writer, ctx).await?.entries;
    let floor = floor_through(writer, &entries, signed_floor).await?;
    // The last serving model's fill isn't measured on this storage yet, so the newest entry's
    // own reported prompt stands for the session's fill.
    let conditions = match conditions_for(writer, admission, &entries, false, floor.as_deref()) {
        Ok(conditions) => conditions,
        Err(message) => return Ok(Err(message)),
    };
    let journal = StoreJournal::new(writer, &seams.bind).with_note_route(admission, signed_floor);
    v2::request::apply_boundary(
        &ctx.session.state,
        &ctx.session.runtime,
        &journal,
        v2::state::Boundary {
            step,
            entries: &entries,
            rules: &conditions.rules,
            floor: v2::host::view_floor(&conditions),
            plan_version: view_plan_version(admission),
            next_mid: NEXT_MID,
        },
    )
    .await
    .map_err(LoopError::Parts)?;
    Ok(Ok(()))
}

/// Prepares step `step`'s request: Setup when the provider needs it, a ride when something
/// changed, the notices owed, and the prompt rendered from the run's stored prompt, `stored`,
/// brought up to date for the step. `opts` carries the request's settings; its own prompt is
/// left empty. `rendered` keeps what the run has rendered for each entry, for the next step to
/// reuse.
///
/// `moved_from` is set when the step is prepared again after the run moved to another account
/// inside it: the run's last accepted request was sent under that admission, so the ride
/// compares the current account with that admission's account, and names the change.
/// `overflow` is set when the step is prepared again after the model provider refused its
/// request as too long: the step then rides `over_limit` for a smaller view.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn prepare<W: Writer, P: broca_core::provider::Provider, T>(
    writer: &mut W,
    admission: &Admission,
    seams: &Seams<'_, P, T>,
    ctx: &Ctx,
    step: u64,
    mut opts: broca_protocol::request::CallOptions,
    episodes: &Arc<broca_protocol::request::RenderHistory>,
    kept: &mut prompt::KeptPrompt,
    rendered: &v2::render::RenderCache,
    moved_from: Option<&Admission>,
    overflow: Option<&broca_protocol::ProviderError>,
    media_step: &mut media::Step,
    media_replay: bool,
    after_apply: v2::request::AfterApply,
) -> Result<Send, LoopError> {
    let window_start = writer.conversation().window_start();
    // Applying a waiting plan can prepare the same step again after its first render sealed a
    // cut. The stored prompt and transcript must describe the same window: the renderer pairs
    // them by position and reads released blocks back using ordinals in that window.
    if kept.window_moved(window_start) {
        let enrollment = writer.enrollment().await?;
        kept.update(
            writer,
            episodes,
            enrollment.as_ref(),
            crate::repetition::after_input(&admission.render_config),
        )
        .await?;
        Arc::make_mut(&mut opts.render_episodes)
            .episodes
            .clone_from(
                &kept
                    .request_episodes(episodes, enrollment.as_ref())
                    .episodes,
            );
    }
    let transcript = transcript(writer, ctx).await?;
    // The stored prompt puts the sealed messages the transcript names in front of the window's.
    let front = transcript.sealed.len();
    let stored = kept.stored(&transcript.sealed);
    let entries = Arc::clone(&transcript.entries);
    let now = (seams.now_ms)();
    let last_cache = writer.operations().last_cache_send.clone();
    let chained = seams.provider.history_edit_cost()
        == Some(broca_core::compaction_provider::notice::HistoryEditCost::FullResend);
    // The request carries the session's signed floor, which the compaction calls report.
    let floor = floor_through(writer, &entries, opts.render_episodes.signed_floor).await?;
    let mut conditions =
        match conditions_for(writer, admission, &entries, chained, floor.as_deref()) {
            Ok(conditions) => conditions,
            Err(message) => return Ok(Send::Unavailable(message)),
        };
    if admission.routed_limits {
        ctx.session
            .runtime
            .require_routed_limits(conditions.context_window, conditions.output_reserve)
            .await;
    }
    if media_step.fallback {
        conditions.rules.media = media::fallback_limits(&admission.render_config);
    }
    let current = send_context(admission);
    let previous = previous(writer, moved_from.unwrap_or(admission), ctx)?;
    let plane = v2::runtime::BoundPlane {
        plane: seams.compaction_plane,
        provider: &ctx.provider,
        bind: &seams.bind,
        scope: admission.send.scope.as_ref(),
    };
    // A ride renders by its envelope; text delivered before envelopes existed renders the way it
    // always did.
    let rides = placed_rides(&transcript.rides, admission);
    #[cfg(test)]
    let rendered_before = rendered.rendered();
    ctx.session
        .runtime
        .tokens
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .configure(&frozen(admission), admission.manifest.as_deref());
    notes::count(
        writer,
        admission,
        ctx,
        &transcript,
        &mut conditions,
        notes::Next::Step(step, &opts, stored),
    )
    .await;
    let journal = StoreJournal::new(writer, &seams.bind)
        .with_note_route(admission, opts.render_episodes.signed_floor);
    let read_back = StoredReadBack {
        journal: &journal,
        front,
        window_start,
    };
    let serving = media::serving_config(&admission.render_config, media_step.fallback);
    let shape = |prompt: &[broca_protocol::Message]| {
        broca_provider::media_request::shape_over(serving, prompt)
    };
    let prepared = v2::request::prepare_reading_back(
        &ctx.session.state,
        &ctx.session.runtime,
        &journal,
        &plane,
        v2::request::At {
            after_apply,
            step,
            preset: &ctx.preset,
            entries: &entries,
            rides: &rides,
            stored,
            conditions: &conditions,
            plan_version: view_plan_version(admission),
            previous: previous.as_ref(),
            current: &current,
            // Expiry counts from the last request that reached the cache, by the lifetime that
            // request asked the provider for; it's claimed only on a run whose own requests ask
            // for one.
            cache_expired: v2::conditions::cache_proven_expired(
                last_cache.as_ref().and_then(|send| send.requested_ttl_ms),
                last_cache.as_ref().map(|send| send.sent_at_ms),
                now,
            ),
            detects_cache_expired: crate::run::requested_cache_ttl(admission).is_some(),
            after_page_entry_budget: COMPACTION_PAGE_ENTRIES_IN_MEMORY,
            chain_reset: chained && seams.provider.prepare_chain_reset(),
            now,
            next_mid: NEXT_MID,
            render: Some(rendered),
            overflow: overflow.map(|error| v2::request::Overflow {
                request_tokens: broca_core::compaction::view::reported_prompt_tokens(
                    &error.message,
                ),
            }),
            media_over: media_step.pending.as_deref(),
            // Routing may still choose a scheduled fallback after plan notes are projected.
            // Don't use source geometry for a request that may be sent to a different model.
            media_shape: (media_step.shape_ride_available()
                && seams.provider.refusal_fallback_model().is_none())
            .then_some(&shape as &(dyn Fn(&[broca_protocol::Message]) -> Vec<_> + Sync)),
            media_reentry: media_step.reentering(),
            media_replay: media_replay || media_step.replaying(),
        },
        &read_back,
        // A view's inserted image is no medium the session captured: the prompt names it by
        // reference, and its bytes come from the view itself (`Prepared::Ready::media`).
        v2::host::image_reference,
        // The byte guard doesn't measure tokens. Only a provider refusal can establish that
        // the prompt exceeded this route's token window.
        |_prompt| Ok(0),
    )
    .await
    .map_err(LoopError::Parts)?;
    #[cfg(test)]
    RENDERED
        .with(|count| count.set(count.get() + (rendered.rendered() - rendered_before) as usize));
    match prepared {
        v2::request::Prepared::Ready {
            prompt,
            applied,
            restored,
            releasable,
            media,
            media_managed,
            media_frozen,
            media_ride,
            ..
        } => {
            media_step.prepared(media_frozen, media_ride);
            let mut request =
                Box::new(finish(&opts, prompt, media, admission).map_err(LoopError::Parts)?);
            request.applied_view_version = applied.as_ref().map_or(0, |view| view.version);
            request.media_fit = media_step.fit(media_managed);
            release_unread(writer, kept, &restored, &releasable, window_start).await?;
            seams
                .provider
                .set_cache_evidence_view(applied.map(|view| view.version));
            Ok(Send::Ready(request))
        }
        v2::request::Prepared::CompactionUnavailable => Ok(Send::Unavailable(
            "compaction provider Setup is unavailable".into(),
        )),
        v2::request::Prepared::OverflowRideUnanswered => Ok(Send::OverflowRideUnanswered),
        v2::request::Prepared::ContextCeiling {
            request_tokens,
            usable_window,
        } => serde_json::to_value(broca_protocol::ContextCeilingDetail::new(
            usable_window,
            request_tokens,
            "over_window",
        ))
        .map(Send::Ceiling)
        .map_err(|error| LoopError::Parts(error.to_string())),
    }
}

/// After a step's request is rendered: the stored prompt holds `restored`, the messages the
/// render read back, whole again, and the content the render didn't read, `releasable`, leaves
/// memory, in the stored prompt and in every copy of the window the writer reaches. A released
/// block stays in the session's open log, and any later reader that needs it reads it back.
/// The window's first message has ordinal `window_start`.
async fn release_unread<W: Writer>(
    writer: &mut W,
    kept: &mut prompt::KeptPrompt,
    restored: &[(usize, broca_protocol::Message)],
    releasable: &[(usize, Vec<usize>)],
    window_start: u64,
) -> Result<(), LoopError> {
    for (position, message) in restored {
        kept.restore(*position, message)?;
    }
    if releasable.is_empty() {
        return Ok(());
    }
    let conversation = writer.conversation();
    let released = kept.release(releasable, window_start, |ordinal, index, block| {
        use broca_session_store::fold::conversation::BlockRef;
        conversation
            .window_message(ordinal)
            .and_then(|message| message.blocks().nth(index))
            .is_some_and(|window| match window {
                BlockRef::Held(held) => held == block,
                // Released by an earlier run: this run's prompt copied the block in whole when it
                // read the window back, and releases it again when it is that same block.
                BlockRef::Released(shape) => shape.is_of(block),
            })
    });
    if !released.is_empty() {
        writer.release(&released).await?;
    }
    Ok(())
}

/// Tells the compaction provider about entries written since its last notice. The run loop calls
/// this after each durable model step.
/// `signed_floor` is the session's signed floor ([`crate::run::signed_floor`]).
pub async fn notice<W: Writer, P, T>(
    writer: &W,
    admission: &Admission,
    seams: &Seams<'_, P, T>,
    ctx: &Ctx,
    signed_floor: Option<u64>,
    episodes: Option<&Arc<broca_protocol::request::RenderHistory>>,
) -> Result<(), LoopError> {
    notice_for_route(writer, admission, seams, ctx, signed_floor, episodes, false).await
}

pub(crate) async fn notice_for_route<W: Writer, P, T>(
    writer: &W,
    admission: &Admission,
    seams: &Seams<'_, P, T>,
    ctx: &Ctx,
    signed_floor: Option<u64>,
    episodes: Option<&Arc<broca_protocol::request::RenderHistory>>,
    fallback: bool,
) -> Result<(), LoopError> {
    // Without a frozen window no conditions can be stated, so nothing is announced; the next
    // step's boundary ends the run.
    if admission.context_limit.is_none() {
        return Ok(());
    }
    let transcript = transcript(writer, ctx).await?;
    let entries = &transcript.entries;
    ctx.session
        .runtime
        .tokens
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .configure(&frozen(admission), admission.manifest.as_deref());
    let floor = floor_through(writer, entries, signed_floor).await?;
    // Conditions that can't be stated announce nothing either: the next step's boundary meets
    // the same failure and ends the run `compaction_unavailable` (`apply_boundary`), once the
    // step's tool batch has closed, rather than failing the run here with its tool turn open.
    let Ok(mut conditions) = conditions_for(writer, admission, entries, false, floor.as_deref())
    else {
        return Ok(());
    };
    if fallback {
        conditions.rules.media = media::fallback_limits(&admission.render_config);
    }
    notes::count(
        writer,
        admission,
        ctx,
        &transcript,
        &mut conditions,
        notes::Next::Boundary(episodes),
    )
    .await;
    let (applied, own) = {
        let state = ctx.session.state.lock().await;
        (state.applied_identity(), state.own_entries(entries))
    };
    let mut setup = v2::conditions::setup_request(
        &ctx.preset,
        &conditions,
        (seams.now_ms)(),
        false,
        COMPACTION_PAGE_ENTRIES_IN_MEMORY,
    );
    setup.applied_view = applied.clone();
    setup.newest = v2::views::newest(own);
    ctx.session.runtime.observe(own);
    ctx.session
        .runtime
        .flush(
            &v2::runtime::BoundPlane {
                plane: seams.compaction_plane,
                provider: &ctx.provider,
                bind: &seams.bind,
                scope: admission.send.scope.as_ref(),
            },
            &setup,
            &conditions,
            applied.as_ref(),
        )
        .await;
    Ok(())
}

/// What a run tells its session's compaction provider about changes outside its own steps: once
/// the run's end is durable, once a tool batch's results are, and once a call a provider held has
/// its result. These changes are reported through `RunControl::compaction_changes`
/// (`compaction_v2::host::notice`). This writes nothing, and failure to send it does not fail the
/// run: the provider hears about the same changes with the next notice.
pub struct Changes<'a> {
    admission: &'a Admission,
    ctx: Ctx,
    /// The session's signed floor ([`crate::run::signed_floor`]), which each notice reports.
    signed_floor: Option<u64>,
}

impl<'a> Changes<'a> {
    pub(crate) fn with_floor(mut self, floor: Option<u64>) -> Self {
        self.signed_floor = floor;
        self
    }
    /// The changes a run of `admission` tells its compaction provider about, when the seams ask
    /// for them (`Seams::compaction_changes`) and the run is on the current compaction contract
    /// under a plan that names a compaction provider with a preset. They go through the
    /// session's own compaction state (`Seams::compaction_session`), the one the run's steps
    /// use, so the provider hears each change once.
    /// `signed_floor` is the session's signed floor ([`crate::run::signed_floor`]).
    pub fn of<P, T>(
        admission: &'a Admission,
        seams: &Seams<'_, P, T>,
        signed_floor: Option<u64>,
    ) -> Option<Self> {
        if !seams.compaction_changes || admission.compaction_plan_version.is_none() {
            return None;
        }
        let manifest = admission.manifest.as_deref()?;
        let (provider, preset, _, _) = broca_core::compaction::item(manifest).ok().flatten()?;
        Some(Self {
            admission,
            ctx: Ctx {
                session: seams.compaction_session.clone()?,
                provider,
                preset: preset?,
                earlier: None,
                window: WindowTranscript::default(),
            },
            signed_floor,
        })
    }

    /// These changes, told through the transcript `steps` keeps for the run's own steps, so the
    /// run projects each window entry once for both.
    pub fn sharing(mut self, steps: Option<&Ctx>) -> Self {
        if let Some(steps) = steps {
            self.ctx.window = steps.window.clone();
        }
        self
    }

    /// Tells the provider of every change since its last notice. A failure is left for the next
    /// notice to make up, as `compaction_v2::host::notice` leaves its own.
    pub async fn tell<W: Writer, P, T>(&self, writer: &W, seams: &Seams<'_, P, T>) {
        self.tell_with_history(writer, seams, None).await;
    }

    pub(crate) async fn tell_with_history<W: Writer, P, T>(
        &self,
        writer: &W,
        seams: &Seams<'_, P, T>,
        episodes: Option<&Arc<broca_protocol::request::RenderHistory>>,
    ) {
        let _ = notice(
            writer,
            self.admission,
            seams,
            &self.ctx,
            self.signed_floor,
            episodes,
        )
        .await;
    }
}

/// What the run loop gives the compaction code as the next message's id. A new message's id is
/// minted from the seq its record takes, so before it's written there's none; the journal
/// refuses a marker that would name it.
pub const NEXT_MID: &str = "";

/// The request-size history read by compaction's estimate is rebuilt from the fold's latest send
/// facts: the newest step's usage, measured for the model that served it, and the request body
/// lengths around it.
pub fn history(estimate: &Estimate) -> CompactionHistory {
    let mut history = CompactionHistory {
        current_model: estimate.run_model.clone(),
        current_request_bytes: estimate
            .current_request_bytes
            .and_then(|bytes| usize::try_from(bytes).ok()),
        previous_request_bytes: estimate
            .previous_request_bytes
            .and_then(|bytes| usize::try_from(bytes).ok()),
        ..CompactionHistory::default()
    };
    if !estimate.stepped {
        return history;
    }
    let fallback: broca_records::record::StepFallback = estimate
        .step_fallback
        .clone()
        .and_then(|value| serde_json::from_value(value).ok())
        .unwrap_or_default();
    let requested = fallback
        .route
        .as_ref()
        .map(|route| &route.model)
        .or(estimate.step_model.as_ref());
    // One prompt measurement, not the sum of prompts sent to every model that served a
    // server-side handoff.
    let native = requested.and_then(|requested| {
        broca_protocol::usage::model_usage(
            fallback
                .served_model
                .as_deref()
                .unwrap_or(&requested.model_id),
            estimate.step_usage.unwrap_or_default(),
            fallback.usage_iterations.as_deref(),
        )
        .last()
        .map(|(model, usage)| {
            (
                broca_protocol::ModelHandle::new(&requested.provider_module_id, *model),
                *usage,
            )
        })
    });
    history.previous_native_usage = native.as_ref().map(|(_, usage)| *usage);
    history.previous_model = native.map(|(model, _)| model);
    history
}

#[cfg(test)]
mod tests;

/// The run loop's error for a window message whose content it needed and didn't hold.
pub(crate) fn not_held(not: broca_session_store::fold::conversation::NotHeld) -> LoopError {
    LoopError::Session(broca_session_store::session::SessionError::NotHeld(
        not.ordinal,
    ))
}
