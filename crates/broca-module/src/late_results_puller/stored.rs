//! Late-result eligibility comes from the session's own durable records, not a log projection.

use super::*;
use broca_protocol::content::ToolOutput;
use broca_records::session_storage::StorageClass;
use broca_session_loop::freeze::person_pause;
use broca_session_store::backend::{LocalBackend, SessionAddr, SessionBackend};
use broca_session_store::fold::operations::{Resolution, Run};
use broca_session_store::head::Residence;
use broca_session_store::record::{
    CallOutcome, CancelPoint, HarnessHeldResult, Record, RunStart, ToolHeld, ToolIntent,
};
use broca_session_store::session::{
    ProjectedLedger, ReplayedLedger, Session, SessionError, StoredLedger,
};

/// Extend a lost-database rebuild with every backup class's `broca-session-store` inventory.
/// The latest open batch can still accept an answer; read its durable dispatch records back to
/// the run's start, which also retains the frozen scope. Runs started within
/// [`REBUILD_WINDOW`] are read too, for what they still owe a provider after they finished (see
/// [`rebuild_registrations`]); a session whose latest run started before it is not read at all
/// unless that run is still open.
/// A store that still has rows, as an older copy put back does, keeps each of them as it is.
///
/// Answers the chats that couldn't be read. The rebuild is over once [`rebuild_unread_chats`] has
/// read those too: until then a call that isn't registered may be one of theirs.
pub async fn rebuild_store_from_sessions_with_progress(
    store: &LateResultsStore,
    state_root: &Path,
    runtime: Option<&crate::store_open::StoreRuntime>,
    report: &mut RebuildReport,
    progress: impl Fn(&RebuildReport),
) -> Result<Vec<StoredChat>, String> {
    // With many chats at work, some come and some end during every scan, so a scan that wants an
    // unchanged list never ends. A chat created meanwhile registers the calls it makes itself, in
    // the same database. The second listing is for one that brought calls along, as from a backup.
    let (mut seen, mut unread) = (HashSet::new(), Vec::new());
    for _ in 0..2 {
        for chat in stored_chats(state_root)? {
            if seen.contains(&chat) {
                continue;
            }
            match rebuild_chat(store, state_root, runtime, &chat).await {
                // Its folder may be waiting for its head, so the second listing looks again.
                Ok(None) => continue,
                Ok(Some(calls)) => report.registered += calls.len(),
                Err(error) => {
                    note_unread(report, state_root, runtime, &chat, &error);
                    unread.push(chat.clone());
                }
            }
            report.sessions += 1;
            seen.insert(chat);
            progress(report);
        }
    }
    Ok(unread)
}

/// Reads the chats `unread` once more, leaves in it those that still can't be read, and returns
/// the calls registered for the others. A chat that is gone by now needs nothing more, and one that
/// was repaired is read like any other.
pub async fn rebuild_unread_chats(
    store: &LateResultsStore,
    state_root: &Path,
    runtime: Option<&crate::store_open::StoreRuntime>,
    unread: &mut Vec<StoredChat>,
    report: &mut RebuildReport,
) -> Vec<LateResultRegistration> {
    report.unreadable.clear();
    let mut registered = Vec::new();
    for chat in std::mem::take(unread) {
        match rebuild_chat(store, state_root, runtime, &chat).await {
            Ok(calls) => registered.extend(calls.unwrap_or_default()),
            Err(error) => {
                note_unread(report, state_root, runtime, &chat, &error);
                unread.push(chat);
            }
        }
    }
    report.registered += registered.len();
    registered
}

/// A chat of this state root, by where the head of its session is kept.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct StoredChat {
    class: StorageClass,
    pub(super) address: SessionAddr,
}

/// Every session folder of every class. Whether one holds a head is found out by reading it: a
/// head that can't be looked at would otherwise be left out, as if no chat were there.
fn stored_chats(state_root: &Path) -> Result<Vec<StoredChat>, String> {
    let mut chats = Vec::new();
    for class in StorageClass::ALL {
        let backend = LocalBackend::for_state_root(class.store_root(state_root), state_root);
        let folders = backend
            .session_folders()
            .map_err(|error| format!("{error:?}"))?;
        chats.extend(
            folders
                .into_iter()
                .map(|address| StoredChat { class, address }),
        );
    }
    Ok(chats)
}

/// Notes that `chat` couldn't be read because of `error`. Right after a start no encrypted chat can
/// be read, because the storage keys are still loading, so each of thousands isn't worth a warning
/// then.
fn note_unread(
    report: &mut RebuildReport,
    state_root: &Path,
    runtime: Option<&crate::store_open::StoreRuntime>,
    chat: &StoredChat,
    error: &str,
) {
    let head = broca_records::session_storage::session_storage_head(
        state_root,
        chat.class,
        &chat.address.0,
    );
    if runtime.is_some_and(|runtime| !runtime.deployment().has_pending_keys()) {
        tracing::warn!(
            target: "late_results",
            session_head = %head.display(),
            error = %error,
            "late-results rebuild incomplete",
        );
    }
    report.unreadable.push(head);
}

/// Registers the calls of `chat` that may still get an answer or be owed a withdrawal, and
/// returns them. `None` when no chat is there, also when it is deleted while it is read.
async fn rebuild_chat(
    store: &LateResultsStore,
    state_root: &Path,
    runtime: Option<&crate::store_open::StoreRuntime>,
    chat: &StoredChat,
) -> Result<Option<Vec<LateResultRegistration>>, String> {
    let backend = LocalBackend::for_state_root(chat.class.store_root(state_root), state_root);
    if backend
        .restore_key_absent(&chat.address)
        .map_err(|error| error.to_string())?
    {
        return Ok(Some(Vec::new()));
    }
    let Some((head, _)) = backend
        .read_stored_head(&chat.address)
        .map_err(|error| format!("{error:?}"))?
    else {
        return Ok(None);
    };
    let runtime = runtime.ok_or("session store runtime is unavailable")?;
    match chat_calls(store, runtime, chat, &head).await {
        Ok(calls) => {
            for call in &calls {
                store.ensure_feed(&call.module, true)?;
            }
            store.register_calls(&calls)?;
            Ok(Some(calls))
        }
        // A chat's deletion takes its head away first.
        Err(_) if matches!(backend.read_stored_head(&chat.address), Ok(None)) => Ok(None),
        Err(error) => Err(error),
    }
}

/// The calls to register for `chat`, whose stored head is `head`. Whatever can't be told is an
/// error: an answer for a call that isn't registered is acknowledged, and its provider then forgets
/// it.
async fn chat_calls(
    store: &LateResultsStore,
    runtime: &crate::store_open::StoreRuntime,
    chat: &StoredChat,
    head: &[u8],
) -> Result<Vec<LateResultRegistration>, String> {
    let triple =
        broca_session_store::head::stored_triple(head).map_err(|error| format!("{error:?}"))?;
    let bind = BindIdentity::new(triple.project_root, triple.harness, triple.session);
    if broca_core::session_addr(&bind) != chat.address.0 {
        return Err("session head identity differs from its address".into());
    }
    // Nothing is delivered into a session that was left, so no call of it waits.
    if runtime.was_left(&chat.address)? {
        return Ok(Vec::new());
    }
    let (head, _) = broca_session_store::head::open(head, runtime.deployment())
        .map_err(|error| format!("{error:?}"))?;
    match head.residence {
        // The chat went to another computer or into an archive, and nothing can be delivered into
        // what stayed here. Or its creation stopped before its first record. Either way it refuses
        // to be read however often one tries, and no call of it waits here.
        Residence::Moved(_) | Residence::Archived(_) | Residence::Creating(_) => {
            return Ok(Vec::new())
        }
        Residence::Local(()) | Residence::Moving(_) | Residence::Recovering(_) => {}
    }
    let view = runtime
        .current_view_for(&bind, "late_results")
        .await
        .map_err(|error| format!("{error:?}"))?
        .ok_or("inventoried session disappeared")?;
    let mut calls = rebuild_registrations(&view, &bind, crate::actor::epoch_ms()).await?;
    for call in &mut calls {
        // The records can name the call's provider or its route in other words than the dispatch
        // registered, and a key is never registered in two ways.
        if let Some(registered) = store
            .registered_call(&call.module, &call.call_key)?
            .filter(|registered| registered.bind == call.bind)
        {
            *call = registered;
        }
    }
    Ok(calls)
}

/// How far back a lost-database rebuild looks for what a finished run still owes a provider: the
/// terminal of a call handed back for the person's steer, which is delivered as a notice, and the
/// withdrawal of a held call its run cancelled or ended around. The normal paths keep both for as
/// long as they are owed, but a rebuild has only the sessions' records to find them in, and
/// reading every session's whole history would make its cost grow with that history.
///
/// The provider contract keeps a settled result unacked for 24 hours after it settled
/// (tool-provider `CONTRACT.md` §7, "Retention"). It bounds neither how long a held call may run
/// nor how long a withdrawal may stay owed, and broca puts no bound of its own on a hold
/// (`docs/module-surface.md`, "Ack guarantee, narrowed"). Seven days covers that day with a wide
/// margin for a provider slow to settle a call or to answer a withdrawal. An obligation of a run
/// started earlier is lost with the database: a handed-back call's late entry is then acked
/// without a notice, and a withdrawal owed for a call cancelled that long ago is not sent again,
/// so its provider's work runs to its end and its result is acked without delivery. A run still
/// open is rebuilt however long ago it started, since its batch waits for its answer.
pub(crate) const REBUILD_WINDOW: Duration = Duration::from_secs(7 * 24 * 60 * 60);

/// The registrations a lost database held for the session `view` at `bind`, rebuilt from its
/// records as of `now_ms`: every call of its open batch still waiting on its provider; and, of
/// the runs started within [`REBUILD_WINDOW`], every call handed back for the person's steer
/// whose notice isn't in the session yet, and every held call its provider never answered,
/// which may still be owed a withdrawal. Each comes with its withdrawal watch, as a registration
/// made at dispatch does, so the intake and withdrawal recovery treat it as they would have:
/// the intake retires the registration of a call whose run ended and keeps its watch, and
/// recovery withdraws the call if the session shows it was cancelled while held.
async fn rebuild_registrations(
    view: &broca_session_store::session::SessionView<broca_session_store::backend::LocalBackend>,
    bind: &BindIdentity,
    now_ms: u64,
) -> Result<Vec<LateResultRegistration>, String> {
    let Some(latest) = view.operations.run.as_ref() else {
        return Ok(Vec::new());
    };
    let since_ms = now_ms.saturating_sub(REBUILD_WINDOW.as_millis() as u64);
    // A start that records no time can't be shown to be old, so its run is read.
    let recent = |start: &RunStart| {
        start
            .written_at_ms
            .or(start.ts_ms)
            .is_none_or(|at| at >= since_ms)
    };
    let open = (latest.finished.is_none() && latest.cancel.is_none())
        .then_some(latest.open_batch.as_ref())
        .flatten();
    if let Some(batch) = open {
        if batch
            .calls
            .iter()
            .any(|call| call.held_reply.is_some() && (!call.intent || call.key.is_none()))
        {
            return Err("open held call has no intent or call key".into());
        }
    }
    let waiting: Vec<&String> = open
        .iter()
        .flat_map(|batch| &batch.calls)
        .filter(|call| call.intent && call.terminal.is_none())
        .filter_map(|call| call.key.as_ref())
        .collect();
    if waiting.is_empty() && !latest.start.as_ref().is_none_or(recent) {
        return Ok(Vec::new());
    }
    // Back to the oldest run started within the window, or to the open run's start, whichever
    // is further.
    let mut records = view
        .ledger_tail_until(|record| matches!(record, Record::RunStart(start) if !recent(start)))
        .await
        .map_err(|error| format!("{error:?}"))?;
    records.reverse();
    let open_run = open.map(|_| latest.run_id.as_str());
    // The frozen scope of each run whose calls are rebuilt, decoded only for a call registered.
    let scopes: HashMap<String, Option<serde_json::Value>> = records
        .iter()
        .filter_map(|(_, record)| match record {
            Record::RunStart(start) if recent(start) || Some(start.run_id.as_str()) == open_run => {
                Some((start.run_id.clone(), start.scope.clone()))
            }
            _ => None,
        })
        .collect();
    if open_run.is_some_and(|run| !scopes.contains_key(run)) {
        return Err("open run has no durable start".into());
    }
    let keys: Vec<String> = records
        .iter()
        .filter_map(|(_, record)| match record {
            Record::ToolIntent(intent) if scopes.contains_key(&intent.run_id) => {
                intent.call_key.clone()
            }
            _ => None,
        })
        .collect();
    if waiting.iter().any(|key| !keys.contains(*key)) {
        return Err("open call has no durable intent".into());
    }
    let lineage = StoredLineage::from(HeldCallRecords::of_calls(records, Vec::new()));
    let mut registrations = Vec::new();
    for key in &keys {
        let call = lineage
            .call(key)
            .ok_or("rebuilt call has no durable intent")?;
        if waiting.contains(&key)
            && open.is_some_and(|batch| {
                call.intent.run_id != latest.run_id || call.intent.batch_id != batch.batch_id
            })
        {
            return Err("open call intent belongs to another run or batch".into());
        }
        let waits = waiting.contains(&key) && !call.terminal && !call.run_ended && !call.closing;
        let unnoticed = call.yielded_by.is_some() && !call.noticed;
        let withdrawable = call.held.is_some() && (!call.terminal || call.held_closed);
        if !(waits || unnoticed || withdrawable) {
            continue;
        }
        let module = call
            .held
            .map(|held| held.module.as_str())
            .or(call.yielded_by)
            .or(call.intent.module_id.as_deref());
        let Some(module) = module else {
            continue;
        };
        if call.held.is_some()
            && call
                .intent
                .module_id
                .as_ref()
                .is_some_and(|target| !broca_protocol::same_module(target, module))
        {
            return Err("held call module differs from its intent".into());
        }
        cortexkit_role_tool_provider::call::validate_call_key(key)
            .map_err(|error| error.to_string())?;
        let (lineage, _) = key
            .rsplit_once(':')
            .ok_or("registered call key has no lineage")?;
        let scope: Option<broca_protocol::SessionScope> = scopes
            .get(&call.intent.run_id)
            .cloned()
            .flatten()
            .map(serde_json::from_value)
            .transpose()
            .map_err(|error| format!("invalid frozen run scope: {error}"))?;
        registrations.push(LateResultRegistration {
            lineage: lineage.into(),
            call_key: key.clone(),
            module: module.to_owned(),
            bind: bind.clone(),
            scope,
            // The intent records this fact only for a selection that differs from the plan
            // item's provider. An explicit selector for that provider is still default dispatch.
            routed: call.intent.tool_route.is_some(),
        });
    }
    Ok(registrations)
}

/// How long a call handed back because the person sent a message while it ran keeps its session
/// from moving. Nothing tells broca that a provider was uninstalled or dropped the result, and
/// without a bound such a session could never move again. The provider contract keeps a settled
/// result for the same 24 hours (`CONTRACT.md` §7, "Retention").
pub const HANDED_BACK_HOLDS_SESSION: Duration = Duration::from_secs(24 * 60 * 60);

/// Whether a provider still owes `session` the final result of a call handed back because the
/// person sent a message while it ran: a background job whose result broca would write into the
/// session as a notice.
///
/// The debt ends when the notice is in the session, which every terminal of the provider brings
/// about, its own `expired` included, and when the intake retired the call's registration
/// without one. A Stop doesn't end it: it ends the turn, and the provider works on. It counts for
/// [`HANDED_BACK_HOLDS_SESSION`] after the hand-back at most; a result that comes after the
/// session has moved is acknowledged without delivery.
pub async fn owes_result<B: SessionBackend>(
    registry: &crate::LineageRegistry,
    bind: &BindIdentity,
    session: &Session<B>,
) -> Result<bool, SessionError> {
    let registered = registry
        .late_results()
        .and_then(|intake| intake.registered_calls(bind));
    let (keys, lineage): (Vec<String>, StoredLineage) = match registered {
        Some(keys) if keys.is_empty() => return Ok(false),
        Some(keys) => {
            let lineage = held_call_records(session, &keys).await?.into();
            (keys, lineage)
        }
        // Without registrations to go by, as while a rebuild of a lost database hasn't read this
        // session yet, its own records say which calls were handed back.
        None => {
            let mut records = session.ledger_tail_until(|_| false).await?;
            records.reverse();
            let keys = records
                .iter()
                .filter_map(|(_, record)| match record {
                    Record::ToolIntent(intent) => intent.call_key.clone(),
                    _ => None,
                })
                .collect();
            let lineage = HeldCallRecords::of_calls(records, Vec::new()).into();
            (keys, lineage)
        }
    };
    let since_ms =
        crate::actor::epoch_ms().saturating_sub(HANDED_BACK_HOLDS_SESSION.as_millis() as u64);
    Ok(keys.iter().any(|key| {
        lineage.call(key).is_some_and(|call| {
            call.yielded_by.is_some()
                && !call.noticed
                && call.finished_at_ms.is_some_and(|at| at > since_ms)
        })
    }))
}

pub(super) enum StoredLineage {
    Readable(Arc<HeldCallRecords>),
    Unreadable,
}

struct Call<'a> {
    intent: &'a ToolIntent,
    held: Option<&'a ToolHeld>,
    saved_event: Option<(&'a str, bool)>,
    /// In a frozen chat: whether the call's end can be read but isn't known to be synced, as
    /// after a failed write. The session's writer then has to confirm it.
    unconfirmed_close: bool,
    terminal: bool,
    terminal_unknown: bool,
    batch_committed: bool,
    run_ended: bool,
    closing: bool,
    /// Whether its run was asked to stop, which is recorded before any end is.
    cancel_requested: bool,
    /// Whether the call's own terminal is the close the run wrote for it while its provider
    /// held it (a cancel or stop), not the provider's answer: the provider may still be working
    /// on it, so a withdrawal is owed.
    held_closed: bool,
    /// The provider the call was handed back from for the person's steer, whose terminal for
    /// it is delivered as a notice.
    yielded_by: Option<&'a str>,
    /// When its terminal was recorded: for a handed-back call, when it was handed back.
    finished_at_ms: Option<u64>,
    /// Whether that notice is already in the session.
    noticed: bool,
}

/// The send id of the notice that delivers a handed-back call's terminal: one per call, so a
/// redelivered entry finds its notice already sent.
pub fn notice_send_id(call_key: &str) -> String {
    format!("{NOTICE_SEND_ID_PREFIX}{call_key}")
}

const NOTICE_SEND_ID_PREFIX: &str = "late-notice:";

/// Whether `send_id` has the form of a notice's send id ([`notice_send_id`]). It checks the
/// prefix only, not that the call exists.
pub fn is_notice_send_id(send_id: &str) -> bool {
    send_id.starts_with(NOTICE_SEND_ID_PREFIX)
}

/// What the intake asks of a session's latest run.
#[derive(Debug)]
struct LatestRun {
    run_id: String,
    finished: bool,
    paused: bool,
    cancel: Option<CancelPoint>,
    /// In a frozen chat: it stays where it is until the freeze is lifted.
    kept: bool,
    /// In a frozen chat: it needs a person while other calls of its step still run.
    needs_person: bool,
}

impl LatestRun {
    fn of(run: &Run, frozen: bool) -> Self {
        let waits_for_person = frozen && person_pause(run).is_some();
        Self {
            run_id: run.run_id.clone(),
            finished: run.finished.is_some(),
            paused: run.paused.is_some(),
            cancel: run.cancel,
            kept: waits_for_person && run.finished.is_none(),
            needs_person: waits_for_person
                && !matches!(run.resolution(), Resolution::ProviderHeld(_)),
        }
    }
}

/// The records the intake classifies a session's registered calls by, oldest first, and what it
/// asks of the session's latest run. They come from the session's ledger from the run start of
/// the run that made the oldest of the calls on (see [`records_of_calls`]).
pub struct HeldCallRecords {
    records: Vec<(u64, Record)>,
    /// The scope that each run of the calls started under. A run's start holds the whole request
    /// setup, so nothing else of it is kept.
    run_scopes: Vec<(String, broca_protocol::SessionScope)>,
    run: Option<LatestRun>,
    /// The keys that belong to an earlier session at this triple (see [`held_call_records`]): that
    /// session was deleted, so nothing of theirs can be delivered any more.
    foreign: Vec<String>,
    confirmed_through: u64,
    /// Whether the session is frozen for a move to another harness.
    frozen: bool,
    session_hold_on: bool,
    replaced_namespace: Option<(
        broca_session_store::codec::Id128,
        broca_session_store::codec::Id128,
    )>,
}

impl std::fmt::Debug for HeldCallRecords {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HeldCallRecords")
            .field("records", &self.records)
            .field("run", &self.run)
            .field("foreign", &self.foreign)
            .finish_non_exhaustive()
    }
}

impl HeldCallRecords {
    /// Records read only for what became of single calls, as the rebuild and the withdrawals
    /// do. Whether the chat is frozen and how far its log is synced decide only how a
    /// provider's entry is settled ([`StoredLineage::classify`]), which nobody asks of these.
    fn of_calls(records: Vec<(u64, Record)>, foreign: Vec<String>) -> Self {
        Self {
            records,
            run_scopes: Vec::new(),
            run: None,
            foreign,
            confirmed_through: u64::MAX,
            frozen: false,
            session_hold_on: false,
            replaced_namespace: None,
        }
    }

    /// Records that hold nothing but `foreign`, for tests of what keeps them.
    #[cfg(test)]
    pub(crate) fn of_foreign(foreign: Vec<String>) -> Self {
        Self::of_calls(Vec::new(), foreign)
    }

    /// What the records hold, estimated by walking them (see `broca_session_store::held`).
    pub(crate) fn held_bytes(&self) -> usize {
        use broca_session_store::held::HeldBytes;
        let slot = std::mem::size_of::<(u64, Record)>();
        self.records.capacity() * slot
            + self
                .records
                .iter()
                .map(|(_, record)| record.heap_bytes())
                .sum::<usize>()
            + self.run_scopes.capacity()
                * std::mem::size_of::<(String, broca_protocol::SessionScope)>()
            + self
                .run_scopes
                .iter()
                .map(|(run, scope)| run.capacity() + scope.scope_ref.capacity())
                .sum::<usize>()
            + self.run.as_ref().map_or(0, |run| run.run_id.capacity())
            + self.foreign.heap_bytes()
    }
}

/// The [`HeldCallRecords`] of the calls `call_keys` names in `session`. The read walks the ledger
/// back from its newest record and stops at the run start of the oldest call's run: it reads
/// every record of the runs the calls were made in, and nothing earlier.
///
/// A key that names neither this session's id nor the lineage it was converted from, and whose
/// intent this session doesn't hold, was minted by a session deleted from this triple before
/// this one was created there. Such a key is set apart, not looked for: the walk would never
/// find it, and would read the whole ledger looking.
pub async fn held_call_records<B: SessionBackend>(
    session: &Session<B>,
    call_keys: &[String],
) -> Result<HeldCallRecords, SessionError> {
    let own = broca_session_store::codec::hex(&session.head().session_id.0);
    let converted = session.operations.source_lineage.as_deref();
    let mut foreign = Vec::new();
    for key in keys_outside_lineage(call_keys, own, converted) {
        // A key this session's lineage didn't mint may still be its own: a converted session's
        // keys made before its source lineage was recorded name only the old log. Its intent
        // says so, found through the id index rather than the walk.
        let named = session
            .find_id(broca_session_store::idindex::IdKind::CallKey, key)
            .await?;
        if !named
            .iter()
            .any(|(_, record)| matches!(record, Record::ToolIntent(_)))
        {
            foreign.push(key.clone());
        }
    }
    let mut records = match held_call_stop(call_keys, &foreign) {
        Some(stop) => session.ledger_tail_until(stop).await?,
        None => Vec::new(),
    };
    records.reverse();
    let frozen = session.operations.harness_freeze.is_some();
    let run = session.operations.run.as_ref();
    let run_scopes = run_scopes(&records, call_keys);
    Ok(HeldCallRecords {
        records: records_of_calls(records, call_keys),
        run_scopes,
        run: run.map(|run| LatestRun::of(run, frozen)),
        foreign,
        confirmed_through: u64::MAX,
        frozen,
        session_hold_on: session
            .operations
            .session_hold()
            .is_some_and(|hold| hold.on),
        replaced_namespace: session.head().replaced_call_namespace(),
    })
}

/// The same intake facts as [`held_call_records`], from one pinned log and its sealed history.
pub(crate) async fn held_call_records_replayed<B: SessionBackend>(
    mut ledger: ReplayedLedger<B>,
    call_keys: &[String],
) -> Result<HeldCallRecords, SessionError> {
    let own = broca_session_store::codec::hex(&ledger.session_id().0);
    let mut foreign = Vec::new();
    {
        let mut suspects = keys_outside_lineage(call_keys, own, ledger.source_lineage()).peekable();
        if suspects.peek().is_some() {
            let open: HashSet<_> = ledger.open_call_intents().collect();
            for key in suspects {
                let sealed = ledger.has_sealed_call_intent(key).await?;
                if !sealed && !open.contains(key.as_str()) {
                    foreign.push(key.clone());
                }
            }
        }
    }
    let confirmed_through = ledger.confirmed_through();
    let replaced_namespace = ledger.replaced_call_namespace();
    let frozen = ledger.harness_frozen();
    let session_hold_on = ledger.session_hold_on();
    let run = ledger.take_run();
    let mut records = match held_call_stop(call_keys, &foreign) {
        Some(stop) => ledger.ledger_tail_until(stop).await?,
        None => Vec::new(),
    };
    records.reverse();
    let run_scopes = run_scopes(&records, call_keys);
    Ok(HeldCallRecords {
        records: records_of_calls(records, call_keys),
        run_scopes,
        run: run.map(|run| LatestRun::of(&run, frozen)),
        foreign,
        confirmed_through,
        frozen,
        session_hold_on,
        replaced_namespace,
    })
}

/// The scopes that the runs of the calls `call_keys` started under, by run id.
fn run_scopes(
    records: &[(u64, Record)],
    call_keys: &[String],
) -> Vec<(String, broca_protocol::SessionScope)> {
    let runs: HashSet<&str> = records
        .iter()
        .filter_map(|(_, record)| match record {
            Record::ToolIntent(intent)
                if intent
                    .call_key
                    .as_ref()
                    .is_some_and(|key| call_keys.contains(key)) =>
            {
                Some(intent.run_id.as_str())
            }
            _ => None,
        })
        .collect();
    records
        .iter()
        .filter_map(|(_, record)| match record {
            Record::RunStart(start) if runs.contains(start.run_id.as_str()) => {
                let scope = serde_json::from_value(start.scope.clone()?).ok()?;
                Some((start.run_id.clone(), scope))
            }
            _ => None,
        })
        .collect()
}

/// Of `records`, those that say what became of the calls `call_keys`, without what they carry for
/// the model or a hook. The answer is kept while its session waits, which can take hours, for
/// every session that waits, and a turn's own ledger can hold megabytes.
fn records_of_calls(records: Vec<(u64, Record)>, call_keys: &[String]) -> Vec<(u64, Record)> {
    let keys: HashSet<&str> = call_keys.iter().map(String::as_str).collect();
    let asked = |key: &str| keys.contains(key);
    let (mut runs, mut batches, mut calls) = (HashSet::new(), HashSet::new(), HashSet::new());
    let intents = records.iter().filter_map(|(_, record)| match record {
        Record::ToolIntent(intent) => Some(intent),
        _ => None,
    });
    for intent in intents.filter(|intent| intent.call_key.as_deref().is_some_and(asked)) {
        runs.insert(intent.run_id.clone());
        batches.insert(intent.batch_id.clone());
        calls.insert((intent.batch_id.clone(), intent.tool_call_id.clone()));
    }
    let mut kept: Vec<(u64, Record)> = Vec::new();
    for (seq, record) in records {
        let needed = match &record {
            Record::ToolIntent(intent) => intent.call_key.as_deref().is_some_and(asked),
            // Another call that was cut off while its provider held it says that its run is
            // closing, so every hold stays.
            Record::ToolHeld(_) => true,
            Record::HarnessHeldResult(saved) => asked(&saved.call_key),
            Record::QueuedSend(queued) => queued.send_id.as_deref().is_some_and(is_notice_send_id),
            Record::ToolOutcome(outcome) => {
                runs.contains(&outcome.run_id)
                    && (matches!(
                        outcome.outcome,
                        CallOutcome::Interrupted | CallOutcome::MaxSteps
                    ) || calls
                        .contains(&(outcome.batch_id.clone(), outcome.tool_call_id.clone())))
            }
            Record::BatchEnd(end) => batches.contains(&end.batch_id),
            Record::RunEnd(end) => runs.contains(&end.run_id),
            Record::CancelRequest(cancel) => runs.contains(&cancel.run_id),
            _ => false,
        };
        let stripped = match record {
            _ if !needed => None,
            Record::HarnessHeldResult(saved) => Some(without_output(saved)),
            cancel @ Record::CancelRequest(_) => Some(cancel),
            record => withdrawal_record(record),
        };
        kept.extend(stripped.map(|record| (seq, record)));
    }
    kept.shrink_to_fit();
    kept
}

fn keys_outside_lineage<'a>(
    call_keys: &'a [String],
    own: String,
    converted: Option<&'a str>,
) -> impl Iterator<Item = &'a String> {
    call_keys.iter().filter(move |key| {
        !key.rsplit_once(':')
            .is_some_and(|(lineage, _)| lineage == own || Some(lineage) == converted)
    })
}

fn held_call_stop<'a>(
    call_keys: &'a [String],
    foreign: &[String],
) -> Option<impl FnMut(&Record) -> bool + 'a> {
    let mut keys: HashSet<&str> = call_keys
        .iter()
        .map(String::as_str)
        .filter(|key| !foreign.iter().any(|foreign| foreign == key))
        .collect();
    if keys.is_empty() {
        return None;
    }
    let mut oldest_run = None;
    Some(move |record: &Record| match record {
        Record::ToolIntent(intent) => {
            if intent
                .call_key
                .as_deref()
                .is_some_and(|key| keys.remove(key))
                && keys.is_empty()
            {
                oldest_run = Some(intent.run_id.clone());
            }
            false
        }
        Record::RunStart(start) => oldest_run.as_ref() == Some(&start.run_id),
        _ => false,
    })
}

/// A saved result without output or media pointers, which intake and withdrawal decisions don't read.
pub(crate) fn without_output(saved: Arc<HarnessHeldResult>) -> Record {
    let mut saved = Arc::unwrap_or_clone(saved);
    saved.result.output = ToolOutput::Text { text: "".into() };
    saved.media.clear();
    Record::HarnessHeldResult(Arc::new(saved))
}

/// Shared by the withdrawal reads and the intake's. Keep the envelopes and their order; the
/// decisions don't use tool arguments, routing or hook payloads, or queued messages.
pub(crate) fn withdrawal_record(mut record: Record) -> Option<Record> {
    match &mut record {
        Record::ToolIntent(intent) => {
            intent.args = None;
            intent.schema_pin = None;
            intent.hooks = None;
            intent.tool_route = None;
        }
        Record::ToolOutcome(outcome) => {
            outcome.detail = None;
            outcome.hooks = None;
        }
        Record::QueuedSend(queued) if queued.send_id.as_deref().is_some_and(is_notice_send_id) => {
            queued.input = Vec::new();
            queued.request = None;
            queued.receipt = None;
        }
        Record::ToolHeld(_) | Record::BatchEnd(_) | Record::RunStart(_) | Record::RunEnd(_) => {}
        Record::CancelRequest(_) => {}
        _ => return None,
    }
    Some(record)
}

async fn projected_watches<B: SessionBackend>(
    ledger: ProjectedLedger<B>,
    keys: &[String],
) -> Result<StoredLineage, SessionError> {
    let own = broca_session_store::codec::hex(&ledger.head().session_id.0);
    let mut foreign = Vec::new();
    {
        let mut suspects =
            keys_outside_lineage(keys, own, ledger.operations().source_lineage.as_deref())
                .peekable();
        if suspects.peek().is_some() {
            let open: HashSet<_> = ledger.open_call_intents().collect();
            for key in suspects {
                let sealed = ledger.has_sealed_call_intent(key).await?;
                if !sealed && !open.contains(key.as_str()) {
                    foreign.push(key.clone());
                }
            }
        }
    }
    let mut records = match held_call_stop(keys, &foreign) {
        Some(stop) => ledger.ledger_tail_until(stop).await?.into_records(),
        None => Vec::new(),
    };
    records.reverse();
    // Only intake needs the latest run to decide whether to deliver a result. A watch is
    // settled solely by the records of its own call and run.
    Ok(HeldCallRecords::of_calls(records, foreign).into())
}

impl StoredLineage {
    pub(super) async fn read_watches(
        runtime: &crate::store_open::StoreRuntime,
        bind: &BindIdentity,
        keys: &[String],
    ) -> Option<Self> {
        let class = match runtime.class_of(bind) {
            Ok(class) => class?,
            Err(_) => return Some(Self::Unreadable),
        };
        let addr = broca_session_store::backend::SessionAddr(broca_core::session_addr(bind));
        crate::closed_view_load::load(&addr.0, "startup.withdrawal.watches", async {
            let projection = async {
                let ledger = Box::pin(StoredLedger::project_at(
                    runtime.class_backend(class),
                    addr.clone(),
                    &crate::store_open::triple(bind),
                    runtime.deployment(),
                    None,
                    withdrawal_record,
                    &[],
                ))
                .await?;
                let Some(ledger) = ledger else { return Ok(None) };
                projected_watches(ledger, keys).await.map(Some)
            }
            .await;
            match projection {
                Ok(lineage) => lineage,
                Err(_) => {
                    tracing::debug!(session = %addr.0, "held watch projection fell back to the full ledger");
                    Self::read(runtime, None, bind, keys.to_vec()).await
                }
            }
        })
        .await
    }

    /// The session `bind` as the intake classifies its registered calls `keys`: `None` when the
    /// store holds no session there. An open session's actor answers from memory when the
    /// `registry` is given; otherwise the session is read as stored.
    pub(super) async fn read(
        runtime: &crate::store_open::StoreRuntime,
        registry: Option<&crate::LineageRegistry>,
        bind: &BindIdentity,
        keys: Vec<String>,
    ) -> Option<Self> {
        use crate::store_reads::query;
        let question = query::HeldCalls { call_keys: keys };
        match runtime.read_own(registry, bind, question).await {
            Ok(None) => None,
            Ok(Some(Ok(held))) => Some(Self::Readable(held)),
            Ok(Some(Err(_))) | Err(_) => Some(Self::Unreadable),
        }
    }

    /// Whether the call `key` names was made in a session deleted from this triple before the
    /// one there now was created.
    fn foreign(&self, key: &str) -> bool {
        matches!(self, Self::Readable(held) if held.foreign.iter().any(|foreign| foreign == key))
    }

    fn call(&self, key: &str) -> Option<Call<'_>> {
        let Self::Readable(held) = self else {
            return None;
        };
        let (records, frozen) = (&held.records, held.frozen);
        let confirmed_through = &held.confirmed_through;
        let intent = records.iter().find_map(|(_, record)| match record {
            Record::ToolIntent(intent) if intent.call_key.as_deref() == Some(key) => Some(intent),
            _ => None,
        })?;
        let held = records.iter().find_map(|(_, record)| match record {
            Record::ToolHeld(held)
                if held.call_key == key
                    && held.batch_id == intent.batch_id
                    && held.tool_call_id == intent.tool_call_id =>
            {
                Some(held)
            }
            _ => None,
        });
        let mut call = Call {
            intent,
            held,
            saved_event: None,
            unconfirmed_close: false,
            terminal: false,
            terminal_unknown: false,
            batch_committed: false,
            run_ended: false,
            closing: false,
            cancel_requested: false,
            held_closed: false,
            yielded_by: None,
            finished_at_ms: None,
            noticed: false,
        };
        let notice = notice_send_id(key);
        for (seq, record) in records {
            match record {
                Record::HarnessHeldResult(saved)
                    if held.is_some_and(|held| {
                        saved.run_id == intent.run_id
                            && saved.batch_id == held.batch_id
                            && saved.tool_call_id == held.tool_call_id
                            && saved.call_key == held.call_key
                            && saved.module == held.module
                    }) =>
                {
                    call.saved_event = Some((&saved.event_id, seq <= confirmed_through));
                }
                Record::QueuedSend(queued) if queued.send_id.as_deref() == Some(&notice) => {
                    call.noticed = true;
                }
                Record::ToolOutcome(outcome) if outcome.run_id == intent.run_id => {
                    if outcome.batch_id == intent.batch_id
                        && outcome.tool_call_id == intent.tool_call_id
                    {
                        call.terminal = true;
                        call.terminal_unknown = outcome.outcome == CallOutcome::Unknown;
                        call.unconfirmed_close |= held.is_some() && seq > confirmed_through;
                        call.yielded_by = outcome.yielded_by.as_deref();
                        call.finished_at_ms = outcome.finished_at_ms;
                        call.held_closed = held.is_some()
                            && matches!(
                                outcome.outcome,
                                CallOutcome::Interrupted | CallOutcome::MaxSteps
                            );
                    }
                    if matches!(
                        outcome.outcome,
                        CallOutcome::Interrupted | CallOutcome::MaxSteps
                    ) && records.iter().any(|(_, record)| {
                        matches!(record, Record::ToolHeld(held)
                            if held.batch_id == outcome.batch_id
                                && held.tool_call_id == outcome.tool_call_id)
                    }) {
                        call.closing = true;
                    }
                }
                Record::BatchEnd(end)
                    if end.run_id == intent.run_id && end.batch_id == intent.batch_id =>
                {
                    call.batch_committed = true;
                }
                Record::RunEnd(end) if end.run_id == intent.run_id => {
                    call.run_ended = true;
                    call.unconfirmed_close |=
                        held.is_some() && !call.terminal && seq > confirmed_through;
                }
                Record::CancelRequest(cancel) if cancel.run_id == intent.run_id => {
                    call.cancel_requested = true;
                }
                _ => {}
            }
        }
        // Without a freeze an end that can be read counts, as it does for every other reader.
        call.unconfirmed_close &= frozen;
        Some(call)
    }

    /// Before registrations distinguished dispatch from recovery, only a registration
    /// identical to its own run's frozen scope could be missing the dispatch epoch.
    /// A later epoch than the run's already proves the call followed a newer route.
    pub(super) fn has_run_scope(&self, key: &str, scope: &broca_protocol::SessionScope) -> bool {
        let Self::Readable(held) = self else {
            return false;
        };
        self.call(key).is_some_and(|call| {
            held.run_scopes
                .iter()
                .any(|(run, frozen)| *run == call.intent.run_id && frozen == scope)
        })
    }

    pub(super) fn held_call_id(&self, key: &str) -> Option<ToolCallId> {
        self.call(key)?.held.map(|held| held.tool_call_id.clone())
    }

    pub(super) fn confirms_saved_event(&self, module: &str, entry: &LateEntry) -> bool {
        self.call(&entry.call_key).is_some_and(|call| {
            call.saved_event == Some((entry.event_id.as_str(), true))
                && call
                    .held
                    .is_some_and(|held| broca_protocol::same_module(&held.module, module))
        })
    }

    /// The id and tool of a call handed back for the person's steer whose notice isn't in the
    /// session yet.
    pub(super) fn yielded_call(&self, key: &str) -> Option<(ToolCallId, String)> {
        let call = self.call(key)?;
        (call.yielded_by.is_some() && !call.noticed).then(|| {
            (
                call.intent.tool_call_id.clone(),
                call.intent.tool_name.clone().unwrap_or_default(),
            )
        })
    }

    /// Sleep lets a frozen run save files. An answer already present in the log must go through
    /// confirmation even if the freeze is now the only gate and the save still needs a sync.
    pub(super) fn still_defers_files(&self, key: &str) -> bool {
        matches!(self, Self::Readable(held)
            if !held.session_hold_on && held.run.as_ref().is_some_and(|run| run.kept))
            && self
                .call(key)
                .is_some_and(|call| call.saved_event.is_none())
    }

    pub(super) fn needs_intake(&self, key: &str) -> bool {
        // A missing intent or unreadable store may hide a hold. A readable ordinary dispatch
        // starts no feed; its held-record callback starts one if the provider later holds it. A
        // call handed back for the person's steer needs the feed until its notice is in the
        // session, since its provider's own terminal for it is still owed. A call of a deleted
        // session needs nothing more.
        !self.foreign(key)
            && self.call(key).is_none_or(|call| {
                call.held.is_some() || (call.yielded_by.is_some() && !call.noticed)
            })
    }

    /// Whether the call finished without its provider holding it. A handed-back call didn't:
    /// its provider's terminal for it is still owed.
    pub(super) fn answered_inline(&self, key: &str) -> bool {
        self.call(key)
            .is_some_and(|call| call.terminal && call.held.is_none() && call.yielded_by.is_none())
    }

    /// Keep a watch for a closed hold or a call without a known final result. A person's Stop
    /// can owe a withdrawal even when the runner wrote a synthetic unknown outcome instead of
    /// recording a provider hold. The withdrawal sweep checks the cancel before retiring these.
    pub(super) fn withdrawal_never_owed(&self, key: &str) -> bool {
        self.foreign(key)
            || self
                .call(key)
                .is_some_and(|call| call.terminal && !call.terminal_unknown && !call.held_closed)
    }

    pub(super) fn retirement_reason(&self, key: &str) -> Option<&'static str> {
        if self.foreign(key) {
            return Some("session_deleted");
        }
        let call = self.call(key)?;
        if call.unconfirmed_close {
            return None;
        }
        // A handed-back call's registration lives until its notice is in the session, however
        // its run ended: a Stop ends the turn only.
        if call.yielded_by.is_some() {
            return call.noticed.then_some("notice_delivered");
        }
        if call.run_ended {
            Some("run_ended")
        } else if call.terminal && (call.held.is_none() || call.batch_committed) {
            Some("terminal_and_batch_committed")
        } else {
            None
        }
    }

    pub(super) fn classify(
        &self,
        module: &str,
        entry: &LateEntry,
        row: &RegistrationRow,
    ) -> Classified {
        let Self::Readable(held) = self else {
            return Classified::Blocked("session_store_unreadable".into());
        };
        let (run, frozen) = (&held.run, held.frozen);
        // As for a session no root holds any more: nothing of a deleted session can be delivered.
        if self.foreign(&entry.call_key) {
            return settled_without_delivery(module, entry, "session_deleted");
        }
        let Some(call) = self.call(&entry.call_key) else {
            if held
                .replaced_namespace
                .is_some_and(|namespace| displaced_key(&entry.call_key, namespace))
            {
                return settled_without_delivery(module, entry, "history_replaced");
            }
            return Classified::Blocked("intent_missing".into());
        };
        if call.saved_event.is_some()
            && call
                .held
                .is_some_and(|held| broca_protocol::same_module(&held.module, module))
        {
            if call
                .saved_event
                .is_some_and(|(event, confirmed)| confirmed && event != entry.event_id)
            {
                return settled_without_delivery(module, entry, "another_event_was_saved");
            }
            // A read-only reopen can see a complete frame after a failed sync. The owning
            // actor must decide entries the existing sync claim doesn't cover.
            return Classified::Delivered;
        }
        // A call handed back for the person's steer takes its provider's terminal as a notice,
        // whether or not its run has ended since.
        if let Some(carrier) = call.yielded_by {
            return if call.noticed {
                settled_without_delivery(module, entry, "already_noticed")
            } else if !broca_protocol::same_module(carrier, module) {
                settled_without_delivery(module, entry, "dispatched_elsewhere")
            } else {
                Classified::Delivered
            };
        }
        if call.unconfirmed_close
            && call
                .held
                .is_some_and(|held| broca_protocol::same_module(&held.module, module))
        {
            return Classified::Delivered;
        }
        if call.terminal {
            return settled_without_delivery(module, entry, "already_terminal");
        }
        if call.run_ended {
            return settled_without_delivery(module, entry, "run_ended");
        }
        if call
            .intent
            .module_id
            .as_deref()
            .is_some_and(|target| !broca_protocol::same_module(target, module))
        {
            return settled_without_delivery(module, entry, "dispatched_elsewhere");
        }
        let Some(held) = call.held else {
            return if row.state != RegistrationState::Settled {
                Classified::Pending
            } else {
                settled_without_delivery(module, entry, "not_held")
            };
        };
        if !broca_protocol::same_module(&held.module, module) {
            return settled_without_delivery(module, entry, "dispatched_elsewhere");
        }
        if !frozen {
            // Once its run is being cancelled, the call takes no answer any more. Settling the
            // result now keeps the provider's later results, also those for other chats, from
            // waiting for the end of this run to be written.
            let cancelled = run
                .as_ref()
                .is_some_and(|run| run.run_id == call.intent.run_id && run.cancel.is_some());
            if call.closing || call.cancel_requested || cancelled {
                return settled_without_delivery(module, entry, "run_cancelling");
            }
        } else if call.closing {
            // A frozen chat keeps the provider's copy until its own log shows how the call
            // ended. A cancel request alone doesn't show that.
            return Classified::Blocked("held_call_closing".into());
        }
        // A call key belongs to one intent, run and batch, so even an open later run cannot take
        // an earlier run's answer.
        match run
            .as_ref()
            .filter(|run| run.run_id == call.intent.run_id && !run.finished)
        {
            Some(run) if run.cancel.is_some() => {
                if run.cancel == Some(CancelPoint::StepBoundary) && !run.paused {
                    // The actor distinguishes a live batch still at its step boundary from
                    // a parked or frozen batch that is closing.
                    Classified::Delivered
                } else {
                    Classified::Blocked("held_call_cancelling".into())
                }
            }
            // While other calls of the step still run, a frozen chat takes no result for a run that
            // needs a person: it saves the result once the step waits for its held calls only.
            Some(run) if run.needs_person => Classified::Blocked("episode_unsettled".into()),
            // The step's other calls may still run. Its batch takes the result all the same and
            // writes it down at once, so that it doesn't depend on how long the provider keeps it.
            // The actor refuses it if no batch is there to take it.
            Some(_) => Classified::Delivered,
            None => Classified::Blocked("episode_unsettled".into()),
        }
    }
}

fn displaced_key(
    key: &str,
    (session, version): (
        broca_session_store::codec::Id128,
        broca_session_store::codec::Id128,
    ),
) -> bool {
    use broca_session_store::codec::hex;
    let Some(tail) = key
        .strip_prefix(&hex(&session.0))
        .and_then(|key| key.strip_prefix(':'))
    else {
        return false;
    };
    // Recorded keys (including those of earlier writers) were looked up first. Only recognize an
    // absent key as displaced if this writer could not have minted it; foreign keys are opaque.
    match tail.split_once('.') {
        None => tail.parse::<u64>().is_ok(),
        Some((prefix, seq)) => prefix.strip_prefix('g').is_some_and(|generation| {
            generation.len() == 16
                && generation.bytes().all(|byte| byte.is_ascii_hexdigit())
                && generation != &hex(&version.0)[..16]
                && seq.parse::<u64>().is_ok()
        }),
    }
}

/// A terminal that raced intake, or a historical saved result whose call already closed.
/// The actor calls this only under its writing lease, after checking the writer isn't poisoned.
pub(crate) async fn confirmed_held_result<B: SessionBackend>(
    session: &Session<B>,
    registration: &LateResultRegistration,
    id: &ToolCallId,
    event_id: &str,
) -> Result<crate::held_slots::HeldIntakeDecision, String> {
    use crate::held_slots::HeldIntakeDecision;
    let lineage = StoredLineage::from(
        held_call_records(session, std::slice::from_ref(&registration.call_key))
            .await
            .map_err(|error| format!("{error:?}"))?,
    );
    let Some(call) = lineage.call(&registration.call_key).filter(|call| {
        call.held.is_some_and(|held| {
            held.tool_call_id == *id
                && broca_protocol::same_module(&held.module, &registration.module)
        })
    }) else {
        return Err("the registered held call does not belong to this session".into());
    };
    match call.saved_event {
        Some((saved, _)) => Ok(HeldIntakeDecision::saved_event(saved, event_id)),
        None if call.terminal => Ok(HeldIntakeDecision::NoOp("already_terminal")),
        None if call.run_ended => Ok(HeldIntakeDecision::NoOp("run_ended")),
        None => Err("the registered held call has no durable decision".into()),
    }
}

impl From<HeldCallRecords> for StoredLineage {
    fn from(held: HeldCallRecords) -> Self {
        Self::Readable(Arc::new(held))
    }
}

#[cfg(test)]
mod tests;
