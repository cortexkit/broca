//! The module's intake for provider-held calls: one puller per provider module, the
//! classification of every pulled entry, and the ack that follows.
//!
//! A held call is not re-dispatched and its result does not come back on the tool route. The
//! provider settles the call later and serves the entry only to its custodian, so broca pulls:
//!
//! - one feed per (provider module, broca's principal), owned by the module and never by a
//!   session or a scope, because the custodian is the module and every session on it shares the
//!   one cursor;
//! - one acked position per feed, and every `through` sent is a cursor the provider returned;
//! - a registration per dispatched call, written before that call's key was sent, so an entry's
//!   lineage is found from the store and never from the rebuildable run index.
//!
//! A puller runs only while the module still needs its feed: a registered call with an open
//! held record or an owed batch commit barrier, an entry no ack covers yet, or a registered
//! session's log the intake cannot read (which may hide a hold). Ordinary calls to a provider
//! that can settle late never start one. A provider can list the answer of such a call in its feed
//! all the same, and keeps it until it is acknowledged. So a feed is also read once, at most every
//! minute, after calls to its provider ended ([`LateResultsIntake::read_after_ended_calls`]).
//!
//! This module deliberately enables nothing itself. The tool plane declares the held-reply
//! capabilities on its routes, and the run holds a batch open; this module is the store, the
//! puller and the delivery hook that code is written against.

use std::{
    collections::{HashMap, HashSet},
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use broca_core::tool_plane::LateResultRegistration;
use broca_protocol::{BindIdentity, ToolCallId};
use cortexkit_role_tool_provider::late_results::{Cursor, EntryKind, IntakeKey, LateEntry};

use crate::late_results_store::{
    Disposition, FeedPosition, LateResultsStore, RegistrationRow, RegistrationState,
};

mod stored;
use stored::StoredLineage;
pub(crate) use stored::{
    confirmed_held_result, held_call_records_replayed, is_notice_send_id, withdrawal_record,
    without_output, REBUILD_WINDOW,
};
pub use stored::{
    held_call_records, notice_send_id, owes_result, rebuild_store_from_sessions_with_progress,
    rebuild_unread_chats, HeldCallRecords, StoredChat, HANDED_BACK_HOLDS_SESSION,
};

/// How often a started feed is pulled.
pub const PULL_INTERVAL: Duration = Duration::from_secs(3);
/// The longest wait between attempts after a transport error or a refusal.
pub const MAX_BACKOFF: Duration = Duration::from_secs(30);
/// How often, at most, feeds are read for the answers of calls that ended without being held.
pub const ENDED_CALLS_INTERVAL: Duration = Duration::from_secs(60);
/// An entry that still prevents the feed's ack from advancing after this interval needs
/// operator attention, even if the provider keeps returning successful feed replies.
pub const PIN_WARN_AFTER: Duration = Duration::from_secs(5 * 60);
/// After three identical delivery failures, expose the delivery as stuck in health diagnostics.
pub const DELIVERY_STUCK_AFTER: u32 = 3;
/// Bound each reply while allowing later entries to progress behind an unresolved prefix.
pub const FEED_PAGE_SIZE: u32 = 128;
/// Limit log reads for old registrations to one small page per maintenance pass.
pub const REGISTRATION_SWEEP_LIMIT: usize = 64;
/// The bind a feed's route is opened under. The custodian comes from the connection's consumer
/// identity, so this only names the route; it is fixed so one feed keeps one route open.
const FEED_HARNESS: &str = "broca";
const FEED_SESSION: &str = "late-results";

/// The provider feeds the intake pulls, reduced to what it acts on.
#[async_trait]
pub trait LateResultsFeed: Send + Sync {
    /// Pull the entries after `since` for one provider module. Fragments filled in by the
    /// callee (its cursor, whether more wait) stay as given.
    async fn pull(
        &self,
        module: &str,
        since: Option<&Cursor>,
        limit: Option<u32>,
    ) -> Result<FeedReply, FeedError>;
    /// Acknowledge one provider module's entries through a cursor it returned.
    async fn ack(&self, module: &str, through: &Cursor) -> Result<(), FeedError>;

    /// Confirm the latest scope epoch for a registration recovered from a run.
    /// The reply itself cannot establish that epoch. A temporary failure leaves
    /// the entry unacknowledged for the next pull.
    async fn confirmed_later_epoch(
        &self,
        _scope: &broca_protocol::SessionScope,
        _entry_owner: &str,
    ) -> Result<Option<u64>, String> {
        Err("scope confirmation unavailable".into())
    }
}

/// One `late_results` reply.
#[derive(Clone, Debug, PartialEq)]
pub struct FeedReply {
    pub entries: Vec<LateEntry>,
    pub cursor: Cursor,
    pub more: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FeedError {
    /// The provider refused the cursor: it names another incarnation, or a position past that
    /// incarnation's entries. The reader re-reads from the start.
    CursorIncarnationChanged,
    /// The module no longer offers this feed, so an ack-only puller gives up on it.
    Abandoned(String),
    Retryable(String),
}

/// What became of one pulled entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Classified {
    /// Needs delivery or already has a delivered receipt.
    Delivered,
    /// Nothing is owed, the entry is not a terminal, or its provider, receiving
    /// program and call key do not identify a registered call in this chat.
    /// A no-op never closes an open call.
    NoOp,
    /// The intent is durable in an open run, but neither terminal nor held record is synced yet.
    Pending,
    /// Nothing can be concluded yet, so the ack stops before it and the entry is retried.
    Blocked(String),
}

impl Classified {
    pub fn settles(&self) -> bool {
        matches!(self, Classified::Delivered | Classified::NoOp)
    }
}

/// A mismatched terminal identifies a waiting call, but none of its payload, not even
/// a provider's reason for saying the command never ran, may cross into the chat.
#[derive(Clone, Copy)]
pub enum LateAnswer<'a> {
    Matched(&'a LateEntry),
    ScopeMismatch { event_id: &'a str },
}

impl<'a> LateAnswer<'a> {
    pub fn event_id(self) -> &'a str {
        match self {
            Self::Matched(entry) => &entry.event_id,
            Self::ScopeMismatch { event_id } => event_id,
        }
    }
}

/// Delivers one settled entry to the call's run or saves it in the frozen chat.
#[async_trait]
pub trait HeldDelivery: Send + Sync {
    /// Hand the answer to the owner of the held call. Only a durable disposition
    /// lets intake acknowledge this entry.
    async fn deliver_outcome(
        &self,
        registration: &LateResultRegistration,
        tool_call_id: &ToolCallId,
        answer: LateAnswer<'_>,
    ) -> Result<HeldDeliveryOutcome, String>;

    /// Deliver the entry, the terminal of a call handed back for the person's steer, to the
    /// call's session as a notice from the call's provider. `Ok` means the notice is durable in
    /// the session, or that the session refused it for good; `Err` is retried on a later pull.
    async fn notice(
        &self,
        _registration: &LateResultRegistration,
        _call: &YieldedCall,
        _answer: LateAnswer<'_>,
    ) -> Result<NoticeOutcome, String> {
        Err("this intake delivers no notices".into())
    }
}

#[doc(hidden)]
pub enum HeldDeliveryOutcome {
    Delivered,
    Saved,
    NoOp(&'static str),
}

/// A call handed back for the person's steer (llm-runner `call_yield`), whose provider's
/// terminal for it the session receives as a notice.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct YieldedCall {
    pub tool_call_id: ToolCallId,
    /// The call's tool, as the notice names it; empty when its intent didn't record one.
    pub tool_name: String,
}

/// What became of a handed-back call's notice.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NoticeOutcome {
    /// The notice is durable in the session.
    Delivered,
    /// The session refused it for a reason a retry can't change, such as a plan that doesn't
    /// name the provider as a sender. The entry is settled without delivery.
    Refused(String),
}

/// What one tick concluded about a module's puller.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StartOutcome {
    /// A puller now runs for the module.
    Started,
    /// Nothing keeps a puller for this module.
    Idle,
    /// Another puller already holds the module.
    Held,
}

struct PinAge {
    since: tokio::time::Instant,
    warned: bool,
}

/// One running feed.
pub struct Puller {
    /// Unsettled entries from the last complete round, updated by each revisited page.
    pins: Mutex<HashMap<IntakeKey, PinAge>>,
    interval: Mutex<Duration>,
    stopped: Mutex<bool>,
    wake: tokio::sync::Notify,
}

impl Puller {
    /// Finish the current attempt and stop, without pulling again.
    pub fn stop(&self) {
        *self.stopped.lock().expect("puller stop") = true;
    }

    fn new() -> Self {
        Self {
            pins: Mutex::new(HashMap::new()),
            interval: Mutex::new(PULL_INTERVAL),
            stopped: Mutex::new(false),
            wake: tokio::sync::Notify::new(),
        }
    }

    /// Entries that could not be settled when last read.
    pub fn pinned(&self) -> Vec<IntakeKey> {
        self.pins
            .lock()
            .expect("puller pins")
            .keys()
            .cloned()
            .collect()
    }

    fn has_pins(&self) -> bool {
        !self.pins.lock().expect("puller pins").is_empty()
    }

    fn note_page_pins(&self, module: &str, entries: &[LateEntry], still: &[IntakeKey]) {
        let mut pins = self.pins.lock().expect("puller pins");
        // Only a revisited entry can be marked settled mid-round: the next pull can fail
        // before it reaches any of the later pins.
        if !pins.is_empty() {
            let unresolved: HashSet<_> = still.iter().collect();
            for entry in entries {
                let key = entry.intake_key(module);
                if !unresolved.contains(&key) {
                    pins.remove(&key);
                }
            }
        }
        for key in still {
            pins.entry(key.clone()).or_insert_with(|| PinAge {
                since: tokio::time::Instant::now(),
                warned: false,
            });
        }
    }

    fn finish_pin_round(&self, round_pins: &HashSet<IntakeKey>) {
        self.pins
            .lock()
            .expect("puller pins")
            .retain(|key, _| round_pins.contains(key));
    }

    fn warn_overdue(&self, module: &str) {
        for (key, age) in &mut *self.pins.lock().expect("puller pins") {
            if !age.warned && age.since.elapsed() >= PIN_WARN_AFTER {
                age.warned = true;
                tracing::warn!(target: "late_results", module, call_key = key.call_key,
                    event_id = key.event_id, "late-results entry has held the feed's ack for five \
                    minutes: its call can't take it yet (another call of its batch may still be \
                    running, its held reply isn't recorded, or its chat is frozen), or no known \
                    call has it while some chats couldn't be read");
            }
        }
    }

    fn overdue_pins(&self) -> usize {
        self.pins
            .lock()
            .expect("puller pins")
            .values()
            .filter(|age| age.since.elapsed() >= PIN_WARN_AFTER)
            .count()
    }

    fn interval(&self) -> Duration {
        *self.interval.lock().expect("puller interval")
    }

    fn back_off(&self) {
        let next = (self.interval() * 2).min(MAX_BACKOFF);
        *self.interval.lock().expect("puller interval") = next;
    }

    fn reset_interval(&self) {
        *self.interval.lock().expect("puller interval") = PULL_INTERVAL;
    }

    pub fn is_stopped(&self) -> bool {
        *self.stopped.lock().expect("puller stop")
    }
}

/// The intake for every provider module in this process.
pub struct LateResultsIntake {
    store: Arc<LateResultsStore>,
    session_store: Mutex<Option<Arc<crate::store_open::StoreRuntime>>>,
    /// The registry whose open actors answer reads of their sessions, once installed (see
    /// [`Self::set_registry`]). A puller polls every session it holds calls for each round, and
    /// a running session moves between rounds, so reading it as stored would load the whole
    /// view again each time.
    registry: Mutex<Option<Arc<crate::LineageRegistry>>>,
    /// The module id the daemon attests for this process: the feed's custodian. Without one no
    /// plain key is sent and no feed is pulled.
    consumer_module: String,
    delivery: Arc<dyn HeldDelivery>,
    feed: Arc<dyn LateResultsFeed>,
    /// The running pullers, one per provider module. The claim lives only in this process: a
    /// puller never survives its process, so nothing durable may say one is running.
    pullers: Mutex<HashMap<String, Arc<Puller>>>,
    /// Whose calls the store may lack because it was lost or an older copy of it was put back.
    /// While there are any, a missing registration proves nothing.
    unread: Mutex<Unread>,
    sweep_after: tokio::sync::Mutex<Option<(String, String)>>,
    delivery_failures: Mutex<HashMap<IntakeKey, DeliveryFailure>>,
    /// Entries whose chat refused them with `HELD_UNTIL_THAW`. They keep waiting while only the
    /// freeze applies and the chat has not saved an answer.
    waiting_for_thaw: Mutex<HashSet<IntakeKey>>,
    /// When feeds were last read because calls had ended.
    ended_calls_read: Mutex<Option<tokio::time::Instant>>,
}

/// The chats whose waiting calls a rebuild of the store hasn't registered yet.
enum Unread {
    None,
    /// The first scan of the chats isn't finished.
    All,
    /// It is, and couldn't read the chats at these addresses. The set can be empty: the rebuild
    /// has to be recorded as finished before it counts as that.
    Chats(HashSet<String>),
}

#[derive(Clone)]
struct DeliveryFailure {
    reason: String,
    attempts: u32,
}

impl LateResultsIntake {
    pub fn new(
        store: Arc<LateResultsStore>,
        consumer_module: impl Into<String>,
        delivery: Arc<dyn HeldDelivery>,
        feed: Arc<dyn LateResultsFeed>,
    ) -> Arc<Self> {
        Arc::new(Self {
            store,
            session_store: Mutex::new(None),
            registry: Mutex::new(None),
            consumer_module: consumer_module.into(),
            delivery,
            feed,
            pullers: Mutex::new(HashMap::new()),
            unread: Mutex::new(Unread::None),
            sweep_after: tokio::sync::Mutex::new(None),
            delivery_failures: Mutex::new(HashMap::new()),
            waiting_for_thaw: Mutex::new(HashSet::new()),
            ended_calls_read: Mutex::new(None),
        })
    }

    /// Install the reader that owns session-store sessions before recovering their feeds.
    pub fn set_session_store(&self, runtime: Arc<crate::store_open::StoreRuntime>) {
        *self.session_store.lock().expect("session store") = Some(runtime);
    }

    /// Install the registry whose open actors answer the intake's reads of their sessions from
    /// memory. Until it is installed, every session is read as stored. The registry in turn asks
    /// this intake which results a session is still owed before the session moves.
    pub fn set_registry(self: &Arc<Self>, registry: Arc<crate::LineageRegistry>) {
        registry.set_late_results(Arc::downgrade(self));
        *self.registry.lock().expect("registry") = Some(registry);
    }

    /// Read every session as stored again, as before [`Self::set_registry`].
    #[cfg(test)]
    pub(crate) fn forget_registry(&self) {
        *self.registry.lock().expect("registry") = None;
    }

    /// Mark the store as being rebuilt (or done).
    pub fn set_rebuilding(&self, rebuilding: bool) {
        *self.unread.lock().expect("unread chats") = if rebuilding {
            Unread::All
        } else {
            Unread::None
        };
    }

    /// The rebuild has read every chat but these, and goes on until it has read them too.
    pub fn set_unread(&self, chats: &[StoredChat]) {
        let addresses = chats.iter().map(|chat| chat.address.0.clone()).collect();
        *self.unread.lock().expect("unread chats") = Unread::Chats(addresses);
    }

    /// Whether a call can lack its registration because its chat hasn't been read yet.
    pub fn is_rebuilding(&self) -> bool {
        !matches!(*self.unread.lock().expect("unread chats"), Unread::None)
    }

    /// The keys of the calls registered for the session `bind`, or `None` while the rebuild hasn't
    /// read that session, so that some may be missing. Another chat's calls say nothing about this
    /// one.
    fn registered_calls(&self, bind: &BindIdentity) -> Option<Vec<String>> {
        let unread = match &*self.unread.lock().expect("unread chats") {
            Unread::None => false,
            Unread::All => true,
            Unread::Chats(chats) => chats.contains(&broca_core::session_addr(bind)),
        };
        if unread {
            return None;
        }
        let rows = self.store.registration_rows().ok()?;
        Some(
            rows.into_iter()
                .filter(|row| &row.call.bind == bind)
                .map(|row| row.call.call_key)
                .collect(),
        )
    }

    /// The custodian string the provider stamps on entries served to this process.
    pub fn custodian(&self) -> String {
        format!("reserved:{}", self.consumer_module)
    }

    /// The dedicated maintenance bind for the custodian's global feeds, never a conversation
    /// identity: each provider's cursor and ack cover all of this custodian's sessions.
    pub fn feed_identity(state_root: &Path) -> BindIdentity {
        BindIdentity::new(
            state_root.to_string_lossy().to_string(),
            FEED_HARNESS,
            FEED_SESSION,
        )
    }

    pub fn running(&self) -> Vec<String> {
        let mut modules: Vec<String> = self
            .pullers
            .lock()
            .expect("pullers")
            .keys()
            .cloned()
            .collect();
        modules.sort();
        modules
    }

    /// In-memory only: health checks never open a session's log or the registration store.
    pub fn overdue_pins(&self) -> usize {
        self.pullers
            .lock()
            .expect("pullers")
            .values()
            .map(|puller| puller.overdue_pins())
            .sum()
    }

    /// Content-free, process-local evidence. A successful retry removes its finding, and so does a
    /// whole read of the feed that no longer finds the entry.
    pub fn stuck_deliveries(&self) -> Vec<serde_json::Value> {
        self.delivery_failures
            .lock()
            .expect("delivery failures")
            .iter()
            .filter(|(_, failure)| failure.attempts >= DELIVERY_STUCK_AFTER)
            .map(|(key, failure)| {
                serde_json::json!({
                    "module": key.provider, "call_key": key.call_key, "event_id": key.event_id,
                    "attempts": failure.attempts,
                })
            })
            .collect()
    }

    /// Revisit old rows even for providers with no running feed. Each pass reads at most one
    /// page of registrations' session records; unreadable and unfinished calls remain for the next cycle.
    /// Each row is judged by its own session, so a rebuild that still lacks other rows doesn't matter.
    pub async fn sweep_registrations(&self) -> Result<usize, String> {
        if !self.store.has_held_history() {
            return Ok(0);
        }
        let mut after = self.sweep_after.lock().await;
        let rows = self
            .store
            .registration_page(after.as_ref(), REGISTRATION_SWEEP_LIMIT)?;
        let mut keys = keys_by_session(&rows);
        let mut views = HashMap::new();
        // Calls retired here. Those no withdrawal can be owed for (see
        // `withdrawal_never_owed`) give up their withdrawal watches with their registrations, so
        // the watches don't pile up for recovery to read at every start; the rest keep theirs.
        let mut settled = Vec::new();
        let mut spent = Vec::new();
        let mut retired = Vec::new();
        for row in &rows {
            let bind = &row.call.bind;
            if !views.contains_key(bind) {
                let keys = keys.remove(bind).unwrap_or_default();
                views.insert(bind.clone(), self.lineage_view(bind, keys).await);
            }
            let view = views.get(&row.call.bind).expect("lineage view");
            if let Some((reason, withdrawal_never_owed)) =
                view.source.retirement(&row.call.call_key)
            {
                let key = (row.call.module.clone(), row.call.call_key.clone());
                if withdrawal_never_owed {
                    spent.push(key);
                } else {
                    settled.push(key);
                }
                retired.push((&row.call, reason));
            }
        }
        self.store.remove_calls(&settled)?;
        self.store.remove_spent_calls(&spent)?;
        for (call, reason) in retired {
            log_retirement(call, reason);
        }
        *after = if rows.len() == REGISTRATION_SWEEP_LIMIT {
            rows.last()
                .map(|row| (row.call.module.clone(), row.call.call_key.clone()))
        } else {
            None
        };
        Ok(settled.len() + spent.len())
    }

    fn puller(&self, module: &str) -> Option<Arc<Puller>> {
        self.pullers.lock().expect("pullers").get(module).cloned()
    }

    /// What the store says of the calls `keys` registered for the session `bind`, read once per
    /// round for all of them.
    async fn lineage_view(&self, bind: &BindIdentity, keys: Vec<String>) -> LineageView {
        let runtime = self.session_store.lock().expect("session store").clone();
        let registry = self.registry.lock().expect("registry").clone();
        let source = match runtime {
            // The store isn't installed yet: nothing about the session is known.
            None => Source::Unknown,
            Some(runtime) => {
                let addr =
                    broca_session_store::backend::SessionAddr(broca_core::session_addr(bind));
                if matches!(
                    runtime
                        .backend(broca_records::session_storage::StorageClass::Durable)
                        .restore_key_absent(&addr),
                    Ok(true)
                ) {
                    // A registration copied beside a permanently closed chat cannot keep a feed
                    // running or deliver a result to that chat.
                    return LineageView {
                        source: Source::Gone,
                        delivered: HashMap::new(),
                    };
                }
                // Left only when that is certain: the registrations of a session that was left go,
                // and its answers are acknowledged. Until it is, a head that can't be read makes
                // the session unreadable below, and its entries wait.
                let left = matches!(runtime.was_left(&addr), Ok(true));
                match StoredLineage::read(&runtime, registry.as_deref(), bind, keys.clone()).await {
                    Some(stored) if left => Source::Left(stored, SESSION_LEFT),
                    // The records of a session that moved away stay here and still read as before, so
                    // ask for its residence, but only when one of its calls keeps a feed running.
                    Some(stored)
                        if keys.iter().any(|key| stored.needs_intake(key))
                            && runtime.has_left(bind) =>
                    {
                        Source::Left(stored, SESSION_MOVED)
                    }
                    Some(stored) => Source::Stored(stored),
                    // A session with a registered call ran, so a store that holds no head for
                    // it deleted it: nothing of it can be delivered any more.
                    None => Source::Gone,
                }
            }
        };
        LineageView {
            source,
            delivered: HashMap::new(),
        }
    }

    /// Whether the module's feed is still needed, decided from the store's registrations and the
    /// session logs they name: an owed ack, a registered call whose session's log has an open
    /// held call or an owed batch commit barrier, or a registered session's log that cannot be
    /// read (which may hide a hold).
    ///
    /// The same pass prunes the registrations that are settled for good, so a registration
    /// never outlives the commit of the batch that settled its call.
    pub async fn module_needs_feed(&self, module: &str) -> Result<bool, String> {
        self.needs_feed_in(module, &mut HashMap::new()).await
    }

    /// [`Self::module_needs_feed`], reading each registered session into `views` unless it is
    /// there already, so the round that goes on to pull classifies from the same reads.
    async fn needs_feed_in(
        &self,
        module: &str,
        views: &mut HashMap<BindIdentity, LineageView>,
    ) -> Result<bool, String> {
        let holds = self.holds_calls_in(module, views).await?;
        Ok(holds || self.store.feed(module)?.is_some_and(|feed| feed.ack_owed))
    }

    /// Start the module's puller when its feed is still needed and none runs. The claim lives in
    /// this process only: a puller never outlives its process, so a crash leaves nothing that
    /// could keep the next process from starting one.
    pub async fn ensure_puller(self: &Arc<Self>, module: &str) -> Result<StartOutcome, String> {
        // One puller per module, whichever of a renamed module's ids its calls were made under:
        // its feed opens under the id the daemon lists now (see `LateResultsFeed::open`).
        let module = broca_protocol::canonical_module(module);
        if !self.module_needs_feed(module).await? {
            return Ok(StartOutcome::Idle);
        }
        Ok(self.start_puller(module, false))
    }

    /// Ask the feed's single puller to read now, even if recovery has not rebuilt the call's
    /// registration yet. Intake still decides when the entry can be delivered and acked.
    pub fn wake_puller(self: &Arc<Self>, module: &str) {
        self.start_puller(broca_protocol::canonical_module(module), true);
    }

    /// Reads the feed of every provider whose calls ended since its feed was last read, and
    /// acknowledges what is settled there: while no call is held nothing else reads it, and the
    /// answers of ordinary calls would pile up until the next held call. Does nothing within a
    /// minute of the last time, when no call ended, or once the process drains or stops. During a
    /// rebuild it waits: a call that ended has no registration any more, and then its answer can't
    /// be told from one for a chat that is still unread. The providers stay named until later.
    pub fn read_after_ended_calls(self: &Arc<Self>) {
        if self.is_rebuilding() || self.closing() {
            return;
        }
        let modules = self.store.providers_with_ended_calls();
        if modules.is_empty() {
            return;
        }
        {
            let mut last = self.ended_calls_read.lock().expect("ended calls read");
            if last.is_some_and(|at| at.elapsed() < ENDED_CALLS_INTERVAL) {
                return;
            }
            *last = Some(tokio::time::Instant::now());
        }
        for module in modules {
            // A running puller reads the feed anyway. The provider stays named until that puller
            // has stopped, since calls can end after its last read.
            if self.puller(&module).is_none() {
                self.store.forget_ended_calls(&module);
                self.start_puller(&module, true);
            }
        }
    }

    fn closing(&self) -> bool {
        let registry = self.registry.lock().expect("registry");
        registry
            .as_ref()
            .is_some_and(|registry| registry.begins_no_reads())
    }

    fn start_puller(self: &Arc<Self>, module: &str, wake: bool) -> StartOutcome {
        let puller = Arc::new(Puller::new());
        {
            // The claim is the insert itself, under the lock: two starts racing for one module
            // cannot both win.
            let mut pullers = self.pullers.lock().expect("pullers");
            if let Some(running) = pullers.get(module) {
                if wake {
                    running.wake.notify_one();
                }
                return StartOutcome::Held;
            }
            pullers.insert(module.to_owned(), Arc::clone(&puller));
        }
        if wake {
            puller.wake.notify_one();
        }
        self.spawn(module.to_owned(), puller);
        StartOutcome::Started
    }

    /// Run the module's puller until nothing keeps it, then do one last pull and ack, release the
    /// slot and stop.
    ///
    /// A hold that arrives while the puller is finishing finds its claim still in place and
    /// leaves the feed to it ([`Self::ensure_puller`] answers `Held`). So after giving the claim
    /// up the puller looks once more, and takes the claim back and goes on when the feed is
    /// needed again and no other puller has started; otherwise that hold's result would never be
    /// pulled.
    fn spawn(self: &Arc<Self>, module: String, puller: Arc<Puller>) {
        let intake = Arc::clone(self);
        tokio::spawn(async move {
            use futures::FutureExt;
            let mut forced = false;
            loop {
                loop {
                    if puller.is_stopped() {
                        break;
                    }
                    forced |= puller.wake.notified().now_or_never().is_some();
                    if !intake
                        .round(&module, &puller, std::mem::take(&mut forced))
                        .await
                    {
                        break;
                    }
                    if puller.is_stopped() {
                        break;
                    }
                    forced = tokio::select! {
                        _ = tokio::time::sleep(puller.interval()) => false,
                        _ = puller.wake.notified() => true,
                    };
                }
                let _ = intake.final_pull(&module).await;
                {
                    let mut pullers = intake.pullers.lock().expect("pullers");
                    // A wake can race the last read on a puller about to stop. Either it
                    // wakes this owner for another read, or it sees no owner and starts one.
                    if !puller.is_stopped() && puller.wake.notified().now_or_never().is_some() {
                        forced = true;
                        continue;
                    }
                    pullers.remove(&module);
                }
                if puller.is_stopped() || !intake.module_needs_feed(&module).await.unwrap_or(true) {
                    break;
                }
                let mut pullers = intake.pullers.lock().expect("pullers");
                if pullers.contains_key(&module) {
                    break;
                }
                pullers.insert(module.clone(), Arc::clone(&puller));
            }
        });
    }

    /// One round of the module's running puller: pull and settle its owed pages when its feed
    /// is still needed, and say whether it was. Each registered session is read once for both:
    /// a closed session is read as stored, and one too large to keep cached would otherwise load
    /// whole twice every round.
    async fn round(&self, module: &str, puller: &Puller, forced: bool) -> bool {
        let mut views = HashMap::new();
        let needed = self.needs_feed_in(module, &mut views).await.unwrap_or(true);
        if needed || forced {
            self.tick_in(module, puller, &mut views).await;
        }
        needed
    }

    /// One pull cycle for a module whose puller runs.
    pub async fn tick(&self, module: &str) -> Result<(), String> {
        let Some(puller) = self.puller(module) else {
            return Ok(());
        };
        self.tick_in(module, &puller, &mut HashMap::new()).await;
        Ok(())
    }

    #[cfg(test)]
    pub(crate) async fn tick_for_test(&self, module: &str) -> Result<(), FeedError> {
        self.pull_round(module, &Puller::new(), &mut HashMap::new())
            .await
    }

    #[cfg(test)]
    pub(crate) async fn round_for_test(&self, module: &str) -> bool {
        self.round(module, &Puller::new(), false).await
    }

    /// One round of the module's puller: the next owed pages pulled and settled, each session
    /// read into `views` unless the round already read it.
    async fn tick_in(
        &self,
        module: &str,
        puller: &Puller,
        views: &mut HashMap<BindIdentity, LineageView>,
    ) {
        match self.pull_round(module, puller, views).await {
            Ok(()) => puller.reset_interval(),
            Err(FeedError::CursorIncarnationChanged) => {
                // The provider changed incarnation. Its `event_id`s are deterministic across
                // restarts, so receipts and pin ages still apply on the re-read from the start.
                let _ = self.store.forget_cursor(module);
                self.read_again_later(module);
                puller.reset_interval();
            }
            // Read afresh: a delivery this round may have settled a call since the round read it.
            Err(FeedError::Abandoned(reason)) => match self.module_holds_calls(module).await {
                Ok(true) => {
                    // A module with an open held call or owed barrier keeps its backoff: its
                    // calls stay paused until the feed answers again.
                    tracing::warn!(
                        target: "late_results",
                        module,
                        reason = %reason,
                        "late-results feed unavailable while a call is held",
                    );
                    puller.back_off();
                }
                _ => {
                    tracing::info!(
                        target: "late_results",
                        module,
                        reason = %reason,
                        "late-results feed abandoned; clearing the owed ack",
                    );
                    let _ = self.store.set_ack_owed(module, false);
                    let _ = self.store.forget_cursor(module);
                }
            },
            Err(FeedError::Retryable(reason)) => {
                // A deferred pull repeats every backoff, so it stays at INFO rather than
                // vanishing on a daemon whose log root is the default.
                tracing::info!(
                    target: "late_results",
                    module,
                    reason = %reason,
                    "late-results pull deferred",
                );
                self.read_again_later(module);
                puller.back_off();
            }
        }
        puller.warn_overdue(module);
    }

    /// Has [`Self::read_after_ended_calls`] read the feed once more. The read that just failed, or
    /// that had to leave an entry, may have been its own, and then nothing else would read what is
    /// left in the feed.
    fn read_again_later(&self, module: &str) {
        self.store.note_ended_calls([module]);
    }

    /// Whether the module still has a held call or an owed barrier: the condition that outranks
    /// an abandoned ack. Prunes every registration whose call is settled for good on the way.
    pub async fn module_holds_calls(&self, module: &str) -> Result<bool, String> {
        self.holds_calls_in(module, &mut HashMap::new()).await
    }

    /// [`Self::module_holds_calls`], reading each registered session into `views` unless it is
    /// there already.
    async fn holds_calls_in(
        &self,
        module: &str,
        views: &mut HashMap<BindIdentity, LineageView>,
    ) -> Result<bool, String> {
        let mut holds = false;
        // Calls retired here, their withdrawal watches with them where none can be owed, as in
        // the registration sweep.
        let mut settled = Vec::new();
        let mut spent = Vec::new();
        let mut retired = Vec::new();
        let rows = self.store.registrations_for(module)?;
        let mut keys = keys_by_session(&rows);
        for row in &rows {
            let bind = &row.call.bind;
            if !views.contains_key(bind) {
                let keys = keys.remove(bind).unwrap_or_default();
                views.insert(bind.clone(), self.lineage_view(bind, keys).await);
            }
            let view = views.get(&row.call.bind).expect("lineage view");
            if let Some((reason, withdrawal_never_owed)) =
                view.source.retirement(&row.call.call_key)
            {
                let key = (module.to_owned(), row.call.call_key.clone());
                if withdrawal_never_owed {
                    spent.push(key);
                } else {
                    settled.push(key);
                }
                retired.push((&row.call, reason));
                continue;
            }
            holds |= match &view.source {
                Source::Stored(stored) => stored.needs_intake(&row.call.call_key),
                Source::Left(..) | Source::Gone => false,
                // Until the store answers, a registration may still hide a hold.
                Source::Unknown => true,
            };
        }
        self.store.remove_calls(&settled)?;
        self.store.remove_spent_calls(&spent)?;
        for (call, reason) in retired {
            log_retirement(call, reason);
        }
        Ok(holds)
    }

    /// Settle the pinned entries again, then deliver everything newer. An entry the ack cannot
    /// pass pins the ack where it is and never keeps a newly published entry from being
    /// delivered: the scan starts at the acked position and keeps reading from each reply's
    /// cursor even when the ack stops advancing.
    async fn pull_round(
        &self,
        module: &str,
        puller: &Puller,
        views: &mut HashMap<BindIdentity, LineageView>,
    ) -> Result<(), FeedError> {
        let mut read_from = self
            .store
            .feed(module)
            .map_err(FeedError::Retryable)?
            .and_then(|row| row.position);
        let mut round_pins = HashSet::new();
        if puller.has_pins() {
            let reply = self
                .pull(module, read_from.as_ref(), Some(FEED_PAGE_SIZE))
                .await?;
            read_from = Some(FeedPosition {
                provider_incarnation: reply.cursor.provider_incarnation.clone(),
                seq: reply.cursor.seq,
            });
            // While anything in the pinned reply is unsettled it is never acked: any ack
            // covering it would pass the pin.
            let (_, still) = self.settle(module, &reply.entries, views).await?;
            puller.note_page_pins(module, &reply.entries, &still);
            if still.is_empty() && !reply.entries.is_empty() {
                // This reply starts at the acked position and its cursor covers only settled
                // entries, even if a pin on a later page has not been revisited yet.
                self.ack(module, &reply.cursor, &reply.entries).await?;
            }
            round_pins.extend(still);
            if !reply.more {
                self.finish_round(module, puller, &round_pins);
                return Ok(());
            }
        }
        loop {
            // A feed with no acked position yet is read from its start: `None` names no cursor,
            // and every cursor broca sends is one the provider returned.
            let from = read_from.clone();
            let reply = self
                .pull(module, from.as_ref(), Some(FEED_PAGE_SIZE))
                .await?;
            let next = Some(FeedPosition {
                provider_incarnation: reply.cursor.provider_incarnation.clone(),
                seq: reply.cursor.seq,
            });
            let more = reply.more;
            let pinned_before_page = !round_pins.is_empty();
            // An entry delivered on a page is durable before anything can ack that page: a
            // delivery that could not be made pins the ack here instead.
            let (settled, still) = self.settle(module, &reply.entries, views).await?;
            puller.note_page_pins(module, &reply.entries, &still);
            round_pins.extend(still);
            let ackable = round_pins.is_empty();
            if ackable && reply.entries.is_empty() {
                // Nothing after the acked position: an ack would cover no entry, and sending one
                // on every idle poll only adds a round trip to the provider. Nothing unacked
                // remains before the feed's head, so an owed ack is settled without one.
                self.store
                    .set_ack_owed(module, false)
                    .map_err(FeedError::Retryable)?;
            } else if ackable {
                self.ack(module, &reply.cursor, &reply.entries).await?;
            } else if settled > 0 && !pinned_before_page {
                // The settled entries of this page form one run at its head, so a limit re-pull
                // of that run returns exactly the cursor to ack. An entry pinned before it is
                // not one of these, so the ack cannot pass it. The page goes first, so that only
                // one is in memory at a time.
                let prefix: Vec<IntakeKey> = reply.entries[..settled]
                    .iter()
                    .map(|entry| entry.intake_key(module))
                    .collect();
                drop(reply.entries);
                let _ = self
                    .ack_prefix(module, from.as_ref(), &prefix, views)
                    .await?;
            }
            if !more {
                self.finish_round(module, puller, &round_pins);
                return Ok(());
            }
            read_from = next;
        }
    }

    /// Forgets what an earlier round said of entries this one didn't meet: it read the whole feed,
    /// so the provider dropped them, and they hold up nothing any more.
    fn finish_round(&self, module: &str, puller: &Puller, pins: &HashSet<IntakeKey>) {
        puller.finish_pin_round(pins);
        let mut failures = self.delivery_failures.lock().expect("delivery failures");
        let kept = |key: &IntakeKey| {
            !broca_protocol::same_module(&key.provider, module) || pins.contains(key)
        };
        failures.retain(|key, _| kept(key));
        let mut waiting = self.waiting_for_thaw.lock().expect("waiting for thaw");
        waiting.retain(kept);
    }

    async fn pull(
        &self,
        module: &str,
        since: Option<&FeedPosition>,
        limit: Option<u32>,
    ) -> Result<FeedReply, FeedError> {
        let cursor = since.map(FeedPosition::cursor);
        self.feed.pull(module, cursor.as_ref(), limit).await
    }

    /// Nothing is acked before its durable write: every entry is delivered or classed first. The
    /// returned count is the settled prefix length; unsettled entries are returned as pins.
    async fn settle(
        &self,
        module: &str,
        entries: &[LateEntry],
        views: &mut HashMap<BindIdentity, LineageView>,
    ) -> Result<(usize, Vec<IntakeKey>), FeedError> {
        // Read before the registrations: a rebuild that ends in between has then registered a call
        // that `rows` lacks, and its entry must still be held back.
        let rebuilding = self.is_rebuilding();
        // Only this module's registrations can match its entries, and an empty pull needs none.
        let rows = if entries.is_empty() {
            Vec::new()
        } else {
            self.store
                .registrations_for(module)
                .map_err(FeedError::Retryable)?
        };
        let mut settled = 0usize;
        let mut pinned = Vec::new();
        // The entries that need no delivery. Their receipts are written together before this
        // returns, and so before anything of the page can be acked.
        let mut undelivered = Vec::new();
        for entry in entries {
            let key = entry.intake_key(module);
            let kind = self
                .classify_one(module, entry, &rows, rebuilding, views)
                .await
                .map_err(FeedError::Retryable)?;
            if !kind.settles() {
                pinned.push(key);
                continue;
            }
            if matches!(kind, Classified::NoOp) {
                undelivered.push((key.clone(), entry.kind.clone()));
            }
            if matches!(kind, Classified::Delivered) {
                if self.still_waits_for_thaw(&key, entry, &rows, views) {
                    pinned.push(key);
                    continue;
                }
                // A delivery is this module's only settlement that needs the run, so it is
                // handed over before anything can ack the entry's position. A delivery that
                // could not be made leaves the entry exactly where it was.
                if let Err(reason) = self
                    .deliver_settled(module, std::slice::from_ref(entry), &rows, views)
                    .await
                {
                    if reason == crate::held_slots::HELD_UNTIL_RESTART {
                        pinned.push(key);
                        continue;
                    }
                    if reason == crate::held_slots::HELD_UNTIL_THAW {
                        tracing::info!(
                            target: "late_results",
                            module,
                            call_key = entry.call_key,
                            event_id = entry.event_id,
                            "a late result with files stays with its provider until its chat is \
                             no longer frozen",
                        );
                        let mut waiting = self.waiting_for_thaw.lock().expect("waiting for thaw");
                        waiting.insert(key.clone());
                        pinned.push(key);
                        continue;
                    }
                    // The entry is retried from its pin on a later pull. The reason names the
                    // failure only, never the entry's result, so it is safe at INFO.
                    tracing::info!(
                        target: "late_results",
                        module,
                        call_key = entry.call_key,
                        event_id = entry.event_id,
                        reason = %reason,
                        "late-results delivery not made; the entry stays pinned",
                    );
                    let mut failures = self.delivery_failures.lock().expect("delivery failures");
                    let failure = failures
                        .entry(key.clone())
                        .or_insert_with(|| DeliveryFailure {
                            reason: reason.clone(),
                            attempts: 0,
                        });
                    if failure.reason != reason {
                        failure.reason = reason;
                        failure.attempts = 0;
                    }
                    failure.attempts = failure.attempts.saturating_add(1);
                    pinned.push(key);
                    continue;
                }
            }
            self.delivery_failures
                .lock()
                .expect("delivery failures")
                .remove(&key);
            self.waiting_for_thaw
                .lock()
                .expect("waiting for thaw")
                .remove(&key);
            // Delivery may pass a pin, but acknowledgement still covers only a settled prefix.
            if pinned.is_empty() {
                settled += 1;
            }
        }
        self.store
            .record_receipts(&undelivered, Disposition::NoOp)
            .map_err(FeedError::Retryable)?;
        if settled > 0 {
            self.store
                .set_ack_owed(module, true)
                .map_err(FeedError::Retryable)?;
        }
        Ok((settled, pinned))
    }

    /// Whether a previous refusal still applies to this entry.
    fn still_waits_for_thaw(
        &self,
        key: &IntakeKey,
        entry: &LateEntry,
        rows: &[RegistrationRow],
        views: &HashMap<BindIdentity, LineageView>,
    ) -> bool {
        let refused = self.waiting_for_thaw.lock().expect("waiting for thaw");
        refused.contains(key)
            && rows
                .iter()
                .find(|row| {
                    broca_protocol::same_module(&row.call.module, &key.provider)
                        && row.call.call_key == entry.call_key
                })
                .and_then(|row| views.get(&row.call.bind))
                .is_some_and(|view| {
                    matches!(&view.source, Source::Stored(stored)
                        if stored.still_defers_files(&entry.call_key))
                })
    }

    async fn classify_one(
        &self,
        module: &str,
        entry: &LateEntry,
        rows: &[RegistrationRow],
        rebuilding: bool,
        views: &mut HashMap<BindIdentity, LineageView>,
    ) -> Result<Classified, String> {
        let kind = self
            .classify(module, entry, rows, rebuilding, views)
            .await?;
        let session_address = rows
            .iter()
            .find(|row| {
                broca_protocol::same_module(&row.call.module, module)
                    && row.call.call_key == entry.call_key
            })
            .map(|row| broca_core::session_addr(&row.call.bind));
        match kind {
            // Logged at debug: a chat can stay unread for days, and each poll meets the entry.
            Classified::Blocked(ref reason) if reason == INTAKE_REBUILDING => {
                tracing::debug!(
                    target: "late_results",
                    module,
                    call_key = entry.call_key,
                    event_id = entry.event_id,
                    "late-results entry waits until every chat has been read"
                )
            }
            Classified::Blocked(ref reason) => {
                tracing::info!(
                    target: "late_results",
                    module,
                    call_key = entry.call_key,
                    event_id = entry.event_id,
                    session_address,
                    reason,
                    "late-results entry deferred",
                )
            }
            // Logged at debug: an entry waits here on every poll while its batch runs, and a
            // five-minute wait is warned about once (`Puller::warn_overdue`).
            Classified::Pending => {
                tracing::debug!(
                    target: "late_results",
                    module,
                    call_key = entry.call_key,
                    event_id = entry.event_id,
                    session_address,
                    "late-results entry waits for its call's terminal or held record"
                );
            }
            Classified::Delivered | Classified::NoOp => {}
        }
        Ok(kind)
    }

    /// `rebuilding` says whether `rows` may lack calls ([`Self::is_rebuilding`]).
    async fn classify(
        &self,
        module: &str,
        entry: &LateEntry,
        rows: &[RegistrationRow],
        rebuilding: bool,
        views: &mut HashMap<BindIdentity, LineageView>,
    ) -> Result<Classified, String> {
        let custodian = self.custodian();
        if entry.custodian != custodian && entry.custodian != self.consumer_module {
            tracing::warn!(
                target: "late_results",
                module,
                call_key = entry.call_key,
                "late-results entry names another custodian"
            );
            return Ok(Classified::NoOp);
        }
        let Some(row) = rows.iter().find(|row| {
            broca_protocol::same_module(&row.call.module, module)
                && row.call.call_key == entry.call_key
        }) else {
            if rebuilding {
                // It can be the answer to a call of a chat that is still unread. Once no chat is,
                // the feed is read again, also when nothing else needs it then.
                self.read_again_later(module);
                return Ok(Classified::Blocked(INTAKE_REBUILDING.into()));
            }
            // No registration names this lineage. Every call that can still settle was
            // registered before its key was sent, so this entry can never be delivered.
            return Ok(Classified::NoOp);
        };
        if let Some(disposition) = self.store.receipt(&entry.intake_key(module))? {
            return Ok(match disposition {
                Disposition::Delivered => Classified::Delivered,
                Disposition::NoOp => Classified::NoOp,
            });
        }
        if !settles_a_call(entry) {
            // An unknown kind (or `progress`, which only user commands use) is recorded and
            // acked, never retried, and leaves the call open: a later entry with another
            // `event_id` is classified afresh.
            return Ok(Classified::NoOp);
        }
        if !views.contains_key(&row.call.bind) {
            let bind = &row.call.bind;
            let registered = rows.iter().filter(|row| &row.call.bind == bind);
            let keys = registered.map(|row| row.call.call_key.clone()).collect();
            views.insert(bind.clone(), self.lineage_view(bind, keys).await);
        }
        let view = views.get(&row.call.bind).expect("view was just inserted");
        if let Some(saved) = view.delivered.get(&entry.call_key) {
            return Ok(match saved {
                Some(id) if id == &entry.event_id => Classified::Delivered,
                Some(_) => settled_without_delivery(module, entry, "another_event_was_saved"),
                None => Classified::NoOp,
            });
        }
        Ok(match &view.source {
            Source::Stored(stored) => stored.classify(module, entry, row),
            // Nothing can be written into it here any more, and waiting would keep every later
            // result of this provider unacknowledged behind this one.
            Source::Left(_, reason) => {
                tracing::info!(
                    target: "late_results",
                    module,
                    call_key = entry.call_key,
                    event_id = entry.event_id,
                    session_address = broca_core::session_addr(&row.call.bind),
                    %reason,
                    "late-results entry settled without delivery"
                );
                Classified::NoOp
            }
            // The session was deleted; its late entries are no-ops, never Blocked.
            Source::Gone => Classified::NoOp,
            Source::Unknown => Classified::Blocked("session_store_unavailable".into()),
        })
    }

    /// Only a still-owed terminal reaches this check. Earlier checks have already
    /// established the provider, receiving program, call key and the chat that owns the call.
    async fn checked_answer<'a>(
        &self,
        stored: &StoredLineage,
        row: &RegistrationRow,
        entry: &'a LateEntry,
    ) -> Result<LateAnswer<'a>, String> {
        if scope_matches(&row.call, entry) {
            return Ok(LateAnswer::Matched(entry));
        }
        if let Some(scope) = &row.call.scope {
            if row.state == RegistrationState::Registered
                && entry.scope_epoch > scope.scope_epoch
                && same_chat(scope, entry)
                && stored.has_run_scope(&row.call.call_key, scope)
                && self
                    .feed
                    .confirmed_later_epoch(scope, &entry.owner)
                    .await?
                    .is_some_and(|latest| entry.scope_epoch <= latest)
            {
                return Ok(LateAnswer::Matched(entry));
            }
        }
        tracing::warn!(target: "late_results", module = %row.call.module, call_key = %row.call.call_key,
            "late-results entry does not match its registration's scope");
        Ok(LateAnswer::ScopeMismatch {
            event_id: &entry.event_id,
        })
    }

    /// Deliver the settled entries that need a delivery, then record their receipts. A delivered
    /// receipt is written only after the terminal or saved result is durable.
    async fn deliver_settled(
        &self,
        module: &str,
        entries: &[LateEntry],
        rows: &[RegistrationRow],
        views: &mut HashMap<BindIdentity, LineageView>,
    ) -> Result<(), String> {
        for entry in entries {
            let key = entry.intake_key(module);
            if self.store.receipt(&key)?.is_some() {
                continue;
            }
            let Some(row) = rows.iter().find(|row| {
                broca_protocol::same_module(&row.call.module, module)
                    && row.call.call_key == entry.call_key
            }) else {
                continue;
            };
            if views
                .get(&row.call.bind)
                .and_then(|view| view.delivered.get(&entry.call_key))
                .and_then(Option::as_ref)
                == Some(&entry.event_id)
            {
                self.store
                    .record_receipt(&key, &entry.kind, Disposition::Delivered)?;
                continue;
            }
            let stored = views
                .get(&row.call.bind)
                .and_then(|view| match &view.source {
                    Source::Stored(stored) => Some(stored),
                    Source::Left(..) | Source::Gone | Source::Unknown => None,
                });
            let Some(stored) = stored else {
                return Err("missing chat for a late reply".into());
            };
            if stored.confirms_saved_event(module, entry) {
                self.store
                    .record_receipt(&key, &entry.kind, Disposition::Delivered)?;
                continue;
            }
            let answer = self.checked_answer(stored, row, entry).await?;
            if let Some((tool_call_id, tool_name)) = stored.yielded_call(&entry.call_key) {
                let call = YieldedCall {
                    tool_call_id,
                    tool_name,
                };
                let disposition = match self.delivery.notice(&row.call, &call, answer).await? {
                    NoticeOutcome::Delivered => Disposition::Delivered,
                    NoticeOutcome::Refused(reason) => {
                        tracing::warn!(
                            target: "late_results",
                            module,
                            call_key = entry.call_key,
                            reason = %reason,
                            "a handed-back call's result could not be delivered as a notice",
                        );
                        // The provider gave its one terminal and the session won't take it, so
                        // nothing is owed any more. Its records alone would never say so.
                        let done = [(module.to_owned(), entry.call_key.clone())];
                        self.store.remove_spent_calls(&done)?;
                        log_retirement(&row.call, "notice_refused");
                        Disposition::NoOp
                    }
                };
                if let Some(view) = views.get_mut(&row.call.bind) {
                    view.delivered.insert(entry.call_key.clone(), None);
                }
                self.store.record_receipt(&key, &entry.kind, disposition)?;
                continue;
            }
            let held_call_id = match stored.held_call_id(&entry.call_key) {
                Some(id) => id,
                None => {
                    // Nothing to deliver as a tool result: settle the entry as a no-op.
                    self.store
                        .record_receipt(&key, &entry.kind, Disposition::NoOp)?;
                    continue;
                }
            };
            let outcome = self
                .delivery
                .deliver_outcome(&row.call, &held_call_id, answer)
                .await?;
            let disposition = match outcome {
                HeldDeliveryOutcome::Delivered | HeldDeliveryOutcome::Saved => {
                    // Later entries share the snapshot. Remember the decision rather than
                    // re-reading the log or waking the same call again.
                    if let Some(view) = views.get_mut(&row.call.bind) {
                        let event = matches!(outcome, HeldDeliveryOutcome::Saved)
                            .then(|| entry.event_id.clone());
                        view.delivered.insert(entry.call_key.clone(), event);
                    }
                    Disposition::Delivered
                }
                HeldDeliveryOutcome::NoOp(reason) => {
                    // The writer saw a close or a different saved event after this
                    // snapshot. Reclassify the next entry from the newer records;
                    // it could be the event that actually won.
                    views.remove(&row.call.bind);
                    settled_without_delivery(module, entry, reason);
                    Disposition::NoOp
                }
            };
            self.store.record_receipt(&key, &entry.kind, disposition)?;
        }
        Ok(())
    }

    /// Send one ack for a fully settled reply and store its cursor.
    async fn ack(
        &self,
        module: &str,
        cursor: &Cursor,
        entries: &[LateEntry],
    ) -> Result<(), FeedError> {
        // Every entry of the page has a durable disposition. The ack is not a substitute for
        // retaining the result in the chat or proving it needs no delivery.
        self.feed.ack(module, cursor).await?;
        let keys: Vec<IntakeKey> = entries
            .iter()
            .map(|entry| entry.intake_key(module))
            .collect();
        self.store
            .record_ack(
                module,
                &FeedPosition {
                    provider_incarnation: cursor.provider_incarnation.clone(),
                    seq: cursor.seq,
                },
                &keys,
            )
            .map_err(FeedError::Retryable)
    }

    /// Ack the settled prefix of a page that continues past it. The prefix alone is re-pulled
    /// with a limit, so the cursor broca acks is one the provider returned for exactly those
    /// entries; on any mismatch nothing is acked this tick.
    async fn ack_prefix(
        &self,
        module: &str,
        since: Option<&FeedPosition>,
        prefix: &[IntakeKey],
        views: &mut HashMap<BindIdentity, LineageView>,
    ) -> Result<bool, FeedError> {
        let since = since.map(FeedPosition::cursor);
        let reply = self
            .feed
            .pull(module, since.as_ref(), Some(prefix.len() as u32))
            .await?;
        let keys: Vec<IntakeKey> = reply.entries.iter().map(|e| e.intake_key(module)).collect();
        if keys != prefix {
            tracing::warn!(
                target: "late_results",
                module,
                "late-results limit re-pull did not return the settled prefix; acking nothing"
            );
            return Ok(false);
        }
        let rows = self
            .store
            .registrations_for(module)
            .map_err(FeedError::Retryable)?;
        self.deliver_settled(module, &reply.entries, &rows, views)
            .await
            .map_err(FeedError::Retryable)?;
        self.feed.ack(module, &reply.cursor).await?;
        self.store
            .record_ack(
                module,
                &FeedPosition {
                    provider_incarnation: reply.cursor.provider_incarnation.clone(),
                    seq: reply.cursor.seq,
                },
                &keys,
            )
            .map_err(FeedError::Retryable)?;
        Ok(true)
    }

    /// One last pull and ack after the module stops needing its feed, so anything settled before
    /// the stop is not left owed.
    pub async fn final_pull(&self, module: &str) -> Result<(), FeedError> {
        let Some(puller) = self.puller(module) else {
            return Ok(());
        };
        let Some(feed_row) = self.store.feed(module).map_err(FeedError::Retryable)? else {
            return Ok(());
        };
        if !feed_row.ack_owed {
            return Ok(());
        }
        match self.pull_round(module, &puller, &mut HashMap::new()).await {
            Ok(()) => Ok(()),
            Err(FeedError::CursorIncarnationChanged) => {
                self.store
                    .forget_cursor(module)
                    .map_err(FeedError::Retryable)?;
                self.pull_round(module, &puller, &mut HashMap::new()).await
            }
            Err(error) => Err(error),
        }
    }
}

/// The keys of the calls registered in `rows`, by the session that made them.
fn keys_by_session(rows: &[RegistrationRow]) -> HashMap<&BindIdentity, Vec<String>> {
    let mut keys: HashMap<_, Vec<String>> = HashMap::new();
    for row in rows {
        let session = keys.entry(&row.call.bind).or_default();
        session.push(row.call.call_key.clone());
    }
    keys
}

/// One registered session's durable records, as the intake reads them.
pub(crate) struct LineageView {
    source: Source,
    /// Calls settled this round, with the winning event ID if saved without a tool terminal.
    delivered: HashMap<String, Option<String>>,
}

/// Why an entry that no registration names is held back while the store is rebuilt.
const INTAKE_REBUILDING: &str = "intake_rebuilding";
/// The session moved to another computer or into an archive.
const SESSION_MOVED: &str = "session_moved";
/// The chat went on in another session of this computer.
const SESSION_LEFT: &str = "session_left";

/// Where a registered session's facts come from.
enum Source {
    Stored(StoredLineage),
    /// The chat doesn't run in this session any more, for the reason named: its records are still
    /// here, but nothing may be written into it.
    Left(StoredLineage, &'static str),
    /// The store holds no session at this address any more.
    Gone,
    /// The store isn't installed yet.
    Unknown,
}

impl Source {
    /// Why the registration of the call `key` is over, if it is, and whether broca can also stop
    /// watching the call for a withdrawal it might still have to send to the provider.
    fn retirement(&self, key: &str) -> Option<(&'static str, bool)> {
        match self {
            Source::Stored(stored) => stored
                .retirement_reason(key)
                .map(|reason| (reason, stored.withdrawal_never_owed(key))),
            Source::Left(stored, reason) => Some((reason, stored.withdrawal_never_owed(key))),
            Source::Gone => Some(("session_deleted", true)),
            Source::Unknown => None,
        }
    }
}

fn log_retirement(call: &LateResultRegistration, reason: &str) {
    tracing::info!(
        target: "late_results",
        module = call.module,
        call_key = call.call_key,
        session_address = broca_core::session_addr(&call.bind),
        reason,
        "retired late-results registration"
    );
}

/// Settles an entry for an open held call without writing it into the run, and says why.
/// These outcomes are rare and each one discards a provider's answer, so each is logged: a
/// silent one hid an answer dropped from a later run of a session for 2.6 days. The line names
/// the reason only, never the entry's result.
fn settled_without_delivery(module: &str, entry: &LateEntry, reason: &str) -> Classified {
    tracing::info!(
        target: "late_results",
        module,
        call_key = entry.call_key,
        event_id = entry.event_id,
        reason = %reason,
        "late-results entry settled without delivery",
    );
    Classified::NoOp
}

fn same_chat(scope: &broca_protocol::SessionScope, entry: &LateEntry) -> bool {
    broca_protocol::same_owner_string(&scope.owner.as_owner_string(), &entry.owner)
        && scope.scope_ref == entry.scope_ref
}

fn scope_matches(registration: &LateResultRegistration, entry: &LateEntry) -> bool {
    registration
        .scope
        .as_ref()
        .is_none_or(|scope| scope.scope_epoch == entry.scope_epoch && same_chat(scope, entry))
}

/// Whether an entry of this kind settles its call: `result`, `not_started` and `expired` do.
/// `progress` (user commands only) and kinds this build does not know settle nothing.
fn settles_a_call(entry: &LateEntry) -> bool {
    matches!(
        entry.kind(),
        EntryKind::Result | EntryKind::NotStarted | EntryKind::Expired
    )
}

/// How far the rebuild scanned, for the operator's log and for the measurement test.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RebuildReport {
    /// Log files looked at.
    pub files: usize,
    /// Log files decoded, including logs with no held reply yet.
    pub decoded: usize,
    /// Session-store inventory entries examined.
    pub sessions: usize,
    /// Registrations written.
    pub registered: usize,
    /// The heads of the chats that couldn't be read or registered so far; any one keeps the fence
    /// tripped.
    pub unreadable: Vec<std::path::PathBuf>,
    /// The state root's log feature floor shows no provider-held frame was ever written here,
    /// so no log was looked at.
    pub skipped_by_floor: bool,
}

impl RebuildReport {
    /// Takes over how far the scan has come that `report` tells of, and this report did before. Only
    /// the paths that are new are copied: while the storage keys still load, every one of thousands
    /// of chats counts as unread, and the scan tells of each.
    pub fn follow(&mut self, report: &Self) {
        let known = self.unreadable.len();
        self.unreadable
            .extend_from_slice(report.unreadable.get(known..).unwrap_or_default());
        self.files = report.files;
        self.decoded = report.decoded;
        self.sessions = report.sessions;
        self.registered = report.registered;
        self.skipped_by_floor = report.skipped_by_floor;
    }
}

/// The watched `keys` of `bind`'s session whose calls are settled for good: answered inline,
/// answered after a hold with their batch committed, or left behind when their run ended. A run
/// can end with a withdrawal still owed, so withdrawal recovery retires the watch of a call
/// without [`SettledWatch::never_owed`] only once it has read that none is. `None` when the store
/// can't read the session, so nothing is retired on a guess.
pub(crate) async fn settled_watches(
    runtime: &crate::store_open::StoreRuntime,
    bind: &BindIdentity,
    keys: &[String],
) -> Option<Vec<SettledWatch>> {
    let lineage = StoredLineage::read_watches(runtime, bind, keys).await?;
    if matches!(lineage, StoredLineage::Unreadable) {
        return None;
    }
    Some(
        keys.iter()
            .filter(|key| lineage.retirement_reason(key).is_some())
            .map(|key| SettledWatch {
                call_key: key.clone(),
                inline: lineage.answered_inline(key),
                never_owed: lineage.withdrawal_never_owed(key),
            })
            .collect(),
    )
}

/// A watched call that takes no result any more.
pub(crate) struct SettledWatch {
    pub call_key: String,
    /// Answered without a hold, so no late result can ever come for it: its registration is
    /// spent too. A held call keeps its registration, since its provider may still send the
    /// result, which intake settles.
    pub inline: bool,
    /// What became of the call already shows that no withdrawal can be owed for it.
    pub never_owed: bool,
}

#[cfg(test)]
mod tests;
