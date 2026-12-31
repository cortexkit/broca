//! Installing the provider-held runtime in the daemon.
//!
//! A provider that declares `late_results` may answer a tool call with a `held` marker and
//! settle it later through its `late_results` feed. The entry it settles the call with IS the
//! call's result: broca never sends a held call to its provider again. This module wires the
//! pieces that make that safe across restarts:
//!
//! - **The waiting slots** ([`HeldSlots`]): a held call's batch waits there, live or after a
//!   resume, and the run's own batch writes the delivered result at the position the
//!   synchronous reply would have taken. The batch stays the only writer.
//! - **The intake** ([`LateResultsIntake`]): one puller per provider module, pulling under
//!   broca's own principal on one unscoped route (the custodian is the carrier, contract §7),
//!   deduplicating on `(provider, custodian, call_key, event_id)`, and acking only through a
//!   cursor the provider returned, after a delivered terminal or frozen result is synced.
//! - **Boot recovery** ([`HeldRuntime::recover`]): every session with a registration is opened
//!   so its open-time recovery runs, then a puller starts for every module that still needs its
//!   feed. An intake database that is missing, unreadable or an older copy is rebuilt from the
//!   session store's chats, off the startup path. Recovery goes on after the first scan of them;
//!   a chat it couldn't read is read again until it can be, and until none is left an entry whose
//!   call no registration names is Blocked, so nothing is acked past it.
//!
//! Installing this runtime declares `tool-result/v1` and `held-reply/v1` on dispatch routes in
//! every build. Plain-call keys and registrations still require a provider's frozen
//! `late_results` declaration; role and plan-fetch routes do not negotiate held replies.
//!
//! Known edge: a provider keeps at most 1,000 unacked results per session and drops the oldest
//! first (contract §7). A held call whose entry was dropped that way (for example while broca was
//! down long enough for more than 1,000 results to pile up) never receives an entry, and broca
//! puts no bound of its own on a hold, so the run stays paused. Cancelling or stopping the run is
//! its exit; planned daemon shutdown instead preserves the provider's obligation.

use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

use broca_module::held_slots::{
    EntryMapper, HeldIntake, HeldIntakeDecision, HeldRunResumer, HeldSlots, SlotDelivery,
};
use broca_module::held_withdrawals::{HeldWithdrawals, WithdrawTransport, Withdrawal};
use broca_module::late_results_puller::{
    rebuild_store_from_sessions_with_progress, rebuild_unread_chats, FeedError, FeedReply,
    HeldDelivery, LateResultsFeed, LateResultsIntake, RebuildReport, StoredChat,
};
use broca_module::late_results_store::LateResultsStore;
use broca_protocol::BindIdentity;
use cortexkit_role_tool_provider::late_results::Cursor;

/// The intake store's file name under the state root, kept apart from `run-index.db` the way the
/// other projections are.
pub const LATE_RESULTS_DB: &str = "late-results.db";

/// How many registered sessions boot recovery opens at once.
const RECOVERY_CONCURRENCY: usize = 8;

/// How long a rebuild waits before it scans again after a failed scan, and before it first reads
/// again the chats it couldn't read. That wait doubles each time.
const REBUILD_RETRY: Duration = Duration::from_secs(30);
/// The longest wait between two reads of the chats a rebuild couldn't read.
const REBUILD_RETRY_MAX: Duration = Duration::from_secs(60 * 60);

/// One route per provider module, opened on the consumer-identity connection.
pub struct FeedRoutes {
    conn: Arc<broca_subc::SubcConnection>,
    scope_describer: Arc<dyn broca_subc::ScopeDescriber>,
    identity: BindIdentity,
    feeds: Mutex<HashMap<String, Arc<broca_subc::LateResultsFeed>>>,
}

impl FeedRoutes {
    /// `identity` names each feed route; the custodian itself comes from the connection's
    /// consumer identity, so every module's feed shares this one bind.
    pub fn new(
        conn: Arc<broca_subc::SubcConnection>,
        identity: BindIdentity,
        scope_describer: Arc<dyn broca_subc::ScopeDescriber>,
    ) -> Self {
        Self {
            conn,
            scope_describer,
            identity,
            feeds: Mutex::new(HashMap::new()),
        }
    }

    async fn feed(&self, module: &str) -> Result<Arc<broca_subc::LateResultsFeed>, FeedError> {
        if let Some(feed) = self.feeds.lock().unwrap().get(module).cloned() {
            return Ok(feed);
        }
        let feed =
            broca_subc::LateResultsFeed::open(Arc::clone(&self.conn), module, &self.identity)
                .await
                .map_err(feed_error)?;
        let feed = Arc::new(feed);
        self.feeds
            .lock()
            .unwrap()
            .insert(module.to_owned(), Arc::clone(&feed));
        Ok(feed)
    }

    /// Forget a module's route `failed` after a failure, so the next pull opens a fresh one, and
    /// close it: a refused or unreadable answer leaves the route open on the daemon. A route
    /// another caller already replaced is left to that caller.
    fn forget(&self, module: &str, failed: &Arc<broca_subc::LateResultsFeed>) {
        let removed = {
            let mut feeds = self.feeds.lock().unwrap();
            match feeds.get(module) {
                Some(cached) if Arc::ptr_eq(cached, failed) => feeds.remove(module),
                _ => None,
            }
        };
        if let Some(feed) = removed {
            tokio::spawn(async move {
                let _ = feed.close().await;
            });
        }
    }
}

#[async_trait::async_trait]
impl LateResultsFeed for FeedRoutes {
    async fn confirmed_later_epoch(
        &self,
        scope: &broca_protocol::SessionScope,
        entry_owner: &str,
    ) -> Result<Option<u64>, String> {
        broca_subc::subc_plane::confirm_late_scope(
            self.scope_describer.as_ref(),
            scope,
            entry_owner,
        )
        .await
    }

    async fn pull(
        &self,
        module: &str,
        since: Option<&Cursor>,
        limit: Option<u32>,
    ) -> Result<FeedReply, FeedError> {
        let feed = self.feed(module).await?;
        match feed.pull(since, limit).await {
            Ok(reply) => Ok(FeedReply {
                entries: reply.entries,
                cursor: reply.cursor,
                more: reply.more,
            }),
            Err(error) => {
                if !error.is_cursor_incarnation_changed() {
                    self.forget(module, &feed);
                }
                Err(feed_error(error))
            }
        }
    }

    async fn ack(&self, module: &str, through: &Cursor) -> Result<(), FeedError> {
        let feed = self.feed(module).await?;
        feed.ack(through).await.map_err(|error| {
            self.forget(module, &feed);
            feed_error(error)
        })
    }
}

#[async_trait::async_trait]
impl WithdrawTransport for FeedRoutes {
    async fn withdraw(
        &self,
        call: &broca_core::tool_plane::LateResultRegistration,
        session_identity: bool,
    ) -> Withdrawal {
        broca_subc::late_results::withdraw_held_call(
            &self.conn,
            self.scope_describer.as_ref(),
            call,
            session_identity,
        )
        .await
    }

    async fn withdraw_with_reason(
        &self,
        call: &broca_core::tool_plane::LateResultRegistration,
        session_identity: bool,
        reason: Option<&str>,
    ) -> Withdrawal {
        broca_subc::late_results::withdraw_held_call_with_reason(
            &self.conn,
            self.scope_describer.as_ref(),
            call,
            session_identity,
            reason,
        )
        .await
    }
}

#[async_trait::async_trait]
impl broca_module::held_slots::HeldReleaseTransport for FeedRoutes {
    async fn release(
        &self,
        release: &broca_core::tool_plane::HeldRelease,
        guard: &broca_core::tool_plane::HeldReleaseGuard,
    ) -> broca_core::tool_plane::HeldReleaseDelivery {
        broca_subc::subc_plane::release_held_call(
            &self.conn,
            self.scope_describer.as_ref(),
            release,
            guard,
        )
        .await
    }
}

#[async_trait::async_trait]
impl broca_module::stop_all::SessionStopper for FeedRoutes {
    async fn stop_session(
        &self,
        session: &BindIdentity,
        scope: Option<&broca_protocol::SessionScope>,
        target: &broca_module::stop_all::StopTarget,
        request_id: &str,
        deadline: tokio::time::Instant,
    ) -> broca_module::stop_all::ModuleStop {
        use broca_module::stop_all::ModuleStop;
        use broca_subc::stop_session::{stop_session, StopSessionAnswer};
        let answer = stop_session(
            &self.conn,
            self.scope_describer.as_ref(),
            &target.module,
            session,
            scope,
            target.session_identity,
            request_id,
            deadline,
        );
        match answer.await {
            StopSessionAnswer::Answered { items, more } => ModuleStop::Answered { items, more },
            StopSessionAnswer::NoAnswer => ModuleStop::NoAnswer,
            StopSessionAnswer::NotDeclared => ModuleStop::NotDeclared,
            StopSessionAnswer::Unreachable => ModuleStop::Unreachable,
        }
    }
}

/// Each session the registrations name, once, in the order they first name it. A session with
/// many registered calls appears once per call, so the dedup is a set lookup per call.
fn distinct_sessions(binds: impl IntoIterator<Item = BindIdentity>) -> Vec<BindIdentity> {
    let mut seen = HashSet::new();
    binds
        .into_iter()
        .filter(|bind| seen.insert(bind.clone()))
        .collect()
}

fn feed_error(error: broca_subc::LateResultsError) -> FeedError {
    if error.is_cursor_incarnation_changed() {
        return FeedError::CursorIncarnationChanged;
    }
    if error.is_permanent() {
        // An unreadable answer will not improve by waiting: the puller backs off for good and
        // an ack-only feed is dropped, instead of retrying forever.
        return FeedError::Abandoned(error.to_string());
    }
    FeedError::Retryable(error.to_string())
}

/// The installed runtime: the slots the tool plane and the run wait in, the intake that pulls,
/// and the store both read.
pub struct HeldRuntime {
    pub slots: Arc<HeldSlots>,
    pub intake: Arc<LateResultsIntake>,
    pub store: Arc<LateResultsStore>,
    /// The state root whose session storage a rebuild scans.
    state_root: PathBuf,
    /// The store was missing, unreadable or an older copy when this process opened it.
    needs_rebuild: bool,
    withdrawals: Arc<HeldWithdrawals>,
    progress: Arc<Mutex<RebuildReport>>,
}

static HEALTH: std::sync::OnceLock<Mutex<std::sync::Weak<HeldRuntime>>> =
    std::sync::OnceLock::new();

/// Health never probes a file: boot and the rebuild worker publish the fence and progress.
pub fn health_gauges() -> serde_json::Value {
    let runtime = HEALTH
        .get()
        .and_then(|health| health.lock().ok()?.upgrade());
    runtime.map_or_else(
        || {
            // Same members as `HeldWithdrawals::health`, so a reader sees one shape whether or
            // not the held runtime has registered yet.
            health_snapshot(
                false,
                &RebuildReport::default(),
                serde_json::json!({
                    "failed": 0,
                    "pending": 0,
                    "scope_gone": 0,
                    "sweep_running": false,
                    "rows_remaining": 0,
                }),
                0,
                Vec::new(),
            )
        },
        |runtime| {
            let progress = runtime.progress.lock().expect("rebuild progress");
            health_snapshot(
                runtime.intake.is_rebuilding(),
                &progress,
                runtime.withdrawals.health(),
                runtime.intake.overdue_pins(),
                runtime.intake.stuck_deliveries(),
            )
        },
    )
}

fn health_snapshot(
    rebuilding: bool,
    progress: &RebuildReport,
    withdrawals: serde_json::Value,
    overdue_pins: usize,
    stuck_deliveries: Vec<serde_json::Value>,
) -> serde_json::Value {
    serde_json::json!({
        "rebuild_required": rebuilding,
        "fence": if rebuilding { Some(broca_module::late_results_store::REBUILD_REQUIRED_MARKER) } else { None },
        "scanned": progress.files, "decoded": progress.decoded,
        "registered": progress.registered, "unreadable": progress.unreadable.len(),
        "withdrawals": withdrawals,
        "overdue_pins": overdue_pins,
        "late_results_delivery_stuck": stuck_deliveries,
    })
}

/// Deletion's withdrawal step, which first closes the releases of the calls being withdrawn.
struct ReleasesThenWithdrawals {
    slots: Arc<HeldSlots>,
    withdrawals: Arc<HeldWithdrawals>,
}

#[async_trait::async_trait]
impl broca_module::retention::WithdrawBeforeDelete for ReleasesThenWithdrawals {
    async fn withdraw_before_delete(&self, calls: Vec<broca_module::retention::HeldAtDeletion>) {
        for call in &calls {
            self.slots.close_call_release(&call.module, &call.call_key);
        }
        broca_module::retention::WithdrawBeforeDelete::withdraw_before_delete(
            &*self.withdrawals,
            calls,
        )
        .await;
    }
}

impl HeldRuntime {
    pub fn install_held_release(&self, routes: Arc<FeedRoutes>) {
        use broca_module::held_slots::HeldReleases;

        let Some(carrier) = routes.conn.consumer_module_id().map(str::to_owned) else {
            tracing::warn!(target: "late_results", "held releases require a consumer identity; no release service was installed");
            return;
        };
        let weak = Arc::downgrade(&self.intake);
        self.slots
            .with_releases(HeldReleases::new(carrier, routes, move |module| {
                if let Some(intake) = weak.upgrade() {
                    intake.wake_puller(module);
                }
            }));
    }

    /// Open (or recreate) the store under `state_root` and wire the intake to the provider
    /// feeds on `conn`, delivering through `resumer`.
    pub fn build(
        state_root: &Path,
        consumer_module: impl Into<String>,
        feed: Arc<dyn LateResultsFeed>,
        withdraw: Arc<dyn WithdrawTransport>,
        resumer: Arc<dyn HeldRunResumer>,
    ) -> Result<Arc<Self>, String> {
        let path = state_root.join(LATE_RESULTS_DB);
        let (store, needs_rebuild) = open_or_recreate(&path)?;
        let store = Arc::new(store);
        let slots = HeldSlots::new();
        let withdrawals = HeldWithdrawals::new(store.clone(), withdraw);
        slots.with_withdrawals(withdrawals.clone());
        let mapper: Arc<EntryMapper> = Arc::new(broca_subc::late_entry_tool_result);
        let delivery: Arc<dyn HeldDelivery> =
            Arc::new(SlotDelivery::new(Arc::clone(&slots), resumer, mapper));
        let intake = LateResultsIntake::new(Arc::clone(&store), consumer_module, delivery, feed);
        // Until the rebuild ends, a missing registration proves nothing.
        intake.set_rebuilding(needs_rebuild);
        // A call that is held in a live batch joins its module's puller as soon as its held
        // record is synced.
        let weak = Arc::downgrade(&intake);
        slots.on_hold(move |module| {
            if let Some(intake) = weak.upgrade() {
                let module = module.to_owned();
                tokio::spawn(async move {
                    if let Err(error) = intake.ensure_puller(&module).await {
                        tracing::warn!(
                            target: "late_results",
                            module,
                            error = %error,
                            "late-results puller did not start",
                        )
                    }
                });
            }
        });
        Ok(Arc::new(Self {
            slots,
            intake,
            store,
            state_root: state_root.to_path_buf(),
            needs_rebuild,
            withdrawals,
            progress: Arc::new(Mutex::new(RebuildReport::default())),
        }))
    }

    pub fn publish_for_health(self: &Arc<Self>) {
        *HEALTH
            .get_or_init(Mutex::default)
            .lock()
            .expect("held runtime health") = Arc::downgrade(self);
    }

    /// What withdraws a session's held calls before retention or an operator deletes it. It
    /// first closes any release of those calls, so none can detach a call of a deleted session.
    pub fn withdraw_before_delete(&self) -> Arc<dyn broca_module::retention::WithdrawBeforeDelete> {
        Arc::new(ReleasesThenWithdrawals {
            slots: Arc::clone(&self.slots),
            withdrawals: self.withdrawals.clone(),
        })
    }

    pub fn bind_stopping_signal(&self, stopping: tokio_util::sync::CancellationToken) {
        self.withdrawals.bind_stopping_signal(stopping.clone());
        // Nothing may detach a held call while broca shuts down: the call stays held for the
        // next process, which may ask once more.
        let slots = Arc::clone(&self.slots);
        tokio::spawn(async move {
            stopping.cancelled().await;
            slots.stop_releases();
        });
    }

    /// Boot recovery, run off the startup path: read the calls that a lost intake store lacks from
    /// the chats, open every registered session so its open-time recovery runs, then start a puller
    /// for every module whose feed is still needed. Chats that can't be read don't hold this up:
    /// they are read again beside it.
    pub async fn recover(self: Arc<Self>, registry: Arc<broca_module::registry::LineageRegistry>) {
        self.install_store_runtime(&registry);
        let stopping = registry.stopping_signal();
        self.bind_stopping_signal(stopping.clone());
        if stopping.is_cancelled() {
            return;
        }
        let mut unread = None;
        if self.needs_rebuild {
            let Some(chats) = self.read_all_chats(&registry, &stopping).await else {
                return;
            };
            if !self.end_rebuild(&chats) {
                unread = Some(chats);
            }
        }
        tokio::join!(
            Box::pin(self.recover_registered(&registry, &stopping)),
            async {
                if let Some(chats) = unread {
                    Box::pin(self.read_unread_chats(&registry, &stopping, chats)).await;
                }
            }
        );
    }

    /// Has the intake and the withdrawals read session-store sessions, once that store is open.
    fn install_store_runtime(
        &self,
        registry: &broca_module::registry::LineageRegistry,
    ) -> Option<Arc<broca_module::store_open::StoreRuntime>> {
        let runtime = registry.store_runtime()?;
        // Withdrawals of cancelled held calls read session-store sessions the same way intake
        // classifies their late results.
        self.withdrawals.with_store_runtime(runtime.clone());
        self.intake.set_session_store(runtime.clone());
        Some(runtime)
    }

    /// The first scan of a rebuild. It is made again until it could list every chat, and answers
    /// those it couldn't read. `None` when the process stops first.
    async fn read_all_chats(
        &self,
        registry: &broca_module::registry::LineageRegistry,
        stopping: &tokio_util::sync::CancellationToken,
    ) -> Option<Vec<StoredChat>> {
        loop {
            let started = std::time::Instant::now();
            let runtime = self.install_store_runtime(registry);
            let mut report = RebuildReport::default();
            *self.progress.lock().expect("rebuild progress") = report.clone();
            let scan = rebuild_store_from_sessions_with_progress(
                &self.store,
                &self.state_root,
                runtime.as_deref(),
                &mut report,
                |report| {
                    let mut progress = self.progress.lock().expect("rebuild progress");
                    progress.follow(report);
                },
            );
            let scanned = tokio::select! {
                biased;
                _ = stopping.cancelled() => return None,
                scanned = scan => scanned,
            };
            match scanned {
                Ok(unread) => {
                    tracing::info!(
                        target: "late_results",
                        files = report.files,
                        decoded = report.decoded,
                        sessions = report.sessions,
                        registered = report.registered,
                        unreadable = unread.len(),
                        skipped_by_floor = report.skipped_by_floor,
                        elapsed_ms = started.elapsed().as_millis() as u64,
                        "late-results intake rebuilt from session storage"
                    );
                    return Some(unread);
                }
                Err(error) => tracing::warn!(
                    target: "late_results",
                    error = %error,
                    "late-results rebuild failed; entries of unknown calls stay blocked",
                ),
            }
            tokio::select! {
                biased;
                _ = stopping.cancelled() => return None,
                _ = tokio::time::sleep(REBUILD_RETRY) => {}
            }
        }
    }

    /// Tells the intake which chats are left to read, and ends the rebuild when none is. Answers
    /// whether it is over: the state root says so too then, so the next start doesn't begin it
    /// again.
    fn end_rebuild(&self, unread: &[StoredChat]) -> bool {
        self.intake.set_unread(unread);
        if !unread.is_empty() {
            tracing::warn!(
                target: "late_results",
                unreadable = unread.len(),
                "late-results rebuild couldn't read some chats; entries of unknown calls stay blocked until it can"
            );
            return false;
        }
        if let Err(error) = self.store.finish_rebuild() {
            tracing::warn!(
                target: "late_results",
                error = %error,
                "the end of the late-results rebuild could not be recorded; entries of unknown calls stay blocked",
            );
            return false;
        }
        self.intake.set_rebuilding(false);
        true
    }

    /// Reads the chats `unread` again, at growing intervals, until none is left. What a chat still
    /// waits for is recovered as soon as it could be read.
    async fn read_unread_chats(
        &self,
        registry: &broca_module::registry::LineageRegistry,
        stopping: &tokio_util::sync::CancellationToken,
        mut unread: Vec<StoredChat>,
    ) {
        let mut wait = REBUILD_RETRY;
        loop {
            tokio::select! {
                biased;
                _ = stopping.cancelled() => return,
                _ = tokio::time::sleep(wait) => {}
            }
            wait = (wait * 2).min(REBUILD_RETRY_MAX);
            let runtime = self.install_store_runtime(registry);
            let mut report = self.progress.lock().expect("rebuild progress").clone();
            let read = rebuild_unread_chats(
                &self.store,
                &self.state_root,
                runtime.as_deref(),
                &mut unread,
                &mut report,
            );
            let calls = tokio::select! {
                biased;
                _ = stopping.cancelled() => return,
                calls = read => calls,
            };
            *self.progress.lock().expect("rebuild progress") = report;
            let ended = self.end_rebuild(&unread);
            if !calls.is_empty() {
                let modules: std::collections::BTreeSet<_> =
                    calls.iter().map(|call| call.module.clone()).collect();
                let sessions = distinct_sessions(calls.into_iter().map(|call| call.bind));
                if !self.open_sessions(registry, sessions, stopping).await {
                    return;
                }
                self.recover_feeds(modules.into_iter().collect(), stopping.clone())
                    .await;
            }
            if ended {
                tracing::info!(
                    target: "late_results",
                    "late-results rebuild read the last of the chats"
                );
                return;
            }
        }
    }

    /// Opens the registered sessions, starts the pullers they need, and then retires the
    /// registrations that are settled, page by page, until the process stops.
    async fn recover_registered(
        &self,
        registry: &broca_module::registry::LineageRegistry,
        stopping: &tokio_util::sync::CancellationToken,
    ) {
        let (calls, modules) = match self.store.recovery_snapshot() {
            Ok(snapshot) => snapshot,
            Err(error) => {
                tracing::warn!(
                    target: "late_results",
                    error = %error,
                    "late-results recovery could not read registrations/feeds",
                );
                return;
            }
        };
        let sessions = distinct_sessions(calls.into_iter().map(|call| call.bind));
        if !self.open_sessions(registry, sessions, stopping).await {
            return;
        }
        self.recover_feeds(modules.into_iter().collect(), stopping.clone())
            .await;
        // Old inline registrations may belong to a provider with no held calls and no puller.
        // Sweep a bounded page off the recovery path, rather than scanning every session log
        // at boot.
        loop {
            tokio::select! {
                biased;
                _ = stopping.cancelled() => return,
                _ = tokio::time::sleep(broca_module::late_results_puller::PULL_INTERVAL) => {}
            }
            self.intake.read_after_ended_calls();
            match self.intake.sweep_registrations().await {
                Ok(settled) if settled > 0 => {
                    tracing::info!(target: "late_results", settled, "retired settled late-results registrations")
                }
                Ok(_) => {}
                Err(error) => {
                    tracing::warn!(
                        target: "late_results",
                        error = %error,
                        "late-results registration sweep failed",
                    )
                }
            }
        }
    }

    /// Opens `sessions` so that their open-time recovery runs. `false` when the process stops
    /// first.
    async fn open_sessions(
        &self,
        registry: &broca_module::registry::LineageRegistry,
        sessions: Vec<BindIdentity>,
        stopping: &tokio_util::sync::CancellationToken,
    ) -> bool {
        let (opened, failed) = tokio::select! {
            biased;
            _ = stopping.cancelled() => return false,
            opened = registry.open_registered_sessions(sessions, RECOVERY_CONCURRENCY) => opened,
        };
        // This recovery runs before the deployment key has loaded (it takes a few seconds after a
        // start), so an encrypted session is refused `key_unavailable` here. That refusal is
        // expected and not a loss: the session store's slot (`StoreSlot`) records every session
        // it refuses that way, and the key loader opens them all once the key loads. Only the
        // other failures are warnings.
        let (after_key, failed): (Vec<_>, Vec<_>) = failed
            .into_iter()
            .partition(|(_, error)| broca_module::store_open::is_key_unavailable(error));
        for (session, error) in &failed {
            tracing::warn!(
                target: "late_results",
                session = %session.session,
                error = %error,
                "late-results recovery could not open a registered session",
            )
        }
        if opened > 0 || !failed.is_empty() || !after_key.is_empty() {
            tracing::info!(
                target: "late_results",
                opened,
                failed = failed.len(),
                after_key = after_key.len(),
                "late-results recovery opened registered sessions; the encrypted ones open once the deployment key loads"
            );
        }
        true
    }

    async fn recover_feeds(
        &self,
        modules: Vec<String>,
        stopping: tokio_util::sync::CancellationToken,
    ) {
        for module in modules {
            if stopping.is_cancelled() {
                return;
            }
            if let Err(error) = self.intake.ensure_puller(&module).await {
                tracing::warn!(
                    target: "late_results",
                    module,
                    error = %error,
                    "late-results puller did not start",
                )
            }
        }
        // Withdrawal retries and old watching rows must never stand between a paused worker
        // and its late result. The shared stop signal cancels this independent recovery task.
        let withdrawals = self.withdrawals.clone();
        tokio::spawn(async move {
            // A sweep that runs already doesn't see the calls registered since it began.
            while withdrawals.health()["sweep_running"] == true {
                tokio::select! {
                    biased;
                    _ = stopping.cancelled() => return,
                    _ = tokio::time::sleep(broca_module::late_results_puller::PULL_INTERVAL) => {}
                }
            }
            if let Err(error) = withdrawals.recover().await {
                tracing::warn!(
                    target: "late_results",
                    error = %error,
                    "provider-held withdrawal recovery failed",
                )
            }
        });
    }
}

/// Open the store at `path`. A missing file, or one SQLite cannot open, is replaced by a fresh
/// store that must be rebuilt from the session logs: the second value says so. It says so for an
/// older copy of the store too, which opening it fences. An unreadable file is kept beside the
/// fresh one for inspection rather than deleted.
fn open_or_recreate(path: &Path) -> Result<(LateResultsStore, bool), String> {
    open_or_recreate_with_probe(path, |marker| marker.try_exists())
}

fn open_or_recreate_with_probe(
    path: &Path,
    probe: impl FnOnce(&Path) -> std::io::Result<bool>,
) -> Result<(LateResultsStore, bool), String> {
    use crate::start_databases::{database_damaged_read_only, set_aside, speaks_of_damage};
    let existed = path.is_file();
    // The writer removes stale SQLite side files before opening the database. Keep them with
    // the damaged file instead when the read-only open already proves damage.
    if database_damaged_read_only(path, false) {
        if !set_aside(path) {
            return Err("could not set aside the damaged late-results database".into());
        }
        return Ok((LateResultsStore::open(path)?, true));
    }
    match LateResultsStore::open(path) {
        Ok(store) if existed => Ok((store, rebuild_fence(path, probe))),
        Ok(store) => Ok((store, true)),
        Err(error) if speaks_of_damage(&error) && database_damaged_read_only(path, true) => {
            if !set_aside(path) {
                return Err(error);
            }
            Ok((LateResultsStore::open(path)?, true))
        }
        Err(error) => {
            let aside = path.with_extension(format!(
                "db.unreadable-{}",
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|elapsed| elapsed.as_millis())
                    .unwrap_or(0)
            ));
            tracing::warn!(
                target: "late_results",
                error = %error,
                path = %aside.display(),
                "late-results store unreadable; moving it aside and rebuilding",
            );
            std::fs::rename(path, &aside).map_err(|error| error.to_string())?;
            Ok((LateResultsStore::open(path)?, true))
        }
    }
}

fn rebuild_fence(path: &Path, probe: impl FnOnce(&Path) -> std::io::Result<bool>) -> bool {
    path.parent().is_none_or(|root| {
        probe(&root.join(broca_module::late_results_store::REBUILD_REQUIRED_MARKER)).unwrap_or(true)
    })
}

/// The resumer the daemon delivers through: the registry, which opens the session's actor. The
/// registry is built after the tool plane that needs the held runtime, so it is bound once it
/// exists; a delivery before then fails and is retried on a later pull.
#[derive(Default)]
pub struct LateBoundResumer(std::sync::OnceLock<Arc<broca_module::registry::LineageRegistry>>);

impl LateBoundResumer {
    pub fn bind(&self, registry: Arc<broca_module::registry::LineageRegistry>) {
        let _ = self.0.set(registry);
    }
}

#[async_trait::async_trait]
impl HeldRunResumer for LateBoundResumer {
    async fn resume_for_late_result(&self, session: &BindIdentity) -> Result<(), String> {
        match self.0.get() {
            Some(registry) => registry.resume_held_run(session).await,
            None => Err("the session registry is not running yet".into()),
        }
    }

    async fn accept_late_result(&self, entry: HeldIntake) -> Result<HeldIntakeDecision, String> {
        let registry = self
            .0
            .get()
            .ok_or("the session registry is not running yet")?;
        registry.accept_late_result(entry).await
    }

    async fn settle_late_result(
        &self,
        session: &BindIdentity,
        call_key: &str,
        result: broca_core::UncutResult,
    ) -> Result<broca_module::held_slots::LateSettlement, String> {
        let registry = self
            .0
            .get()
            .ok_or("the session registry is not running yet")?;
        HeldRunResumer::settle_late_result(&**registry, session, call_key, result).await
    }

    /// Sent as the provider's own notice would be, inside broca: it rides the next tool result
    /// while a call is open, else it arrives as a steer marked `notice`. On an idle session it
    /// starts a run when the plan lets the provider start runs, and otherwise waits for the
    /// session's next run. One send id per call, so a redelivered entry is the same send.
    async fn deliver_late_notice(
        &self,
        session: &BindIdentity,
        notice: broca_module::held_slots::LateNotice,
    ) -> Result<broca_module::late_results_puller::NoticeOutcome, String> {
        use broca_module::late_results_puller::NoticeOutcome;
        use broca_module::{ServeError, ServeHandler};
        let Some(registry) = self.0.get() else {
            return Err("the session registry is not running yet".into());
        };
        let send_id = broca_module::late_results_puller::notice_send_id(&notice.call_key);
        let run_id = {
            let seed = format!("{}\u{1f}{send_id}", broca_core::session_addr(session));
            broca_protocol::RunId(format!(
                "run-notice-{}",
                broca_provider::hash::base62(broca_provider::hash::fnv1a128(&seed))
            ))
        };
        let (mut refused, mut unexplained) = (None, None);
        for modes in [
            &["tool_result", "steer", "idle_start"][..],
            &["tool_result", "steer"],
        ] {
            let send = late_notice_send(session, &run_id, &send_id, &notice, modes)?;
            match registry.send(send).await {
                Ok(_) => return Ok(NoticeOutcome::Delivered),
                Err(error) if notice_retryable(&error) => return Err(error.to_string()),
                // This may be temporary, as when the session couldn't be opened just now. The
                // other list of modes may still store the notice.
                Err(error @ ServeError::Open(_, None)) => unexplained = Some(error.to_string()),
                Err(error) => refused = Some(error.to_string()),
            }
        }
        // The provider gives its result once, and a notice refused for good is never tried again.
        // So after a failure that may be temporary the result stays in the feed for a later try.
        if let Some(error) = unexplained {
            return Err(error);
        }
        Ok(NoticeOutcome::Refused(
            refused.unwrap_or_else(|| "refused".into()),
        ))
    }
}

/// Builds the send that delivers a handed-back call's late result as a notice, tried with the
/// delivery `modes`. Its sender is the call's provider (`notice.carrier`), over the internal
/// scope. It names no model or other run setting, so the session supplies every one
/// (`InheritedParam::ALL`).
fn late_notice_send(
    session: &BindIdentity,
    run_id: &broca_protocol::RunId,
    send_id: &str,
    notice: &broca_module::held_slots::LateNotice,
    modes: &[&str],
) -> Result<broca_module::serve::SendRequest, String> {
    let mut params: broca_wire::SendParams = serde_json::from_value(serde_json::json!({
        "prompt": notice.text,
        "send_id": send_id,
        "delivery": modes,
    }))
    .map_err(|error| format!("the notice's send doesn't decode: {error}"))?;
    // An empty placeholder, as the serve adapter fills an omitted model: the session's frozen
    // model replaces it before the send is queued or admitted (`InheritedParam::Model`).
    params.model = Some(crate::wire::ModelParams {
        provider: String::new(),
        model: String::new(),
        variant: None,
    });
    let mut send =
        crate::wire::SendParamsExt::into_send_request(params, session.clone(), run_id.clone())
            .map_err(|error| format!("the notice's send is malformed: {error}"))?;
    send.request.inherit_frozen = broca_protocol::request::InheritedParam::ALL
        .iter()
        .map(|(param, _)| *param)
        .collect();
    send.request.message_marks = [("notice".to_owned(), serde_json::json!(true))]
        .into_iter()
        .collect();
    send.request.principal = Some(broca_protocol::BindPrincipal::Reserved {
        module_id: notice.carrier.clone(),
    });
    send.request.scope = broca_protocol::SendScope::Internal;
    Ok(send)
}

/// Whether a refused notice may be sent again unchanged later: the session or broca was busy,
/// not the send wrong.
fn notice_retryable(error: &broca_module::ServeError) -> bool {
    use broca_module::ServeError;
    matches!(
        error,
        ServeError::Transient(_)
            | ServeError::CatalogWithdrawn(_)
            | ServeError::Open(_, Some(broca_protocol::ErrorClass::Transient))
            | ServeError::ModuleStopping(_)
            | ServeError::SessionHeld(_)
            | ServeError::SessionMoving { .. }
            | ServeError::HarnessFrozen
            | ServeError::CredentialsUnavailable
    )
}

#[cfg(test)]
mod rebuild_tests;
#[cfg(test)]
#[path = "held_runtime_tests.rs"]
mod recovery_tests;

#[cfg(test)]
mod tests {
    use super::*;

    /// The notice send for a late result builds for both delivery lists broca tries. It names no
    /// model: the model and every other run setting come from the session. Its sender is the
    /// call's provider, over the internal scope.
    #[test]
    fn a_late_notice_send_builds_and_takes_every_parameter_from_the_session() {
        let session = BindIdentity::new("/p", "h", "s");
        let notice = broca_module::held_slots::LateNotice {
            carrier: "tools".into(),
            call_key: "lineage:1".into(),
            text: "the call finished".into(),
        };
        for modes in [
            &["tool_result", "steer", "idle_start"][..],
            &["tool_result", "steer"],
        ] {
            let send = late_notice_send(
                &session,
                &broca_protocol::RunId("run-notice-1".into()),
                "notice-1",
                &notice,
                modes,
            )
            .unwrap();
            assert_eq!(send.request.model, broca_protocol::ModelHandle::new("", ""));
            assert!(send
                .request
                .inherit_frozen
                .contains(&broca_protocol::request::InheritedParam::Model));
            assert_eq!(
                send.request.inherit_frozen.len(),
                broca_protocol::request::InheritedParam::ALL.len()
            );
            assert_eq!(
                send.request.message_marks["notice"],
                serde_json::json!(true)
            );
            assert_eq!(
                send.request.principal,
                Some(broca_protocol::BindPrincipal::Reserved {
                    module_id: "tools".into()
                })
            );
            assert_eq!(send.request.scope, broca_protocol::SendScope::Internal);
        }
    }

    /// A notice refused for good retires its call, so its result would be lost. A chat frozen for
    /// a move refuses only for as long as the freeze lasts.
    #[test]
    fn a_notice_refused_by_a_freeze_is_sent_again() {
        assert!(notice_retryable(&broca_module::ServeError::HarnessFrozen));
        assert!(!notice_retryable(&broca_module::ServeError::UnknownSession));
    }

    /// A model list that can't be used now can be used later, whatever the reason was.
    #[test]
    fn a_notice_refused_for_its_model_list_is_sent_again() {
        for cause in [
            None,
            Some("trust_record_unreadable"),
            Some("model_list_refresh_failed"),
        ] {
            let refusal = broca_core::run::CatalogWithdrawn {
                cause: cause.map(str::to_owned),
            };
            let error = broca_module::ServeError::CatalogWithdrawn(refusal);
            assert!(notice_retryable(&error), "{error}");
        }
    }

    #[test]
    fn review_regression_activation_docs_do_not_promise_exactly_once_withdrawal_packets() {
        let contract = include_str!("../../../docs/module-surface.md");
        assert!(
            !contract.contains("because a held call cannot be\ncancelled or stopped yet"),
            "withdrawal support is no longer the reason release negotiation is disabled"
        );
        assert!(contract.contains("at-most-once dispatch"));
        assert!(contract.contains("already-durably-cancelled"));
    }

    #[test]
    fn health_names_the_fence_and_reports_scan_progress() {
        let report = RebuildReport {
            files: 7,
            decoded: 5,
            sessions: 0,
            registered: 3,
            unreadable: vec![PathBuf::from("unreadable.wal")],
            skipped_by_floor: false,
        };
        let health = health_snapshot(
            true,
            &report,
            serde_json::json!({"failed": 1, "pending": 0}),
            2,
            vec![serde_json::json!({"attempts":3})],
        );
        assert_eq!(health["fence"], "late-results-rebuild-required");
        assert_eq!(health["rebuild_required"], true);
        assert_eq!(health["scanned"], 7);
        assert_eq!(health["decoded"], 5);
        assert_eq!(health["registered"], 3);
        assert_eq!(health["unreadable"], 1);
        assert_eq!(health["withdrawals"]["failed"], 1);
        assert_eq!(health["overdue_pins"], 2);
        assert_eq!(health["late_results_delivery_stuck"][0]["attempts"], 3);
        assert_eq!(
            health_snapshot(false, &report, serde_json::Value::Null, 0, Vec::new())["fence"],
            serde_json::Value::Null
        );
    }

    #[test]
    fn rebuild_fence_survives_an_existing_database_restart() {
        let root = broca_test_support::scratch_root().join("held-runtime-fence-restart");
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let path = root.as_path().join(LATE_RESULTS_DB);
        drop(LateResultsStore::open(&path).unwrap());
        std::fs::write(
            root.as_path()
                .join(broca_module::late_results_store::REBUILD_REQUIRED_MARKER),
            b"",
        )
        .unwrap();
        let (_, needs_rebuild) = open_or_recreate(&path).unwrap();
        assert!(
            needs_rebuild,
            "a committed database is not proof the full scan was published"
        );
    }

    /// An undone update puts back the store as it was days ago, while the chats keep the calls that
    /// began since. A call missing from the copy must be looked for in the chats before anything is
    /// acknowledged as nobody's.
    #[test]
    fn an_older_copy_put_back_is_rebuilt_from_the_chats() {
        use broca_core::tool_plane::LateResultRegistration;
        let root = broca_test_support::scratch_root().join("held-runtime-older-copy");
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let path = root.as_path().join(LATE_RESULTS_DB);
        let copy = root.as_path().join("undo-copy");
        let register = |store: &LateResultsStore, key: &str| {
            let call = LateResultRegistration {
                lineage: "lineage".into(),
                call_key: key.into(),
                module: "provider".into(),
                bind: BindIdentity::new("/project", "broca", "session"),
                scope: None,
                routed: false,
            };
            store.register_calls(&[call]).unwrap();
        };
        // The first copy is from before the store had a number, the second from a start that
        // registered a call.
        for (start, before, since) in [(1, None, "lineage:1"), (2, Some("lineage:2"), "lineage:3")]
        {
            let (store, needs_rebuild) = open_or_recreate(&path).unwrap();
            assert_eq!(needs_rebuild, start == 1, "only the first start creates it");
            if let Some(key) = before {
                register(&store, key);
            }
            drop(store);
            std::fs::copy(&path, &copy).unwrap();
            let (store, needs_rebuild) = open_or_recreate(&path).unwrap();
            assert!(!needs_rebuild, "the newest store is whole");
            register(&store, since);
            drop(store);

            std::fs::copy(&copy, &path).unwrap();
            let (store, needs_rebuild) = open_or_recreate(&path).unwrap();
            assert!(needs_rebuild, "the copy lacks a call");
            drop(store);
            let (store, needs_rebuild) = open_or_recreate(&path).unwrap();
            assert!(
                needs_rebuild,
                "a restart before the scan ends starts it again"
            );
            store.finish_rebuild().unwrap();
            drop(store);
            let (_, needs_rebuild) = open_or_recreate(&path).unwrap();
            assert!(!needs_rebuild, "one scan is enough");
        }
    }

    #[test]
    fn unheld_existing_root_only_probes_the_fence_once_and_does_not_rebuild() {
        let root = broca_test_support::scratch_root().join("held-runtime-unheld-boot");
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let path = root.as_path().join(LATE_RESULTS_DB);
        drop(LateResultsStore::open(&path).unwrap());
        let before = std::fs::read(&path).unwrap();
        let probes = std::cell::Cell::new(0);
        let (_, needs_rebuild) = open_or_recreate_with_probe(&path, |marker| {
            probes.set(probes.get() + 1);
            assert_eq!(
                marker,
                root.as_path()
                    .join(broca_module::late_results_store::REBUILD_REQUIRED_MARKER)
            );
            marker.try_exists()
        })
        .unwrap();
        assert_eq!(probes.get(), 1);
        assert!(
            !needs_rebuild,
            "boot must not scan any session log for an existing unheld root"
        );
        assert_eq!(
            std::fs::read(&path).unwrap(),
            before,
            "boot adds no database writes"
        );
        assert!(!root
            .as_path()
            .join(broca_module::late_results_store::REBUILD_REQUIRED_MARKER)
            .exists());
        assert!(!root.as_path().join("late-results-registered").exists());
    }

    #[test]
    fn rebuild_fence_probe_error_is_not_absence() {
        assert!(rebuild_fence(Path::new("root/late-results.db"), |_| Err(
            std::io::Error::from(std::io::ErrorKind::PermissionDenied)
        )));
    }
}
