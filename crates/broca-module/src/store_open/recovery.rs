//! Boot discovery for the session store uses heads and operational folds, never the run index.

use super::*;
use broca_records::floor::PREPAID_REFUSAL_FEATURE;
use broca_session_loop::inert::{dispatch, guarded_or_missing, guarded_send, held_run, MarkedRun};
use broca_session_store::{fold::operations::Operations, session::StoredLedger};
use broca_session_store::{idindex::IdKind, record::Record};
use std::collections::HashMap;
use std::time::Instant;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinSet;
use tracing::Instrument as _;

use crate::session_cmd::RestartRecovery;
use crate::startup_memory::{Pass, PassMemory};

mod startup_shapes;
pub(super) use startup_shapes::StartupShapes;
#[cfg(test)]
mod registration_tests;

/// How many sessions the sweep has open at once whose work isn't going on yet. A turn that goes on
/// first waits for its sign-in and its account, up to minutes when the vault or routing is slow, so
/// this is apart from the few places for reading sessions from disk: the sweep goes on finding
/// other sessions meanwhile.
pub(crate) const MAX_OPENS: usize = 8;

/// The rebuildable candidate sets live inside the class roots already covered by backup.
pub fn prepare_directories(state_root: &Path) -> std::io::Result<()> {
    for class in StorageClass::ALL {
        super::recovery_index::prepare(&class.store_root(state_root))?;
    }
    Ok(())
}

/// Register an administrative install before publishing its head. The caller must prevent
/// an actor from writing the session until installation finishes, so it cannot retire this
/// registration before the installed state is durable. A finished session is a harmless extra member.
pub fn register_candidate(root: &Path, addr: &SessionAddr) -> std::io::Result<()> {
    super::recovery_index::prepare(root)?;
    super::recovery_index::insert(root, addr)
}

/// An item that this build holds stays discoverable for a later one that goes on with it, even if
/// opening it would do nothing now. An item of the same kind that this build runs itself follows
/// the ordinary rules, or every start would look at its chat again.
fn must_stay_registered(operations: &Operations) -> bool {
    operations.queue.iter().any(guarded_send) || operations.run.as_ref().is_some_and(held_run)
}

/// The actor also keeps sessions that owe boot work or may need their cache warming timer back.
/// The sweep can retire the latter once the cache is gone.
pub(crate) fn keeps_recovery_registration(
    operations: &Operations,
    billing: bool,
    stored: Option<(StorageClass, &dyn broca_session_loop::parts::Parts)>,
) -> bool {
    must_stay_registered(operations)
        || owes_recovery(operations, billing, stored)
        || warms_itself(operations)
}

/// Whether the session's latest run froze a keep-warm mode, so its cache is warmed while idle.
fn warms_itself(operations: &broca_session_store::fold::operations::Operations) -> bool {
    if crate::store_actor::blocks_warm(operations) {
        return false;
    }
    operations.run.as_ref().is_some_and(|run| {
        run.start
            .as_ref()
            .and_then(|start| start.keep_warm.clone())
            .and_then(|keep_warm| {
                serde_json::from_value::<broca_protocol::request::KeepWarm>(keep_warm).ok()
            })
            .is_some_and(|keep_warm| keep_warm.warms_when_idle())
    })
}

/// Whether boot should open the session, independently of registration or cache warming.
fn owes_recovery(
    operations: &broca_session_store::fold::operations::Operations,
    billing: bool,
    stored: Option<(StorageClass, &dyn broca_session_loop::parts::Parts)>,
) -> bool {
    recovery_owed(operations, billing, stored).is_some()
}

/// Why boot would open the session, named for the sweep's counts. Queue work takes precedence,
/// then billing, then the unfinished run. A worker's unrouted sign-in pause does not justify an
/// open by itself: only the caller's command can move it while the pause is still young.
pub(crate) fn recovery_owed(
    operations: &broca_session_store::fold::operations::Operations,
    billing: bool,
    stored: Option<(StorageClass, &dyn broca_session_loop::parts::Parts)>,
) -> Option<&'static str> {
    use broca_protocol::PauseReason;
    use broca_session_store::fold::operations::Resolution;
    // Boot opens vault waits to enforce or re-arm their deadlines. A cold read only
    // projects the recorded wait; it does not open an actor to end the send.
    if opening_drains(operations, None)
        || operations
            .queue
            .iter()
            .any(|pending| !guarded_send(pending) && pending.vault_wait().is_some())
    {
        return Some("queued_sends");
    }
    if billing && !operations.billing_owed.is_empty() {
        return Some("billing_owed");
    }
    if operations
        .run
        .as_ref()
        .and_then(|run| run.model_change())
        .is_some_and(|change| change.phase == broca_session_store::record::ModelChangePhase::Asked)
    {
        return Some("model_admission_release");
    }
    if operations
        .run
        .as_ref()
        .is_some_and(crate::paid_key::recovering)
    {
        return Some("run_paused_paid_key");
    }
    match dispatch(operations).marked_run() {
        Some(MarkedRun::Held) => {
            return crate::store_actor::pause_interrupt_waits(operations).then_some("run_cancel");
        }
        Some(MarkedRun::Ending) => return Some("run_cancel"),
        None => {}
    }
    let run = operations.run.as_ref().filter(|run| {
        run.finished.is_none()
            && !stored.is_some_and(|(class, parts)| {
                class != StorageClass::Durable && waits_only_on_a_sign_in(run, parts)
            })
    })?;
    Some(match run.resolution() {
        Resolution::Idle(_) => "run_unsealed",
        Resolution::Interrupted(_) => "run_interrupted",
        Resolution::ProviderHeld(_) => "run_held",
        Resolution::Paused(PauseReason::AuthRequired) => "run_paused_sign_in",
        Resolution::Paused(PauseReason::Restart) => "run_paused_restart",
        Resolution::Paused(PauseReason::AccountLimit) => "run_paused_account_limit",
        Resolution::Paused(PauseReason::SpendLimit) => "run_paused_spend_limit",
        Resolution::Paused(_) => "run_paused_other",
        Resolution::Resume => "run_resume",
    })
}

/// Whether opening would start a queued run or expire an ordered send. For a cold read
/// (`Some(now)`), only a due expiry counts, and only while no run is unfinished. Without
/// a clock cutoff, future ordered expiries count too. Boot handles vault waits separately.
pub(crate) fn opening_drains(operations: &Operations, now: Option<u64>) -> bool {
    if now.is_some()
        && operations
            .run
            .as_ref()
            .is_some_and(|run| run.finished.is_none())
    {
        return false;
    }
    dispatch(operations).queue_owes_start()
        // A selected-only starter still gets its existing open at boot; the actor will hold it.
        || (now.is_none() && operations.queue.iter().any(|pending| {
            pending.selected_turn == Some(true) && !broca_session_loop::inert::marked_send(pending)
        }))
        || operations.queue.iter().any(|pending| {
            !guarded_send(pending)
                && !pending.was_promoted()
                && pending
                    .expires_at_ms
                    .is_some_and(|at| now.is_none_or(|now| at <= now))
        })
}

/// Whether `run` is paused for sign-in with nothing opening could do for it: no cancel to
/// finish, an account routing didn't choose, so there is no move to ask routing for (see
/// [`sign_in_move_routed`]), and a run young enough that it can't have waited past
/// [`broca_session_loop::run::SIGN_IN_WAIT_LIMIT_MS`]. The run's start bounds its pause from
/// below, so an older run is opened, and opening ends its pause if the pause itself is that old.
fn waits_only_on_a_sign_in(
    run: &broca_session_store::fold::operations::Run,
    parts: &dyn broca_session_loop::parts::Parts,
) -> bool {
    use broca_session_store::fold::operations::Resolution;
    run.cancel.is_none()
        && matches!(
            run.resolution(),
            Resolution::Paused(broca_protocol::PauseReason::AuthRequired)
        )
        && !sign_in_move_routed(run, parts)
        && !started_before_the_sign_in_limit(
            run.start.as_ref().and_then(|start| start.ts_ms),
            now_ms(),
        )
}

/// Whether a run that started at `started_at` started longer ago than a sign-in may be waited
/// for, at `now`. A run whose start time isn't recorded is taken as young.
fn started_before_the_sign_in_limit(started_at: Option<u64>, now: u64) -> bool {
    started_at.is_some_and(|started| {
        now.saturating_sub(started) > broca_session_loop::run::SIGN_IN_WAIT_LIMIT_MS
    })
}

#[cfg(test)]
mod sign_in_limit_tests {
    use super::started_before_the_sign_in_limit;
    use broca_session_loop::run::SIGN_IN_WAIT_LIMIT_MS;

    #[test]
    fn only_a_run_started_before_the_limit_is_opened_for_its_sign_in() {
        let now = 100 * SIGN_IN_WAIT_LIMIT_MS;
        assert!(started_before_the_sign_in_limit(
            Some(now - SIGN_IN_WAIT_LIMIT_MS - 1),
            now
        ));
        assert!(!started_before_the_sign_in_limit(
            Some(now - SIGN_IN_WAIT_LIMIT_MS),
            now
        ));
        assert!(!started_before_the_sign_in_limit(Some(now), now));
        assert!(!started_before_the_sign_in_limit(None, now));
    }
}

/// Whether `run`'s current account is one routing chose for its admission, the only kind a run
/// paused for sign-in can ask routing to move off when the session opens. An account that only
/// can't be read just now may be one, so opening reads it again. One whose record is damaged is
/// taken as not routed: opening could not ask for it either.
pub(crate) fn sign_in_move_routed(
    run: &broca_session_store::fold::operations::Run,
    parts: &dyn broca_session_loop::parts::Parts,
) -> bool {
    use broca_session_loop::parts::{read_checked, PartReadError};
    let selection = read_checked(parts, |parts| {
        broca_session_loop::account_move::current_auth_selection(run, parts)
            .map_err(|error| format!("{error:?}"))
    });
    if matches!(selection, Err(PartReadError::Transient(_))) {
        return true;
    }
    selection
        .ok()
        .flatten()
        .and_then(|selection| selection.account_decision)
        .is_some_and(|decision| {
            decision.path == broca_records::record::ACCOUNT_DECISION_ROUTED
                && decision.admission_id.is_some()
                && decision.decision_id.is_some()
        })
}

/// Only missing coverage or durable-head warming may enumerate all stored heads. Keep the
/// inventory lazy so a complete worker-root index never pays for its idle session count.
pub(crate) fn candidate_addresses(
    indexed: Option<Vec<SessionAddr>>,
    class: StorageClass,
    inventory: impl FnOnce() -> Result<Vec<SessionAddr>, String>,
) -> Result<Vec<SessionAddr>, String> {
    let mut addresses = match indexed {
        Some(mut candidates) if class == StorageClass::Durable => {
            candidates.extend(inventory()?);
            candidates
        }
        Some(candidates) => candidates,
        None => inventory()?,
    };
    addresses.sort_by(|a, b| a.0.cmp(&b.0));
    addresses.dedup();
    Ok(addresses)
}

#[derive(Debug, Default)]
pub struct StoreRecoverySweep {
    pub inspected: usize,
    pub recovered: usize,
    /// Registrations retired without opening: a session that owes no recovery work, or one
    /// proven deleted.
    pub retired: usize,
    pub lease_held: usize,
    pub deferred: usize,
    pub failed: Vec<String>,
    /// At least one class could not be enumerated or certified. A key-triggered retry must list
    /// the roots again, not just retry addresses that were already discovered.
    pub inventory_failed: bool,
    /// Shutdown interrupted the pass; it may have uninspected sessions even with no key deferrals.
    pub stopped: bool,
    /// The sessions opened, counted by what they owed ([`recovery_owed`]). A count that stays
    /// the same across restarts names something opening doesn't settle.
    pub opened_for: std::collections::BTreeMap<&'static str, usize>,
    /// Finished sessions that warm themselves and still have a cache to keep, whose warming
    /// timer was armed without opening them: the session opens when its next warm is due.
    pub warm_armed: usize,
    /// The sessions this pass left for a later one, deferred for want of the key or failed.
    /// The pass after the key loads takes only these: the rest are done.
    pub unfinished: Vec<(StorageClass, SessionAddr)>,
    shape_candidates: Vec<crate::store_actor::preview_warm::Candidate>,
    shape_skipped_resumed: usize,
    shape_skipped_pending_routes: usize,
}

struct Inventory {
    class: StorageClass,
    root: PathBuf,
    rebuilding: bool,
    registered: HashSet<String>,
}

impl Inventory {
    fn read(
        runtime: &StoreRuntime,
        class: StorageClass,
        left: Option<&[(StorageClass, SessionAddr)]>,
    ) -> Result<(Self, Vec<SessionAddr>), String> {
        #[cfg(all(test, feature = "test-clock"))]
        if let Some(hook) = runtime.recovery_inventory_read_hook.get() {
            hook(class).map_err(|error| format!("list {class} store sessions: {error}"))?;
        }
        let root = class.store_root(&runtime.state_root);
        let indexed = super::recovery_index::candidates(&root).ok().flatten();
        let rebuilding = indexed.is_none();
        let registered = indexed
            .iter()
            .flatten()
            .map(|addr| addr.0.clone())
            .collect();
        // Every durable head is read; other sessions only when registered, so workers' idle
        // sessions don't turn each restart into an all-session read. A session that warms
        // itself stays registered so the next restart can restore its warming timer.
        let addresses = match left {
            Some(left) => {
                let mut seen = HashSet::new();
                left.iter()
                    .filter(|(left_class, addr)| {
                        *left_class == class && seen.insert(addr.0.as_str())
                    })
                    .map(|(_, addr)| addr.clone())
                    .collect()
            }
            None => candidate_addresses(indexed, class, || {
                runtime
                    .backend(class)
                    .stored_sessions()
                    .map_err(|error| format!("list {class} store sessions: {error:?}"))
            })?,
        };
        Ok((
            Self {
                class,
                root,
                rebuilding,
                registered,
            },
            addresses,
        ))
    }
}

enum Disposition {
    Settled,
    Stopping,
    Retired,
    WarmArmed,
    DeferredKey,
    LeaseHeld,
    Recovered(&'static str, RestartRecovery),
}

impl Disposition {
    fn label(&self) -> &'static str {
        match self {
            Self::Settled => "settled",
            Self::Stopping => "stopping",
            Self::Retired => "retired",
            Self::WarmArmed => "warm_armed",
            Self::DeferredKey => "pending_deployment_key",
            Self::LeaseHeld => "lease_held",
            Self::Recovered(_, RestartRecovery::Continued) => "continued",
            Self::Recovered(_, RestartRecovery::PendingRoutes) => "pending_routes",
            Self::Recovered(_, RestartRecovery::NotResumed) => "not_resumed",
        }
    }
}

struct CandidateRecovery {
    inspected: bool,
    deferred: bool,
    shape: Option<crate::store_actor::preview_warm::Candidate>,
    result: Result<Disposition, String>,
}

impl StoreRecoverySweep {
    fn record(&mut self, class: StorageClass, addr: &SessionAddr, recovery: CandidateRecovery) {
        self.inspected += usize::from(recovery.inspected);
        self.deferred += usize::from(recovery.deferred);
        let mut shape = recovery.shape;
        match recovery.result {
            Ok(Disposition::Settled | Disposition::Stopping) => (),
            Ok(Disposition::Retired) => self.retired += 1,
            Ok(Disposition::WarmArmed) => self.warm_armed += 1,
            Ok(Disposition::LeaseHeld) => self.lease_held += 1,
            Ok(Disposition::Recovered(opened_for, restart)) => {
                self.recovered += 1;
                *self.opened_for.entry(opened_for).or_default() += 1;
                // A continued run caches the shape of the model request it sends. Other work
                // owed by an unfinished session may never send a request.
                if shape.is_some() {
                    match restart {
                        RestartRecovery::Continued => {
                            self.shape_skipped_resumed += 1;
                            shape = None;
                        }
                        RestartRecovery::PendingRoutes => {
                            self.shape_skipped_pending_routes += 1;
                            shape = None;
                        }
                        RestartRecovery::NotResumed => (),
                    }
                }
            }
            Ok(Disposition::DeferredKey) => self.unfinished.push((class, addr.clone())),
            Err(error) => self.record_failure(class, addr, error),
        }
        if let Some(shape) = shape {
            self.shape_candidates.push(shape);
        }
    }

    fn record_failure(&mut self, class: StorageClass, addr: &SessionAddr, error: String) {
        self.failed.push(format!("{}: {error}", addr.0));
        self.unfinished.push((class, addr.clone()));
    }

    fn record_inventory_failure(&mut self, error: String) {
        self.inventory_failed = true;
        self.failed.push(error);
    }
}

#[derive(Default)]
struct RecoveryWaits {
    head_read: Duration,
    read_slot: Duration,
    /// For one of the [`MAX_OPENS`] places. Reported as time in the queue.
    opening_place: Duration,
    writer_open: Duration,
    actor_recovery: Duration,
    resume_admission: Duration,
}

impl RecoveryWaits {
    fn report(
        &self,
        addr: &SessionAddr,
        class: StorageClass,
        queued: Duration,
        elapsed: Duration,
        opened_for: Option<&str>,
        recovery: &CandidateRecovery,
    ) {
        let queued = queued + self.opening_place;
        let elapsed = elapsed.saturating_sub(self.opening_place);
        let inspection = elapsed.saturating_sub(
            self.head_read
                + self.read_slot
                + self.writer_open
                + self.actor_recovery
                + self.resume_admission,
        );
        let waited_on = [
            ("recovery_queue", queued),
            ("head_read", self.head_read),
            ("read_slot", self.read_slot),
            ("inspection", inspection),
            ("writer_open", self.writer_open),
            ("actor_recovery", self.actor_recovery),
            ("resume_admission", self.resume_admission),
        ]
        .into_iter()
        .max_by_key(|(_, elapsed)| *elapsed)
        .map(|(stage, _)| stage);
        let elapsed_ms = |time: Duration| time.as_millis() as u64;
        tracing::info!(target: "lifecycle", session = %addr.0, %class, opened_for,
            outcome = recovery.result.as_ref().map_or("failed", Disposition::label),
            deferred_key = recovery.deferred, waited_on,
            elapsed_ms = elapsed_ms(elapsed), queued_ms = elapsed_ms(queued),
            head_read_ms = elapsed_ms(self.head_read), read_slot_ms = elapsed_ms(self.read_slot),
            inspection_ms = elapsed_ms(inspection),
            writer_open_ms = elapsed_ms(self.writer_open), actor_recovery_ms = elapsed_ms(self.actor_recovery),
            resume_admission_ms = elapsed_ms(self.resume_admission),
            "store session recovery finished");
    }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| {
            u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
        })
}

/// A clean cut needs only its operational fold. For a cut the projection cannot read (including
/// a torn write the full view can ignore), keep the view's recovery and error decisions.
async fn recovery_operations(
    runtime: &StoreRuntime,
    class: StorageClass,
    addr: &SessionAddr,
    triple: &SessionTriple,
    memory: &mut crate::startup_memory::SessionMemory<'_>,
    waits: &mut RecoveryWaits,
) -> Result<(Box<Operations>, bool), SessionError> {
    let queued = Instant::now();
    let slot = crate::closed_view_load::acquire(&addr.0, "startup.recovery").await;
    waits.read_slot += queued.elapsed();
    slot.load(async {
        if let Ok(Some(ledger)) = Box::pin(StoredLedger::project_at(
            runtime.backend(class),
            addr.clone(),
            triple,
            runtime.deployment(),
            None,
            |_| None,
            &[],
        ))
        .await
        {
            memory.open_log_bytes(ledger.position().len);
            if must_stay_registered(ledger.operations())
                || ledger.operations().queue.is_empty()
                || !ledger.head().features.iter().any(|name| name == PREPAID_REFUSAL_FEATURE)
            {
                return Ok((ledger.into_operations(), false));
            }
        }
        tracing::debug!(session = %addr.0, "startup recovery projection fell back to the full view");
        let view = Box::pin(Session::view(
            runtime.backend(class),
            addr.clone(),
            triple,
            runtime.deployment(),
        ))
        .await?;
        memory.open_log_bytes(view.open_log().1);
        let mut keep = false;
        if view.head().features.iter().any(|name| name == PREPAID_REFUSAL_FEATURE) {
            for pending in &view.operations.queue {
                let id = &pending.submission_id;
                if original_keeps_registration(view.find_id(IdKind::SubmissionId, id).await, id) {
                    keep = true;
                    break;
                }
            }
        }
        Ok((view.operations.clone(), keep))
    })
    .await
}

fn original_keeps_registration(
    records: Result<Vec<(u64, Record)>, SessionError>,
    id: &str,
) -> bool {
    match records {
        Ok(records) => guarded_or_missing(
            Record::current_queued_records(&records, id)
                .iter()
                .map(|(_, record)| record),
        ),
        Err(_) => true,
    }
}

impl crate::registry::LineageRegistry {
    /// When a finished head that warms itself is next due a warm, if it still has a cache to
    /// keep at `now_ms`: its last cached request is within the cache lifetime its route
    /// declares. The time is the one its actor arms (see `StoreActor::idle_warm_due`), so the
    /// boot sweep arms the head's warming timer without opening it, and the timer opens it when
    /// the warm is due; the actor checks the rest of the head's warming rules then. Past the
    /// cache lifetime, or when the run's config or its route's cache policy can't be read, the
    /// actor would arm no timer, so there is nothing to arm. Opening every such head at boot
    /// to arm its timer loaded about 90 heads at each restart, read most of the gigabytes a
    /// restart reads, and kept them in memory until each one idled out.
    fn idle_warm_due_at(
        &self,
        operations: &broca_session_store::fold::operations::Operations,
        parts: &dyn broca_session_loop::parts::Parts,
        executor: &dyn crate::executor::RunExecutor,
        now_ms: u64,
    ) -> Option<u64> {
        if operations.harness_freeze.is_some() {
            return None;
        }
        let run = operations
            .run
            .as_ref()
            .filter(|run| run.finished.is_some())?;
        let (start, send) = (run.start.as_ref()?, operations.last_cache_send.as_ref()?);
        let config = crate::store_actor::warm_run_config(run, start, parts).ok()?;
        let ttl_ms = self
            .cache_declaration(&config)
            .filter(|declaration| declaration.warm.is_ok())
            .and_then(|declaration| declaration.ttl_ms)
            .filter(|ttl| *ttl > 0)?;
        broca_core::cache_warm::check_warm_expiry(
            Some(broca_core::CacheClockReading {
                last_sent_at_ms: send.sent_at_ms,
                ttl_ms: Some(ttl_ms),
                prefix_tokens: None,
            }),
            now_ms,
        )
        .ok()?;
        Some(
            broca_core::keep_warm_wait::WarmTiming::for_ttl(
                ttl_ms,
                executor.warm_after_send_ms(&config),
            )
            .next_due_ms(send.sent_at_ms),
        )
    }

    /// Opens candidate store sessions under the ordinary lease in the background. The
    /// actor's open-time recovery seals crash orphans, parks held calls, and finishes pending
    /// durable tool-batch writes before it answers the status command. Finished sessions that
    /// warm themselves get their idle cache timers back without opening; each timer opens its
    /// session when the warm is due. The flag that closes a one-shot session immediately after
    /// its run is not durable, so a one-shot session whose cache policy asked for warming is
    /// re-armed by a restart too, still bounded by its warming's cap.
    pub async fn recover_store_crash_orphans(&self) -> Result<StoreRecoverySweep, String> {
        Box::pin(self.recover_store_sessions(None)).await
    }

    /// The sweep over only `left`, the sessions an earlier pass of this boot left unfinished
    /// ([`StoreRecoverySweep::unfinished`]). Reading every other head and view again would
    /// find nothing new: that pass already recovered, armed or retired each of them.
    pub async fn recover_store_sessions_left(
        &self,
        left: &[(StorageClass, SessionAddr)],
    ) -> Result<StoreRecoverySweep, String> {
        Box::pin(self.recover_store_sessions(Some(left))).await
    }

    async fn recover_store_sessions(
        &self,
        left: Option<&[(StorageClass, SessionAddr)]>,
    ) -> Result<StoreRecoverySweep, String> {
        let _memory = Pass::RestartCandidates.start();
        let writer_memory = Arc::new(OnceLock::new());
        let Some(runtime) = self.store_runtime() else {
            return Ok(StoreRecoverySweep::default());
        };
        let stopping = self.stopping_signal();
        let mut sweep = StoreRecoverySweep::default();
        let queued_at = Instant::now();
        let left = left.map(Arc::<[(StorageClass, SessionAddr)]>::from);
        let mut classes = StorageClass::ALL.into_iter();
        let mut rebuilding = Vec::new();
        let mut candidates: Option<(Arc<Inventory>, std::vec::IntoIter<SessionAddr>)> = None;
        // Store reads can block inside a poll, so each candidate needs its own task. As many are
        // read at once as the closed-view load width allows, but actual load permits are held only
        // for disk loads. A candidate that has to be opened gives its place back first and waits,
        // with little more than its address in memory, for one of the places for opening.
        let reading = Arc::new(Semaphore::new(crate::closed_view_load::MAX_BUILDS));
        let opening = Arc::new(Semaphore::new(MAX_OPENS));
        let mut all_listed = false;
        let mut recoveries = JoinSet::new();
        let mut in_flight = HashMap::new();
        loop {
            while !all_listed && !stopping.is_cancelled() {
                let Ok(place) = Arc::clone(&reading).try_acquire_owned() else {
                    break;
                };
                let Some((inventory, addr)) =
                    candidates.as_mut().and_then(|(inventory, addresses)| {
                        addresses.next().map(|addr| (Arc::clone(inventory), addr))
                    })
                else {
                    let Some(class) = classes.next() else {
                        all_listed = true;
                        break;
                    };
                    let runtime = Arc::clone(&runtime);
                    let left = left.clone();
                    // A later root's directory scan must not occupy the executor thread that
                    // just scheduled a candidate from an earlier root.
                    let mut read = tokio::task::spawn_blocking(move || {
                        Inventory::read(&runtime, class, left.as_deref())
                    });
                    let listed = tokio::select! {
                        biased;
                        _ = stopping.cancelled() => {
                            read.abort();
                            sweep.stopped = true;
                            return Ok(sweep);
                        }
                        result = &mut read => result,
                    };
                    match listed {
                        Ok(Ok((inventory, addresses))) => {
                            if inventory.rebuilding {
                                rebuilding.push((class, inventory.root.clone()));
                            }
                            candidates = Some((Arc::new(inventory), addresses.into_iter()));
                        }
                        Ok(Err(error)) => sweep.record_inventory_failure(error),
                        Err(error) => sweep.record_inventory_failure(format!(
                            "list {class} store sessions: inventory task failed: {error}"
                        )),
                    }
                    continue;
                };
                let (registry, runtime) = (self.clone(), Arc::clone(&runtime));
                let candidate = (inventory.class, addr.clone());
                let writer_memory = Arc::clone(&writer_memory);
                let opening = Arc::clone(&opening);
                let task = recoveries.spawn(
                    accounted(async move {
                        registry
                            .recover_store_candidate(
                                &runtime,
                                &inventory,
                                &addr,
                                &writer_memory,
                                queued_at,
                                (place, &opening),
                            )
                            .await
                    })
                    .in_current_span(),
                );
                in_flight.insert(task.id(), candidate);
            }
            let joined = tokio::select! {
                biased;
                _ = stopping.cancelled() => {
                    sweep.stopped = true;
                    return Ok(sweep);
                }
                joined = recoveries.join_next_with_id() => joined,
                // A candidate gave its place back and waits to be opened.
                _ = reading.acquire(), if !all_listed => continue,
            };
            let Some(joined) = joined else {
                break;
            };
            let (id, result) = match joined {
                Ok((id, recovery)) => (id, Ok(recovery)),
                Err(error) => (error.id(), Err(error)),
            };
            let (class, addr) = in_flight.remove(&id).expect("joined candidate was tracked");
            match result {
                Ok(recovery) => sweep.record(class, &addr, recovery),
                Err(error) => {
                    sweep.record_failure(
                        class,
                        &addr,
                        format!("store recovery task failed: {error}"),
                    );
                }
            }
        }
        if stopping.is_cancelled() {
            sweep.stopped = true;
            return Ok(sweep);
        }
        // The request-shape warmer ranks by last send time. For equal times, keep the same
        // address order as the inventory so the result does not depend on which task finished first.
        sweep
            .shape_candidates
            .sort_by(|a, b| (a.class.index(), &a.addr.0).cmp(&(b.class.index(), &b.addr.0)));
        sweep
            .unfinished
            .sort_by(|(class_a, addr_a), (class_b, addr_b)| {
                (class_a.index(), &addr_a.0).cmp(&(class_b.index(), &addr_b.0))
            });
        for (class, root) in rebuilding {
            if stopping.is_cancelled() {
                sweep.stopped = true;
                return Ok(sweep);
            }
            // A cancelled or partial scan cannot vouch for the completeness of the index.
            if sweep
                .unfinished
                .iter()
                .any(|(unfinished, _)| *unfinished == class)
            {
                continue;
            }
            if let Err(error) = super::recovery_index::complete(&root) {
                sweep.record_inventory_failure(format!(
                    "complete {class} recovery inventory: {error}"
                ));
            }
        }
        Ok(sweep)
    }

    async fn recover_store_candidate(
        &self,
        runtime: &StoreRuntime,
        inventory: &Inventory,
        addr: &SessionAddr,
        writer_memory: &OnceLock<PassMemory>,
        queued_at: Instant,
        (place, opening): (OwnedSemaphorePermit, &Semaphore),
    ) -> CandidateRecovery {
        let Inventory {
            class,
            root,
            registered,
            ..
        } = inventory;
        let class = *class;
        let started = Instant::now();
        let queued = started.duration_since(queued_at);
        tracing::info!(target: "lifecycle", session = %addr.0, %class,
            queued_ms = queued.as_millis() as u64, "store session recovery started");
        let mut waits = RecoveryWaits::default();
        let mut recovery = CandidateRecovery {
            inspected: false,
            deferred: false,
            shape: None,
            result: Ok(Disposition::Settled),
        };
        let mut opened_for = None;
        let stopping = self.stopping_signal();
        recovery.result = async {
            if stopping.is_cancelled() {
                return Ok(Disposition::Stopping);
            }
            let mut memory = Pass::RestartCandidates.session(&addr.0);
            let started = Instant::now();
            let head = runtime.read_recovery_head(class, addr);
            waits.head_read = started.elapsed();
            if stopping.is_cancelled() {
                return Ok(Disposition::Stopping);
            }
            let Some(head) = head? else {
                if registered.contains(&addr.0) {
                    match runtime.policy_deleted_key_at(addr) {
                        Ok(Some(key)) => {
                            // An installer can register before it publishes a head.
                            // Recheck under its lease so we cannot unlink its marker.
                            let lease = self
                                .handle()
                                .retention_service()
                                .and_then(|retention| retention.lease(&key).ok());
                            if lease.is_some() && runtime.policy_deleted_without_head(&key) {
                                super::recovery_index::remove(root, addr)
                                    .map_err(|error| format!("retire recovery: {error}"))?;
                                return Ok(Disposition::Retired);
                            }
                        }
                        Err(broca_session_store::expired::Error::KeyUnavailable) => {
                            // Keep the missing-head warning, but check again once the key
                            // can prove whether retention deleted this session.
                            recovery.deferred = true;
                        }
                        _ => {}
                    }
                }
                return Err("head disappeared".into());
            };
            let cipher = broca_session_store::head::stored_cipher(&head)
                .map_err(|error| format!("decode head mode: {error:?}"))?;
            recovery.inspected = true;
            let triple = broca_session_store::head::stored_triple(&head)
                .map_err(|error| format!("decode head identity: {error:?}"))?;
            let key = BindIdentity::new(
                PathBuf::from(&triple.project_root),
                &triple.harness,
                &triple.session,
            );
            if broca_core::session_addr(&key) != addr.0 {
                return Err("head identity does not match its address".into());
            }
            // A session that was left owes nothing and never runs again. Its registration, if it
            // has one, only made each start read it.
            if runtime
                .left_mark(addr)
                .map_err(|error| error.to_string())?
                .is_some()
            {
                if !registered.contains(&addr.0) {
                    return Ok(Disposition::Settled);
                }
                super::recovery_index::remove(root, addr)
                    .map_err(|error| format!("retire recovery: {error}"))?;
                return Ok(Disposition::Retired);
            }
            // Fold through the records a crash left past the head. An item the reader must
            // leave alone can still need its registration, even when the session owes no open.
            let mut warm_due = None;
            let mut keep_registered = false;
            let operations =
                recovery_operations(runtime, class, addr, &triple, &mut memory, &mut waits).await;
            if stopping.is_cancelled() {
                return Ok(Disposition::Stopping);
            }
            let owed = match operations {
                Ok((operations, original_keeps_registration)) => {
                    if runtime
                        .check_recovery_setup(class, cipher, &operations)
                        .is_err()
                    {
                        recovery.deferred = true;
                        return Ok(Disposition::DeferredKey);
                    }
                    let parts =
                        runtime.parts_for(class, cipher) as &dyn broca_session_loop::parts::Parts;
                    keep_registered =
                        original_keeps_registration || must_stay_registered(&operations);
                    if startup_shapes::recent_send_hint(&operations, now_ms()) {
                        recovery.shape = Some(crate::store_actor::preview_warm::Candidate {
                            class,
                            addr: addr.clone(),
                            key: key.clone(),
                            triple: triple.clone(),
                        });
                    }
                    let owed =
                        recovery_owed(&operations, runtime.billing.is_some(), Some((class, parts)));
                    if owed.is_none() && warms_itself(&operations) {
                        warm_due = self.idle_warm_due_at(
                            &operations,
                            parts,
                            runtime.executor.as_ref(),
                            now_ms(),
                        );
                    }
                    owed
                }
                // Released sessions can't be opened here. Recover them where the move
                // installed them or once the archive is restored.
                Err(SessionError::SessionMoved { .. } | SessionError::SessionArchived { .. }) => {
                    None
                }
                Err(SessionError::NeedsRecovery) => Some("needs_recovery"),
                Err(error) if super::needs_deployment_key(&error) => {
                    recovery.inspected = false;
                    recovery.deferred = true;
                    return Ok(Disposition::DeferredKey);
                }
                Err(error) => return Err(format!("read operational state: {error:?}")),
            };
            if stopping.is_cancelled() {
                return Ok(Disposition::Stopping);
            }
            if let Some(due_ms) = warm_due {
                // It stays registered, so the next boot arms its timer again.
                super::recovery_index::insert(root, addr)
                    .map_err(|error| format!("register recovery: {error}"))?;
                self.handle().arm_idle_warm(&key, due_ms, now_ms());
                return Ok(Disposition::WarmArmed);
            }
            let Some(owed) = owed else {
                if keep_registered {
                    if !registered.contains(&addr.0) {
                        super::recovery_index::insert(root, addr)
                            .map_err(|error| format!("register recovery: {error}"))?;
                    }
                    return Ok(Disposition::Settled);
                }
                if registered.contains(&addr.0) {
                    return self
                        .retire_settled_candidate(
                            runtime,
                            inventory,
                            addr,
                            &key,
                            &mut memory,
                            &mut waits,
                        )
                        .await;
                }
                return Ok(Disposition::Settled);
            };
            opened_for = Some(owed);
            super::recovery_index::insert(root, addr)
                .map_err(|error| format!("register recovery: {error}"))?;
            drop(place);
            let started = Instant::now();
            let _opening = opening.acquire().await.expect("opening places stay open");
            waits.opening_place = started.elapsed();
            if stopping.is_cancelled() {
                return Ok(Disposition::Stopping);
            }
            writer_memory.get_or_init(|| Pass::ResumedWriterOpens.start());
            let recovered = self.recover_store_writer(&key, &mut waits).await;
            match recovered {
                Ok(restart) => Ok(Disposition::Recovered(owed, restart)),
                Err(OpenError::LeaseHeld(_)) => Ok(Disposition::LeaseHeld),
                Err(error) => Err(format!("open recovery: {error}")),
            }
        }
        .await;
        waits.report(
            addr,
            class,
            queued,
            started.elapsed(),
            opened_for,
            &recovery,
        );
        recovery
    }

    async fn retire_settled_candidate(
        &self,
        runtime: &StoreRuntime,
        inventory: &Inventory,
        addr: &SessionAddr,
        key: &BindIdentity,
        memory: &mut crate::startup_memory::SessionMemory<'_>,
        waits: &mut RecoveryWaits,
    ) -> Result<Disposition, String> {
        // A foreground writer may have synced a recovery marker since the first read. Keep
        // the writer lease through a fresh fold and the unlink so that marker cannot be lost.
        let Some(_lease) = self.try_recovery_lease(key) else {
            return Ok(Disposition::Settled);
        };
        let class = inventory.class;
        if !matches!(runtime.class_of(key), Ok(Some(current)) if current == class) {
            return Ok(Disposition::Settled);
        }
        let Ok(Some((head, _))) = runtime.backend(class).read_stored_head(addr) else {
            return Ok(Disposition::Settled);
        };
        let Ok(cipher) = broca_session_store::head::stored_cipher(&head) else {
            return Ok(Disposition::Settled);
        };
        let settled = match recovery_operations(runtime, class, addr, &triple(key), memory, waits)
            .await
        {
            Ok((operations, original_keeps_registration)) => {
                let parts = runtime.parts_for(class, cipher);
                runtime
                    .check_recovery_setup(class, cipher, &operations)
                    .is_ok()
                    && !original_keeps_registration
                    && !must_stay_registered(&operations)
                    && !owes_recovery(
                        &operations,
                        runtime.billing.is_some(),
                        Some((class, parts as &dyn broca_session_loop::parts::Parts)),
                    )
                    && (!warms_itself(&operations)
                        || self
                            .idle_warm_due_at(
                                &operations,
                                parts,
                                runtime.executor.as_ref(),
                                now_ms(),
                            )
                            .is_none())
            }
            Err(SessionError::SessionMoved { .. } | SessionError::SessionArchived { .. }) => true,
            Err(_) => false,
        };
        if !settled || self.stopping_signal().is_cancelled() {
            return Ok(Disposition::Settled);
        }
        super::recovery_index::remove(&inventory.root, addr)
            .map_err(|error| format!("retire recovery: {error}"))?;
        Ok(Disposition::Retired)
    }

    async fn recover_store_writer(
        &self,
        key: &BindIdentity,
        waits: &mut RecoveryWaits,
    ) -> Result<RestartRecovery, OpenError> {
        let started = Instant::now();
        let actor = crate::closed_view_load::startup_writer(
            Some(Pass::ResumedWriterOpens),
            Box::pin(self.actor_for_mode(key, None, None, true, None)),
        )
        .await;
        waits.writer_open = started.elapsed();
        let actor = actor?;

        let started = Instant::now();
        let barrier = async {
            let (reply, response) = tokio::sync::oneshot::channel();
            actor
                .send(crate::actor::LineageCmd::Status { reply })
                .await
                .map_err(|_| OpenError::Open("recovery actor closed".into()))?;
            response
                .await
                .map_err(|_| OpenError::Open("recovery barrier lost".into()))
        }
        .await;
        waits.actor_recovery = started.elapsed();
        barrier?;

        let started = Instant::now();
        let resumed = async {
            let (reply, response) = tokio::sync::oneshot::channel();
            actor
                .send(crate::actor::LineageCmd::ResumeRestart { reply })
                .await
                .map_err(|_| OpenError::Open("restart recovery actor closed".into()))?;
            response
                .await
                .map_err(|_| OpenError::Open("restart recovery reply lost".into()))?
                .map_err(OpenError::Open)
        }
        .await;
        waits.resume_admission = started.elapsed();
        resumed
    }
}

impl StoreRuntime {
    fn read_recovery_head(
        &self,
        class: StorageClass,
        addr: &SessionAddr,
    ) -> Result<Option<Vec<u8>>, String> {
        #[cfg(all(test, feature = "test-clock"))]
        if let Some(hook) = self.recovery_head_read_hook.get() {
            hook(addr);
        }
        self.backend(class)
            .read_stored_head(addr)
            .map(|read| read.map(|(head, _)| head))
            .map_err(|error| format!("read head: {error:?}"))
    }
}
