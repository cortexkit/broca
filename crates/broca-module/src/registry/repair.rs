//! Repairing the damaged log of a session that no actor holds, for the request that needs it.
//!
//! A power cut can damage the end of a session's log, and nothing can be decided from such a
//! log: not who owns the session, not whether its time is over. Every request that meets one asks
//! here for the repair and then goes on with the repaired records, as with any other session. So a
//! caller who may not do what it asks is refused as always. It may cause the repair all the same:
//! the repair is due whoever asks, and tells the caller nothing.
//!
//! A session has one repair at a time, however many requests need it. It runs in a task of its
//! own, so a request that is dropped doesn't end it, and it holds the session's lease, as whoever
//! opens the session to write does.

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use broca_core::LeaseHandle;
use broca_protocol::ErrorClass;
use broca_session_store::session::SessionError;
use tokio::sync::watch;
use tokio::time::Instant;

use super::{LineageKey, LineageRegistry, OpenError, RegistryHandle};
use crate::closed_view_load::{startup_scope, startup_writer};
use crate::fork_answer::{ForkError, ForkManager};
use crate::retention::store::OperatorDeletion;
use crate::retention::RetentionService;
use crate::store_open::{open_error, StoreRuntime};
use crate::store_read::StoredLocalView;

/// How long after its start requests wait for a repair. A caller gives up on a request after ten
/// seconds, and one request can need the session several times before it is answered, so the time
/// counts from the repair's start and not from each wait.
pub(crate) const WAIT: Duration = Duration::from_secs(5);

const STILL_REPAIRING: &str = "session_needs_recovery: This session is being repaired after an \
                               unexpected shutdown. Try again in a few seconds.";

/// How often the repair looks again for a lease that is held.
const LEASE_POLL: Duration = Duration::from_millis(50);

/// The repairs that run now, by session.
#[derive(Default)]
pub(super) struct Repairs {
    running: Mutex<HashMap<LineageKey, Repair>>,
    /// How many were started.
    #[cfg(test)]
    started: std::sync::atomic::AtomicUsize,
}

#[derive(Clone)]
struct Repair {
    until: Instant,
    /// What came of it, once it has ended.
    done: watch::Receiver<Option<Result<(), OpenError>>>,
}

/// Why a request that asked for a repair can't go on with the repaired session.
#[derive(Debug)]
pub(crate) enum NotRepaired {
    /// The repair still runs, and the request waited as long as it may.
    Running,
    /// The session can't be repaired, or not now.
    Failed(OpenError),
}

impl NotRepaired {
    /// The refusal of a request that answers `refused` for a session it can't read.
    pub(crate) fn or(self, refused: OpenError) -> OpenError {
        match self {
            Self::Running => still_repairing(),
            Self::Failed(_) => refused,
        }
    }

    /// The refusal of a request that opens the session.
    pub(crate) fn opening(self) -> OpenError {
        match self {
            Self::Running => still_repairing(),
            Self::Failed(error) => error,
        }
    }
}

/// The refusal of a request that waited for a repair as long as it may.
pub(crate) fn still_repairing() -> OpenError {
    OpenError::Classified {
        reason: STILL_REPAIRING.into(),
        class: ErrorClass::Transient,
    }
}

impl Repair {
    async fn wait(mut self) -> Result<(), NotRepaired> {
        let ended = self.done.wait_for(Option::is_some);
        // Nobody waits for an answer while the module starts, and a session given up on then
        // would keep its unfinished turn until somebody opened it.
        let ended = if startup_scope().is_some() {
            Ok(ended.await)
        } else {
            let until = super::linked_scope::recovery_deadline()
                .map_or(self.until, |deadline| self.until.min(deadline));
            tokio::time::timeout_at(until, ended).await
        };
        let ended = match ended {
            Ok(Ok(ended)) => ended.clone(),
            // The task ended without an answer, so it panicked.
            Ok(Err(_)) => None,
            Err(_) => return Err(NotRepaired::Running),
        };
        ended
            .unwrap_or_else(|| {
                Err(OpenError::Open(
                    "broca could not repair this session. Try again.".into(),
                ))
            })
            .map_err(NotRepaired::Failed)
    }
}

/// Keeps a repair listed for as long as it runs, also when it panics.
struct Listed {
    registry: LineageRegistry,
    key: LineageKey,
}

impl Drop for Listed {
    fn drop(&mut self) {
        self.registry.repairs().remove(&self.key);
    }
}

impl LineageRegistry {
    fn repairs(&self) -> std::sync::MutexGuard<'_, HashMap<LineageKey, Repair>> {
        self.inner
            .repairs
            .running
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    #[cfg(test)]
    pub(crate) fn repairs_started(&self) -> usize {
        let started = &self.inner.repairs.started;
        started.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Whether the damaged log of the session `key` is being repaired for a request now.
    pub(crate) fn repair_in_flight(&self, key: &LineageKey) -> bool {
        self.repairs().contains_key(key)
    }

    /// Waits for the repair of the session `key` when one runs, and refuses once it may wait no
    /// longer. What came of the repair is the caller's to find: it reads the session next.
    pub(crate) async fn wait_for_repair(&self, key: &LineageKey) -> Result<(), OpenError> {
        let running = self.repairs().get(key).cloned();
        match running {
            Some(repair) => match repair.wait().await {
                Err(NotRepaired::Running) => Err(still_repairing()),
                Ok(()) | Err(NotRepaired::Failed(_)) => Ok(()),
            },
            None => Ok(()),
        }
    }

    /// Repairs the damaged log of the session `key`, or waits for the repair that already runs.
    /// Afterwards the caller reads the session again and decides from that. The caller holds
    /// neither the session's lease nor a place for loading views, which the repair takes itself.
    pub(crate) async fn repair_damaged(&self, key: &LineageKey) -> Result<(), NotRepaired> {
        let (repair, tell) = {
            let mut repairs = self.repairs();
            match repairs.get(key) {
                Some(running) => (running.clone(), None),
                None => {
                    let (tell, done) = watch::channel(None);
                    let until = Instant::now() + WAIT;
                    let repair = Repair { until, done };
                    repairs.insert(key.clone(), repair.clone());
                    (repair, Some(tell))
                }
            }
        };
        // Outside the lock: a runtime that shuts down drops the task here, which takes it.
        if let Some(tell) = tell {
            self.start_repair(key, tell);
        }
        repair.wait().await
    }

    fn start_repair(&self, key: &LineageKey, tell: watch::Sender<Option<Result<(), OpenError>>>) {
        let listed = Listed {
            registry: self.clone(),
            key: key.clone(),
        };
        #[cfg(test)]
        self.inner
            .repairs
            .started
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let work = async move {
            let result = listed.registry.repair_under_lease(&listed.key).await;
            // Off the list first, so that nobody who asks from now on waits for this one.
            drop(listed);
            let _ = tell.send(Some(result));
        };
        match startup_scope() {
            Some(pass) => tokio::spawn(startup_writer(pass, work)),
            None => tokio::spawn(work),
        };
    }

    async fn repair_under_lease(&self, key: &LineageKey) -> Result<(), OpenError> {
        let Some(runtime) = self.store_runtime() else {
            return Ok(());
        };
        let Some(_lease) = self.lease_to_repair(key).await? else {
            return Ok(());
        };
        let Some(class) = runtime.class_of(key)? else {
            return Ok(());
        };
        let retention = self.inner.retention.get().map(|service| service.as_ref());
        let repair = runtime.repair_and_decide(key, class, self.now_ms(), retention);
        match Box::pin(repair).await {
            // A session deleted meanwhile is the caller's to find.
            Ok(_) | Err(SessionError::Missing) => Ok(()),
            Err(error) => Err(open_error(key, error, false)),
        }
    }

    /// The session's lease, or `None` when an actor has the session open by now, which repaired
    /// it. A lease that another task of this module holds comes free soon and is waited for.
    async fn lease_to_repair(
        &self,
        key: &LineageKey,
    ) -> Result<Option<Box<dyn LeaseHandle>>, OpenError> {
        let stop = self.stopping_signal();
        loop {
            // Nothing may write to a session that moves, has moved or was left.
            self.check_move(key, true)?;
            let held_here = self.lease_held_here(key);
            {
                // A move begins only under this gate, and needs the lease that the repair holds.
                let _gate = tokio::select! {
                    _ = stop.cancelled() => return Err(OpenError::ModuleStopping),
                    gate = self.cut_gate(key).lock_owned() => gate,
                };
                self.check_move(key, true)?;
                if self.open_handle(key).is_some() {
                    return Ok(None);
                }
                if let Some(lease) = self.try_recovery_lease(key) {
                    return Ok(Some(lease));
                }
            }
            // Asked twice: the holder may have ended between the two.
            if !held_here && !self.lease_held_here(key) {
                return Err(OpenError::LeaseHeld(key.session.clone()));
            }
            tokio::select! {
                _ = stop.cancelled() => return Err(OpenError::ModuleStopping),
                _ = tokio::time::sleep(LEASE_POLL) => {}
            }
        }
    }

    /// Whether this module may be holding the lease of the session `key`: for an actor that opens
    /// or closes, or for retention.
    fn lease_held_here(&self, key: &LineageKey) -> bool {
        self.slot_state(key).is_some()
            || self.inner.retention.get().is_some_and(|service| {
                service.store_deletion_in_flight(key) || service.store_repair_in_flight(key)
            })
    }

    /// The session `key` as `store` keeps it, for a request that reads it without an actor (see
    /// [`StoreRuntime::current_view_for`]), its log repaired first when it is damaged.
    pub(crate) async fn repaired_view(
        &self,
        store: &StoreRuntime,
        key: &LineageKey,
        reason: &'static str,
    ) -> Result<Option<StoredLocalView>, OpenError> {
        match store.current_view_for(key, reason).await {
            Err(error @ OpenError::NeedsRecovery) => {
                self.repair_damaged(key)
                    .await
                    .map_err(|failed| failed.or(error))?;
                store.current_view_for(key, reason).await
            }
            view => view,
        }
    }
}

impl LineageRegistry {
    /// Deletes the session `key` for the operator (see
    /// [`RetentionService::delete_store_session_for_operator`]). A damaged one is repaired first:
    /// whether it holds work a deletion would lose, and what later sessions at the address must
    /// know of it, are in its records.
    pub(crate) async fn delete_repaired_for_operator(
        &self,
        retention: &RetentionService,
        store: &StoreRuntime,
        key: &LineageKey,
        paused_run: bool,
    ) -> Result<OperatorDeletion, OpenError> {
        // A repair holds the lease, which the deletion would take for a session in use.
        self.wait_for_repair(key).await?;
        let refused = || OpenError::Open(format!("{:?}", SessionError::NeedsRecovery));
        let mut repaired = false;
        loop {
            let now_ms = retention.clock.now_ms();
            let deletion =
                retention.delete_store_session_for_operator(store, key, now_ms, paused_run);
            match Box::pin(deletion).await.map_err(OpenError::Open)? {
                OperatorDeletion::Damaged if !repaired => {
                    self.repair_damaged(key)
                        .await
                        .map_err(|failed| failed.or(refused()))?;
                    repaired = true;
                }
                OperatorDeletion::Damaged => return Err(refused()),
                deletion => return Ok(deletion),
            }
        }
    }

    /// Answers a fork request `ask` for the session `key`. A fork reads the session as it is
    /// stored, so a damaged one refuses it; it is repaired then, and asked once more.
    pub(crate) async fn fork_repaired<T, F>(
        &self,
        key: &LineageKey,
        ask: impl Fn(Arc<ForkManager>) -> F,
    ) -> Result<T, ForkError>
    where
        F: Future<Output = Result<T, ForkError>>,
    {
        let forks = self.fork_manager()?;
        let answer = ask(Arc::clone(&forks)).await;
        let Err(ForkError::Transient(refused)) = answer else {
            return answer;
        };
        let refused = || ForkError::Transient(refused.clone());
        let Some(store) = self.store_runtime() else {
            return Err(refused());
        };
        // Read only now, when something kept the fork from being answered.
        match store.current_view_for(key, "fork").await {
            Err(OpenError::NeedsRecovery) => {}
            _ => return Err(refused()),
        }
        match self.repair_damaged(key).await {
            Ok(()) => ask(forks).await,
            Err(NotRepaired::Running) => Err(ForkError::Transient(STILL_REPAIRING.into())),
            Err(NotRepaired::Failed(_)) => Err(refused()),
        }
    }
}

impl RegistryHandle {
    fn registry(&self) -> LineageRegistry {
        LineageRegistry {
            inner: self.inner.clone(),
        }
    }

    pub(crate) fn repair_in_flight(&self, key: &LineageKey) -> bool {
        self.registry().repair_in_flight(key)
    }

    pub(crate) async fn wait_for_repair(&self, key: &LineageKey) -> Result<(), OpenError> {
        self.registry().wait_for_repair(key).await
    }

    pub(crate) async fn repair_damaged(&self, key: &LineageKey) -> Result<(), NotRepaired> {
        self.registry().repair_damaged(key).await
    }
}
