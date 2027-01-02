//! Select local folder evidence without holding a lock across the owner lookup or directory I/O.

use std::{
    ffi::OsString,
    fmt,
    path::PathBuf,
    sync::{atomic::Ordering, Arc},
};

use broca_core::session_refs::session_addr;
use broca_fetch_plan::{
    is_malformed_workdir, probe_folder, select_folder, FolderDecision, FolderHistory,
    FolderObservation, FolderProbe, FolderStamp as AnswerStamp, SavedFolder,
};
use broca_store::{
    session_folder::{
        FolderHistory as StoredHistory, FolderIdentity, FolderMark, FolderMarkTarget, FolderRead,
        FolderRecord, FolderRefusal, FolderRevision, FolderRevoke, FolderStamp, FolderStoreError,
        FolderUpdate, FolderWrite,
    },
    SqliteStore,
};
#[cfg(test)]
use futures::future::BoxFuture;
use tokio::task::spawn_blocking;

use super::folder_claim::{BindState, Claim};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Start {
    New,
    Existing,
}

#[derive(PartialEq, Eq)]
pub(crate) enum Selected {
    Path(PathBuf),
    NoFolderRequired(FolderRevision),
}

impl fmt::Debug for Selected {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Path(_) => f.write_str("Path(..)"),
            Self::NoFolderRequired(_) => f.write_str("NoFolderRequired(..)"),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Refusal {
    Wait,
    #[cfg(test)]
    Missing,
    Unusable(PrivateFolder),
    Retry,
    Ended {
        epoch: Option<u64>,
    },
    Unverifiable,
    IdentityMismatch,
    Unreadable,
    Store(FolderRefusal),
}

impl From<FolderRefusal> for Refusal {
    fn from(refusal: FolderRefusal) -> Self {
        match refusal {
            FolderRefusal::RevisionConflict => Self::Retry,
            FolderRefusal::IdentityMismatch => Self::IdentityMismatch,
            FolderRefusal::Unreadable => Self::Unreadable,
            other => Self::Store(other),
        }
    }
}

#[derive(PartialEq, Eq)]
pub(crate) struct PrivateFolder(pub(crate) PathBuf);

impl fmt::Debug for PrivateFolder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("PrivateFolder(..)")
    }
}

pub(crate) type Lifetime = Arc<ObservationClaim>;

pub(crate) struct ObservationClaim {
    identity: FolderIdentity,
    pub(super) shared: Claim,
}

pub(crate) struct Ticket {
    lifetime: Lifetime,
    identity: FolderIdentity,
    row: Option<FolderRecord>,
    generation: u64,
    heard_folder: bool,
}

impl Ticket {
    fn revision(&self) -> Option<FolderRevision> {
        revision(self.row.as_ref())
    }

    pub(crate) fn has_confirmed_folderless_history(&self) -> bool {
        !self.heard_folder
            && self.row.as_ref().is_some_and(|row| {
                row.value.history == StoredHistory::Never
                    && row.value.stamp.as_ref().is_some_and(|stamp| {
                        stamp.usable
                            && !stamp.head
                            && stamp.workdir.is_none()
                            && stamp.epoch >= row.value.minimum_epoch
                            && stamp.epoch >= self.identity.scope.scope_epoch
                    })
            })
    }
}

fn revision(row: Option<&FolderRecord>) -> Option<FolderRevision> {
    row.map(|row| row.revision)
}

fn read_row(
    store: &SqliteStore,
    identity: &FolderIdentity,
) -> Result<Option<FolderRecord>, WriteError> {
    match store.read_folder_observation(identity)? {
        FolderRead::Present(row) => Ok(Some(row)),
        FolderRead::Absent => Ok(None),
        FolderRead::IdentityMismatch => Err(Refusal::IdentityMismatch.into()),
        FolderRead::Unreadable => Err(Refusal::Unreadable.into()),
    }
}

enum WriteError {
    Known(Refusal),
    Storage,
}

impl From<Refusal> for WriteError {
    fn from(refusal: Refusal) -> Self {
        Self::Known(refusal)
    }
}

impl From<FolderStoreError> for WriteError {
    fn from(_: FolderStoreError) -> Self {
        Self::Storage
    }
}

impl From<WriteError> for Refusal {
    fn from(error: WriteError) -> Self {
        match error {
            WriteError::Known(refusal) => refusal,
            WriteError::Storage => Self::Retry,
        }
    }
}

fn applied<T>(write: FolderWrite<T>) -> Result<T, WriteError> {
    match write {
        FolderWrite::Applied(value) => Ok(value),
        FolderWrite::Refused(refusal) => Err(Refusal::from(refusal).into()),
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Point {
    Compare,
    FallbackRead,
    Revoke,
    #[cfg(test)]
    Confirm,
    #[cfg(test)]
    Invalidate,
}

#[cfg(test)]
type WriteHook = Arc<dyn Fn(Point) -> Result<(), FolderStoreError> + Send + Sync>;
#[cfg(test)]
type ProbeHook = Arc<dyn Fn(FolderProbe) -> BoxFuture<'static, FolderProbe> + Send + Sync>;

#[derive(Clone)]
pub(crate) struct Kernel {
    store_path: OsString,
    store: Arc<SqliteStore>,
    write_floor: Option<floor::WriteFloor>,
    #[cfg(test)]
    write_hook: Option<WriteHook>,
    #[cfg(test)]
    probe_hook: Option<ProbeHook>,
}

mod floor;
mod permit;
pub(crate) use permit::StartPermit;

const FOLLOWS_FOLDER: bool = true;

/// Whether this build can open the store without a run index, to keep the folders' answers in.
/// The program never does. Tests that aren't about folders do, and their chats have none.
pub(crate) const RIG: bool = cfg!(any(test, feature = "test-clock"));

pub(crate) fn enabled() -> bool {
    #[cfg(all(debug_assertions, feature = "test-hooks"))]
    match std::env::var("BROCA_TEST_HOOKS_FOLLOWS_FOLDER_V1").as_deref() {
        Ok("1") => return true,
        Ok("0" | "off") => return false,
        _ => {}
    }
    FOLLOWS_FOLDER
}

#[cfg(test)]
pub(crate) async fn hold_test_ticket(
    path: &std::path::Path,
    store: Arc<SqliteStore>,
    identity: FolderIdentity,
) -> impl Send {
    let kernel = Kernel {
        store_path: path.as_os_str().to_owned(),
        store,
        write_floor: None,
        write_hook: None,
        probe_hook: None,
    };
    let claim = kernel.claim(identity.clone()).await.unwrap();
    kernel.begin(identity, &claim).await.unwrap()
}

impl Kernel {
    #[cfg(test)]
    pub(crate) fn count_probes(mut self, count: Arc<std::sync::atomic::AtomicUsize>) -> Self {
        self.probe_hook = Some(Arc::new(move |probe| {
            count.fetch_add(1, Ordering::Relaxed);
            Box::pin(async move { probe })
        }));
        self
    }

    pub(crate) fn new(path: PathBuf, store: Arc<SqliteStore>) -> Self {
        Self {
            write_floor: Some(floor::WriteFloor::new(&path)),
            store_path: path.into_os_string(),
            store,
            #[cfg(test)]
            write_hook: None,
            #[cfg(test)]
            probe_hook: None,
        }
    }

    #[cfg(test)]
    async fn open(path: PathBuf) -> Result<Self, Refusal> {
        spawn_blocking(move || {
            let store = SqliteStore::open(&path).map_err(|_| Refusal::Retry)?;
            let mut kernel = Self::new(path, Arc::new(store));
            kernel.write_floor = None;
            Ok(kernel)
        })
        .await
        .map_err(|_| Refusal::Retry)?
    }

    #[cfg(test)]
    async fn claim(&self, identity: FolderIdentity) -> Result<Lifetime, Refusal> {
        let store_path = self.store_path.clone();
        spawn_blocking(move || {
            let shared = Claim::take(&store_path, &identity.bind).ok_or(Refusal::Retry)?;
            Ok(Arc::new(ObservationClaim { identity, shared }))
        })
        .await
        .map_err(|_| Refusal::Retry)?
    }

    pub(crate) fn claim_bind(&self, bind: &broca_protocol::BindIdentity) -> Result<Claim, Refusal> {
        Claim::join(&self.store_path, bind).ok_or(Refusal::Retry)
    }

    pub(crate) fn identify(&self, shared: Claim, identity: FolderIdentity) -> Lifetime {
        Arc::new(ObservationClaim { identity, shared })
    }

    pub(crate) async fn begin(
        &self,
        mut identity: FolderIdentity,
        lifetime: &Lifetime,
    ) -> Result<Ticket, Refusal> {
        if !lifetime.shared.is_for_path(&self.store_path) {
            return Err(Refusal::IdentityMismatch);
        }
        let verified_epoch = identity.scope.scope_epoch;
        identity.scope.scope_epoch = lifetime.identity.scope.scope_epoch;
        if !lifetime.shared.is_for_bind(&identity.bind)
            || identity.class != lifetime.identity.class
            || identity.session_id != lifetime.identity.session_id
            || identity.incarnation != lifetime.identity.incarnation
            || identity.scope != lifetime.identity.scope
        {
            return Err(Refusal::IdentityMismatch);
        }
        identity.scope.scope_epoch = verified_epoch;
        let lifetime = lifetime.clone();
        let store = self.store.clone();
        spawn_blocking(move || {
            let fence = &lifetime.shared.fence;
            let mut state = fence.state.lock().expect("folder bind lock poisoned");
            state.absorb_abandoned(fence);
            if state.retired {
                return Err(Refusal::Retry);
            }
            let generation = state.generation;
            let heard_folder = state.heard_folder();
            let row = match read_row(&store, &identity) {
                // Left from a chat whose first start was refused or cut before its head was
                // saved, or from an interrupted clean-up. It never changes by itself, so every
                // later start would be refused on it. The callers bring the identity of the chat
                // that is at this address now: they hold its claim, which a move, a deletion or a
                // repair takes for itself before it replaces the chat. Without a record a start
                // needs its owner's answer.
                Err(WriteError::Known(Refusal::IdentityMismatch | Refusal::Unreadable)) => {
                    let forgotten = store
                        .invalidate_folder_observation(
                            &session_addr(&identity.bind),
                            &identity.bind,
                        )
                        .map_err(WriteError::from)?;
                    applied(forgotten)?;
                    None
                }
                row => row?,
            };
            drop(state);
            Ok(Ticket {
                row,
                generation,
                heard_folder,
                lifetime,
                identity,
            })
        })
        .await
        .map_err(|_| Refusal::Retry)?
    }

    fn hit(&self, point: Point) -> Result<(), FolderStoreError> {
        #[cfg(test)]
        if let Some(hook) = &self.write_hook {
            return hook(point);
        }
        let _ = point;
        Ok(())
    }
}

// The count covers queued jobs as well as running ones. A queued job discarded by the
// runtime cannot take the bind lock; publish its failure for the next lock holder instead.
struct Flight {
    lease: Lifetime,
    heard_folder: bool,
    acknowledged: bool,
}

impl Drop for Flight {
    fn drop(&mut self) {
        if !self.acknowledged {
            self.lease
                .shared
                .fence
                .abandoned
                .try_update(Ordering::AcqRel, Ordering::Acquire, |flags| {
                    Some((flags + 2) | usize::from(self.heard_folder))
                })
                .expect("the abandoned write count can always be updated");
        }
        self.lease
            .shared
            .fence
            .in_flight
            .fetch_sub(1, Ordering::AcqRel);
    }
}

impl Kernel {
    async fn dispatch<T: Send + 'static>(
        &self,
        lifetime: Lifetime,
        may_write: bool,
        heard_folder: bool,
        run: impl FnOnce(Self, &mut BindState) -> Result<T, WriteError> + Send + 'static,
    ) -> Result<T, Refusal> {
        if !lifetime.shared.is_for_path(&self.store_path) {
            return Err(Refusal::IdentityMismatch);
        }
        let kernel = self.clone();
        let flight = may_write.then(|| {
            lifetime
                .shared
                .fence
                .in_flight
                .fetch_add(1, Ordering::AcqRel);
            Flight {
                lease: lifetime.clone(),
                heard_folder,
                acknowledged: false,
            }
        });
        spawn_blocking(move || {
            let lease = lifetime;
            let mut state = lease
                .shared
                .fence
                .state
                .lock()
                .expect("folder bind lock poisoned");
            let mut flight = flight;
            state.absorb_abandoned(&lease.shared.fence);
            let result = if state.retired {
                Err(Refusal::Retry.into())
            } else {
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    if let Some(floor) = kernel.write_floor.as_ref().filter(|_| may_write) {
                        floor.ensure()?;
                    }
                    run(kernel, &mut state)
                }))
                .unwrap_or(Err(WriteError::Storage))
            };
            if let Some(flight) = &mut flight {
                if matches!(result, Err(WriteError::Storage)) {
                    state.fail(heard_folder);
                }
                flight.acknowledged = true;
            }
            // Both the outcome and the count must be visible before the next bind lock holder.
            drop(flight);
            result.map_err(Refusal::from)
        })
        .await
        .map_err(|_| Refusal::Retry)?
    }

    #[cfg(test)]
    async fn invalidate(&self, lifetime: &Lifetime) -> Result<bool, Refusal> {
        let identity = lifetime.identity.clone();
        self.dispatch(lifetime.clone(), true, false, move |kernel, state| {
            kernel.hit(Point::Invalidate)?;
            let removed = applied(
                kernel
                    .store
                    .invalidate_folder_observation(&session_addr(&identity.bind), &identity.bind)?,
            )?;
            state.failure = None;
            state.retired = true;
            Ok(removed)
        })
        .await
    }

    #[cfg(test)]
    async fn confirm(&self, lifetime: &Lifetime, revision: FolderRevision) -> Result<(), Refusal> {
        let identity = lifetime.identity.clone();
        self.dispatch(lifetime.clone(), true, false, move |kernel, state| {
            if state.heard_folder() {
                return Err(Refusal::from(FolderRefusal::RefusedConfirmation).into());
            }
            kernel.hit(Point::Confirm)?;
            applied(kernel.store.confirm_folderless_start(&identity, revision)?)?;
            Ok(())
        })
        .await
    }
}

struct Plan {
    decision: FolderDecision,
    save: Option<FolderStamp>,
    answer_stamp: Option<FolderStamp>,
    revoke: FolderRevoke,
    accepted: bool,
    silence: bool,
}

fn to_stored(stamp: AnswerStamp, usable: bool) -> FolderStamp {
    FolderStamp {
        epoch: stamp.epoch,
        head: stamp.head,
        workdir: stamp.workdir,
        usable,
    }
}

fn mark(epoch: Option<u64>, target: FolderMarkTarget) -> Option<FolderMark> {
    Some(FolderMark {
        answer_epoch: epoch,
        target,
    })
}

impl Plan {
    fn select(ticket: &Ticket, observation: FolderObservation, start: Start) -> Self {
        let value = ticket.row.as_ref().map(|row| &row.value);
        let stored = value.and_then(|value| value.stamp.as_ref());
        let saved = stored.map(|stamp| SavedFolder {
            usable: stamp.usable,
            stamp: AnswerStamp {
                epoch: stamp.epoch,
                head: stamp.head,
                workdir: stamp.workdir.clone(),
            },
        });
        let persisted_minimum = value.map_or(0, |value| value.minimum_epoch);
        let verified_minimum = persisted_minimum.max(ticket.identity.scope.scope_epoch);
        let floor = stored.map_or(verified_minimum, |stamp| verified_minimum.max(stamp.epoch));
        let stored_history = value.map_or(StoredHistory::Unknown, |value| value.history);
        let history = if ticket.heard_folder || stored_history == StoredHistory::Had {
            FolderHistory::HadFolder
        } else if start == Start::New || stored_history == StoredHistory::Never {
            FolderHistory::NeverHadFolder
        } else {
            FolderHistory::Unknown
        };

        let mut minimum = verified_minimum;
        let mut revoke = FolderRevoke::default();
        let mut answer_stamp = None;
        let mut silence = false;
        let mut accepted = false;
        let mut observation = observation;
        match &observation {
            FolderObservation::Live(stamp) | FolderObservation::ParentPending(stamp) => {
                if stamp
                    .workdir
                    .as_deref()
                    .is_some_and(|path| path.to_str().is_none() || is_malformed_workdir(path))
                {
                    observation = FolderObservation::Unverifiable;
                } else if stamp.epoch >= floor {
                    let live = matches!(observation, FolderObservation::Live(_));
                    let answer = to_stored(stamp.clone(), live);
                    let contradiction = stored.is_some_and(|prior| {
                        prior.epoch == answer.epoch && !prior.same_contents(&answer)
                    });
                    if contradiction
                        || (!live && stored.is_some_and(|prior| prior.epoch == answer.epoch))
                    {
                        revoke.mark = mark(Some(answer.epoch), FolderMarkTarget::Any);
                        revoke.heard_folder = answer.workdir.is_some();
                    }
                    accepted = !contradiction;
                    answer_stamp = Some(answer);
                }
            }
            FolderObservation::Ended { epoch } if epoch.is_none_or(|epoch| epoch >= floor) => {
                minimum = minimum.max(epoch.unwrap_or(0));
                revoke.mark = mark(*epoch, FolderMarkTarget::Any);
                accepted = true;
            }
            FolderObservation::Unavailable { ended_epoch } => {
                silence = true;
                if let Some(epoch) = *ended_epoch {
                    minimum = minimum.max(epoch);
                    if stored.map_or(epoch > persisted_minimum, |stamp| stamp.epoch < epoch) {
                        // This is a lower bound, not a dated answer about the current stamp.
                        revoke.mark = mark(None, FolderMarkTarget::OlderThan(epoch));
                    }
                }
            }
            FolderObservation::Ended { .. } | FolderObservation::Unverifiable => (),
        }
        if minimum > persisted_minimum && stored.is_none_or(|stamp| minimum >= stamp.epoch) {
            revoke.minimum_epoch = Some(minimum);
        }
        let selection = select_folder(
            observation,
            saved.as_ref(),
            minimum,
            history,
            start == Start::New,
        );
        let save = answer_stamp
            .as_ref()
            .and(selection.save)
            .map(|saved| to_stored(saved.stamp, saved.usable));
        if ticket.heard_folder
            && (save.is_some()
                || revoke != FolderRevoke::default()
                || (accepted && stored_history != StoredHistory::Had))
        {
            revoke.heard_folder = true;
        }
        Self {
            decision: selection.decision,
            save,
            answer_stamp,
            revoke,
            accepted,
            silence,
        }
    }

    fn may_write(&self) -> bool {
        self.answer_stamp.is_some() || self.revoke != FolderRevoke::default()
    }

    fn heard_folder(&self) -> bool {
        self.revoke.heard_folder
            || self
                .answer_stamp
                .as_ref()
                .is_some_and(|stamp| stamp.workdir.is_some())
    }
}

struct Committed {
    decision: FolderDecision,
    revision: Option<FolderRevision>,
    epoch: u64,
}

impl Kernel {
    fn restrict_after_conflict(
        &self,
        ticket: &Ticket,
        plan: &Plan,
        state: &BindState,
    ) -> Result<Committed, WriteError> {
        match self.record_restriction(ticket, plan, state) {
            Err(WriteError::Storage) => Err(WriteError::Storage),
            Ok(()) | Err(WriteError::Known(_)) => Err(Refusal::Retry.into()),
        }
    }

    fn record_restriction(
        &self,
        ticket: &Ticket,
        plan: &Plan,
        state: &BindState,
    ) -> Result<(), WriteError> {
        let mut revoke = FolderRevoke {
            heard_folder: plan.heard_folder(),
            ..plan.revoke
        };
        if revoke != FolderRevoke::default() || plan.answer_stamp.is_some() {
            self.hit(Point::FallbackRead)?;
            let row = read_row(&self.store, &ticket.identity)?;
            if let Some(answer) = &plan.answer_stamp {
                revoke.minimum_epoch = Some(revoke.minimum_epoch.unwrap_or(0).max(answer.epoch));
                let contradiction = row.and_then(|row| row.value.stamp).is_some_and(|prior| {
                    prior.epoch == answer.epoch && !prior.same_contents(answer)
                });
                let target = if !answer.usable || contradiction {
                    FolderMarkTarget::Any
                } else {
                    FolderMarkTarget::OlderThan(answer.epoch)
                };
                revoke.mark = mark(Some(answer.epoch), target);
            }
            revoke.heard_folder |= state.heard_folder();
            self.hit(Point::Revoke)?;
            applied(
                self.store
                    .revoke_folder_observation(&ticket.identity, revoke)?,
            )?;
        }
        Ok(())
    }

    fn commit(
        &self,
        ticket: &Ticket,
        mut plan: Plan,
        state: &mut BindState,
    ) -> Result<Committed, WriteError> {
        if ticket.generation != state.generation {
            return self.restrict_after_conflict(ticket, &plan, state);
        }

        let expected = ticket.revision();
        let revision = if let Some(stamp) = plan.save.take() {
            self.hit(Point::Compare)?;
            let result = self.store.compare_replace_folder_observation(
                &ticket.identity,
                expected,
                FolderUpdate {
                    minimum_epoch: plan.revoke.minimum_epoch.unwrap_or_else(|| {
                        ticket.row.as_ref().map_or(0, |row| row.value.minimum_epoch)
                    }),
                    stamp: Some(stamp),
                    heard_folder: plan.revoke.heard_folder,
                },
            )?;
            if matches!(
                result,
                FolderWrite::Refused(FolderRefusal::RevisionConflict)
            ) {
                return self.restrict_after_conflict(ticket, &plan, state);
            }
            let revisions = applied(result)?;
            if revisions.before != expected {
                return Err(Refusal::Retry.into());
            }
            revisions.after
        } else if plan.revoke != FolderRevoke::default() {
            self.hit(Point::Revoke)?;
            let revoked = applied(
                self.store
                    .revoke_folder_observation(&ticket.identity, plan.revoke)?,
            )?;
            if revoked.revisions.before != expected || revoked.mark_stale {
                return Err(Refusal::Retry.into());
            }
            revoked.revisions.after
        } else {
            // Matching Live can clear a failure without a write, but only if it still matches.
            let current = read_row(&self.store, &ticket.identity).map_err(Refusal::from)?;
            if revision(current.as_ref()) != expected {
                return self.restrict_after_conflict(ticket, &plan, state);
            }
            expected
        };

        if plan.accepted {
            state.failure = None;
        }
        let decision = if plan.silence && state.failure.is_some() {
            FolderDecision::Wait
        } else {
            plan.decision
        };
        let epoch = plan
            .answer_stamp
            .as_ref()
            .map(|stamp| stamp.epoch)
            .or_else(|| {
                ticket
                    .row
                    .as_ref()
                    .and_then(|row| row.value.stamp.as_ref())
                    .map(|stamp| stamp.epoch)
            })
            .unwrap_or(ticket.identity.scope.scope_epoch);
        Ok(Committed {
            decision,
            revision,
            epoch,
        })
    }

    #[cfg(test)]
    async fn finish(
        &self,
        ticket: Ticket,
        observation: FolderObservation,
        start: Start,
    ) -> Result<Selected, Refusal> {
        self.check_start(ticket, observation, start)
            .await
            .map(|(selected, _)| selected)
            .map_err(|error| match error {
                Refusal::Unusable(_) => Refusal::Missing,
                error => error,
            })
    }

    pub(crate) async fn check_start(
        &self,
        ticket: Ticket,
        observation: FolderObservation,
        start: Start,
    ) -> Result<(Selected, StartPermit), Refusal> {
        let plan = Plan::select(&ticket, observation, start);
        let lifetime = ticket.lifetime.clone();
        let identity = ticket.identity.clone();
        let generation = ticket.generation;
        let committed = self
            .dispatch(
                lifetime.clone(),
                plan.may_write(),
                plan.heard_folder(),
                move |kernel, state| kernel.commit(&ticket, plan, state),
            )
            .await?;

        let (selected, probe) = match committed.decision {
            FolderDecision::Check(path) => {
                let probe = probe_folder(&path).await;
                #[cfg(test)]
                let probe = match &self.probe_hook {
                    Some(hook) => hook(probe).await,
                    None => probe,
                };
                (Selected::Path(path), probe)
            }
            FolderDecision::NoFolderRequired => {
                let revision = committed.revision.ok_or(Refusal::Retry)?;
                (Selected::NoFolderRequired(revision), FolderProbe::Usable)
            }
            FolderDecision::Wait => return Err(Refusal::Wait),
            FolderDecision::Ended { epoch } => return Err(Refusal::Ended { epoch }),
            FolderDecision::Unverifiable => return Err(Refusal::Unverifiable),
        };
        let store = self.store.clone();
        spawn_blocking(move || {
            let lease = lifetime;
            let fence = &lease.shared.fence;
            let mut state = fence.state.lock().expect("folder bind lock poisoned");
            if state.retired {
                return Err(Refusal::Retry);
            }
            let row = read_row(&store, &identity).map_err(|_| Refusal::Retry)?;
            let pending = fence.in_flight.load(Ordering::Acquire);
            state.absorb_abandoned(fence);
            if revision(row.as_ref()) != committed.revision
                || pending != 0
                || state.generation != generation
                || state.failure.is_some()
                || state.uncertain
            {
                return Err(Refusal::Retry);
            }
            match probe {
                FolderProbe::Usable if fence.closing.load(Ordering::Acquire) => Err(Refusal::Retry),
                FolderProbe::Usable => {
                    let permit = StartPermit::insert(lease.clone(), &mut state, committed.epoch);
                    Ok((selected, permit))
                }
                FolderProbe::Missing => match selected {
                    Selected::Path(path) => Err(Refusal::Unusable(PrivateFolder(path))),
                    Selected::NoFolderRequired(_) => unreachable!("no directory was needed"),
                },
                FolderProbe::Unchecked => Err(Refusal::Retry),
            }
        })
        .await
        .map_err(|_| Refusal::Retry)?
    }

    /// Remember the epoch without trying to open a directory. The caller may only
    /// return a head once any older permits have finished applying their starts.
    pub(crate) async fn hear_owner(
        &self,
        ticket: Ticket,
        stamp: AnswerStamp,
    ) -> Result<(), Refusal> {
        let plan = Plan::select(&ticket, FolderObservation::Live(stamp), Start::Existing);
        let accepted = plan.accepted;
        let lifetime = ticket.lifetime.clone();
        self.dispatch(
            lifetime,
            plan.may_write(),
            plan.heard_folder(),
            move |kernel, state| {
                kernel.commit(&ticket, plan, state)?;
                if !accepted {
                    return Err(Refusal::Unverifiable.into());
                }
                Ok(())
            },
        )
        .await
    }
}

#[cfg(test)]
mod failure_tests;
#[cfg(test)]
mod permit_tests;
#[cfg(test)]
mod race_tests;
#[cfg(test)]
mod retirement_tests;
#[cfg(test)]
mod tests;
