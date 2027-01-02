use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use broca_core::LeaseHandle;
use broca_protocol::BindPrincipal;
use broca_session_loop::note_owner_bind;
use broca_session_loop::session_payer::{ClosedPayerObservation, PayerObservationDecision};
use broca_session_store::record::BillingBinding;
use tokio::sync::{oneshot, OwnedMutexGuard};
use tokio::time::{sleep_until, Instant};
use tokio_util::sync::{CancellationToken, DropGuard};

use super::{
    exact_key, ClosedBindAuthorization, ClosedOwnerRead, ClosedOwnerSession, RetentionDeadline,
};
use crate::registry::{Inner, LineageKey, LineageRegistry};
use crate::session_cmd::{OwnerPayerObservation, OwnerPayerReply};
use crate::{closed_view_load, store_open::closed_payer};
#[cfg(all(test, feature = "test-clock"))]
use closed_payer::Probe;

#[derive(Clone, Copy)]
struct Window {
    deadline: Instant,
    expires_at_ms: Option<u64>,
}

impl Window {
    fn new(deadline: Instant, expires_at_ms: Option<u64>) -> Self {
        let now = Instant::now();
        let expiry = expires_at_ms.and_then(|expiry| {
            let wall = SystemTime::now().duration_since(UNIX_EPOCH).ok()?;
            now.checked_add(Duration::from_millis(expiry).saturating_sub(wall))
        });
        Self {
            deadline: expiry.map_or(deadline, |expiry| expiry.min(deadline)),
            expires_at_ms,
        }
    }

    fn is_live(self) -> bool {
        Instant::now() < self.deadline
            && self.expires_at_ms.is_none_or(|expiry| {
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .is_ok_and(|now| now < Duration::from_millis(expiry))
            })
    }
}

/// A one-shot, registry-local permission to try publication, not authority to spend.
#[doc(hidden)]
#[must_use]
pub struct ClosedBindPublication {
    authorization: Arc<ClosedBindAuthorization>,
    cancel: CancellationToken,
    window: Window,
    proof: Option<Proof>,
}

struct Proof {
    ready: Arc<Mutex<bool>>,
    status: OwnerPayerReply,
    release: oneshot::Receiver<()>,
    // Dropping the completion (including after publication) tells the task to release its guards.
    waiter: DropGuard,
}

impl ClosedBindPublication {
    /// The result to acknowledge only if checked publication and guard release both succeed.
    #[doc(hidden)]
    pub fn payer_status(&self) -> Option<OwnerPayerReply> {
        self.proof.as_ref().map(|proof| proof.status)
    }
}

/// Non-owning acknowledgement that the task dropped its lease and then its cut gate.
#[doc(hidden)]
#[must_use]
pub struct ClosedBindRelease(Option<oneshot::Receiver<()>>);

impl ClosedBindRelease {
    #[doc(hidden)]
    pub async fn wait(self) -> Result<(), OwnerPayerReply> {
        if let Some(released) = self.0 {
            released.await.map_err(|_| OwnerPayerReply::LocalFailure)?;
        }
        Ok(())
    }
}

impl LineageRegistry {
    #[cfg(all(test, feature = "test-clock"))]
    pub(crate) fn closed_payer_gate_held_for_test(&self, key: &LineageKey) -> bool {
        self.cut_gate(key).try_lock_owned().is_err()
    }

    #[cfg(all(test, feature = "test-clock"))]
    pub(crate) fn hold_cut_gate_for_test(&self, key: &LineageKey) -> OwnedMutexGuard<()> {
        self.cut_gate(key).try_lock_owned().unwrap()
    }

    /// Even without a payer comparison, check at publication that the registry slot stayed
    /// empty and the bind was neither cancelled nor past its deadline.
    #[doc(hidden)]
    pub fn prepare_closed_bind_without_observation(
        &self,
        authorization: ClosedBindAuthorization,
        deadline: Instant,
        expires_at_ms: Option<u64>,
        cancel: CancellationToken,
    ) -> Result<ClosedBindPublication, OwnerPayerReply> {
        let window = Window::new(deadline, expires_at_ms);
        if authorization.refusal().is_some()
            || !authorization.read().needs_no_observation()
            || !authorization.target().belongs_to(self)
        {
            return Err(OwnerPayerReply::Refused);
        }
        if !window.is_live() || cancel.is_cancelled() {
            return Err(OwnerPayerReply::NotAccepted);
        }
        Ok(ClosedBindPublication {
            authorization: Arc::new(authorization),
            cancel,
            window,
            proof: None,
        })
    }

    /// The callback may only insert the route and return the entry it replaced. The entry and
    /// the claim are released outside the slots lock, and the callback never awaits or does I/O.
    #[doc(hidden)]
    pub fn publish_closed_bind<T>(
        &self,
        publication: ClosedBindPublication,
        insert: impl FnOnce() -> T,
    ) -> Result<(T, ClosedBindRelease), OwnerPayerReply> {
        let target = publication.authorization.target();
        if !target.belongs_to(self) {
            return Err(OwnerPayerReply::Refused);
        }

        // On unwind, unlock the registry before releasing the claimed proof back to its task.
        let claim;
        let slots = self.inner.slots.lock().unwrap();
        if publication.cancel.is_cancelled()
            || !publication.window.is_live()
            || !target.is_current_in(&slots)
        {
            return Err(OwnerPayerReply::NotAccepted);
        }
        claim = if let Some(proof) = &publication.proof {
            if self.inner.stopping.is_cancelled() {
                return Err(OwnerPayerReply::NotAccepted);
            }
            #[cfg(all(test, feature = "test-clock"))]
            if let Some(runtime) = self.store_runtime() {
                runtime.closed_payer_test.reach_cut(Probe::BeforeProofClaim);
            }
            let mut ready = proof.ready.lock().unwrap();
            // Cancellation or expiry can let the task release its guards after the bind's
            // liveness check. The claim must still be available at the time we take it.
            if !*ready {
                return Err(OwnerPayerReply::NotAccepted);
            }
            *ready = false;
            Some(ready)
        } else {
            None
        };
        // A callback that unwinds must not poison either lock or strand the guards.
        let replaced = std::panic::catch_unwind(std::panic::AssertUnwindSafe(insert));
        drop(slots);
        drop(claim);
        let release = publication.proof.map(|proof| {
            drop(proof.waiter);
            proof.release
        });
        match replaced {
            Ok(replaced) => Ok((replaced, ClosedBindRelease(release))),
            Err(panic) => std::panic::resume_unwind(panic),
        }
    }

    /// Authenticate and confirm an observation without dispatching to an actor. A refused
    /// waiter does not abort accepted work or release guards that still protect disk I/O.
    #[doc(hidden)]
    pub async fn observe_closed_owner_payer(
        &self,
        authorization: ClosedBindAuthorization,
        request: OwnerPayerObservation,
        expires_at_ms: Option<u64>,
        cancel: CancellationToken,
    ) -> Result<ClosedBindPublication, OwnerPayerReply> {
        let target = authorization.target();
        let stored = authorization.stored().ok_or(OwnerPayerReply::Refused)?;
        if !target.belongs_to(self)
            || authorization.refusal().is_some()
            || authorization.read() != ClosedOwnerRead::SameOwner
            || !exact_key(target.key(), &request.identity)
            || stored.session_id() != request.session_id
            || stored.owner_lost()
            || stored.frozen()
            || stored.awaiting_admission()
            || !matches!(request.principal, BindPrincipal::Reserved { .. })
            || !stored
                .ownership()
                .scope
                .as_ref()
                .is_some_and(|scope| scope.owner == request.principal)
        {
            note_owner_bind!(
                "closed eligibility",
                (
                    stored.owner_lost(),
                    stored.frozen(),
                    stored.awaiting_admission(),
                ),
            );
            return Err(OwnerPayerReply::Refused);
        }

        let observation =
            ClosedPayerObservation::before_planning(request.observation, expires_at_ms)
                .ok_or(OwnerPayerReply::NotAccepted)?;
        let window = Window::new(observation.deadline(), expires_at_ms);
        let gone = CancellationToken::new();
        let waiter = gone.clone().drop_guard();
        let wait = Wait {
            window,
            cancel: cancel.clone(),
            gone,
            stop: self.stopping_signal(),
        };
        if !wait.is_live() || !target.is_current(self) {
            return Err(OwnerPayerReply::NotAccepted);
        }
        let runtime = self.store_runtime().ok_or(OwnerPayerReply::Refused)?;
        let authorization = Arc::new(authorization);
        let work = Work {
            registry: self.clone(),
            runtime,
            authorization: authorization.clone(),
            wait: wait.clone(),
        };
        let (reply, answer) = oneshot::channel();
        tokio::spawn(work.run(observation, request.presented, reply));
        let ready = tokio::select! {
            biased;
            () = wait.ended() => return Err(OwnerPayerReply::NotAccepted),
            result = answer => result.map_err(|_| OwnerPayerReply::LocalFailure)??,
        };
        Ok(ClosedBindPublication {
            authorization,
            cancel,
            window,
            proof: Some(Proof {
                ready: ready.claim,
                status: ready.status,
                release: ready.release,
                waiter,
            }),
        })
    }
}

#[derive(Clone)]
struct Wait {
    window: Window,
    cancel: CancellationToken,
    gone: CancellationToken,
    stop: CancellationToken,
}

impl Wait {
    fn is_live(&self) -> bool {
        self.window.is_live()
            && !self.cancel.is_cancelled()
            && !self.gone.is_cancelled()
            && !self.stop.is_cancelled()
    }

    async fn ended(&self) {
        tokio::select! {
            () = self.stop.cancelled() => {},
            () = self.cancel.cancelled() => {},
            () = self.gone.cancelled() => {},
            () = sleep_until(self.window.deadline) => {},
        }
    }
}

struct Ready {
    claim: Arc<Mutex<bool>>,
    status: OwnerPayerReply,
    release: oneshot::Receiver<()>,
}

struct Work {
    registry: LineageRegistry,
    runtime: Arc<crate::store_open::StoreRuntime>,
    authorization: Arc<ClosedBindAuthorization>,
    wait: Wait,
}

impl Work {
    fn key(&self) -> &LineageKey {
        self.authorization.target().key()
    }

    fn stored(&self) -> &ClosedOwnerSession {
        self.authorization
            .stored()
            .expect("same-owner authorization has stored facts")
    }

    async fn run(
        self,
        observation: ClosedPayerObservation,
        presented: broca_protocol::BindScope,
        reply: oneshot::Sender<Result<Ready, OwnerPayerReply>>,
    ) {
        #[cfg(all(test, feature = "test-clock"))]
        self.runtime.closed_payer_test.probe(Probe::OwnedTask);
        match self.confirm(observation, &presented).await {
            Ok((guards, status)) => {
                let claim = Arc::new(Mutex::new(true));
                let (released, release) = oneshot::channel();
                if reply
                    .send(Ok(Ready {
                        claim: claim.clone(),
                        status,
                        release,
                    }))
                    .is_ok()
                {
                    self.wait.ended().await;
                }
                // A publisher may still be inside its insertion. Wait for the claim, not the
                // frame loop, before allowing another owner to use the guards.
                #[cfg(all(test, feature = "test-clock"))]
                self.runtime
                    .closed_payer_test
                    .reach_cut(Probe::BeforeProofRelease);
                closed_payer::blocking(|| *claim.lock().unwrap() = false);
                #[cfg(all(test, feature = "test-clock"))]
                self.runtime
                    .closed_payer_test
                    .reach_cut(Probe::DroppingProofGuards);
                drop(guards);
                #[cfg(all(test, feature = "test-clock"))]
                self.runtime
                    .closed_payer_test
                    .reach_cut(Probe::ProofGuardsReleased);
                let _ = released.send(());
            }
            Err(status) => {
                let _ = reply.send(Err(status));
            }
        }
        #[cfg(all(test, feature = "test-clock"))]
        self.runtime
            .closed_payer_test
            .reach_cut(Probe::OwnedTaskFinished);
    }

    async fn confirm(
        &self,
        observation: ClosedPayerObservation,
        presented: &broca_protocol::BindScope,
    ) -> Result<(Guards, OwnerPayerReply), OwnerPayerReply> {
        let addr = broca_session_store::backend::SessionAddr(broca_core::session_addr(self.key()));
        if !self.wait.is_live() {
            return Err(OwnerPayerReply::NotAccepted);
        }
        closed_payer::blocking(|| self.runtime.refuse_left(&addr))
            .map_err(|_| closed_refusal("left check"))?;
        if !self.wait.is_live() || !observation.is_live() {
            return Err(OwnerPayerReply::NotAccepted);
        }
        let stored = self.stored();
        #[cfg(all(test, feature = "test-clock"))]
        self.runtime.closed_payer_test.probe(Probe::Decision);
        let (status, binding) = match observation.plan(
            presented,
            stored.ownership().scope.as_ref(),
            stored.binding(),
            stored.episodes(),
        ) {
            Ok(PayerObservationDecision::Planned { status, binding }) => (status.into(), binding),
            Ok(PayerObservationDecision::Immediate(status)) => {
                note_owner_bind!(
                    "closed comparison",
                    (
                        presented.scope.scope_epoch,
                        stored
                            .ownership()
                            .scope
                            .as_ref()
                            .map(|scope| scope.scope_epoch),
                        stored.binding().is_some_and(BillingBinding::changed),
                    ),
                );
                return Err(status.into());
            }
            Err(_) => return Err(closed_refusal("comparison plan")),
        };
        let load = if binding.is_some() {
            let slot = tokio::select! {
                biased;
                () = self.wait.ended() => return Err(OwnerPayerReply::NotAccepted),
                slot = closed_view_load::acquire("", "closed_payer") => slot,
            };
            #[cfg(all(test, feature = "test-clock"))]
            self.runtime.closed_payer_test.probe(Probe::WriteSlot);
            Some(slot)
        } else if stored.complete_tail() {
            None
        } else {
            return Err(closed_refusal("complete history tail"));
        };

        #[cfg(all(test, feature = "test-clock"))]
        closed_payer::blocking(|| {
            self.runtime
                .closed_payer_test
                .reach_cut(Probe::BeforeRegister)
        });
        let attempt = self.register()?;
        let gate = self
            .registry
            .cut_gate(self.key())
            .try_lock_owned()
            .map_err(|_| OwnerPayerReply::NotAccepted)?;
        let mut guards = Guards {
            lease: None,
            _gate: gate,
            _attempt: attempt,
            #[cfg(all(test, feature = "test-clock"))]
            runtime: self.runtime.clone(),
        };
        #[cfg(all(test, feature = "test-clock"))]
        self.runtime.closed_payer_test.probe(Probe::Gate);
        if !self.wait.is_live() || !self.authorization.target().is_current(&self.registry) {
            return Err(OwnerPayerReply::NotAccepted);
        }

        let head = closed_payer::io(async {
            guards.lease = Some(
                self.registry
                    .try_recovery_lease(self.key())
                    .ok_or(OwnerPayerReply::NotAccepted)?,
            );
            #[cfg(all(test, feature = "test-clock"))]
            self.runtime.closed_payer_test.probe(Probe::Lease);
            // Use the same write check as an opener: it refuses a left or moving chat, or a
            // name held for a restore. Any head it reads is separate from the guarded proof.
            self.registry
                .check_move(self.key(), true)
                .map_err(|_| closed_refusal("move check"))?;
            closed_payer::HeadProof::read(&self.runtime, self.key(), addr, stored)
                .await
                .ok_or_else(|| closed_refusal("head proof"))
        })
        .await?;
        // Acceptance transfers all the inputs and guards into work that ignores the waiter.
        // No writer or barrier can run unless this final check linearizes before stop or opening.
        let accepted = {
            let slots = self.registry.inner.slots.lock().unwrap();
            if !self.wait.is_live()
                || !observation.is_live()
                || !self.authorization.target().is_current_in(&slots)
            {
                return Err(OwnerPayerReply::NotAccepted);
            }
            self.retention_allows()?;
            Accepted {
                guards,
                head,
                write: binding.zip(load),
            }
        };
        accepted.finish(self, status).await
    }

    fn retention_check(&self) -> Result<(), RetentionVeto> {
        let stored = self.stored();
        let now = || {
            self.registry
                .inner
                .retention
                .get()
                .map(|retention| retention.clock.now_ms())
        };
        retention_check(stored.deadline(), stored.retention_clock_believed(), now)
    }

    fn retention_allows(&self) -> Result<(), OwnerPayerReply> {
        self.retention_check().map_err(|veto| {
            note_owner_bind!("retention deadline", veto.label());
            match veto {
                RetentionVeto::Unknown | RetentionVeto::Clock => OwnerPayerReply::Refused,
                RetentionVeto::Expired(at_ms) => self.stored().retention_expiry_reply(at_ms),
            }
        })
    }

    fn register(&self) -> Result<Attempt, OwnerPayerReply> {
        let slots = self.registry.inner.slots.lock().unwrap();
        if !self.wait.is_live() || !self.authorization.target().is_current_in(&slots) {
            return Err(OwnerPayerReply::NotAccepted);
        }
        self.registry
            .inner
            .closed_payer_attempts
            .lock()
            .unwrap()
            .active += 1;
        Ok(Attempt(self.registry.inner.clone()))
    }
}

fn closed_refusal(check: &'static str) -> OwnerPayerReply {
    note_owner_bind!("closed local check", check);
    OwnerPayerReply::Refused
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RetentionVeto {
    Unknown,
    Clock,
    Expired(u64),
}

impl RetentionVeto {
    fn label(self) -> &'static str {
        match self {
            Self::Unknown => "Unknown",
            Self::Clock => "Clock",
            Self::Expired(_) => "Expired",
        }
    }
}

fn retention_check(
    deadline: RetentionDeadline,
    believed: Option<bool>,
    now: impl FnOnce() -> Option<u64>,
) -> Result<(), RetentionVeto> {
    match deadline {
        RetentionDeadline::None => Ok(()),
        RetentionDeadline::Unknown => Err(RetentionVeto::Unknown),
        RetentionDeadline::At { at_ms, released } => {
            let now = now().ok_or(RetentionVeto::Clock)?;
            if now < at_ms || (!released && believed == Some(false)) {
                Ok(())
            } else {
                Err(RetentionVeto::Expired(at_ms))
            }
        }
    }
}

struct Accepted {
    guards: Guards,
    head: closed_payer::HeadProof,
    write: Option<(BillingBinding, closed_view_load::Slot)>,
}

impl Accepted {
    async fn finish(
        self,
        work: &Work,
        status: OwnerPayerReply,
    ) -> Result<(Guards, OwnerPayerReply), OwnerPayerReply> {
        let Self {
            guards,
            head,
            write,
        } = self;
        closed_payer::io(async {
            match write {
                Some((binding, slot)) => {
                    head.write(&work.runtime, work.stored(), binding, slot, || {
                        work.retention_allows()
                    })
                    .await
                }
                None => {
                    head.confirm(&work.runtime, status == OwnerPayerReply::Locked)
                        .await
                }
            }
        })
        .await?;
        Ok((guards, status))
    }
}

struct Guards {
    lease: Option<Box<dyn LeaseHandle>>,
    _gate: OwnedMutexGuard<()>,
    _attempt: Attempt,
    #[cfg(all(test, feature = "test-clock"))]
    runtime: Arc<crate::store_open::StoreRuntime>,
}

impl Drop for Guards {
    fn drop(&mut self) {
        // The lease handle may do I/O on drop. Leave the gate held until that work returns.
        closed_payer::blocking(|| {
            #[cfg(all(test, feature = "test-clock"))]
            if self.lease.is_some() {
                self.runtime.closed_payer_test.probe(Probe::ReleaseLease);
            }
            drop(self.lease.take());
        });
    }
}

#[derive(Default)]
pub(in crate::registry) struct Attempts {
    active: usize,
    last_release: Option<Instant>,
}

impl Attempts {
    pub(in crate::registry) fn pending_at(&self, deadline: Instant) -> bool {
        self.active > 0 || self.last_release.is_some_and(|last| last >= deadline)
    }
}

struct Attempt(Arc<Inner>);

impl Drop for Attempt {
    fn drop(&mut self) {
        let mut attempts = self.0.closed_payer_attempts.lock().unwrap();
        attempts.active -= 1;
        // Remember the last completion, so a release just after the bound cannot turn a missed
        // deadline into a clean shutdown merely by beating the next poll.
        attempts.last_release = Some(Instant::now());
    }
}
