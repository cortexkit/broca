//! A linked run's final payer check, separate from its ordinary writer requests.

use std::fmt;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Weak};

use broca_core::payer_observation::PayerObservation;
use broca_protocol::SessionScope;
use broca_session_store::codec::hex;
use broca_session_store::fold::operations::Operations;
use broca_session_store::head::SessionTriple;
use broca_session_store::session::{PayerValidityToken, SessionError};
use tokio::sync::{mpsc, oneshot, OwnedSemaphorePermit, Semaphore};
use tokio::time::{timeout_at, Instant};

use super::{ActorWriter, Reply, Request, RunLink};
use crate::session_payer::{decide_accepted_handoff, PayerDecision};
use crate::spend_limit::PayerObservationSource;
use crate::Writer;

/// A withheld provider send. A local failure is not evidence that the payer changed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PayerRefusal {
    OwnerChanged,
    ParentPending,
    NoUsableAnswer,
    ScopeEnded,
    ParentEnded,
    LocalFailure,
}

/// Access to one armed run's payer check, without ownership of either end of the run.
pub struct PayerHandle {
    identity: Arc<Identity>,
    sender: mpsc::WeakSender<Queued>,
    lifetimes: Lifetimes,
    admission: Arc<Semaphore>,
}

impl fmt::Debug for PayerHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("PayerHandle(..)")
    }
}

/// Single-use permission checked synchronously just before a physical send.
#[must_use]
pub struct PayerClaim {
    validity: PayerValidityToken,
    lifetimes: Lifetimes,
    deadline: Instant,
    #[cfg(all(debug_assertions, feature = "test-hooks"))]
    pub(crate) evidence: Option<crate::billing_evidence::PhysicalSend>,
}

impl fmt::Debug for PayerClaim {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("PayerClaim(..)")
    }
}

impl PayerClaim {
    /// Once the send wins this check, a later revocation cannot take it back.
    pub fn claim(self) -> Result<(), PayerRefusal> {
        if Instant::now() < self.deadline && self.lifetimes.live() && self.validity.is_valid() {
            Ok(())
        } else {
            Err(PayerRefusal::LocalFailure)
        }
    }
}

impl PayerHandle {
    /// Observe the session scope outside the actor, then submit exactly one timely answer.
    pub async fn prepare<O: PayerObservationSource + Sync>(
        &self,
        source: &O,
        deadline: Instant,
    ) -> Result<PayerClaim, PayerRefusal> {
        use PayerRefusal::LocalFailure;

        let open = || Instant::now() < deadline && self.lifetimes.live();
        if !open() {
            return Err(LocalFailure);
        }
        let permit = timeout_at(deadline, Arc::clone(&self.admission).acquire_owned())
            .await
            .map_err(|_| LocalFailure)?
            .map_err(|_| LocalFailure)?;
        if !open() {
            return Err(LocalFailure);
        }
        let observation = timeout_at(deadline, source.observe(&self.identity.scope, deadline))
            .await
            .map_err(|_| PayerRefusal::NoUsableAnswer)?;
        if !open() {
            return Err(LocalFailure);
        }
        let (reply, answer) = oneshot::channel();
        self.sender
            .upgrade()
            .ok_or(LocalFailure)?
            .try_send((
                Decision {
                    identity: Arc::clone(&self.identity),
                    lifetimes: self.lifetimes.clone(),
                    observation,
                    deadline,
                    reply,
                },
                permit,
            ))
            .map_err(|_| LocalFailure)?;
        // The temporary sender is gone. From here on, expiry or cancellation only abandons
        // the reply; the actor still compares the accepted observation.
        let result = timeout_at(deadline, answer)
            .await
            .map_err(|_| LocalFailure)?
            .map_err(|_| LocalFailure)?;
        if Instant::now() >= deadline {
            return Err(LocalFailure);
        }
        result
    }
}

struct Identity {
    triple: SessionTriple,
    session_id: String,
    scope: SessionScope,
    run_id: String,
}

type DecisionReply = Result<PayerClaim, PayerRefusal>;
type Queued = (Decision, OwnedSemaphorePermit);

pub struct Decision {
    identity: Arc<Identity>,
    lifetimes: Lifetimes,
    observation: PayerObservation,
    deadline: Instant,
    reply: oneshot::Sender<DecisionReply>,
}

const PENDING: u8 = 0;
const LIVE: u8 = 1;
const CLOSED: u8 = 2;

/// The unique owner invalidates the witness even if a concurrent check has upgraded a weak ref.
struct Lifetime(Arc<AtomicU8>);

impl Lifetime {
    fn new(state: u8) -> Self {
        Self(Arc::new(AtomicU8::new(state)))
    }

    fn close(&self) {
        self.0.store(CLOSED, Ordering::Release);
    }
}

#[derive(Clone)]
struct Lifetimes {
    writer: Weak<AtomicU8>,
    link: Weak<AtomicU8>,
}

impl Lifetimes {
    fn live(&self) -> bool {
        [&self.writer, &self.link].iter().all(|witness| {
            witness
                .upgrade()
                .is_some_and(|state| state.load(Ordering::Acquire) == LIVE)
        })
    }
}

pub struct WriterLane {
    sender: mpsc::Sender<Queued>,
    owner: Lifetime,
    link: Weak<AtomicU8>,
    admission: Arc<Semaphore>,
}

impl Drop for WriterLane {
    fn drop(&mut self) {
        self.owner.close();
        self.admission.close();
    }
}

pub(super) struct LinkLane {
    receiver: Option<mpsc::Receiver<Queued>>,
    owner: Lifetime,
    admission: Arc<Semaphore>,
}

impl LinkLane {
    fn close(&mut self) {
        self.owner.close();
        if let Some(receiver) = &mut self.receiver {
            receiver.close();
        }
        self.admission.close();
    }

    fn orphaned(&self) -> bool {
        self.owner.0.load(Ordering::Acquire) == PENDING
            && self.receiver.as_ref().is_none_or(mpsc::Receiver::is_closed)
    }

    async fn take(&mut self) -> Option<Decision> {
        if let Some((decision, permit)) = self.receiver.as_mut()?.recv().await {
            drop(permit);
            Some(decision)
        } else {
            self.receiver = None;
            None
        }
    }
}

impl Drop for LinkLane {
    fn drop(&mut self) {
        self.close();
    }
}

fn already_armed() -> SessionError {
    SessionError::BillingBindingRefused("the run's payer check is already armed")
}

impl ActorWriter {
    /// Arm the separate payer channel before constructing a linked run's client.
    pub async fn arm_payer_lane(&mut self) -> Result<(), SessionError> {
        if self.payer.is_some() {
            return Err(already_armed());
        }
        let lane = self.ask(|reply| Request::ArmPayer { reply }).await?;
        // No await separates taking the reply from accepting the lane. A dropped reply instead
        // drops its sender, and the link can replace that unopened lane on the next arm.
        lane.link
            .upgrade()
            .ok_or(SessionError::OwnerGone)?
            .compare_exchange(PENDING, LIVE, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| SessionError::OwnerGone)?;
        self.payer = Some(lane);
        Ok(())
    }

    /// Bind the armed lane to an already authorized session triple, session scope and active run.
    pub fn payer_handle(
        &self,
        triple: SessionTriple,
        scope: SessionScope,
        run_id: String,
    ) -> Result<PayerHandle, PayerRefusal> {
        let lane = self.payer.as_ref().ok_or(PayerRefusal::LocalFailure)?;
        let lifetimes = Lifetimes {
            writer: Arc::downgrade(&lane.owner.0),
            link: lane.link.clone(),
        };
        if !lifetimes.live() {
            return Err(PayerRefusal::LocalFailure);
        }
        Ok(PayerHandle {
            identity: Arc::new(Identity {
                triple,
                session_id: self.session_id.clone(),
                scope,
                run_id,
            }),
            sender: lane.sender.downgrade(),
            lifetimes,
            admission: Arc::clone(&lane.admission),
        })
    }
}

impl RunLink {
    pub(super) async fn serve_payer_arm<W: Writer>(
        &mut self,
        writer: &W,
        reply: Reply<Box<WriterLane>>,
    ) {
        if self.payer.as_ref().is_some_and(|lane| !lane.orphaned()) {
            let _ = reply.send(Err(already_armed()));
            return;
        }
        self.payer = None;
        if reply.is_closed() {
            return;
        }
        match writer.writer_snapshot().await {
            Ok(snapshot) if snapshot.binding.is_some() => (),
            Ok(_) => {
                let _ = reply.send(Err(SessionError::BillingBindingRefused(
                    "the session has no recorded billing binding",
                )));
                return;
            }
            Err(error) => {
                let _ = reply.send(Err(error));
                return;
            }
        }

        let admission = Arc::new(Semaphore::new(1));
        let (sender, receiver) = mpsc::channel(1);
        let lane = Box::new(LinkLane {
            receiver: Some(receiver),
            owner: Lifetime::new(PENDING),
            admission: Arc::clone(&admission),
        });
        if reply
            .send(Ok(Box::new(WriterLane {
                sender,
                owner: Lifetime::new(LIVE),
                link: Arc::downgrade(&lane.owner.0),
                admission,
            })))
            .is_ok()
        {
            self.payer = Some(lane);
        }
    }

    pub(super) async fn next_with_payer(&mut self) -> Option<Request> {
        if let Some(lane) = self.payer.as_mut().filter(|lane| lane.receiver.is_some()) {
            tokio::select! {
                decision = lane.take() => {
                    if let Some(decision) = decision {
                        return Some(Request::PayerDecision(decision));
                    }
                    if lane.orphaned() {
                        self.payer = None;
                    }
                }
                request = self.requests.recv() => {
                    if request.is_some() {
                        return request;
                    }
                    lane.close();
                    // Closing rejects new submissions but preserves a racing try_send that
                    // already took the slot. There are no reservations held across a lookup.
                    return lane.take().await.map(Request::PayerDecision);
                }
            }
        }
        self.requests.recv().await
    }

    /// Withhold all claims and close admission. Returns whether there is a receiver to drain.
    pub fn close_payer_lane(&mut self) -> bool {
        let Some(lane) = &mut self.payer else {
            return false;
        };
        lane.close();
        lane.receiver.is_some()
    }

    /// Runtime cancellation leaves the run untouched, including any queued payer observation.
    pub fn discard_payer_lane(&mut self) {
        self.close_payer_lane();
        if let Some(lane) = &mut self.payer {
            lane.receiver = None;
        }
    }

    /// Compare only observations already accepted at closure, granting no claims.
    pub async fn drain_payer_lane<W: Writer>(&mut self, writer: &mut W) {
        self.close_payer_lane();
        while let Some(lane) = &mut self.payer {
            let Some(decision) = lane.take().await else {
                break;
            };
            self.serve_payer_decision(writer, decision, true).await;
        }
    }

    // The return value asks the ordinary serve path to drain a lane closed by a storage error.
    pub(super) async fn serve_payer_decision<W: Writer>(
        &mut self,
        writer: &mut W,
        decision: Decision,
        draining: bool,
    ) -> bool {
        let Decision {
            identity,
            lifetimes,
            observation,
            deadline,
            reply,
        } = decision;
        let result = self.compare(writer, &identity, observation).await;
        let failed = result.is_err();
        let answer = match result {
            Err(_) => {
                self.close_payer_lane();
                Err(PayerRefusal::LocalFailure)
            }
            Ok(PayerDecision::Changed) => Err(PayerRefusal::OwnerChanged),
            Ok(PayerDecision::ParentPending) => Err(PayerRefusal::ParentPending),
            Ok(PayerDecision::Uncertain | PayerDecision::Unverified | PayerDecision::Expired) => {
                Err(PayerRefusal::NoUsableAnswer)
            }
            Ok(PayerDecision::ScopeEnded) => Err(PayerRefusal::ScopeEnded),
            Ok(PayerDecision::ParentEnded) => Err(PayerRefusal::ParentEnded),
            Ok(PayerDecision::Linked(_permit))
                if eligible(writer.operations(), &identity.run_id)
                    && !draining
                    && Instant::now() < deadline
                    && lifetimes.live() =>
            {
                writer
                    .issue_payer_validity_token()
                    .map(|validity| PayerClaim {
                        validity,
                        lifetimes,
                        deadline,
                        #[cfg(all(debug_assertions, feature = "test-hooks"))]
                        evidence: crate::billing_evidence::physical_send(
                            &identity.run_id,
                            writer.operations(),
                            _permit.payer(),
                        ),
                    })
                    .ok_or(PayerRefusal::LocalFailure)
            }
            Ok(_) => Err(PayerRefusal::LocalFailure),
        };
        let _ = reply.send(answer);
        failed
    }

    async fn compare<W: Writer>(
        &mut self,
        writer: &mut W,
        identity: &Identity,
        observation: PayerObservation,
    ) -> Result<PayerDecision, SessionError> {
        let snapshot = writer.writer_snapshot().await?;
        if snapshot.triple != identity.triple || hex(&snapshot.session_id.0) != identity.session_id
        {
            return Ok(PayerDecision::ScopeMismatch);
        }
        // The lane was armed for a chat with a payer on record, so this is another copy of it.
        // Asking again, as after a missing answer, wouldn't help.
        let Some(binding) = snapshot.binding else {
            return Ok(PayerDecision::ScopeMismatch);
        };
        if binding.changed() {
            return Ok(PayerDecision::Changed);
        }
        decide_accepted_handoff(writer, &identity.scope, observation, |first, records| {
            self.note_own(first, records);
        })
        .await
    }
}

fn eligible(operations: &Operations, run_id: &str) -> bool {
    operations.run_going
        && operations.harness_freeze.is_none()
        && !operations.session_hold().is_some_and(|hold| hold.on)
        && operations.released_at_ms.is_none()
        && operations.open_change.is_none()
        && operations.run.as_ref().is_some_and(|run| {
            run.run_id == run_id
                && !run.seeded
                && run.finished.is_none()
                && run.paused.is_none()
                && run.cancel.is_none()
                && run.hard_stopped.is_none()
        })
}

#[cfg(test)]
mod tests;
