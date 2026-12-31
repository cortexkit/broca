//! Read-only confirmation that a checked spending candidate still names the session's payer.

use std::future::Future;
use std::pin::Pin;

use broca_session_store::codec::Id128;
use broca_session_store::head::SessionTriple;
use broca_session_store::record::BillingBinding;
use broca_session_store::session::SessionError;
use cortexkit_role_llm_runner::BillingOwner;
use tokio::sync::oneshot;
use tokio::time::Instant;

use crate::shared::ActorWriter;
use crate::Writer;

#[path = "session_payer.rs"]
pub mod session_payer;

/// A synchronized read of the writer's actual session, not the run's copy of its folds.
pub struct WriterSnapshot {
    pub triple: SessionTriple,
    pub session_id: Id128,
    /// The stored value, including any value that cannot be decoded as a session scope.
    pub recorded_scope: Option<serde_json::Value>,
    pub binding: Option<BillingBinding>,
}

/// A candidate for one checked spending question, not permission to dispatch a model call.
/// A checked operation takes ownership and borrows it only to confirm its own submission.
pub struct PayerPermit {
    triple: SessionTriple,
    session_id: Id128,
    recorded_scope: Option<serde_json::Value>,
    payer: BillingOwner,
    deadline: Instant,
}

impl PayerPermit {
    pub fn triple(&self) -> &SessionTriple {
        &self.triple
    }

    pub fn payer(&self) -> &BillingOwner {
        &self.payer
    }

    pub fn deadline(&self) -> Instant {
        self.deadline
    }

    fn check(&self, snapshot: &WriterSnapshot) -> Result<(), ConfirmationRefusal> {
        if snapshot.triple != self.triple || snapshot.session_id != self.session_id {
            return Err(ConfirmationRefusal::Mismatch);
        }
        let binding = snapshot
            .binding
            .as_ref()
            .ok_or(ConfirmationRefusal::Mismatch)?;
        if binding.changed() {
            return Err(ConfirmationRefusal::Changed);
        }
        if snapshot.recorded_scope != self.recorded_scope || billing_owner(binding) != self.payer {
            return Err(ConfirmationRefusal::Mismatch);
        }
        if Instant::now() >= self.deadline {
            return Err(ConfirmationRefusal::Expired);
        }
        Ok(())
    }
}

fn billing_owner(binding: &BillingBinding) -> BillingOwner {
    BillingOwner::from_stamp(
        binding.agent_id(),
        None,
        binding.project_id(),
        binding.billed_to_parent(),
    )
}

/// No spending question may be sent on these results; none is a budget owner outage.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConfirmationRefusal {
    Changed,
    Unavailable,
    Poisoned,
    Mismatch,
    Expired,
}

/// Keeps the actor from appending until the holder drops it. Dropping the confirmation future
/// before it returns also releases the actor.
#[must_use = "keep the actor held until the first poll of the transport call"]
pub struct ConfirmationGuard {
    _release: oneshot::Sender<()>,
}

pub type ConfirmationFuture<'a> =
    Pin<Box<dyn Future<Output = Result<ConfirmationGuard, ConfirmationRefusal>> + Send + 'a>>;

/// Borrowed by a checked spending operation, never kept in a budget client.
pub trait PayerConfirmation: Send + Sync {
    /// Compare immediately before the first poll of the prepared transport call. The caller
    /// must not await anything in between and must drop the guard as soon as that poll returns,
    /// whether the transport is ready or pending.
    fn confirm_payer<'a>(&'a self, permit: &'a PayerPermit) -> ConfirmationFuture<'a>;
}

impl PayerConfirmation for ActorWriter {
    fn confirm_payer<'a>(&'a self, permit: &'a PayerPermit) -> ConfirmationFuture<'a> {
        Box::pin(async move {
            let (release, held) = oneshot::channel();
            let guard = ConfirmationGuard { _release: release };
            let snapshot =
                self.ask_writer_snapshot(Some(held))
                    .await
                    .map_err(|error| match error {
                        SessionError::Poisoned => ConfirmationRefusal::Poisoned,
                        _ => ConfirmationRefusal::Unavailable,
                    })?;
            permit.check(&snapshot)?;
            Ok(guard)
        })
    }
}

pub(crate) async fn serve_snapshot<W: Writer>(
    session: &mut W,
    reply: oneshot::Sender<Result<WriterSnapshot, SessionError>>,
    held: Option<oneshot::Receiver<()>>,
) {
    let snapshot = session.writer_snapshot().await;
    let readable = snapshot.is_ok();
    if reply.send(snapshot).is_ok() && readable {
        if let Some(released) = held {
            let _ = released.await;
        }
    }
}

#[cfg(test)]
mod tests;
