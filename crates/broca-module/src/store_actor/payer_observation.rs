use std::collections::VecDeque;

use broca_protocol::{BindPrincipal, SessionScope};
use broca_session_loop::durable::Durable;
use broca_session_loop::session_payer::{
    decide_accepted_observation, AcceptedPayerObservation, PayerObservationStatus,
};
use broca_session_store::backend::SessionBackend;
use serde::Deserialize;
use tokio::sync::{mpsc, oneshot};

use super::{Commands, Exit, StoreActor};
use crate::registry::ActorHandle;
use crate::session_cmd::{
    AcceptedOwnerPayerObservation, LineageCmd, OwnerPayerObservation, OwnerPayerReply,
};

impl ActorHandle {
    /// Submit an authenticated observation to this session lifetime, without opening or retrying.
    /// Once submitted, the actor runs the decision even if the caller stops waiting.
    #[doc(hidden)]
    pub async fn observe_owner_payer(&self, request: OwnerPayerObservation) -> OwnerPayerReply {
        match self.try_submit_owner_payer(request) {
            Ok(answer) => answer.await.unwrap_or(OwnerPayerReply::Closed),
            Err(status) => status,
        }
    }

    pub(crate) fn try_submit_owner_payer(
        &self,
        request: OwnerPayerObservation,
    ) -> Result<oneshot::Receiver<OwnerPayerReply>, OwnerPayerReply> {
        try_submit(&self.tx, request)
    }
}

fn try_submit(
    tx: &mpsc::Sender<LineageCmd>,
    request: OwnerPayerObservation,
) -> Result<oneshot::Receiver<OwnerPayerReply>, OwnerPayerReply> {
    let OwnerPayerObservation {
        principal,
        presented,
        observation,
        session_id,
        identity,
    } = request;
    let (reply, answer) = oneshot::channel();
    let observation = AcceptedPayerObservation::before_submission(observation)
        .ok_or(OwnerPayerReply::NotAccepted)?;
    tx.try_send(LineageCmd::ObserveOwnerPayer {
        request: Box::new(AcceptedOwnerPayerObservation {
            principal,
            presented,
            observation,
            session_id,
            identity,
        }),
        reply,
    })
    .map_err(|error| match error {
        mpsc::error::TrySendError::Full(_) => OwnerPayerReply::NotAccepted,
        mpsc::error::TrySendError::Closed(_) => OwnerPayerReply::Closed,
    })?;
    Ok(answer)
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    pub(super) async fn observe_owner_payer(
        &mut self,
        request: AcceptedOwnerPayerObservation,
    ) -> OwnerPayerReply {
        let owner = &self.session.operations.owner;
        if crate::store_authorization::owner_lost(&self.session)
            || request.identity != self.key
            || request.session_id != self.session.head().session_id
            || !matches!(request.principal, BindPrincipal::Reserved { .. })
        {
            return OwnerPayerReply::Refused;
        }
        // The same two cases as for a closed chat (`ClosedOwnerRead::NoScope` and
        // `AwaitingImport`): the bind was already checked for adoption, and a send still refuses
        // linked spending over a past that nobody recorded. A frozen chat answers the same. Its
        // owner has to reach it to end the freeze, and the payer is compared when it goes on.
        let awaiting_import = owner.awaiting_import_admission();
        if self.harness_frozen()
            || (awaiting_import && owner.billing_binding().is_none())
            || (!awaiting_import && owner.scope.is_none())
        {
            return OwnerPayerReply::NothingToCompare;
        }
        if awaiting_import
            || !matches!(owner.scope.as_ref().map(SessionScope::deserialize), Some(Ok(scope))
                if scope.owner == request.principal)
        {
            return OwnerPayerReply::Refused;
        }
        if self.session.poisoned() {
            return OwnerPayerReply::LocalFailure;
        }

        let mut writer = Durable {
            writer: &mut self.session,
            parts: &mut self.parts,
            store: self.storage.as_ref(),
            media: None,
        };
        let active = &mut self.run;
        let fence = self.payer_fence.as_ref();
        let decided = decide_accepted_observation(
            &mut writer,
            &request.presented,
            request.observation,
            |seq, records| {
                if let Some(fence) = fence {
                    if records.iter().any(|record| matches!(record, broca_session_store::record::Record::BillingBinding(binding) if binding.changed())) {
                        fence.publish();
                    }
                }
                if let Some(active) = active {
                    active.link.note_own(seq, records);
                }
            },
        )
        .await;
        self.settle_billing_lock().await;
        if matches!(decided, PayerObservationStatus::Matched) && self.linked_payer() {
            self.wake_waiting_payer_on_owner_bind();
        }
        decided.into()
    }

    pub(super) async fn drain_owner_observations(
        &mut self,
        commands: &mut Commands,
        exit: Exit,
    ) -> Exit {
        if self.session.poisoned()
            || !matches!(
                exit,
                Exit::Idle | Exit::Parked(_) | Exit::Stop | Exit::Closed
            )
        {
            return exit;
        }

        // A registry actor must mark its slot closing before closing the receiver. Otherwise a
        // new open can race the writer it still holds. Do not wait for outstanding permits.
        commands.close();
        let mut unserved = VecDeque::new();
        while let Some(command) = commands.try_recv() {
            match command {
                LineageCmd::ObserveOwnerPayer { request, reply } => {
                    let status = self.observe_owner_payer(*request).await;
                    let _ = reply.send(status);
                    if status == OwnerPayerReply::LocalFailure {
                        break;
                    }
                }
                command => unserved.push_back(command),
            }
        }
        unserved.append(&mut commands.deferred);
        commands.deferred = unserved;

        if self.session.poisoned() {
            match exit {
                Exit::Idle => return self.write_failed_exit().await,
                Exit::Parked(parked) => return Exit::WriteFailed(parked),
                _ => {}
            }
        }
        exit
    }
}

impl From<PayerObservationStatus> for OwnerPayerReply {
    fn from(status: PayerObservationStatus) -> Self {
        match status {
            PayerObservationStatus::Matched => Self::Matched,
            PayerObservationStatus::Locked => Self::Locked,
            PayerObservationStatus::NothingToCompare => Self::NothingToCompare,
            PayerObservationStatus::ParentPending => Self::ParentPending,
            PayerObservationStatus::ParentEnded => Self::ParentEnded,
            PayerObservationStatus::ScopeEnded => Self::ScopeEnded,
            PayerObservationStatus::Uncertain => Self::Uncertain,
            PayerObservationStatus::Unverified => Self::Unverified,
            PayerObservationStatus::Refused => Self::Refused,
            PayerObservationStatus::LocalFailure => Self::LocalFailure,
        }
    }
}

#[cfg(test)]
mod tests;
