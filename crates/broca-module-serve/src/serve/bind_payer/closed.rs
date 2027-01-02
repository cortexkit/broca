use broca_module::registry::{ClosedOwnerRead, ClosedOwnerUnavailable, OpenError};
use broca_module::session_cmd::OwnerPayerObservation;
use broca_session_loop::session_payer::{
    ClosedPayerObservation, PayerObservationDecision, PayerObservationStatus,
};

use super::*;

impl Candidate {
    pub(super) async fn observe_closed(
        self,
        registry: &LineageRegistry,
        completed: &mut BindCompletion,
        checked: ClosedBindAuthorization,
        deadline: Instant,
    ) -> Result<Option<AdoptionRefusal>, ServeError> {
        #[cfg(test)]
        if let Some(pause) = &self.timing.before_dispatch {
            pause.wait().await;
        }
        if completed.cancel.is_cancelled() {
            return Ok(None);
        }
        let read = checked.read();
        if self.stamp_expired() || Instant::now() >= deadline {
            note_owner_bind!("closed authorization", "stamp or window expired",);
            return match read {
                ClosedOwnerRead::SameOwner => self.undecided().map(|()| None),
                _ => Err(unconfirmed()),
            };
        }

        let expires_at_ms = self.stamp.expires_at_ms;
        let cancel = completed.cancel.clone();
        note_owner_bind!("closed authorization", read);
        let publication = match read {
            read if read.needs_no_observation() => registry
                .prepare_closed_bind_without_observation(checked, deadline, expires_at_ms, cancel),
            ClosedOwnerRead::Unavailable(ClosedOwnerUnavailable::RepairDependent) => {
                return self.reopen(registry, completed, checked, deadline).await;
            }
            // A frozen chat spends nothing, and only a request on a route ends the freeze: its owner
            // has to reach it to confirm the move or to call it off. A chat that goes on after
            // that has its payer compared when its next run is admitted and before each request.
            ClosedOwnerRead::SameOwner if checked.stored().is_some_and(|chat| chat.frozen()) => {
                registry.prepare_closed_bind_without_observation(
                    checked.with_nothing_to_compare(),
                    deadline,
                    expires_at_ms,
                    cancel,
                )
            }
            ClosedOwnerRead::SameOwner => {
                let (Some(principal), SendScope::Stamped(presented)) =
                    (&completed.bind.principal, &completed.bind.scope)
                else {
                    return Err(unconfirmed());
                };
                let session_id = checked.stored().ok_or_else(unconfirmed)?.session_id();
                let observe = || {
                    broca_subc::subc_plane::observe_owner_bind_payer(
                        &presented.scope,
                        Some(&self.stamp),
                        self.declarations.complete(),
                        deadline,
                    )
                };
                let stored = checked.stored().ok_or_else(unconfirmed)?;
                let decision = ClosedPayerObservation::before_planning(observe(), expires_at_ms)
                    .ok_or_else(unconfirmed)?
                    .plan(
                        presented,
                        stored.ownership().scope.as_ref(),
                        stored.binding(),
                        stored.episodes(),
                    );
                let nothing_to_compare = matches!(
                    decision,
                    Ok(PayerObservationDecision::Immediate(
                        PayerObservationStatus::NothingToCompare
                    ))
                );
                if checked.needs_retention_open() {
                    // This is still a scoped owner bind. Check its evidence before loading
                    // the chat; the actor will check it again before the route is published.
                    if !nothing_to_compare
                        && !matches!(decision, Ok(PayerObservationDecision::Planned { .. }))
                    {
                        return Err(unconfirmed());
                    }
                    note_owner_bind!("retention deadline", "Unknown");
                    return self.reopen(registry, completed, checked, deadline).await;
                }
                if nothing_to_compare {
                    completed.payer.closed = Some(
                        registry
                            .prepare_closed_bind_without_observation(
                                checked.with_nothing_to_compare(),
                                deadline,
                                expires_at_ms,
                                cancel,
                            )
                            .map_err(|_| unconfirmed())?,
                    );
                    return Ok(None);
                }
                let request = OwnerPayerObservation {
                    principal: principal.clone(),
                    presented: presented.clone(),
                    observation: observe(),
                    session_id,
                    identity: completed.identity.clone(),
                };
                #[cfg(test)]
                {
                    completed.payer.submissions += 1;
                }
                registry
                    .observe_closed_owner_payer(checked, request, expires_at_ms, cancel)
                    .await
            }
            _ => return Err(unconfirmed()),
        };
        completed.payer.closed = Some(publication.map_err(|status| {
            note_owner_bind!("closed confirmation", status);
            match status {
                OwnerPayerReply::Expired { expired_at_ms } => ServeError::Expired { expired_at_ms },
                OwnerPayerReply::PolicyDeleted => ServeError::UnknownSession,
                _ => unconfirmed(),
            }
        })?);
        Ok(None)
    }

    async fn reopen(
        self,
        registry: &LineageRegistry,
        completed: &mut BindCompletion,
        checked: ClosedBindAuthorization,
        deadline: Instant,
    ) -> Result<Option<AdoptionRefusal>, ServeError> {
        let SendScope::Stamped(presented) = &completed.bind.scope else {
            return Err(unconfirmed());
        };
        let deadline = broca_subc::subc_plane::observe_owner_bind_payer(
            &presented.scope,
            Some(&self.stamp),
            self.declarations.complete(),
            deadline,
        )
        .deadline();
        let retention_open = checked.needs_retention_open();
        // The ordinary opener owns its work. A lost bind waiter must neither cancel its
        // recovery nor start a second open; the next bind can use the actor it leaves behind.
        #[cfg(test)]
        {
            completed.payer.recovery_starts += 1;
        }
        let opening = tokio::spawn({
            let registry = registry.clone();
            async move { registry.reopen_for_owner_payer(checked).await }
        });
        let cancel = completed.cancel.clone();
        let opened = async {
            let target =
                opening
                    .await
                    .map_err(|_| unconfirmed())?
                    .map_err(|error| match error {
                        OpenError::Expired { expired_at_ms } if retention_open => {
                            ServeError::Expired { expired_at_ms }
                        }
                        OpenError::UnknownSession if retention_open => ServeError::UnknownSession,
                        _ => unconfirmed(),
                    })?;
            let admission = target
                .check_reopened_adoption(registry, completed.bind.principal.as_ref(), presented)
                .await?
                .ok_or_else(unconfirmed)?;
            Ok::<_, ServeError>((target, admission))
        };
        let (target, (refusal, owner)) = tokio::select! {
            biased;
            () = cancel.cancelled() => return Ok(None),
            opened = timeout_at(deadline, opened) => match opened {
                Ok(Ok(opened)) => opened,
                Ok(Err(refusal)) => {
                    note_owner_bind!("reopen", "open or adoption refused");
                    return Err(refusal);
                }
                Err(_) => {
                    note_owner_bind!("reopen", "window expired");
                    // Only a chat whose stored owner was read before is known to be this owner's.
                    return if retention_open {
                        self.undecided().map(|()| None)
                    } else {
                        Err(unconfirmed())
                    };
                }
            },
        };
        if self.stamp_expired() || Instant::now() >= deadline {
            return Err(unconfirmed());
        }
        if refusal.is_some() {
            return Ok(refusal);
        }
        if owner == StoredScopeOwner::Different {
            // No payer request is made for another owner, but publication still has to
            // belong to the actor this bind opened and fit inside the original window.
            completed.payer.acknowledge = Some(Acknowledge { target, deadline });
            return Ok(None);
        }
        self.observe_open(registry, completed, Some(target), owner, deadline)
            .await?;
        Ok(None)
    }
}
