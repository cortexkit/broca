use broca_module::registry::{ClosedOwnerRead, ClosedOwnerUnavailable};
use broca_module::session_cmd::OwnerPayerObservation;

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
        if self.stamp_expired() || Instant::now() >= deadline {
            return Err(unconfirmed());
        }

        let expires_at_ms = self.stamp.expires_at_ms;
        let cancel = completed.cancel.clone();
        let publication = match checked.read() {
            read if read.needs_no_observation() => registry
                .prepare_closed_bind_without_observation(checked, deadline, expires_at_ms, cancel),
            ClosedOwnerRead::Unavailable(ClosedOwnerUnavailable::RepairDependent) => {
                return self.reopen(registry, completed, checked, deadline).await;
            }
            ClosedOwnerRead::SameOwner => {
                let (Some(principal), SendScope::Stamped(presented)) =
                    (&completed.bind.principal, &completed.bind.scope)
                else {
                    return Err(unconfirmed());
                };
                let session_id = checked.stored().ok_or_else(unconfirmed)?.session_id();
                let observation = broca_subc::subc_plane::observe_owner_bind_payer(
                    &presented.scope,
                    Some(&self.stamp),
                    self.declarations.complete(),
                    deadline,
                );
                let request = OwnerPayerObservation {
                    principal: principal.clone(),
                    presented: presented.clone(),
                    observation,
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
        completed.payer.closed = Some(publication.map_err(|_| unconfirmed())?);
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
            let target = opening
                .await
                .map_err(|_| unconfirmed())?
                .map_err(|_| unconfirmed())?;
            let admission = target
                .check_reopened_adoption(registry, completed.bind.principal.as_ref(), presented)
                .await?
                .ok_or_else(unconfirmed)?;
            Ok::<_, ServeError>((target, admission))
        };
        let (target, (refusal, owner)) = tokio::select! {
            biased;
            () = cancel.cancelled() => return Ok(None),
            opened = timeout_at(deadline, opened) => opened.map_err(|_| unconfirmed())??,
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
