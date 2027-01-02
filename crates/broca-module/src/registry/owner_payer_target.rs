use broca_core::payer_observation::PayerObservation;
use broca_core::{AdoptionRefusal, SessionOwnershipV1};
use broca_protocol::{BindPrincipal, BindScope, SendScope};
use broca_session_store::codec::Id128;
use tokio::sync::oneshot;

use super::{ActorHandle, Entry, LineageKey, LineageRegistry, OpenError, OpenedFor};
use crate::serve::ServeError;
use crate::session_cmd::{OwnerPayerObservation, OwnerPayerReply};

mod closed;
mod operation;
mod witness;
pub use closed::{
    ClosedBindAuthorization, ClosedOwnerRead, ClosedOwnerSession, ClosedOwnerUnavailable,
    RetentionDeadline,
};
pub(super) use operation::Attempts;
pub use operation::{ClosedBindPublication, ClosedBindRelease};
pub(super) use witness::Slots;
pub use witness::{ClosedOwnerPayerSlot, ClosedOwnerPayerTarget};

/// A resolved address has no slot, an unavailable slot, or one open session lifetime.
#[doc(hidden)]
pub enum OwnerPayerTargetSlot {
    Missing,
    /// Opening, closing, or a slot without the exact opened session identity for this address.
    Unavailable,
    Open(OwnerPayerTarget),
}

/// Pins the actor and session identity seen before the adoption check. It can only submit a
/// payer observation to that lifetime, never open a session or retarget to a newer actor.
#[doc(hidden)]
pub struct OwnerPayerTarget {
    key: LineageKey,
    handle: ActorHandle,
    session_id: Id128,
}

impl LineageRegistry {
    /// Takes a snapshot of just the resolved slot, without opening it or contacting its actor.
    #[doc(hidden)]
    pub fn capture_owner_payer_target(&self, key: &LineageKey) -> OwnerPayerTargetSlot {
        let slots = self.inner.slots.lock().unwrap();
        let Some(entry) = slots.get_key_value(key) else {
            return OwnerPayerTargetSlot::Missing;
        };
        actor_target(entry, key).map_or(
            OwnerPayerTargetSlot::Unavailable,
            OwnerPayerTargetSlot::Open,
        )
    }

    /// Give an inconclusive closed bind to the ordinary opener, without a creation permit.
    #[doc(hidden)]
    pub async fn reopen_for_owner_payer(
        &self,
        checked: ClosedBindAuthorization,
    ) -> Result<OwnerPayerTarget, OpenError> {
        let target = checked.target();
        let retention_open = checked.needs_retention_open();
        if checked.refusal().is_some()
            || (!retention_open
                && checked.read()
                    != ClosedOwnerRead::Unavailable(ClosedOwnerUnavailable::RepairDependent))
            || !target.belongs_to(self)
        {
            return Err(OpenError::UnknownSession);
        }
        let key = target.key();
        // A retention fallback is a read: don't delete history to resolve whether it expired.
        let handle = self
            .actor_for_inner(
                key,
                None,
                None,
                retention_open,
                None,
                OpenedFor::Payer(target),
            )
            .await?;
        let session_id = handle.session_id.ok_or(OpenError::UnknownSession)?;
        if retention_open && checked.stored().map(|stored| stored.session_id()) != Some(session_id)
        {
            return Err(OpenError::UnknownSession);
        }
        let target = OwnerPayerTarget {
            key: key.clone(),
            handle,
            session_id,
        };
        target
            .is_current(self)
            .then_some(target)
            .ok_or(OpenError::UnknownSession)
    }
}

fn actor_target(entry: (&LineageKey, &Entry), key: &LineageKey) -> Option<OwnerPayerTarget> {
    match entry {
        (bound, Entry::Open { handle, .. }) if exact_key(bound, key) => {
            handle.session_id.map(|session_id| OwnerPayerTarget {
                key: key.clone(),
                handle: handle.clone(),
                session_id,
            })
        }
        _ => None,
    }
}

fn exact_key(bound: &LineageKey, resolved: &LineageKey) -> bool {
    // Path equality normalizes components, but the storage address uses the spelling in the triple.
    bound.project_root.as_os_str() == resolved.project_root.as_os_str()
        && bound.harness == resolved.harness
        && bound.session == resolved.session
}

impl OwnerPayerTarget {
    /// A slot can still say Open while a panicked actor's cleanup task is pending.
    pub fn is_current(&self, registry: &LineageRegistry) -> bool {
        matches!(registry.inner.slots.lock().unwrap().get_key_value(&self.key),
            Some((bound, Entry::Open { gen, handle })) if exact_key(bound, &self.key)
                && *gen == self.handle.gen
                && handle.tx.same_channel(&self.handle.tx) && !handle.tx.is_closed())
    }

    /// Checks the slot and then attempts submission once, with no await and no registry lock
    /// held at submission. Dropping the receiver does not retract accepted work.
    pub fn try_observe_owner_payer(
        &self,
        registry: &LineageRegistry,
        principal: BindPrincipal,
        presented: BindScope,
        observation: PayerObservation,
    ) -> Result<oneshot::Receiver<OwnerPayerReply>, OwnerPayerReply> {
        let request = OwnerPayerObservation {
            principal,
            presented,
            observation,
            session_id: self.session_id,
            identity: self.key.clone(),
        };
        if !self.is_current(registry) {
            return Err(OwnerPayerReply::NotAccepted);
        }
        self.handle.try_submit_owner_payer(request)
    }

    /// Apply ordinary bind admission to the actor that recovered the chat. A lost actor must
    /// refuse rather than fall back to a closed read that might recover or open again.
    #[doc(hidden)]
    pub async fn check_reopened_adoption(
        &self,
        registry: &LineageRegistry,
        principal: Option<&BindPrincipal>,
        scope: &BindScope,
    ) -> Result<Option<(Option<AdoptionRefusal>, StoredScopeOwner)>, ServeError> {
        if !self.is_current(registry) {
            return Ok(None);
        }
        let Some(store) = registry
            .store_holding(&self.key)
            .map_err(|error| unreadable_history(error.to_string()))?
        else {
            return Ok(None);
        };
        let checks = super::read_store_ownership_checks(
            registry,
            &store,
            &self.key,
            Some(&mut crate::store_open::OwnershipProbe::default()),
        )
        .await
        .map_err(|error| unreadable_history(error.to_string()))?;
        if !self.is_current(registry) {
            return Ok(None);
        }
        let ownership = registry
            .with_scope_reservation(&self.key, checks.owner)
            .await
            .map_err(unreadable_history)?;
        let refusal = adoption_refusal(&ownership, principal, scope)?;
        Ok(self
            .is_current(registry)
            .then(|| (refusal, compare_scope_owner(&ownership, scope))))
    }
}

/// Compares the presented owner with the session's stored scope, not its reservation.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoredScopeOwner {
    Same,
    Different,
    NoScope,
}

impl LineageRegistry {
    /// Performs the ordinary adoption check and compares owners using the same read.
    #[doc(hidden)]
    pub async fn bind_adoption_refusal_with_owner(
        &self,
        session: &LineageKey,
        principal: Option<&BindPrincipal>,
        scope: &BindScope,
    ) -> Result<(Option<AdoptionRefusal>, StoredScopeOwner), ServeError> {
        let ownership = self.read_bind_adoption_ownership(session).await?;
        let refusal = adoption_refusal(&ownership, principal, scope)?;
        Ok((refusal, compare_scope_owner(&ownership, scope)))
    }

    pub(crate) async fn check_bind_adoption(
        &self,
        session: &LineageKey,
        principal: Option<&BindPrincipal>,
        scope: &BindScope,
    ) -> Result<Option<AdoptionRefusal>, ServeError> {
        let ownership = self.read_bind_adoption_ownership(session).await?;
        adoption_refusal(&ownership, principal, scope)
    }

    async fn read_bind_adoption_ownership(
        &self,
        session: &LineageKey,
    ) -> Result<SessionOwnershipV1, ServeError> {
        // Unreadable history must not be mistaken for a session with no adoption restriction.
        self.bind_checks(session)
            .await
            .map(|checks| checks.owner)
            .map_err(unreadable_history)
    }
}

fn compare_scope_owner(ownership: &SessionOwnershipV1, scope: &BindScope) -> StoredScopeOwner {
    match &ownership.scope {
        Some(stored) if stored.owner == scope.scope.owner => StoredScopeOwner::Same,
        Some(_) => StoredScopeOwner::Different,
        None => StoredScopeOwner::NoScope,
    }
}

fn unreadable_history(reason: String) -> ServeError {
    ServeError::Open(
        format!("route.bind adoption check: session history unreadable: {reason}"),
        Some(broca_protocol::ErrorClass::Transient),
    )
}

fn adoption_refusal(
    ownership: &SessionOwnershipV1,
    principal: Option<&BindPrincipal>,
    scope: &BindScope,
) -> Result<Option<AdoptionRefusal>, ServeError> {
    // Apply the same reservation refusal as a first send, before acknowledging the route.
    let stamped = SendScope::Stamped(scope.clone());
    broca_core::scope_admission::check_scope_reservation(ownership, principal, &stamped)
        .map_err(ServeError::ScopeRefused)?;
    match broca_core::decide_scope(ownership, principal, &stamped) {
        Err(broca_core::ScopeRefusal::AdoptionRefused(refusal)) => Ok(Some(refusal)),
        _ => Ok(None),
    }
}

#[cfg(test)]
mod tests;
