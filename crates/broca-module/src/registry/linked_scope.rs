use broca_protocol::{BindPrincipal, SessionScope};
use broca_session_store::record::BillingBinding;

use super::{LineageKey, LineageRegistry, OpenError};
use crate::store_open::OwnershipProbe;
use crate::store_reads::query;

use std::future::Future;
use tokio::time::{timeout_at, Instant};

tokio::task_local! {
    static RECOVERY_DEADLINE: Instant;
}

pub(super) fn recovery_deadline() -> Option<Instant> {
    RECOVERY_DEADLINE.try_with(|deadline| *deadline).ok()
}

impl LineageRegistry {
    /// Limit how long the ended-link reads wait for a repair or recovery they encounter.
    #[doc(hidden)]
    pub async fn ended_link_read<T>(deadline: Instant, read: impl Future<Output = T>) -> T {
        RECOVERY_DEADLINE.scope(deadline, read).await
    }

    /// Read the recorded scope and payer together without opening or repairing the chat.
    #[doc(hidden)]
    pub async fn stored_linked_scope(&self, key: &LineageKey) -> Option<SessionScope> {
        let store = self.store_holding(key).ok()??;
        let mut probe = OwnershipProbe::default();
        let (scope, _) = store
            .read_probed(
                self,
                key,
                query::LinkedScope,
                None,
                (false, Some(&mut probe)),
            )
            .await
            .ok()??;
        scope
    }

    pub(crate) async fn recover_for_store_read(&self, key: &LineageKey) -> Result<(), OpenError> {
        let Some(deadline) = recovery_deadline() else {
            return self
                .actor_for_mode(key, None, None, true, None)
                .await
                .map(drop);
        };
        // The normal opener coalesces requests for the same slot. Leave it running if a reader
        // times out, so a later poll can use the recovered chat instead of starting over.
        let registry = self.clone();
        let key = key.clone();
        let opening = tokio::spawn(async move {
            registry
                .actor_for_mode(&key, None, None, true, None)
                .await
                .map(drop)
        });
        match timeout_at(deadline, opening).await {
            Ok(Ok(result)) => result,
            Ok(Err(error)) => Err(OpenError::Open(error.to_string())),
            Err(_) => Err(super::repair::still_repairing()),
        }
    }
}

pub(crate) fn linked_scope(
    binding: Option<&BillingBinding>,
    scope: Option<&SessionScope>,
) -> Option<SessionScope> {
    // Blocking new costs preserves the original payer, but does not make an unlinked chat linked.
    if !binding.is_some_and(BillingBinding::billed_to_parent) {
        return None;
    }
    scope
        .filter(|scope| matches!(scope.owner, BindPrincipal::Reserved { .. }))
        .cloned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ended_link_requires_a_recorded_linked_payer_and_reserved_scope_owner() {
        let scope = SessionScope {
            owner: BindPrincipal::Reserved {
                module_id: "child".into(),
            },
            scope_ref: "summary".into(),
            scope_epoch: 1,
            agent_id: None,
            agent_id_frozen: false,
            flow_id: None,
            run_id: None,
            sender: None,
        };
        let ordinary = BillingBinding::initial(false, None, None, 0).unwrap();
        let linked = BillingBinding::initial(true, None, None, 0).unwrap();
        assert_eq!(linked_scope(None, Some(&scope)), None);
        assert_eq!(linked_scope(Some(&ordinary), Some(&scope)), None);
        assert_eq!(
            linked_scope(Some(&ordinary.locked_copy().unwrap()), Some(&scope)),
            None
        );
        assert_eq!(
            linked_scope(Some(&BillingBinding::legacy_lock(1).unwrap()), Some(&scope)),
            None
        );
        assert_eq!(linked_scope(Some(&linked), None), None);
        assert_eq!(
            linked_scope(Some(&linked.locked_copy().unwrap()), Some(&scope)),
            Some(scope.clone())
        );
        assert_eq!(
            linked_scope(Some(&linked), Some(&scope)),
            Some(scope.clone())
        );
        let direct = SessionScope {
            owner: BindPrincipal::Direct,
            ..scope
        };
        assert_eq!(linked_scope(Some(&linked), Some(&direct)), None);
    }
}
