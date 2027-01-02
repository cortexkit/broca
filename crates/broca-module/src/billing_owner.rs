//! Activation of linked-session billing across registration and the session runtime.

use broca_core::payer_observation::PayerObservation;
use broca_protocol::{BindPrincipal, SendScope};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;

/// A side chat that the service links to a parent scope, such as a Fonso's summaries, is paid by that parent and
/// stops at its spending limit. A build with this off treats it as an ordinary chat.
pub const BILLS_LINKED_CHATS: bool = true;

#[cfg(test)]
#[path = "billing_owner/switch_tests.rs"]
pub(crate) mod switch_tests;

const _: () = assert!(
    !BILLS_LINKED_CHATS || crate::spend_card::WAITS_FOR_SPENDING_CHECKS,
    "linked chats require the stored spending check wait"
);

pub fn bills_linked_chats() -> bool {
    #[cfg(all(debug_assertions, feature = "test-hooks"))]
    match std::env::var("BROCA_TEST_HOOKS_BILLING_OWNER_V1").as_deref() {
        Ok("1") => {
            assert!(
                crate::spend_card::waits_for_spending_checks(),
                "linked chats require the stored spending check wait"
            );
            return true;
        }
        Ok("off") => return false,
        _ => {}
    }
    BILLS_LINKED_CHATS
}

/// A registry retry may clone the mailbox envelope, but only one actor can take its proof.
#[doc(hidden)]
pub type FirstPayer = Arc<Mutex<Option<PayerObservation>>>;

/// Even without evidence, a linked owner route must not be mistaken for an ordinary sender
/// if the actor finds that the target still needs its first payer.
#[derive(Clone)]
pub struct LinkedOwnerRoute(pub Option<FirstPayer>);

pub(crate) const UNCONFIRMED: &str =
    "The session's billing owner could not be confirmed; retry the send.";

pub(crate) fn undelivered(
    submission_id: broca_protocol::SubmissionId,
    reason: &'static str,
) -> crate::ServeError {
    crate::ServeError::SendEnded {
        submission_id: submission_id.0,
        outcome: cortexkit_role_llm_runner::send::states::NOT_DELIVERED,
        reason: Some(reason),
        cause: None,
        detail: None,
    }
}

pub(crate) fn reason(code: Option<&str>) -> Option<&'static str> {
    use broca_core::payer_observation::PayerFailure;
    [PayerFailure::Changed, PayerFailure::Pending]
        .into_iter()
        .map(PayerFailure::code)
        .find(|reason| Some(*reason) == code)
}

pub(crate) fn check_fork_payer(
    owner: &broca_session_store::fold::operations::Owner,
) -> Result<(), crate::fork_answer::ForkError> {
    use crate::fork_answer::ForkError;
    use broca_core::payer_observation::PayerFailure;
    if let Some(binding) = owner.billing_binding().filter(|_| bills_linked_chats()) {
        if binding.changed() {
            return Err(ForkError::BillingOwner(PayerFailure::Changed));
        }
        if binding.billed_to_parent() {
            return Err(ForkError::Unsupported(
                "a parent-billed session cannot ask a side question".into(),
            ));
        }
    }
    Ok(())
}

impl crate::LineageRegistry {
    pub(crate) async fn needs_first_payer(
        &self,
        key: &broca_protocol::BindIdentity,
    ) -> Result<bool, crate::ServeError> {
        let Some(store) = self.store_holding(key)? else {
            return Ok(true);
        };
        let Some(view) = store.current_view_for(key, "creating payer").await? else {
            return Ok(true);
        };
        if !possibly_empty_creating_store(view.head(), &view.operations) {
            return Ok(false);
        }
        let records = view
            .open_log_records()
            .await
            .map_err(|_| crate::ServeError::Transient(UNCONFIRMED.into()))?;
        Ok(only_writer_openings(&records))
    }

    pub(crate) async fn first_payer(
        &self,
        request: &broca_protocol::SubmissionRequest,
    ) -> Result<FirstPayer, crate::ServeError> {
        let refuse = || crate::ServeError::Transient(UNCONFIRMED.into());
        let SendScope::Stamped(stamp) = &request.scope else {
            return Err(refuse());
        };
        if !matches!(&request.principal, Some(owner @ BindPrincipal::Reserved { .. })
            if owner == &stamp.scope.owner)
        {
            return Err(refuse());
        }
        let owner = self
            .store_runtime()
            .and_then(|store| store.executor().spend_budget())
            .ok_or_else(refuse)?;
        let deadline = Instant::now() + Duration::from_secs(1);
        let observation =
            tokio::time::timeout_at(deadline, owner.observe_payer(&stamp.scope, deadline))
                .await
                .ok()
                .flatten()
                .filter(PayerObservation::confirms_link)
                .ok_or_else(refuse)?;
        Ok(Arc::new(Mutex::new(Some(observation))))
    }
}

pub(crate) fn possibly_empty_creating_store(
    head: &broca_session_store::head::Head,
    operations: &broca_session_store::fold::operations::Operations,
) -> bool {
    use broca_session_store::head::Residence;
    matches!(head.residence, Residence::Local(()))
        && head.last_change.is_none()
        && head.ledger_dir.is_none()
        && head.transcript_dir.is_none()
        && head.history_identity.is_none()
        && head.start.is_none()
        && head.earlier.is_none()
        && head.billing_uncertain.is_none()
        && operations.run.is_none()
        && operations.queue.is_empty()
        && operations.owner.episodes == 0
        && operations.owner.billing_binding().is_none()
        && !operations.owner.awaiting_import_admission()
}

pub(crate) fn only_writer_openings(records: &[(u64, broca_session_store::record::Record)]) -> bool {
    // The store announces every writer, including the one that created the header. These
    // announcements don't admit a session or prove that a sender chose a payer.
    records
        .iter()
        .all(|(_, record)| matches!(record, broca_session_store::record::Record::WriterOpened(_)))
}
