use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use crate::backend::{BackendError, SessionBackend, Version};
use crate::record::{Record, RetentionEvent};

use super::Session;

/// A validity witness for a previously checked payer, containing no payer data.
///
/// It speaks only for its own open [`Session`] and authorizes nothing. The session's owner
/// must exclude overlapping writers, or revoke any outstanding checks or detach the run that
/// uses them before a replacement head or history is published through another writer.
pub struct PayerValidityToken(Arc<AtomicBool>);

impl PayerValidityToken {
    /// Checks synchronously, without locking or I/O, whether the issuing writer has revoked it.
    /// A check that wins the race with revocation cannot be retracted.
    pub fn is_valid(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

/// The single owner that keeps a generation valid. When an operation takes this into a local,
/// only success puts it back; returning an error or dropping the future revokes its tokens.
pub(super) struct PayerGeneration(Arc<AtomicBool>);

impl Drop for PayerGeneration {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

impl<B: SessionBackend> Session<B> {
    /// Issues a witness from this healthy writer when its binding bills a parent and no permanent
    /// payer lock is recorded. The caller must already have checked the payer, the session's scope
    /// and the run's eligibility.
    pub fn issue_payer_validity_token(&mut self) -> Option<PayerValidityToken> {
        if self.poisoned || self.payer_head_uncertain || self.operations.open_change.is_some() {
            return None;
        }
        let binding = self.operations.owner.billing_binding()?;
        if !binding.billed_to_parent() || binding.changed() {
            return None;
        }
        let generation = self
            .payer_generation
            .get_or_insert_with(|| PayerGeneration(Arc::new(AtomicBool::new(true))));
        Some(PayerValidityToken(Arc::clone(&generation.0)))
    }

    pub(super) fn take_payer_generation_for(
        &mut self,
        records: &[Record],
    ) -> Option<PayerGeneration> {
        self.payer_generation
            .take()
            .filter(|_| !records.iter().any(revokes_payer))
    }
}

/// A lost head write reply leaves its version unknown even on paths that don't poison the
/// writer. Only reloading can clear this refusal to issue tokens, not a later successful write.
pub(super) async fn guard_head_write(
    generation: &mut Option<PayerGeneration>,
    head_uncertain: &mut bool,
    write: impl Future<Output = Result<Version, BackendError>>,
) -> Result<Version, BackendError> {
    let owner = generation.take();
    let was_uncertain = std::mem::replace(head_uncertain, true);
    let version = write.await?;
    *head_uncertain = was_uncertain;
    *generation = owner;
    Ok(version)
}

pub(super) fn revokes_payer(record: &Record) -> bool {
    match record {
        Record::BillingBinding(_)
        | Record::RunStart(_)
        | Record::RunEnd(_)
        | Record::Pause(_)
        | Record::CancelRequest(_)
        | Record::SessionAdopted(_)
        | Record::HarnessFrozen(_)
        | Record::SessionHold(_)
        | Record::RestoreBoundary(_)
        | Record::Moved(_)
        | Record::ChangeIntent(_) => true,
        // Closing a tool batch can make the run ineligible by setting `Run::hard_stopped`,
        // including based on tool outcomes earlier in the same append.
        Record::BatchEnd(_) => true,
        Record::Retention(fact) => fact.event == RetentionEvent::Released,
        // Keep this exhaustive so new record kinds must account for the payer check's inputs.
        Record::Input(_)
        | Record::Assistant(_)
        | Record::ToolReply(_)
        | Record::ResultAppend(_)
        | Record::SetupStub(_)
        | Record::Compaction(_)
        | Record::Marker(_)
        | Record::EntryFacts(_)
        | Record::TurnFacts(_)
        | Record::PersistentNote(_)
        | Record::StepStart(_)
        | Record::StepEnd(_)
        | Record::Attempt(_)
        | Record::BatchStart(_)
        | Record::ToolIntent(_)
        | Record::ToolOutcome(_)
        | Record::QueuedSend(_)
        | Record::SessionRefresh(_)
        | Record::StructuredResult(_)
        | Record::Event(_)
        | Record::ToolHeld(_)
        | Record::BudgetFire(_)
        | Record::Steer(_)
        | Record::Delivery(_)
        | Record::Retraction(_)
        | Record::SendEnded(_)
        | Record::DeliveryOrdered(_)
        | Record::View(_)
        | Record::ViewApplied(_)
        | Record::WriterOpened(_)
        | Record::ChangeAborted(_)
        | Record::TranscriptReverted(_)
        | Record::RecoveryCut(_)
        | Record::Resumed(_)
        | Record::CeilingDecided(_)
        | Record::OutputCapLowered(_)
        | Record::StructuredDowngraded(_)
        | Record::Warmed(_)
        | Record::ConfigRefrozen(_)
        | Record::AuthRefrozen(_)
        | Record::StepRefused(_)
        | Record::Billed(_)
        | Record::RefreshPolicy(_)
        | Record::PrefixFlush(_)
        | Record::RefreshApplied(_)
        | Record::CompactionEnrolled(_)
        | Record::Fork(_)
        | Record::PlanNotes(_)
        | Record::HarnessThawed(_)
        | Record::HarnessHeldResult(_)
        | Record::HarnessExported(_)
        | Record::SendPromoted(_)
        | Record::SendWaiting(_)
        | Record::AccountWait(_)
        | Record::QueuedAdmission(_)
        | Record::QueuedSpendRetry(_)
        | Record::StepSpendQuestion(_)
        | Record::KeySearch(_)
        | Record::ModelChange(_) => false,
    }
}
