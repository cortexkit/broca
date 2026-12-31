//! One durable account exchange for a send waiting to start its own turn.

use std::{collections::BTreeSet, fmt, sync::Arc};

use broca_protocol::{BindIdentity, LogicalServiceTier, SessionScope};
use broca_session_loop::Writer;
use broca_session_store::{
    fold::operations::{Operations, Pending},
    record::{AccountQuestion, AccountQuestionInput, AdmissionCandidate, ValidatedAccountQuestion},
};
use broca_subc::SubcToolPlane;

use super::{ListingCache, RoutingClient};

mod answer;
mod exchange;
mod proposal;
mod spending;
mod start;

pub use answer::{QueuedExchangeOutcome, RefreshFailure, UnusableGrant};
pub use exchange::{exchange_queued_account, QueuedExchangeResult};
pub use proposal::{propose_queued_account, QueuedProposalError, QueuedProposalOptions};

/// Everything needed for one serialized attempt, not permission to start the send.
///
/// The caller must serialize attempts for this submission and supply the unscoped routing
/// client. `question.bind` must identify the session written by `writer`. The authenticated
/// caller, not the saved question, supplies the current authorized scope.
///
/// The caller must resolve inherited settings, remove any prior model's routing decision,
/// and ensure that the resolved input preserves every model or account named by the sender.
/// It must supply the fresh, post-negotiation request, including a proposed initial admission id,
/// the actual wire-mode presence, and the fixed level with its decision id for each request that
/// has a decision but omits its level. The original absolute routing deadline must be no more
/// than [`super::ADMISSION_BUDGET`] ahead on entry.
///
/// The caller must select a send still eligible to start its own turn and recheck delivery
/// mode (`waits_for_run`), expiry (`expires_at_ms`), promotion (`promoted_into`), and vault
/// wait (`waits_for_vault`) itself. A repeat is for the saved target; the caller must be able
/// to honor that target, and must recheck the question and grant at the run-start barrier.
pub struct QueuedExchangeContext<'a, W: Writer + ?Sized> {
    pub client: &'a RoutingClient,
    pub plane: &'a Arc<SubcToolPlane>,
    pub writer: &'a mut W,
    pub question: QueuedQuestionInput<'a>,
    /// The caller's live listing cache; a missing or stale listing cannot confirm a grant.
    pub listing: &'a ListingCache,
    pub catalog_serves: &'a (dyn Fn(&str) -> bool + Send + Sync),
    pub deadline: tokio::time::Instant,
}

/// Inputs for selecting the question, independently of storage and transport.
pub struct QueuedQuestionInput<'a> {
    pub bind: &'a BindIdentity,
    pub submission_id: &'a str,
    pub run_id: &'a str,
    pub authorized_scope: Option<&'a SessionScope>,
    pub proposed: AccountQuestionInput,
    pub wire_mode_present: bool,
    pub stored_decision_level: Option<DecisionLevel<'a>>,
    pub proposed_decision_level: Option<DecisionLevel<'a>>,
    /// The clock for grant validity, in epoch milliseconds, not the routing deadline's clock.
    pub now_ms: &'a (dyn Fn() -> u64 + Send + Sync),
    /// Supply only a proof from an earlier exchange for the current question, after its admission
    /// ends. An expired hold alone does not permit replacement. If the proof was lost, retry
    /// without it; the original question can be repeated to obtain a checked answer again.
    pub prior_grant: Option<&'a QueuedGrantProof>,
    pub indications: QueuedIndications,
}

/// The level that the identified routing decision fixed when its request did not name one.
pub struct DecisionLevel<'a> {
    pub decision_id: &'a str,
    pub level: LogicalServiceTier,
}

/// Facts from the caller, not inferred from the request body or the last answer.
pub struct QueuedIndications {
    /// A difference comes from the person changing a choice this send left to the chat.
    pub person_changed_choice: bool,
    pub waiting_for_account: bool,
    pub spending_decision: SpendingDecision,
    pub requires_no_card: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum SpendingDecision {
    NoneOutstanding,
    Outstanding,
    Uncertain,
}

/// Proof from a checked grant for the exact stored question. A newer authorization epoch for
/// the same scope does not invalidate the proof while that question is still current.
pub struct QueuedGrantProof {
    bind: BindIdentity,
    submission_id: String,
    question: AccountQuestion,
    admission_end_ms: u64,
    hold_end_ms: Option<u64>,
    // An expired admission can prove a replacement is due but can never
    // authorize a start, even if the computer's clock moves backwards.
    selected: Option<Box<start::Selection>>,
}

impl fmt::Debug for QueuedGrantProof {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("QueuedGrantProof([redacted])")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GrantValidity {
    StillValid,
    AdmissionExpired,
    HoldExpired,
}

impl QueuedGrantProof {
    /// Recheck the exclusive ends against epoch milliseconds. Only `StillValid` permits a start,
    /// and the caller must still check that the question is current and the send is eligible.
    pub fn recheck(&self, now_ms: u64) -> GrantValidity {
        grant_validity(self.admission_end_ms, self.hold_end_ms, now_ms)
    }

    fn matches(&self, bind: &BindIdentity, submission: &str, question: &AccountQuestion) -> bool {
        self.bind == *bind && self.submission_id == submission && self.question == *question
    }
}

fn grant_validity(admission_end_ms: u64, hold_end_ms: Option<u64>, now_ms: u64) -> GrantValidity {
    if now_ms >= admission_end_ms {
        GrantValidity::AdmissionExpired
    } else if hold_end_ms.is_some_and(|end| now_ms >= end) {
        GrantValidity::HoldExpired
    } else {
        GrantValidity::StillValid
    }
}

/// A storage proposal. Before append, a replacement must get its own fresh admission id,
/// never the predecessor's id or the run's initial admission id.
#[derive(Debug, PartialEq, Eq)]
pub enum QuestionAction {
    Install,
    Repeat,
    Replace { previous_id: String },
}

/// Checked selection, not evidence that the question is current or permission to send it.
pub struct PreparedQuestion {
    pub action: QuestionAction,
    pub question: AccountQuestion,
    pub checked: ValidatedAccountQuestion,
    pub current_candidates: Vec<AdmissionCandidate>,
    pub fixed_level: Option<LogicalServiceTier>,
}

impl fmt::Debug for PreparedQuestion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedQuestion")
            .field("action", &self.action)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuestionRefusal {
    RunBinding,
    MissingPending,
    AmbiguousPending,
    IneligiblePending,
    ScopeMismatch,
    InvalidQuestion,
    ConversationChanged,
    InvalidProof,
    StaleDecision,
    CardNotForbidden,
}

impl QueuedQuestionInput<'_> {
    /// Classify a proposal against a caught-up snapshot from the session's writer.
    ///
    /// The caller must meet the preconditions of [`QueuedExchangeContext`]. This does not
    /// read the writer, authorize a send or release, or choose a replacement id.
    pub fn prepare(self, operations: &Operations) -> Result<PreparedQuestion, QuestionRefusal> {
        use QuestionRefusal as Refusal;

        let submission = self.submission_id;
        if self.run_id.is_empty() || submission.strip_prefix("sub-") != Some(self.run_id) {
            return Err(Refusal::RunBinding);
        }
        let pending = pending_for(operations, submission)?;
        if self.proposed.scope.as_ref() != self.authorized_scope {
            return Err(Refusal::ScopeMismatch);
        }

        let proposed = AccountQuestion::new(submission, self.proposed)
            .map_err(|_| Refusal::InvalidQuestion)?;
        // Either body may lose the comparison. Defer the actual wire-mode check until we
        // know which body will be sent.
        let validate = |question: &AccountQuestion, mode| {
            question
                .validated(submission, mode)
                .map_err(|_| Refusal::InvalidQuestion)
        };
        let fresh = validate(&proposed, true)?;
        let (action, question, level) = if let Some(stored) = pending.account_question.as_deref() {
            let old = validate(stored, true)?;
            if !scope_continues(old.scope.as_ref(), self.authorized_scope) {
                return Err(Refusal::ScopeMismatch);
            }
            let differences = differences(&old, &fresh)?;
            if let Some(proof) = self.prior_grant {
                if !proof.matches(self.bind, submission, stored)
                    || proof.recheck((self.now_ms)()) != GrantValidity::AdmissionExpired
                {
                    return Err(Refusal::InvalidProof);
                }
            }

            let changed_choice = self.indications.person_changed_choice && differences.choice;
            if changed_choice
                && old.admission.params.decision_id.is_some()
                && old.admission.params.decision_id == fresh.admission.params.decision_id
            {
                return Err(Refusal::StaleDecision);
            }
            let changed_offer = differences.candidates
                && self.indications.waiting_for_account
                && self.indications.spending_decision == SpendingDecision::NoneOutstanding;
            if changed_choice || self.prior_grant.is_some() || changed_offer {
                (
                    QuestionAction::Replace {
                        previous_id: old.admission.params.admission_id,
                    },
                    proposed,
                    self.proposed_decision_level,
                )
            } else {
                (
                    QuestionAction::Repeat,
                    stored.clone(),
                    self.stored_decision_level,
                )
            }
        } else {
            if self.prior_grant.is_some() {
                return Err(Refusal::InvalidProof);
            }
            (
                QuestionAction::Install,
                proposed,
                self.proposed_decision_level,
            )
        };

        let checked = validate(&question, self.wire_mode_present)?;
        let params = &checked.admission.params;
        if self.indications.requires_no_card && !params.card_never() {
            return Err(Refusal::CardNotForbidden);
        }
        let fixed_level = level
            .filter(|level| {
                params.service_tier.is_none()
                    && params.decision_id.as_deref() == Some(level.decision_id)
            })
            .map(|level| level.level);
        Ok(PreparedQuestion {
            action,
            question,
            checked,
            current_candidates: fresh.admission.params.candidates.accounts,
            fixed_level,
        })
    }
}

fn pending_for<'a>(
    operations: &'a Operations,
    submission: &str,
) -> Result<&'a Pending, QuestionRefusal> {
    let mut matching = operations
        .queue
        .iter()
        .filter(|pending| pending.submission_id == submission);
    let pending = matching.next().ok_or(QuestionRefusal::MissingPending)?;
    if matching.next().is_some() {
        return Err(QuestionRefusal::AmbiguousPending);
    }
    if pending.wait_for_account != Some(true)
        || pending.send_id.as_deref().is_none_or(str::is_empty)
    {
        return Err(QuestionRefusal::IneligiblePending);
    }
    Ok(pending)
}

fn scope_continues(stored: Option<&SessionScope>, authorized: Option<&SessionScope>) -> bool {
    match (stored, authorized) {
        (None, None) => true,
        (Some(stored), Some(authorized)) if stored.scope_epoch <= authorized.scope_epoch => {
            SessionScope {
                scope_epoch: authorized.scope_epoch,
                ..stored.clone()
            } == *authorized
        }
        _ => false,
    }
}

struct Differences {
    choice: bool,
    candidates: bool,
}

fn differences(
    old: &ValidatedAccountQuestion,
    fresh: &ValidatedAccountQuestion,
) -> Result<Differences, QuestionRefusal> {
    let (a, b) = (&old.admission.params, &fresh.admission.params);
    // Scope is checked separately. Neither the conversation key nor its source can change.
    if a.conversation_key != b.conversation_key
        || old.admission.conversation_key_source != fresh.admission.conversation_key_source
    {
        return Err(QuestionRefusal::ConversationChanged);
    }

    // These are the fields a change of the person's choice can replace.
    let choice = old.provider != fresh.provider
        || old.model != fresh.model
        || a.provider != b.provider
        || a.model != b.model
        || a.pool != b.pool
        || old.admission.auth_method != fresh.admission.auth_method
        || old.admission.pinned_credential_id != fresh.admission.pinned_credential_id
        || a.requested_account_credential_id() != b.requested_account_credential_id()
        || a.service_tier.as_deref().unwrap_or("standard")
            != b.service_tier.as_deref().unwrap_or("standard");

    // Compare exact (account id, credential id) pairs even for OAuth. Neither candidate order
    // nor the digest of the vault listing affects which pairs are offered.
    let candidates = candidate_set(&a.candidates.accounts) != candidate_set(&b.candidates.accounts);
    // The decision id only guards a changed choice. A no-card requirement checks `card: never`
    // on the selected body, not whether the two card forms differ. The base wire model only
    // affects whether the selected body can be used. The admission id, warm-credential hint,
    // estimated input bytes, hold-wait limit, head-turn priority, and current time do not define
    // a new question. Validation requires `affinity_model` to equal the routing model, and
    // `mode`, `caller` and `initial_input_estimated` each have only one legal value.
    Ok(Differences { choice, candidates })
}

fn candidate_set(accounts: &[AdmissionCandidate]) -> BTreeSet<(&str, &str)> {
    accounts
        .iter()
        .map(|a| (a.account_id.as_str(), a.credential_id.as_str()))
        .collect()
}

#[cfg(test)]
mod tests;
