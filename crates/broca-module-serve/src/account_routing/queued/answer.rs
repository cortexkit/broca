//! Checks offers before refreshing the queue, then checks time and counts the final answer.

use super::{
    grant_validity, pending_for, GrantValidity, PreparedQuestion, QuestionRefusal, QueuedGrantProof,
};
use crate::account_routing::{
    classify_refusal, decision, AccountChoice, AccountForOutcome, Candidate, Candidates,
    ChoiceRefusal, Counters, ListingCache, TierRefusal, SELECTION_DISABLED,
};
use broca_core::{AccountSelectionRefusal, RoutingUnavailable};
use broca_protocol::{AuthMethod, BindIdentity, LogicalServiceTier};
use broca_records::record::{ACCOUNT_DECISION_AUTH_REQUIRED, ACCOUNT_DECISION_ROUTED};
use broca_session_store::{
    fold::operations::Operations,
    record::{AccountQuestion, AdmissionCandidate},
};
use cortexkit_role_routing::{account::BudgetHold, limits::ResolvedLimits};
use std::fmt;
use tokio::time::Instant;

pub(super) struct QueuedAnswer {
    pub question: AccountQuestion,
    pub outcome: QueuedExchangeOutcome,
}

impl fmt::Debug for QueuedAnswer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("QueuedAnswer([redacted])")
    }
}

/// The result of one exchange. A grant is not permission to schedule the send.
pub enum QueuedExchangeOutcome {
    Routed {
        choice: AccountChoice,
        admission_valid_until_ms: u64,
        proof: QueuedGrantProof,
    },
    AuthRequired(AccountChoice),
    Refused(ChoiceRefusal),
    /// Routing refused the current saved question at a spending limit. The proof can only
    /// authorize placing the queued input together with a pre-model pause or end.
    SpendingRefused {
        refusal: AccountSelectionRefusal,
        proof: super::spending::QueuedSpendLimitProof,
    },
    Unusable(UnusableGrant),
    Refresh(RefreshFailure),
    QuestionRefused(QuestionRefusal),
    ScopedTransportUnavailable,
    /// The barrier failed or its result was lost. Read the stored state on the next attempt.
    AppendFailed,
}

impl fmt::Debug for QueuedExchangeOutcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Routed { .. } => f.write_str("Routed([redacted])"),
            Self::AuthRequired(_) => f.write_str("AuthRequired([redacted])"),
            Self::Refused(_) => f.write_str("Refused([redacted])"),
            Self::SpendingRefused { .. } => f.write_str("SpendingRefused([redacted])"),
            Self::Unusable(grant) => f.debug_tuple("Unusable").field(grant).finish(),
            Self::Refresh(failure) => f.debug_tuple("Refresh").field(failure).finish(),
            Self::QuestionRefused(refusal) => {
                f.debug_tuple("QuestionRefused").field(refusal).finish()
            }
            Self::ScopedTransportUnavailable => f.write_str("ScopedTransportUnavailable"),
            Self::AppendFailed => f.write_str("AppendFailed"),
        }
    }
}

/// A checked grant for a recorded account settles the question's spending decision even if it
/// cannot authorize a start. Only an admission-expired proof independently permits replacement;
/// otherwise the next attempt's inputs decide whether to repeat or replace the question.
#[derive(Debug)]
pub enum UnusableGrant {
    NoLongerOffered,
    Temporary,
    AdmissionExpired {
        admission_valid_until_ms: u64,
        proof: QueuedGrantProof,
    },
    HoldExpired,
}

#[derive(Debug, PartialEq, Eq)]
pub enum RefreshFailure {
    ReadFailed,
    /// A successful refresh proved that the checked id is no longer current.
    /// [`exchange_queued_account`](super::exchange_queued_account) has already scheduled its
    /// release to routing; the caller need not release it again.
    NoLongerCurrent,
    /// Not enough evidence to return an answer or give back the id.
    Unconfirmed(QuestionRefusal),
}

/// A provisional answer to exactly `prepared.question`. A choice cannot be used until the
/// caller refreshes the queue and finalizes it. Drop this value if the exchange is abandoned.
pub(super) struct PendingAnswer<'a> {
    prepared: &'a PreparedQuestion,
    outcome: Provisional,
}

enum Provisional {
    Pick(CheckedPick),
    AuthRequired(Option<String>),
    Refused(ChoiceRefusal, Option<&'static str>),
    Unusable(UnusableGrant),
}

struct CheckedPick {
    account_id: String,
    credential_id: String,
    decision_id: Option<String>,
    service_tier_chosen: Option<String>,
    budget_hold: Option<BudgetHold>,
    limits: Option<Box<ResolvedLimits>>,
    admission_end: Option<u64>,
}

impl<'a> PendingAnswer<'a> {
    /// Pass the reply from `RoutingClient::account_for_saved` for `prepared.checked.admission`,
    /// or a refusal or timeout that prevented asking routing. `account_for_saved` verifies the
    /// reply's shape, admission, provider, method, decision and level before returning a pick.
    pub(super) fn evaluate(
        prepared: &'a PreparedQuestion,
        saved_outcome: (AccountForOutcome, Option<u64>),
        listing: &ListingCache,
        catalog_serves: &(dyn Fn(&str) -> bool + Send + Sync),
        budget_ms: u64,
    ) -> Self {
        use AccountForOutcome as From;
        use ChoiceRefusal as Refusal;
        use Provisional as To;

        let (outcome, admission_end) = saved_outcome;
        let outcome = match outcome {
            From::Chosen {
                account_id,
                credential_id,
                decision_id,
                service_tier_chosen,
                budget_hold,
                limits,
                ..
            } => check_pick(
                prepared,
                CheckedPick {
                    account_id,
                    credential_id,
                    decision_id,
                    service_tier_chosen,
                    budget_hold,
                    limits,
                    admission_end,
                },
                listing,
                catalog_serves,
            ),
            From::AuthRequired { decision_id } => To::AuthRequired(decision_id),
            From::SelectionDisabled { decision_id } => To::Refused(
                Refusal::Refused(AccountSelectionRefusal {
                    routing_code: SELECTION_DISABLED.into(),
                    retry_after_s: None,
                    resets_at_ms: None,
                    routing_detail: None,
                    decision_id,
                    class: classify_refusal(SELECTION_DISABLED),
                }),
                Some("refused"),
            ),
            From::Refused(refusal) => To::Refused(Refusal::Refused(refusal), Some("refused")),
            From::CatalogWithdrawn => To::Refused(Refusal::CatalogWithdrawn, Some("refused")),
            From::ScopeEnded { code } => To::Refused(Refusal::ScopeEnded { code }, None),
            From::TierRefused(refusal) => tier_refused(refusal),
            From::NoDecisionWithinBudget => To::Refused(deadline_refusal(budget_ms), None),
            From::Unreachable(_) => To::Refused(unreachable(), None),
        };
        Self { prepared, outcome }
    }

    /// Consume the provisional answer after `Writer::caught_up`. A read failure provides no
    /// evidence of removal. Only a confirmed grant may sample the clock or issue a proof.
    pub(super) fn finish(
        self,
        refreshed: Result<&Operations, RefreshFailure>,
        bind: &BindIdentity,
        submission_id: &str,
        now_ms: impl FnOnce() -> u64,
        counters: &Counters,
    ) -> QueuedAnswer {
        let question = &self.prepared.question;
        let (outcome, counter) = match refreshed {
            Ok(refreshed) => match confirm_current(refreshed, submission_id, self.prepared) {
                Ok(()) => self.finish_current(refreshed, bind, submission_id, now_ms),
                Err(failure) => (QueuedExchangeOutcome::Refresh(failure), None),
            },
            Err(failure) => (QueuedExchangeOutcome::Refresh(failure), None),
        };
        if let Some(counter) = counter {
            counters.bump(counter);
        }
        QueuedAnswer {
            question: question.clone(),
            outcome,
        }
    }

    fn finish_current(
        self,
        refreshed: &Operations,
        bind: &BindIdentity,
        submission_id: &str,
        now_ms: impl FnOnce() -> u64,
    ) -> (QueuedExchangeOutcome, Option<&'static str>) {
        use QueuedExchangeOutcome as To;

        let question = &self.prepared.question;
        let saved = &self.prepared.checked.admission;
        let params = &saved.params;
        let saved_decision = |path, admission_id, decision_id| {
            let mut decision = decision(path, admission_id, decision_id);
            decision.conversation_key = Some(params.conversation_key.clone());
            decision.conversation_key_source = Some(saved.conversation_key_source.clone());
            decision
        };
        match self.outcome {
            Provisional::AuthRequired(decision_id) => (
                To::AuthRequired(AccountChoice::AuthRequired(saved_decision(
                    ACCOUNT_DECISION_AUTH_REQUIRED,
                    None,
                    decision_id,
                ))),
                None,
            ),
            Provisional::Refused(refusal, counter) => (To::Refused(refusal), counter),
            Provisional::Unusable(grant) => (To::Unusable(grant), None),
            Provisional::Pick(pick) => match check_grant_after_refresh(
                refreshed,
                bind,
                submission_id,
                question,
                pick.admission_end,
                pick.budget_hold.as_ref(),
                now_ms,
            ) {
                GrantTimeCheck::StillValid(mut proof) => {
                    let decision = saved_decision(
                        ACCOUNT_DECISION_ROUTED,
                        Some(params.admission_id.clone()),
                        pick.decision_id,
                    );
                    proof.selected = Some(Box::new(super::start::Selection {
                        credential: pick.credential_id.clone(),
                        decision: crate::account_routing::routed_decision(
                            &decision,
                            &pick.account_id,
                            &pick.credential_id,
                        ),
                        level: pick.service_tier_chosen.clone(),
                    }));
                    (
                        To::Routed {
                            choice: AccountChoice::Routed {
                                account_id: pick.account_id,
                                credential_id: pick.credential_id,
                                method: saved.auth_method,
                                decision,
                                admission_valid_until_ms: None,
                                view_digest: params.candidates.view_digest.clone(),
                                service_tier_chosen: pick.service_tier_chosen,
                                budget_hold: pick.budget_hold.map(|hold| {
                                    Box::new(super::super::RoutedBudgetHold::from_saved(
                                        hold, params,
                                    ))
                                }),
                                limits: pick.limits,
                            },
                            admission_valid_until_ms: proof.admission_end_ms,
                            proof,
                        },
                        Some("routed"),
                    )
                }
                GrantTimeCheck::AdmissionExpired(proof) => (
                    To::Unusable(UnusableGrant::AdmissionExpired {
                        admission_valid_until_ms: proof.admission_end_ms,
                        proof,
                    }),
                    None,
                ),
                GrantTimeCheck::HoldExpired => (To::Unusable(UnusableGrant::HoldExpired), None),
                GrantTimeCheck::MissingAdmissionEnd => (To::Refused(unreachable()), None),
                GrantTimeCheck::QuestionNotConfirmed => (
                    To::Refresh(RefreshFailure::Unconfirmed(
                        QuestionRefusal::InvalidQuestion,
                    )),
                    None,
                ),
            },
        }
    }
}

pub(super) fn remaining_budget_ms(entry: Instant, deadline: Instant) -> u64 {
    deadline.saturating_duration_since(entry).as_millis() as u64
}

pub(super) fn deadline_refusal(budget_ms: u64) -> ChoiceRefusal {
    ChoiceRefusal::Unavailable(RoutingUnavailable::no_decision_within_budget(budget_ms))
}

fn unreachable() -> ChoiceRefusal {
    ChoiceRefusal::Unavailable(RoutingUnavailable::unreachable())
}

fn tier_refused(refusal: TierRefusal) -> Provisional {
    Provisional::Refused(ChoiceRefusal::ServiceTier(refusal), Some("tier_refused"))
}

fn check_pick(
    prepared: &PreparedQuestion,
    pick: CheckedPick,
    listing: &ListingCache,
    catalog_serves: &(dyn Fn(&str) -> bool + Send + Sync),
) -> Provisional {
    let saved = &prepared.checked.admission;
    let params = &saved.params;
    if params.service_tier.is_none() && params.decision_id.is_some() {
        let chosen = pick.service_tier_chosen.as_deref().unwrap_or("standard");
        if prepared.fixed_level.is_none()
            || LogicalServiceTier::parse(chosen) != prepared.fixed_level
        {
            return tier_refused(TierRefusal::Answer {
                asked: prepared.fixed_level.map(|level| level.as_str().to_owned()),
                chosen: Some(chosen.to_owned()),
            });
        }
    }

    let method = saved.auth_method;
    let offered = |accounts: &[AdmissionCandidate]| {
        Candidates {
            view_digest: String::new(),
            accounts: accounts
                .iter()
                .map(|pair| Candidate {
                    account_id: pair.account_id.clone(),
                    credential_id: pair.credential_id.clone(),
                })
                .collect(),
        }
        .offers_for_method(&pick.account_id, &pick.credential_id, method)
    };
    if !offered(&params.candidates.accounts) {
        return Provisional::Refused(
            ChoiceRefusal::Unavailable(RoutingUnavailable::invalid_pick()),
            Some("invalid_pick"),
        );
    }
    if !offered(&prepared.current_candidates) {
        return Provisional::Unusable(UnusableGrant::NoLongerOffered);
    }
    let Some((listing, false)) = listing.get() else {
        return Provisional::Unusable(UnusableGrant::Temporary);
    };
    let eligible = match saved.pinned_credential_id.as_deref() {
        Some(pinned) => Candidates::pinned(&listing, method, pinned),
        None if method == AuthMethod::ApiKey => {
            Candidates::api_keys(&listing, &params.provider, catalog_serves)
        }
        None if method == AuthMethod::Gateway => {
            Candidates::gateway_keys(&listing, &params.provider)
        }
        None => Candidates::from_listing(&listing, method, &params.provider),
    };
    if eligible.offers_for_method(&pick.account_id, &pick.credential_id, method) {
        Provisional::Pick(pick)
    } else {
        Provisional::Unusable(UnusableGrant::NoLongerOffered)
    }
}

/// Distinguish proof of removal from a snapshot that cannot confirm ownership. A same-id body
/// mismatch must not release the id, since the current question still owns it.
pub(super) fn confirm_current(
    refreshed: &Operations,
    submission_id: &str,
    prepared: &PreparedQuestion,
) -> Result<(), RefreshFailure> {
    let pending = match pending_for(refreshed, submission_id) {
        Ok(pending) => pending,
        Err(QuestionRefusal::MissingPending) => return Err(RefreshFailure::NoLongerCurrent),
        Err(why) => return Err(RefreshFailure::Unconfirmed(why)),
    };
    let Some(current) = pending.account_question.as_deref() else {
        return Err(RefreshFailure::NoLongerCurrent);
    };
    if current == &prepared.question {
        return Ok(());
    }
    if current.validated(submission_id, true).is_ok_and(|current| {
        current.admission.params.admission_id != prepared.checked.admission.params.admission_id
    }) {
        return Err(RefreshFailure::NoLongerCurrent);
    }
    Err(RefreshFailure::Unconfirmed(
        QuestionRefusal::InvalidQuestion,
    ))
}

#[derive(Debug)]
pub(super) enum GrantTimeCheck {
    StillValid(QueuedGrantProof),
    AdmissionExpired(QueuedGrantProof),
    HoldExpired,
    MissingAdmissionEnd,
    /// The exact question could not be confirmed. This alone does not authorize a release.
    QuestionNotConfirmed,
}

/// Classify a grant that passed the saved approval, level and offer checks. After those checks,
/// the caller must await `Writer::caught_up` successfully on the writer for `bind` and pass its
/// operations snapshot as `refreshed`. `checked_question` is the exact body sent. Routing's
/// `BudgetHold` always has an expiry; `account_for_saved` treats a reply missing it as malformed.
pub(super) fn check_grant_after_refresh(
    refreshed: &Operations,
    bind: &BindIdentity,
    submission_id: &str,
    checked_question: &AccountQuestion,
    admission_end_ms: Option<u64>,
    budget_hold: Option<&BudgetHold>,
    now_ms: impl FnOnce() -> u64,
) -> GrantTimeCheck {
    let current = pending_for(refreshed, submission_id)
        .ok()
        .and_then(|pending| pending.account_question.as_deref());
    if current != Some(checked_question) {
        return GrantTimeCheck::QuestionNotConfirmed;
    }
    let Some(admission_end_ms) = admission_end_ms else {
        return GrantTimeCheck::MissingAdmissionEnd;
    };
    let hold_end_ms = budget_hold.map(|hold| hold.expires_at_ms);
    let proof = || QueuedGrantProof {
        bind: bind.clone(),
        submission_id: submission_id.to_owned(),
        question: checked_question.clone(),
        admission_end_ms,
        hold_end_ms,
        selected: None,
    };
    match grant_validity(admission_end_ms, hold_end_ms, now_ms()) {
        GrantValidity::StillValid => GrantTimeCheck::StillValid(proof()),
        GrantValidity::AdmissionExpired => GrantTimeCheck::AdmissionExpired(proof()),
        GrantValidity::HoldExpired => GrantTimeCheck::HoldExpired,
    }
}
