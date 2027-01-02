use broca_protocol::spend_budget::{CardPolicy, Verdict};
use broca_protocol::SessionScope;
use broca_session_store::record::{StepSpendPhase, StepSpendQuestion};
use serde_json::{json, Value};
use tokio::time::Instant;

use super::{RecheckGuard, RunBudget};
use crate::payer_confirmation::{PayerConfirmation, PayerPermit};
use broca_core::payer_observation::PayerFailure;

#[cfg(test)]
mod tests;

/// A debit is encoded identically for the first ask and any replay of its saved terms.
pub(crate) fn step_question_params(question: &StepSpendQuestion) -> Value {
    let terms = question.terms();
    let mut wire = json!({
        "request_id": question.wire_request_id(),
        "credential_id": question.credential_id(),
        "kind": terms.kind(),
    });
    let map = wire
        .as_object_mut()
        .expect("verdict parameters are an object");
    for (field, value) in [
        ("agent_id", terms.agent_id().map(Value::from)),
        ("card", terms.card().map(|card| json!(card))),
        ("est_cost_nanos", terms.est_cost_nanos().map(Value::from)),
        ("hold_id", terms.hold_id().map(Value::from)),
        ("project_id", terms.project_id().map(Value::from)),
        ("run_id", terms.run_id().map(Value::from)),
    ] {
        if let Some(value) = value {
            map.insert(field.to_owned(), value);
        }
    }
    wire
}

/// A row in the same catalog response used to learn whether limits are installed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpendCheckOwner {
    pub issuer: String,
    pub instance: Option<String>,
    pub running: bool,
    pub accepts_unpriced: bool,
    pub extends_unpriced: bool,
    pub reports_limits: bool,
    pub approves_runs: bool,
    pub releases_unused: bool,
    pub approves_at_placement: bool,
}

impl SpendCheckOwner {
    pub(crate) fn accepts_named_step(&self, estimate: Option<u64>) -> bool {
        self.approves_runs && (estimate != Some(0) || self.approves_at_placement)
    }
}

#[test]
fn first_step_grant_zero_steps_need_the_placement_approval_capability() {
    let mut owner = SpendCheckOwner {
        issuer: "tracker".into(),
        instance: None,
        running: true,
        accepts_unpriced: true,
        extends_unpriced: true,
        reports_limits: true,
        approves_runs: false,
        releases_unused: false,
        approves_at_placement: false,
    };
    assert!(!owner.accepts_named_step(Some(1)));
    owner.approves_runs = true;
    assert!(owner.accepts_named_step(Some(1)));
    assert!(owner.accepts_named_step(None));
    assert!(!owner.accepts_named_step(Some(0)));
    owner.approves_at_placement = true;
    assert!(owner.accepts_named_step(Some(0)));
}

/// Fields supplied by the transport before the original question goes out. Replays use the
/// fields in the saved question instead of obtaining another stamp.
#[derive(Default)]
pub struct SpendCheckStamp {
    pub agent_id: Option<String>,
    pub project_id: Option<String>,
    pub card: Option<CardPolicy>,
}

#[derive(Clone, Debug)]
pub struct TrackerDamage {
    pub message: String,
    pub causes: Option<Value>,
}

pub enum SpendCheckReply {
    Answer(Box<Verdict>),
    /// A search keeps the validated refusal's open JSON in its record for later replay.
    RefusedLimit {
        limit: Box<broca_protocol::spend_budget::SpendLimit>,
        raw: broca_protocol::json::Json,
    },
    Unanswered,
    Damaged(TrackerDamage),
    PayerRefused(PayerFailure),
}

impl SpendCheckReply {
    pub fn into_verdict(self) -> Option<Verdict> {
        match self {
            Self::Answer(answer) => Some(*answer),
            Self::RefusedLimit { limit, .. } => Some(Verdict::Refuse { limit: *limit }),
            _ => None,
        }
    }
}

/// A checked handoff owns one candidate. The transport confirms it after opening the
/// route and holds the writer only through the first poll of the verdict request.
pub struct ExactPayer<'a> {
    pub permit: Box<PayerPermit>,
    pub confirmation: &'a dyn PayerConfirmation,
}

impl RunBudget {
    /// Ask for a named placement only while the current Tracker accepts a `run_id` on its steps.
    pub async fn names_approval_run(&self, deadline: Instant) -> bool {
        self.writes_spend_checks()
            && self.exact_owner(deadline).await.is_some_and(|owner| {
                owner.running && owner.approves_runs && owner.approves_at_placement
            })
    }

    /// Keep a routed grant's issuer when the spending writer is enabled. A hold cannot be
    /// looked up or released to whichever owner happens to be running at the next step.
    pub fn learn_routed_hold(&self, hold: String, issuer: &str) {
        if self.writes_spend_checks() {
            self.exact_hold_answer(issuer, Some(hold), None);
        } else {
            self.learn_hold(hold);
        }
    }

    /// Whether this budget can name and durably repeat an exact step question.
    pub fn writes_spend_checks(&self) -> bool {
        self.owner.writes_spend_checks()
    }

    pub(crate) fn exact_deadline(&self) -> Instant {
        Instant::now() + self.owner.bound()
    }

    pub(crate) async fn exact_owner(&self, deadline: Instant) -> Option<SpendCheckOwner> {
        let owner = tokio::time::timeout_at(deadline, self.owner.spend_check_owner())
            .await
            .ok()
            .flatten();
        self.state.lock().unwrap().exact_owner.clone_from(&owner);
        owner
    }

    pub fn spend_roster_changes(&self) -> Option<tokio::sync::watch::Receiver<()>> {
        self.owner.spend_roster_changes()
    }

    /// Accelerate a scheduled wait only when the listing names a usable owner that differs from
    /// the last one seen. Unrelated catalog changes don't cause extra verdicts.
    pub async fn spend_owner_returned(&self) -> bool {
        let previous = self.state.lock().unwrap().exact_owner.clone();
        self.exact_owner(self.exact_deadline())
            .await
            .is_some_and(|owner| {
                owner.running
                    && previous.is_none_or(|old| {
                        !old.running || old.issuer != owner.issuer || old.instance != owner.instance
                    })
            })
    }

    pub fn recover_spend_check(&self, question: &StepSpendQuestion) {
        if self.writes_spend_checks() {
            self.mark_exact_step();
            if question.phase() == StepSpendPhase::Extension {
                self.exact_hold_answer(
                    question.issuer(),
                    question.terms().hold_id().map(str::to_owned),
                    None,
                );
            }
        }
    }

    pub(crate) async fn exact_stamp(
        &self,
        scope: Option<&SessionScope>,
        deadline: Instant,
    ) -> SpendCheckStamp {
        tokio::time::timeout_at(
            deadline,
            self.owner.spend_check_stamp(&self.session, scope, deadline),
        )
        .await
        .unwrap_or_default()
    }

    pub(crate) async fn exact_ask(
        &self,
        owner: &SpendCheckOwner,
        params: Value,
        guard: RecheckGuard<'_>,
        deadline: Instant,
        payer: Option<ExactPayer<'_>>,
    ) -> SpendCheckReply {
        if payer
            .as_ref()
            .is_some_and(|payer| self.check_target(&payer.permit).is_err())
        {
            return SpendCheckReply::PayerRefused(PayerFailure::Changed);
        }
        self.owner
            .exact_step_verdict(owner, params, guard, deadline, payer)
            .await
    }

    pub(crate) fn exact_must_wait(&self) -> bool {
        self.is_marked() || self.owner.must_wait_for_verdict()
    }

    pub(crate) fn exact_placement<'a>(
        &'a self,
        run_id: &'a str,
    ) -> Option<std::borrow::Cow<'a, str>> {
        self.hold_request_id(run_id)
    }

    pub(crate) fn mark_exact_step(&self) {
        self.state.lock().unwrap().exact_step = true;
    }

    pub(crate) fn has_exact_step(&self) -> bool {
        self.state.lock().unwrap().exact_step
    }

    pub(crate) fn exact_lookup_needed(&self, completed_steps: u64) -> bool {
        completed_steps != 0 || self.has_hold() || self.is_marked()
    }

    pub(crate) fn exact_hold(&self) -> Option<(String, String)> {
        let state = self.state.lock().unwrap();
        Some((state.hold_id.clone()?, state.hold_issuer.clone()?))
    }

    pub(crate) fn exact_hold_answer(
        &self,
        issuer: &str,
        hold: Option<String>,
        expires_at_ms: Option<u64>,
    ) {
        let mut state = self.state.lock().unwrap();
        if state.hold_id != hold
            || state.hold_issuer.as_deref() != Some(issuer)
            || expires_at_ms.is_some()
        {
            state.hold_expires_at_ms = expires_at_ms;
        }
        state.hold_issuer = hold.as_ref().map(|_| issuer.to_owned());
        state.hold_id = hold;
        state.reopen = false;
    }

    pub(crate) fn exact_hold_requires_lookup(&self) -> bool {
        self.state.lock().unwrap().reopen
    }

    pub(crate) fn exact_extension_without_hold(&self) {
        self.state.lock().unwrap().reopen = true;
    }

    pub(crate) fn exact_allowed(&self, step: u64) {
        self.checked(step);
    }

    pub(crate) fn remember_exact_limit(&self, question: &StepSpendQuestion) {
        self.state.lock().unwrap().exact_limit_question = Some(Box::new(question.clone()));
    }

    pub(crate) fn exact_limit_question(&self) -> Option<StepSpendQuestion> {
        self.state
            .lock()
            .unwrap()
            .exact_limit_question
            .as_deref()
            .cloned()
    }
}
