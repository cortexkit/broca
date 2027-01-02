use super::*;
use broca_protocol::spend_budget::RefuseReason;
use broca_protocol::SpendDeclined;
use broca_session_store::record::{StepSpendPhase, StepSpendQuestion};
use serde_json::Value;
use std::collections::HashSet;

/// A durable step debit which can be asked without running the turn or changing the question.
#[derive(Clone)]
pub struct WaitingStepQuestion {
    budget: Arc<RunBudget>,
    question: Arc<StepSpendQuestion>,
    returned: Arc<Mutex<HashSet<(String, String)>>>,
}

pub enum StepRepeat {
    Unanswered,
    Limited(Box<SpendLimitReached>),
    Declined(RepeatedDecline),
    Changed,
    Allowed(RepeatedHold),
}

impl WaitingStepQuestion {
    pub fn new(budget: Arc<RunBudget>, question: StepSpendQuestion) -> Option<Self> {
        (budget.writes_spend_checks()
            && question.phase() != StepSpendPhase::Lookup
            && !question.issuer().is_empty())
        .then(|| Self {
            budget,
            question: Arc::new(question),
            returned: Arc::default(),
        })
    }

    pub fn same_debit(&self, other: &Self) -> bool {
        self.question == other.question
    }

    pub async fn ask(self, stop: CancellationToken) -> StepRepeat {
        let deadline = self.budget.exact_deadline();
        let found = tokio::select! {
            biased;
            () = stop.cancelled() => return StepRepeat::Unanswered,
            owner = tokio::time::timeout_at(deadline, self.budget.owner.spend_check_owner()) => owner.ok().flatten(),
        };
        let Some(owner) = found.filter(|owner| owner.running) else {
            return StepRepeat::Unanswered;
        };
        let terms = self.question.terms();
        if owner.issuer != self.question.issuer()
            || (terms.run_id().is_some() && !owner.accepts_named_step(terms.est_cost_nanos()))
        {
            return StepRepeat::Changed;
        }
        let unpriced = terms.est_cost_nanos().is_none();
        if unpriced
            && (!owner.accepts_unpriced || (terms.hold_id().is_some() && !owner.extends_unpriced))
        {
            return StepRepeat::Unanswered;
        }
        let known = self
            .budget
            .exact_hold()
            .map(|(hold, issuer)| (issuer, hold));
        let dispatch = self.budget.model_dispatch();
        let late =
            LateCallHolds::for_repeat(known.clone(), stop.clone(), dispatch, self.returned.clone());
        let reply = tokio::time::timeout_at(
            deadline,
            self.budget.owner.exact_call_verdict(
                &owner,
                step_question_params(&self.question),
                unpriced,
                &stop,
                deadline,
                late,
            ),
        )
        .await;
        match reply {
            Ok(SpendCheckReply::Answer(answer)) => match *answer {
                Verdict::Refuse { limit }
                    if matches!(limit.effective_reason(), RefuseReason::Declined) =>
                {
                    StepRepeat::Declined(RepeatedDecline::Tracker(
                        self.question,
                        SpendDeclined::from_answer(&SpendLimitReached::new(limit))
                            .expect("a declined limit ends the turn"),
                    ))
                }
                Verdict::Allow {
                    hold_id: Some(hold),
                    hold_expires_at_ms,
                } => StepRepeat::Allowed(RepeatedHold {
                    budget: self.budget,
                    returned: self.returned,
                    run_id: self.question.run_id().to_owned(),
                    stop,
                    known,
                    dispatch,
                    hold: Some((owner.issuer, hold, hold_expires_at_ms)),
                }),
                other => match step_limit_detail(other) {
                    Some(detail) => StepRepeat::Limited(Box::new(detail)),
                    None => StepRepeat::Changed,
                },
            },
            // Only a step's own question keeps the refusal's exact text, for a search of another key.
            // The turn asks it again when it wakes.
            Ok(SpendCheckReply::Damaged(_) | SpendCheckReply::RefusedLimit { .. }) => {
                StepRepeat::Changed
            }
            Ok(SpendCheckReply::Unanswered | SpendCheckReply::PayerRefused(_)) | Err(_) => {
                StepRepeat::Unanswered
            }
        }
    }
}

/// A terminal reply belongs to one exact question, and is only carried to its next wake.
pub enum RepeatedDecline {
    Tracker(Arc<StepSpendQuestion>, SpendDeclined),
    Routing { params: Value, refusal: Vec<u8> },
}

impl RunBudget {
    pub fn stage_repeated_decline(&self, pause_seq: u64, decline: RepeatedDecline) {
        self.state.lock().unwrap().repeated_decline = Some((pause_seq, decline));
    }

    pub fn clear_repeated_decline(&self) {
        self.state.lock().unwrap().repeated_decline = None;
    }

    pub(crate) fn take_tracker_decline(
        &self,
        pause_seq: u64,
        question: &StepSpendQuestion,
    ) -> Option<SpendDeclined> {
        match self.state.lock().unwrap().repeated_decline.take() {
            Some((seq, RepeatedDecline::Tracker(asked, decline)))
                if seq == pause_seq && asked.as_ref() == question =>
            {
                Some(decline)
            }
            _ => None,
        }
    }

    pub fn take_routing_decline(&self, pause_seq: u64, params: &Value) -> Option<Vec<u8>> {
        match self.state.lock().unwrap().repeated_decline.take() {
            Some((
                seq,
                RepeatedDecline::Routing {
                    params: asked,
                    refusal,
                },
            )) if seq == pause_seq && &asked == params => Some(refusal),
            _ => None,
        }
    }
}

/// A verdict carrying a hold owns its cleanup until the actor takes it into the budget.
pub struct RepeatedHold {
    budget: Arc<RunBudget>,
    returned: Arc<Mutex<HashSet<(String, String)>>>,
    run_id: String,
    stop: CancellationToken,
    known: Option<(String, String)>,
    dispatch: ModelDispatch,
    hold: Option<(String, String, Option<u64>)>,
}

impl RepeatedHold {
    pub fn accept(mut self) {
        if let Some((issuer, hold, expires)) = self.hold.take() {
            // An earlier timed-out repeat can still answer with this same reservation.
            self.returned
                .lock()
                .unwrap()
                .insert((issuer.clone(), hold.clone()));
            self.budget.exact_hold_answer(&issuer, Some(hold), expires);
        }
    }

    pub fn discard(mut self) {
        self.release();
    }

    fn release(&mut self) {
        let Some((issuer, hold, _)) = self.hold.take() else {
            return;
        };
        let key = (issuer, hold);
        if self.known.as_ref() == Some(&key) || !self.returned.lock().unwrap().insert(key.clone()) {
            return;
        }
        drop(
            Reservation::at(
                self.budget.owner.clone(),
                self.budget.session.clone(),
                self.run_id.clone(),
                Some(key.1),
                Some(&key.0),
            )
            .for_run(false, self.dispatch),
        );
    }
}

impl Drop for RepeatedHold {
    fn drop(&mut self) {
        if self.stop.is_cancelled() {
            self.release();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spend_limit::{BudgetReply, HoldRelease, Question, VerdictRequest};
    use broca_protocol::BindIdentity;
    use serde_json::json;

    struct NoOwner;

    #[async_trait::async_trait]
    impl crate::spend_limit::BudgetOwner for NoOwner {
        fn needs_check(&self, _: &broca_records::record::AuthSelection) -> bool {
            true
        }

        fn rates(&self, _: &str, _: &str) -> Option<broca_provider::spec::CostSchedule> {
            None
        }

        async fn verdict(
            &self,
            _: &BindIdentity,
            _: Option<&broca_protocol::SessionScope>,
            _: VerdictRequest,
            _: Question,
            _: tokio::time::Instant,
        ) -> BudgetReply {
            panic!("a stored no asks nobody")
        }

        async fn release(&self, _: HoldRelease<'_>) -> bool {
            panic!("a stored no holds nothing")
        }
    }

    /// Another Spending Tracker than the one that placed the hold, such as after a restore.
    struct AnotherTracker;

    #[async_trait::async_trait]
    impl crate::spend_limit::BudgetOwner for AnotherTracker {
        fn needs_check(&self, _: &broca_records::record::AuthSelection) -> bool {
            true
        }

        fn rates(&self, _: &str, _: &str) -> Option<broca_provider::spec::CostSchedule> {
            None
        }

        fn writes_spend_checks(&self) -> bool {
            true
        }

        async fn spend_check_owner(&self) -> Option<SpendCheckOwner> {
            Some(SpendCheckOwner {
                issuer: "another".into(),
                instance: None,
                running: true,
                accepts_unpriced: true,
                extends_unpriced: true,
                reports_limits: true,
                approves_runs: true,
                releases_unused: true,
                approves_at_placement: true,
            })
        }

        async fn exact_call_verdict(
            &self,
            _: &SpendCheckOwner,
            _: Value,
            _: bool,
            _: &CancellationToken,
            _: tokio::time::Instant,
            _: LateCallHolds,
        ) -> SpendCheckReply {
            panic!("only the Tracker that placed the hold knows it")
        }

        async fn verdict(
            &self,
            _: &BindIdentity,
            _: Option<&broca_protocol::SessionScope>,
            _: VerdictRequest,
            _: Question,
            _: tokio::time::Instant,
        ) -> BudgetReply {
            panic!("a repeat asks the exact question")
        }

        async fn release(&self, _: HoldRelease<'_>) -> bool {
            panic!("nothing was granted")
        }
    }

    /// The turn itself has to wake and start anew with the Tracker that is there now.
    #[tokio::test]
    async fn another_tracker_is_not_asked_about_the_first_ones_hold() {
        let question = StepSpendQuestion::new(
            broca_session_store::record::StepSpendQuestionInput {
                run_id: "r1".into(),
                step_id: 1,
                placement_id: "r1".into(),
                issuer: "tracker".into(),
                started_at_ms: 1,
                credential_id: "apikey:a".into(),
                phase: StepSpendPhase::Placement,
            },
            r#"{"est_cost_nanos":42,"kind":"model"}"#,
        )
        .unwrap();
        let budget = Arc::new(RunBudget::new(
            Arc::new(AnotherTracker),
            BindIdentity::new("/", "h", "s"),
        ));
        let waiting = WaitingStepQuestion::new(budget, question).expect("a debit can be repeated");
        assert!(matches!(
            waiting.ask(CancellationToken::new()).await,
            StepRepeat::Changed
        ));
    }

    /// A no from Routing ends only the turn that waits with exactly that question, and only once.
    #[test]
    fn a_no_from_routing_counts_only_for_its_own_question() {
        let budget = RunBudget::new(Arc::new(NoOwner), BindIdentity::new("/", "h", "s"));
        let asked = json!({"admission_id": "r1", "model": "m"});
        let other = json!({"admission_id": "r1", "model": "another"});
        let stage = || {
            budget.stage_repeated_decline(
                7,
                RepeatedDecline::Routing {
                    params: asked.clone(),
                    refusal: b"no".to_vec(),
                },
            );
        };
        for (seq, params) in [(7, &other), (8, &asked)] {
            stage();
            assert_eq!(budget.take_routing_decline(seq, params), None);
            assert_eq!(budget.take_routing_decline(7, &asked), None, "it is gone");
        }
        stage();
        assert_eq!(budget.take_routing_decline(7, &asked), Some(b"no".to_vec()));
        assert_eq!(budget.take_routing_decline(7, &asked), None);
    }
}
