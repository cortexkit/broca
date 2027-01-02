use super::*;

impl RunBudget {
    /// Ask for an optional send without changing the state of the run's ordinary dispatch check.
    pub(crate) async fn check_optional(
        &self,
        scope: Option<&SessionScope>,
        run_id: &str,
        selection: &AuthSelection,
        step: u64,
        cost: StepCost,
    ) -> bool {
        let Some(hold_request_id) = self.hold_request_id(run_id) else {
            return false;
        };
        let deadline = Instant::now() + self.owner.bound();
        let mut step_request = request(&priced_step_id(run_id, step), selection, cost.nanos)
            .with_card(CardPolicy::Never);
        step_request.hold_id = match self.usable_hold() {
            Some(hold) => Some(hold),
            None => {
                let open = Self::opening_request(&hold_request_id, &step_request);
                match self.ask(scope, open, None, deadline).await {
                    BudgetReply::Answer(answer) => match *answer {
                        Verdict::Allow { hold_id, .. } => {
                            if self.is_marked() && hold_id.is_none() {
                                return false;
                            }
                            if let Some(hold) = &hold_id {
                                self.learn_hold(hold.clone());
                            }
                            hold_id
                        }
                        _ => return false,
                    },
                    BudgetReply::Removed => return !self.is_marked(),
                    BudgetReply::Unavailable => return false,
                }
            }
        };

        // Even a lookup that found no applicable limit did not check this send's estimate.
        // A standalone hold must use the admission id so the run's bill can find it.
        let standalone = step_request.hold_id.is_none();
        if standalone {
            step_request.request_id = hold_request_id.into_owned();
        }
        // Do not remember this question for cleanup: repeating an unanswered standalone ask
        // there could acquire a new hold for a send that was skipped.
        let reply = if cost.unpriced {
            let id = if standalone {
                step_request.request_id.clone()
            } else if let Some(id) = unpriced_step_id(run_id, step) {
                id
            } else {
                return false;
            };
            let unpriced = without_estimate(&id, &step_request).with_card(CardPolicy::Never);
            self.ask_unpriced(scope, unpriced, Question::Dispatch, deadline)
                .await
                .unwrap_or(BudgetReply::Unavailable)
        } else {
            self.ask(scope, step_request, None, deadline).await
        };
        match reply {
            BudgetReply::Answer(answer) => match *answer {
                Verdict::Allow { hold_id, .. } => {
                    self.learn_step_hold(hold_id);
                    true
                }
                _ => false,
            },
            BudgetReply::Removed => !self.is_marked(),
            BudgetReply::Unavailable => false,
        }
    }
}
