use super::*;
use broca_session_store::record::SpendLimitDisposition;

pub(super) struct Fallback<'a> {
    pub step: u64,
    pub nth: u32,
    pub selection: &'a AuthSelection,
    pub estimate: Option<u64>,
}

pub(super) trait Questions {
    type Error;

    async fn priced(
        &mut self,
        budget: &RunBudget,
        request: VerdictRequest,
        deadline: Instant,
    ) -> Result<BudgetReply, Self::Error>;

    async fn unpriced(
        &mut self,
        budget: &RunBudget,
        request: UnpricedVerdictRequest,
        deadline: Instant,
    ) -> Result<BudgetReply, Self::Error>;
}

pub(super) struct Ordinary<'a> {
    pub scope: Option<&'a SessionScope>,
    pub paused: Option<Paused<'a>>,
}

impl Questions for Ordinary<'_> {
    type Error = Infallible;

    async fn priced(
        &mut self,
        budget: &RunBudget,
        request: VerdictRequest,
        deadline: Instant,
    ) -> Result<BudgetReply, Infallible> {
        Ok(budget.ask(self.scope, request, self.paused, deadline).await)
    }

    async fn unpriced(
        &mut self,
        budget: &RunBudget,
        request: UnpricedVerdictRequest,
        deadline: Instant,
    ) -> Result<BudgetReply, Infallible> {
        Ok(budget
            .ask_unpriced(self.scope, request, Question::Dispatch, deadline)
            .await
            .unwrap_or(BudgetReply::Unavailable))
    }
}

impl Ordinary<'_> {
    async fn step(
        &mut self,
        budget: &RunBudget,
        run_id: &str,
        held: &mut HeldRequest,
        deadline: Instant,
    ) -> BudgetReply {
        let reply = budget
            .ask_step(
                self.scope,
                (run_id, held.step),
                &mut held.quote,
                self.paused,
                deadline,
            )
            .await;
        if self.paused.is_some() && matches!(reply, BudgetReply::Unavailable) {
            // After a lookup refusal, the unanswered extension now fixes the form of its retry.
            budget.state.lock().unwrap().held_request = Some(held.clone());
        }
        reply
    }
}

fn fallback_request(id: &str, selection: &AuthSelection, estimate: u64) -> VerdictRequest {
    request(id, selection, estimate).with_card(CardPolicy::Never)
}

impl RunBudget {
    pub(super) async fn authorize_step(
        &self,
        run_id: &str,
        hold_request_id: &str,
        mut held: HeldRequest,
        questions: Ordinary<'_>,
    ) -> Result<Authorization, Infallible> {
        let answer = self
            .authorize_ordinary_step(run_id, hold_request_id, &mut held, questions)
            .await?;
        if let Authorization::Paused(pause) = &answer {
            let mut state = self.state.lock().unwrap();
            state.held_request = Some(held);
            state.latest = Some(pause.detail.clone());
        }
        Ok(answer)
    }

    async fn authorize_ordinary_step(
        &self,
        run_id: &str,
        hold_request_id: &str,
        held: &mut HeldRequest,
        mut questions: Ordinary<'_>,
    ) -> Result<Authorization, Infallible> {
        let deadline = Instant::now() + self.owner.bound();
        let hold_id = match self.usable_hold() {
            Some(hold) => hold,
            None => {
                let open = Self::opening_request(hold_request_id, &held.quote.request);
                match questions.priced(self, open, deadline).await? {
                    BudgetReply::Answer(verdict) => match *verdict {
                        Verdict::Allow { hold_id, .. } => {
                            let Some(hold) = hold_id else {
                                // Recovering a saved placement is not a reservation for this step.
                                return Ok(self.no_open_hold());
                            };
                            self.learn_hold(hold.clone());
                            hold
                        }
                        verdict => {
                            tracing::warn!(target: "budget", %run_id, "budget owner refused or carded a zero-estimate hold lookup");
                            held.quote.request.request_id = hold_request_id.to_owned();
                            let answer = pause(held, Some(hold_request_id), verdict);
                            return Ok(match answer {
                                Authorization::Unavailable if self.is_marked() => {
                                    Authorization::HoldUnconfirmed
                                }
                                answer => answer,
                            });
                        }
                    },
                    _ if self.is_marked() => return Ok(Authorization::HoldUnconfirmed),
                    other => return Ok(unanswered(other)),
                }
            }
        };
        held.quote.request.hold_id = Some(hold_id);
        let reply = questions.step(self, run_id, held, deadline).await;
        Ok(self.extension_answer(reply, Some(held)))
    }

    pub(super) async fn authorize_fallback<Q: Questions>(
        &self,
        run_id: &str,
        hold_request_id: &str,
        work: Fallback<'_>,
        mut questions: Q,
    ) -> Result<Authorization, Q::Error> {
        let deadline = Instant::now() + self.owner.bound();
        let hold_id = match self.usable_hold() {
            Some(hold) => hold,
            None => {
                let open = fallback_request(hold_request_id, work.selection, 0);
                match questions.priced(self, open, deadline).await? {
                    BudgetReply::Answer(verdict) => match *verdict {
                        Verdict::Allow { hold_id, .. } => {
                            let Some(hold) = hold_id else {
                                return Ok(self.no_open_hold());
                            };
                            self.learn_hold(hold.clone());
                            hold
                        }
                        _ => return Ok(Authorization::Refused),
                    },
                    _ if self.is_marked() => return Ok(Authorization::HoldUnconfirmed),
                    other => return Ok(unanswered(other)),
                }
            }
        };
        let id = format!(
            "{}:fallback-{}",
            priced_step_id(run_id, work.step),
            work.nth
        );
        let reply = if let Some(estimate) = work.estimate {
            let request = fallback_request(&id, work.selection, estimate).with_hold_id(hold_id);
            questions.priced(self, request, deadline).await?
        } else {
            let id = format!("{id}:unpriced");
            if id.len() > MAX_REQUEST_ID_BYTES {
                return Ok(Authorization::Refused);
            }
            let priced = fallback_request(&id, work.selection, 0).with_hold_id(hold_id);
            let request = without_estimate(&id, &priced).with_card(CardPolicy::Never);
            questions.unpriced(self, request, deadline).await?
        };
        Ok(self.extension_answer(reply, None))
    }

    fn no_open_hold(&self) -> Authorization {
        if self.is_marked() {
            Authorization::HoldUnconfirmed
        } else {
            Authorization::Ready
        }
    }

    fn extension_answer(
        &self,
        reply: BudgetReply,
        held: Option<&mut HeldRequest>,
    ) -> Authorization {
        match reply {
            BudgetReply::Answer(verdict) => match *verdict {
                Verdict::Allow { hold_id, .. } => {
                    if let Some(hold) = hold_id {
                        self.learn_hold(hold);
                    } else {
                        self.state.lock().unwrap().reopen = true;
                    }
                    Authorization::Ready
                }
                verdict => match held {
                    Some(held) => pause(held, None, verdict),
                    None => Authorization::Refused,
                },
            },
            other => unanswered(other),
        }
    }
}

fn pause(held: &mut HeldRequest, opening_id: Option<&str>, verdict: Verdict) -> Authorization {
    let Some(detail) = detail(verdict) else {
        return Authorization::Unavailable;
    };
    match SpendLimitDisposition::from_answer(detail, || {
        let request_id = if let Some(id) = opening_id {
            // The opener's answer does not resolve an already submitted extension.
            id.to_owned()
        } else {
            held.quote.request.request_id.clone()
        };
        (request_id, SpendLimitQuestion::BudgetOwner)
    }) {
        SpendLimitDisposition::Pause(pause) => Authorization::Paused(pause),
        SpendLimitDisposition::End(declined) => Authorization::Declined(declined),
    }
}

fn unanswered(reply: BudgetReply) -> Authorization {
    // Missing an extension's answer doesn't invalidate its hold. The next extension can
    // use its whole deadline without reopening the hold first.
    if matches!(reply, BudgetReply::Removed) {
        Authorization::Removed
    } else {
        Authorization::Unavailable
    }
}
