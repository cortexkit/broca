use super::*;

pub(super) enum Work<'a> {
    Step(&'a mut HeldRequest),
    Fallback {
        step: u64,
        nth: u32,
        selection: &'a AuthSelection,
        estimate: u64,
    },
}

pub(super) trait Questions {
    type Error;
    const LINKED: bool;

    async fn priced(
        &mut self,
        budget: &RunBudget,
        request: VerdictRequest,
        deadline: Instant,
    ) -> Result<BudgetReply, Self::Error>;

    async fn step(
        &mut self,
        budget: &RunBudget,
        run_id: &str,
        held: &mut HeldRequest,
        deadline: Instant,
    ) -> Result<BudgetReply, Self::Error>;

    fn validate_hold(&self, _held: &HeldRequest, _hold: Option<&str>) -> Result<(), Self::Error> {
        Ok(())
    }
}

pub(super) struct Ordinary<'a> {
    pub scope: Option<&'a SessionScope>,
    pub paused: Option<Paused<'a>>,
}

impl Questions for Ordinary<'_> {
    type Error = Infallible;
    const LINKED: bool = false;

    async fn priced(
        &mut self,
        budget: &RunBudget,
        request: VerdictRequest,
        deadline: Instant,
    ) -> Result<BudgetReply, Infallible> {
        Ok(budget.ask(self.scope, request, self.paused, deadline).await)
    }

    async fn step(
        &mut self,
        budget: &RunBudget,
        run_id: &str,
        held: &mut HeldRequest,
        deadline: Instant,
    ) -> Result<BudgetReply, Infallible> {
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
        Ok(reply)
    }
}

fn fallback_request(id: &str, selection: &AuthSelection, estimate: u64) -> VerdictRequest {
    request(id, selection, estimate).with_card(CardPolicy::Never)
}

impl RunBudget {
    pub(super) async fn authorize_step<Q: Questions>(
        &self,
        run_id: &str,
        hold_request_id: &str,
        mut held: HeldRequest,
        questions: Q,
    ) -> Result<Authorization, Q::Error> {
        let answer = self
            .authorize(run_id, hold_request_id, Work::Step(&mut held), questions)
            .await?;
        if let Authorization::Paused(pause) = &answer {
            let mut state = self.state.lock().unwrap();
            state.held_request = Some(held);
            state.latest = Some(pause.detail.clone());
        }
        Ok(answer)
    }

    pub(super) async fn authorize<Q: Questions>(
        &self,
        run_id: &str,
        hold_request_id: &str,
        work: Work<'_>,
        mut questions: Q,
    ) -> Result<Authorization, Q::Error> {
        let deadline = Instant::now() + self.owner.bound();
        let hold_id = match self.usable_hold() {
            Some(hold) => {
                if let Work::Step(held) = &work {
                    questions.validate_hold(held, Some(&hold))?;
                }
                hold
            }
            None => {
                let open = match &work {
                    Work::Step(held) => Self::opening_request(hold_request_id, &held.quote.request),
                    Work::Fallback { selection, .. } => {
                        fallback_request(hold_request_id, selection, 0)
                    }
                };
                match questions.priced(self, open, deadline).await? {
                    BudgetReply::Answer(verdict) => match *verdict {
                        Verdict::Allow { hold_id, .. } => {
                            if let Work::Step(held) = &work {
                                questions.validate_hold(held, hold_id.as_deref())?;
                            }
                            let Some(hold) = hold_id else {
                                // Recovering a saved placement is not a reservation for this step.
                                return Ok(if self.is_marked() {
                                    Authorization::HoldUnconfirmed
                                } else {
                                    Authorization::Ready
                                });
                            };
                            self.learn_hold(hold.clone());
                            hold
                        }
                        verdict => {
                            let Work::Step(held) = work else {
                                return Ok(Authorization::Refused);
                            };
                            if !Q::LINKED {
                                tracing::warn!(target: "budget", %run_id, "budget owner refused or carded a zero-estimate hold lookup");
                            }
                            if !Q::LINKED {
                                held.quote.request.request_id = hold_request_id.to_owned();
                            }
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
        let (reply, held) = match work {
            Work::Step(held) => {
                held.quote.request.hold_id = Some(hold_id);
                (
                    questions.step(self, run_id, held, deadline).await?,
                    Some(held),
                )
            }
            Work::Fallback {
                step,
                nth,
                selection,
                estimate,
            } => {
                let id = format!("{}:fallback-{nth}", priced_step_id(run_id, step));
                let request = fallback_request(&id, selection, estimate).with_hold_id(hold_id);
                (questions.priced(self, request, deadline).await?, None)
            }
        };
        Ok(self.extension_answer(reply, held))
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
    let request_id = if let Some(id) = opening_id {
        // The opener's answer does not resolve an already submitted extension.
        id.to_owned()
    } else {
        held.reply = ReplyState::Retained;
        held.quote.request.request_id.clone()
    };
    Authorization::Paused(Box::new(SpendLimitPause {
        detail,
        request_id,
        question: SpendLimitQuestion::BudgetOwner,
    }))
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
