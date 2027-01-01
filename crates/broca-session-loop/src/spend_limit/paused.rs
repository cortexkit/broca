use super::*;

#[derive(Clone, Copy)]
pub(super) struct Paused<'a> {
    pub run_id: &'a str,
    pub cancel: &'a CancellationToken,
    pub confirm_removal: bool,
}

impl Paused<'_> {
    /// Outer `None` means the run stopped waiting. Inner `None` allows a priced fallback
    /// because the owner did not take the unpriced question.
    pub(super) async fn ask(
        self,
        budget: &RunBudget,
        scope: Option<&SessionScope>,
        request: RecheckRequest,
        deadline: Instant,
    ) -> Option<Option<BudgetReply>> {
        if self.cancel.is_cancelled() {
            return None;
        }
        if Instant::now() >= deadline {
            budget.owner.verdict_timed_out();
            return None;
        }
        let owner = budget.owner.clone();
        let session = budget.session.clone();
        let scope = scope.cloned();
        let known_hold = budget.state.lock().unwrap().hold_id.clone();
        let prior = known_hold.clone();
        let dispatch = budget.model_dispatch();
        let cancel = self.cancel.clone();
        let mut ask = Box::pin(async move {
            // Only the owner knows whether the question was sent. The socket client
            // cancels discovery or a pending open, but keeps an enqueued reply alive.
            let guard = RecheckGuard {
                cancel: &cancel,
                known_hold: prior.as_deref(),
                confirm_removal: self.confirm_removal,
                dispatch,
            };
            let verdict = owner.recheck_verdict(&session, scope.as_ref(), request, guard, deadline);
            match tokio::time::timeout_at(deadline, verdict).await {
                Ok(reply) => Some(reply),
                Err(_) => {
                    owner.verdict_timed_out();
                    None
                }
            }
        });
        let mut polled = false;
        tokio::select! {
            biased;
            () = self.cancel.cancelled() => {},
            reply = std::future::poll_fn(|cx| {
                polled = true;
                ask.as_mut().poll(cx)
            }) => return reply,
        }
        // Never start a verdict as part of cleanup. Only the wait that already entered the
        // owner moves to the detached task, still using its original deadline.
        if polled {
            let owner = budget.owner.clone();
            let session = budget.session.clone();
            let run_id = self.run_id.to_owned();
            tokio::spawn(async move {
                if let Some(Some(BudgetReply::Answer(verdict))) = ask.await {
                    if let Verdict::Allow {
                        hold_id: Some(hold),
                        ..
                    } = *verdict
                    {
                        // The actor returns the hold it already knew about, even if an
                        // extension repeats that hold in its answer after the run ends.
                        if known_hold.as_ref() != Some(&hold) {
                            Reservation::new(owner, session, run_id, Some(hold))
                                .for_run(false, dispatch)
                                .release()
                                .await;
                        }
                    }
                }
            });
        }
        None
    }
}

#[cfg(test)]
mod tests;
