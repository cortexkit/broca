use broca_core::payer_observation::PayerObservation;
use broca_session_store::session::SessionError;

use crate::session_payer::{decide_payer, PayerDecision};
use crate::Writer;

use super::authorization::Questions;
use super::*;

/// Supplies fresh evidence for one spending question on the session's authorized scope.
pub trait PayerObservationSource {
    fn observe(
        &self,
        scope: &SessionScope,
        deadline: Instant,
    ) -> impl Future<Output = PayerObservation> + Send;
}

/// Refusals before handoff are separate from an absent or unanswered Tracker.
#[derive(Debug)]
pub enum LinkedReservationError {
    Writer(SessionError),
    Payer(PayerRefusal),
    Nonpayment(CheckedNonpayment),
    HoldRequestIdNotNoted,
}

impl From<CheckedNonpayment> for LinkedReservationError {
    fn from(error: CheckedNonpayment) -> Self {
        Self::Nonpayment(error)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PayerRefusal {
    Ordinary,
    Changed,
    ParentPending,
    ParentEnded,
    ScopeEnded,
    ScopeMismatch,
    Uncertain,
    Unverified,
    Expired,
}

type LinkedResult<T> = Result<T, LinkedReservationError>;

impl RunBudget {
    /// Return the known hold only to the issuer. The detached wait owns no writer and loses
    /// its evidence on another process crash; in that case the hold lapses at its issuer.
    pub fn release_linked_hold(
        &self,
        run_id: &str,
        closed: Arc<CancellationToken>,
        [drain, sealed]: [Option<CancellationToken>; 2],
    ) {
        let (hold, issuer, expires_at_ms, ended, dispatch) = {
            let mut state = self.state.lock().unwrap();
            let (Some(hold), Some(issuer)) = (state.hold_id.take(), state.hold_issuer.take())
            else {
                return;
            };
            (
                hold,
                issuer,
                state.hold_expires_at_ms.take(),
                state.ended,
                state.dispatch,
            )
        };
        let remaining = expires_at_ms
            .zip(broca_core::clock::epoch_millis())
            .map_or(Duration::from_secs(30 * 60), |(expires, now)| {
                Duration::from_millis(expires.saturating_sub(now))
            });
        if remaining.is_zero() {
            return;
        }
        let owner = self.owner.clone();
        let run_id = run_id.to_owned();
        tokio::spawn(async move {
            let retry = async {
                let mut delay = Duration::from_secs(1);
                let release = HoldRelease {
                    run_id: &run_id,
                    hold_id: &hold,
                    issuer: Some(&issuer),
                    mode: ReleaseMode::LinkedRun { ended },
                    dispatch,
                };
                while !owner.release(release).await {
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(Duration::from_secs(15));
                }
            };
            async fn stop(signal: Option<CancellationToken>) {
                match signal {
                    Some(signal) => signal.cancelled().await,
                    None => std::future::pending().await,
                }
            }
            tokio::select! {
                biased;
                () = closed.cancelled() => {}
                () = stop(drain) => {}
                () = stop(sealed) => {}
                _ = tokio::time::timeout(remaining, retry) => {}
            }
        });
    }
}

/// A refusal fallback is optional. Its spending question is not kept in session history.
pub struct LinkedReservation<'a, W, O> {
    budget: &'a RunBudget,
    writer: &'a mut W,
    scope: &'a SessionScope,
    observations: &'a O,
    writer_failed: bool,
    checked_writer: bool,
}

impl<'a, W: Writer, O: PayerObservationSource> LinkedReservation<'a, W, O> {
    pub fn new(
        budget: &'a RunBudget,
        writer: &'a mut W,
        scope: &'a SessionScope,
        observations: &'a O,
    ) -> Self {
        Self {
            budget,
            writer,
            scope,
            observations,
            writer_failed: false,
            checked_writer: false,
        }
    }

    pub async fn reserve_fallback(
        &mut self,
        selection: &AuthSelection,
        run_id: &str,
        step: u64,
        nth: u32,
        price: impl Into<Option<u64>>,
    ) -> LinkedResult<bool> {
        self.checked_writer = false;
        let budget = self.budget;
        let hold_request_id = match budget.placement.get() {
            Some(HoldPlacement::Legacy(id) | HoldPlacement::Marked(id)) => id,
            Some(HoldPlacement::Unusable) | None => {
                return Err(LinkedReservationError::HoldRequestIdNotNoted);
            }
        };
        let answer = budget
            .authorize_fallback(
                run_id,
                hold_request_id,
                Fallback {
                    step,
                    nth,
                    selection,
                    estimate: price.into(),
                },
                &mut *self,
            )
            .await?;
        Ok(matches!(
            answer,
            Authorization::Ready | Authorization::Removed
        ))
    }

    async fn permit(&mut self, budget: &RunBudget, deadline: Instant) -> LinkedResult<PayerPermit> {
        if self.writer_failed {
            return Err(LinkedReservationError::Writer(SessionError::OwnerGone));
        }
        if !self.checked_writer {
            let snapshot = self.writer.writer_snapshot().await.map_err(|error| {
                self.writer_failed = true;
                LinkedReservationError::Writer(error)
            })?;
            budget.check_address(&snapshot.triple)?;
            self.checked_writer = true;
        }
        if Instant::now() >= deadline {
            return Err(LinkedReservationError::Payer(PayerRefusal::Expired));
        }
        let observation = self.observations.observe(self.scope, deadline).await;
        let decision = decide_payer(self.writer, self.scope, Some(observation))
            .await
            .map_err(|error| {
                self.writer_failed = true;
                LinkedReservationError::Writer(error)
            })?;
        let refusal = match decision {
            PayerDecision::Linked(permit) if Instant::now() < deadline => return Ok(permit),
            PayerDecision::Ordinary => PayerRefusal::Ordinary,
            PayerDecision::Changed => PayerRefusal::Changed,
            PayerDecision::ParentPending => PayerRefusal::ParentPending,
            PayerDecision::ParentEnded => PayerRefusal::ParentEnded,
            PayerDecision::ScopeEnded => PayerRefusal::ScopeEnded,
            PayerDecision::ScopeMismatch => PayerRefusal::ScopeMismatch,
            PayerDecision::Uncertain => PayerRefusal::Uncertain,
            PayerDecision::Unverified => PayerRefusal::Unverified,
            PayerDecision::Expired | PayerDecision::Linked(_) => PayerRefusal::Expired,
        };
        Err(LinkedReservationError::Payer(refusal))
    }
}

impl<W: Writer, O: PayerObservationSource> Questions for &mut LinkedReservation<'_, W, O> {
    type Error = LinkedReservationError;

    async fn priced(
        &mut self,
        budget: &RunBudget,
        request: VerdictRequest,
        deadline: Instant,
    ) -> LinkedResult<BudgetReply> {
        require_id_length(&request.request_id)?;
        let permit = self.permit(budget, deadline).await?;
        let issuer = OnceLock::new();
        let note_issuer = |module: &str| {
            let _ = issuer.set(module.to_owned());
        };
        let reply = budget
            .checked_verdict(
                permit,
                self.writer.payer_confirmation(),
                request,
                CheckedQuestion::LinkedFallback(&note_issuer),
                deadline,
            )
            .await?;
        if budget.writes_spend_checks() {
            if let (Some(issuer), BudgetReply::Answer(answer)) = (issuer.get(), &reply) {
                if let Verdict::Allow {
                    hold_id: Some(hold),
                    hold_expires_at_ms,
                } = answer.as_ref()
                {
                    budget.exact_hold_answer(issuer, Some(hold.clone()), *hold_expires_at_ms);
                }
            }
        }
        Ok(reply)
    }

    async fn unpriced(
        &mut self,
        budget: &RunBudget,
        request: UnpricedVerdictRequest,
        deadline: Instant,
    ) -> LinkedResult<BudgetReply> {
        require_id_length(&request.request_id)?;
        let permit = self.permit(budget, deadline).await?;
        budget.check_target(&permit)?;
        let confirmation = self
            .writer
            .payer_confirmation()
            .ok_or(CheckedNonpayment::NoConfirmation)?;
        let issuer = OnceLock::new();
        let note_issuer = |module: &str| {
            let _ = issuer.set(module.to_owned());
        };
        match budget
            .owner
            .checked_unpriced_verdict(
                permit,
                confirmation,
                request,
                CheckedQuestion::LinkedFallback(&note_issuer),
                deadline,
            )
            .await?
        {
            CheckedUnpricedReply::NeedsPriced(_) => Ok(BudgetReply::Unavailable),
            CheckedUnpricedReply::Reply(reply) => {
                if budget.writes_spend_checks() {
                    if let (Some(issuer), BudgetReply::Answer(answer)) = (issuer.get(), &reply) {
                        if let Verdict::Allow {
                            hold_id: Some(hold),
                            hold_expires_at_ms,
                        } = answer.as_ref()
                        {
                            budget.exact_hold_answer(
                                issuer,
                                Some(hold.clone()),
                                *hold_expires_at_ms,
                            );
                        }
                    }
                }
                Ok(reply)
            }
        }
    }
}
