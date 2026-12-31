use std::sync::atomic::{AtomicBool, Ordering};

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

/// The Tracker's outcome. Ready is a reservation, not permission to send to a provider.
#[derive(Debug)]
pub enum LinkedReservationResult {
    Ready,
    Paused(Box<SpendLimitPause>),
    Waiting(Box<SpendLimitPause>),
    Refused,
    Removed,
    Unavailable,
}

/// Refusals before handoff are separate from an absent or unanswered Tracker.
#[derive(Debug)]
pub enum LinkedReservationError {
    Writer(SessionError),
    Payer(PayerRefusal),
    Nonpayment(CheckedNonpayment),
    HoldRequestIdNotNoted,
    ForeignRecordedId,
    ConflictingRecordedId,
    LostUnpricedSupport,
    HoldMismatch,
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

/// A session-scoped reservation on the writer that owns the authorized scope. The budget belongs
/// to one run and must have been initialized from its recorded RunStart with `started_with`.
/// Only one operation may be outstanding. Neither the scope nor the writer may come from the
/// sending application's route. After a writer error, discard the writer and recover its state.
pub struct LinkedReservation<'a, W, O> {
    budget: &'a RunBudget,
    writer: &'a mut W,
    scope: &'a SessionScope,
    observations: &'a O,
    writer_failed: bool,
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
        }
    }

    pub fn retained_reprice_usage(&self, step: u64) -> Option<Usage> {
        self.budget
            .state
            .lock()
            .unwrap()
            .held_request
            .as_ref()
            .filter(|held| held.step == step)
            .and_then(|held| held.quote.reprice_usage)
    }

    /// Ask about a new step or repeat one identified by a budget-owner pause. After restarting,
    /// the caller must supply verified terms; the ID identifies the form, not the original price
    /// or credential. Absence of an ID does not prove that nothing was handed off before a crash.
    pub async fn check(
        &mut self,
        selection: &AuthSelection,
        step: (&str, u64),
        price: u64,
        unpriced: bool,
        reprice_usage: Option<Usage>,
        recorded_id: Option<&str>,
    ) -> LinkedResult<LinkedReservationResult> {
        let held = self.prepare(
            step,
            Quote {
                request: request(step.0, selection, price),
                reprice_usage,
                unpriced,
            },
            recorded_id,
        )?;
        self.reserve_step(step.0, held, false).await
    }

    /// Repeat a step named by the newest related budget-owner pause, or the pause being rechecked
    /// if no newer question about that step is recorded. Do not pass an ID from another pause kind.
    pub async fn recheck(
        &mut self,
        selection: &AuthSelection,
        step: (&str, u64),
        price: u64,
        unpriced: bool,
        reprice_usage: Option<Usage>,
        recorded_id: &str,
    ) -> LinkedResult<LinkedReservationResult> {
        let held = self.prepare(
            step,
            Quote {
                request: request(step.0, selection, price),
                reprice_usage,
                unpriced,
            },
            Some(recorded_id),
        )?;
        self.reserve_step(step.0, held, true).await
    }

    pub async fn reserve_fallback(
        &mut self,
        selection: &AuthSelection,
        run_id: &str,
        step: u64,
        nth: u32,
        price: u64,
    ) -> LinkedResult<LinkedReservationResult> {
        let budget = self.budget;
        let hold_request_id = Self::noted_id(budget)?;
        let answer = budget
            .authorize(
                run_id,
                hold_request_id,
                Work::Fallback {
                    step,
                    nth,
                    selection,
                    estimate: price,
                },
                self.questions(None, false),
            )
            .await?;
        Ok(report(answer, false))
    }

    fn noted_id(budget: &RunBudget) -> LinkedResult<&str> {
        match budget.placement.get() {
            Some(HoldPlacement::Legacy(id) | HoldPlacement::Marked(id)) => Ok(id),
            Some(HoldPlacement::Unusable) | None => {
                Err(LinkedReservationError::HoldRequestIdNotNoted)
            }
        }
    }

    fn prepare(
        &self,
        (run_id, step): (&str, u64),
        mut supplied: Quote,
        recorded_id: Option<&str>,
    ) -> LinkedResult<HeldRequest> {
        let opener = Self::noted_id(self.budget)?;
        let recorded_step = match recorded_id.filter(|id| *id != opener) {
            Some(id) => Some((
                id,
                step_form(run_id, step, id).ok_or(LinkedReservationError::ForeignRecordedId)?,
            )),
            None => None,
        };
        let stored = self
            .budget
            .state
            .lock()
            .unwrap()
            .held_request
            .as_ref()
            .filter(|held| held.step == step)
            .cloned();
        if let Some(mut held) = stored {
            let quote = &mut held.quote;
            if let Some((id, unpriced)) = recorded_step {
                if quote.request.request_id == opener {
                    quote.request.request_id = id.to_owned();
                    quote.unpriced = unpriced;
                } else if quote.request.request_id != id {
                    return Err(LinkedReservationError::ConflictingRecordedId);
                }
            }
            if held.reply == ReplyState::Retained
                && supplied.reprice_usage.is_some()
                && (quote.reprice_usage.is_none() || quote.reprice_usage == supplied.reprice_usage)
            {
                quote.request.est_cost_nanos = supplied.request.est_cost_nanos;
                quote.reprice_usage = supplied.reprice_usage;
            }
            Ok(held)
        } else {
            let (id, unpriced) = recorded_step.unwrap_or((opener, supplied.unpriced));
            supplied.request.request_id = id.to_owned();
            supplied.unpriced = unpriced;
            Ok(HeldRequest {
                step,
                quote: supplied,
                reply: ReplyState::Retained,
            })
        }
    }

    async fn reserve_step(
        &mut self,
        run_id: &str,
        held: HeldRequest,
        paused: bool,
    ) -> LinkedResult<LinkedReservationResult> {
        let step = held.step;
        let budget = self.budget;
        let hold_request_id = Self::noted_id(budget)?;
        let lookup = HoldLookup {
            scope: Some(self.scope.clone()),
            request: RunBudget::opening_request(hold_request_id, &held.quote.request),
        };
        let answer = budget
            .authorize_step(
                run_id,
                hold_request_id,
                held,
                self.questions(Some(lookup), paused),
            )
            .await?;
        if matches!(answer, Authorization::Ready) {
            self.budget.checked(step);
        }
        Ok(report(answer, paused))
    }

    fn questions(&mut self, lookup: Option<HoldLookup>, paused: bool) -> LinkedQuestions<'_, W, O> {
        LinkedQuestions {
            writer: self.writer,
            scope: self.scope,
            observations: self.observations,
            writer_failed: &mut self.writer_failed,
            checked_writer: false,
            paused,
            handoff: RecordHandoff {
                lookup,
                first: AtomicBool::new(true),
            },
        }
    }
}

fn report(answer: Authorization, paused: bool) -> LinkedReservationResult {
    match answer {
        Authorization::Ready => LinkedReservationResult::Ready,
        Authorization::Paused(pause) if paused => LinkedReservationResult::Waiting(pause),
        Authorization::Paused(pause) => LinkedReservationResult::Paused(pause),
        Authorization::Refused => LinkedReservationResult::Refused,
        Authorization::Removed => LinkedReservationResult::Removed,
        Authorization::Unavailable | Authorization::HoldUnconfirmed => {
            LinkedReservationResult::Unavailable
        }
    }
}

struct RecordHandoff {
    lookup: Option<HoldLookup>,
    first: AtomicBool,
}

impl RecordHandoff {
    fn record(&self, budget: &RunBudget, extension: Option<(&HeldRequest, &str, bool)>) {
        let Some(lookup) = &self.lookup else { return };
        let mut state = budget.state.lock().unwrap();
        if self.first.swap(false, Ordering::Relaxed) {
            state.last_checked = Some(lookup.clone());
        }
        if let Some((held, id, unpriced)) = extension {
            let mut entry = held.clone();
            entry.reply = ReplyState::AwaitingAnswer;
            entry.quote.request.request_id = id.to_owned();
            entry.quote.unpriced = unpriced;
            state.held_request = Some(entry);
        }
    }
}

struct LinkedQuestions<'a, W, O> {
    writer: &'a mut W,
    scope: &'a SessionScope,
    observations: &'a O,
    writer_failed: &'a mut bool,
    checked_writer: bool,
    paused: bool,
    handoff: RecordHandoff,
}

impl<W: Writer, O: PayerObservationSource> LinkedQuestions<'_, W, O> {
    async fn permit(&mut self, budget: &RunBudget, deadline: Instant) -> LinkedResult<PayerPermit> {
        if *self.writer_failed {
            return Err(LinkedReservationError::Writer(SessionError::OwnerGone));
        }
        if !self.checked_writer {
            let snapshot = self.writer.writer_snapshot().await.map_err(|error| {
                *self.writer_failed = true;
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
                *self.writer_failed = true;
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

    fn question<'a>(&self, record: Handoff<'a>) -> CheckedQuestion<'a> {
        if self.paused {
            CheckedQuestion::LinkedPaused(record)
        } else {
            CheckedQuestion::LinkedDispatch(record)
        }
    }
}

impl<W: Writer, O: PayerObservationSource> Questions for LinkedQuestions<'_, W, O> {
    type Error = LinkedReservationError;
    const LINKED: bool = true;

    async fn priced(
        &mut self,
        budget: &RunBudget,
        request: VerdictRequest,
        deadline: Instant,
    ) -> LinkedResult<BudgetReply> {
        require_id_length(&request.request_id)?;
        let permit = self.permit(budget, deadline).await?;
        let recorder = &self.handoff;
        let record = |_: &str, _: bool| recorder.record(budget, None);
        Ok(budget
            .checked_verdict(
                permit,
                self.writer.payer_confirmation(),
                request,
                self.question(&record),
                deadline,
            )
            .await?)
    }

    async fn step(
        &mut self,
        budget: &RunBudget,
        run_id: &str,
        held: &mut HeldRequest,
        deadline: Instant,
    ) -> LinkedResult<BudgetReply> {
        let quote = &held.quote;
        let id = if quote.unpriced {
            full_unpriced_step_id(run_id, held.step)
        } else {
            priced_step_id(run_id, held.step)
        };
        require_id_length(&id)?;
        let permit = self.permit(budget, deadline).await?;
        let mut step = CheckedStep {
            run_id,
            step: held.step,
            request: quote.request.clone(),
            unpriced: quote.unpriced,
        };
        let allow_priced =
            Some(quote.request.request_id.as_str()) == budget.hold_request_id(run_id);
        let recorder = &self.handoff;
        let record = |id: &str, unpriced| recorder.record(budget, Some((held, id, unpriced)));
        let reply = budget
            .checked_step_with(
                permit,
                self.writer.payer_confirmation(),
                &mut step,
                self.question(&record),
                deadline,
                allow_priced,
            )
            .await?
            .ok_or(LinkedReservationError::LostUnpricedSupport)?;
        held.quote.request = step.request;
        held.quote.unpriced = step.unpriced;
        Ok(reply)
    }

    fn validate_hold(&self, held: &HeldRequest, hold: Option<&str>) -> LinkedResult<()> {
        if held.reply == ReplyState::AwaitingAnswer && held.quote.request.hold_id.as_deref() != hold
        {
            return Err(LinkedReservationError::HoldMismatch);
        }
        Ok(())
    }
}
