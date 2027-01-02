use super::{ResultOfCheck, RunBudget, SessionScope, Writer};

#[cfg(test)]
mod tests;
use crate::payer_confirmation::PayerPermit;
use crate::payer_wait::{Outcome, Wait};
use crate::run::{spend_limit, LoopError, Seams};
use crate::spend_limit::{BudgetPayerSource, ExactPayer};
use broca_core::payer_observation::PayerFailure;

pub(in crate::run) struct Gate<'a> {
    budget: &'a RunBudget,
    scope: &'a SessionScope,
    source: BudgetPayerSource,
    wait: Wait<'a>,
    next: Option<Box<PayerPermit>>,
    checked_address: bool,
    now: &'a (dyn Fn() -> u64 + Sync),
}

impl<'a> Gate<'a> {
    pub(in crate::run) fn new<P, T>(
        scope: &'a SessionScope,
        seams: &'a Seams<'_, P, T>,
        budget: &'a RunBudget,
    ) -> Self {
        Self {
            budget,
            scope,
            source: budget.payer_source(),
            wait: spend_limit::linked::wait(seams, budget),
            next: None,
            checked_address: false,
            now: seams.now_ms,
        }
    }

    pub(super) async fn admit<W: Writer>(
        &mut self,
        writer: &mut W,
    ) -> Result<Option<ResultOfCheck>, LoopError> {
        if !self.checked_address {
            let snapshot = writer.writer_snapshot().await?;
            if self.budget.check_address(&snapshot.triple).is_err() {
                return Ok(Some(refused(PayerFailure::Changed)));
            }
            self.checked_address = true;
        }
        let answer = self
            .wait
            .check(writer, self.scope, Some(&self.source), (true, false))
            .await?;
        Ok(match answer {
            Outcome::Matched(permit) => {
                self.next = Some(permit);
                None
            }
            Outcome::Refused(failure) => Some(refused(failure)),
            Outcome::Interrupted => Some(ResultOfCheck::PayerWaitInterrupted),
        })
    }

    pub(super) fn payer(&self) -> &PayerPermit {
        self.next.as_deref().expect("the payer was checked")
    }

    pub(super) fn now(&self) -> u64 {
        (self.now)()
    }

    pub(super) fn has_permit(&self) -> bool {
        self.next.is_some()
    }

    pub(super) fn take<'w, W: Writer>(&mut self, writer: &'w W) -> Option<ExactPayer<'w>> {
        Some(ExactPayer {
            permit: self.next.take()?,
            confirmation: writer.payer_confirmation()?,
        })
    }
}

pub(super) fn refused(failure: PayerFailure) -> ResultOfCheck {
    ResultOfCheck::PayerRefused(Box::new(failure.provider_error()))
}
