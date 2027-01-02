use super::*;
use crate::spend_limit::LinkedReservation;
use broca_protocol::SessionScope;

impl FallbackSend<'_> {
    pub(super) async fn linked<W: Writer, P: Provider, T>(
        &self,
        writer: &mut W,
        seams: &Seams<'_, P, T>,
        admission: &Admission,
        opts: &CallOptions,
        scope: &SessionScope,
    ) -> Result<Result<bool, Withheld>, LoopError> {
        use spend_limit::linked::{
            before_question, check_error, needs_payer_retry, unconfirmed, wait,
        };
        use spend_limit::CheckError;
        fn withheld(error: CheckError) -> Result<Result<bool, Withheld>, LoopError> {
            match error {
                CheckError::Read(error) => Err(error),
                CheckError::Request(error) | CheckError::ExactEnded(error, _) => {
                    Ok(Err(Withheld::Payer(error)))
                }
                CheckError::PayerWaitInterrupted => Ok(Err(Withheld::Interrupted)),
                CheckError::Declined(_) => Ok(Err(Withheld::Payer(unconfirmed()))),
                CheckError::KeySearch(_, _) => {
                    unreachable!("linked fallback never searches for a key")
                }
            }
        }
        let budget = seams
            .account_continue
            .and_then(|moves| moves.spend_budget());
        let selection = run_selection(seams, admission);
        let (Some(budget), Some(selection)) = (budget, selection) else {
            return Ok(Err(Withheld::Payer(unconfirmed())));
        };
        if !spend_limit::usable_placement(writer, Some(budget)) {
            return Ok(Err(Withheld::Payer(unconfirmed())));
        }
        if let Some(check) = before_attempt(seams, admission, Some(selection), Some(self.model)) {
            if check.check().await.is_err() {
                return Ok(Ok(false));
            }
        }
        let source = budget.payer_source();
        let mut wait = wait(seams, budget);
        if let Err(error) = before_question(writer, scope, &source, &mut wait, false).await {
            return withheld(error);
        }
        if !budget.needs_check(selection) {
            return Ok(Ok(true));
        }
        let Some(render) = fallback_render(admission, self.model) else {
            return Ok(Err(Withheld::Payer(unconfirmed())));
        };
        let last = run_state(writer).last_step_usage;
        let output = last
            .and_then(|usage| usage.output_tokens)
            .unwrap_or_else(|| spend_limit::output_estimate(seams.provider, opts));
        let estimate = self.estimate(
            admission,
            render,
            budget,
            selection,
            (seams.now_ms)(),
            (output, last),
        );
        if estimate.is_none() && !crate::paid_extras::marked(selection) {
            return Ok(Ok(false));
        }
        // A refusal by the spending service preserves the model's answer. A payer refusal
        // instead ends the run, so no other fallback target can spend under the old identity.
        loop {
            if let Some(error) = spend_limit::linked::local_error(seams) {
                return Ok(Err(Withheld::Payer(Box::new(error))));
            }
            match LinkedReservation::new(budget, writer, scope, &source)
                .reserve_fallback(selection, &admission.run_id, self.step, self.nth, estimate)
                .await
            {
                Ok(allowed) => return Ok(Ok(allowed)),
                Err(error) if needs_payer_retry(&error) => {
                    if let Err(error) =
                        before_question(writer, scope, &source, &mut wait, true).await
                    {
                        return withheld(error);
                    }
                }
                Err(error) => return withheld(check_error(error)),
            }
        }
    }
}
