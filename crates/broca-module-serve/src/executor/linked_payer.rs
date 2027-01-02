//! Reconfirm the session's own payer before admitting or resuming paid work.

use broca_core::payer_observation::PayerFailure;
use broca_core::{run::RunControl, RunError, RunRequest};
use broca_module::executor::{StoreRunError, StoreRunMode};
use broca_protocol::{PauseReason, RunFinishReason, SessionScope};
use broca_session_loop::parts::Parts;
use broca_session_loop::payer_wait::{Outcome, Wait};
use broca_session_loop::shared::ActorWriter;
use broca_session_loop::spend_limit::{BudgetOwner, BudgetPayerSource, CheckWait};
use broca_session_loop::Writer;
use serde::Deserialize;

use super::{epoch_millis, LiveLoopExecutor};

impl LiveLoopExecutor {
    pub(super) async fn check_payer_before_admission(
        &self,
        req: &RunRequest,
        control: &RunControl,
        writer: &mut ActorWriter,
        parts: &dyn Parts,
        mode: StoreRunMode,
    ) -> Result<Option<broca_session_loop::Finished>, StoreRunError> {
        if !broca_module::billing_owner::bills_linked_chats() {
            return Ok(None);
        }
        let owner = &writer.operations().owner;
        let Some(binding) = owner.billing_binding() else {
            return Ok(None);
        };
        let refusal = if binding.changed() {
            PayerFailure::Changed
        } else if !binding.billed_to_parent() {
            return Ok(None);
        } else {
            let scope = owner
                .scope
                .as_ref()
                .map(SessionScope::deserialize)
                .transpose()
                .map_err(|error| StoreRunError::Admission(RunError::Log(error.to_string())))?;
            match self
                .verify_start_payer(scope.as_ref().or(req.scope.as_ref()), control, writer, mode)
                .await?
            {
                Outcome::Matched(_) => {
                    return self.end_expired_check(req, control, writer, parts).await;
                }
                Outcome::Refused(refused) => refused,
                Outcome::Interrupted => {
                    return self
                        .end_payer_wait(req, control, writer, parts, mode, None)
                        .await;
                }
            }
        };
        self.end_payer_wait(req, control, writer, parts, mode, Some(refusal))
            .await
    }

    async fn end_expired_check(
        &self,
        req: &RunRequest,
        control: &RunControl,
        writer: &mut ActorWriter,
        parts: &dyn Parts,
    ) -> Result<Option<broca_session_loop::Finished>, StoreRunError> {
        let now = now_ms(control);
        // The payer decides first even at a Tracker deadline. Once it is confirmed, do not
        // require admission to find a usable sign-in just to end the expired spending pause.
        if !writer.operations().run.as_ref().is_some_and(|run| {
            run.run_id == req.run_id.0
                && run.paused == Some(PauseReason::SpendCheck)
                && run.step_spend_question().is_some_and(|question| {
                    CheckWait::from_run(run, question.started_at_ms()).expired(now)
                })
        }) {
            return Ok(None);
        }
        let facts = broca_session_loop::run::open_run_facts(writer, parts)
            .await
            .ok();
        broca_session_loop::run::end_run_with_error(
            writer,
            facts,
            &req.run_id.0,
            RunFinishReason::Error,
            &CheckWait::unavailable(),
            now,
            control.provider_held_lifecycle.as_deref(),
        )
        .await
        .map(Some)
        .map_err(StoreRunError::Loop)
    }

    async fn verify_start_payer(
        &self,
        scope: Option<&SessionScope>,
        control: &RunControl,
        writer: &mut ActorWriter,
        mode: StoreRunMode,
    ) -> Result<Outcome, StoreRunError> {
        let Some(scope) = scope else {
            return Ok(Outcome::Refused(PayerFailure::Pending));
        };
        let source = self
            .spend_budget
            .clone()
            .map(|client| BudgetPayerSource(client as std::sync::Arc<dyn BudgetOwner>));
        Wait::new(
            control.clock.as_ref(),
            [
                control.cancel.as_ref(),
                control.stop_requested.as_ref(),
                control.accepting_drain.as_ref(),
            ],
        )
        .check(
            writer,
            scope,
            source.as_ref(),
            (mode != StoreRunMode::Fresh, false),
        )
        .await
        .map_err(|error| StoreRunError::Loop(error.into()))
    }

    async fn end_payer_wait(
        &self,
        req: &RunRequest,
        control: &RunControl,
        writer: &mut ActorWriter,
        parts: &dyn Parts,
        mode: StoreRunMode,
        refusal: Option<PayerFailure>,
    ) -> Result<Option<broca_session_loop::Finished>, StoreRunError> {
        if mode == StoreRunMode::Fresh {
            let error = refusal.map_or_else(
                || RunError::Transient("run admission stopped during the payer check".into()),
                RunError::BillingOwner,
            );
            return Err(StoreRunError::Admission(error));
        }
        let reason = match refusal {
            Some(_) => RunFinishReason::Error,
            None if control
                .cancel
                .as_ref()
                .is_some_and(|cancel| cancel.is_cancelled()) =>
            {
                RunFinishReason::Cancelled
            }
            None => RunFinishReason::Interrupted,
        };
        if reason == RunFinishReason::Interrupted {
            return pause_payer_wait(writer, &req.run_id.0, now_ms(control))
                .await
                .map(Some);
        }
        let facts = broca_session_loop::run::open_run_facts(writer, parts)
            .await
            .ok();
        let error = refusal.map(|refusal| {
            serde_json::to_value(refusal.provider_error())
                .expect("payer error serializes")
                .into()
        });
        broca_session_loop::run::end_refused_terminal(
            writer,
            facts,
            &req.run_id.0,
            broca_session_loop::run::RefusedTerminal {
                reason,
                error,
                interrupt_reason: None,
                retained_pause: None,
                record_resume: false,
            },
            now_ms(control),
            control.provider_held_lifecycle.as_deref(),
        )
        .await
        .map(Some)
        .map_err(StoreRunError::Loop)
    }
}

fn now_ms(control: &RunControl) -> u64 {
    control
        .clock
        .as_ref()
        .map_or_else(|| epoch_millis().max(0) as u64, |clock| clock.now_ms())
}

async fn pause_payer_wait(
    writer: &mut ActorWriter,
    run: &str,
    now: u64,
) -> Result<broca_session_loop::Finished, StoreRunError> {
    use broca_protocol::PauseReason;
    use broca_session_store::record::{Pause, Record};
    let active = writer
        .operations()
        .run
        .as_ref()
        .filter(|active| active.run_id == run)
        .ok_or(StoreRunError::Loop(
            broca_session_loop::LoopError::Unsupported("no run to pause during a payer wait"),
        ))?;
    let finished = broca_session_loop::Finished {
        reason: RunFinishReason::Interrupted,
        usage: Some(active.usage),
        retries_used: active.retries_used,
        paused: Some(active.paused.unwrap_or(PauseReason::Restart)),
        sign_in: None,
    };
    if active.paused.is_none() {
        writer
            .append(
                &[Record::Pause(Pause {
                    run_id: run.into(),
                    reason: PauseReason::Restart,
                    ts_ms: Some(now),
                    error: None,
                    account_limit: None,
                    spend_limit: None,
                    unsettled: None,
                    routing_admission: None,
                })],
                true,
            )
            .await
            .map_err(|error| StoreRunError::Loop(error.into()))?;
    }
    Ok(finished)
}
