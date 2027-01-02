use super::*;
use broca_session_store::{
    fold::operations::Run,
    record::{ModelReturnWait, Record},
};

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    pub(super) async fn current_model_return(
        &self,
        run: &Run,
    ) -> Result<Option<TimedPause>, PartReadError> {
        let damaged = || {
            PartReadError::Damaged(
                "account-limit pause has no matching return admission evidence".into(),
            )
        };
        let (pause_seq, pause) = self
            .session
            .newest_pause(&run.run_id)
            .await
            .map_err(|error| PartReadError::session(&error))?
            .ok_or_else(damaged)?;
        let error = pause
            .error
            .as_ref()
            .map(broca_protocol::json::Json::parse)
            .unwrap_or_default();
        if pause.reason == PauseReason::AuthRequired
            && error["provider_code"] != "model_return_wait"
        {
            return Ok(None);
        }
        let wait = ModelReturnWait::from_pause(&pause, &error).ok_or_else(damaged)?;
        let failed = run.pending_model_readmission().ok_or_else(damaged)?;
        let start = run.start.as_ref().ok_or_else(damaged)?;
        let question = failed
            .validated_question(true)
            .ok()
            .flatten()
            .ok_or_else(damaged)?;
        if question.admission.params.admission_id != wait.admission_id
            || question.model != start.model.model_id
            || run
                .model_placement()
                .and_then(|placement| placement.admission_id())
                != Some(wait.admission_id)
        {
            return Err(damaged());
        }
        let tail = self
            .session
            .ledger_tail_until(
                |record| matches!(record, Record::ModelChange(change) if change.as_ref() == failed),
            )
            .await
            .map_err(|error| PartReadError::session(&error))?;
        let mut found = false;
        for (seq, record) in &tail {
            match record {
                Record::ModelChange(change) if change.as_ref() == failed && *seq < pause_seq => {
                    found = true;
                    break;
                }
                Record::Attempt(attempt) if attempt.run_id == run.run_id => return Err(damaged()),
                Record::StepStart(step) if step.run_id == run.run_id => return Err(damaged()),
                _ => {}
            }
        }
        if !found {
            return Err(damaged());
        }
        Ok(Some(TimedPause {
            run_id: RunId(run.run_id.clone()),
            pause_seq,
            resume_not_before_ms: wait.wake_ms,
            // A timer for a return uses the complete saved routing question,
            // not the sign-in continuation for the former account.
            sign_in: false,
        }))
    }
}
