use super::*;

pub(super) fn declined_spending(
    error: &broca_core::RunError,
    refuse_at_limit: bool,
) -> Option<broca_protocol::SpendDeclined> {
    let broca_core::RunError::AccountSelectionRefused(refusal) = error else {
        return None;
    };
    if refusal.routing_code != broca_protocol::spend_budget::SPEND_LIMIT_REACHED {
        return None;
    }
    let detail = serde_json::from_value(refusal.routing_detail.as_deref()?.clone()).ok()?;
    broca_protocol::SpendDeclined::for_policy(&detail, refuse_at_limit)
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// Ends a queued send whose run never started, with that run's `error`. With `ended`, the send
    /// ends undelivered for that reason and its sender can send the words again; without, the
    /// refused run is its answer.
    pub(super) async fn end_unstarted(
        &mut self,
        submission: &broca_protocol::SubmissionId,
        run_id: &RunId,
        error: broca_protocol::ProviderError,
        detail: Option<serde_json::Value>,
        ended: Option<&broca_records::record::SendEndReason>,
    ) -> Result<(), String> {
        let failure = broca_records::record::QueuedAdmissionFailure {
            run_id: run_id.clone(),
            error,
        };
        tracing::info!(
            target: "session.send",
            session_ref = %self.key.session,
            submission_id = %submission.0,
            run_id = %run_id.0,
            refusal_code = failure.error.provider_code.as_deref().unwrap_or(""),
            class = ?failure.error.class,
            "queued send ended refused at its run's start"
        );
        let record = unstarted_record(submission, failure, detail, ended, (self.now_ms)())?;
        self.append_own(record).await
    }
}

pub(super) fn unstarted_record(
    submission: &broca_protocol::SubmissionId,
    failure: broca_records::record::QueuedAdmissionFailure,
    detail: Option<serde_json::Value>,
    ended: Option<&broca_records::record::SendEndReason>,
    now: u64,
) -> Result<Record, String> {
    // One record says both that the send was never delivered and which error its run ended
    // with, so a restart finds both or neither.
    let withdrawn = broca_records::record::SendEndReason::CatalogWithdrawn;
    let ended = ended.or_else(|| {
        let code = failure.error.provider_code.as_deref();
        (code == Some(cortexkit_role_llm_runner::errors::CATALOG_WITHDRAWN)).then_some(&withdrawn)
    });
    let mut failure = serde_json::to_value(failure).map_err(|error| error.to_string())?;
    if let Some(detail) = detail {
        failure["error"]["detail"] = detail;
    }
    Ok(Record::Retraction(Retraction {
        submission_id: submission.0.clone(),
        failure: Some(failure),
        ended: match ended {
            Some(reason) => Some(QueueEnd {
                reason: serde_json::to_value(reason).map_err(|error| error.to_string())?,
                at_ms: now,
            }),
            None => None,
        },
    }))
}
