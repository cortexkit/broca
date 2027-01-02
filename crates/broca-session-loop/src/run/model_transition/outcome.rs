use super::*;

/// A lost or ambiguous response is sticky. A later safe refusal cannot
/// excuse retries that may already have reached the new model.
#[derive(Default)]
pub(in crate::run) struct RefusalEvidence {
    uncertain: bool,
    saw_attempt: bool,
}

impl RefusalEvidence {
    pub(in crate::run) fn ruled_out(&self) -> bool {
        self.uncertain
    }

    pub(in crate::run) fn attempted(&mut self, attempt: &ModelAttempt) {
        self.saw_attempt = true;
        let refused = attempt.outcome == broca_protocol::AttemptOutcome::HttpError
            && attempt
                .http_status
                .is_some_and(|status| (400..600).contains(&status));
        let unsent = attempt.sent_at_ms.is_none()
            && attempt.http_status.is_none()
            && attempt.outcome == broca_protocol::AttemptOutcome::ConnectFailed;
        self.uncertain |= !(refused || unsent)
            || attempt.content_progress.first_content_at_ms.is_some()
            || attempt
                .tier_observation
                .as_ref()
                .is_some_and(|tier| tier.provider_paid_credits == Some(true))
            || attempt.stopped_usage.is_some();
    }

    pub(in crate::run) fn usage(&mut self, usage: Usage) {
        self.uncertain |= usage != Usage::default();
    }

    fn permits_return<P: Provider, T>(
        &self,
        outcome: &Result<Step, StepFailure>,
        seams: &Seams<'_, P, T>,
        admission: &Admission,
        step: u64,
    ) -> bool {
        let Err(StepFailure::Error(error, _, limited)) = outcome else {
            return false;
        };
        if self.uncertain {
            return false;
        }
        let quota = self.saw_attempt
            && error.is_account_limit_exhausted()
            && limited.as_deref().is_some_and(|limited| {
                limited
                    .attempt
                    .account_observation
                    .limit
                    .as_ref()
                    .and_then(|limit| {
                        crate::account_move::QuotaWall::new(limited, limit, error.retry_after_secs)
                    })
                    .is_some()
            });
        let sign_in = (self.saw_attempt || error.status.is_none())
            && crate::account_move::signed_out_selection(seams, admission, error, step).is_some();
        quota || sign_in
    }
}

#[allow(clippy::too_many_arguments)]
pub(in crate::run) async fn finish_trial<W: Writer, P: Provider, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    active: Option<&Active<P>>,
    step: u64,
    plan: Option<crate::writer::RidingRefresh>,
    refusal: Option<(&RefusalEvidence, &Result<Step, StepFailure>)>,
) -> Result<(), LoopError> {
    if let (Some(active), Some((evidence, outcome))) = (active, refusal) {
        if evidence.permits_return(outcome, seams, admission, step)
            && !seams.cancel.is_cancelled()
            && return_to_model(writer, seams, admission, active, outcome).await?
        {
            return Err(LoopError::ReadmitModel);
        }
    }
    let Some(seq) = complete(writer, &admission.run_id, step, (seams.now_ms)(), plan).await? else {
        return Ok(());
    };
    if let Some(active) = active {
        if let Some(budget) = active.budget() {
            writer.adopt_model_budget(budget).await?;
        }
        retire_previous(seams, active, seq, false).await;
    }
    Ok(())
}

async fn return_to_model<W: Writer, P: Provider, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    active: &Active<P>,
    outcome: &Result<Step, StepFailure>,
) -> Result<bool, LoopError> {
    let Some(service) = seams
        .account_continue
        .and_then(|accounts| accounts.model_changes())
    else {
        return Ok(false);
    };
    let quote = model_change::Quote {
        conversation: writer.conversation(),
        operations: writer.operations(),
        compaction: seams.compaction_session.clone(),
    };
    let Ok(question) = service
        .return_question(&active.previous_admission, quote)
        .await
    else {
        return Ok(false);
    };
    let Err(StepFailure::Error(error, _, _)) = outcome else {
        return Ok(false);
    };
    let code = if error.is_account_limit_exhausted() {
        "account_limit_exhausted"
    } else {
        "needs_reauth"
    };
    let failure = ModelChange {
        phase: ModelChangePhase::Failed,
        at_ms: (seams.now_ms)(),
        question: Some(Box::new(question)),
        causes: vec![json!({"module":"broca", "group":"account", "code":code, "values":{}})],
        ..active.asked.clone()
    };
    let seq = writer
        .append(&[Record::ModelChange(Box::new(failure))], true)
        .await?;
    if let Some(selection) = admission.auth_selection.as_ref() {
        if let Some(reports) = &seams.account_reports {
            reports.finish_admission(seq, selection);
        }
    }
    if let Some(budget) = active.budget() {
        budget.release_abandoned_hold(&admission.run_id);
    }
    retire_previous(seams, active, seq, true).await;
    Ok(true)
}

async fn retire_previous<P: Provider, T>(
    seams: &Seams<'_, P, T>,
    active: &Active<P>,
    seq: u64,
    ended_by_later_admission: bool,
) {
    if let Some(budget) = &active.previous_budget {
        budget.release_abandoned_hold(&active.asked.run_id);
    } else if let Some(budget) = active
        .previous
        .as_ref()
        .and_then(|previous| previous.budget())
    {
        budget.release_abandoned_hold(&active.asked.run_id);
    }
    if ended_by_later_admission {
        return;
    }
    let Some(selection) = active.previous_admission.auth_selection.as_ref() else {
        return;
    };
    if !seams
        .account_reports
        .as_ref()
        .is_some_and(|reports| reports.finish_admission(seq, selection))
    {
        if let Some(service) = seams
            .account_continue
            .and_then(|accounts| accounts.model_changes())
        {
            service.release_selection(selection).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use broca_protocol::AttemptOutcome;

    fn attempt(outcome: AttemptOutcome, status: Option<u16>) -> ModelAttempt {
        serde_json::from_value(json!({
            "attempt": 0,
            "request_body_len": 1,
            "request_body_sha256": "fixture request",
            "response_body_len": 0,
            "response_body_sha256": "fixture response",
            "outcome": outcome,
            "http_status": status,
            "ts_ms": 4,
        }))
        .unwrap()
    }

    #[test]
    fn mid_run_model_a_refusal_does_not_clear_an_earlier_uncertain_attempt() {
        let mut evidence = RefusalEvidence::default();
        evidence.attempted(&attempt(AttemptOutcome::HttpError, Some(429)));
        assert!(!evidence.ruled_out());
        evidence.attempted(&attempt(AttemptOutcome::HeaderTimeout, None));
        evidence.attempted(&attempt(AttemptOutcome::HttpError, Some(429)));
        assert!(evidence.ruled_out());
    }

    #[test]
    fn mid_run_model_partial_content_or_usage_prevents_return() {
        for observed_content in [false, true] {
            let mut observed = attempt(AttemptOutcome::HttpError, Some(401));
            if observed_content {
                observed.content_progress.first_content_at_ms = Some(2);
            } else {
                observed.stopped_usage =
                    Some(Box::new(broca_protocol::provider::StoppedAttemptUsage {
                        began: true,
                        usage: Usage {
                            input_tokens: Some(51),
                            ..Default::default()
                        },
                        estimated: Vec::new(),
                    }));
            }
            let mut evidence = RefusalEvidence::default();
            evidence.attempted(&observed);
            assert!(evidence.ruled_out());
        }
    }

    #[test]
    fn mid_run_model_provider_paid_credits_prevent_return_even_without_usage() {
        for paid in [None, Some(false), Some(true)] {
            let mut observed = attempt(AttemptOutcome::HttpError, Some(429));
            observed.tier_observation =
                Some(Box::new(broca_protocol::provider::AttemptTierObservation {
                    service_tier_used: None,
                    speed_used: None,
                    provider_paid_credits: paid,
                }));
            let mut evidence = RefusalEvidence::default();
            evidence.attempted(&observed);
            assert_eq!(evidence.ruled_out(), paid == Some(true));
        }
    }

    #[test]
    fn mid_run_model_only_proven_unsent_connections_preserve_return() {
        let mut connection = attempt(AttemptOutcome::ConnectFailed, None);
        let mut evidence = RefusalEvidence::default();
        evidence.attempted(&connection);
        assert!(!evidence.ruled_out());
        connection.sent_at_ms = Some(3);
        evidence.attempted(&connection);
        assert!(evidence.ruled_out());
    }
}
