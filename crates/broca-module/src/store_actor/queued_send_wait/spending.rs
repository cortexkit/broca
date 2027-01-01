use super::*;
use broca_core::RunError;
use broca_records::record::SendEndReason;
use broca_session_loop::spend_limit::CheckWait;
use broca_session_store::record::{SendWaitReason, SendWaiting};

#[derive(Clone, Copy)]
pub(in crate::store_actor) enum SpendingRefusal {
    Unanswered { delay_ms: u64 },
    Damaged,
}

impl SpendingRefusal {
    pub(in crate::store_actor) fn from_run(error: &RunError, enabled: bool) -> Option<Self> {
        let RunError::AccountSelectionRefused(error) = error else {
            return None;
        };
        if !enabled {
            return None;
        }
        let detail = error.routing_detail.as_deref();
        match error.routing_code.as_str() {
            "spend_check_unavailable" => {
                let damaged = detail
                    .and_then(|d| d["causes"].as_array())
                    .is_some_and(|causes| {
                        causes
                            .iter()
                            .any(|cause| cause["code"] == "database_damaged")
                    });
                Some(if damaged {
                    Self::Damaged
                } else {
                    Self::Unanswered {
                        delay_ms: FIRST_DELAY_MS,
                    }
                })
            }
            "spending_unsettled" => Some(Self::Unanswered {
                delay_ms: detail
                    .and_then(|d| d["retry_after_ms"].as_u64())
                    .unwrap_or(FIRST_DELAY_MS)
                    .max(1),
            }),
            _ => None,
        }
    }
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    pub(in crate::store_actor) fn waits_for_spending_checks(&self) -> bool {
        #[cfg(all(test, feature = "test-clock"))]
        if self.test_waits_for_spending_checks {
            return true;
        }
        crate::spend_card::waits_for_spending_checks()
    }

    pub(in crate::store_actor) fn spending_start_limit(
        &self,
        id: &broca_protocol::SubmissionId,
    ) -> Option<u64> {
        let pending = self.pending(id)?;
        if pending.account_wait.is_some() {
            return None;
        }
        pending
            .spend_check_wait()
            .map(|since| since.saturating_add(crate::store_send_waits::SPEND_CHECK_WAIT_MS))
    }

    pub(in crate::store_actor) async fn settle_spending_refusal(
        &mut self,
        id: &broca_protocol::SubmissionId,
        run: &RunId,
        refusal: SpendingRefusal,
        now: u64,
    ) -> Result<(), String> {
        let delay_ms = match refusal {
            SpendingRefusal::Damaged => {
                return self
                    .end_spending_wait(id, run, Some("database_damaged"))
                    .await
            }
            SpendingRefusal::Unanswered { delay_ms } => delay_ms,
        };
        let Some(pending) = self.pending(id) else {
            return Ok(());
        };
        if pending.account_wait.is_some() {
            // A send that already waits for an account still owns that retry clock.
            let next_ms = pending.account_wait.as_ref().and_then(|wait| wait.next_ms);
            self.arm_account_refusal(id, now, next_ms, false);
            return Ok(());
        }
        let first = pending.first_spend_check_ms.unwrap_or(now);
        let expires = first.saturating_add(crate::store_send_waits::SPEND_CHECK_WAIT_MS);
        if now >= expires {
            return self.end_spending_wait(id, run, None).await;
        }
        if pending.spend_check_wait().is_none() {
            self.append_own(Record::SendWaiting(SendWaiting {
                submission_id: id.0.clone(),
                first_refused_ms: first,
                at_ms: now,
                reason: SendWaitReason::SpendCheck,
                waiting: true,
            }))
            .await?;
        }
        self.arm_spending_wait(id, first, now, delay_ms);
        Ok(())
    }

    pub(in crate::store_actor) fn arm_spending_wait(
        &mut self,
        id: &broca_protocol::SubmissionId,
        first: u64,
        now: u64,
        delay_ms: u64,
    ) {
        let expires = first.saturating_add(crate::store_send_waits::SPEND_CHECK_WAIT_MS);
        self.queued_send_wait = Some(QueuedSendWait {
            submission: id.clone(),
            began_ms: first,
            ask_again_ms: Some(now.saturating_add(delay_ms).min(expires)),
            reason: Reason::Spending,
            account_step_ms: FIRST_DELAY_MS,
        });
    }

    /// Save a new send with its wait (or its damaged-ledger end) in one durable batch.
    pub(in crate::store_actor) fn initial_spending_wait(
        &self,
        id: &broca_protocol::SubmissionId,
        run: &RunId,
        refusal: SpendingRefusal,
        now: u64,
    ) -> Result<(Record, Option<SendOutcome>), String> {
        match refusal {
            SpendingRefusal::Unanswered { .. } => Ok((
                Record::SendWaiting(SendWaiting {
                    submission_id: id.0.clone(),
                    first_refused_ms: now,
                    at_ms: now,
                    reason: SendWaitReason::SpendCheck,
                    waiting: true,
                }),
                None,
            )),
            SpendingRefusal::Damaged => {
                let (error, detail) = spending_end(Some("database_damaged"));
                let record = crate::store_actor::queued_end::unstarted_record(
                    id,
                    broca_records::record::QueuedAdmissionFailure {
                        run_id: run.clone(),
                        error,
                    },
                    detail,
                    Some(&SendEndReason::StartRefused),
                    now,
                )?;
                let Record::Retraction(ended) = &record else {
                    unreachable!("an unstarted end is a retraction")
                };
                let projection = crate::store_status::spending_end::project(
                    &SendEndReason::StartRefused,
                    ended.failure.as_ref(),
                    &run.0,
                )
                .ok_or("the spending error could not be projected")?;
                Ok((
                    record,
                    Some(SendOutcome::SpendingRefusalEnded {
                        submission_id: id.clone(),
                        reason: projection.reason,
                        cause: projection.cause,
                        detail: projection.detail,
                    }),
                ))
            }
        }
    }

    pub(in crate::store_actor) async fn end_spending_wait(
        &mut self,
        id: &broca_protocol::SubmissionId,
        run: &RunId,
        cause: Option<&str>,
    ) -> Result<(), String> {
        let (error, detail) = spending_end(cause);
        self.end_unstarted(id, run, error, detail, Some(&SendEndReason::StartRefused))
            .await?;
        self.queued_send_wait.take_if(|wait| wait.submission == *id);
        Ok(())
    }
}

fn spending_end(cause: Option<&str>) -> (broca_protocol::ProviderError, Option<serde_json::Value>) {
    let mut error = CheckWait::unavailable();
    error.cause = cause.map(str::to_owned);
    (
        error,
        cause.map(|cause| serde_json::json!({"cause": cause})),
    )
}
