//! Spending detail and dispatch evidence shared by the terminal run and head readers.

use broca_protocol::{spend_budget::SPEND_LIMIT_REACHED, SpendLimitReached};
use broca_session_store::{
    backend::SessionBackend,
    idindex::IdKind,
    record::{Record, SpendLimitQuestion},
    session::{Session, SessionError},
};
use serde_json::Value;

#[derive(Debug, Default, PartialEq)]
pub(super) struct TerminalError {
    pub(super) spend_limit: Option<SpendLimitReached>,
    pub(super) nothing_ran: bool,
}

#[derive(Clone, Copy, Default)]
pub(crate) struct Dispatch {
    started: bool,
    ended_in_error: bool,
    not_delivered: bool,
    at_dispatch_boundary: bool,
    sent_or_unknown: bool,
}

impl Dispatch {
    pub(crate) fn record(&mut self, run_id: &str, record: &Record) {
        if self.ended_in_error || self.not_delivered {
            return;
        }
        match record {
            Record::RunStart(start) if start.run_id == run_id => self.started = true,
            Record::RunEnd(end) if end.run_id == run_id => {
                self.ended_in_error = end.reason == broca_protocol::RunFinishReason::Error;
            }
            Record::Retraction(retraction) if !self.started && retraction.ended.is_some() => {
                self.not_delivered = retraction.failure.as_ref().is_some_and(|failure| {
                    failure.get("run_id").and_then(Value::as_str) == Some(run_id)
                });
            }
            // StepStart is written before the spending check, so it only marks a boundary
            // from which an attempt could be sent. A resume can dispatch again without it.
            Record::StepStart(step) if step.run_id == run_id => {
                self.sent_or_unknown |= self.at_dispatch_boundary;
                self.at_dispatch_boundary = true;
            }
            Record::Resumed(resumed) if resumed.run_id == run_id => {
                self.at_dispatch_boundary = self.started;
            }
            Record::Attempt(attempt) if attempt.run_id == run_id => {
                // A response or sent timestamp proves dispatch. Other attempts may be missing
                // that evidence, so their presence still precludes a no-send claim.
                self.sent_or_unknown = true;
                self.at_dispatch_boundary = false;
            }
            Record::StepEnd(step) if step.run_id == run_id => self.sent_or_unknown = true,
            Record::Pause(pause) if pause.run_id == run_id => {
                if matches!(
                    pause.reason,
                    broca_protocol::PauseReason::SpendCheck
                        | broca_protocol::PauseReason::SpendingUnsettled
                ) || pause
                    .spend_limit
                    .as_ref()
                    .is_some_and(|limit| matches!(limit.question, SpendLimitQuestion::BudgetOwner))
                {
                    self.at_dispatch_boundary = false;
                }
            }
            // Across a writer handoff, the last attempt may have left the computer and its
            // outcome may have been lost. The absence of an Attempt cannot settle that case.
            Record::WriterOpened(_) if self.at_dispatch_boundary => self.sent_or_unknown = true,
            _ => {}
        }
    }

    pub(crate) fn nothing_ran(self, provider_code: Option<&str>, detail: Option<&Value>) -> bool {
        self.not_delivered
            || (self.started
                && self.ended_in_error
                && !self.sent_or_unknown
                && (!self.at_dispatch_boundary || spend_limit(provider_code, detail).is_some()))
    }
}

// Only a typed spending refusal establishes that the current dispatch boundary ended before
// sending. Earlier attempts, including one ended at an account wall, are accounted for above.
fn spend_limit(provider_code: Option<&str>, detail: Option<&Value>) -> Option<SpendLimitReached> {
    if provider_code != Some(SPEND_LIMIT_REACHED) {
        return None;
    }
    serde_json::from_value(detail?.clone())
        .ok()
        .map(broca_protocol::stored_spend_limit_detail)
}

pub(crate) fn omit_usage(
    error: Option<&broca_protocol::ProviderError>,
    detail: Option<&Value>,
    completed_steps: u64,
) -> bool {
    completed_steps == 0
        && spend_limit(
            error.and_then(|error| error.provider_code.as_deref()),
            detail,
        )
        .is_some()
}

pub(super) fn project(error: &Value, mut dispatch: Dispatch, unstarted: bool) -> TerminalError {
    dispatch.not_delivered |= unstarted;
    let code = error.get("provider_code").and_then(Value::as_str);
    let detail = error.get("detail");
    TerminalError {
        spend_limit: spend_limit(code, detail),
        nothing_ran: dispatch.nothing_ran(code, detail),
    }
}

/// A kept run can be read from memory. On a closed chat, or when the actor prepares the summary
/// at run end, the indexed start and end bound the range that needs to be read from storage.
pub(super) async fn dispatch_for_head<B: SessionBackend>(
    session: &Session<B>,
    run_id: &str,
    allow_ledger_read: bool,
) -> Result<Dispatch, SessionError> {
    let records = if let Some(first) = session.kept_run_start(run_id) {
        session.kept_run_tail(run_id, first)
    } else if allow_ledger_read {
        let boundaries = session.find_id(IdKind::RunId, run_id).await?;
        let first = boundaries.iter().find_map(|(seq, record)| match record {
            Record::RunStart(start) if start.run_id == run_id => Some(*seq),
            _ => None,
        });
        let last = boundaries
            .iter()
            .rev()
            .find_map(|(seq, record)| match record {
                Record::RunEnd(end) if end.run_id == run_id => Some(*seq),
                _ => None,
            });
        let Some((first, last)) = first.zip(last).filter(|(first, last)| first <= last) else {
            return Ok(Dispatch::default());
        };
        session.records_between_released(first, last).await?
    } else {
        return Ok(Dispatch::default());
    };
    let mut dispatch = Dispatch::default();
    for (_, record) in &records {
        dispatch.record(run_id, record);
    }
    Ok(dispatch)
}
