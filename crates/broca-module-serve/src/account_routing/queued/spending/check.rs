use broca_protocol::{BindIdentity, PauseReason, RunFinishReason, Usage};
use broca_session_loop::{
    run::run_frozen_facts,
    shared::{QueuedStartCheck, QueuedStartDecision},
    spend_limit::stored_spend_limit_detail,
    Parts,
};
use broca_session_store::{
    fold::operations::Pending,
    record::{
        PartKind, Pause, Placement, Record, RetentionEvent, RunEnd, RunStart, SpendLimitQuestion,
        ValidatedRoutingAdmission,
    },
    session::{compare_queued_pause, compare_queued_start},
};
use serde_json::Value;

use super::SpendingRefusal;

impl QueuedStartCheck for SpendingRefusal {
    fn valid_until_ms(
        &self,
        _bind: &BindIdentity,
        _pending: &Pending,
        _start: &RunStart,
        _parts: &dyn Parts,
    ) -> Option<u64> {
        None
    }

    fn check_batch(
        &self,
        bind: &BindIdentity,
        pending: &Pending,
        start: &RunStart,
        records: &[Record],
        parts: &dyn Parts,
    ) -> QueuedStartDecision {
        match self.checked_close(bind, pending, start, records, parts) {
            Some(()) => QueuedStartDecision::Blocked,
            None => QueuedStartDecision::Refused,
        }
    }
}

impl SpendingRefusal {
    fn checked_close(
        &self,
        bind: &BindIdentity,
        pending: &Pending,
        start: &RunStart,
        records: &[Record],
        parts: &dyn Parts,
    ) -> Option<()> {
        let (close, body) = records.split_last()?;
        let (actual_start, middle) = match body {
            [Record::RunStart(actual), middle @ ..]
            | [Record::SetupStub(_), Record::RunStart(actual), middle @ ..] => (actual, middle),
            _ => return None,
        };
        if actual_start.as_ref() != start
            || self.bind != *bind
            || pending.submission_id != self.submission_id
            || pending.account_question.as_deref() != Some(&self.question)
            || start.run_id != self.run_id
            || start.send_id.as_deref().is_none_or(str::is_empty)
            || start.auth_selection.is_some()
            || start.seeded == Some(true)
            || start
                .run_choices
                .as_ref()
                .and_then(|choices| choices.get("config"))
                .is_some_and(|config| {
                    config.get("auth_selection").is_some()
                        || config.get("queued_placement_id").is_some()
                })
            || !fresh_start_body(middle, &self.run_id)
        {
            return None;
        }
        // Require the frozen render part instead of accepting a render carried in run choices.
        // The actor samples time after the part read.
        if start
            .setup
            .iter()
            .filter(|part| part.kind == PartKind::RenderConfig)
            .count()
            != 1
        {
            return None;
        }
        let frozen = run_frozen_facts(start, parts).ok()?;
        let render = &frozen.frozen_render_config;
        if !render.is_object() {
            return None;
        }
        let saved = compare_queued_start(start, pending, render).ok()?.admission;
        let marker = start.queued_placement_id().ok()?;
        let checked = match close {
            Record::Pause(pause) => self.matches_pause(start, pause, marker, &saved, render),
            Record::RunEnd(end) => marker.is_none() && self.matches_end(end),
            _ => false,
        };
        checked.then_some(())
    }

    fn matches_pause(
        &self,
        start: &RunStart,
        pause: &Pause,
        marker: Option<&str>,
        saved: &ValidatedRoutingAdmission,
        render: &Value,
    ) -> bool {
        let id = saved.params.admission_id.as_str();
        let expected_marker = (id != self.run_id).then_some(id);
        if pause.run_id != self.run_id
            || marker != expected_marker
            || pause.reason != PauseReason::SpendLimit
            || pause.error.is_some()
            || pause.account_limit.is_some()
            || pause.spend_limit.as_deref().is_none_or(|spend| {
                spend.question != SpendLimitQuestion::RoutingAdmission
                    || spend.request_id != id
                    || spend.detail != stored_spend_limit_detail(self.pause.detail.clone())
            })
        {
            return false;
        }
        compare_queued_pause(start, pause, saved, render)
            .is_ok_and(|admission| admission.base_wire_model_id == saved.base_wire_model_id)
    }

    fn matches_end(&self, end: &RunEnd) -> bool {
        end.run_id == self.run_id
            && end.ts_ms.is_some()
            && end.usage.as_ref() == Some(&Usage::default())
            && end.retries_used == 0
            && end.interrupt_reason.is_none()
            && match end.reason {
                RunFinishReason::Error => end.error.is_some(),
                RunFinishReason::Cancelled => end.error.is_none(),
                _ => false,
            }
    }
}

/// Between the start and close, only freshly placed inputs and start bookkeeping may occur.
fn fresh_start_body(records: &[Record], run_id: &str) -> bool {
    let mut inputs_without_facts = 0;
    let mut last_bookkeeping = 0;
    for record in records {
        let order = match record {
            Record::Input(input)
                if last_bookkeeping == 0
                    && input.run_id == run_id
                    && input.placement == Placement::RunInput =>
            {
                inputs_without_facts += 1;
                continue;
            }
            Record::EntryFacts(facts)
                if last_bookkeeping == 0
                    && inputs_without_facts > 0
                    && facts.run_id.as_deref() == Some(run_id)
                    && !facts.native
                    && facts.usage.is_none() =>
            {
                inputs_without_facts -= 1;
                continue;
            }
            Record::RefreshApplied(refresh) if refresh.at_step.is_none() => 1,
            Record::PlanNotes(_) => 2,
            Record::CompactionEnrolled(_) => 3,
            Record::Retention(retention) if retention.event == RetentionEvent::Set => 4,
            _ => return false,
        };
        if order <= last_bookkeeping {
            return false;
        }
        last_bookkeeping = order;
    }
    true
}
