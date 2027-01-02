//! Reader prerequisites belong to publications, not to content-addressed blobs.

use super::*;
use crate::fold::operations::Run;
use broca_protocol::caller::{PauseReason, RunFinishReason};
pub(super) use broca_records::floor::OPENING_AGENT_ID_FEATURE;
use broca_records::floor::{
    ACCOUNT_WAIT_FEATURE, ANSWER_CHECK_FEATURE, BILLING_BINDING_FEATURE, CATALOG_TRUST_FEATURE,
    CHAT_ARRIVAL_ORDER_FEATURE, HARNESS_EXPORT_FEATURE, HARNESS_FREEZE_FEATURE,
    HOOKED_HELD_RESULT_FEATURE, KEY_SEARCH_FEATURE, LOGICAL_SERVICE_TIER_FEATURE,
    MODEL_CHANGE_FEATURE, MODEL_CHOICE_FEATURE, PERSISTENT_REASONING_FEATURE,
    PREPAID_REFUSAL_FEATURE, QUEUED_ADMISSION_FEATURE, RECORD_FIELDS_FEATURE_V7,
    ROUTING_ADMISSION_FEATURE, SEALED_IMPORT_FEATURE_V2, SELECTED_TURN_FEATURE,
    SEND_PROMOTED_FEATURE, SEND_WAITING_FEATURE, SESSION_HOLD_FEATURE, SPENDING_UNSETTLED_FEATURE,
    SPEND_CHECK_WAIT_FEATURE, STEP_SPEND_QUESTION_FEATURE, TOOL_REMOVALS_FEATURE,
    TOOL_ROUTES_FEATURE,
};

pub use broca_records::floor::SPEND_RETRY_FEATURE;

#[derive(Default)]
pub(super) struct SegmentFeatures {
    spend_retry: bool,
    prepaid_refusal: bool,
    model_choice: bool,
    model_change: bool,
    key_search: bool,
    pub(super) selected_turn: bool,
    spend_check: bool,
    spending_unsettled: bool,
    step_spend: bool,
}

impl SegmentFeatures {
    pub(super) fn note(&mut self, record: &Record) {
        self.spend_retry |= matches!(record, Record::QueuedSpendRetry(_));
        self.prepaid_refusal |= record_needs_prepaid_refusal(record);
        self.selected_turn |= matches!(record, Record::QueuedSend(send) if send.is_selected_turn());
        self.spend_check |= record_is_spend_check(record);
        self.spending_unsettled |= record_is_spending_unsettled(record);
        self.step_spend |= record_has_step_spend_question(record);
        self.model_change |= matches!(record, Record::ModelChange(_));
        self.key_search |= record_has_key_search(record);
        self.model_choice |= match record {
            Record::RunStart(start) => start.model_follow.is_some(),
            Record::SessionRefresh(refresh) => refresh.model_timing.is_some(),
            _ => false,
        };
    }
}

pub(super) fn ledger_for_segment(
    records: &[(u64, Record)],
) -> (Vec<(u64, Record)>, SegmentFeatures) {
    let mut features = SegmentFeatures::default();
    let ledger = records
        .iter()
        .filter(|(_, record)| record.stream() == Stream::Ledger)
        .inspect(|(_, record)| features.note(record))
        .cloned()
        .collect();
    (ledger, features)
}

#[derive(Default)]
pub(super) struct QueueFeatures {
    admission: bool,
    pub(super) spend_retry: bool,
    selected_turn: bool,
    prepaid_refusal: bool,
}

fn record_has_spend_mode(record: &Record) -> bool {
    crate::record::record_spend_mode(record).is_some_and(|(mode, _)| mode.is_some())
}

pub(super) fn record_needs_prepaid_refusal(record: &Record) -> bool {
    record_has_spend_mode(record)
        || matches!(record, Record::Attempt(attempt) if attempt.prepaid_refusal.is_some())
}

pub(super) fn check_checkpoint_private_fields(state: &Operations) -> Result<(), SessionError> {
    state
        .validate_selected_turn_queue()
        .map_err(SessionError::Checkpoint)?;
    state
        .validate_spend_mode_checkpoint()
        .map_err(SessionError::Checkpoint)?;
    for start in checkpoint_starts(state) {
        start
            .queued_placement_id()
            .map_err(SessionError::Checkpoint)?;
        start
            .validate_model_follow()
            .map_err(SessionError::Checkpoint)?;
    }
    if let Some(run) = &state.run {
        run.validate_prepaid_refusal_state()
            .map_err(SessionError::Checkpoint)?;
        if let Some(pending) = &run.pending_prepaid_refusal {
            pending
                .refusal
                .validated_http_status()
                .map_err(SessionError::Checkpoint)?;
        }
    }
    Ok(())
}

fn check_attempt_prepaid_refusal(attempt: &crate::record::Attempt) -> Result<bool, SessionError> {
    attempt
        .validate_prepaid_refusal()
        .map_err(SessionError::InvalidPrepaidRefusal)?;
    Ok(attempt.prepaid_refusal.is_some())
}

pub(super) fn state_needs_prepaid_refusal(state: &Operations) -> bool {
    state
        .queue
        .iter()
        .any(|entry| entry.refuse_spend_limit.is_some())
        || checkpoint_starts(state).any(|start| start.refuse_spend_limit.is_some())
        || state
            .run
            .as_ref()
            .is_some_and(|run| run.pending_prepaid_refusal.is_some())
}

pub(super) fn reject_imported_displays<'a>(
    records: impl IntoIterator<Item = &'a Record>,
) -> Result<(), SessionError> {
    let carries = |record: &Record| matches!(record, Record::EntryFacts(facts) if facts.imported_display.is_some());
    if records.into_iter().any(carries) {
        return Err(SessionError::UnsupportedImportedDisplay);
    }
    Ok(())
}

pub(super) fn record_has_mid_run_apply(record: &Record) -> bool {
    matches!(record, Record::RefreshApplied(applied) if applied.at_step.is_some())
}

pub(super) fn check_model_choice_records(records: &[Record]) -> Result<bool, SessionError> {
    let mut required = false;
    for record in records {
        required |= match record {
            Record::RunStart(start) => {
                start
                    .validate_model_follow()
                    .map_err(SessionError::InvalidModelChoice)?;
                start.model_follow.is_some()
            }
            Record::SessionRefresh(refresh) => {
                refresh
                    .validate_model_timing()
                    .map_err(SessionError::InvalidModelChoice)?;
                refresh.model_timing.is_some()
            }
            _ => false,
        };
    }
    Ok(required)
}

pub(super) fn record_has_spend_limit(record: &Record) -> bool {
    matches!(record, Record::Pause(pause) if pause.spend_limit.is_some())
}

fn spend_resume_mark(record: &Record) -> Option<(&crate::record::Resumed, bool)> {
    match record {
        Record::Resumed(resumed) => Some((resumed, resumed.terminal_batch?)),
        _ => None,
    }
}

pub(super) fn reject_spend_resume_marks(
    records: &[Record],
    reason: &'static str,
) -> Result<(), SessionError> {
    if records
        .iter()
        .any(|record| spend_resume_mark(record).is_some())
    {
        return Err(SessionError::SpendResumeRefused(reason));
    }
    Ok(())
}

/// A step that advances the run rather than accounting for work stopped during close-out.
pub fn is_resume_step(record: &Record) -> bool {
    match record {
        Record::StepStart(_) => true,
        Record::StepEnd(step) => step.stopped != Some(true),
        _ => false,
    }
}

/// The recorded dispatch of a tool or refusal of a step. A batch plan does not dispatch a tool.
pub fn is_dispatch_or_refusal(record: &Record) -> bool {
    matches!(record, Record::ToolIntent(_) | Record::StepRefused(_))
}

/// A turn that started before the Tracker stopped can be the first to require
/// `SPEND_CHECK_WAIT_FEATURE`. There need not be a `SendWaiting` in this log.
pub(super) fn record_is_spend_check(record: &Record) -> bool {
    matches!(record, Record::Pause(pause) if pause.reason == broca_protocol::PauseReason::SpendCheck)
}

pub(super) fn record_is_spending_unsettled(record: &Record) -> bool {
    matches!(record, Record::Pause(pause) if pause.reason == PauseReason::SpendingUnsettled)
}

pub(super) fn state_has_spending_unsettled(state: &Operations) -> bool {
    state.run.as_ref().and_then(|run| run.paused) == Some(PauseReason::SpendingUnsettled)
}

pub(super) fn record_has_routing_admission(record: &Record) -> bool {
    matches!(record, Record::Pause(pause) if pause.routing_admission.is_some())
}

pub(super) fn record_has_step_spend_question(record: &Record) -> bool {
    matches!(record, Record::StepSpendQuestion(_))
}

pub(super) fn record_has_key_search(record: &Record) -> bool {
    matches!(record, Record::KeySearch(_))
}

pub(super) fn state_has_key_search(state: &Operations) -> bool {
    state.run.as_ref().and_then(Run::key_search).is_some()
}

pub(super) fn state_has_step_spend_question(state: &Operations) -> bool {
    state
        .run
        .as_ref()
        .and_then(|run| run.step_spend_question())
        .is_some()
}

pub(super) fn reject_imported_step_spend_evidence(records: &[Record]) -> Result<(), SessionError> {
    if records.iter().any(record_has_step_spend_question) {
        return Err(SessionError::StepSpendQuestionRefused(
            "an import cannot write a step spending question",
        ));
    }
    if records.iter().any(record_has_key_search) {
        return Err(SessionError::StepSpendQuestionRefused(
            "an import cannot write a key search",
        ));
    }
    Ok(())
}

pub(super) fn record_has_refrozen_window(record: &Record) -> bool {
    matches!(record, Record::ConfigRefrozen(config) if config.context_limit.is_some())
}

pub(super) fn record_has_stopped_step_usage(record: &Record) -> bool {
    match record {
        Record::StepEnd(step) => step.stopped.is_some() || !step.estimated.is_empty(),
        Record::Attempt(attempt) => {
            attempt.stopped_usage.is_some()
                || attempt.stopped_after_start.is_some()
                || !attempt.estimated.is_empty()
        }
        _ => false,
    }
}

/// Whether `record` holds a persistent-reasoning shape an older reader can't read: a note, a
/// runner-owned sleep's intent, or a provider item in a message.
pub(super) fn record_has_persistent_reasoning(record: &Record) -> bool {
    let holds_item = |message: &broca_protocol::content::Message| {
        message.content.iter().any(|block| {
            matches!(
                block,
                broca_protocol::content::ContentBlock::ProviderItem { .. }
            )
        })
    };
    match record {
        Record::PersistentNote(_) => true,
        Record::ToolIntent(intent) => intent.wake_at_ms.is_some(),
        Record::Assistant(assistant) => holds_item(&assistant.message),
        Record::Input(input) => holds_item(&input.message),
        _ => false,
    }
}

/// Whether `record` holds what only a build that knows model list trust can read: a run frozen
/// with its list's trust id, or a queued send that ended undelivered.
pub(super) fn record_has_catalog_trust(record: &Record) -> bool {
    match record {
        Record::RunStart(start) => start_has_trust_id(start),
        Record::Retraction(retraction) => retraction.ended.is_some(),
        _ => false,
    }
}

fn start_has_trust_id(start: &crate::record::RunStart) -> bool {
    start
        .run_choices
        .as_ref()
        .is_some_and(|choices| !choices["config"]["trust_id"].is_null())
}

fn state_has_catalog_trust(state: &Operations) -> bool {
    state.undelivered.is_some()
        || state
            .run
            .as_ref()
            .and_then(|run| run.start.as_ref())
            .is_some_and(start_has_trust_id)
}

pub(super) fn record_has_routes(record: &Record) -> bool {
    let named = record.setup_parts();
    named
        .refs()
        .iter()
        .any(|part| part.kind == crate::record::PartKind::RoutedPlan)
}

pub(super) fn state_has_routes(state: &Operations) -> bool {
    if state.setup.as_ref().is_some_and(|setup| {
        setup
            .parts
            .iter()
            .any(|part| part.kind == crate::record::PartKind::RoutedPlan)
    }) {
        return true;
    }
    let Some(plan) = &state.plan else {
        return false;
    };
    [
        plan.current.as_ref(),
        plan.prefix.as_ref(),
        plan.accepted.as_ref(),
        plan.pending.as_ref().map(|p| &p.manifest),
    ]
    .into_iter()
    .flatten()
    .any(|manifest| {
        manifest
            .parts
            .iter()
            .any(|part| part.kind == crate::record::PartKind::RoutedPlan)
    })
}

fn state_has_removals(state: &Operations) -> bool {
    let of_run = state.run.iter().any(|run| !run.removals.is_empty());
    let notes = state.plan.iter().flat_map(|plan| &plan.notes);
    of_run || notes.into_iter().any(|note| !note.moved_tools.is_empty())
}

fn checkpoint_starts(state: &Operations) -> impl Iterator<Item = &crate::record::RunStart> {
    let run_start = state.run.as_ref().and_then(|run| run.start.as_ref());
    [run_start, state.owner.first_start.as_ref()]
        .into_iter()
        .flatten()
}

/// The formats that a checkpoint of `state` needs. A seal writes such a checkpoint, and names them
/// in the head before it does.
fn checkpoint_features(state: &Operations) -> Vec<&'static str> {
    let mut needed = Vec::new();
    if state_has_removals(state) {
        needed.push(TOOL_REMOVALS_FEATURE);
    }
    if state_has_routes(state) {
        needed.push(TOOL_ROUTES_FEATURE);
    }
    if state_has_catalog_trust(state) {
        needed.push(CATALOG_TRUST_FEATURE);
    }
    if state
        .owner
        .first_start
        .iter()
        .chain(state.run.iter().filter_map(|run| run.start.as_ref()))
        .any(|start| start.model_follow.is_some())
    {
        needed.push(MODEL_CHOICE_FEATURE);
    }
    if saved_held_results(state).next().is_some() {
        needed.push(HARNESS_FREEZE_FEATURE);
    }
    if saved_held_results(state).any(|saved| saved.hooked.is_some()) {
        needed.push(HOOKED_HELD_RESULT_FEATURE);
    }
    if state.queue.iter().any(|pending| pending.was_promoted()) {
        needed.push(SEND_PROMOTED_FEATURE);
    }
    if state
        .queue
        .iter()
        .any(|pending| pending.first_refused_ms.is_some())
    {
        needed.push(SEND_WAITING_FEATURE);
    }
    if state.session_hold().is_some()
        || saved_held_results(state).any(|saved| !saved.media.is_empty())
    {
        needed.push(SESSION_HOLD_FEATURE);
    }
    let (mut account_wait, mut spend_check_wait, mut spend_retry) = (false, false, false);
    // Include a claimed marker in a move's feature preview even if it is invalid.
    // Before publication, fence_checkpoint validates the run start and the owner's first start.
    let mut queued_admission =
        checkpoint_starts(state).any(|start| !matches!(start.queued_placement_id(), Ok(None)));
    let mut selected_turn = false;
    for entry in &state.queue {
        account_wait |= entry.wait_for_account.is_some() || entry.account_wait.is_some();
        queued_admission |= entry.account_question.is_some();
        spend_check_wait |=
            entry.first_spend_check_ms.is_some() || entry.waits_for_spend_check.is_some();
        spend_retry |= entry.spend_retry.is_some();
        selected_turn |= entry.selected_turn.is_some();
        if account_wait && queued_admission && spend_check_wait && spend_retry && selected_turn {
            break;
        }
    }
    if account_wait {
        needed.push(ACCOUNT_WAIT_FEATURE);
    }
    if queued_admission {
        needed.push(QUEUED_ADMISSION_FEATURE);
    }
    if spend_check_wait
        || state.run.as_ref().and_then(|run| run.paused)
            == Some(broca_protocol::PauseReason::SpendCheck)
    {
        needed.push(SPEND_CHECK_WAIT_FEATURE);
    }
    if spend_retry {
        needed.push(SPEND_RETRY_FEATURE);
    }
    if state_has_spending_unsettled(state) {
        needed.push(SPENDING_UNSETTLED_FEATURE);
    }
    if selected_turn {
        needed.push(SELECTED_TURN_FEATURE);
    }
    if state_needs_prepaid_refusal(state) {
        needed.push(PREPAID_REFUSAL_FEATURE);
    }
    if state.owner.billing_binding().is_some() {
        needed.push(BILLING_BINDING_FEATURE);
    }
    if state.run.iter().any(|run| run.answer_check_step.is_some()) {
        needed.push(ANSWER_CHECK_FEATURE);
    }
    if state_has_step_spend_question(state) {
        needed.push(STEP_SPEND_QUESTION_FEATURE);
    }
    if state_has_model_change(state) {
        needed.push(MODEL_CHANGE_FEATURE);
    }
    if state_has_key_search(state) {
        needed.push(KEY_SEARCH_FEATURE);
    }
    if state.owner.opening_agent_id.is_some() {
        needed.push(OPENING_AGENT_ID_FEATURE);
    }
    needed
}

pub(super) fn state_has_model_change(state: &Operations) -> bool {
    state.last_send_settings_seq.is_some()
        || state
            .run
            .as_ref()
            .is_some_and(|run| run.model_change().is_some() || run.model_placement().is_some())
}

pub(super) fn mark_required(head: &mut Head, required: &str) {
    if !head.features.iter().any(|feature| feature == required) {
        head.features.push(required.to_owned());
        head.features.sort_unstable();
    }
}

/// Whether a late result was saved as its post-tool hooks returned it.
pub(super) fn record_has_hooked_held_result(record: &Record) -> bool {
    matches!(record, Record::HarnessHeldResult(saved) if saved.hooked.is_some())
}

pub(super) fn record_has_saved_held_media(record: &Record) -> bool {
    matches!(record, Record::HarnessHeldResult(saved) if !saved.media.is_empty())
}

pub(super) fn saved_held_results(
    state: &Operations,
) -> impl Iterator<Item = &crate::record::HarnessHeldResult> {
    state
        .run
        .iter()
        .flat_map(|run| run.open_batch.iter())
        .flat_map(|batch| batch.calls.iter())
        .filter_map(|call| call.saved_held_result.as_deref())
}

pub(super) fn record_promotes(record: &Record) -> bool {
    matches!(record, Record::SendPromoted(_))
}

pub(super) fn record_has_send_wait(record: &Record) -> bool {
    matches!(record, Record::SendWaiting(_))
}

pub(super) fn record_names_a_package(record: &Record) -> bool {
    matches!(record, Record::HarnessExported(_))
}

impl<B: SessionBackend> Session<B> {
    pub(super) fn check_step_spend_append(
        &self,
        source: AppendSource,
        records: &[Record],
        barrier: bool,
    ) -> Result<bool, SessionError> {
        let question = records.iter().any(record_has_step_spend_question);
        if question {
            if source == AppendSource::Import {
                reject_imported_step_spend_evidence(records)?;
            }
            if !barrier || (records.len() != 1 && !step_spend_pair::allowed(records)) {
                return Err(SessionError::StepSpendQuestionRefused(
                    "a caller must write one step spending question alone and synced",
                ));
            }
        }
        self.check_step_spend_batch(records, question, false)?;
        Ok(question)
    }

    pub(super) fn check_step_spend_carry(&self, records: &[Record]) -> Result<bool, SessionError> {
        let question = records.iter().any(record_has_step_spend_question);
        self.check_step_spend_batch(records, question, true)?;
        Ok(question)
    }

    fn check_step_spend_batch(
        &self,
        records: &[Record],
        question: bool,
        carry: bool,
    ) -> Result<(), SessionError> {
        let refused = SessionError::StepSpendQuestionRefused;
        if question {
            crate::log::batch_count(records.len())
                .map_err(|_| refused("too many records in the batch"))?;
            for record in records
                .iter()
                .filter(|record| record_has_step_spend_question(record))
            {
                if !crate::segment::ledger_body_fits(record.encode_body().len()) {
                    return Err(refused("record body is too large"));
                }
            }
        }
        if question || state_has_step_spend_question(&self.operations) {
            self.operations
                .check_step_spend_records(records, carry)
                .map_err(refused)?;
        }
        Ok(())
    }

    pub(super) async fn fence_step_spend_questions(
        &mut self,
        needed: bool,
    ) -> Result<(), SessionError> {
        if needed {
            self.require_record_feature(STEP_SPEND_QUESTION_FEATURE)
                .await?;
        }
        Ok(())
    }

    pub(super) fn check_opening_agent_ids(&self, records: &[Record]) -> Result<bool, SessionError> {
        let mut named = false;
        for (index, record) in records.iter().enumerate() {
            if matches!(record, Record::WriterOpened(opened) if opened.opening_agent_id.is_some()) {
                self.operations
                    .check_opening_agent_id(Some(self.next_seq() + index as u64))
                    .map_err(|error| SessionError::Fold(format!("operations: {error:?}")))?;
                named = true;
            }
        }
        Ok(named)
    }

    pub(super) async fn fence_routing_admission_records(
        &mut self,
        required: bool,
    ) -> Result<(), SessionError> {
        if required {
            self.require_record_feature(ROUTING_ADMISSION_FEATURE)
                .await?;
        }
        Ok(())
    }

    pub(super) async fn fence_tool_removal_records(
        &mut self,
        records: &[Record],
    ) -> Result<(), SessionError> {
        let mut required = false;
        for record in records {
            record
                .validate_tool_removal_facts()
                .map_err(SessionError::InvalidToolRemovalFacts)?;
            required |= match record {
                Record::PlanNotes(notes) => !notes.moved_tools.is_empty(),
                Record::RefreshApplied(applied) => !applied.removals.is_empty(),
                _ => false,
            };
        }
        if required {
            self.require_record_feature(TOOL_REMOVALS_FEATURE).await?;
        }
        Ok(())
    }

    /// Return whether this batch needs the restore-boundary feature. Check every boundary before
    /// changing the required reader version. Simulate earlier records in this batch on a copy:
    /// they can end a run or drain the queue just in time, or leave work pending.
    pub(super) fn check_restore_boundaries(
        &self,
        records: &[Record],
    ) -> Result<bool, SessionError> {
        let Some(last) = records
            .iter()
            .rposition(|r| matches!(r, Record::RestoreBoundary(_)))
        else {
            return Ok(false);
        };
        let refused = |error| match error {
            crate::fold::operations::FoldError::RestoreBoundary(reason) => {
                SessionError::RestoreBoundaryRefused(reason)
            }
            other => SessionError::Fold(format!("operations: {other:?}")),
        };
        if last == 0 {
            self.operations.check_restore_boundary().map_err(refused)?;
        } else {
            let mut staged = self.operations.clone();
            let first_seq = self.next_seq();
            for (index, record) in records[..=last].iter().enumerate() {
                if record.stream() == crate::record::Stream::Ledger {
                    staged
                        .apply_at(Some(first_seq + index as u64), record)
                        .map_err(refused)?;
                }
            }
        }
        Ok(true)
    }

    /// Check only the facts that affect hold eligibility. Neither a full fold nor a copy of the
    /// queue is needed: only preceding hold records and releases can change the answer.
    pub(super) fn check_session_holds(&self, records: &[Record]) -> Result<bool, SessionError> {
        let mut rev = self.operations.session_hold().map_or(0, |hold| hold.rev);
        let mut released = self.operations.released_at_ms.is_some();
        let mut required = false;
        let refuse = SessionError::SessionHoldRefused;
        for record in records {
            match record {
                Record::SessionHold(hold) => {
                    hold.validate()
                        .map_err(|error| refuse(SessionHoldRefusal::Invalid(error)))?;
                    if released {
                        return Err(refuse(SessionHoldRefusal::Released));
                    }
                    if hold.rev <= rev {
                        return Err(refuse(SessionHoldRefusal::StaleRevision { current: rev }));
                    }
                    rev = hold.rev;
                    required = true;
                }
                Record::Retention(fact) => {
                    released |= fact.event == crate::record::RetentionEvent::Released;
                }
                _ => {}
            }
        }
        Ok(required)
    }

    pub(super) async fn fence_session_hold_records(
        &mut self,
        needed: bool,
        records: &[Record],
    ) -> Result<(), SessionError> {
        if needed || records.iter().any(record_has_saved_held_media) {
            self.require_record_feature(SESSION_HOLD_FEATURE).await?;
        }
        Ok(())
    }

    /// Only run starts and earlier bindings can affect a binding's eligibility. Borrow each
    /// candidate from the batch so an ordinary append doesn't copy state or read history.
    pub(super) fn check_billing_bindings(&self, records: &[Record]) -> Result<bool, SessionError> {
        let mut current = self.operations.owner.billing_binding();
        let mut episodes = self.operations.owner.episodes;
        let mut needed = false;
        for record in records {
            match record {
                Record::RunStart(_) => episodes = episodes.saturating_add(1),
                Record::BillingBinding(binding) => {
                    binding
                        .check_transition(current, episodes)
                        .map_err(SessionError::BillingBindingRefused)?;
                    if !crate::segment::ledger_body_fits(binding.locked_body_len()) {
                        return Err(SessionError::BillingBindingRefused(
                            "the billing binding body is too large to lock",
                        ));
                    }
                    current = Some(binding);
                    needed = true;
                }
                _ => {}
            }
        }
        Ok(needed)
    }

    pub(super) async fn fence_billing_binding(&mut self, needed: bool) -> Result<(), SessionError> {
        if needed {
            self.require_record_feature(BILLING_BINDING_FEATURE).await?;
        }
        Ok(())
    }

    /// Validate private queue evidence before publishing any format or change intent. Once a send
    /// is bound, the rest of the batch can also contradict it, even without another retry record.
    pub(super) async fn check_queue_records(
        &self,
        records: &[Record],
        records_before_batch: u64,
    ) -> Result<QueueFeatures, SessionError> {
        self.check_queue_records_inner(records, true, records_before_batch)
            .await
    }

    async fn check_queue_records_inner(
        &self,
        records: &[Record],
        physical_batch: bool,
        records_before_batch: u64,
    ) -> Result<QueueFeatures, SessionError> {
        let mut features = QueueFeatures::default();
        if records.is_empty() {
            return Ok(features);
        }
        if physical_batch {
            crate::log::batch_count(records.len())?;
        }
        let mut last_admission = None;
        let mut queue_target = false;
        let mut last_refusal = None;
        let mut spend_mode = false;
        for (index, record) in records.iter().enumerate() {
            spend_mode |= record_has_spend_mode(record);
            match record {
                Record::QueuedAdmission(_) => last_admission = Some(index),
                Record::QueuedSpendRetry(_) => features.spend_retry = true,
                Record::StepSpendQuestion(_) => {}
                Record::RunStart(start) => {
                    features.admission |= start
                        .queued_placement_id()
                        .map_err(|_| {
                            SessionError::QueuedAdmissionRefused("invalid queued placement marker")
                        })?
                        .is_some();
                }
                Record::QueuedSend(send) => {
                    features.selected_turn |= send.has_selected_turn_evidence()
                }
                Record::Attempt(attempt) if check_attempt_prepaid_refusal(attempt)? => {
                    last_refusal = Some(index);
                }
                _ => {}
            }
            queue_target |= record.selected_turn_queue_target().is_some();
        }
        features.admission |= last_admission.is_some();
        features.prepaid_refusal = spend_mode || last_refusal.is_some();
        self.check_billing_evidence_fold(records, records_before_batch, last_refusal, spend_mode)?;
        let indexed = self.head.names(SELECTED_TURN_FEATURE);
        let check_selected = features.selected_turn
            || (queue_target
                && (indexed
                    || self
                        .operations
                        .queue
                        .iter()
                        .any(|entry| entry.selected_turn.is_some())));
        let through_last = if check_selected
            || features.spend_retry
            || self.operations.has_spend_retries()
            || spend_mode
            || self.operations.marked_send_count != 0
        {
            records
        } else if let Some(last) = last_admission {
            &records[..=last]
        } else {
            return Ok(features);
        };
        for record in through_last {
            let refused: fn(&'static str) -> SessionError = match record {
                Record::QueuedAdmission(_) => SessionError::QueuedAdmissionRefused,
                Record::QueuedSpendRetry(_) => SessionError::QueuedSpendRetryRefused,
                _ => continue,
            };
            if !crate::segment::ledger_body_fits(record.encode_body().len()) {
                return Err(refused("record body is too large"));
            }
        }
        let mut staged = Box::new(self.operations.stage_queue(None));
        let mut origins = super::selected_turn::QueueOrigins::default();
        for record in through_last {
            if indexed {
                if let Some(id) = origins.indexed_target(&staged, record) {
                    let found = Box::pin(self.find_id(idindex::IdKind::SubmissionId, id)).await?;
                    super::selected_turn::check_ordinary_original(&found, id, record)?;
                }
                origins.note(record);
            }
            staged.check_queue_record(record).map_err(|error| {
                use crate::fold::operations::FoldError;
                match error {
                    FoldError::QueuedAdmission(why) => SessionError::QueuedAdmissionRefused(why),
                    FoldError::InvalidQueuedAdmission => SessionError::QueuedAdmissionRefused(
                        "invalid account question or predecessor",
                    ),
                    FoldError::QueuedSpendRetry(why) => SessionError::QueuedSpendRetryRefused(why),
                    other => SessionError::Fold(format!("operations: {other:?}")),
                }
            })?;
        }
        Ok(features)
    }

    /// Validate private records before media preparation can write objects. An import is
    /// checked as one logical list, even though its writes are split into physical batches.
    pub(super) async fn check_private_preparation(
        &self,
        records: &[Record],
        physical_batch: bool,
        records_before_batch: u64,
    ) -> Result<(bool, bool), SessionError> {
        let model_choice = check_model_choice_records(records)?;
        let indexed = self.head.names(SELECTED_TURN_FEATURE);
        let selected = records.iter().any(|record| {
            matches!(record, Record::QueuedSend(send) if send.has_selected_turn_evidence())
        });
        let prepaid_refusal = if model_choice
            || selected
            || self.operations.marked_send_count != 0
            || records.iter().any(|record| {
                matches!(record, Record::RunStart(_))
                    || (indexed && record.selected_turn_queue_target().is_some())
                    || record_needs_prepaid_refusal(record)
            }) {
            self.check_queue_records_inner(records, physical_batch, records_before_batch)
                .await?
                .prepaid_refusal
        } else {
            self.check_billing_evidence_fold(records, records_before_batch, None, false)?;
            false
        };
        let private = model_choice || selected || prepaid_refusal;
        if private {
            self.check_account_waits(records)?;
        }
        Ok((private, prepaid_refusal))
    }

    pub(super) async fn fence_queue_records(
        &mut self,
        needed: QueueFeatures,
    ) -> Result<(), SessionError> {
        if needed.admission {
            self.require_record_feature(QUEUED_ADMISSION_FEATURE)
                .await?;
        }
        if needed.spend_retry {
            self.require_record_feature(SPEND_RETRY_FEATURE).await?;
        }
        if needed.selected_turn {
            self.require_record_feature(SELECTED_TURN_FEATURE).await?;
        }
        self.fence_prepaid_refusal_records(needed.prepaid_refusal)
            .await
    }

    fn check_billing_evidence_fold(
        &self,
        records: &[Record],
        records_before_batch: u64,
        last_refusal: Option<usize>,
        spend_mode_in_batch: bool,
    ) -> Result<(), SessionError> {
        use crate::fold::operations::FoldError;

        // The current run or an earlier record in the batch can set evidence or the mode that
        // constrains a later start, end or pause. The later record need not carry either field.
        let last_transition = if last_refusal.is_some()
            || self.operations.run.as_ref().is_some_and(Run::has_prepaid_transition_rules)
            || spend_mode_in_batch
                && records.iter().any(|record| {
                    matches!(record, Record::RunStart(start) if start.refuse_spend_limit.is_some())
                })
        {
            records.iter().rposition(|record| {
                matches!(record, Record::RunStart(_) | Record::RunEnd(_) | Record::Pause(_))
            })
        } else {
            None
        };
        let Some(last) = last_refusal.max(last_transition) else {
            return Ok(());
        };
        let exhausted = || {
            super::operations_fold_error(FoldError::PrepaidRefusal(
                "the marked batch exhausts the log sequence range",
            ))
        };
        let first = self
            .next_seq()
            .checked_add(records_before_batch)
            .ok_or_else(exhausted)?;
        // The encoder must also represent the cursor after the entire batch, not just its last
        // marked record.
        let next = first
            .checked_add(records.len() as u64)
            .ok_or_else(exhausted)?;
        let mut ledger = (first..next)
            .zip(&records[..=last])
            .filter(|(_, record)| record.stream() == crate::record::Stream::Ledger)
            .peekable();
        let (seq, record) = ledger
            .next()
            .expect("the checked record is a ledger record");
        // Transcript records take sequences but cannot change the run or its billing evidence.
        if ledger.peek().is_none() {
            return self
                .operations
                .check_prepaid_run_transitions(record)
                .and_then(|()| self.operations.check_prepaid_refusal(Some(seq), record))
                .map(|_| ())
                .map_err(super::operations_fold_error);
        }

        let mut staged = self.operations.clone();
        for (seq, record) in std::iter::once((seq, record)).chain(ledger) {
            match staged.apply_at(Some(seq), record) {
                Ok(()) => {}
                Err(
                    error @ (FoldError::PrepaidRefusal(_) | FoldError::PrepaidRefusalTransition(_)),
                ) => {
                    return Err(super::operations_fold_error(error));
                }
                // There is no state to check after a failed predecessor. Leave unrelated
                // failures to the existing append checks and write path.
                Err(_) => break,
            }
        }
        Ok(())
    }

    pub(super) async fn fence_prepaid_refusal_records(
        &mut self,
        needed: bool,
    ) -> Result<(), SessionError> {
        if needed {
            self.require_record_feature(PREPAID_REFUSAL_FEATURE).await?;
        }
        Ok(())
    }

    /// Validate before raising any format. Only queue order and membership can change a wait's
    /// eligibility, so stage the queue alone, and only through the last wait in the batch.
    pub(super) fn check_account_waits(&self, records: &[Record]) -> Result<bool, SessionError> {
        let mut staged = None;
        let mut from = 0;
        let mut needed = false;
        let invalid = |error| SessionError::AccountWaitRefused(AccountWaitRefusal::Invalid(error));
        for (index, record) in records.iter().enumerate() {
            match record {
                Record::QueuedSend(send) if send.wait_for_account.is_some() => {
                    send.validate_account_opt_in().map_err(invalid)?;
                    needed = true;
                }
                Record::AccountWait(wait) => {
                    wait.validate().map_err(invalid)?;
                    // Replay the prefix through the same queue fold as a real append. A lone
                    // wait needs no copy, and a batch with no wait needs no extra pass.
                    if from < index {
                        let queue = staged.get_or_insert_with(|| Operations {
                            queue: self.operations.queue.clone(),
                            spend_retry_count: self.operations.spend_retry_count,
                            marked_send_count: self.operations.marked_send_count,
                            ..Operations::default()
                        });
                        for earlier in &records[from..index] {
                            queue.apply_queue(earlier);
                        }
                    }
                    from = index + 1;
                    let state = staged.as_ref().unwrap_or(&self.operations);
                    if state.account_wait_entry(&wait.submission_id).is_none() {
                        return Err(SessionError::AccountWaitRefused(
                            AccountWaitRefusal::IneligibleSubmission,
                        ));
                    }
                    needed = true;
                }
                _ => {}
            }
        }
        Ok(needed)
    }

    pub(super) async fn fence_account_wait_records(
        &mut self,
        needed: bool,
    ) -> Result<(), SessionError> {
        if needed {
            self.require_record_feature(ACCOUNT_WAIT_FEATURE).await?;
        }
        Ok(())
    }

    /// Check each spending wait against the queue at its position in the batch. Clone and replay
    /// only when a wait has an earlier record to account for.
    pub(super) fn check_spend_check_waits(&self, records: &[Record]) -> Result<bool, SessionError> {
        let mut staged = None;
        let mut from = 0;
        let mut needed = false;
        for (index, record) in records.iter().enumerate() {
            let Record::SendWaiting(wait) = record else {
                continue;
            };
            if wait.reason != crate::record::SendWaitReason::SpendCheck {
                continue;
            }
            if from < index {
                let queue = staged.get_or_insert_with(|| Operations {
                    queue: self.operations.queue.clone(),
                    spend_retry_count: self.operations.spend_retry_count,
                    marked_send_count: self.operations.marked_send_count,
                    ..Operations::default()
                });
                for earlier in &records[from..index] {
                    queue.apply_queue(earlier);
                }
            }
            let state = staged.as_ref().unwrap_or(&self.operations);
            if state.spend_check_wait_entry(wait).is_none() {
                return Err(SessionError::SpendCheckWaitRefused {
                    submission_id: wait.submission_id.clone(),
                });
            }
            from = index;
            needed = true;
        }
        Ok(needed)
    }

    /// Check a mark against the saved pause and the physical append, not against nearby rows.
    pub(super) fn check_spend_resume(
        &self,
        records: &[Record],
        barrier: bool,
    ) -> Result<bool, SessionError> {
        use SessionError::SpendResumeRefused as Refused;

        let Some((at, (resumed, terminal))) = records
            .iter()
            .enumerate()
            .find_map(|(at, record)| Some((at, spend_resume_mark(record)?)))
        else {
            return Ok(false);
        };
        let (before, from_resume) = records.split_at(at);
        let after = &from_resume[1..];
        // A resume leaves the old pause reason in the fold, so the run must also not be going.
        if self.operations.run_going
            || !self.operations.run.as_ref().is_some_and(|run| {
                run.finished.is_none()
                    && !run.seeded
                    && run.run_id == resumed.run_id
                    && run.paused == Some(PauseReason::SpendLimit)
            })
        {
            return Err(Refused(
                "the resume has no saved spending pause for this run",
            ));
        }
        if before
            .iter()
            .chain(after)
            .any(|record| matches!(record, Record::RunStart(_) | Record::Resumed(_)))
        {
            return Err(Refused(
                "a marked resume cannot share its batch with a run start or another resume",
            ));
        }
        if before.iter().any(|record| {
            is_resume_step(record)
                || matches!(record, Record::Pause(_) | Record::RunEnd(_))
                || (terminal && is_dispatch_or_refusal(record))
        }) {
            return Err(Refused("an incompatible record precedes the marked resume"));
        }
        if !terminal {
            if after
                .iter()
                .any(|record| matches!(record, Record::RunEnd(_)))
            {
                return Err(Refused("a nonterminal resume batch cannot end a run"));
            }
            return Ok(true);
        }

        if !barrier {
            return Err(Refused("a terminal resume batch must be synced"));
        }
        let mut tail = after.iter();
        let end = loop {
            match tail.next() {
                Some(Record::RunEnd(end)) if end.run_id == resumed.run_id => break end,
                Some(Record::RunEnd(_)) => {
                    return Err(Refused("the terminal batch ends another run"))
                }
                Some(record) if is_resume_step(record) || is_dispatch_or_refusal(record) => {
                    return Err(Refused(
                        "an incompatible record follows the terminal resume",
                    ));
                }
                Some(_) => {}
                None => return Err(Refused("the terminal resume batch has no run end")),
            }
        };
        let trailing = tail.as_slice();
        // Cancellation may restate the turn immediately after its end. Any placement facts
        // follow that restatement and must name the ending run.
        let trailing = match trailing {
            [Record::TurnFacts(_), rest @ ..] if end.reason == RunFinishReason::Cancelled => rest,
            _ => trailing,
        };
        if !trailing.iter().all(|record| {
            matches!(record, Record::EntryFacts(facts) if facts.run_id.as_deref() == Some(resumed.run_id.as_str()))
        }) {
            return Err(Refused("an incompatible record follows the terminal run end"));
        }
        Ok(true)
    }

    /// Fence a run start whose frozen render config enables cycle guidance. Keep the floor
    /// in the session's authenticated head as well, so it travels with the session on a move.
    pub async fn require_cycle_guidance(&mut self) -> Result<(), SessionError> {
        self.require_record_feature(RECORD_FIELDS_FEATURE_V7).await
    }

    /// Fence a run start whose frozen render config holds a persistent-reasoning mode, the same
    /// way: the floor in the state root, and in the session's authenticated head.
    pub async fn require_persistent_reasoning(&mut self) -> Result<(), SessionError> {
        self.require_record_feature(PERSISTENT_REASONING_FEATURE)
            .await
    }

    /// Fence a marked Chat run before persisting its render config.
    pub async fn require_chat_arrival_order(&mut self) -> Result<(), SessionError> {
        self.require_record_feature(CHAT_ARRIVAL_ORDER_FEATURE)
            .await
    }

    /// Call before publishing a frozen service level, including a queued or saved plan choice.
    /// The feature is durable both in the state root and in the head that travels on a move.
    pub async fn require_logical_service_tier(&mut self) -> Result<(), SessionError> {
        self.require_record_feature(LOGICAL_SERVICE_TIER_FEATURE)
            .await
    }

    /// Fence the first saved held result before it can reach the ledger.
    #[doc(hidden)]
    pub async fn require_saved_held_result(&mut self) -> Result<(), SessionError> {
        self.require_record_feature(HARNESS_FREEZE_FEATURE).await
    }

    /// The formats that this session's head names once its chat was frozen for a move, sealed and
    /// exported, sorted. Before any of that is written, it adds what this build would write:
    /// - the freeze and the export: one record each;
    /// - the seal: a checkpoint of the state the session has now;
    /// - the end of a queued ordered send whose time has passed. A freeze writes it for every such
    ///   send, and which one that will be isn't known yet, so any ordered send in the queue counts;
    /// - the end of a queued send that waited in vain for the credential vault or a spending check,
    ///   in the same way.
    ///
    /// Reads nothing. What a run writes that goes on, or that a queued send starts, isn't known: a
    /// session that has such a run or send can name more afterwards.
    pub fn features_after_move(&self) -> Vec<String> {
        let operations = &self.operations;
        let mut names: std::collections::BTreeSet<&str> =
            self.head.features.iter().map(String::as_str).collect();
        names.extend([HARNESS_FREEZE_FEATURE, HARNESS_EXPORT_FEATURE]);
        names.extend(checkpoint_features(operations));
        let may_end = |pending: &crate::fold::operations::Pending| {
            pending.ordered
                || pending.first_refused_ms.is_some()
                || pending.first_spend_check_ms.is_some()
        };
        if operations.queue.iter().any(may_end) {
            names.insert(CATALOG_TRUST_FEATURE);
        }
        names.into_iter().map(str::to_owned).collect()
    }

    /// Fences an import into a session that starts after another one's messages. With
    /// `second_version`, a row of it has a member that only that version of the format knows.
    ///
    /// The head needs the names since its first such import, but a store copied to another state
    /// root can lack them there, so each import names them in the root again.
    pub(super) async fn require_import_features(
        &mut self,
        second_version: bool,
    ) -> Result<(), SessionError> {
        self.require_record_feature(SEALED_IMPORT_FEATURE).await?;
        if second_version || self.head.names(SEALED_IMPORT_FEATURE_V2) {
            self.require_record_feature(SEALED_IMPORT_FEATURE_V2)
                .await?;
        }
        Ok(())
    }

    pub(super) async fn require_record_feature(
        &mut self,
        required: &str,
    ) -> Result<(), SessionError> {
        if let Err(error) = self.backend.require_features(&[required]) {
            drop(self.payer_generation.take());
            return Err(error.into());
        }
        if self.head.features.iter().any(|feature| feature == required) {
            return Ok(());
        }
        // The same feature travels in the authenticated head of an agent-data export. Publish
        // it before the first record that needs it, keeping the current log and its offsets.
        let mut head = self.head.clone();
        mark_required(&mut head, required);
        self.version = payer_validity::guard_head_write(
            &mut self.payer_generation,
            &mut self.payer_head_uncertain,
            self.backend.write_head(
                &self.addr,
                &head::seal(&head, &self.key),
                Some(self.version),
                self.version + 1,
            ),
        )
        .await?;
        self.head = head;
        Ok(())
    }

    /// A cut retains the old ledger even when no guarded send remains. Fence it before writing
    /// the cut intent, including when a session was copied into a different root.
    pub(super) async fn fence_queue_cut(
        &mut self,
        records: &[(u64, Record)],
    ) -> Result<(), SessionError> {
        check_checkpoint_private_fields(&self.operations)?;
        if self.head.names(SELECTED_TURN_FEATURE)
            || records.iter().any(
                |(_, record)| matches!(record, Record::QueuedSend(send) if send.is_selected_turn()),
            )
        {
            self.require_record_feature(SELECTED_TURN_FEATURE).await?;
        }
        self.fence_prepaid_refusal_records(
            self.head.names(PREPAID_REFUSAL_FEATURE)
                || state_needs_prepaid_refusal(&self.operations)
                || records
                    .iter()
                    .any(|(_, record)| record_needs_prepaid_refusal(record)),
        )
        .await
    }

    pub(super) async fn fence_checkpoint(
        &mut self,
        state: &Operations,
        segment: SegmentFeatures,
    ) -> Result<(), SessionError> {
        check_checkpoint_private_fields(state)?;
        if let Some(run) = &state.run {
            crate::record::validate_removals(&run.removals, "Run.removals")
                .map_err(SessionError::InvalidToolRemovalFacts)?;
        }
        if let Some(plan) = &state.plan {
            for delivery in &plan.notes {
                crate::record::validate_plan_notes(delivery)
                    .map_err(SessionError::InvalidToolRemovalFacts)?;
            }
        }
        let mut needed = checkpoint_features(state);
        if segment.spend_check && !needed.contains(&SPEND_CHECK_WAIT_FEATURE) {
            needed.push(SPEND_CHECK_WAIT_FEATURE);
        }
        if segment.spending_unsettled && !needed.contains(&SPENDING_UNSETTLED_FEATURE) {
            needed.push(SPENDING_UNSETTLED_FEATURE);
        }
        if segment.spend_retry && !needed.contains(&SPEND_RETRY_FEATURE) {
            needed.push(SPEND_RETRY_FEATURE);
        }
        if segment.prepaid_refusal && !needed.contains(&PREPAID_REFUSAL_FEATURE) {
            needed.push(PREPAID_REFUSAL_FEATURE);
        }
        if segment.model_choice && !needed.contains(&MODEL_CHOICE_FEATURE) {
            needed.push(MODEL_CHOICE_FEATURE);
        }
        if segment.model_change && !needed.contains(&MODEL_CHANGE_FEATURE) {
            needed.push(MODEL_CHANGE_FEATURE);
        }
        if segment.key_search && !needed.contains(&KEY_SEARCH_FEATURE) {
            needed.push(KEY_SEARCH_FEATURE);
        }
        if segment.selected_turn && !needed.contains(&SELECTED_TURN_FEATURE) {
            needed.push(SELECTED_TURN_FEATURE);
        }
        if segment.step_spend && !needed.contains(&STEP_SPEND_QUESTION_FEATURE) {
            needed.push(STEP_SPEND_QUESTION_FEATURE);
        }
        // The state root names every format that the head does. It usually has them all already,
        // but the session can stand in another root than the one its records were written in.
        let named = self.head.features.iter().map(String::as_str);
        let all: Vec<&str> = named.chain(needed.iter().copied()).collect();
        self.backend.require_features(&all)?;
        // A checkpoint can have come from a head that did not name the hold format. Publish
        // that name in the current head before writing another checkpoint that needs it.
        if needed.contains(&SESSION_HOLD_FEATURE) && !self.head.names(SESSION_HOLD_FEATURE) {
            self.require_record_feature(SESSION_HOLD_FEATURE).await?;
        }
        if needed.contains(&QUEUED_ADMISSION_FEATURE) && !self.head.names(QUEUED_ADMISSION_FEATURE)
        {
            self.require_record_feature(QUEUED_ADMISSION_FEATURE)
                .await?;
        }
        if needed.contains(&SPEND_CHECK_WAIT_FEATURE) && !self.head.names(SPEND_CHECK_WAIT_FEATURE)
        {
            self.require_record_feature(SPEND_CHECK_WAIT_FEATURE)
                .await?;
        }
        if needed.contains(&SPEND_RETRY_FEATURE) && !self.head.names(SPEND_RETRY_FEATURE) {
            self.require_record_feature(SPEND_RETRY_FEATURE).await?;
        }
        if needed.contains(&MODEL_CHOICE_FEATURE) && !self.head.names(MODEL_CHOICE_FEATURE) {
            self.require_record_feature(MODEL_CHOICE_FEATURE).await?;
        }
        if needed.contains(&SELECTED_TURN_FEATURE) && !self.head.names(SELECTED_TURN_FEATURE) {
            self.require_record_feature(SELECTED_TURN_FEATURE).await?;
        }
        if needed.contains(&PREPAID_REFUSAL_FEATURE) && !self.head.names(PREPAID_REFUSAL_FEATURE) {
            self.require_record_feature(PREPAID_REFUSAL_FEATURE).await?;
        }
        if needed.contains(&BILLING_BINDING_FEATURE) && !self.head.names(BILLING_BINDING_FEATURE) {
            self.require_record_feature(BILLING_BINDING_FEATURE).await?;
        }
        if needed.contains(&STEP_SPEND_QUESTION_FEATURE)
            && !self.head.names(STEP_SPEND_QUESTION_FEATURE)
        {
            self.require_record_feature(STEP_SPEND_QUESTION_FEATURE)
                .await?;
        }
        if needed.contains(&MODEL_CHANGE_FEATURE) && !self.head.names(MODEL_CHANGE_FEATURE) {
            self.require_record_feature(MODEL_CHANGE_FEATURE).await?;
        }
        if needed.contains(&KEY_SEARCH_FEATURE) && !self.head.names(KEY_SEARCH_FEATURE) {
            self.require_record_feature(KEY_SEARCH_FEATURE).await?;
        }
        if needed.contains(&SPENDING_UNSETTLED_FEATURE)
            && !self.head.names(SPENDING_UNSETTLED_FEATURE)
        {
            self.require_record_feature(SPENDING_UNSETTLED_FEATURE)
                .await?;
        }
        for name in needed {
            mark_required(&mut self.head, name);
        }
        Ok(())
    }
}

mod step_spend_pair;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::{LocalBackend, MemoryBackend};
    use crate::codec::hex;
    use crate::head::SessionTriple;
    use crate::keys::{Cipher, DeploymentKey};
    use crate::record::queued_placement_tests::{checkpoint_operations, SECOND};
    use broca_records::floor::{read_floor, FEATURE_FLOOR_FILENAME, KNOWN_FEATURES};
    use serde_json::json;

    #[test]
    fn spend_mode_in_the_first_start_alone_requires_the_checkpoint_feature() {
        use crate::record::{RunEnd, RunStart};
        use broca_protocol::caller::RunFinishReason;

        let ordinary =
            RunStart::decode(b"\x12\x05first\x22\x06\x12\x01p\x22\x01m\x40\x01").unwrap();
        for mode in [None, Some(true)] {
            let first = RunStart {
                refuse_spend_limit: mode,
                ..ordinary.clone()
            };
            let latest = RunStart {
                run_id: "latest".into(),
                ..ordinary.clone()
            };
            let mut state = Operations::default();
            state.apply(&Record::RunStart(Box::new(first))).unwrap();
            state
                .apply(&Record::RunEnd(RunEnd {
                    run_id: "first".into(),
                    reason: RunFinishReason::Completed,
                    usage: None,
                    ts_ms: None,
                    retries_used: 0,
                    interrupt_reason: None,
                    error: None,
                }))
                .unwrap();
            state.apply(&Record::RunStart(Box::new(latest))).unwrap();

            let checkpoint = Checkpoint {
                covers_through: 3,
                next_seq: 4,
                conversation: Conversation::new(false),
                operational: state,
                transcript_base: None,
                ledger_base: Some(3),
                activity_ms: None,
                media: None,
            };
            let decoded = Checkpoint::decode(&checkpoint.encode()).unwrap();
            let state = &decoded.operational;
            let first = state.owner.first_start.as_ref().unwrap();
            let latest = state.run.as_ref().unwrap().start.as_ref().unwrap();
            assert_eq!(
                (first.run_id.as_str(), first.refuse_spend_limit),
                ("first", mode)
            );
            assert_eq!(
                (latest.run_id.as_str(), latest.refuse_spend_limit),
                ("latest", None)
            );
            assert!(state.queue.is_empty());
            assert_eq!(
                checkpoint_features(state).contains(&PREPAID_REFUSAL_FEATURE),
                mode.is_some(),
                "the checkpoint's first start alone determines whether it requires v30"
            );
        }
    }

    #[test]
    fn queued_placement_id_in_either_checkpoint_start_requires_the_queued_floor() {
        let legacy = checkpoint_operations(None, None);
        assert!(legacy.queue.is_empty());
        assert!(checkpoint_features(&legacy).is_empty());

        for state in [
            checkpoint_operations(Some(json!(SECOND)), None),
            checkpoint_operations(None, Some(json!(SECOND))),
        ] {
            assert!(state.queue.is_empty());
            assert_eq!(checkpoint_features(&state), [QUEUED_ADMISSION_FEATURE]);
        }
    }

    /// A session's files can stand in another state root than the one that named its formats, as
    /// after a restore by hand. The root names each of them again before the session is written
    /// anew there: without that, an older build could be started over the root.
    ///
    /// Both versions of `sealed-import` are missing here because a head may name them only when the
    /// session begins after another one's messages. The tests of archives check them with such a
    /// session.
    #[test]
    fn a_seal_names_every_format_of_the_session_in_its_state_root_again() {
        futures::executor::block_on(async {
            let names = KNOWN_FEATURES.iter().copied();
            let of_archives = [SEALED_IMPORT_FEATURE, SEALED_IMPORT_FEATURE_V2];
            for name in names.filter(|name| !of_archives.contains(name)) {
                let folder = format!("formats-{}", hex(&crate::keys::random_id().0));
                let folder = broca_test_support::scratch_root().join(folder);
                let (first, second) = (folder.join("first"), folder.join("second"));
                std::fs::create_dir_all(&second).unwrap();
                let addr = SessionAddr("5e55105e55105e55".into());
                let triple = SessionTriple {
                    project_root: "/synthetic".into(),
                    harness: "floor".into(),
                    session: "s1".into(),
                };
                let deployment = DeploymentKey::new(1, &[7; 32]).creating(Cipher::None);
                let store = LocalBackend::new(&first);
                let mut session =
                    Session::create(&store, addr.clone(), triple.clone(), &deployment, false)
                        .await
                        .unwrap();
                session.require_record_feature(name).await.unwrap();
                session.close().await.unwrap();

                let store = LocalBackend::for_state_root(&first, &second);
                let floor = || read_floor(&second.join(FEATURE_FLOOR_FILENAME)).unwrap();
                let view = Session::view(&store, addr.clone(), &triple, &deployment)
                    .await
                    .unwrap();
                assert!(view.head().names(name));
                drop(view);
                assert!(floor().is_empty(), "read-only open: {name}");
                let mut session = Session::load(store, addr, &triple, &deployment)
                    .await
                    .unwrap();
                let seal_root = if name == SELECTED_TURN_FEATURE {
                    // Opening this writer already raises the floor before it can rewrite the
                    // head. Give the seal a separate empty floor for the same session files,
                    // so the writer's earlier raise cannot satisfy the seal assertion.
                    assert_eq!(floor(), std::collections::BTreeSet::from([name.to_owned()]));
                    let seal_root = folder.join("seal");
                    std::fs::create_dir(&seal_root).unwrap();
                    session.backend = LocalBackend::for_state_root(&first, &seal_root);
                    seal_root
                } else {
                    assert!(floor().is_empty(), "writer open: {name}");
                    second
                };
                let floor = || read_floor(&seal_root.join(FEATURE_FLOOR_FILENAME)).unwrap();
                assert!(floor().is_empty(), "{name}");
                session.seal(None, 100).await.unwrap();
                assert!(floor().contains(name), "{name}: {:?}", floor());
                session.close().await.unwrap();
                std::fs::remove_dir_all(&folder).unwrap();
            }
        });
    }

    /// The first persistent-reasoning record raises the session's floor before it is written,
    /// so a build that can't read it refuses the session; an ordinary record raises nothing.
    #[test]
    fn a_persistent_reasoning_record_raises_the_floor_before_it_is_written() {
        futures::executor::block_on(async {
            let backend = MemoryBackend::default();
            let deployment = DeploymentKey::new(1, &[7; 32]).creating(Cipher::None);
            let mut session = Session::create(
                &backend,
                SessionAddr("5e55105e55105e55".into()),
                SessionTriple {
                    project_root: "/synthetic".into(),
                    harness: "floor".into(),
                    session: "s1".into(),
                },
                &deployment,
                false,
            )
            .await
            .unwrap();
            let has_v8 = |session: &Session<&MemoryBackend>| {
                session
                    .head()
                    .features
                    .iter()
                    .any(|feature| feature == PERSISTENT_REASONING_FEATURE)
            };
            session
                .append(
                    &[Record::Marker(crate::record::Marker {
                        view_version: 1,
                        first_kept_mid: "m".into(),
                        first_kept_ordinal: 0,
                        checkpoint: 0,
                        harness: None,
                        session: None,
                    })],
                    true,
                )
                .await
                .unwrap();
            assert!(!has_v8(&session));
            session
                .append(
                    &[Record::PersistentNote(crate::record::PersistentNote {
                        run_id: "r".into(),
                        anchor: 0,
                        kind: crate::record::PersistentNoteKind::ApiRenewal,
                        text: None,
                        at_ms: 1,
                    })],
                    true,
                )
                .await
                .unwrap();
            assert!(has_v8(&session));
        });
    }
}
