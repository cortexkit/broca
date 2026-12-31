//! A persistent-reasoning run's recorded notes (see `broca_provider::persistent_reasoning`): the
//! renewals, current-time reminders, instructions and budget messages it added to its requests,
//! each recorded as a `PersistentNote` before the first request that carried it. Every later
//! request of a run on the same route replays them where they were recorded, so a resumed run
//! sends the bytes it sent before.

use super::*;
use broca_provider::persistent_reasoning as persistent;
use broca_session_store::record::{PersistentNote, PersistentNoteKind};

/// The route a persistent run is on, read from its frozen render config.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Route {
    /// An OpenAI API key (the Responses family).
    Api,
    /// A ChatGPT sign-in (the ChatGPT Responses family).
    Chatgpt,
}

/// The route whose requests a note belongs to. Every note kind is written by one route only,
/// and only a run on that route renders it.
pub(crate) fn note_route(kind: PersistentNoteKind) -> Route {
    match kind {
        PersistentNoteKind::ApiRenewal => Route::Api,
        PersistentNoteKind::DeadlineRenewal
        | PersistentNoteKind::TimeReminder
        | PersistentNoteKind::ModeInstructions
        | PersistentNoteKind::TurnBudget => Route::Chatgpt,
    }
}

/// The run's frozen render config, when it is frozen with persistent reasoning.
fn persistent_frozen(admission: &Admission) -> Option<broca_provider::wire::FrozenRenderConfig> {
    admission
        .render_config
        .get(broca_provider::wire::FrozenRenderConfig::PERSISTENT_REASONING_MEMBER)?;
    serde_json::from_value(admission.render_config.as_ref().clone()).ok()
}

/// The route of `admission`'s run, when it runs in persistent mode; `None` for every other run.
pub(crate) fn run_route(admission: &Admission) -> Option<Route> {
    let frozen = persistent_frozen(admission)?;
    if persistent::api_deadline(&frozen).is_some() {
        Some(Route::Api)
    } else {
        persistent::chatgpt(&frozen).map(|_| Route::Chatgpt)
    }
}

/// Whether `admission`'s run was admitted with a persistent-reasoning mode, on either route.
pub(crate) fn holds_mode(admission: &Admission) -> bool {
    admission
        .render_config
        .get(broca_provider::wire::FrozenRenderConfig::PERSISTENT_REASONING_MEMBER)
        .is_some_and(|mode| !mode.is_null())
}

/// The input item a note sends.
pub fn note_item(note: &PersistentNote) -> serde_json::Value {
    match note.kind {
        PersistentNoteKind::ApiRenewal => persistent::api_renewal_item(persistent::API_DEADLINE),
        PersistentNoteKind::DeadlineRenewal
        | PersistentNoteKind::TimeReminder
        | PersistentNoteKind::ModeInstructions
        | PersistentNoteKind::TurnBudget => {
            persistent::developer_message(note.text.as_deref().unwrap_or_default())
        }
    }
}

/// A note the step about to start records before its request.
pub(crate) struct Due {
    kind: PersistentNoteKind,
    text: Option<String>,
    at_ms: u64,
}

/// The notes a persistent run's next request needs, decided at `now_ms` from what the session
/// recorded: an API-key run's deadline renewal, a ChatGPT run's time reminder and budget
/// renewal. Empty for every other run.
pub(crate) fn due<W: Writer>(writer: &W, admission: &Admission, now_ms: u64) -> Vec<Due> {
    let Some(frozen) = persistent_frozen(admission) else {
        return Vec::new();
    };
    if persistent::api_deadline(&frozen).is_some() {
        return api_due(writer, now_ms).into_iter().collect();
    }
    let Some(mode) = persistent::chatgpt(&frozen) else {
        return Vec::new();
    };
    let conversation = writer.conversation();
    let notes = &conversation.persistent_notes;
    let mut due = run_start_due(admission, mode, notes, now_ms);
    // The budget runs from this run's first budget message or latest renewal (a compaction cut
    // carries both forward), else from the run's start.
    let budget_start_ms = notes
        .iter()
        .rev()
        .find(|note| {
            note.run_id == admission.run_id
                && matches!(
                    note.kind,
                    PersistentNoteKind::TurnBudget | PersistentNoteKind::DeadlineRenewal
                )
        })
        .map_or(mode.budget_start_ms, |note| note.at_ms);
    // A context window without a reminder gets one, as Codex sends one into a new window.
    let last_reminder = notes
        .iter()
        .rev()
        .find(|note| note.kind == PersistentNoteKind::TimeReminder);
    due.extend(
        persistent::chatgpt_due(
            mode,
            budget_start_ms,
            last_reminder.map(|note| note.at_ms),
            now_ms,
        )
        .into_iter()
        .filter_map(|message| match message {
            // A request sent again before any new message (a retry at a new step) reuses the
            // reminder already in place rather than adding another.
            persistent::DueMessage::TimeReminder(_)
                if last_reminder.is_some_and(|note| note.anchor == conversation.placed) =>
            {
                None
            }
            persistent::DueMessage::TimeReminder(text) => Some(Due {
                kind: PersistentNoteKind::TimeReminder,
                text: Some(text),
                at_ms: now_ms,
            }),
            persistent::DueMessage::DeadlineRenewal(text) => Some(Due {
                kind: PersistentNoteKind::DeadlineRenewal,
                text: Some(text),
                at_ms: now_ms,
            }),
        }),
    );
    due
}

/// The notes a ChatGPT persistent run records before its first request, in Codex's order: the
/// `<persistent_mode>` instructions, when the session hasn't sent these instructions before
/// (with Codex's replacement notice when it sent others), then a fresh task budget, whose
/// deadline counts from the run's start. Empty once the run has recorded its budget. Empty
/// instructions send no `<persistent_mode>` message, as in Codex.
fn run_start_due(
    admission: &Admission,
    mode: &persistent::ChatgptPersistent,
    notes: &[PersistentNote],
    now_ms: u64,
) -> Vec<Due> {
    if notes
        .iter()
        .any(|note| note.run_id == admission.run_id && note.kind == PersistentNoteKind::TurnBudget)
    {
        return Vec::new();
    }
    let mut due = Vec::new();
    let sent = notes
        .iter()
        .rev()
        .find(|note| note.kind == PersistentNoteKind::ModeInstructions)
        .map(|note| note.text.as_deref().unwrap_or_default());
    let unchanged = sent.is_some_and(|text| {
        [false, true].iter().any(|replaces| {
            text == persistent::mode_instructions_text(&mode.instructions, *replaces)
        })
    });
    if !mode.instructions.is_empty() && !unchanged {
        due.push(Due {
            kind: PersistentNoteKind::ModeInstructions,
            text: Some(persistent::mode_instructions_text(
                &mode.instructions,
                sent.is_some(),
            )),
            at_ms: now_ms,
        });
    }
    due.push(Due {
        kind: PersistentNoteKind::TurnBudget,
        text: Some(persistent::turn_budget_text(
            &mode.turn_budget,
            mode.budget_start_ms,
        )),
        at_ms: mode.budget_start_ms,
    });
    due
}

/// The next request's prompt off the compaction contract, as the run loop builds it.
#[cfg(test)]
pub(crate) fn prompt_for_test<W: Writer>(
    writer: &W,
    admission: &Admission,
) -> Result<CallOptions, LoopError> {
    super::call_options(
        writer,
        admission,
        &Arc::new(Vec::new()),
        &Arc::new(RenderHistory::default()),
        &[],
        None,
        2,
        false,
        false,
        None,
        None,
        None,
    )
}

/// An API-key run's renewal: due when the request follows tool results and is sent at or after
/// the latest stored `reasoning_deadline` (which the conversation keeps across a compaction
/// cut), unless a renewal was already recorded after that deadline arrived. A deadline that
/// doesn't parse renews nothing: the provider then refuses the request or ends the reply, which
/// ends the run visibly instead of renewing on a guess.
fn api_due<W: Writer>(writer: &W, now_ms: u64) -> Option<Due> {
    let conversation = writer.conversation();
    conversation
        .newest()
        .filter(|message| message.role == broca_protocol::content::Role::Tool)?;
    let latest = conversation.latest_deadline.as_ref()?;
    let Some(deadline_ms) = latest
        .deadline
        .as_deref()
        .and_then(persistent::parse_rfc3339_ms)
    else {
        tracing::warn!(
            item_id = %latest.item_id,
            "persistent reasoning: the stored deadline does not parse; not renewing"
        );
        return None;
    };
    let renewed = conversation
        .persistent_notes
        .iter()
        .any(|note| note.kind == PersistentNoteKind::ApiRenewal && note.anchor >= latest.ordinal);
    (now_ms >= deadline_ms && !renewed).then_some(Due {
        kind: PersistentNoteKind::ApiRenewal,
        text: None,
        at_ms: now_ms,
    })
}

/// The notes step `step_id`'s start records, decided at `now_ms` right after the start's own
/// record. A step whose boundary runs again (a resumed pause during its request) writes a
/// second start; it already decided its notes at its first, recorded then or none, and reuses
/// that decision, so its request keeps its bytes however the clock moved: it records nothing
/// new.
pub(crate) async fn boundary_due<W: Writer>(
    writer: &W,
    admission: &Admission,
    step_id: u64,
    now_ms: u64,
) -> Result<Vec<Due>, LoopError> {
    if step_starts(writer, admission, step_id).await? > 1 {
        return Ok(Vec::new());
    }
    Ok(due(writer, admission, now_ms))
}

/// How many starts step `step_id` of a persistent run has recorded. Always 0 for any other
/// run, which records no notes.
async fn step_starts<W: Writer>(
    writer: &W,
    admission: &Admission,
    step_id: u64,
) -> Result<usize, LoopError> {
    if run_route(admission).is_none() {
        return Ok(0);
    }
    let mut records = writer.open_run_tail(&admission.run_id, 0).await?;
    if records.is_empty() {
        // The run's start may be behind a seal even when its latest steps are open.
        records = writer.open_log_records().await?;
    }
    Ok(records
        .iter()
        .filter(|(_, record)| {
            matches!(record, Record::StepStart(start)
                if start.run_id == admission.run_id && start.step_id == step_id)
        })
        .count())
}

/// Records `due` before the step's request, each note anchored after the newest message the
/// conversation has placed: what the step's start just placed included.
pub(crate) async fn record_due<W: Writer>(
    writer: &mut W,
    due: &[Due],
    run_id: &str,
) -> Result<(), LoopError> {
    if due.is_empty() {
        return Ok(());
    }
    let anchor = writer.conversation().placed;
    let records: Vec<Record> = due
        .iter()
        .map(|note| {
            Record::PersistentNote(PersistentNote {
                run_id: run_id.to_owned(),
                anchor,
                kind: note.kind,
                text: note.text.clone(),
                at_ms: note.at_ms,
            })
        })
        .collect();
    writer.append(&records, true).await?;
    Ok(())
}

/// Whether `admission`'s run serves the clock tools itself: a ChatGPT persistent run.
pub(crate) fn serves_clock(admission: &Admission) -> bool {
    admission
        .render_config
        .get(broca_provider::wire::FrozenRenderConfig::PERSISTENT_REASONING_MEMBER)
        .is_some()
        && serde_json::from_value::<broca_provider::wire::FrozenRenderConfig>(
            admission.render_config.as_ref().clone(),
        )
        .is_ok_and(|frozen| persistent::chatgpt(&frozen).is_some())
}

/// The intent of a new runner-owned sleep (`plan`), durable before the wait starts so a resume
/// sleeps only what is left. It names no module, schema or route: the clock never leaves the
/// runner.
pub(super) fn sleep_intent(
    (run_id, batch_id): (&str, &str),
    call: &ToolCall,
    (started_ms, wake_ms): (u64, u64),
    args_digest: &broca_session_store::codec::Digest,
    call_key: String,
) -> Record {
    Record::ToolIntent(broca_session_store::record::ToolIntent {
        run_id: run_id.into(),
        batch_id: batch_id.into(),
        tool_call_id: call.tool_call_id.clone(),
        tool_name: Some(call.tool_name.clone()),
        module_id: None,
        args_digest: *args_digest,
        args: None,
        call_key: Some(call_key),
        approval_digest: None,
        dispatched_at_ms: Some(started_ms),
        schema_pin: None,
        hooks: None,
        key_derived: None,
        tool_route: None,
        wake_at_ms: Some(wake_ms),
    })
}

/// Starts a new sleep at its turn: its intent, with the time it starts and the time it wakes
/// (`duration_ms` from now), is durable before the wait, so a resume sleeps only what is left.
/// `None` when the runner is shutting down: the sleep isn't started, and the resumed run starts
/// it.
async fn start_sleep<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    ids: (&str, &str),
    call: &ToolCall,
    duration_ms: u64,
) -> Result<Option<(u64, u64)>, LoopError> {
    if seams.stop.is_cancelled() {
        return Ok(None);
    }
    let digest = canonical(&call.input.parse()).map_err(LoopError::Parts)?.1;
    let keys = crate::call_key::CallKeys::for_writer(writer);
    let started_ms = (seams.now_ms)();
    let wake_ms = started_ms.saturating_add(duration_ms);
    writer
        .append_with(
            &mut |_, _, first_seq| {
                vec![sleep_intent(
                    ids,
                    call,
                    (started_ms, wake_ms),
                    &digest,
                    keys.at(first_seq),
                )]
            },
            true,
        )
        .await?;
    Ok(Some((started_ms, wake_ms)))
}

/// Runs a batch's runner-owned sleeps, in the message's order, once its other calls are in, and
/// answers each clock call that comes after a sleep once the sleeps before it end, reading the
/// time then. A new sleep starts at its turn, so sleeps in one reply follow each other, each
/// for its full length. Each answer is durable as soon as it is known. Returns `true` when the
/// runner's shutdown cut a sleep short, or came before one started: that sleep and every call
/// after it are left unanswered, for the run to pause and its resume to finish.
pub(super) async fn sleeps<W: Writer, P: broca_core::provider::Provider, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    (run_id, batch_id): (&str, &str),
    calls: &[ToolCall],
    plans: &[super::call_plan::CallPlan],
    read: &mut super::OrderedSendsRead,
) -> Result<bool, LoopError> {
    use super::call_plan::CallPlan;
    let mut slept = false;
    for (call, plan) in calls.iter().zip(plans) {
        let (result, outcome) = match plan {
            CallPlan::Sleep {
                started_ms,
                wake_ms,
                resumed,
            } => {
                slept = true;
                // A resumed sleep keeps the times its intent recorded; a new one starts now.
                let (started_ms, wake_ms) = if *resumed {
                    (*started_ms, *wake_ms)
                } else {
                    let duration_ms = wake_ms.saturating_sub(*started_ms);
                    match start_sleep(writer, seams, (run_id, batch_id), call, duration_ms).await? {
                        Some(times) => times,
                        None => return Ok(true),
                    }
                };
                let (result, end) = sleep(writer, seams, call, started_ms, wake_ms, read).await?;
                if end == SleepEnd::Restart {
                    return Ok(true);
                }
                let outcome = if end == SleepEnd::Stopped {
                    broca_session_store::record::CallOutcome::Interrupted
                } else {
                    broca_session_store::record::CallOutcome::Completed
                };
                (result, outcome)
            }
            // A clock call before every sleep was answered with the batch's start.
            CallPlan::Clock { result } if slept => {
                let mut result = result.clone();
                if call.tool_name == persistent::CURR_TIME_TOOL {
                    result.output = ToolOutput::Text {
                        text: persistent::current_time_sentence((seams.now_ms)()).into(),
                    };
                }
                (result, broca_session_store::record::CallOutcome::Completed)
            }
            _ => continue,
        };
        let mut answer = Vec::new();
        terminal_with_reason(
            &mut answer,
            run_id,
            batch_id,
            result,
            outcome,
            None,
            Some((seams.now_ms)()),
        );
        writer.append(&answer, true).await?;
    }
    Ok(false)
}

/// How often a sleep looks for new input.
const SLEEP_POLL: std::time::Duration = std::time::Duration::from_millis(250);

/// How a runner-owned sleep ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SleepEnd {
    /// It slept until its wake time.
    Completed,
    /// Input joined the run: a steer, or a queued send the run takes in before it ends.
    NewInput,
    /// The run was cancelled: a cancel or an interrupt asked for it, the only causes that trip
    /// the run's cancel signal.
    Stopped,
    /// The runner is shutting down (the run's stop signal). The sleep gets no answer: the run
    /// pauses for the restart, and its resume sleeps only what is left, as after a crash.
    Restart,
}

/// Whether input waits to join the running run: a steer, an interrupting send, a send promoted into
/// this run, or an ordered send whose list can be delivered at a step boundary
/// (`broca_core::delivery_order`). A plain queued send, or an ordered one that can only start a run,
/// waits for the run to end, so it doesn't wake a sleep.
async fn input_joins_run<W: Writer>(
    writer: &mut W,
    read: &mut super::OrderedSendsRead,
    now_ms: u64,
    system_possible: impl Fn(Option<&broca_protocol::Message>, bool) -> bool,
) -> Result<bool, LoopError> {
    let operations = writer.operations();
    if operations
        .run
        .as_ref()
        .is_some_and(|run| !run.pending_steers.is_empty())
    {
        return Ok(true);
    }
    if operations.has_spend_retries() {
        let ordered = super::ordered_sends::signal_ordered_sends(writer, read).await?;
        let operations = writer.operations();
        let run_id = operations
            .run
            .as_ref()
            .map_or("", |run| run.run_id.as_str());
        let (cut, actions) = super::step_deliveries(
            operations,
            writer.conversation(),
            &ordered,
            run_id,
            now_ms,
            system_possible,
        );
        let steers = actions.into_iter().any(|action| match action {
            // STEP on its own does not allow system-only templates to wake a sleep.
            super::StepSend::Deliver(delivery) => delivery
                .send
                .order
                .modes
                .contains(&broca_protocol::DeliveryMode::Steer),
            super::StepSend::End(_) => false,
        });
        // Interrupts keep their existing wake signal unless the boundary holds them back.
        return Ok(steers || interrupt_wakes(writer, Some((cut, now_ms))).await);
    }
    if interrupt_wakes(writer, None).await {
        return Ok(true);
    }
    let operations = writer.operations();
    let run = operations.run.as_ref();
    let run_id = run.map_or("", |run| run.run_id.as_str());
    if !operations
        .queue
        .iter()
        .any(|send| crate::inert::meets_boundary(send, run_id) && !send.expired_at(now_ms))
    {
        return Ok(false);
    }
    let ordered = super::ordered_sends::signal_ordered_sends(writer, read).await?;
    Ok(ordered.any(|send| {
        send.tier_matches
            && !send.order.expired_at(now_ms)
            && broca_core::delivery_order::choose_mode(
                &send.order,
                broca_core::delivery_order::Boundary::STEP,
                broca_core::delivery_order::appended_text(&send.input).is_some(),
            )
            .is_some()
    }))
}

async fn interrupt_wakes<W: Writer>(writer: &mut W, prefix: Option<(usize, u64)>) -> bool {
    use crate::inert::{guarded_or_missing, guarded_send};
    let queue = &writer.operations().queue;
    let mut candidates = queue
        .iter()
        .take(prefix.map_or(queue.len(), |(cut, _)| cut))
        .filter(|send| {
            send.interrupts()
                && !guarded_send(send)
                && prefix.is_none_or(|(_, now)| !send.expired_at(now) && send.spend_retry.is_none())
        });
    if !writer.names_refusal_mode() && !writer.names_selected_turn() {
        return candidates.next().is_some();
    }
    let ids: Vec<_> = candidates.map(|send| send.submission_id.clone()).collect();
    let watch = writer.watch_queue_boundary(&ids.iter().map(String::as_str).collect::<Vec<_>>());
    for id in ids {
        let Ok(answer) = writer.send_records(&id).await else {
            continue;
        };
        let Ok(records) = answer.records else {
            continue;
        };
        let current = Record::current_queued_offset(records.iter(), &id);
        if !guarded_or_missing(&records[current..])
            && watch.state().live.contains(&id)
            && writer
                .operations()
                .queue
                .iter()
                .any(|send| send.submission_id == id && send.interrupts() && !guarded_send(send))
        {
            return true;
        }
    }
    false
}

/// Runs a `clock.sleep` that started at `started_ms` until `wake_ms`, or until input joins the
/// run or the run stops, and gives its answer with the wall time it slept. A sleep resumed after
/// a restart waits only for what is left, and one already past its wake time answers at once,
/// whatever input waits.
async fn sleep<W: Writer, P: broca_core::provider::Provider, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    call: &ToolCall,
    started_ms: u64,
    wake_ms: u64,
    read: &mut super::OrderedSendsRead,
) -> Result<(broca_protocol::ToolResult, SleepEnd), LoopError> {
    let end = loop {
        writer.caught_up().await?;
        let now = (seams.now_ms)();
        if now >= wake_ms {
            break SleepEnd::Completed;
        }
        if seams.cancel.is_cancelled() {
            break SleepEnd::Stopped;
        }
        if input_joins_run(writer, read, now, |preceding, followed| {
            seams.provider.turn_system_possible(preceding, followed)
        })
        .await?
        {
            break SleepEnd::NewInput;
        }
        if seams.stop.is_cancelled() {
            break SleepEnd::Restart;
        }
        let wait = std::time::Duration::from_millis(wake_ms - now).min(SLEEP_POLL);
        tokio::select! {
            _ = tokio::time::sleep(wait) => {}
            _ = seams.cancel.cancelled() => {}
            _ = seams.stop.cancelled() => {}
        }
    };
    let elapsed_ms = (seams.now_ms)().saturating_sub(started_ms);
    let id = &call.tool_call_id;
    let result = match end {
        SleepEnd::Completed => sleep_result(id, persistent::sleep_output(elapsed_ms, false)),
        SleepEnd::NewInput => sleep_result(id, persistent::sleep_output(elapsed_ms, true)),
        SleepEnd::Stopped | SleepEnd::Restart => stopped_sleep(id, elapsed_ms),
    };
    Ok((result, end))
}

/// The answer of a sleep that the run's stop cut short after `elapsed_ms`.
pub(super) fn stopped_sleep(id: &ToolCallId, elapsed_ms: u64) -> ToolResult {
    sleep_result(id, persistent::sleep_stopped_output(elapsed_ms))
}

fn sleep_result(id: &ToolCallId, text: String) -> ToolResult {
    ToolResult {
        tool_call_id: id.clone(),
        output: ToolOutput::Text { text: text.into() },
        cut: None,
        provider_error_code: None,
        refused: false,
        is_error: false,
    }
}

/// `opts` with the session's recorded notes placed after the messages they follow. A session
/// without notes, or a run on a family that takes none, keeps `opts` as it is.
pub(crate) fn project<W: Writer>(
    writer: &W,
    admission: &Admission,
    opts: CallOptions,
) -> CallOptions {
    let conversation = writer.conversation();
    if conversation.persistent_notes.is_empty() {
        return opts;
    }
    // Only a persistent run renders notes, and only its own route's: after a rollback or a
    // switch to another route or an ordinary run, the notes stay out of the request.
    let Some(route) = run_route(admission) else {
        return opts;
    };
    let Some(family) = admission
        .render_config
        .get("family_id")
        .and_then(|family| serde_json::from_value(family.clone()).ok())
    else {
        return opts;
    };
    persistent::notes_view(
        &opts,
        conversation
            .persistent_notes
            .iter()
            .filter(|note| note_route(note.kind) == route)
            .map(|note| (note.anchor, note_item(note))),
        family,
    )
    .unwrap_or(opts)
}

#[cfg(test)]
mod tests {
    mod refusal_signals;

    #[tokio::test]
    async fn spend_retry_keeps_only_unbound_interrupt_wakes_in_the_surviving_prefix() {
        use crate::persistent_tests::{api_frozen, promoted_send, run_frozen, sleep_then_done};
        use broca_session_store::codec::{Raw, Value as _};
        use broca_session_store::record::{
            AccountQuestion, DeliveryOrdered, QueuedSpendRetry, Record,
        };

        for ordered in [false, true] {
            let mut ran = run_frozen(api_frozen(), sleep_then_done(1), Vec::new()).await;
            let id = "sub-fixture-run";
            let question = include_str!("../../../broca-session-store/src/record/account_question/account_question.golden.json");
            let question = AccountQuestion::read(Raw::Len(question.trim_end().as_bytes())).unwrap();
            let Record::QueuedSend(mut bound) = promoted_send(None, None).remove(0) else {
                unreachable!()
            };
            bound.request = None;
            bound.submission_id = id.into();
            bound.delivery = Some("interrupt".into());
            let mut records = Vec::new();
            if ordered {
                records.push(Record::DeliveryOrdered(DeliveryOrdered {
                    submission_id: id.into(),
                    order: serde_json::json!({"modes":["steer"]}),
                    sent_by: None,
                }));
            }
            records.extend([
                Record::QueuedSend(bound.clone()),
                Record::QueuedSpendRetry(
                    QueuedSpendRetry::new(id.into(), question, "saved choice".into(), 1, 10, 5)
                        .unwrap(),
                ),
            ]);
            ran.session.append(&records, true).await.unwrap();
            let mut read = super::super::OrderedSendsRead::for_run(&ran.admission);
            assert!(
                !super::input_joins_run(&mut ran.session, &mut read, 2, |_, _| false)
                    .await
                    .unwrap()
            );

            bound.submission_id = "sub-follower".into();
            ran.session
                .append(&[Record::QueuedSend(bound)], true)
                .await
                .unwrap();
            assert_eq!(
                super::input_joins_run(&mut ran.session, &mut read, 2, |_, _| false)
                    .await
                    .unwrap(),
                !ordered
            );
        }
    }

    /// A send that is promoted while the run sleeps ends the sleep. One promoted into an earlier
    /// run, or not at all, leaves it alone.
    #[tokio::test]
    async fn a_send_promoted_into_this_run_wakes_its_sleep() {
        use crate::persistent_tests::{api_frozen, promoted_send, run_frozen, sleep_then_done};
        let list = Some(&["idle_start"][..]);
        for (into, modes, wakes) in [
            (Some("persistent"), None, true),
            (Some("persistent"), list, true),
            (Some("earlier"), None, false),
            (Some("earlier"), list, false),
            (None, None, false),
        ] {
            let mut ran = run_frozen(api_frozen(), sleep_then_done(1), Vec::new()).await;
            let sent = promoted_send(modes, into);
            ran.session.append(&sent, true).await.unwrap();
            let mut read = super::super::OrderedSendsRead::for_run(&ran.admission);
            let joins = super::input_joins_run(&mut ran.session, &mut read, 1, |_, _| false).await;
            assert_eq!(joins.unwrap(), wakes, "{into:?} {modes:?}");
        }
    }

    #[test]
    fn a_resumed_sleep_keeps_the_start_and_wake_time_its_intent_recorded() {
        use super::super::call_plan::{clock_plan, CallPlan};
        use super::super::dispatch::Known;
        use broca_protocol::content::ToolCall;
        use broca_protocol::ToolCallId;
        use broca_provider::persistent_reasoning as persistent;
        let call = ToolCall {
            thought_signature: None,
            provider_state: None,
            tool_call_id: ToolCallId("c1".into()),
            tool_name: persistent::SLEEP_TOOL.into(),
            input: serde_json::json!({"duration_ms": 3_600_000}).into(),
        };
        let known = Known {
            id: ToolCallId("c1".into()),
            routed: false,
            key: Some("s:9".into()),
            held: None,
            held_sequential: false,
            args: None,
            sleep: Some((1_000, 61_000)),
        };
        // A resume plans the recorded sleep, never a new one from the model's duration.
        assert!(matches!(
            clock_plan(&call, std::slice::from_ref(&known), 50_000),
            Some(CallPlan::Sleep {
                started_ms: 1_000,
                wake_ms: 61_000,
                resumed: true
            })
        ));
    }

    /// A crash between a deadline-cut step's end and the run's end leaves the run to resume;
    /// the step's recorded terminal token ends it as the live path would have.
    #[tokio::test]
    async fn a_resume_after_a_crash_between_the_cut_step_and_the_run_end_ends_the_run() {
        use crate::persistent_tests::{api_frozen, finished, run_frozen};
        use broca_protocol::content::{ContentBlock, FinishReason};
        use broca_protocol::provider::{NormalizedEvent, ProviderControl};
        use broca_session_store::record::Record;
        let mut cut = finished(
            vec![ContentBlock::Text {
                text: "partial".into(),
            }],
            FinishReason::Other,
        );
        cut.insert(
            1,
            NormalizedEvent::Control(ProviderControl::StepFinished {
                step_id: broca_protocol::StepId(1),
                usage: Default::default(),
                finish_reason: FinishReason::Other,
                raw_finish_reason: Some("incomplete:reasoning_deadline_exceeded".into()),
                service_tier_used: None,
                speed_used: None,
                served_model: None,
                usage_iterations: None,
            }),
        );
        let frozen = api_frozen();
        let config = serde_json::to_value(&frozen).unwrap();
        let ran = run_frozen(frozen, vec![cut], Vec::new()).await;
        let records = ran.session.open_log_records().await.unwrap();
        let end = records
            .iter()
            .position(|(_, record)| matches!(record, Record::RunEnd(_)))
            .unwrap();
        // The session as the crash left it: everything before the run's end.
        let backend: &'static broca_session_store::backend::MemoryBackend =
            Box::leak(Box::default());
        let mut crashed = broca_session_store::session::Session::create(
            backend,
            broca_session_store::backend::SessionAddr("c4a5c4a5c4a5c4a5".into()),
            broca_session_store::head::SessionTriple {
                project_root: "/synthetic".into(),
                harness: "persistent".into(),
                session: "crashed".into(),
            },
            &broca_session_store::keys::DeploymentKey::new(1, &[7; 32])
                .creating(broca_session_store::keys::Cipher::None),
            false,
        )
        .await
        .unwrap();
        let before_end: Vec<Record> = records[..end]
            .iter()
            .filter(|(_, record)| !matches!(record, Record::WriterOpened(_)))
            .map(|(_, record)| record.clone())
            .collect();
        crashed.append(&before_end, true).await.unwrap();
        assert!(
            super::super::limits::resumed_reasoning_deadline(&crashed, &config)
                .await
                .unwrap()
        );
        // A run without the mode resumes as it always did.
        let plain = serde_json::to_value(broca_provider::families::openai_responses_frozen_config(
            "m",
        ))
        .unwrap();
        assert!(
            !super::super::limits::resumed_reasoning_deadline(&crashed, &plain)
                .await
                .unwrap()
        );
    }
}
