//! How a tool batch sends its calls and takes their answers: every call dispatched, in parallel
//! unless one must run alone, each answer appended as it arrives, and the batch paused when only
//! calls a provider holds are still waiting.

use super::*;
use broca_core::tool_plane::ToolOpenGuard;
use cortexkit_role_llm_runner::tool_routes::{ToolRoute, ToolRoutes};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};

mod step;

pub(super) fn route_facts(
    manifest: &ToolManifest,
    calls: &[ToolCall],
) -> HashMap<ToolCallId, ToolRoute> {
    if !manifest.has_routed_tools() {
        return HashMap::new();
    }
    let mut seen = std::collections::HashSet::new();
    calls
        .iter()
        .filter(|call| seen.insert(&call.tool_call_id))
        .filter_map(|call| {
            let fact = manifest.route_call(call).ok()??.fact?;
            Some((call.tool_call_id.clone(), fact))
        })
        .collect()
}

pub(super) fn original_input<'a>(
    manifest: &ToolManifest,
    planned: &'a [ToolCall],
    call: &ToolCall,
) -> Option<&'a broca_protocol::json::Json> {
    let same_id = |other: &&ToolCall| other.tool_call_id == call.tool_call_id;
    let call = if manifest.tool_routes(&call.tool_name).is_some() {
        // The first occurrence owns dispatch. A duplicate can happen to equal the stripped input.
        planned.iter().find(same_id)
    } else {
        // Preserve the existing record bytes for tools without a routing argument.
        planned.iter().rev().find(same_id)
    }?;
    Some(&call.input)
}

/// The open batch's calls that already have intents and are still to be answered: a call a
/// provider holds, with its held reply, a call queued behind one, never sent, and a runner-owned
/// sleep that a resume finishes.
pub(super) fn known_calls<W: Writer>(writer: &W) -> Vec<Known> {
    let Some(batch) = run_state(writer).open_batch.as_ref() else {
        return Vec::new();
    };
    (0..batch.calls.len())
        .filter(|position| {
            matches!(
                batch.state(*position),
                CallState::ProviderHeld | CallState::HeldSuccessor | CallState::Sleeping
            )
        })
        .map(|position| Known {
            sleep: batch.sleep(position),
            id: batch.id(position).clone(),
            routed: batch.calls[position].routed,
            key: batch.key(position).map(str::to_owned),
            held_sequential: batch.calls[position].held == Some(true),
            args: batch.args(position).map(broca_protocol::json::Json::parse),
            held: batch.held_reply(position).map(|held| ProviderHeldReply {
                tool_call_id: held.tool_call_id.clone(),
                call_key: held.call_key.clone(),
                module: held.module.clone(),
                reason: held.reason.clone(),
                detail_digest: held.detail_digest.clone(),
            }),
        })
        .collect()
}

/// A call of a batch that already has an intent, from before the run paused or crashed: its
/// recorded key still names it. A held call takes its answer without being sent again.
pub(crate) struct Known {
    pub id: ToolCallId,
    pub routed: bool,
    pub key: Option<String>,
    pub held: Option<ProviderHeldReply>,
    /// The provider held it while its batch ran one call at a time (`ToolHeld::sequential`), so
    /// the calls after it wait for its result.
    pub held_sequential: bool,
    /// The input its intent recorded when a hook, an approval or a routing selection changed the
    /// model's call; sent instead of the model's.
    pub args: Option<serde_json::Value>,
    /// A runner-owned sleep that started: when it started and when it wakes.
    pub sleep: Option<(u64, u64)>,
}

/// A resumed successor may send for the first time, but only to the module its intent named.
pub(super) async fn recorded_targets<W: Writer>(
    writer: &W,
    known: &[Known],
    route_facts: &HashMap<ToolCallId, ToolRoute>,
    batch_refused: bool,
    may_have_routed_intents: bool,
) -> Result<HashMap<ToolCallId, Option<String>>, LoopError> {
    let mut targets = HashMap::new();
    for entry in known.iter().filter(|entry| entry.held.is_none()) {
        let verifiable = !batch_refused && route_facts.contains_key(&entry.id);
        let intent = match &entry.key {
            Some(key)
                if (entry.routed && verifiable) || (!entry.routed && may_have_routed_intents) =>
            {
                writer.tool_intent(key).await?
            }
            _ => None,
        };
        if entry.routed
            || intent
                .as_ref()
                .is_some_and(|intent| intent.tool_route.is_some())
        {
            // The fact can be missing on a damaged or older setup; that never authorizes
            // falling back to the caller's default provider.
            let target = if verifiable {
                intent.and_then(|intent| intent.module_id)
            } else {
                None
            };
            targets.insert(entry.id.clone(), target);
        }
    }
    Ok(targets)
}

#[tokio::test]
async fn tool_routes_durable_provenance_without_a_rebuilt_fact_blocks_resume() {
    use broca_session_store::{
        backend::{MemoryBackend, SessionAddr},
        head::SessionTriple,
        keys::{Cipher, DeploymentKey},
        session::Session,
    };
    let key = DeploymentKey::new(1, &[4; 32]).creating(Cipher::None);
    let writer = Session::create(
        MemoryBackend::default(),
        SessionAddr("0123456789abcdef".into()),
        SessionTriple {
            project_root: "/project".into(),
            harness: "test".into(),
            session: "resume".into(),
        },
        &key,
        false,
    )
    .await
    .unwrap();
    let known = Known {
        id: ToolCallId("successor".into()),
        routed: true,
        key: Some("lineage:2".into()),
        held: None,
        held_sequential: false,
        args: None,
        sleep: None,
    };
    let targets = recorded_targets(&writer, &[known], &HashMap::new(), false, false)
        .await
        .unwrap();
    assert_eq!(targets.get(&ToolCallId("successor".into())), Some(&None));
}

pub(super) fn tool_open_guard<P, T>(seams: &Seams<'_, P, T>) -> ToolOpenGuard {
    ToolOpenGuard::new(Some(&seams.cancel), Some(&seams.stop))
        .with_accepting_drain(seams.accepting_drain.as_ref())
        .with_steer_yields(seams.steer_yields.clone())
}

/// The guard a run task enters an already-started step with. A step entered again after an
/// account move keeps the baseline its start took. A step this task resumes took its pending
/// steers in an earlier task, so every steer this task counts is undelivered.
pub(super) fn entry_guard<P, T>(
    seams: &Seams<'_, P, T>,
    reentry: Option<&crate::account_move::Reentry>,
) -> ToolOpenGuard {
    match reentry {
        Some(entering) => tool_open_guard(seams).with_release_baseline(entering.release_baseline),
        None => tool_open_guard(seams).at_resumed_step(),
    }
}

/// A held reply on its way to the batch's writer, with where to say it's durable.
type HeldRequest = (ProviderHeldReply, oneshot::Sender<Result<(), String>>);

/// The held-reply recorder the loop hands the plane. The plane's dispatch future runs while
/// the batch driver owns the writer, so the recorder doesn't write: it asks the driver to
/// append the held record durably and waits for the answer.
struct HeldChannel {
    requests: futures::channel::mpsc::UnboundedSender<HeldRequest>,
}

#[async_trait::async_trait]
impl ProviderHeldRecorder for HeldChannel {
    async fn sync_held(&self, reply: &ProviderHeldReply) -> Result<(), String> {
        let (answer, answered) = oneshot::channel();
        self.requests
            .unbounded_send((reply.clone(), answer))
            .map_err(|_| "the batch no longer takes held replies".to_string())?;
        answered
            .await
            .map_err(|_| "the batch stopped before the held reply was durable".to_string())?
    }
}

/// What a batch's dispatch works from.
pub(super) struct DispatchPlan<'p> {
    pub(super) ctx: &'p BatchCtx,
    pub(super) calls: &'p [ToolCall],
    pub(super) keys: &'p [(ToolCallId, String)],
    pub(super) route_facts: &'p HashMap<ToolCallId, ToolRoute>,
    pub(super) recorded_targets: &'p HashMap<ToolCallId, Option<String>>,
    /// Per call, in order: the provider's held reply when the call was held before the run
    /// paused; that call takes its saved result or waits for its late result, never sends again.
    pub(super) held: &'p [Option<&'p ProviderHeldReply>],
    /// If registering the group failed, new calls cannot be sent safely.
    pub(super) registration_error: Option<&'p str>,
    /// Why the run's scope was given up when the batch opened, if it was.
    pub(super) scope_end: Option<String>,
    pub(super) guard: &'p ToolOpenGuard,
    pub(super) batch_id: &'p str,
    pub(super) run_id: &'p str,
    pub(super) sequential: bool,
    pub(super) hooks: Option<&'p broca_core::hooks::HookRuntime<'p>>,
    /// Saves the whole text of a result that is cut, when a tool of the plan can open it.
    pub(super) saver: Option<broca_core::saved_output::OutputSaver>,
    pub(super) step_id: u64,
    /// Tells the compaction provider once a held call's result is durable.
    pub(super) changes: Option<&'p crate::compaction::Changes<'p>>,
}

impl DispatchPlan<'_> {
    fn selected_target(&self, id: &ToolCallId) -> bool {
        self.route_facts.contains_key(id) || self.recorded_targets.contains_key(id)
    }
}

/// How a batch's dispatch ended. A paused batch reports which calls still need an answer.
pub(super) enum Dispatched {
    /// Every call answered. Providers are asked to withdraw any closed holds once the run ends.
    All {
        closed: Vec<ProviderHeldReply>,
        scope_end: Option<String>,
    },
    /// Only calls a provider holds were still waiting.
    Held(Vec<bool>),
}

/// Dispatches every call, in parallel unless one of them must run alone, and collects their
/// answers:
/// - each call carries its key and the batch's held-reply recorder; a held reply is appended,
///   durably, while the other calls keep running;
/// - every call's answer is appended as soon as it arrives, so a reader sees it while the
///   batch's other calls still run; a held or handed-back call's answer durably, before any call
///   queued behind it is sent, and the plane is then told it's durable;
/// - an unknown outcome closes just that call; other calls still run or wait for their answers;
/// - when every call still running is held and still waiting for its provider's answer, the
///   dispatch stops and the run pauses. A held call whose answer is in is only finishing local
///   work (its media check and post-tool hooks), and is awaited as any call is.
pub(super) async fn dispatch_all<W: Writer, P, T: ToolPlane>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    plan: &DispatchPlan<'_>,
) -> Result<Dispatched, LoopError> {
    use futures::stream::FuturesUnordered;
    let positions = step::Positions::read(writer, plan.recorded_targets).await?;
    let positions = positions.as_ref();
    let calls = plan.calls;
    let (requests, mut held_requests) = futures::channel::mpsc::unbounded::<HeldRequest>();
    let recorder = HeldChannel { requests };
    let recorder = &recorder;
    let key_of = |call: &ToolCall| {
        plan.keys
            .iter()
            .find(|(id, _)| *id == call.tool_call_id)
            .map(|(_, key)| key.as_str())
            .expect("every dispatched call has an intent with a key")
    };
    let mut open_held: Vec<ToolCallId> = calls
        .iter()
        .zip(plan.held)
        .filter(|(_, held)| held.is_some())
        .map(|(call, _)| call.tool_call_id.clone())
        .collect();
    let mut settled = vec![false; calls.len()];
    // Per call, whether its provider has answered: its dispatch or its held wait returned, so
    // what is left of its job is local work. Pausing then would drop an answer already taken
    // from the provider, with nothing left to resume the run for it.
    let returned: Vec<AtomicBool> = calls.iter().map(|_| AtomicBool::new(false)).collect();
    let returned = &returned;
    let still_waiting = |id: &ToolCallId| {
        calls
            .iter()
            .position(|call| call.tool_call_id == *id)
            .is_some_and(|index| !returned[index].load(Ordering::Relaxed))
    };
    let mut jobs = FuturesUnordered::new();
    // Per call, what stops its job: a held call a cancel closes must not keep its batch waiting
    // on a provider that may never answer, as the calls queued behind it would.
    let mut aborts: Vec<Option<futures::future::AbortHandle>> =
        calls.iter().map(|_| None).collect();
    let mut next = 0;
    let mut closed: Vec<ProviderHeldReply> = Vec::new();
    let mut scope_end = plan.scope_end.clone();
    // Whether the held calls' answers that were already in have been taken since the scope ended.
    let mut answers_taken = false;
    loop {
        // A cancel or a dead scope closes a hold that still has no answer. Calls already
        // answering finish as usual. Providers are asked to withdraw the holds a cancel closed
        // after the run's end is durable, and those a dead scope closed at once.
        let cancelled = seams.cancel.is_cancelled();
        if (cancelled || answers_taken) && !open_held.is_empty() {
            answers_taken = false;
            let (waiting, answered_held): (Vec<_>, Vec<_>) = std::mem::take(&mut open_held)
                .into_iter()
                .partition(|id| still_waiting(id));
            open_held = answered_held;
            for id in waiting {
                let index = calls
                    .iter()
                    .position(|call| call.tool_call_id == id)
                    .expect("a held call is one of the batch's");
                let ended_scope = scope_end.as_ref().filter(|_| !cancelled);
                let (result, outcome, code) = match ended_scope {
                    Some(reason) => (
                        broca_core::tool_results::live_outcome_unknown_result(
                            &id,
                            &format!(
                                "the run's scope ended while the provider held the call ({reason})"
                            ),
                        ),
                        CallOutcome::Unknown,
                        cortexkit_role_llm_runner::errors::tool_result_reasons::OUTCOME_UNKNOWN,
                    ),
                    None => held_close_result(&id, RunFinishReason::Cancelled),
                };
                let mut records = Vec::new();
                terminal_with_reason(
                    &mut records,
                    plan.run_id,
                    plan.batch_id,
                    result.clone(),
                    outcome,
                    Some(code.into()),
                    Some((seams.now_ms)()),
                );
                writer.append(&records, true).await?;
                if let Some(positions) = positions {
                    positions.terminal(writer, plan.batch_id, &id, outcome);
                }
                if let Some(lifecycle) = seams.held {
                    lifecycle.terminal_synced(plan.ctx, &id).await;
                }
                let reply = held_reply_of(writer, plan, &id);
                if let (Some(lifecycle), Some(_)) = (seams.held, ended_scope) {
                    // A crash between the terminal above and this leaves the provider unasked: it
                    // works on until its own limit. Nothing is lost here, since the call takes no
                    // result any more.
                    let _ = lifecycle.withdraw_after_scope_end(&reply).await;
                }
                closed.push(reply);
                settled[index] = true;
                if let Some(abort) = aborts[index].take() {
                    abort.abort();
                }
            }
        }
        while next < calls.len() && (!plan.sequential || jobs.is_empty()) {
            let index = next;
            next += 1;
            if settled[index] {
                continue;
            }
            let call = &calls[index];
            let held = plan.held[index];
            let scope_end = scope_end.clone();
            let key = key_of(call);
            let saved = match held {
                Some(reply) => saved_held_answer(writer, plan, call, reply, key)?,
                None => None,
            };
            let (job, abort) = futures::future::abortable(async move {
                if let Some(reply) = held {
                    let answer = match (saved, seams.held) {
                        (Some(SavedAnswer::Settled(settled)), _) => {
                            returned[index].store(true, Ordering::Relaxed);
                            return settled_answer(plan, call, *settled);
                        }
                        (Some(SavedAnswer::Uncut(saved)), _) => DispatchResult::Completed(saved),
                        (None, Some(lifecycle)) => lifecycle.wait(plan.ctx, call, reply).await,
                        (None, None) => std::future::pending().await,
                    };
                    returned[index].store(true, Ordering::Relaxed);
                    answered(plan, call, key, checked(plan.ctx, answer)).await
                } else if let Some(reason) = scope_end {
                    answered(
                        plan,
                        call,
                        key,
                        DispatchResult::ScopeDrained {
                            reason,
                            sent: false,
                        },
                    )
                    .await
                } else if let Some(error) = spend_limit::linked::local_error(seams) {
                    answered(
                        plan,
                        call,
                        key,
                        DispatchResult::NotSent {
                            reason: error.provider_code.unwrap_or(error.message),
                        },
                    )
                    .await
                } else if let Some(reason) = plan.registration_error {
                    answered(
                        plan,
                        call,
                        key,
                        DispatchResult::NotSent {
                            reason: reason.into(),
                        },
                    )
                    .await
                } else {
                    dispatch_one(
                        seams.tools,
                        plan,
                        call,
                        key,
                        recorder,
                        &returned[index],
                        positions,
                    )
                    .await
                }
            });
            aborts[index] = Some(abort);
            jobs.push(async move { (index, job.await.ok()) });
        }
        if settled.iter().all(|&done| done) {
            return Ok(Dispatched::All { closed, scope_end });
        }
        if scope_end.is_some() && open_held.iter().any(&still_waiting) {
            // The scope ended while providers hold calls. A result that came in meanwhile is
            // stored; the holds without one are closed above.
            match futures::FutureExt::now_or_never(jobs.next()) {
                Some(Some((index, Some(answer)))) if !settled[index] => {
                    settle(
                        writer,
                        seams,
                        plan,
                        &mut open_held,
                        index,
                        answer,
                        positions,
                    )
                    .await?;
                    settled[index] = true;
                }
                Some(Some(_)) => {}
                _ => answers_taken = true,
            }
            continue;
        }
        if !open_held.is_empty() && jobs.len() == open_held.len() {
            // Only held calls wait. Anything already answered is taken first, then the run pauses.
            if let Some(Some((index, answer))) = futures::FutureExt::now_or_never(jobs.next()) {
                let Some(answer) = answer else {
                    continue;
                };
                let ended = settle(
                    writer,
                    seams,
                    plan,
                    &mut open_held,
                    index,
                    answer,
                    positions,
                )
                .await?;
                scope_end = scope_end.or(ended);
                settled[index] = true;
                continue;
            }
            // The run pauses only while every call left still waits for its provider: a held
            // call whose answer is in is waited for below, as any call is.
            if open_held.iter().all(&still_waiting) {
                // A cancel that came in meanwhile closes the held calls instead of pausing on
                // them.
                if seams.cancel.is_cancelled() {
                    continue;
                }
                return Ok(Dispatched::Held(settled));
            }
        }
        // While a provider holds a call still waiting for its answer, a cancel also wakes the
        // dispatch, to close it.
        let hold_open = open_held.iter().any(&still_waiting);
        let cancel = async {
            if !hold_open {
                std::future::pending::<()>().await;
            }
            seams.cancel.cancelled().await;
        };
        let cancel = std::pin::pin!(cancel);
        let woke = futures::future::select(
            futures::future::select(jobs.next(), held_requests.next()),
            cancel,
        )
        .await;
        let futures::future::Either::Left((woke, _)) = woke else {
            continue;
        };
        match woke {
            futures::future::Either::Left((Some((index, answer)), _)) => {
                // A held call a cancel already closed: its late answer, or its job's end once
                // stopped, is ignored.
                let Some(answer) = answer.filter(|_| !settled[index]) else {
                    continue;
                };
                let ended = settle(
                    writer,
                    seams,
                    plan,
                    &mut open_held,
                    index,
                    answer,
                    positions,
                )
                .await?;
                scope_end = scope_end.or(ended);
                settled[index] = true;
            }
            futures::future::Either::Left((None, _)) => {
                unreachable!("jobs run until every call has an answer")
            }
            futures::future::Either::Right((Some((reply, answered)), _)) => {
                let record = Record::ToolHeld(ToolHeld {
                    batch_id: plan.batch_id.into(),
                    tool_call_id: reply.tool_call_id.clone(),
                    call_key: reply.call_key.clone(),
                    module: reply.module.clone(),
                    reason: reply.reason.clone(),
                    detail_digest: reply.detail_digest.clone(),
                    held_at_ms: (seams.now_ms)(),
                    sequential: plan.sequential,
                });
                let durable = writer
                    .append(&[record], true)
                    .await
                    .map(|_| ())
                    .map_err(|error| format!("{error:?}"));
                if durable.is_ok() {
                    open_held.push(reply.tool_call_id.clone());
                }
                let _ = answered.send(durable);
            }
            futures::future::Either::Right((None, _)) => {
                unreachable!("the recorder lives as long as the dispatches")
            }
        }
    }
}

pub(super) const FROZEN_HELD_RESUME: LoopError =
    LoopError::Unsupported("resuming a frozen run with a saved held result");

/// A late result that was saved while the chat was held or frozen.
enum SavedAnswer {
    /// Its post-tool processing was done before saving, so it is taken as it is.
    Settled(Box<HarnessHeldResult>),
    /// No hook was asked: none is subscribed, or an older build saved it.
    Uncut(UncutResult),
}

/// The outcome of a call whose saved result has been through its hooks and the cut.
fn settled_answer(plan: &DispatchPlan<'_>, call: &ToolCall, saved: HarnessHeldResult) -> Resolved {
    let hooked = saved.hooked.unwrap_or_default();
    let mut resolved = Resolved {
        saved_media: saved.media,
        reason: hooked.reason,
        hooks: hooked.hooks.map(|hooks| hooks.parse()),
        ..(saved.result, CallOutcome::Completed).into()
    };
    if let Some(fact) = plan
        .route_facts
        .get(&call.tool_call_id)
        .filter(|_| hooked.unanswered != Some(true))
    {
        append_route_part(&mut resolved.result, fact);
    }
    resolved
}

/// Takes an owned copy only for a saved answer, so the job can run its hooks without borrowing
/// the writer or increasing the size of every job by a result. The ordinary outcome removes the
/// saved result from the ledger state; merely starting the job leaves it available after a crash.
fn saved_held_answer<W: Writer>(
    writer: &W,
    plan: &DispatchPlan<'_>,
    call: &ToolCall,
    reply: &ProviderHeldReply,
    key: &str,
) -> Result<Option<SavedAnswer>, LoopError> {
    let run = run_state(writer);
    let Some(batch) = run.open_batch.as_ref() else {
        return Ok(None);
    };
    // Only the first occurrence of a repeated call ID can have been sent.
    let saved = (0..batch.calls.len())
        .find(|&position| batch.id(position) == &call.tool_call_id)
        .and_then(|position| batch.saved_held_result(position));
    let Some(saved) = saved else {
        return Ok(None);
    };
    if crate::freeze::keeps_run(writer.operations()) && !writer.started_unfrozen() {
        return Err(FROZEN_HELD_RESUME);
    }
    if saved.run_id != plan.run_id
        || saved.batch_id != plan.batch_id
        || saved.tool_call_id != call.tool_call_id
        || saved.tool_call_id != reply.tool_call_id
        || saved.module != reply.module
        || saved.call_key != reply.call_key
        || saved.call_key != key
        || saved.result.tool_call_id != call.tool_call_id
    {
        return Err(LoopError::Unsupported(
            "a saved held result that does not match the resumed call",
        ));
    }
    Ok(Some(if saved.hooked.is_some() {
        SavedAnswer::Settled(Box::new(saved.clone()))
    } else {
        SavedAnswer::Uncut(saved.result.clone().into())
    }))
}

/// Takes call `index`'s answer. A held call's answer is appended durably at once, and the plane
/// told so, before any call behind it is sent.
async fn settle<W: Writer, P, T: ToolPlane>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    plan: &DispatchPlan<'_>,
    open_held: &mut Vec<ToolCallId>,
    index: usize,
    resolved: Resolved,
    positions: Option<&step::Positions>,
) -> Result<Option<String>, LoopError> {
    let Resolved {
        result,
        saved_media,
        outcome,
        reason,
        scope_end,
        detail,
        hooks,
        taken_out: _,
        yielded_by,
    } = resolved;
    let id = plan.calls[index].tool_call_id.clone();
    let intent_key = (outcome == CallOutcome::NotDispatched && plan.selected_target(&id))
        .then(|| {
            plan.keys
                .iter()
                .find(|(call, _)| call == &id)
                .map(|(_, key)| key.clone())
        })
        .flatten();
    // A handed-back call is durable at once too, naming its provider: from then on the
    // provider's terminal for it is a notice, even across a crash before the batch ends.
    let yielded = yielded_by.is_some();
    let durable = open_held.contains(&id) || yielded;
    if durable {
        let mut records = Vec::new();
        terminal_with_reason(
            &mut records,
            plan.run_id,
            plan.batch_id,
            result,
            outcome,
            reason,
            Some((seams.now_ms)()),
        );
        if let [Record::ToolReply(reply), Record::ToolOutcome(record)] = records.as_mut_slice() {
            reply.media = saved_media;
            record.hooks = hooks.map(Into::into);
            record.detail = detail.map(Into::into);
            record.yielded_by = yielded_by.clone();
            record.unsent_intent_key = intent_key;
        }
        writer.append(&records, true).await?;
        if let Some(positions) = positions {
            positions.terminal(writer, plan.batch_id, &id, outcome);
        }
        open_held.retain(|held| *held != id);
        if let Some(changes) = plan.changes {
            changes.tell(writer, seams).await;
        }
        if let Some(lifecycle) = seams.held {
            match &yielded_by {
                // The provider still owes the handed-back call its own terminal, which arrives
                // on the provider's late-results feed; a handed-back call was never in a
                // waiting slot, so there is nothing to release.
                Some(carrier) => lifecycle.yielded_synced(plan.ctx, carrier).await,
                None => lifecycle.terminal_synced(plan.ctx, &id).await,
            }
        }
    } else {
        // Written and synced now: a reader sees it while the batch's other calls run (a `say` by a
        // long `bash`), and a crash can't lose a result a reader saw, which would make it unknown.
        // The next request still lists the batch's results in the order its calls were planned.
        let mut records = Vec::new();
        terminal_with_reason(
            &mut records,
            plan.run_id,
            plan.batch_id,
            result,
            outcome,
            reason,
            Some((seams.now_ms)()),
        );
        if let Some(Record::ToolOutcome(record)) = records.last_mut() {
            record.hooks = hooks.map(Into::into);
            record.detail = detail.map(Into::into);
            record.unsent_intent_key = intent_key;
        }
        writer.append(&records, true).await?;
        if let Some(positions) = positions {
            positions.terminal(writer, plan.batch_id, &id, outcome);
        }
    }
    Ok(scope_end)
}

/// The provider's held reply for the open held call `id`, as the run recorded it.
fn held_reply_of<W: Writer>(
    writer: &W,
    plan: &DispatchPlan<'_>,
    id: &ToolCallId,
) -> ProviderHeldReply {
    if let Some(reply) = plan
        .held
        .iter()
        .flatten()
        .find(|reply| reply.tool_call_id == *id)
    {
        return (*reply).clone();
    }
    let batch = run_state(writer)
        .open_batch
        .as_ref()
        .expect("a held call's batch is open");
    let position = (0..batch.calls.len())
        .find(|position| batch.id(*position) == id)
        .expect("a held call is planned");
    let held = batch.held_reply(position).expect("the call is held");
    ProviderHeldReply {
        tool_call_id: held.tool_call_id.clone(),
        call_key: held.call_key.clone(),
        module: held.module.clone(),
        reason: held.reason.clone(),
        detail_digest: held.detail_digest.clone(),
    }
}

/// Sends one call with its key and the batch's held-reply recorder, and resolves the answer. A
/// result the provider returned goes through the post-tool hooks the plan subscribes for its
/// tool, before the batch takes it. `returned` is set once the provider has answered.
async fn dispatch_one<T: ToolPlane>(
    tools: &T,
    plan: &DispatchPlan<'_>,
    call: &ToolCall,
    call_key: &str,
    recorder: &HeldChannel,
    returned: &AtomicBool,
    positions: Option<&step::Positions>,
) -> Resolved {
    let key = DispatchKey {
        call_key,
        held_recorder: Some(recorder),
    };
    let guard = positions.map(|positions| positions.guard(&call.tool_call_id, plan.guard));
    let guard = guard.as_ref().unwrap_or(plan.guard);
    let sent = match plan.recorded_targets.get(&call.tool_call_id) {
        Some(Some(target)) => {
            tools
                .dispatch_to_recorded_target(plan.ctx, call, target, key, guard)
                .await
        }
        Some(None) => DispatchResult::NotSent {
            reason: "recorded tool target could not be verified".into(),
        },
        None => {
            tools
                .dispatch_guarded(plan.ctx, call, Some(key), guard)
                .await
        }
    };
    returned.store(true, Ordering::Relaxed);
    answered(plan, call, call_key, checked(plan.ctx, sent)).await
}

/// What a call's provider answered, as the batch takes it. A result goes through the post-tool
/// hooks the plan subscribes for its tool, whether it came back on the dispatch or later, after
/// a hold: a hook that edits or withholds a result must see every result the model will.
async fn answered(
    plan: &DispatchPlan<'_>,
    call: &ToolCall,
    call_key: &str,
    answer: DispatchResult,
) -> Resolved {
    use cortexkit_role_llm_runner::errors::tool_result_reasons::OUTCOME_UNKNOWN;
    match answer {
        // A matched reply can still be unusable (for example, a held result that expired).
        DispatchResult::Completed(result) => match result.outcome_unknown() {
            Ok(result) => Resolved {
                reason: Some(OUTCOME_UNKNOWN.into()),
                ..(result, CallOutcome::Unknown).into()
            },
            Err(result) => routed_result(plan, call, call_key, result).await,
        },
        // The interim content a hand-back answered with is the call's result, as any result is.
        DispatchResult::Yielded { result, carrier } => Resolved {
            yielded_by: Some(carrier),
            ..routed_result(plan, call, call_key, result).await
        },
        DispatchResult::Refused {
            result,
            code,
            detail,
        } => {
            let mut resolved = routed_result(plan, call, call_key, result).await;
            // A validated local schema refusal is projected from the outcome's code, even when
            // a required hook withholds its result. The hook's trace and result stay intact.
            let local_schema_change = code
                == cortexkit_role_tool_provider::errors::TOOL_SCHEMA_CHANGED
                && detail["routed_target"] != true;
            if resolved.reason.is_none()
                || (local_schema_change
                    && resolved.reason.as_deref() == Some("post_tool_unavailable"))
            {
                resolved.reason = Some(code);
            }
            let detail = if resolved.taken_out {
                broca_core::tool_plane::refusal_pins(&detail, &call.tool_name)
            } else {
                detail
            };
            Resolved {
                detail: Some(detail),
                ..resolved
            }
        }
        DispatchResult::NotSent { reason } => {
            let mut resolved: Resolved = resolve(call, Unanswered::NotSent { reason }).into();
            if plan.selected_target(&call.tool_call_id) {
                resolved.outcome = CallOutcome::NotDispatched;
            }
            resolved
        }
        DispatchResult::ScopeDrained {
            reason: drained,
            sent,
        } => {
            // The plane has waited for the scope before it gives up a call that wasn't sent. For
            // one that was, it only says why the route closed: the scope may still come back, and
            // a run that needs no further route goes on without it.
            let scope_end = (!sent
                && plan.ctx.scope.is_some()
                && broca_core::tool_plane::scope_has_ended(&drained))
            .then(|| drained.clone());
            let reason = Some(if sent {
                OUTCOME_UNKNOWN.into()
            } else {
                drained.clone()
            });
            let mut resolved: Resolved = resolve(
                call,
                Unanswered::ScopeDrained {
                    reason: drained,
                    sent,
                },
            )
            .into();
            if !sent && plan.selected_target(&call.tool_call_id) {
                resolved.outcome = CallOutcome::NotDispatched;
            }
            Resolved {
                reason,
                scope_end,
                ..resolved
            }
        }
        DispatchResult::SentButOutcomeUnknown { reason } => Resolved {
            reason: Some(OUTCOME_UNKNOWN.into()),
            ..resolve(call, Unanswered::OutcomeUnknown { reason }).into()
        },
    }
}

async fn routed_result(
    plan: &DispatchPlan<'_>,
    call: &ToolCall,
    call_key: &str,
    result: UncutResult,
) -> Resolved {
    let answered = target_answered(&result);
    let mut resolved = post_tool(
        plan.hooks,
        plan.saver.as_ref(),
        plan.run_id,
        plan.step_id,
        call,
        call_key,
        result,
    )
    .await;
    if let Some(fact) = plan
        .route_facts
        .get(&call.tool_call_id)
        .filter(|_| answered)
    {
        append_route_part(&mut resolved.result, fact);
    }
    resolved
}

pub(super) fn target_answered(result: &UncutResult) -> bool {
    result.answered_by_provider()
}

pub(super) fn append_route_part(result: &mut ToolResult, fact: &ToolRoute) {
    use broca_protocol::content::ToolOutputPart;
    let suffix = ToolRoutes::ran_on_text(&fact.value);
    match &mut result.output {
        ToolOutput::Error { message, .. } => {
            // llm-runner §9.25 puts the label last in the message, not after rendered metadata.
            *message = format!("{message}\n\n{suffix}");
        }
        ToolOutput::Parts { parts } => parts.push(ToolOutputPart::Text {
            text: suffix.into(),
        }),
        output => {
            let text = output.model_text().into();
            *output = ToolOutput::Parts {
                parts: vec![
                    ToolOutputPart::Text { text },
                    ToolOutputPart::Text {
                        text: suffix.into(),
                    },
                ],
            };
        }
    }
}

#[test]
fn tool_routes_answer_suffix_preserves_structured_error_and_existing_parts() {
    let route = ToolRoute::new("machine", "laptop");
    let mut result = ToolResult {
        tool_call_id: ToolCallId("test".into()),
        output: ToolOutput::Error {
            code: Some("tool_schema_changed".into()),
            detail: Some("{\"pin\":1}".into()),
            message: "use a different provider".into(),
            module: Some("fed:pair:aft".into()),
            nothing_sent: None,
            retry: None,
        },
        cut: None,
        provider_error_code: None,
        refused: false,
        is_error: true,
    };
    assert!(target_answered(&result.clone().into()));
    append_route_part(&mut result, &route);
    assert!(
        matches!(result.output, ToolOutput::Error { ref code, ref detail, ref message, .. }
        if code.as_deref() == Some("tool_schema_changed") && detail.as_deref() == Some("{\"pin\":1}")
            && message == "use a different provider\n\nRan on laptop.")
    );
    assert_eq!(result.output.model_text(), "use a different provider\n\nRan on laptop.\nmodule: fed:pair:aft\ncode: tool_schema_changed\ndetail: {\"pin\":1}");
    result.output = ToolOutput::Parts {
        parts: vec![broca_protocol::content::ToolOutputPart::Text {
            text: "result".into(),
        }],
    };
    append_route_part(&mut result, &route);
    assert_eq!(result.output.model_text(), "result\nRan on laptop.");
    for code in ["not_started", "outcome_unknown", "module_unavailable"] {
        result.output = ToolOutput::Error {
            message: "not executed".into(),
            module: None,
            code: Some(code.into()),
            detail: None,
            nothing_sent: None,
            retry: None,
        };
        assert!(!target_answered(&result.clone().into()), "{code}");
    }
}

#[test]
fn tool_routes_an_oversized_target_refusal_keeps_where_it_ran() {
    let mut message = "x".repeat(51_201);
    let cut = cortexkit_role_llm_runner::tool_result_limit::cut_refusal(&mut message).unwrap();
    let mut answer = ToolResult {
        tool_call_id: ToolCallId("read".into()),
        cut: Some(cut),
        provider_error_code: Some("permission_denied".into()),
        refused: false,
        is_error: true,
        output: ToolOutput::error(message.clone()),
    };
    assert!(target_answered(&answer.clone().into()));
    append_route_part(&mut answer, &ToolRoute::new("machine", "laptop"));
    assert_eq!(
        answer.output,
        ToolOutput::error(format!("{message}\n\nRan on laptop."))
    );
    assert_eq!(answer.cut, Some(cut));
    assert_eq!(
        answer.provider_error_code.as_deref(),
        Some("permission_denied")
    );
}

#[cfg(test)]
#[test]
fn tool_routes_uncut_error_keeps_its_provider_code_with_where_it_ran() {
    let result = ToolResult {
        tool_call_id: ToolCallId("uncut-coded".into()),
        output: ToolOutput::error("file not found"),
        cut: None,
        provider_error_code: Some("not_found".into()),
        refused: false,
        is_error: true,
    };
    let mut answer = result.clone();
    append_route_part(&mut answer, &ToolRoute::new("machine", "laptop"));
    assert!(answer.is_error);
    assert_eq!(answer.provider_error_code.as_deref(), Some("not_found"));
    assert_eq!(
        answer.output,
        ToolOutput::error("file not found\n\nRan on laptop.")
    );
    let mut without_code = answer.clone();
    without_code.provider_error_code = None;
    assert_eq!(answer.output, without_code.output);
}
