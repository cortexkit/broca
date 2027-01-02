use super::answer_check::optional;
use super::*;

pub(super) struct Step {
    pub(super) message: AssistantMessage,
    pub(super) usage: Usage,
    pub(super) usage_owned_by_cut: bool,
    pub(super) finish_reason: FinishReason,
    /// The retries made inside the step's provider calls. What the loop itself sends again under
    /// another account, model or form isn't one of them, unless `client_fallback` sent it.
    pub(super) retries_used: u32,
    pub(super) served: Served,
    pub(super) cuts: Vec<broca_protocol::provider::ToolArgsTrailingGarbage>,
    /// Why the provider refused the step and how it may be retried, on a refused step.
    pub(super) refusal: Option<broca_protocol::provider::RefusalStop>,
}

pub(super) enum StepFailure {
    Cancelled,
    /// The runner is stopping, and the step can be paused for restart.
    Restarted,
    /// A fallback retry the provider never sent, or a model trial overtaken before invocation.
    NotSent,
    /// The step failed, after this many retries. `limited` is its last attempt the provider
    /// refused because the account's limit was reached, with its record's seq: the evidence a
    /// timed pause on the same account may rest on.
    Error(
        Box<ProviderError>,
        u32,
        Option<Box<FailedAccountLimitAttempt>>,
    ),
}

/// Runs one model call and assembles its answer. Display events go straight to the listener.
/// Asks the provider for one step. Each HTTP attempt's evidence is appended as the attempt ends,
/// without a barrier; billing and cache evidence read it. The outer error is the session store's;
/// the inner one is the step's. `first_attempt` is the ordinal the call's first attempt is
/// recorded with: zero, or after the attempts already recorded for a step that is entered again.
#[allow(clippy::too_many_arguments)]
pub(super) async fn model_step<W: Writer, P: Provider, T>(
    writer: &mut W,
    parts: Option<&dyn Parts>,
    seams: &Seams<'_, P, T>,
    run_id: &str,
    step_id: u64,
    opts: Arc<CallOptions>,
    requested_ttl_ms: Option<u64>,
    account_limit_pause: bool,
    first_attempt: u32,
    selection: Option<&broca_records::record::AuthSelection>,
    live_display: &mut display::LiveDisplay,
    mut responses_removals: Option<&mut crate::responses_reasoning::ResponsesReasoningRemovals>,
    through: Option<&Option<String>>,
    retry: Option<broca_core::provider::CreditedRetry>,
    routing: crate::refusal::StepRouting<'_>,
    admission: &Admission,
    optional: &mut bool,
    transition: Option<&model_transition::Active<P>>,
    staged_plan: &mut Option<crate::writer::RidingRefresh>,
    dispatch_start: Option<broca_session_store::record::StepStart>,
) -> Result<Result<Step, StepFailure>, LoopError> {
    let mut limited: Option<Box<FailedAccountLimitAttempt>> = None;
    let mut request_body = None;
    let mut trial_evidence = model_transition::RefusalEvidence::default();
    let mut switching = writer.records_model_request_facts()
        && writer
            .operations()
            .run
            .as_ref()
            .and_then(|run| run.model_change())
            .is_some_and(|change| {
                change.phase == broca_session_store::record::ModelChangePhase::Sending
                    && change.run_id == run_id
                    && change.step_id == step_id
            });
    let mut in_flight = live_step::Model::new(seams.step_progress.as_ref());
    let floor = match through {
        Some(through) => through.clone(),
        None => {
            crate::compaction::floor_through(writer, &[], opts.render_episodes.signed_floor).await?
        }
    };
    let paid_credits = attempt::selection_paid_credits(admission.auth_selection.as_ref());
    let mut request = RequestFacts::of(&opts, floor, seams.keep_warm.as_ref().map(|_| admission));
    request.removed_reasoning = routing.removed.to_vec();
    if writer.records_model_request_facts() {
        request.model_change = Some(broca_core::model_change::ModelRequestFacts::from_prompt(
            &opts,
        ));
    }
    let context = AttemptContext {
        requested_ttl_ms,
        account_limit_pause,
        request,
        routed_model: routing.routed_model.cloned(),
        service_tier: attempt::TierContext::of(admission, routing.routed_model),
        paid_credits,
        sent_on_primary: routing.routed_model.is_none()
            && crate::refusal::has_configured_fallback(seams.provider),
    };
    // The seal lets a graceful stop collect the attempt in flight. The cache-warming driver
    // also uses it to learn which requests touched the model provider's cache.
    let send_seal = seams.shutdown_seal.clone().or_else(|| {
        seams
            .keep_warm
            .as_ref()
            .and_then(|driver| driver.step_seal())
    });
    if let Some(seal) = &send_seal {
        seal.calling(StepId(step_id));
    }
    // The call's options are shared with the provider. The published progress names them
    // weakly, so the session's owner can size the request in flight without keeping it.
    in_flight.start(StepId(step_id), (seams.now_ms)(), &opts);
    let ready = if let Some(ready) = &seams.model_call_ready {
        tokio::select! {
            ready = ready.ready() => ready,
            _ = seams.cancel.cancelled() => return Ok(Err(StepFailure::Cancelled)),
            _ = optional::stopping(seams), if *optional => return Ok(Err(StepFailure::Restarted)),
        }
    } else {
        Ok(())
    };
    let overtaken = match transition {
        Some(transition) => transition.overtaken(writer, seams).await?,
        None => false,
    };
    if overtaken {
        return Ok(Err(StepFailure::NotSent));
    }
    if let Err(error) = ready {
        return Ok(Err(StepFailure::Error(Box::new(error), 0, None)));
    }
    // A plan change can arrive while the call is in flight. Its next step needs the shape
    // of this request even when there is no pending change at send time.
    seams.provider.set_request_shapes(writer.request_shapes());
    let before_attempt =
        fallback_send::before_attempt(seams, admission, selection, routing.routed_model);
    let output = optional.then(|| Arc::new(std::sync::atomic::AtomicBool::new(false)));
    let before_attempt = if let Some(output) = &output {
        Some(Arc::new(optional::NoWait {
            inner: before_attempt,
            output: output.clone(),
        }) as Arc<dyn broca_core::provider::BeforeAttempt>)
    } else {
        before_attempt
    };
    let saw_output = |optional: &mut bool, has_output| {
        if *optional && has_output {
            *optional = false;
            if let Some(output) = &output {
                output.store(true, std::sync::atomic::Ordering::Release);
            }
        }
    };
    let runtime = StepRuntime {
        cancel: seams.cancel.clone(),
        deadline: None,
        seal: send_seal
            .clone()
            .map(|seal| seal.with_request_facts(Arc::clone(&context.request.sent))),
        progress: seams.step_progress.clone(),
        first_attempt,
        before_attempt,
        attempt_hook: None,
    };
    // A cancel drops the call while it hasn't returned its stream, so a call slow to answer
    // never holds the run's end back.
    let retrying = retry.is_some();
    let prepaid_fallback = (!retrying
        && seams
            .account_continue
            .is_some_and(|accounts| accounts.paid_key_enabled()))
    .then(|| crate::refusal::has_configured_fallback(seams.provider));
    // A replacement may not replay an answer or a request whose outcome is unknown, even when
    // a later HTTP attempt of the same step supplies exact proof that its key is empty.
    let mut prior_work = prepaid_fallback.is_some()
        && super::attempt::prepaid::prior_work(writer, run_id, step_id, first_attempt).await;
    let continued = retry.as_ref().and_then(|retry| retry.prefill.clone());
    // The provider may edit a credited retry's body. The frozen config cannot reproduce those
    // edits, so a credited retry cannot stand in for the request rebuilt from the log.
    let history_parts = parts.filter(|_| !retrying);
    #[cfg(all(debug_assertions, feature = "test-hooks"))]
    crate::billing_evidence::model_step(run_id, step_id);
    if let Some(start) = dispatch_start {
        if seams.cancel.is_cancelled() {
            return Ok(Err(StepFailure::Cancelled));
        }
        writer.append(&[Record::StepStart(start)], true).await?;
        #[cfg(all(debug_assertions, feature = "test-hooks"))]
        super::spend_limit::key_search::trial_cut::after_dispatch_start().await;
    }
    let mark_sent = || {
        if let Some(budget) = seams
            .account_continue
            .and_then(|accounts| accounts.spend_budget())
        {
            budget.mark_model_sent();
        }
    };
    let mut events = match retry {
        None => tokio::select! {
            biased;
            _ = seams.cancel.cancelled() => return Ok(Err(StepFailure::Cancelled)),
            _ = optional::stopping(seams), if *optional => return Ok(Err(StepFailure::Restarted)),
            events = async {
                if let Some(transition) = transition {
                    // This invocation starts the step for model selection. A
                    // newer choice belongs to the next step, even while the
                    // provider is still getting its request ready. Stop uses
                    // the same cancellation path as any other provider call.
                    transition.invoking(seams.account_reports.as_deref());
                }
                mark_sent();
                seams.provider.step_with_runtime(StepId(step_id), opts, runtime).await
            } => events,
        },
        // A retry of the step's refused request on a fallback target; the provider answers
        // `None` when it can't send it there.
        Some(retry) => match tokio::select! {
            biased;
            _ = seams.cancel.cancelled() => return Ok(Err(StepFailure::Cancelled)),
            events = async {
                mark_sent();
                seams.provider.credited_retry(StepId(step_id), opts, retry, runtime).await
            } => events,
        } {
            Some(events) => events,
            None => return Ok(Err(StepFailure::NotSent)),
        },
    };
    let mut message = None;
    // The provider's `StepFinished` usage wins; its final `Finished` fills it only when the
    // step reported none.
    let mut step_usage = Usage::default();
    let mut usage_owned_by_cut = false;
    let mut served = Served::default();
    let mut cuts = Vec::new();
    let mut refusal = None;
    let mut order = block_order::BlockOrder::new(seams.provider.announces_block_order());
    let mut join = display::LaneJoins::new(order.on());
    let lanes = display::Lanes::of(seams);
    let clean = writer.reply_cleaning();
    let mut reply = live_reply::LiveReply::new(clean);
    let step_mid = display::step_mid(writer);
    if order.on() {
        match continued {
            // A retry that continues the answer an earlier attempt showed announces its own
            // blocks after that answer's, as they are stored. An answer the ordered lane no
            // longer shows (a retry that didn't serve withdrew it) is announced again first.
            Some(prefix) => {
                let shown = AssistantMessage {
                    message_id: broca_protocol::MessageId(String::new()),
                    content: prefix,
                };
                if !live_display.ordered {
                    display::settle_ordered(
                        lanes,
                        &shown,
                        clean,
                        step_mid.as_deref(),
                        live_display,
                        true,
                    );
                }
                order.continuing(live_reply::served(&shown, clean).into_owned().content);
            }
            // Any other attempt starts after a reset of the ordered lane, so no order is
            // announced twice for the message.
            None if live_display.ordered => {
                display::reset_ordered(lanes, live_display);
            }
            None => {}
        }
    }
    let taken_back = offline_pause::taken_back(seams);
    tokio::pin!(taken_back);
    let outcome = loop {
        // Biased: the cancel is checked before each event, as broca-core's run loop checks it
        // before its step.
        let deadline = join.deadline();
        let event = tokio::select! {
            biased;
            _ = seams.cancel.cancelled() => break Err(StepFailure::Cancelled),
            event = events.recv() => event,
            () = &mut taken_back => break Err(StepFailure::Restarted),
            () = display::until(deadline) => {
                join.flush_due(lanes, step_mid.as_deref(), live_display).await;
                continue;
            }
        };
        // A held tool-input delta goes out before anything else the step does.
        if !matches!(event, Some(NormalizedEvent::Display(_))) {
            join.flush(lanes, step_mid.as_deref(), live_display).await;
        }
        if switching && model_transition::is_answer_frame(event.as_ref()) {
            model_transition::finish_trial(
                writer,
                seams,
                admission,
                transition,
                step_id,
                staged_plan.take(),
                None,
            )
            .await?;
            switching = false;
        }
        match event {
            Some(NormalizedEvent::Display(display)) => {
                prior_work |= optional::displayed_output(&display);
                saw_output(optional, optional::displayed_output(&display));
                if seams.out.is_some() {
                    for display in reply.take(display) {
                        for (lane, display) in order.take(display) {
                            if reply.shows(&display) {
                                join.send(lanes, lane, display, step_mid.as_deref(), live_display)
                                    .await;
                            }
                        }
                    }
                }
            }
            Some(NormalizedEvent::Control(ProviderControl::AssistantMessage { message: m })) => {
                prior_work = true;
                saw_output(optional, optional::assembled_output(&m));
                // Every block the message holds is announced on the ordered lane before the step
                // goes on to store it, including blocks that never streamed. The words held back
                // until the message was complete go out first.
                if seams.out.is_some() {
                    let mut last: Vec<_> = reply
                        .finish()
                        .into_iter()
                        .flat_map(|display| order.take(display))
                        .collect();
                    last.extend(
                        order
                            .assembled(&live_reply::served(&m, clean))
                            .into_iter()
                            .map(|display| (block_order::Lane::Ordered, display)),
                    );
                    last.retain(|(_, display)| reply.shows(display));
                    for (lane, display) in last {
                        join.send(lanes, lane, display, step_mid.as_deref(), live_display)
                            .await;
                    }
                }
                message = Some(m);
            }
            Some(NormalizedEvent::Control(ProviderControl::ToolArgsTrailingGarbage { cut })) => {
                prior_work = true;
                saw_output(optional, true);
                cuts.push(cut);
            }
            Some(NormalizedEvent::Control(ProviderControl::RefusalDetails { refusal: found })) => {
                refusal = Some(found);
            }
            Some(NormalizedEvent::Control(ProviderControl::StepFinished {
                usage,
                raw_finish_reason,
                service_tier_used,
                speed_used,
                served_model,
                usage_iterations,
                ..
            })) => {
                trial_evidence.usage(usage);
                prior_work = true;
                step_usage = usage;
                served = Served {
                    raw_finish_reason: raw_finish_reason.filter(|reason| reason.len() <= 64),
                    service_tier_used,
                    speed_used,
                    served_model,
                    usage_iterations,
                };
            }
            Some(NormalizedEvent::Control(ProviderControl::Finished {
                usage,
                finish_reason,
                retries_used,
            })) => {
                let usage = if step_usage == Usage::default() {
                    usage
                } else {
                    step_usage
                };
                let Some(message) = message.take() else {
                    break Err(StepFailure::Error(
                        Box::new(incomplete_stream()),
                        retries_used,
                        limited,
                    ));
                };
                // Cache warming uses the measured input of the request it repeats to price it. A
                // request whose answer was refused is never what a warm repeats, and a retry of
                // the step is a request to another model, whose usage labels nothing here.
                if let Some(seal) = send_seal.as_ref().filter(|_| !retrying) {
                    if finish_reason == FinishReason::ContentFilter {
                        seal.drop_staged();
                    } else {
                        seal.accept_staged(StepId(step_id));
                    }
                    seal.note_usage(StepId(step_id), usage);
                }
                break Ok(Step {
                    message,
                    usage,
                    usage_owned_by_cut,
                    finish_reason,
                    retries_used,
                    served,
                    cuts,
                    refusal: refusal.take(),
                });
            }
            Some(NormalizedEvent::Control(ProviderControl::Error {
                mut error,
                retries_used,
            })) => {
                if let Some(broca_protocol::error::MediaFailure::Refused(ref mut refusal)) =
                    error.media_failure.as_deref_mut()
                {
                    if let Some((sha256, len)) = request_body {
                        refusal.request_sha256 = Some(sha256);
                        refusal.request_body_len = Some(len);
                    }
                }
                break Err(StepFailure::Error(Box::new(error), retries_used, limited));
            }
            Some(NormalizedEvent::Control(ProviderControl::AttemptFinished { attempt })) => {
                if switching {
                    trial_evidence.attempted(&attempt);
                }
                let can_mark = !prior_work;
                prior_work |= attempt.sent_at_ms.is_some() && attempt.prepaid_rejection().is_none();
                saw_output(
                    optional,
                    attempt.content_progress.first_content_at_ms.is_some(),
                );
                usage_owned_by_cut = attempt.outcome
                    == broca_protocol::AttemptOutcome::ToolArgsTrailingGarbage
                    && attempt.stopped_usage.is_some();
                request_body = (!attempt.request_body_sha256.is_empty()).then(|| {
                    (
                        attempt.request_body_sha256.clone(),
                        attempt.request_body_len,
                    )
                });
                limited = record_attempt(
                    writer,
                    history_parts,
                    seams,
                    run_id,
                    step_id,
                    attempt,
                    &context,
                    selection,
                    responses_removals.as_deref_mut(),
                    prepaid_fallback.filter(|_| can_mark),
                )
                .await?;
                if switching && trial_evidence.ruled_out() {
                    model_transition::finish_trial(
                        writer,
                        seams,
                        admission,
                        transition,
                        step_id,
                        staged_plan.take(),
                        None,
                    )
                    .await?;
                    switching = false;
                }
            }
            None => {
                break Err(StepFailure::Error(
                    Box::new(incomplete_stream()),
                    0,
                    limited,
                ))
            }
            Some(NormalizedEvent::Control(_)) => {}
        }
    };
    // A step that failed while the run's cancel was tripped is a cancellation, as broca-core's
    // run loop attributes it (`attribute_step_failure_to_cancel`): the provider may see the
    // cancel and close its stream before this loop looks at the token again.
    let outcome = match outcome {
        Err(StepFailure::Error(..)) if seams.cancel.is_cancelled() => Err(StepFailure::Cancelled),
        outcome => outcome,
    };
    // A cancel stops the step cooperatively: a provider that reports attempt evidence records
    // its attempt in flight and then closes the stream. Its record is read until then, for at
    // most `CANCELLED_STEP_ATTEMPT_DRAIN`, so the attempt is recorded and reported before the
    // run ends, as broca-core's run loop does. Only attempt records are taken: nothing else of
    // a step that no longer counts is.
    if matches!(outcome, Err(StepFailure::Cancelled)) && seams.provider.reports_attempt_evidence() {
        let drained =
            tokio::time::timeout(broca_core::provider::CANCELLED_STEP_ATTEMPT_DRAIN, async {
                while let Some(event) = events.recv().await {
                    if let NormalizedEvent::Control(ProviderControl::AttemptFinished { attempt }) =
                        event
                    {
                        record_attempt(
                            writer,
                            history_parts,
                            seams,
                            run_id,
                            step_id,
                            attempt,
                            &context,
                            selection,
                            responses_removals.as_deref_mut(),
                            None,
                        )
                        .await?;
                    }
                }
                Ok::<(), LoopError>(())
            })
            .await;
        if let Ok(result) = drained {
            result?;
        }
    }
    // The attempts the step made before it waited for a network were handed over before the wait
    // began, but may not have been read yet.
    if matches!(outcome, Err(StepFailure::Restarted)) {
        while let Ok(event) = events.try_recv() {
            if let NormalizedEvent::Control(ProviderControl::AttemptFinished { attempt }) = event {
                record_attempt(
                    writer,
                    history_parts,
                    seams,
                    run_id,
                    step_id,
                    attempt,
                    &context,
                    selection,
                    responses_removals.as_deref_mut(),
                    None,
                )
                .await?;
            }
        }
    }
    if outcome
        .as_ref()
        .is_ok_and(|step| step.message.tool_calls().next().is_some())
    {
        in_flight.keep_for_tools();
    }
    if switching && transition.is_none_or(|active| active.invoked()) {
        // Without proof that nothing ran, even a missing stream leaves this
        // step on the new model. A replay must not send it to the old one.
        model_transition::finish_trial(
            writer,
            seams,
            admission,
            transition,
            step_id,
            staged_plan.take(),
            Some((&trial_evidence, &outcome)),
        )
        .await?;
    }
    Ok(outcome)
}

/// The error a step fails with when the provider's stream ends without an answer and its final
/// `Finished`.
pub(super) fn incomplete_stream() -> ProviderError {
    ProviderError {
        provider_details: None,
        cause: None,
        provider_subcode: None,
        refusal: None,
        class: broca_protocol::ErrorClass::ProviderUnavailable,
        message:
            "provider stream ended without an assembled assistant message and Finished control"
                .into(),
        status: None,
        retry_after_secs: None,
        provider_code: None,
        resets_at_ms: None,
        resets_at_source: None,
        limit_window: None,
        account_ref: None,
        credential_id: None,
        affordable_max_tokens: None,
        account_continue: None,
        media_failure: None,
        pool_reset: None,
    }
}
