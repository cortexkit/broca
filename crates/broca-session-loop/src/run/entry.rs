//! The run loop's entry point, and how its errors convert.

use super::*;

impl From<SessionError> for LoopError {
    fn from(error: SessionError) -> Self {
        LoopError::Session(error)
    }
}

/// Whether the run before a new one is the run start an import wrote, rather than a run's.
fn previous_is_import(run: &broca_session_store::fold::operations::Run) -> Result<bool, LoopError> {
    let Some(start) = run.start.as_ref() else {
        return Ok(false);
    };
    let provider_options = start
        .run_choices
        .as_ref()
        .and_then(|choices| choices.get("config"))
        .and_then(|config| config.get("provider_options"));
    Ok(broca_core::fresh_start::is_import_start(
        &start.model,
        provider_options.unwrap_or(&Value::Null),
    ))
}

/// Runs `admission` to its end on the session behind `writer`.
///
/// The loop is one large future, and it is boxed here, so a caller that awaits it in place keeps
/// only a pointer on its stack. A test awaiting it directly in its own task otherwise holds the
/// whole state machine there, which overflowed Windows' smaller test thread stack.
pub async fn run<W, P, T>(
    writer: &mut W,
    parts: &mut dyn Parts,
    admission: Admission,
    seams: &Seams<'_, P, T>,
) -> Result<Finished, LoopError>
where
    W: Writer,
    P: Provider,
    T: ToolPlane,
{
    Box::pin(run_loop(writer, parts, admission, seams)).await
}

/// The body of [`run`], which boxes it.
async fn run_loop<W, P, T>(
    writer: &mut W,
    parts: &mut dyn Parts,
    admission: Admission,
    seams: &Seams<'_, P, T>,
) -> Result<Finished, LoopError>
where
    W: Writer,
    P: Provider,
    T: ToolPlane,
{
    let mut transport = crate::transport::Guard::for_run(writer, seams.provider, &seams.bind);
    crate::transport::seed(
        writer,
        seams.provider,
        seams
            .auth_selection
            .as_ref()
            .and_then(|selection| selection.account_ref.as_deref()),
        &admission.render_config,
        (seams.now_ms)(),
    )
    .await?;
    refuse_first_protocol_compaction(writer)?;
    refuse_unbuilt(&admission)?;
    // A session on the current compaction contract stays on it, and a new run on it freezes the
    // plan version broca records (`conditions::RECORDED_PLAN_VERSION`). A session that ran outside
    // it moves onto it at the first run whose plan names a compaction provider: that run enrolls
    // it (see `crate::enroll`).
    let mut admission = admission;
    let bind = seams.bind.clone();
    let mut preparing: RunPreparing = broca_session_store::metrics::Phase::RunPrepare
        .start()
        .with_session(Box::new(move || Some(broca_core::session_addr(&bind))));
    if let Some(manifest) = admission.manifest.clone() {
        preparing.pause();
        admission.transport = seams
            .tools
            .run_transport(
                &seams.bind,
                admission.send.scope.as_ref(),
                &manifest,
                admission.asked_by.as_deref(),
            )
            .await;
        // A prefix rebuild writes the prompt afresh, so the run takes a versioned tool's
        // same-major definition there; its start records the tools it took.
        if admission.rebuild_point {
            let changes = seams
                .tools
                .compatible_tools(&seams.bind, admission.send.scope.as_ref(), &manifest)
                .await;
            if let Some((taken, tools)) =
                crate::plan_tools::take_compatible_tools(&manifest, &admission.tools, &changes)
            {
                admission.manifest = Some(Arc::new(taken));
                admission.tools = tools;
            }
        }
        preparing.resume();
    }
    let contract =
        crate::admit::session_contract(writer.operations(), admission.compaction_plan_version);
    let enrolling =
        contract && !writer.operations().on_contract() && writer.operations().run.is_some();
    if enrolling && !crate::enroll::window_whole(writer.conversation()) {
        return Err(crate::enroll::refused(
            crate::enroll::Refusal::WindowNotWhole,
        ));
    }
    admission.compaction_plan_version = crate::compaction::recorded_plan_version(contract);
    let mut input = std::mem::take(&mut admission.input);
    if contract {
        admission.global_system = Arc::new(global_system(writer, parts, &mut input, &admission)?);
    } else if let Some(previous) = writer.operations().run.as_ref() {
        // A later run outside the contract: its system messages must repeat the session's.
        // Only the window's system messages are compared, so only they are copied out of it.
        let systems: Vec<Message> = writer
            .conversation()
            .held_messages_of(Role::System)
            .map_err(crate::compaction::not_held)?
            .iter()
            .map(|message| Message::clone(message))
            .collect();
        broca_core::fresh_start::append_system_messages(
            &mut input,
            &systems,
            previous_is_import(previous)?,
        )
        .map_err(LoopError::Refused)?;
    }
    admission.input = input;
    // The run numbers its messages' parts by its own computed rules, after the highest number
    // the session has shown, as its start freezes them. On the compaction contract, requests
    // show the projection's numbers instead, but the run's numbering rules are still recorded.
    let previous_cut_run = signed_floor::drops_reasoning(&admission.render_config)
        .then(|| signed_floor::Prior::of(writer))
        .flatten();
    let checkpoint = shown_high(
        writer,
        parts,
        signed_floor::drops_reasoning(&admission.render_config),
        &run_facts::held(seams),
    )
    .await?;
    // The enrolling run decides what the session serves about the messages placed before it,
    // numbered after the highest number any earlier request showed, and stores the decisions
    // before its start's batch names them.
    let enrolled = if enrolling {
        let decided = crate::enroll::decide(&*writer, checkpoint).await?;
        let overlay = writer.put_enrollment(&decided.entries).await?;
        Some(decided.record(overlay))
    } else {
        None
    };
    // The schedule is read first, so a session whose schedule can't be read stores no part.
    let refusal_schedule = refusal_schedule(&*writer, &admission)?;
    if broca_provider::wire::FrozenRenderConfig::chat_arrival_order_in(&admission.render_config) {
        writer.require_chat_arrival_order().await?;
    }
    // From here the run holds the decoded values of the parts its start names, as its resume
    // and the session's next run read them, so all of them render the same requests.
    let setup = store_setup(parts, &mut admission)?;
    let runner = broca_core::tags::rules_for(
        Some(broca_records::record::ComputedTagRules { checkpoint }),
        frozen_render_tags(&admission),
        &admission.render_config,
    )
    .map(|rules| crate::entries::RunnerTags {
        run_id: admission.run_id.clone(),
        rules,
        checkpoint,
    });
    // Once this run's start is written, the fold no longer knows the run before it.
    let previous = crate::compaction::EndedOn::of(writer.operations());
    let mut placed = Placed::for_run(writer, &admission, contract, runner);
    // A run routing refused at a spending limit is started in one batch with its pause, or with
    // its end when its caller already cancelled it: a start is never durable without either.
    let (starting, starts_at) = spend_limit::starting_record(seams, &admission).unzip();
    if let Some(ready) = &seams.model_call_ready {
        ready.may_start_run().await.map_err(LoopError::Refused)?;
    }
    let start_seq = admit(
        &mut placed,
        &admission,
        setup,
        refusal_schedule,
        checkpoint,
        enrolled,
        starting,
    )
    .await?;
    if let Some(reports) = &seams.account_reports {
        reports.run_started(&event_id(&placed, start_seq), start_seq);
    }
    match starts_at {
        Some(spend_limit::StartsAt::Paused) => {
            return spend_limit::paused_at_start(&mut placed, parts, &admission, seams).await;
        }
        Some(spend_limit::StartsAt::Cancelled) => {
            return Ok(finished(&placed, RunFinishReason::Cancelled));
        }
        None => {}
    }
    let compaction =
        compaction_ctx(&placed, parts, &admission, seams, true, previous.as_ref()).await?;
    let finished = match &admission.pre_model_error {
        Some(error) => {
            end_with_error(
                &mut placed,
                seams,
                &admission.run_id,
                RunFinishReason::Error,
                error,
            )
            .await?
        }
        None => match seams.pause_for_auth_at_start.clone() {
            Some(error) => {
                sign_in_at_start(
                    &mut placed,
                    parts,
                    seams,
                    &admission,
                    compaction.as_ref(),
                    error,
                )
                .await?
            }
            None => {
                Box::pin(drive(
                    &mut placed,
                    parts,
                    &admission,
                    seams,
                    compaction.as_ref(),
                    previous_cut_run,
                    Some(preparing),
                ))
                .await?
            }
        },
    };
    if let Some(ctx) = &compaction {
        let after_input = crate::repetition::after_input(&admission.render_config);
        waiting_cut::seal(&mut placed, seams, ctx, after_input).await;
    }
    // Every end a run writes is followed by a notice of the session's changes; a pause isn't
    // an end.
    if finished.paused.is_none() {
        tell_run_end(&placed, parts, &admission, seams, compaction.as_ref()).await;
    }
    compaction_setup::leave_for_next_run(&placed, seams, compaction);
    transport.finished(&finished);
    Ok(finished)
}
