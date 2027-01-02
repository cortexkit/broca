use super::*;

#[allow(clippy::too_many_arguments)]
pub(super) fn call_options<W: Writer>(
    writer: &W,
    admission: &Admission,
    tools: &Arc<Vec<Tool>>,
    episodes: &Arc<RenderHistory>,
    run_rules: &[RunTagRules],
    session_address: Option<String>,
    step_id: u64,
    compacted: bool,
    defer_media_tags: bool,
    enrollment: Option<&broca_session_store::session::EnrollmentOverlay>,
    kept: Option<&mut crate::compaction::prompt::KeptPrompt>,
    whole: Option<&broca_session_store::fold::conversation::Conversation>,
) -> Result<CallOptions, LoopError> {
    let contract = admission.compaction_plan_version.is_some();
    let conversation = whole.unwrap_or_else(|| writer.conversation());
    let overflow = |_| LoopError::Unsupported("part numbers past the numbering limit");
    let kept = kept.filter(|_| contract && compacted);
    let mut reminders = Vec::new();
    let mut prompt = match kept {
        Some(_) => Vec::new(),
        // A session on the current compaction contract renders its numbers from the entries.
        None if contract => {
            crate::compaction::prompt::taken(conversation.messages.len());
            crate::compaction::prompt::contract_prompt(
                conversation,
                episodes,
                enrollment,
                crate::repetition::after_input(&admission.render_config),
                &writer.session_id(),
            )?
        }
        None => {
            // The request's one copy of the window, which the render inputs below are written into.
            let mut prompt: Vec<Message> = conversation
                .held_messages()
                .map_err(crate::compaction::not_held)?
                .iter()
                .map(|message| Message::clone(message))
                .collect();
            // Off the compaction contract, a ride renders into its result's copy here, before
            // anything else edits the results. On the contract, the entries render it.
            crate::entries::render_rides(&mut prompt, conversation, rides_after_results(admission));
            crate::repetition::repetition_guidance(
                &mut prompt,
                episodes,
                conversation.window_start() - 1,
                conversation.window_repetition.as_ref(),
                crate::repetition::after_input(&admission.render_config)
                    .then_some((conversation, writer.session_id())),
            )?;
            // Each message keeps its place in the session, which the window starts after once
            // history is sealed: the window's first message has the 0-based position
            // `window_start - 1`.
            let first = conversation.window_start() - 1;
            for (index, message) in prompt.iter_mut().enumerate() {
                let position = first + index as u64;
                message.ordinal = Some(position);
                let row = position + 1;
                if let Some(facts) = conversation
                    .window_entry(row)
                    .and_then(|(_, state)| state.facts.as_deref())
                    .filter(|facts| {
                        facts
                            .notice
                            .as_deref()
                            .is_some_and(crate::entries::is_answer_check)
                    })
                {
                    reminders.push((index, row, facts));
                }
            }
            // A session on the established layout numbers each run's messages by that run's
            // frozen rules, in the order they were placed, and renders them in place.
            number_runs(&mut prompt, run_rules).map_err(overflow)?;
            prompt
        }
    };
    // A session that enrolled sends none of the global system messages it carried before (its
    // stored prompt holds an empty placeholder for each, see
    // `compaction::prompt::contract_prompt`), and each run's place moves past them. Otherwise
    // the request shares the run's episode list rather than copying it, as a compacted run
    // shares the one its stored prompt keeps.
    let episodes = match (kept, contract, enrollment) {
        (Some(kept), _, _) => kept.request_episodes(episodes, enrollment),
        (None, true, Some(enrollment)) => {
            let mut translated = episodes.episodes.clone();
            crate::enroll::translate_episodes(&mut translated, enrollment);
            // The floor is an ordinal, which leaving suppressed messages out doesn't move.
            Arc::new(RenderHistory {
                signed_floor: episodes.signed_floor,
                ..RenderHistory::from(translated)
            })
        }
        _ => Arc::clone(episodes),
    };
    if !contract && defer_media_tags {
        // The provider's media renderer tags a message holding media itself, on its own copy of
        // the request, after preparing that message's media (see `defer_media_tags` above).
        let render = frozen_render_tags(admission);
        for message in prompt.iter_mut() {
            if !broca_session_store::session::message_media(message).is_empty() {
                continue;
            }
            if render {
                render_tags_into(
                    std::slice::from_mut(message),
                    TagRendering::for_render_config(&admission.render_config),
                );
            } else {
                clean_computed_into(std::slice::from_mut(message));
            }
        }
    } else if !contract && frozen_render_tags(admission) {
        // A run frozen with part numbers in the model's view sends user and tool-result text with
        // its numbers in front.
        render_tags_into(
            &mut prompt,
            TagRendering::for_render_config(&admission.render_config),
        );
    } else if !contract {
        clean_computed_into(&mut prompt);
    }
    for (index, row, facts) in reminders {
        crate::entries::project_answer_check(&mut prompt[index], row, Some(facts));
    }
    let mut opts = CallOptions::new(prompt);
    opts.marker_order_version = admission.marker_order_version;
    opts.render_episodes = episodes;
    opts.tools = Arc::clone(tools);
    opts.tool_choice = Arc::new(admission.tool_choice.clone());
    opts.response_format = Arc::clone(&admission.response_format);
    opts.generation = Arc::new(admission.generation.clone());
    opts.provider_options = Arc::new(admission.provider_options.clone());
    opts.target_model = Some(admission.model.clone());
    opts.step_context = Some(StepContext {
        run_id: admission.run_id.clone(),
        step_index: step_id,
        session_address,
        credential_id: admission
            .auth_selection
            .as_ref()
            .map(|selection| selection.credential_id.clone()),
        account_ref: admission
            .auth_selection
            .as_ref()
            .and_then(|selection| selection.account_ref.clone()),
        max_output_tokens: None,
    });
    // A run with a compaction provider renders its prompt from the provider's view
    // (`compaction::prepare`), which starts from these options.
    if !contract || compacted {
        return Ok(opts);
    }
    // On the current compaction contract, a request renders from the entries: text delivered with
    // a tool result is added to the result's copy, and the system text goes above the conversation.
    // This render copies the stored prompt rather than rendering through a view's plan, so the
    // placeholders the prompt holds for the global system messages an enrollment suppressed
    // (`compaction::prompt::contract_prompt`) come out of it.
    let mut window = broca_session_store::session::window_entries(conversation, 1, usize::MAX)
        .map_err(crate::compaction::not_held)?;
    crate::entries::join_window_turns(conversation, &mut window, |_| None)
        .map_err(crate::compaction::not_held)?;
    let entries = broca_session_store::session::EnrollmentOverlay::serve(enrollment, window)
        .iter()
        .map(crate::entries::project)
        .collect::<Result<Vec<_>, _>>()
        .map_err(LoopError::Parts)?;
    let mut rides = crate::entries::ride_envelopes(conversation);
    rides.set_after_results(rides_after_results(admission));
    let mut prompt = broca_core::compaction_v2::render::deliveries_only_with_rides(
        &opts.prompt,
        &entries,
        &rides,
    )
    .map_err(LoopError::Parts)?;
    if let Some(enrollment) = enrollment {
        crate::enroll::without_suppressed(&mut prompt, enrollment);
    }
    let opts = broca_core::compaction_v2::render::options(&opts, prompt);
    broca_core::compaction_v2::systems::view(opts, &admission.global_system)
        .map_err(LoopError::Parts)
}
