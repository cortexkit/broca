use super::*;

/// Find still-renderable note anchors for the next run's delivery decision. This is a
/// preview of the selected view, not permission to insert a note partway through a run.
pub async fn next_note_anchors<W: Writer>(
    writer: &W,
    parts: &dyn Parts,
    bind: &broca_protocol::BindIdentity,
) -> Result<std::collections::BTreeSet<u64>, LoopError> {
    next_note_anchors_for(writer, parts, bind, None).await
}

pub async fn next_note_anchors_for<W: Writer>(
    writer: &W,
    parts: &dyn Parts,
    bind: &broca_protocol::BindIdentity,
    route: Option<(&ModelHandle, &Value)>,
) -> Result<std::collections::BTreeSet<u64>, LoopError> {
    let Some(plan) = writer
        .operations()
        .plan
        .as_ref()
        .filter(|plan| plan.has_rendered_notes())
    else {
        return Ok(Default::default());
    };
    let step = writer
        .operations()
        .run
        .as_ref()
        .map_or(1, |run| run.completed_steps + 1);
    let (opts, admission) = Box::pin(base_request(
        writer,
        parts,
        bind,
        step,
        true,
        true,
        RoutePreview::Note(route),
    ))
    .await?;
    let mut frozen: broca_provider::wire::FrozenRenderConfig =
        serde_json::from_value(admission.render_config.as_ref().clone())
            .map_err(|error| LoopError::Parts(format!("the next plan-note route: {error}")))?;
    // Until routing identifies the next renderer, don't assume it will echo reasoning.
    // Keeping a spare delivery does not change the request when the original still renders.
    if route.is_none() && frozen.family_id != broca_provider::spec::WireFamilyId::AnthropicMessages
    {
        return Ok(Default::default());
    }
    if route.is_none() {
        frozen.reasoning = broca_provider::policy::ReasoningPolicy::None;
    }
    let visible = plan_notes::rendering_anchors(Some(&frozen), &opts, false);
    Ok(plan
        .notes
        .iter()
        .map(|delivery| delivery.anchor)
        .filter(|anchor| visible.contains(anchor))
        .collect())
}

/// A synthetic next request uses the prospective view but does not write a run or a delivery.
pub async fn offline_next_media_request<W: Writer>(
    writer: &W,
    parts: &dyn Parts,
    bind: &broca_protocol::BindIdentity,
    step: u64,
) -> Result<CallOptions, LoopError> {
    let (opts, admission) =
        base_request(writer, parts, bind, step, true, true, RoutePreview::Frozen).await?;
    let opts = project_step(writer, &admission, step, opts)?;
    let route = broca_core::provider_errors::recorded_render_route(
        &admission.render_config,
        opts.target_model.as_ref(),
    );
    if broca_core::provider_errors::legacy_anthropic_echo_on_route(route) {
        return Err(LoopError::Unsupported(
            broca_core::provider_errors::LEGACY_ANTHROPIC_ECHO,
        ));
    }
    if broca_core::provider_errors::legacy_tool_name_aliases_on_route(route) {
        return Err(LoopError::Unsupported(
            broca_core::provider_errors::LEGACY_TOOL_NAME_ALIASES,
        ));
    }
    Ok(opts)
}

/// The settings the session's latest run would send its next step with: what its start froze, with
/// every refreeze and plan change it took since.
pub(crate) async fn latest_settings<W: Writer>(
    writer: &W,
    parts: &dyn Parts,
) -> Result<Admission, LoopError> {
    let run = writer
        .operations()
        .run
        .as_ref()
        .ok_or(LoopError::Unsupported("a session with no run"))?;
    let step = run.completed_steps + 1;
    let mut admission = frozen_admission(run, parts)?;
    mid_run::read(writer, parts, &run.run_id, step)
        .await?
        .overlay(&mut admission, step);
    Ok(admission)
}

/// The previous attempt's settings needed to build the next history, without its prompt.
#[derive(Clone, Copy)]
pub struct HistoryRequestConfig<'a> {
    pub run_id: &'a str,
    pub step_id: u64,
    pub render_config: &'a Value,
    /// The attempt's ledger position when the run's model settings can have changed.
    pub settings_seq: Option<u64>,
}

impl<'a> From<&'a broca_core::RecordedRequest> for HistoryRequestConfig<'a> {
    fn from(request: &'a broca_core::RecordedRequest) -> Self {
        Self {
            run_id: &request.run_id.0,
            step_id: request.step_id.0,
            render_config: &request.config.frozen_render_config,
            settings_seq: None,
        }
    }
}

/// Render the history a new run would take from the prospective view, using the previous run's
/// frozen model, system and tools. The new input has not been placed in the transcript yet.
pub async fn next_history_request<W: Writer>(
    writer: &W,
    parts: &dyn Parts,
    bind: &BindIdentity,
    target: Option<&ModelHandle>,
    previous: Option<HistoryRequestConfig<'_>>,
) -> Result<(CallOptions, Arc<Value>, bool), LoopError> {
    let step = writer
        .operations()
        .run
        .as_ref()
        .map_or(1, |run| run.completed_steps + 1);
    // Keep the projection's state out of the exact history comparison.
    let (opts, admission) = Box::pin(base_request(
        writer,
        parts,
        bind,
        step,
        true,
        true,
        previous.map_or(RoutePreview::Frozen, RoutePreview::History),
    ))
    .await?;
    let opts = plan_notes::project_for(writer, &admission, opts, target)?;
    let render_tags = frozen_render_tags(&admission);
    Ok((opts, admission.render_config, render_tags))
}

/// A request rebuilt from the stored session without a provider or tool plane. A run whose
/// plan names a compaction provider renders from the view recorded as applied for the step.
pub async fn offline_request<W: Writer>(
    writer: &W,
    parts: &dyn Parts,
    bind: &BindIdentity,
    step_id: u64,
) -> Result<CallOptions, LoopError> {
    offline_request_for(writer, parts, bind, step_id, false).await
}

/// [`offline_request`] for a media renderer, which tags each message holding media only after
/// preparing its attachments.
pub async fn offline_media_request<W: Writer>(
    writer: &W,
    parts: &dyn Parts,
    bind: &BindIdentity,
    step_id: u64,
) -> Result<CallOptions, LoopError> {
    offline_request_for(writer, parts, bind, step_id, true).await
}

async fn offline_request_for<W: Writer>(
    writer: &W,
    parts: &dyn Parts,
    bind: &broca_protocol::BindIdentity,
    step_id: u64,
    defer_media_tags: bool,
) -> Result<CallOptions, LoopError> {
    // A replay keeps the session state as it stood at the recorded attempt. Box the request
    // projection so its future does not add to the replay's inline state.
    let (opts, admission) = Box::pin(base_request(
        writer,
        parts,
        bind,
        step_id,
        defer_media_tags,
        false,
        RoutePreview::Frozen,
    ))
    .await?;
    let opts = project_step(writer, &admission, step_id, opts)?;
    let route = broca_core::provider_errors::recorded_render_route(
        &admission.render_config,
        opts.target_model.as_ref(),
    );
    if broca_core::provider_errors::legacy_anthropic_echo_on_route(route) {
        return Err(LoopError::Unsupported(
            broca_core::provider_errors::LEGACY_ANTHROPIC_ECHO,
        ));
    }
    if broca_core::provider_errors::legacy_tool_name_aliases_on_route(route) {
        return Err(LoopError::Unsupported(
            broca_core::provider_errors::LEGACY_TOOL_NAME_ALIASES,
        ));
    }
    Ok(opts)
}

fn project_step<W: Writer>(
    writer: &W,
    admission: &Admission,
    step: u64,
    opts: CallOptions,
) -> Result<CallOptions, LoopError> {
    let has_notes = writer
        .operations()
        .plan
        .as_ref()
        .is_some_and(|plan| plan.has_rendered_notes());
    let source = if has_notes {
        plan_notes::project(writer, admission, opts.clone())?
    } else {
        opts.clone()
    };
    if let Some(route) = crate::refusal::recorded_route(
        writer.operations(),
        &admission.render_config,
        step,
        &source,
    )? {
        let fallback = plan_notes::project_for(writer, admission, opts, Some(&route.model))?;
        if plan_notes::fallback_carries(writer, admission)
            && crate::refusal::carries_notes(&admission.render_config, &fallback)
        {
            return Ok(fallback);
        }
    }
    Ok(source)
}

#[derive(Clone, Copy)]
enum RoutePreview<'a> {
    Frozen,
    Note(Option<(&'a ModelHandle, &'a Value)>),
    History(HistoryRequestConfig<'a>),
}

pub(super) async fn historical_route_inputs<W: Writer, P: Provider>(
    writer: &W,
    parts: &dyn Parts,
    bind: &BindIdentity,
    provider: &P,
    step: u64,
) -> Result<(bool, Vec<Message>), LoopError> {
    let (source, admission) =
        base_request(writer, parts, bind, step, true, false, RoutePreview::Frozen).await?;
    let fallback = plan_notes::for_fallback(writer, &admission, provider, &source)?;
    let source = plan_notes::project(writer, &admission, source)?;
    let allowed =
        plan_notes::fallback_allowed(writer, &admission, &source, fallback.as_ref(), false);
    Ok((allowed, source.prompt))
}

async fn base_request<W: Writer>(
    writer: &W,
    parts: &dyn Parts,
    bind: &broca_protocol::BindIdentity,
    step_id: u64,
    defer_media_tags: bool,
    prospective_view: bool,
    route: RoutePreview<'_>,
) -> Result<(CallOptions, Admission), LoopError> {
    refuse_first_protocol_compaction(writer)?;
    let run = writer
        .operations()
        .run
        .as_ref()
        .ok_or(LoopError::Unsupported("a session with no run"))?;
    let mut admission = if let RoutePreview::History(previous) = route {
        let run_id = previous.run_id;
        let step = previous.step_id;
        let mut admission = if let Some(seq) = previous.settings_seq {
            let run = start_config::run_at_position(writer, run_id, seq).await?;
            frozen_admission(&run, parts)?
        } else {
            let start = writer
                .run_start(run_id)
                .await?
                .ok_or(LoopError::Unsupported(
                    "the previously sent run has no start",
                ))?;
            admission_of_start(&start, parts)?
        };
        mid_run::read_for_contract(
            writer,
            parts,
            run_id,
            step,
            admission.compaction_plan_version.is_some(),
        )
        .await?
        .overlay(&mut admission, step);
        admission.render_config = Arc::new(previous.render_config.clone());
        admission
    } else {
        let mut admission = frozen_admission(run, parts)?;
        mid_run::read(writer, parts, &run.run_id, step_id)
            .await?
            .overlay(&mut admission, step_id);
        admission
    };
    if let RoutePreview::Note(Some((model, config))) = route {
        admission.model = model.clone();
        admission.render_config = Arc::new(config.clone());
    }
    let compacted = match (
        admission.compaction_plan_version,
        admission.manifest.as_deref(),
    ) {
        (Some(_), Some(manifest)) => broca_core::compaction::item(manifest)
            .map_err(LoopError::Parts)?
            .is_some(),
        _ => false,
    };
    let note_preview = matches!(route, RoutePreview::Note(_));
    if note_preview && admission.render_config["family_id"] == "anthropic_messages" {
        let config = Arc::make_mut(&mut admission.render_config);
        config["renderer_version"] = broca_provider::families::ANTHROPIC_RENDERER_VERSION.into();
        if matches!(route, RoutePreview::Note(None))
            && config["reasoning"]["mode"] == "anthropic_interleaved"
        {
            config["reasoning"]["echo_scope"] =
                broca_core::provider_errors::ANTHROPIC_ECHO_SCOPE.into();
        }
    }
    // A prospective run that will cut reasoning previews its cut; any other request renders
    // with the history the current run renders with.
    let episodes = if note_preview && signed_floor::drops_reasoning(&admission.render_config) {
        let mut history = RenderHistory::from(render_episodes(writer, parts)?);
        history.signed_floor =
            signed_floor::preview_floor(writer, parts, &admission.model, &admission.render_config)
                .await?;
        Arc::new(history)
    } else {
        Arc::new(
            render_history(
                writer,
                parts,
                &mut ToolSetCache::default(),
                admission.mid_run.signed_floor.as_ref(),
            )
            .await?,
        )
    };
    let run_rules = run_tag_rules(writer, parts, &episodes, &RunFacts::default()).await?;
    let tools = Arc::clone(&admission.tools);
    let enrollment = writer.enrollment().await?;
    // Like a live step rebuilding its stored prompt, read back only released window content.
    // The view renderer reads any sealed entries it names separately, through the writer.
    let whole = if writer.conversation().released_ordinals().is_empty() {
        None
    } else {
        Some(Box::pin(crate::writer::whole_conversation(writer)).await?)
    };
    let mut opts = call_options(
        writer,
        &admission,
        &tools,
        &episodes,
        &run_rules,
        None,
        step_id,
        compacted,
        defer_media_tags,
        enrollment.as_ref(),
        None,
        whole.as_ref(),
    )?;
    drop(whole);
    let removals_step = match route {
        RoutePreview::History(previous) => previous.step_id + 1,
        _ => step_id,
    };
    let mut removals = if crate::responses_reasoning::ResponsesReasoningRemovals::applies(
        &admission.render_config,
    ) {
        let mut removals = writer
            .responses_reasoning_removals(
                &admission.run_id,
                writer.conversation().window_start(),
                None,
            )
            .await?;
        removals.apply(&mut opts, removals_step);
        Some(removals)
    } else {
        None
    };
    crate::budget::finalize_tool_choice(writer.operations(), &mut opts);
    if !compacted {
        let window = writer.conversation();
        let first_facts = window
            .window_entry(window.window_start())
            .and_then(|(_, state)| state.facts.as_deref());
        let durable_system = crate::entries::durable_system(opts.prompt.first(), first_facts);
        let opts = with_plan_system(writer, &admission, &durable_system, opts);
        return Ok((opts, admission));
    }
    let mut opts = crate::compaction::offline_prompt_with_view(
        writer,
        parts,
        &admission,
        bind,
        step_id,
        opts,
        (prospective_view, None),
    )
    .await?;
    if let Some(removals) = &mut removals {
        removals
            .cover(writer, &admission.run_id, &mut opts, removals_step)
            .await?;
    }
    Ok((opts, admission))
}
