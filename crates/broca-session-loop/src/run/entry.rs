//! The run loop's entry point, and how its errors convert.

use super::*;
use crate::parts::NotingFailure;

fn model_follow<W: Writer>(
    writer: &W,
    admission: &Admission,
) -> Option<broca_session_store::record::ModelFollow> {
    if admission
        .send
        .submission_id
        .as_deref()
        .is_some_and(|id| writer.operations().is_pending_selected_turn(id))
    {
        // The guard's tier checks the session choice, not a caller override of it.
        return Some(broca_session_store::record::ModelFollow { tier: None });
    }
    writer.model_follow().cloned()
}

/// Writes the run's start, naming the setup parts [`store_setup`] stored. `refusal_schedule` is
/// what [`refusal_schedule`] decided. `facts` includes the previous numbering checkpoint and
/// any routing question abandoned in the opening batch. `enrolled` is the
/// record of the session's move onto the current compaction contract when this run makes it,
/// which its start's batch carries, and `last`, a pause or end the run starts with.
pub(super) async fn admit<W: Writer>(
    writer: &mut W,
    admission: &Admission,
    setup: Setup,
    refusal_schedule: Option<Value>,
    facts: StartFacts<'_>,
    enrolled: Option<broca_session_store::record::CompactionEnrolled>,
    last: Option<Record>,
) -> Result<u64, LoopError> {
    let Setup {
        parts: setup,
        manifest_rest,
        hooks_manifest,
        render_identity,
    } = setup;
    let tool_names = admission
        .tools
        .iter()
        .map(|tool| tool.name.clone())
        .collect();
    let mut config = serde_json::Map::new();
    if writer.admit_mid_run_apply() || mid_run::declared(writer.operations()) {
        config.insert("mid_run_apply".into(), json!(true));
    }
    config.insert("tool_choice".into(), json!(admission.tool_choice));
    config.insert("generation".into(), json!(admission.generation));
    if let Some(limit) = admission.asked_context_limit {
        config.insert("asked_context_limit".into(), json!(limit));
    }
    if admission.routed_limits {
        config.insert("routed_limits".into(), json!(true));
        if let Some(limits) = &admission.route_limits {
            config.insert("route_limits".into(), json!(limits));
        }
    }
    if !admission.provider_options.is_null() {
        config.insert(
            "provider_options".into(),
            admission.provider_options.clone(),
        );
    }
    // A plan that asks for part numbers in the model's view freezes that on the run, as today.
    if frozen_render_tags(admission) {
        config.insert("render_tags".into(), json!(true));
    }
    // Computed tag rules start after the highest number the session has shown.
    config.insert(
        "computed_tags".into(),
        json!({ "checkpoint": facts.checkpoint }),
    );
    config.insert("context_epoch".into(), json!(0));
    if !admission.stop_when.is_empty() {
        config.insert("stop_when".into(), json!(admission.stop_when));
    }
    if let Some(budget) = &admission.budget {
        config.insert("budget".into(), json!(budget));
    }
    if admission.account_limit_pause {
        config.insert("account_limit_pause".into(), json!(true));
    }
    // The members the current run config serializes only when set.
    for (key, value) in [
        (
            "turn_directives_v1",
            to_value(admission.directives.as_ref())?,
        ),
        ("work_class", to_value(admission.work_class.as_ref())?),
        ("account_route", to_value(admission.account_route.as_ref())?),
        (
            "served_provider",
            to_value(admission.served_provider.as_ref())?,
        ),
        ("trust_id", to_value(admission.trust_id.as_ref())?),
        ("variant", to_value(admission.variant.as_ref())?),
        (
            "context_management",
            to_value(admission.context_management.as_ref())?,
        ),
        (
            "tools_were_omitted",
            admission.tools_were_omitted.then_some(json!(true)),
        ),
    ] {
        if let Some(value) = value {
            config.insert(key.into(), value);
        }
    }
    let mut choices = serde_json::Map::new();
    choices.insert("config".into(), Value::Object(config));
    if !admission.transport.is_empty() {
        choices.insert("transport".into(), json!(admission.transport));
    }
    if let Some(hooks) = hooks_manifest {
        choices.insert(broca_session_store::record::HOOKS_MANIFEST.into(), hooks);
    }
    if let Some(rest) = manifest_rest {
        choices.insert("manifest".into(), rest);
    }
    let mut record = facts.record_choices(admission)?;
    if let Some(id) =
        spend_limit::queued_placement_id(last.as_ref(), admission, writer.operations())
    {
        record.insert("queued_placement_id".into(), json!(id));
    }
    choices.insert("record".into(), Value::Object(record));
    let mut records = Vec::new();
    if writer.operations().setup_changed(&setup, &admission.model) {
        records.push(Record::SetupStub(SetupStub {
            parts: setup.clone(),
            model: admission.model.clone(),
            tool_names,
            render_key: Some(
                crate::parts::render_key(&admission.render_config).map_err(LoopError::Parts)?,
            ),
        }));
    }
    let message_marks = to_value(admission.send.message_marks.as_ref())?;
    records.push(Record::RunStart(Box::new(RunStart {
        imported_ids: None,
        render_identity,
        model_follow: model_follow(writer, admission).map(Box::new),
        refuse_spend_limit: admission.send.refuse_spend_limit.then_some(true),
        named_speaker: broca_session_store::record::marks_name_speaker(message_marks.as_ref()),
        kept_notice: broca_session_store::record::marks_kept_notice(message_marks.as_ref()),
        message_marks,
        run_id: admission.run_id.clone(),
        model: admission.model.clone(),
        setup,
        renderer_version: admission.renderer_version,
        submission_id: admission.send.submission_id.clone(),
        send_id: admission.send.send_id.clone(),
        request_identity_digest: admission.send.request_identity_digest.clone(),
        ts_ms: admission.ts_ms,
        written_at_ms: admission.written_at_ms,
        session_class: admission.send.session_class.clone(),
        retention_secs: admission.send.retention_secs,
        title: admission.send.title.clone(),
        context_limit: admission.context_limit,
        service_tier: admission.service_tier.map(|tier| tier.as_str().to_owned()),
        route_decision_id: admission.route_decision_id.clone(),
        compaction_plan_version: admission.compaction_plan_version,
        auth_selection: admission
            .auth_selection
            .as_ref()
            .map(|selection| {
                crate::spend_limit::FirstStepGrant::selection_value(
                    selection,
                    facts.spend_budget,
                    &admission.render_config,
                )
            })
            .transpose()
            .map_err(|e| LoopError::Parts(e.to_string()))?,
        run_choices: Some(Value::Object(choices)),
        origin: Some(json!({ "kind": "fresh" })),
        principal: to_value(admission.send.principal.as_ref())?,
        scope: to_value(admission.send.scope.as_ref())?,
        hooks: to_value(admission.send.hooks.as_ref())?,
        keep_warm: admission
            .keep_warm
            .as_ref()
            .map(serde_json::to_value)
            .transpose()
            .map_err(|e| LoopError::Parts(e.to_string()))?,
        on_restart: admission
            .on_restart
            .map(serde_json::to_value)
            .transpose()
            .map_err(|e| LoopError::Parts(e.to_string()))?,
        seeded: None,
        refusal_schedule,
    })));
    for message in &admission.input {
        records.push(Record::Input(Input {
            media: Vec::new(),
            run_id: admission.run_id.clone(),
            placement: Placement::RunInput,
            message: Arc::new(message.clone()),
            written_at_ms: admission.written_at_ms,
            submission_id: None,
            notice: None,
            tags_v1: None,
            receipt_seq: None,
            pruned: Vec::new(),
        }));
    }
    records.extend(plan_notes::change_records(admission, writer));
    // So is the session's enrollment, in the same batch as the start that moves it onto the
    // contract: once the batch commits, the session is enrolled for good.
    if let Some(enrolled) = enrolled {
        records.push(Record::CompactionEnrolled(enrolled));
    }
    // And the storage policy the send freezes: the batch that holds the send holds its policy.
    if let Some(policy) = &admission.send.retention_policy {
        records.push(Record::Retention(broca_session_store::record::Retention {
            event: broca_session_store::record::RetentionEvent::Set,
            at_ms: admission.written_at_ms.or(admission.ts_ms).unwrap_or(0),
            policy: Some(policy.clone()),
        }));
    }
    records.extend(last);
    // The start's seq is the one the batch took, which a writer shared with the session actor
    // knows only once it is appended.
    let position = records
        .iter()
        .position(|record| matches!(record, Record::RunStart(_)))
        .expect("the batch holds the run's start") as u64;
    if crate::repetition::requires_cycle_guidance(&admission.render_config) {
        writer.require_cycle_guidance().await?;
    }
    // The start's render config stores the persistent reasoning mode. Require `record-fields/v8`
    // so older builds do not resume the run without that mode.
    if persistent::holds_mode(admission) {
        writer.require_persistent_reasoning().await?;
    }
    let first = writer.append(&records, true).await?;
    Ok(first + position)
}

impl From<SessionError> for LoopError {
    fn from(error: SessionError) -> Self {
        LoopError::Session(error)
    }
}

/// What `read` makes of the stored parts a run is prepared from. When it stops at a part that only
/// couldn't be read just now, the run is refused for the moment, as when a helper it needs is
/// missing, so its caller can ask for it again. A damaged part refuses it for good.
pub fn read_for_run<T>(
    parts: &dyn Parts,
    read: impl FnOnce(&dyn Parts) -> Result<T, LoopError>,
) -> Result<T, LoopError> {
    let noted = NotingFailure::new(parts);
    read(&noted).map_err(|error| refused_for_now(noted.passes(), error))
}

/// `error`, which kept a run from starting, as the refusal it is when its reason `passes`.
fn refused_for_now(passes: bool, error: LoopError) -> LoopError {
    match error {
        LoopError::Parts(text) if passes => {
            LoopError::Refused(broca_core::RunError::Transient(text))
        }
        error => error,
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

pub(super) struct StartFacts<'a> {
    /// Highest part number the session has shown; the run's numbering continues after it.
    pub(super) checkpoint: u64,
    pub(super) abandoned_routing_admission: Option<&'a str>,
    pub(super) spend_budget: Option<&'a crate::spend_limit::RunBudget>,
    /// The run may go on with another key.
    pub(super) prepaid_continue: bool,
}

impl StartFacts<'_> {
    pub(super) fn record_choices(
        &self,
        admission: &Admission,
    ) -> Result<serde_json::Map<String, Value>, LoopError> {
        let mut record = serde_json::Map::new();
        if let Some(version) = admission.marker_order_version {
            record.insert("marker_order_version".into(), json!(version));
        }
        if let Some(sent_by) = to_value(admission.send.sent_by.as_ref())? {
            record.insert("sent_by".into(), sent_by);
        }
        if let Some(id) = self.abandoned_routing_admission {
            record.insert("abandoned_routing_admission".into(), json!(id));
        }
        if self.prepaid_continue {
            record.insert("prepaid_continue".into(), Value::Bool(true));
        }
        Ok(record)
    }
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
            .map(broca_records::account_identity::evidence_account),
        &admission.render_config,
        (seams.now_ms)(),
    )
    .await?;
    refuse_first_protocol_compaction(writer)?;
    refuse_unbuilt(&admission)?;
    // A session on the current compaction contract stays on it, and a new run on it freezes the
    // plan version broca records today. A session that ran outside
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
        let system = read_for_run(&*parts, |parts| {
            global_system(writer, parts, &mut input, &admission)
        })?;
        admission.global_system = Arc::new(system);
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
    if model_follow(writer, &admission).is_some()
        && (admission.route_decision_id.is_some() || admission.account_route.is_some())
    {
        return Err(LoopError::Unsupported(
            "a run with a caller route cannot follow the session's model",
        ));
    }
    // The run numbers its messages' parts by its own computed rules, after the highest number
    // the session has shown, as its start freezes them. On the compaction contract, requests
    // show the projection's numbers instead, but the run's numbering rules are still recorded.
    let previous_cut_run = signed_floor::drops_reasoning(&admission.render_config)
        .then(|| signed_floor::Prior::of(writer))
        .flatten();
    let noted = NotingFailure::new(&*parts);
    let checkpoint = shown_high(
        writer,
        &noted,
        signed_floor::drops_reasoning(&admission.render_config),
        &run_facts::held(seams),
    )
    .await
    .map_err(|error| refused_for_now(noted.passes(), error))?;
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
    let mut noted = NotingFailure::new(&mut *parts);
    let setup = store_setup(&mut noted, &mut admission)
        .map_err(|error| refused_for_now(noted.passes(), error))?;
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
    // A run refused before it started is written in one batch with its end, and one routing
    // refused at a spending limit in one batch with its pause, or with its end when its caller
    // already cancelled it: such a start is never durable alone.
    let (starting, starts_at) = spend_limit::starting_record(seams, &admission)?.unzip();
    // The question belongs to the terminal batch. Writing a Pause here would tell
    // subscribers that the run waited for a person when it never did.
    let abandoned_routing_admission = match &starting {
        Some(Record::RunEnd(_)) => seams
            .account_continue
            .and_then(|accounts| accounts.spend_at_admission())
            .map(|question| spend_limit::abandoned_admission(question, &admission.run_id))
            .transpose()?,
        _ => None,
    };
    if let Some(ready) = &seams.model_call_ready {
        ready.may_start_run().await.map_err(LoopError::Refused)?;
    }
    let start_seq = admit(
        &mut placed,
        &admission,
        setup,
        refusal_schedule,
        StartFacts {
            checkpoint,
            abandoned_routing_admission,
            spend_budget: seams
                .account_continue
                .and_then(|accounts| accounts.spend_budget()),
            prepaid_continue: starts_at.is_none()
                && seams.account_continue.is_some_and(|accounts| {
                    let auth = accounts.initial_auth();
                    let selection = run_selection(seams, &admission);
                    crate::key_search::may_use_another_key(
                        accounts.paid_key_enabled()
                            && attempt::prepaid::initial_permission(
                                auth,
                                selection,
                                &admission.run_id,
                                admission.route_decision_id.as_deref(),
                            ),
                        crate::key_search::searches_another_key_at_a_limit()
                            && crate::key_search::can_start(auth, selection, &admission.run_id)
                            && selection
                                .is_some_and(|selection| accounts.is_metered_key(selection)),
                    )
                }),
        },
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
        Some(spend_limit::StartsAt::Refused) | None => {}
    }
    let refused = matches!(starts_at, Some(spend_limit::StartsAt::Refused));
    let compaction =
        match compaction_ctx(&placed, parts, &admission, seams, true, previous.as_ref()).await {
            Ok(compaction) => compaction,
            // The refused run has ended already, so nothing here may fail it a second time.
            Err(error) if refused => {
                tracing::warn!(target: "compaction", run_id = %admission.run_id, ?error,
                    "could not set up the compaction state of a run refused at its start");
                None
            }
            Err(error) => return Err(error),
        };
    let finished = if refused {
        finished(&placed, RunFinishReason::Error)
    } else {
        match seams.pause_for_auth_at_start.clone() {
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
                    (Some(preparing), None),
                ))
                .await?
            }
        }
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
