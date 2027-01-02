//! Preparing a run on the session actor before spawning its executor.

use super::*;
use broca_session_loop::restart_timing::RestartTiming;

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// The run recovery carries on or ends: the session's unfinished `run`, under the request
    /// its start froze. The resumed run renders from its start record, not from this request;
    /// the request names what the executor resolves the run's provider by.
    pub(super) fn recovery_start(
        &self,
        run: &broca_session_store::fold::operations::Run,
    ) -> Result<Start, PartReadError> {
        if broca_session_loop::inert::held_run(run) {
            return Err(PartReadError::Damaged(
                "a marked run can only be prepared for cancellation".into(),
            ));
        }
        self.read_recovery_start(run)
    }

    pub(super) fn cancelled_recovery_start(
        &self,
        run: &broca_session_store::fold::operations::Run,
        cancel: &CancellationToken,
    ) -> Result<Start, PartReadError> {
        if !cancel.is_cancelled() {
            return Err(PartReadError::Damaged(
                "close-out cannot be prepared before cancellation is requested".into(),
            ));
        }
        self.read_recovery_start(run)
    }

    fn read_recovery_start(
        &self,
        run: &broca_session_store::fold::operations::Run,
    ) -> Result<Start, PartReadError> {
        let start = run
            .start
            .as_ref()
            .ok_or_else(|| format!("the run {} has no start in the session", run.run_id))
            .map_err(PartReadError::Damaged)?;
        let admission = admission_checked(start, &self.parts)?;
        let mut request: broca_protocol::SubmissionRequest =
            serde_json::from_value(serde_json::json!({
                "model": admission.model,
                "route_decision_id": admission.route_decision_id,
                "input": [],
                "tools": admission.tools,
                "policy_allowed": admission.tools.iter().map(|tool| &tool.name).collect::<Vec<_>>(),
                "tool_choice": admission.tool_choice,
                "generation": admission.generation,
                "stop_when": admission.stop_when,
                "context_limit": admission.context_limit,
                "on_restart": admission.on_restart,
            }))
            .map_err(|error| {
                PartReadError::Damaged(format!("the run's frozen request: {error}"))
            })?;
        request.refuse_spend_limit =
            broca_session_loop::spend_limit::CheckWait::refuses_at_limit(start);
        Ok(Start {
            conversation_key: None,
            run_id: RunId(run.run_id.clone()),
            one_shot: false,
            request,
            title: None,
            send_id: None,
            identity: None,
            sent_by: None,
            scope: self.ownership().map_err(PartReadError::Damaged)?.scope,
            // The run renders from its own start, which recorded any manifest and label.
            manifest: None,
            session_class: None,
            prepared: Prepared::default(),
            message_marks: None,
        })
    }

    /// Starts a run of `start` on the idle session: a send's own run, whose sender's `reply`
    /// waits for the run's start to be durable or for its refusal, or one `drained` from the
    /// queue, which no sender waits on. In any other `mode` the session's latest run goes on or
    /// ends instead of a new one starting: its start is already durable, so the sender hears
    /// `active` at once.
    pub(super) async fn start_run(
        &mut self,
        start: Start,
        drained: Option<Drained>,
        reply: Option<oneshot::Sender<SendOutcome>>,
        mode: StoreRunMode,
    ) {
        self.start_run_with_preview(
            start,
            drained,
            reply,
            mode,
            None,
            &mut send_preview::SendPhases::default(),
        )
        .await;
    }

    pub(super) async fn start_run_with_preview(
        &mut self,
        start: Start,
        drained: Option<Drained>,
        reply: Option<oneshot::Sender<SendOutcome>>,
        mode: StoreRunMode,
        mailbox: Option<&mut Commands>,
        phases: &mut send_preview::SendPhases,
    ) {
        self.sign_in_open_owed = false;
        self.sign_in_open_deadline = None;
        self.start_run_under_timed(
            start,
            drained,
            reply,
            mode,
            CancellationToken::new(),
            (mailbox, phases),
        )
        .await;
        if self.run.is_none() && self.sign_in_in_flight.is_some() {
            send_phase!(phases, PauseRearm, self.finish_sign_in_check(None).await);
            send_phase!(phases, PauseRearm, self.arm_account_limit().await);
        }
    }

    pub(super) async fn start_run_under_timed(
        &mut self,
        start: Start,
        drained: Option<Drained>,
        reply: Option<oneshot::Sender<SendOutcome>>,
        mode: StoreRunMode,
        cancel: CancellationToken,
        (mailbox, phases): (Option<&mut Commands>, &mut send_preview::SendPhases),
    ) {
        let started = std::time::Instant::now();
        let before = phases.preview.total + phases.recovery;
        // Whoever asked for the run was told of a refusal already.
        let _ = Box::pin(self.start_run_under_with_preview(
            start,
            drained,
            reply,
            mode,
            cancel,
            (mailbox, phases),
        ))
        .await;
        phases.setup += started
            .elapsed()
            .saturating_sub(phases.preview.total + phases.recovery - before);
    }

    /// [`Self::start_run`], under `cancel`, which a caller's cancel trips. A token tripped before
    /// the run starts ends a resumed paused run `Cancelled` at once (`end_paused`).
    pub(super) async fn start_run_under(
        &mut self,
        start: Start,
        drained: Option<Drained>,
        reply: Option<oneshot::Sender<SendOutcome>>,
        mode: StoreRunMode,
        cancel: CancellationToken,
    ) {
        // Whoever asked for the run was told of a refusal already.
        let _ = Box::pin(self.start_run_under_with_preview(
            start,
            drained,
            reply,
            mode,
            cancel,
            (None, &mut send_preview::SendPhases::default()),
        ))
        .await;
    }

    /// [`Self::start_run`] for the session's paused run, which is to go on. The error is why its
    /// preparation failed, with nothing written, and says whether the same can succeed later.
    pub(super) async fn resume_run(&mut self, start: Start) -> Result<(), PartReadError> {
        self.sign_in_open_owed = false;
        self.sign_in_open_deadline = None;
        Box::pin(self.start_run_under_with_preview(
            start,
            None,
            None,
            StoreRunMode::Resume,
            CancellationToken::new(),
            (None, &mut send_preview::SendPhases::default()),
        ))
        .await
    }

    async fn start_run_under_with_preview(
        &mut self,
        mut start: Start,
        drained: Option<Drained>,
        mut reply: Option<oneshot::Sender<SendOutcome>>,
        mode: StoreRunMode,
        cancel: CancellationToken,
        (mailbox, phases): (Option<&mut Commands>, &mut send_preview::SendPhases),
    ) -> Result<(), PartReadError> {
        if self.terminal_quarantined(&start.run_id.0) || self.pending_terminal(&start.run_id.0) {
            let error = PartReadError::Transient(crate::spend_card::terminal::REFUSAL.to_owned());
            if let Some(reply) = reply {
                let _ = reply.send(SendOutcome::Error(
                    crate::spend_card::terminal::REFUSAL.to_owned(),
                ));
            }
            return Err(error);
        }
        // No run starts or goes on from a pause while everything this session runs is being stopped.
        // Timers, late results and repeated sends wait before they come here, so that they lose
        // nothing (see `StoreActor::stop_all_over`). A start that comes here all the same is
        // refused.
        if self.stop_alls.hold_runs() && !self.only_ends(mode, &cancel) {
            let error = PartReadError::Transient(
                "everything this session runs is being stopped. Try again in a moment.".into(),
            );
            if mode != StoreRunMode::Fresh {
                self.stop_alls.defer_other();
            }
            return Err(self
                .refuse_run_preparation(&start.run_id, drained.as_ref(), reply, error)
                .await);
        }
        if cancel.is_cancelled() {
            self.stop_waiting_repeat();
        }
        let folder_permit = if mode == StoreRunMode::Fresh {
            match self.checked_start_folder(&mut start).await {
                Ok(permit) => permit,
                Err(error) => {
                    return Err(self
                        .refuse_start_folder(&start.run_id, drained.as_ref(), reply, error)
                        .await);
                }
            }
        } else {
            None
        };
        // The executor can write a RunStart even when spending pauses before the first dispatch.
        // Fence the fresh start before handing it over; a resumed run has already started.
        if mode == StoreRunMode::Fresh
            && (start.request.service_tier.is_none()
                || start
                    .manifest
                    .as_deref()
                    .is_some_and(service_tier::manifest_has_tier))
        {
            if let Err(error) = self.require_tier_floor().await {
                return Err(self
                    .refuse_run_preparation(&start.run_id, drained.as_ref(), reply, error)
                    .await);
            }
        }
        let timing = RestartTiming::new(&self.key, &start.run_id.0, self.restart_admitting);
        let started = timing.start();
        let recovery_started = std::time::Instant::now();
        let recovery = self.track_recovery();
        phases.recovery += recovery_started.elapsed();
        timing.finish("track_recovery", started);
        if let Err(error) = recovery {
            if !self.only_ends(mode, &cancel) {
                let error = PartReadError::Transient(if queued::disk_is_full(&error) {
                    queued::no_room()
                } else {
                    format!("cannot register session recovery: {error}")
                });
                return Err(self
                    .refuse_run_preparation(&start.run_id, drained.as_ref(), reply, error)
                    .await);
            }
            tracing::warn!(
                target: "lifecycle",
                session = %self.key.session,
                run_id = %start.run_id.0,
                %error,
                "a run is ended although its session could not be registered for recovery",
            );
        }
        // A run is starting, so a timer armed for an account-limit pause no longer applies. A
        // run refused above leaves it armed: the pause it was built from still stands.
        self.account_limit_timer = None;
        if self.warm.as_ref().is_some_and(|warm| warm.held) {
            // Count an in-flight warm before resuming the same batch, which shares its budget.
            timing
                .measure("finish_pending_warm", self.finish_pending_warm())
                .await;
        } else if let Some(warm) = self.warm.as_mut().filter(|warm| warm.idle_auto) {
            // The run doesn't wait for a warm of the finished run before it. The provider bills a
            // warm it accepted, so its end is still taken, beside this run or after it.
            warm.overtaken = true;
        }
        if let Some(registry) = &self.registry {
            registry.stop_idle_warm(&self.key, "real_run");
        }
        let marked_close_out =
            mode == StoreRunMode::Resume && cancel.is_cancelled() && self.inert_run();
        let started = timing.start();
        let mut media = match mode {
            StoreRunMode::Seal(_) => None,
            _ if marked_close_out => None,
            _ => Some(send_phase!(phases, RunMedia, self.run_media().await)),
        };
        timing.finish("run_media", started);
        let Start {
            run_id,
            one_shot,
            mut request,
            title,
            send_id,
            identity,
            conversation_key,
            sent_by,
            scope,
            manifest,
            session_class,
            prepared,
            message_marks,
        } = start;
        // A queued send took its inherited limit when it was accepted. One accepted by an earlier
        // version took the window that the run before it froze.
        if mode == StoreRunMode::Fresh
            && request
                .inherit_frozen
                .contains(&broca_protocol::request::InheritedParam::ContextLimit)
        {
            request.context_limit = self.asked_context_limit();
        }
        // The executor resolves the send's credential selection; only the result is frozen.
        let auth = request.auth.take();
        // A plan whose hooks a refresh changed governs the runs that start after it was accepted,
        // also while the rest of it still waits.
        let only_ends = self.only_ends(mode, &cancel);
        let hooks = self.session_hook_plane().and_then(|plane| {
            let newer = match (mode, &manifest) {
                (StoreRunMode::Fresh, Some(manifest)) => read_checked(&self.parts, |parts| {
                    broca_session_loop::plan::newer_hooks_manifest(
                        self.session.operations(),
                        parts,
                        Some(manifest),
                    )
                })?,
                _ => None,
            };
            Ok((plane, newer))
        });
        let (hook_plane, hooks_manifest) = match hooks {
            Ok(hooks) => hooks,
            // No hook is asked about a run that only ends.
            Err(error) if only_ends => {
                tracing::warn!(
                    target: "lifecycle",
                    session = %self.key.session,
                    run_id = %run_id.0,
                    %error,
                    "a run is ended although the plan of its session's hooks could not be read",
                );
                (None, None)
            }
            Err(error) => {
                let text = format!("the plan of the run's hooks could not be read: {error}");
                let error = match error {
                    PartReadError::Transient(_) => PartReadError::Transient(text),
                    PartReadError::Damaged(_) => PartReadError::Damaged(text),
                };
                return Err(self
                    .refuse_run_preparation(&run_id, drained.as_ref(), reply, error)
                    .await);
            }
        };
        let run_cache = match mode {
            StoreRunMode::Fresh => {
                match self.run_cache(request.cache.as_ref(), manifest.as_deref()) {
                    Ok(run_cache) => Some(run_cache),
                    Err(error) => {
                        let error = PartReadError::Damaged(format!(
                            "the run's cache policy could not be read: {error}"
                        ));
                        return Err(self
                            .refuse_run_preparation(&run_id, drained.as_ref(), reply, error)
                            .await);
                    }
                }
            }
            _ => None,
        };
        // Fresh runs take the selected cache policy; resumed runs use their recorded policy.
        let fresh_warming = run_cache
            .as_ref()
            .and_then(|run_cache| run_cache.keep_warm.as_ref());
        let started = timing.start();
        let keep_warm = if marked_close_out || request.refuse_spend_limit {
            None
        } else {
            send_phase!(
                phases,
                KeepWarm,
                self.keep_warm_for(fresh_warming, mode, &mut media).await
            )
        };
        timing.finish("keep_warm_restore", started);
        // Every run's model steps carry a seal a graceful stop trips (`stop_for_shutdown`):
        // keep-warm's, on which each send is noted, or one that keeps no request, since nothing
        // sends it again. A run sealing a stopped run gets that run's seal, which holds the
        // attempt the stop cut.
        let stopped_seal = self.stopped_seal.take();
        debug_assert!(
            stopped_seal.is_none()
                || matches!(mode, StoreRunMode::Seal(_))
                || (mode == StoreRunMode::Resume && cancel.is_cancelled())
        );
        let seal = match (&keep_warm, stopped_seal) {
            (_, Some(seal)) => Some(seal),
            (Some((driver, _)), None) => {
                broca_core::keep_warm_wait::KeepWarmDriver::step_seal(&**driver)
            }
            (None, _) => None,
        }
        .unwrap_or_else(broca_core::ShutdownSeal::stop_only);
        let one_shot = one_shot || self.one_shot_runs.contains(&run_id);
        // Nobody looks after a chat while its computer has no network, so it waits. The caller
        // of a one-shot run waits in a call with a deadline of its own.
        let seal = if one_shot {
            seal
        } else {
            seal.waiting_out_outages()
        };
        let (keep_warm, warming) = match keep_warm {
            Some((driver, warming)) => (
                Some(driver as Arc<dyn broca_core::keep_warm_wait::KeepWarmDriver<_>>),
                Some(warming),
            ),
            None => (None, None),
        };
        let queued_service_tier = request.service_tier_level.take();
        let mut req = RunRequest::from_submission(
            request,
            run_id.clone(),
            self.key.clone(),
            broca_protocol::SubmissionId(String::new()),
        );
        match &drained {
            // The run consumes the queued send, whose message keeps the time it was accepted.
            Some(drained) => {
                req.submission_id = Some(drained.submission.clone());
                req.input_written_at_ms = drained.written_at_ms;
            }
            // A run started directly consumes no queued send; its input was written when it
            // was accepted, now unless its transforms were told another time.
            None => {
                req.submission_id = None;
                req.input_written_at_ms = prepared.at_ms.or_else(broca_core::clock::epoch_millis);
            }
        }
        if let Some(run_cache) = run_cache {
            req.cache = run_cache.cache;
            req.keep_warm = run_cache.keep_warm;
            req.inherit_frozen_cache = run_cache.inherit;
        }
        req.title = title;
        req.send_id = send_id;
        req.request_identity_digest = identity;
        req.scope = scope;
        req.head_turn = self.head_scoped;
        req.session_class = session_class;
        req.retention = prepared.retention;
        req.retention_policy = prepared.retention_policy;
        let step: broca_core::provider::LiveStepProgress = Arc::default();
        let (steer_yields, steer_yields_seen) = tokio::sync::watch::channel(Default::default());
        let note_route = if (mode == StoreRunMode::Fresh
            || !self.session.operations().model_wait_blocks_plan())
            && prepared.applies_refresh.is_none()
            && self
                .session
                .operations()
                .plan
                .as_ref()
                .and_then(|plan| plan.pending.as_ref())
                .is_some_and(|pending| {
                    matches!(
                        pending.policy.as_str(),
                        broca_core::plan_notes::NOTES_UNTIL_REBUILD
                            | broca_protocol::session_change::ON_NEXT_VIEW
                    )
                }) {
            Some(
                timing
                    .measure(
                        "note_route_preview",
                        Box::pin(self.preview_note_route(mailbox, phases)),
                    )
                    .await,
            )
        } else {
            None
        };
        // The sender of a message is answered once its run's start is durable, so until then it
        // may be waiting for this run.
        let asked_by = match (&reply, &sent_by) {
            (Some(_), Some(broca_protocol::BindPrincipal::Reserved { module_id })) => {
                Some(module_id.clone())
            }
            _ => None,
        };
        let provider_held_lifecycle = self.executor.provider_held_lifecycle();
        if let (Some(lifecycle), false) = (
            &provider_held_lifecycle,
            matches!(mode, StoreRunMode::Seal(_)),
        ) {
            lifecycle.run_starts(&self.key);
        }
        let control = RunControl {
            asked_by,
            sender_retry: mode != StoreRunMode::Fresh && reply.is_some(),
            steer_yields: Some(broca_core::tool_plane::SteerYields(steer_yields_seen)),
            clock: self.retention_clock.clone(),
            conversation_key,
            moved_here: self.moved_here(),
            cancel: Some(cancel.clone()),
            stop_requested: self
                .registry
                .as_ref()
                .map(|registry| registry.stopping_signal()),
            accepting_drain: self
                .registry
                .as_ref()
                .filter(|_| !crate::completion_session::is_completion_session(&self.key))
                .map(|registry| registry.accepting_drain_signal()),
            step_progress: Some(Arc::clone(&step)),
            hook_plane,
            provider_held_lifecycle,
            compaction_plane: self.executor.compaction_plane(),
            compaction_session: Some(Arc::clone(&self.compaction_session)),
            display_sent_by: sent_by,
            // The send's marks, as its admission kept them or, for a drained send, as its queued
            // record kept them; the run's start records them.
            display_message_marks: message_marks,
            // The version the run's plan asks for. The loop decides the session's mode from it
            // and the session's latest run: a session on the compaction contract stays on it,
            // and one that ran outside it moves onto it at the first run whose plan names a
            // compaction provider (`broca_session_loop::admit::session_contract`).
            new_log_compaction_plan_version: crate::plan_episode::plan_compaction_version(
                manifest.as_deref(),
            ),
            manifest,
            hooks_manifest,
            tools_were_omitted: prepared.tools_were_omitted,
            send_disabled_tools: prepared.send_disabled_tools,
            input_hooks: prepared.hooks,
            pre_model_error: prepared.pre_model_error,
            applies_refresh: prepared.applies_refresh,
            plan_notes: prepared.plan_notes,
            note_route,
            rebuild_point: prepared.rebuild_point,
            shutdown_seal: Some(seal.clone()),
            ordered_display: self.fanout.as_ref().map(|fanout| {
                Arc::new(crate::store_fanout::OrderedSink(fanout.display().1))
                    as Arc<dyn broca_core::output_events::OrderedDisplaySink>
            }),
            ..Default::default()
        };
        let tool_media = Arc::new(broca_session_loop::PendingMedia::default());
        let window = broca_session_loop::shared::RunWindow::default();
        let started = timing.start();
        let attempt_evidence = match (&self.step_exports, &self.billing, mode) {
            (Some(exports), Some(billing), mode)
                if !marked_close_out && !matches!(mode, StoreRunMode::Seal(_)) =>
            {
                send_phase!(
                    phases,
                    Exports,
                    exports
                        .start(
                            &self.session,
                            billing,
                            &self.key,
                            &self.parts,
                            &run_id.0,
                            mode != StoreRunMode::Fresh,
                        )
                        .await
                )
            }
            _ => None,
        };
        timing.finish("step_exports", started);
        let (writer, mut link) = ActorWriter::new(
            &self.session,
            Some(Arc::clone(&tool_media) as Arc<dyn broca_core::tool_media::MediaCapture>),
        );
        let writer = writer
            .with_payer_fence(self.payer_fence.clone())
            .with_spend_resume_marks(self.executor.spending_cards().is_some())
            .with_cache_evidence(self.cache_evidence.clone())
            .sharing_window(Arc::clone(&window))
            .with_message_ids(self.step_message_ids.clone())
            .with_attempt_requests(self.step_attempt_requests.clone())
            .with_attempt_evidence(attempt_evidence)
            .with_request_shapes(self.request_shapes.clone())
            .with_model_follow(prepared.model_follow)
            .with_model_request_facts(crate::model_change::changes_model_in_a_run())
            .with_mid_run_apply(self.admit_mid_run_apply);
        let parts: Box<dyn Parts> = Box::new(self.parts.clone());
        let executor = Arc::clone(&self.executor);
        let (out, mut events) = mpsc::channel(256);
        match &self.fanout {
            Some(fanout) => {
                let display = fanout.display();
                display.0.set_run_status_source(run_id.clone(), &step);
                crate::store_fanout::drain_display(events, display);
                // A message's display events are published before the append that ends it.
                link.flushing_display(out.clone());
            }
            // Without subscriptions the run's output is drained so it never waits on a full
            // channel.
            None => {
                tokio::spawn(async move { while events.recv().await.is_some() {} });
            }
        }
        let progress = self.registry.as_ref().and_then(|registry| {
            let automation = req
                .scope
                .as_ref()
                .is_some_and(|scope| scope.flow_id.is_some() || scope.run_id.is_some());
            registry.track_step(req.session_class.as_deref(), automation, &step)
        });
        let job = StoreRunJob {
            spend_budget: self.budget_for(&run_id, mode).await,
            req,
            auth,
            control,
            writer,
            parts,
            mode,
            media,
            queued_service_tier,
            list_wait: prepared.list_wait.clone(),
            keep_warm,
        };
        let resume = mode != StoreRunMode::Fresh;
        if resume {
            if let Some(reply) = reply.take() {
                let _ = reply.send(SendOutcome::Active {
                    run_id: run_id.clone(),
                    delivered: Some(turn_receipt(&run_id)),
                });
            }
        }
        let cancelling_pause = if resume && cancel.is_cancelled() {
            self.unfinished_run().and_then(|run| run.paused)
        } else {
            None
        };
        let resume_pending = resume
            && !only_ends
            && self
                .unfinished_run()
                .is_some_and(|run| run.paused.is_some());
        // Replacing a run whose task is still out would drop its handle, so its end would
        // never reach `finish_run`.
        debug_assert!(
            self.run.is_none(),
            "a run starts while another run's task is out"
        );
        let started = timing.start();
        self.terminal_spending.begin_dispatch();
        #[cfg(all(debug_assertions, feature = "test-hooks"))]
        let folder_hold = folder_permit.is_some().then(|| self.key.session.clone());
        let done = tokio::spawn(broca_session_store::metrics::accounted(async move {
            let _progress = progress;
            #[cfg(all(debug_assertions, feature = "test-hooks"))]
            if let Some(session) = folder_hold {
                // Keep the actor free to authorize a new owner route while its
                // start permit exists but the executor has not written a RunStart.
                super::folder_test_hooks::hold(
                    &session,
                    super::folder_test_hooks::Hold::AfterCheck,
                )
                .await;
            }
            timing.finish("executor_dispatch", started);
            executor.execute_on_store(job, out).await
        }));
        let account_attempt = drained.as_ref().and_then(|drained| drained.account_attempt);
        let selected_start = drained
            .as_ref()
            .and_then(|drained| drained.selected_model.clone())
            .map(|model| crate::store_media::SelectedStart {
                model,
                changed: false,
            });
        let submission = drained.map(|drained| drained.submission);
        let start_by = submission.as_ref().and_then(|id| {
            self.queued_start_limit(
                id,
                account_attempt.is_some()
                    || prepared.list_wait.is_some()
                    || selected_start.is_some(),
            )
        });
        self.run = Some(ActiveRun {
            folder_permit,
            restart_from_seq: self.restart_admitting.then(|| self.session.next_seq()),
            cancelling_pause,
            resume_pending,
            one_shot,
            account_limit_resume: false,
            preserve_auth_pause: matches!(mode, StoreRunMode::ProbeSignIn { .. }),
            run_id,
            link,
            writer_gone: false,
            cancel,
            admitting: reply,
            deferred_spending: None,
            list_wait: prepared.list_wait,
            started: resume,
            history_reconcile: prepared.history_reconcile,
            submission,
            start_by,
            selected_start,
            account_attempt,
            done,
            step,
            tool_media,
            warming,
            window,
            steer_yields,
            seal,
            terminal_retry: None,
        });
        Ok(())
    }

    /// Whether a run started in `mode` under `cancel` only brings the session's latest run to its
    /// end. New work must not begin without its registration, which lets the next start find what
    /// a crash cuts, or without the plan of its hooks. An end must be written all the same: a run
    /// whose end is refused would hold its session until somebody opens it again.
    fn only_ends(&self, mode: StoreRunMode, cancel: &CancellationToken) -> bool {
        use broca_session_store::fold::operations::Resolution;
        match mode {
            StoreRunMode::Fresh => false,
            StoreRunMode::Seal(_) => true,
            _ => {
                cancel.is_cancelled()
                    || self.unfinished_run().is_some_and(|run| {
                        run.cancel.is_some() || matches!(run.resolution(), Resolution::Idle(_))
                    })
            }
        }
    }

    /// Preparation can fail before the executor task exists to end a refused queued send. Gives
    /// `error` back for whoever tries the run again.
    async fn refuse_run_preparation(
        &mut self,
        run_id: &RunId,
        drained: Option<&Drained>,
        reply: Option<oneshot::Sender<SendOutcome>>,
        error: PartReadError,
    ) -> PartReadError {
        self.held.clear();
        let outcome = if let Some(drained) = drained {
            let refusal = match &error {
                PartReadError::Transient(error) => broca_core::RunError::Transient(error.clone()),
                PartReadError::Damaged(error) => broca_core::RunError::Config(error.clone()),
            };
            let start_by = self.vault_start_limit(&drained.submission);
            match self
                .settle_refused_send(
                    &drained.submission,
                    run_id,
                    refusal,
                    start_by,
                    drained.account_attempt,
                )
                .await
            {
                Ok(()) => {
                    self.pending_reply(drained.submission.clone(), None, None)
                        .await
                }
                Err(error) => {
                    tracing::error!(
                        target: "broca.store_actor",
                        session = %self.key.session,
                        submission_id = %drained.submission.0,
                        %error,
                        "a queued send refused during run preparation could not be ended",
                    );
                    SendOutcome::Error(SAVE_SEND_FAILED.into())
                }
            }
        } else {
            tracing::error!(target: "lifecycle", run_id = %run_id.0, %error, "run refused before its preparation finished");
            queued::unprepared(&error)
        };
        if let Some(reply) = reply {
            let _ = reply.send(outcome);
        }
        error
    }
}

/// What a person reads of a paused run that ended because `reason` keeps it from going on for good.
pub(super) fn cannot_go_on(reason: &str) -> String {
    format!(
        "This turn can't go on: a stored part of its chat is damaged or missing. What it did so \
         far is kept. ({reason})"
    )
}
