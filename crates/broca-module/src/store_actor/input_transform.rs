//! A send's input through the modules that the session's plan lets see or change it, before the send
//! is stored or starts a run.

use super::*;
use crate::actor::pre_user::{self, AskedUnder, InputTransforms, PreparedInput, SentWords};
use crate::send_list::SendListWait;

/// The hooks that a message goes through before it is stored or starts a run.
struct MessageHooks {
    transforms: InputTransforms,
    under: AskedUnder,
    scope: Option<broca_protocol::SessionScope>,
    /// The run that the message would join.
    run_id: Option<RunId>,
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// `input`, a send delivered as `delivery` and accepted at `at_ms`, through the `pre_user`
    /// transforms (`crate::actor::pre_user`) of the newest plan the session accepted, called under
    /// the plan in force: `starting`, the plan of the run that the send starts, or else the
    /// session's. They run under `scope`, the one that the send was admitted under and that its run
    /// goes by, also when the session records it only at that run's start; without one, under the
    /// one the session froze. They give up when the module stops or the sender waiting on `reply`
    /// stops waiting. While they run, a running run goes on writing, and it can be stopped
    /// (`while_serving_run`): a slow transform holds up only the send it transforms and what is
    /// written after it. So the run that the send was to join may have ended once they answered.
    ///
    /// What a module that the person allowed takes out of `sent` is gone from it afterwards.
    pub(super) async fn transform_input(
        &mut self,
        sent: SentWords<'_>,
        delivery: broca_protocol::Delivery,
        starting: Option<&broca_records::record::PlanManifest>,
        scope: Option<&broca_protocol::SessionScope>,
        at_ms: Option<u64>,
        sender: (
            &mut oneshot::Sender<SendOutcome>,
            Option<&mut Commands>,
            &mut send_preview::SendPhases,
        ),
    ) -> Result<PreparedInput, SendOutcome> {
        let started = std::time::Instant::now();
        let hooks = self.message_hooks(starting, scope)?;
        self.ask_message_hooks(hooks, sent, delivery, at_ms, started, sender)
            .await
    }

    /// The hooks for a message accepted now, `None` when the session has none. For `starting` and
    /// `scope` see [`Self::transform_input`].
    fn message_hooks(
        &self,
        starting: Option<&broca_records::record::PlanManifest>,
        scope: Option<&broca_protocol::SessionScope>,
    ) -> Result<Option<MessageHooks>, SendOutcome> {
        let run_id = self.joining_run_id().map(|run_id| RunId(run_id.to_owned()));
        let plans = self.message_plans(starting).map_err(|error| {
            let run_id = run_id.as_ref().map(|run| run.0.as_str());
            warn_refusal(
                &self.key,
                run_id,
                "read the session's plan for the input transforms",
                &error,
            );
            read_failed(&error, "this session's plan")
        })?;
        let Some(plans) = plans else {
            return Ok(None);
        };
        let transforms = pre_user::input_transforms(&plans, self.executor.hook_plane())
            .map_err(|outcome| {
                warn_refusal(&self.key, run_id.as_ref().map(|run| run.0.as_str()), "load input transforms", outcome);
                SendOutcome::Error("broca could not use the input hooks in this session's plan. Retrying won't help.".into())
            })?;
        let Some(transforms) = transforms else {
            return Ok(None);
        };
        let scope = match scope {
            Some(scope) => Some(scope.clone()),
            None => {
                self.ownership()
                    .map_err(|error| {
                        warn_refusal(
                            &self.key,
                            run_id.as_ref().map(|run| run.0.as_str()),
                            "read ownership for input transforms",
                            error,
                        );
                        SendOutcome::Transient(
                            "broca could not check who owns this session. Try again.".into(),
                        )
                    })?
                    .scope
            }
        };
        Ok(Some(MessageHooks {
            transforms,
            under: AskedUnder::of(&plans, scope.clone()),
            scope,
            run_id,
        }))
    }

    /// `sent` through `hooks`, or as it is without any. `started` is when work on them began.
    async fn ask_message_hooks(
        &mut self,
        hooks: Option<MessageHooks>,
        sent: SentWords<'_>,
        delivery: broca_protocol::Delivery,
        at_ms: Option<u64>,
        started: std::time::Instant,
        (reply, mailbox, phases): (
            &mut oneshot::Sender<SendOutcome>,
            Option<&mut Commands>,
            &mut send_preview::SendPhases,
        ),
    ) -> Result<PreparedInput, SendOutcome> {
        let prepared = PreparedInput {
            at_ms,
            input: sent.to_transform(),
            kept: None,
            hooks: None,
            refused: None,
            asked: false,
        };
        let Some(hooks) = hooks else {
            phases
                .details
                .note(timing::SendPhase::Hooks, started.elapsed());
            return Ok(prepared);
        };
        let MessageHooks {
            transforms: (plan, plane),
            scope,
            run_id,
            ..
        } = hooks;
        let seal = self.seal.clone();
        let abandon = async move {
            tokio::select! {
                biased;
                _ = seal.cancelled() => SendOutcome::ModuleStopping(crate::serve::StoppingAt::Admission),
                _ = reply.closed() => SendOutcome::Transient("Sending your message was canceled. Try again.".into()),
            }
        };
        let key = self.key.clone();
        let transform = async move {
            pre_user::transform_input(
                broca_core::hooks::HookRuntime {
                    scope: scope.as_ref(),
                    plan: &plan,
                    plane: &plane,
                    bind: &key,
                    // A stop or interrupt aimed at the active run cannot cancel a different send.
                    cancel: None,
                    stop: None,
                },
                run_id.as_ref(),
                delivery,
                prepared,
                abandon,
            )
            .await
        };
        let result = self.while_serving_run(transform, mailbox, phases).await;
        if let Ok(prepared) = &result {
            if sent.keep_only(prepared.kept.as_deref()) {
                // The prepared history comparison still holds the words that a module took out.
                phases.ordered_history = send_preview::OrderedHistory::Off;
            }
        }
        let elapsed = started.elapsed();
        phases.hooks += elapsed;
        phases.details.note(timing::SendPhase::Hooks, elapsed);
        result
    }

    /// Awaits `work`, serving the running run's writes and reads meanwhile, so the run doesn't
    /// stall behind it. With `mailbox`, reads and a stop of the session's unfinished run are
    /// answered meanwhile as well, also those that came after a command that waits. Every other
    /// command waits in its order: one that writes a message must not go before the message that
    /// `work` belongs to, and a stop of any other run is for one that hasn't started, so it can
    /// only take effect after what is worked on. A run that ends meanwhile is seen ending only
    /// once `work` is done.
    pub(super) async fn while_serving_run<T>(
        &mut self,
        work: impl std::future::Future<Output = T>,
        mut mailbox: Option<&mut Commands>,
        phases: &mut send_preview::SendPhases,
    ) -> T {
        // Both futures live on the heap: inlined, they would grow every command handler that
        // transforms input by a whole request's state.
        let mut work = Box::pin(work);
        loop {
            let unfinished = self.unfinished_run().map(|run| run.run_id.clone());
            let passes = |command: &LineageCmd| match command {
                LineageCmd::Cancel { run_id, .. } | LineageCmd::CancelFrom { run_id, .. } => {
                    unfinished.as_ref() == Some(&run_id.0)
                }
                LineageCmd::StopAll(ask) => unfinished.as_ref().is_some_and(|unfinished| {
                    let named = ask.run_id.as_ref();
                    named.is_none_or(|run_id| run_id.0 == *unfinished)
                }),
                command => send_preview::only_reads(command),
            };
            let holds_writer = self.holds_paused_writer();
            let link = self
                .run
                .as_mut()
                .filter(|active| !active.writer_gone && !holds_writer)
                .map(|active| &mut active.link);
            let request = async {
                match link {
                    Some(link) => link.next().await,
                    None => std::future::pending().await,
                }
            };
            let command = async {
                match mailbox.as_deref_mut() {
                    Some(mailbox) => mailbox.recv_past(passes).await,
                    None => std::future::pending().await,
                }
            };
            let event = tokio::select! {
                biased;
                done = &mut work => return done,
                request = request => Event::Request(request),
                // A paused writer can go on as soon as the last stop ends, even if the hook
                // hasn't answered yet.
                () = stop_all::over(&mut self.stop_alls), if holds_writer => Event::StopAllOver,
                command = command => Event::Command(Some(command)),
            };
            match event {
                Event::Request(Some(request)) => {
                    send_phase!(
                        phases,
                        HookWriter,
                        Box::pin(self.serve_request_with_preview(
                            request,
                            mailbox.as_deref_mut(),
                            &mut phases.preview,
                        ))
                        .await
                    );
                    // It can have stored the end of a run that is being stopped.
                    if self.stop_alls.waits_for_an_end() {
                        Box::pin(self.answer_stop_alls()).await;
                    }
                }
                Event::StopAllOver => Box::pin(self.stop_all_over()).await,
                Event::Command(Some(command)) => Box::pin(self.serve_beside(command)).await,
                _ => {
                    if let Some(active) = self.run.as_mut() {
                        active.writer_gone = true;
                    }
                }
            }
        }
    }

    /// Serves a read or a stop while another command is being worked on.
    async fn serve_beside(&mut self, command: LineageCmd) {
        match self.answer_read(command).await {
            Some(LineageCmd::Cancel { run_id, at, reply }) => {
                let _ = reply.send(self.cancel(&run_id, at).await);
            }
            Some(LineageCmd::CancelFrom {
                run_id,
                at,
                reason,
                principal,
                scope,
                reply,
            }) => {
                let _ = reply.send(
                    self.cancel_from(&run_id, at, reason, principal.as_ref(), &scope)
                        .await,
                );
            }
            Some(LineageCmd::StopAll(ask)) => self.stop_all(*ask).await,
            Some(_) => unreachable!("only reads and stops are taken past other commands"),
            None => {}
        }
    }

    /// [`Self::transform_input`], once for each send, however often its list has to be checked. The
    /// sender's words come again with every check, so a module's changes are made in them each time.
    /// When other hooks are to be asked by then, or under another scope, they are asked about the
    /// sender's words, and nothing that the earlier ones made of them stays.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn transform_send(
        &mut self,
        wait: Option<&SendListWait>,
        sent: SentWords<'_>,
        delivery: broca_protocol::Delivery,
        starting: Option<&broca_records::record::PlanManifest>,
        scope: Option<&broca_protocol::SessionScope>,
        at_ms: Option<u64>,
        sender: (
            &mut oneshot::Sender<SendOutcome>,
            Option<&mut Commands>,
            &mut send_preview::SendPhases,
        ),
    ) -> Result<PreparedInput, SendOutcome> {
        let Some(wait) = wait else {
            return self
                .transform_input(sent, delivery, starting, scope, at_ms, sender)
                .await;
        };
        let started = std::time::Instant::now();
        let hooks = self.message_hooks(starting, scope)?;
        let Some(under) = hooks.as_ref().map(|hooks| hooks.under.clone()) else {
            return self
                .ask_message_hooks(None, sent, delivery, at_ms, started, sender)
                .await;
        };
        let given = sent.to_transform();
        if let Some(prepared) = wait.kept_input(&given, delivery, &under) {
            if sent.keep_only(prepared.kept.as_deref()) {
                sender.2.ordered_history = send_preview::OrderedHistory::Off;
            }
            return Ok(prepared);
        }
        let prepared = self
            .ask_message_hooks(hooks, sent, delivery, at_ms, started, sender)
            .await?;
        wait.keep_input(given, delivery, under, &prepared);
        Ok(prepared)
    }
}
