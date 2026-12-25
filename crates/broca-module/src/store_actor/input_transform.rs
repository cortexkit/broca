//! A send's input through the modules that the session's plan lets see or change it, before the send
//! is stored or starts a run.

use super::*;
use crate::actor::pre_user::{self, PreparedInput, SentWords};
use crate::send_list::SendListWait;

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// `input`, a send delivered as `delivery` and accepted at `at_ms`, through the `pre_user`
    /// transforms (`crate::actor::pre_user`) of the newest plan the session accepted, called under
    /// the plan in force: `starting`, the plan of the run that the send starts, or else the
    /// session's. They run under `scope`,
    /// the scope a session's first send freezes, else under the one the session froze. They give
    /// up when the module stops or the sender waiting on `reply` stops waiting. A running run
    /// goes on writing while they run: a slow transform holds up only the send it transforms.
    ///
    /// What a module that the person allowed takes out of `sent` is gone from it afterwards.
    pub(super) async fn transform_input(
        &mut self,
        sent: SentWords<'_>,
        delivery: broca_protocol::Delivery,
        starting: Option<&broca_records::record::PlanManifest>,
        scope: Option<&broca_protocol::SessionScope>,
        at_ms: Option<u64>,
        (reply, mailbox, phases): (
            &mut oneshot::Sender<SendOutcome>,
            Option<&mut Commands>,
            &mut send_preview::SendPhases,
        ),
    ) -> Result<PreparedInput, SendOutcome> {
        let started = std::time::Instant::now();
        let prepared = PreparedInput {
            at_ms,
            input: sent.to_transform(),
            kept: None,
            hooks: None,
            refused: None,
        };
        let run_id = self.joining_run_id().map(|run_id| RunId(run_id.to_owned()));
        let plans = self.message_plans(starting).map_err(|error| {
            let run_id = run_id.as_ref().map(|run| run.0.as_str());
            warn_refusal(
                &self.key,
                run_id,
                "read the session's plan for the input transforms",
                error,
            );
            SendOutcome::Error(
                "broca could not read this session's plan. Retrying won't help.".into(),
            )
        })?;
        let Some((plan, plane)) = pre_user::input_transforms(plans, self.executor.hook_plane())
            .map_err(|outcome| {
                warn_refusal(&self.key, run_id.as_ref().map(|run| run.0.as_str()), "load input transforms", outcome);
                SendOutcome::Error("broca could not use the input hooks in this session's plan. Retrying won't help.".into())
            })?
        else {
            phases.details.note(timing::SendPhase::Hooks, started.elapsed());
            return Ok(prepared);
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
    /// stall behind it. Commands wait except for reads during a writer's off-actor preview.
    /// A run that ends meanwhile is seen ending only once `work` is done.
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
            let request = match self.run.as_mut() {
                Some(active) if !active.writer_gone => tokio::select! {
                    biased;
                    done = &mut work => return done,
                    request = active.link.next() => request,
                },
                _ => return work.await,
            };
            match request {
                Some(request) => send_phase!(
                    phases,
                    HookWriter,
                    Box::pin(self.serve_request_with_preview(
                        request,
                        mailbox.as_deref_mut(),
                        &mut phases.preview,
                    ))
                    .await
                ),
                None => {
                    if let Some(active) = self.run.as_mut() {
                        active.writer_gone = true;
                    }
                }
            }
        }
    }

    /// [`Self::transform_input`], once for each send, however often its list has to be checked. The
    /// sender's words come again with every check, so a module's changes are made in them each time.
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
        let given = sent.to_transform();
        if let Some(prepared) = wait.kept_input(&given, delivery) {
            if sent.keep_only(prepared.kept.as_deref()) {
                sender.2.ordered_history = send_preview::OrderedHistory::Off;
            }
            return Ok(prepared);
        }
        let prepared = self
            .transform_input(sent, delivery, starting, scope, at_ms, sender)
            .await?;
        wait.keep_input(given, delivery, &prepared);
        Ok(prepared)
    }
}
