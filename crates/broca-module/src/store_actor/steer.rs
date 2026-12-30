//! Joining a new message to an active run.

use super::queued::unsaved;
use super::*;
use crate::actor::pre_user::SentWords;

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// Joins `start` to the running run as a steer. It is refused if it names a setting the run
    /// froze; otherwise, it is queued as a steer if the run has already written its end, before
    /// its transforms run, or while they run, and if it is stopped while they run. Otherwise, its
    /// input goes through the session's `pre_user` transforms, and its record is written durably
    /// before the reply; the run places its messages at its next step boundary. The actor writes nothing while the run
    /// builds a batch, so the run either takes the steer or has ended before it. `reply` is the
    /// sender's; the transforms stop for it when the sender stops waiting.
    pub(super) async fn steer(
        &mut self,
        start: Start,
        stop_sequences_named: bool,
        reply: &mut oneshot::Sender<SendOutcome>,
        mailbox: Option<&mut Commands>,
        phases: &mut send_preview::SendPhases,
    ) -> SendOutcome {
        let run = self.session.operations().run.as_ref();
        let Some(active) = self
            .run
            .as_ref()
            .map(|active| active.run_id.clone())
            .or_else(|| {
                run.filter(|_| self.waiting_on_hold())
                    .map(|run| RunId(run.run_id.clone()))
            })
        else {
            return SendOutcome::Error("a steer needs a running run".into());
        };
        if run.is_some_and(|run| run.finished.is_some()) {
            phases.details.branch = Some("steer_to_queue");
            return self
                .queue(
                    start,
                    broca_protocol::Delivery::Steer,
                    reply,
                    mailbox,
                    phases,
                )
                .await;
        }
        let Some(run_start) = run.and_then(|run| run.start.as_ref()) else {
            warn_refusal(
                &self.key,
                Some(&active.0),
                "look up active run settings for a steer",
                "the running run has no start yet",
            );
            return SendOutcome::Transient("This run is still starting. Try again shortly.".into());
        };
        let owed_a_stop = run.is_some_and(|run| run.cancel == Some(CancelPoint::Now));
        if let Err(outcome) = send_phase!(
            phases,
            FrozenSettings,
            self.check_join_service_tier(&start.request)
        ) {
            return outcome;
        }
        // The settings a steer must match are the run's start's, except the account: a running
        // run's `AuthRefrozen` (a move to another account at a quota wall, or a resume on the
        // account routing gave it) replaces the start's, so a steer's auth pin is checked against
        // the account the run sends on now.
        let frozen = match send_phase!(
            phases,
            FrozenSettings,
            admission_checked(run_start, &self.parts)
        ) {
            Ok(frozen) => frozen,
            Err(error) => {
                warn_refusal(
                    &self.key,
                    Some(&active.0),
                    "read the active run's admission for a steer",
                    &error,
                );
                return read_failed(&error, RUN_SETTINGS);
            }
        };
        let current_auth = match run.map(|run| {
            read_checked(&self.parts, |parts| {
                broca_session_loop::account_move::current_auth_selection(run, parts)
                    .map_err(|error| format!("{error:?}"))
            })
        }) {
            Some(Ok(selection)) => selection,
            Some(Err(error)) => {
                warn_refusal(
                    &self.key,
                    Some(&active.0),
                    "read current auth selection for a steer",
                    &error,
                );
                return read_failed(&error, RUN_SETTINGS);
            }
            None => frozen.auth_selection.clone(),
        };
        let settings = crate::actor::SteerFrozen {
            model: &frozen.model,
            variant: frozen.variant.as_deref(),
            generation: &frozen.generation,
            joining_temperature: start
                .request
                .generation
                .temperature
                .filter(|_| {
                    !start
                        .request
                        .inherit_frozen
                        .contains(&broca_protocol::request::InheritedParam::Generation)
                })
                .and_then(|requested| {
                    self.executor.joining_temperature(
                        &crate::plan_change::listed_model(
                            Some((&frozen.model, frozen.served_provider.as_deref())),
                            &frozen.model,
                        ),
                        &frozen.render_config,
                        requested,
                    )
                }),
            stop_when: &frozen.stop_when,
            directives: frozen.directives.as_deref(),
            auth_selection: current_auth.as_ref(),
            persistent: crate::actor::frozen_persistent(&frozen.render_config),
        };
        if let Some(field) =
            crate::actor::steer_settings_conflict(&start.request, settings, stop_sequences_named)
        {
            return SendOutcome::SteerSettingsConflict { field };
        }
        // The attachments are checked against the media supported by the running run's model,
        // as frozen at its start.
        let mut start = start;
        let staged = match send_phase!(
            phases,
            Media,
            self.stage_media(&mut start.request, Some(frozen_media(&frozen)))
                .await
        ) {
            Ok(staged) => staged,
            Err(outcome) => return outcome,
        };
        let prepared = match self
            .transform_input(
                // The running run already has its system prompt; a steer adds conversation only.
                SentWords::joining(&mut start.request.input, &mut start.title),
                broca_protocol::Delivery::Steer,
                None,
                start.scope.as_ref(),
                self.retention_timestamp()
                    .or_else(broca_core::clock::epoch_millis),
                (reply, mailbox, phases),
            )
            .await
        {
            Ok(prepared) => prepared,
            Err(outcome) => return outcome,
        };
        if let Some(provider) = prepared.refused.clone() {
            return SendOutcome::PreUserUnavailable { provider };
        }
        // The run went on while the transforms ran, and may have ended meanwhile, or somebody may
        // have stopped it, and it reads nothing more: the steer then queues with the input they
        // left, as a steer that meets an ended run queues.
        if self.session.operations().run.as_ref().is_some_and(|run| {
            run.finished.is_some() || (run.cancel == Some(CancelPoint::Now) && !owed_a_stop)
        }) {
            return self
                .queue_late_steer(start, prepared, &staged, phases)
                .await;
        }
        let hand_back = self.steer_yield(
            start.request.urgent_yield,
            start.sent_by.as_ref(),
            start.message_marks.as_ref(),
        );
        let receipt = queue::SteerReceipt {
            sent_by: start.sent_by,
            send_id: start.send_id,
            request_identity_digest: start.identity,
            title: start.title,
            delivery: Some(broca_protocol::Delivery::Steer),
            hooks: prepared.hooks,
            ts_ms: self.retention_timestamp(),
            ..queue::SteerReceipt::default()
        };
        let record = match queue::steer(
            prepared.input,
            prepared.at_ms,
            &receipt,
            start.message_marks.as_ref(),
        ) {
            Ok(steer) => Record::Steer(steer),
            Err(error) => {
                warn_refusal(&self.key, Some(&active.0), "create the steer record", error);
                return SendOutcome::Error(SAVE_SEND_FAILED.into());
            }
        };
        let batch = self.with_retention_set(record, start.prepared.retention_policy);
        if let Err(error) = send_phase!(
            phases,
            SteerWrite,
            self.append_own_batch_with_media(&batch, &staged).await
        ) {
            warn_refusal(&self.key, Some(&active.0), "write the steer record", &error);
            return unsaved(&error);
        }
        self.admitted_steer_for_yield(hand_back);
        SendOutcome::Active {
            run_id: active,
            delivered: None,
        }
    }

    /// Queues a steer whose run ended or was stopped while the steer's input went through its transforms, with
    /// the input they left. It then starts a run of its own.
    pub(super) async fn queue_late_steer(
        &mut self,
        start: Start,
        prepared: crate::actor::pre_user::PreparedInput,
        staged: &[super::send_media::SendMedia],
        phases: &mut send_preview::SendPhases,
    ) -> SendOutcome {
        phases.details.branch = Some("steer_to_queue");
        let selected_tier = match send_phase!(
            phases,
            FrozenSettings,
            self.fresh_service_tier(&start.request, start.manifest.as_deref())
        ) {
            Ok(tier) => tier,
            Err(outcome) => return outcome,
        };
        self.queue_transformed(
            start,
            broca_protocol::Delivery::Steer,
            prepared,
            selected_tier.as_deref(),
            staged,
            phases,
        )
        .await
    }
}
