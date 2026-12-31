use broca_core::admission::SelectedTurnIdentityDigest;
use broca_protocol::BindPrincipal;
use cortexkit_role_llm_runner::{errors, selected_turn::Request};

use super::super::*;
use super::decision::{Decision, ReadFault, Refusal, Reuse};
use crate::session_cmd::{ActorSend, SendKey};

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    pub(in crate::store_actor) async fn accept_selected_turn(
        &mut self,
        mut send: ActorSend,
        mut reply: oneshot::Sender<SendOutcome>,
        mut mailbox: Option<&mut Commands>,
        phases: &mut send_preview::SendPhases,
    ) {
        let outcome = self
            .queue_selected_turn(&mut send, &mut reply, mailbox.as_deref_mut(), phases)
            .await;
        let drain = matches!(outcome, SendOutcome::Pending { .. });
        let _ = reply.send(outcome);
        if drain {
            self.drain_for(None, mailbox, phases).await;
        }
    }

    async fn queue_selected_turn(
        &mut self,
        send: &mut ActorSend,
        reply: &mut oneshot::Sender<SendOutcome>,
        mailbox: Option<&mut Commands>,
        phases: &mut send_preview::SendPhases,
    ) -> SendOutcome {
        let SendKey::SelectedTurn(selected) = &send.key else {
            unreachable!()
        };
        if !self.runs_selected_turns() {
            return SendOutcome::DeliveryRefused {
                code: errors::INVALID_PARAMS,
                field: "delivery",
                message: "unknown delivery mode selected_turn".into(),
            };
        }
        let Some(sender @ (BindPrincipal::Direct | BindPrincipal::Reserved { .. })) =
            send.request.principal.clone()
        else {
            return SendOutcome::DeliveryRefused {
                code: errors::SCOPE_OWNER_MISMATCH,
                field: "delivery",
                message: "selected_turn requires a verified sender".into(),
            };
        };
        let owner = match self.selected_turn_sender(&send.request) {
            Ok(owner) => owner,
            Err(outcome) => return outcome,
        };
        let mut request = (*send.request).clone();
        let selection = selected.model();
        request.model = broca_protocol::ModelHandle::new(&selection.provider, &selection.model);
        request.variant.clone_from(&selection.variant);
        request.service_tier = None;
        request.service_tier_level = selection.service_tier.map(|tier| tier.as_str().to_owned());
        request
            .inherit_frozen
            .remove(&broca_protocol::request::InheritedParam::Model);
        if let Some(owner) = owner {
            if let Err(outcome) = scopes::check_agent_run_tools(&request, false) {
                return outcome;
            }
            request.principal = Some(owner);
            request.scope = broca_protocol::SendScope::Internal;
        }
        let scope = match self
            .authorize_scope(request.principal.as_ref(), &request.scope)
            .await
        {
            Ok((_, decision)) => decision.scope().cloned(),
            Err(outcome) => return outcome,
        };
        if self.harness_frozen() {
            return SendOutcome::HarnessFrozen;
        }
        let digest = match self.selected_identity(selected, &sender).await {
            Ok(digest) => digest,
            Err(outcome) => return outcome,
        };
        let run_id = match self.send_run_id(None, &send.key, phases).await {
            Ok(run_id) => run_id,
            Err(outcome) => return outcome,
        };
        let run_id = match self
            .sender_run_id(None, &run_id, &send.key, Some(&sender))
            .await
        {
            Ok((run_id, _)) => run_id,
            Err(error) => return read_failed(&error, SEND_RECORD),
        };
        if let Err(outcome) = self.check_notice_yield(&send.request, send.delivery, None, None) {
            return outcome;
        }
        let retention_policy = match self.admit_storage_policy(&send.request) {
            Ok(policy) => policy,
            Err(outcome) => return outcome,
        };
        let retention = match self.send_retention(send.retention).await {
            Ok(retention) => retention,
            Err(outcome) => return outcome,
        };
        let session_class = match self.session_class(send.session_class.as_deref()) {
            Ok(class) => class,
            Err(outcome) => return outcome,
        };
        let manifest = match self.frozen_manifest() {
            Ok(manifest) => manifest,
            Err(error) => return SendOutcome::Transient(error),
        };
        if request.tools.is_some()
            && crate::plan_episode::tools_are_frozen(
                false,
                false,
                !self.session.operations().owner.needs_admission(),
                manifest.is_some(),
            )
        {
            return crate::plan_episode::tools_frozen_refusal();
        }
        let message_marks = if request.message_marks.is_empty() {
            None
        } else {
            let ownership = match self.ownership() {
                Ok(ownership) => ownership,
                Err(error) => return SendOutcome::Transient(error),
            };
            match broca_core::scope_admission::admit_message_marks(
                &request.message_marks,
                &ownership,
                send.request.principal.as_ref(),
                &send.request.scope,
                None,
            ) {
                Ok(marks) => marks,
                Err(field) => {
                    return SendOutcome::StructuredOutputInvalid {
                        field: field.into(),
                    }
                }
            }
        };
        let start = Start {
            conversation_key: send.conversation_key.take(),
            run_id,
            one_shot: send.skip_materialization,
            sent_by: Some(sender),
            request,
            title: send.title.take(),
            send_id: Some(selected.send_id().into()),
            identity: Some(digest.as_str().into()),
            scope,
            manifest,
            session_class,
            prepared: Prepared {
                retention,
                retention_policy,
                ..Prepared::default()
            },
            message_marks,
        };
        self.prepare_queued_send(
            start,
            queued::QueueDelivery::Selected(selected, &send.request),
            reply,
            mailbox,
            phases,
        )
        .await
    }

    pub(in crate::store_actor) async fn selected_identity(
        &mut self,
        request: &Request,
        sender: &BindPrincipal,
    ) -> Result<SelectedTurnIdentityDigest, SendOutcome> {
        if self.session.unsynced() {
            self.session
                .sync()
                .await
                .map_err(|error| queued::unprepared(&PartReadError::session(&error)))?;
        }
        match self.decide_selected_turn(request, sender).await {
            Decision::Fresh(digest) => Ok(digest),
            Decision::Repeat(receipt) => Err(receipt),
            Decision::Refused(Refusal::SendIdReuse(reuse)) => Err(SendOutcome::SendIdReuse {
                differing: match reuse {
                    Reuse::Delivery => "delivery",
                    Reuse::Predecessor => "replaces",
                    Reuse::RequestDiffers => "request",
                },
            }),
            Decision::Refused(Refusal::ReplacedSendUnproven { send_id }) => {
                Err(SendOutcome::ReplacedSendUnproven { send_id })
            }
            Decision::Refused(Refusal::SelectionChanged) => Err(selection_changed()),
            Decision::ContradictoryEvidence => Err(read_failed(
                &PartReadError::Damaged("contradictory selected turn evidence".into()),
                SEND_RECORD,
            )),
            Decision::ReadFault(ReadFault::Status(error)) => {
                Err(read_failed(&error.into(), SEND_RECORD))
            }
            Decision::ReadFault(
                ReadFault::Selection(error) | ReadFault::SenderSuccession(error),
            ) => {
                warn_refusal(&self.key, None, "check a selected turn", error);
                Err(SendOutcome::Transient(READ_PLAN_RETRY.into()))
            }
        }
    }
}

pub(in crate::store_actor) fn selection_changed() -> SendOutcome {
    SendOutcome::DeliveryRefused {
        code: errors::SELECTION_CHANGED,
        field: "model",
        message: "the session's chosen model or service tier no longer matches this send".into(),
    }
}
