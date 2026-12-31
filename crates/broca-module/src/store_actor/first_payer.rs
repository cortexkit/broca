//! Save a creating sender's verified payer on the open session's exclusive writer.

use broca_protocol::SessionScope;
use broca_session_loop::session_payer::{decide_payer, PayerDecision};
use broca_session_loop::Writer;
use broca_session_store::backend::SessionBackend;

use super::StoreActor;
use crate::actor::SendOutcome;
use crate::billing_owner::{
    only_writer_openings, possibly_empty_creating_store, LinkedOwnerRoute, UNCONFIRMED,
};
use crate::session_cmd::LineageCmd;

pub(super) fn keep_evidence(command: LineageCmd, route: Option<LinkedOwnerRoute>) -> LineageCmd {
    match (command, route) {
        (LineageCmd::Send { send, reply }, Some(first_payer)) => LineageCmd::SendWithFirstPayer {
            send: Box::new(send),
            first_payer,
            reply,
        },
        (command, _) => command,
    }
}

pub(super) fn fence<B: SessionBackend>(
    session: &broca_session_store::session::Session<B>,
) -> Option<broca_session_loop::payer_fence::PayerFence> {
    if !crate::billing_owner::bills_linked_chats() {
        return None;
    }
    let fence = broca_session_loop::payer_fence::PayerFence::default();
    if session
        .operations
        .owner
        .billing_binding()
        .is_some_and(|binding| binding.changed())
    {
        fence.publish();
    }
    Some(fence)
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    pub(super) fn had_linked_payer(&self) -> bool {
        crate::billing_owner::bills_linked_chats()
            && self
                .session
                .operations()
                .owner
                .billing_binding()
                .is_some_and(|binding| binding.billed_to_parent())
    }

    pub(super) fn linked_payer(&self) -> bool {
        crate::billing_owner::bills_linked_chats()
            && self
                .session
                .operations()
                .owner
                .billing_binding()
                .is_some_and(|binding| binding.billed_to_parent() && !binding.changed())
    }

    pub(super) async fn save_first_payer(
        &mut self,
        scope: Option<&SessionScope>,
        route: Option<LinkedOwnerRoute>,
    ) -> Result<(), SendOutcome> {
        let Some(route) = route.filter(|_| {
            possibly_empty_creating_store(self.session.head(), self.session.operations())
        }) else {
            // A concurrent creator's history belongs to that session, not this sender's stamp.
            return Ok(());
        };
        let refuse = || SendOutcome::Transient(UNCONFIRMED.into());
        let records = self
            .session
            .open_log_records()
            .await
            .map_err(|_| refuse())?;
        if !only_writer_openings(&records) {
            return Ok(());
        }
        let scope = scope.ok_or_else(refuse)?;
        let observation = route
            .0
            .ok_or_else(refuse)?
            .lock()
            .unwrap()
            .take()
            .filter(broca_core::payer_observation::PayerObservation::confirms_link)
            .ok_or_else(refuse)?;
        match decide_payer(&mut self.durable(), scope, Some(observation)).await {
            Ok(PayerDecision::Linked(_)) => Ok(()),
            Ok(_) | Err(_) => Err(refuse()),
        }
    }
}
