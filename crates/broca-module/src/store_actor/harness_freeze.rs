use broca_protocol::request::SubmissionRequest;
use broca_protocol::{Delivery, DeliveryOrder};
use broca_records::record::PlanManifest;
use broca_session_loop::writer::Writer as _;
use broca_session_store::backend::SessionBackend;
use cortexkit_role_llm_runner::errors;

use super::StoreActor;
use crate::actor::{SendKey, SendOutcome, StringSender};

#[cfg(test)]
thread_local! {
    pub(super) static SEND_ID_LOOKUPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(super) static TEMPLATE_PROJECTIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// On a frozen session, check the send's authority, but not its receipt or the timing of
    /// any scope change. Use the incoming scope: a plan grant does not make a caller's send a
    /// Broca-generated late result.
    pub(super) async fn admit_frozen_send(
        &self,
        request: &SubmissionRequest,
        delivery: Delivery,
        order: Option<&DeliveryOrder>,
        key: &SendKey,
        proposed: Option<&PlanManifest>,
    ) -> Result<(), SendOutcome> {
        let planned_tools = proposed.is_some_and(|manifest| !manifest.tools.is_empty());
        let imported = self.session.operations().owner.awaiting_import_admission();
        if imported {
            // An import first requires its original owner, before consulting any sender grant.
            self.authorize_send_scope(request, false).await?;
        }
        if request.urgent_yield || proposed.is_some() {
            self.check_notice_yield(request, delivery, order, proposed)?;
        }
        let plan_sender = match order {
            Some(order) => self.ordered_sender(request, order, key)?.is_some(),
            None => match self.string_sender(request, delivery)? {
                StringSender::Owner => false,
                StringSender::AsOrder(order) => {
                    self.ordered_sender(request, &order, key)?.is_some()
                }
                StringSender::Interrupt(_) => true,
            },
        };
        if plan_sender {
            // A granted sender continues under the frozen scope, but still may not carry
            // tools on a model-only route.
            super::scopes::check_agent_run_tools(request, planned_tools)?;
        } else {
            self.authorize_send_scope(request, planned_tools).await?;
        }
        if let Some(order) =
            order.filter(|_| super::ordered::internal_late_notice(&request.scope, key))
        {
            // Intake tries a passive list if the starting list is refused. Frozen notices
            // must wait for an existing turn rather than starting one even with a grant.
            if order.starts_runs() {
                return Err(SendOutcome::DeliveryRefused {
                    code: errors::INVALID_PARAMS,
                    field: "delivery",
                    message: "a late-result notice cannot start a run while the session is frozen"
                        .into(),
                });
            }
            return Ok(());
        }
        Err(SendOutcome::HarnessFrozen)
    }
}
