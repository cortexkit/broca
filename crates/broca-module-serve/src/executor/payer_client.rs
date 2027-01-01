//! Reuse the same payer context when a run rebuilds a client for another account or model.

use std::sync::Arc;

use broca_core::{RunError, RunRequest};
use broca_module::executor::StoreRunError;
use broca_protocol::SessionScope;
use broca_provider::{HandoffCheck, ProviderHttpClient};
use broca_session_loop::payer_fence::PayerFence;
use broca_session_loop::payer_handoff::PayerHandoff;
use broca_session_loop::shared::ActorWriter;
use broca_session_loop::spend_limit::BudgetPayerSource;
use broca_session_loop::Writer;
use serde::Deserialize;

use super::LiveLoopExecutor;

#[derive(Default)]
pub(super) struct RunPayer {
    fence: Option<PayerFence>,
    send: Option<Arc<dyn HandoffCheck>>,
}

impl RunPayer {
    pub(super) fn client(&self, client: ProviderHttpClient) -> ProviderHttpClient {
        match &self.send {
            Some(send) => client.with_handoff_check(send.clone()),
            None => client,
        }
    }

    pub(super) fn fence(&self) -> Option<&PayerFence> {
        self.fence.as_ref()
    }
}

impl LiveLoopExecutor {
    pub(super) async fn run_payer(
        &self,
        req: &RunRequest,
        writer: &mut ActorWriter,
    ) -> Result<RunPayer, StoreRunError> {
        let Some(fence) = writer.payer_fence().cloned() else {
            return Ok(RunPayer::default());
        };
        let owner = &writer.operations().owner;
        let mut linked: Option<Arc<dyn HandoffCheck>> = None;
        if owner
            .billing_binding()
            .is_some_and(|binding| binding.billed_to_parent())
        {
            use broca_core::payer_observation::PayerFailure;
            let unavailable =
                || StoreRunError::Admission(RunError::BillingOwner(PayerFailure::Pending));
            let budget = self.spend_budget.clone().ok_or_else(unavailable)?;
            let scope = owner
                .scope
                .as_ref()
                .map(SessionScope::deserialize)
                .transpose()
                .map_err(|error| StoreRunError::Admission(RunError::Log(error.to_string())))?
                .or_else(|| req.scope.clone())
                .ok_or_else(unavailable)?;
            let triple = writer
                .writer_snapshot()
                .await
                .map_err(|error| StoreRunError::Loop(error.into()))?
                .triple;
            writer
                .arm_payer_lane()
                .await
                .map_err(|error| StoreRunError::Loop(error.into()))?;
            let handle = writer
                .payer_handle(triple, scope, req.run_id.0.clone())
                .map_err(|_| unavailable())?;
            linked = Some(Arc::new(PayerHandoff::new(
                handle,
                Arc::new(BudgetPayerSource(budget)),
            )));
        }
        #[cfg(all(debug_assertions, feature = "test-hooks"))]
        let send = fence.observed_handoff(linked, &req.run_id.0);
        #[cfg(not(all(debug_assertions, feature = "test-hooks")))]
        let send = fence.handoff(linked);
        Ok(RunPayer {
            send: Some(send),
            fence: Some(fence),
        })
    }
}
