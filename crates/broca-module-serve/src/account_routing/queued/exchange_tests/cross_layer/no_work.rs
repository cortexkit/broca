use super::*;
use broca_core::{
    ApprovalPolicy, BatchCtx, DispatchResult, ToolManifest, ToolPlane, ToolPlaneError,
};
use broca_protocol::{approval::ApprovalResponse, content::ToolCall};
use broca_records::record::AuthSelection;

pub(super) struct Refused(pub SpendLimitPause, pub RoutingAdmission);

#[async_trait::async_trait]
impl AccountContinue<StubProvider> for Refused {
    async fn ask(&self, _: &Wall<'_>) -> Answer<StubProvider> {
        panic!("a spending refusal must not ask routing again")
    }

    fn adopted(&self, _: &AuthSelection) {
        panic!("a spending refusal must not select an account")
    }

    fn spend_at_admission(&self) -> Option<&SpendLimitPause> {
        Some(&self.0)
    }

    fn refused_admission(&self) -> Option<&RoutingAdmission> {
        Some(&self.1)
    }
}

pub(super) struct NoWork;

#[async_trait::async_trait]
impl ApprovalPolicy for NoWork {
    async fn decide(&self, _: &ToolCall) -> ApprovalResponse {
        panic!("a blocked start must not request approval")
    }
}

#[async_trait::async_trait]
impl ToolPlane for NoWork {
    async fn batch_started(
        &self,
        _: &BatchCtx,
        _: &[ToolCall],
        _: &ToolManifest,
    ) -> Result<(), ToolPlaneError> {
        panic!("a blocked start must not open a tool batch")
    }

    async fn dispatch(&self, _: &BatchCtx, _: &ToolCall) -> DispatchResult {
        panic!("a blocked start must not dispatch a tool")
    }

    async fn batch_finished(&self, _: &BatchCtx) -> Result<(), ToolPlaneError> {
        panic!("a blocked start must not finish a tool batch")
    }
}
