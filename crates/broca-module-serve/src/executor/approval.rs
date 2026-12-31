use broca_core::{AllowAll, ApprovalPolicy};

pub(super) fn policy() -> &'static dyn ApprovalPolicy {
    #[cfg(all(debug_assertions, feature = "test-answer-check"))]
    if std::env::var_os("BROCA_TEST_ANSWER_CHECK_CUTS").is_some() {
        return &ScriptedDenial;
    }
    &AllowAll
}

#[cfg(all(debug_assertions, feature = "test-answer-check"))]
struct ScriptedDenial;

#[cfg(all(debug_assertions, feature = "test-answer-check"))]
#[async_trait::async_trait]
impl ApprovalPolicy for ScriptedDenial {
    async fn decide(&self, call: &broca_protocol::ToolCall) -> broca_protocol::ApprovalResponse {
        let denied = std::env::var_os("BROCA_TEST_ANSWER_CHECK_CUTS")
            .map(std::path::PathBuf::from)
            .and_then(|path| std::fs::read(path.join("deny-tool.json")).ok())
            .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok());
        if denied.is_some_and(|input| input == call.input.parse()) {
            return broca_protocol::ApprovalResponse::Deny {
                tool_call_id: call.tool_call_id.clone(),
                reason: "The fixture denied approval before dispatch.".into(),
            };
        }
        AllowAll.decide(call).await
    }
}
