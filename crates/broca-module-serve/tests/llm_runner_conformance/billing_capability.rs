use super::{json, BrocaSubject, Harness, LlmRunnerSubject, Reply, RunnerRoute};
use std::path::Path;

impl BrocaSubject {
    /// The harness and the runner can be different binaries with different features.
    pub(super) async fn read_billing_capability(&self, scratch: &Path) {
        let live = self.spawn(&scratch.join("billing-describe")).await.unwrap();
        let route = self
            .session_route(&live, "billing-describe", &self.owner_stamp())
            .await
            .unwrap();
        let Reply::Response(describe) = route.request("role.describe", json!({})).await.unwrap()
        else {
            panic!("the served runner refused role.describe");
        };
        let groups = describe["capabilities"]
            .as_array()
            .expect("role.describe capabilities");
        let advertised = groups
            .iter()
            .any(|group| group == cortexkit_role_llm_runner::capabilities::BILLING_OWNER);
        self.shared.billing_owner.set(advertised).unwrap();
    }
}
