use super::{
    billing_scopes::ScopeReader, json, BrocaSubject, Harness, LlmRunnerSubject, Reply, RunnerRoute,
};
use std::path::Path;

impl BrocaSubject {
    /// The harness and the runner can be different binaries with different features.
    pub(super) async fn read_switched_capabilities(&self, scratch: &Path) {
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
        let declares = |capability: &str| groups.iter().any(|group| group == capability);
        use cortexkit_role_llm_runner::capabilities::{
            BILLING_OWNER, FOLLOWS_FOLDER, SELECTED_TURN,
        };
        self.shared
            .billing_owner
            .set(declares(BILLING_OWNER))
            .unwrap();
        self.shared
            .selected_turn_advertised
            .set(declares(SELECTED_TURN))
            .unwrap();
        self.shared
            .follows_folder_advertised
            .set(declares(FOLLOWS_FOLDER))
            .unwrap();
        if declares(BILLING_OWNER) {
            let (handle, serve) = subc_client_rs::serve_with_handle(
                &live.connection_file,
                ScopeReader::manifest(),
                ScopeReader,
            )
            .await
            .expect("registering billing scope capability reader");
            let service_support =
                handle.daemon_supports(subc_protocol::scope::SCOPE_BILLED_TO_PARENT_CAPABILITY);
            self.shared
                .service_billing_scope
                .set(service_support)
                .unwrap();
            drop(serve);
        }
    }
}
