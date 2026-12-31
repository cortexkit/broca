use super::{
    BindIdentity, ConnResult, GateTarget, RouteHandle, RouteOpenRetry, RouteTarget, SubcConnection,
};
use subc_protocol::scope::ScopeSelector;

impl SubcConnection {
    /// Ask for the spending rule on this dedicated channel. Do not opt in on
    /// account or tool routes, which have different consumers and capabilities.
    pub async fn route_open_budget_within(
        &self,
        module_id: &str,
        identity: &BindIdentity,
        retry: RouteOpenRetry,
    ) -> ConnResult<RouteHandle> {
        self.retry_open_through_gate(GateTarget::management_surface(module_id), retry, || {
            self.route_open_target_with_capabilities(
                RouteTarget::ManagementSurface {
                    module_id: module_id.to_owned(),
                },
                identity,
                None,
                None,
                Some(vec![
                    broca_protocol::spend_budget::OPEN_SPEND_LIMIT_CONSUMER.into(),
                    broca_protocol::spend_budget::LIMITS_KNOWN_CONSUMER.into(),
                ]),
            )
        })
        .await
    }

    /// `route.open` to a management surface under a scope the daemon holds, retrying a
    /// temporary refusal until `retry` runs out. The daemon admits the open only for the scope's
    /// owner or a listed carrier, and stamps the scope on the target's `route.bind`.
    ///
    /// Used by scoped management clients (including prefrontal-core elicitation) and by
    /// real-daemon tests driving broca's management surface. Production callers must first
    /// check `scopes/v1`, since an older daemon would silently ignore the scope selector.
    pub async fn route_open_management_scoped_within(
        &self,
        module_id: &str,
        identity: &BindIdentity,
        scope: ScopeSelector,
        retry: RouteOpenRetry,
    ) -> ConnResult<RouteHandle> {
        self.retry_open_through_gate(GateTarget::management_surface(module_id), retry, || {
            self.route_open_target(
                RouteTarget::ManagementSurface {
                    module_id: module_id.to_owned(),
                },
                identity,
                Some(scope.clone()),
                None,
            )
        })
        .await
    }

    /// Ask Spending Tracker how much of a spending limit is reserved for unfinished work.
    pub async fn route_open_spending_within(
        &self,
        module_id: &str,
        identity: &BindIdentity,
        retry: RouteOpenRetry,
    ) -> ConnResult<RouteHandle> {
        self.retry_open_through_gate(GateTarget::management_surface(module_id), retry, || {
            self.route_open_spending_once(module_id, identity, None, None)
        })
        .await
    }

    pub async fn route_open_account_within(
        &self,
        module_id: &str,
        identity: &BindIdentity,
        retry: RouteOpenRetry,
        waits_for_spending: bool,
    ) -> ConnResult<RouteHandle> {
        self.retry_open_through_gate(GateTarget::management_surface(module_id), retry, || {
            self.route_open_spending_once(module_id, identity, None, Some(waits_for_spending))
        })
        .await
    }

    /// Declare the capabilities again on every replacement channel. `Some` selects
    /// AI Model Routing; `None` opens the legacy Spending Tracker channel.
    pub(crate) async fn route_open_spending_once(
        &self,
        module_id: &str,
        identity: &BindIdentity,
        scope: Option<&ScopeSelector>,
        account_waits_for_spending: Option<bool>,
    ) -> ConnResult<RouteHandle> {
        self.route_open_target_with_capabilities(
            RouteTarget::ManagementSurface {
                module_id: module_id.to_owned(),
            },
            identity,
            scope.cloned(),
            None,
            Some(spending_capabilities(account_waits_for_spending)),
        )
        .await
    }
}

fn spending_capabilities(account_waits_for_spending: Option<bool>) -> Vec<String> {
    let mut capabilities = vec![broca_protocol::spend_budget::OPEN_SPEND_LIMIT_CONSUMER.into()];
    if let Some(waits) = account_waits_for_spending {
        capabilities.push(cortexkit_role_llm_runner::capabilities::ACCOUNT_FINAL_ON_RESUME.into());
        if waits {
            capabilities.push("spend-check-wait/v1".into());
        }
    }
    capabilities
}

#[test]
fn routing_capability_pairs_keep_final_on_resume_independent_of_the_wait_switch() {
    assert_eq!(spending_capabilities(None), ["open-spend-limit/v1"]);
    assert_eq!(
        spending_capabilities(Some(false)),
        ["open-spend-limit/v1", "account-final-on-resume/v1"]
    );
    assert_eq!(
        spending_capabilities(Some(true)),
        [
            "open-spend-limit/v1",
            "account-final-on-resume/v1",
            "spend-check-wait/v1"
        ]
    );
}
