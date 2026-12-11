use super::{
    BindIdentity, ConnResult, GateTarget, RouteHandle, RouteOpenRetry, RouteTarget, SubcConnection,
};
use subc_protocol::scope::ScopeSelector;

impl SubcConnection {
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
            self.route_open_management_scoped_single_attempt(module_id, identity, &scope)
        })
        .await
    }

    /// One scoped management open for callers that supply their own gated retry loop.
    pub(crate) async fn route_open_management_scoped_single_attempt(
        &self,
        module_id: &str,
        identity: &BindIdentity,
        scope: &ScopeSelector,
    ) -> ConnResult<RouteHandle> {
        self.route_open_target(
            RouteTarget::ManagementSurface {
                module_id: module_id.to_string(),
            },
            identity,
            Some(scope.clone()),
            None,
        )
        .await
    }
}
