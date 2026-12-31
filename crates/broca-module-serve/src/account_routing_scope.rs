use super::*;
use broca_subc::{ConnError, RouteHandle, RouteOpenRetry, SubcConnection, SubcToolPlane};

/// A selection exchange uses one frozen scope, including across a transport retry. The plane,
/// not the exchange, owns the route lifetime: the next exchange can reuse the same channel.
#[derive(Clone)]
pub(super) struct ScopedRouting {
    plane: Arc<SubcToolPlane>,
    bind: BindIdentity,
    scope: SessionScope,
    lifecycle: Option<tokio_util::sync::CancellationToken>,
    bound: Arc<Mutex<Option<broca_subc::subc_plane::ScopedManagementRoute>>>,
    /// The scope refusal code (`scope_ended`, `scope_not_live`, `scope_parent_ended`) when a
    /// routing route could not open because the run's scope ended. A scope that ended at the
    /// run's epoch never comes back there, so it is kept for the transport's life.
    ended_scope: Arc<Mutex<Option<String>>>,
}

impl ScopedRouting {
    pub(super) fn new(
        plane: Arc<SubcToolPlane>,
        bind: &BindIdentity,
        scope: &SessionScope,
        existing_pool_only: bool,
    ) -> Self {
        let lifecycle = if existing_pool_only {
            plane.existing_session_lifecycle_token(bind)
        } else {
            Some(plane.capture_session_lifecycle_token(bind))
        };
        Self {
            plane,
            bind: bind.clone(),
            scope: scope.clone(),
            lifecycle,
            bound: Arc::new(Mutex::new(None)),
            ended_scope: Arc::new(Mutex::new(None)),
        }
    }

    /// The refusal code recorded when a routing route could not open because the run's scope
    /// ended or is no longer live; `None` otherwise.
    pub(super) fn ended_scope(&self) -> Option<String> {
        self.ended_scope.lock().unwrap().clone()
    }

    pub(super) fn consumer(&self) -> Result<&SubcConnection, ConnError> {
        if self
            .lifecycle
            .as_ref()
            .is_some_and(|token| token.is_cancelled())
        {
            return Err(ConnError::Transport(
                "session closed before routing request".into(),
            ));
        }
        self.plane.session_consumer()
    }

    pub(super) fn forget(&self, route: RouteHandle) {
        if self.lifecycle.is_some() {
            self.plane
                .forget_scoped_account_route(&self.bind, &self.scope, route);
        }
    }

    pub(super) async fn open(
        &self,
        module: &str,
        retry: RouteOpenRetry,
    ) -> Result<RouteHandle, ConnError> {
        let route = self
            .plane
            .scoped_account_route(
                &self.bind,
                &self.scope,
                module,
                self.lifecycle.as_ref(),
                retry,
                broca_module::spend_card::waits_for_spending_checks(),
            )
            .await
            .map_err(|error| {
                if let Some(code) = error.ended_scope_reason() {
                    *self.ended_scope.lock().unwrap() = Some(code.to_owned());
                }
                ConnError::from(error)
            })?;
        let handle = route.handle;
        let mut bound = self.bound.lock().unwrap();
        if bound
            .as_ref()
            .is_some_and(|previous| !previous.can_retry_on(&route))
        {
            return Err(ConnError::Protocol(
                "the session's daemon scope changed before the routing request could be retried"
                    .into(),
            ));
        }
        *bound = Some(route);
        Ok(handle)
    }
}
