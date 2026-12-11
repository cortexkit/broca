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
        }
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
                .forget_scoped_management_route(&self.bind, &self.scope, route);
        }
    }

    pub(super) async fn open(
        &self,
        module: &str,
        retry: RouteOpenRetry,
    ) -> Result<RouteHandle, ConnError> {
        let route = self
            .plane
            .scoped_management_route(
                &self.bind,
                &self.scope,
                module,
                self.lifecycle.as_ref(),
                retry,
            )
            .await?;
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
