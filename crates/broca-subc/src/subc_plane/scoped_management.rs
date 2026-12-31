use super::*;

/// A session-scoped management route and its confirmed daemon stamp. The stamp stays private:
/// callers can check whether an unsent request can move to a replacement, not read attribution.
pub struct ScopedManagementRoute {
    pub handle: RouteHandle,
    stamp: ScopeStamp,
    close_on_drop: Option<Arc<RouteCloser>>,
}

impl ScopedManagementRoute {
    pub fn can_retry_on(&self, replacement: &Self) -> bool {
        may_resend_under(&self.stamp, &replacement.stamp)
    }
}

/// Why a scoped management route did not open: a connection failure, or a refusal to do with
/// the run's scope ([`ToolPlaneError::ScopeRefused`]), kept typed so a caller can tell a scope
/// that ended from a module it could not reach.
#[derive(Debug)]
pub enum ScopedRouteOpenError {
    Connection(ConnError),
    Plane(ToolPlaneError),
}

impl ScopedRouteOpenError {
    /// The scope refusal code, when the open was refused because the run's scope ended or is no
    /// longer live (see [`ToolPlaneError::ended_scope_reason`]).
    pub fn ended_scope_reason(&self) -> Option<&str> {
        match self {
            Self::Plane(error) => error.ended_scope_reason(),
            Self::Connection(_) => None,
        }
    }
}

impl From<ScopedRouteOpenError> for ConnError {
    fn from(error: ScopedRouteOpenError) -> Self {
        match error {
            ScopedRouteOpenError::Connection(error) => error,
            ScopedRouteOpenError::Plane(error) => ConnError::Protocol(error.to_string()),
        }
    }
}

impl Drop for ScopedManagementRoute {
    fn drop(&mut self) {
        if let Some(closer) = self.close_on_drop.take() {
            let handle = self.handle;
            tokio::spawn(async move { closer.close(handle).await });
        }
    }
}

impl SubcToolPlane {
    /// A read-only fork can borrow the parent session's route lifetime but must not create one:
    /// no actor would close a lifetime created after the parent session's actor has left.
    pub fn existing_session_lifecycle_token(
        &self,
        bind: &BindIdentity,
    ) -> Option<CancellationToken> {
        self.session_cancel
            .lock()
            .unwrap()
            .get(&Self::session_key(bind))
            .cloned()
    }

    /// Management requests on the session's routes use the same consumer as its tool calls.
    pub fn session_consumer(&self) -> Result<&SubcConnection, ConnError> {
        self.conn.upgrade_connection().ok_or_else(|| {
            ConnError::Protocol("the session plane has no subc consumer connection".into())
        })
    }

    /// Get or open the account routing channel under the session's frozen scope. Tool and management
    /// channels cannot alias, but both are pooled and reclaimed with the same session lifecycle.
    /// With no live session actor (a fork of a closed head), the returned route owns its cleanup.
    pub async fn scoped_account_route(
        &self,
        bind: &BindIdentity,
        scope: &SessionScope,
        module: &str,
        lifecycle: Option<&CancellationToken>,
        retry: RouteOpenRetry,
        waits_for_spending: bool,
    ) -> Result<ScopedManagementRoute, ScopedRouteOpenError> {
        let closed = || {
            ScopedRouteOpenError::Connection(ConnError::Transport(
                "session closed during route open".into(),
            ))
        };
        let conn = self
            .session_consumer()
            .map_err(ScopedRouteOpenError::Connection)?;
        let mut key = Self::route_key(bind, Some(scope), module);
        key.management = true;
        if let Some(lifecycle) = lifecycle {
            let mut routes = self.routes.lock().unwrap();
            if lifecycle.is_cancelled() {
                return Err(closed());
            }
            if let Some(route) = live_management_route(&mut routes, &key, conn) {
                return Ok(route);
            }
        }
        let guard = ToolOpenGuard::default();
        let detached = CancellationToken::new();
        let cancel = lifecycle.unwrap_or(&detached);
        let (handle, stamp) = self
            .open_confirmed_scope(
                bind,
                module,
                scope,
                cancel,
                None,
                &guard,
                // Routing is asked before a run exists, or beside one that can do without an
                // answer, and always within a budget far shorter than the wait for an ended scope.
                ScopeWait::Unsynced,
                |selector, hold| async move {
                    retry_route_open_with_scope_hold(
                        retry,
                        Some(hold),
                        Some(cancel),
                        || Some(conn.module_gate(&GateTarget::management_surface(module))),
                        || {
                            conn.route_open_spending_once(
                                module,
                                bind,
                                Some(&selector),
                                Some(waits_for_spending),
                            )
                        },
                    )
                    .await
                },
            )
            .await
            .map_err(|error| match error {
                RouteEnsureError::Connection(error) => ScopedRouteOpenError::Connection(error),
                RouteEnsureError::Plane(error) => {
                    if let ToolPlaneError::ScopeRefused { code, detail } = &error {
                        tracing::warn!(target: "accounts", module, scope_refusal = %code,
                            %detail, "scoped routing route did not open");
                    }
                    ScopedRouteOpenError::Plane(error)
                }
            })?;
        let Some(lifecycle) = lifecycle else {
            return Ok(ScopedManagementRoute {
                handle,
                stamp,
                close_on_drop: Some(self.closer.clone()),
            });
        };
        let route = {
            let mut routes = self.routes.lock().unwrap();
            if lifecycle.is_cancelled() {
                None
            } else if let Some(route) = live_management_route(&mut routes, &key, conn) {
                Some(route)
            } else {
                cache_route_state(
                    &mut routes,
                    key,
                    handle,
                    Arc::new(Semaphore::new(1)),
                    Some(stamp.clone()),
                );
                Some(ScopedManagementRoute {
                    handle,
                    stamp,
                    close_on_drop: None,
                })
            }
        };
        if route.as_ref().is_none_or(|route| route.handle != handle) {
            self.closer.close(handle).await;
        }
        route.ok_or_else(closed)
    }

    pub fn forget_scoped_account_route(
        &self,
        bind: &BindIdentity,
        scope: &SessionScope,
        handle: RouteHandle,
    ) {
        let session = Self::session_key(bind);
        let scope = scope_key(Some(scope));
        let removed = {
            let mut routes = self.routes.lock().unwrap();
            let key = session_scope_routes(&routes, &session, &scope)
                .find(|(key, route)| key.management && route.handle == handle)
                .map(|(key, _)| key.clone());
            key.and_then(|key| routes.remove(&key))
        };
        if removed.is_some() {
            self.close_route_best_effort(handle);
        }
    }
}

fn live_management_route(
    routes: &mut BTreeMap<RouteKey, RouteState>,
    key: &RouteKey,
    conn: &SubcConnection,
) -> Option<ScopedManagementRoute> {
    let route = routes.get_mut(key)?;
    if !conn.route_is_open(&route.handle) {
        routes.remove(key);
        return None;
    }
    route.last_used = Instant::now();
    Some(ScopedManagementRoute {
        handle: route.handle,
        stamp: route
            .stamp
            .clone()
            .expect("scoped management route has a stamp"),
        close_on_drop: None,
    })
}
