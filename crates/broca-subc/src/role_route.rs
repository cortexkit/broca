//! Shared module-level role RPCs: frozen session scopes, discovery, caching and deadline cleanup.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use broca_fetch_plan::FetchError;
use broca_protocol::{BindIdentity, SessionScope};
use serde::{de::DeserializeOwned, Serialize};
use serde_json::Value;
use subc_protocol::scope::{ScopeSelector, ScopeStamp};
use tokio::sync::{Mutex as AsyncMutex, MutexGuard};
use tokio::time::{timeout_at, Instant};

use crate::connection::{
    not_coming_back, refused_before_delivery, ConnError, RoleSurface, RouteHandle, RouteOpenRetry,
    ServedRole, SubcConnection,
};
use crate::scope_describe::ScopeDescriber;

// The serialized selector includes its owner, ref and frozen epoch. Keeping it in the key
// prevents a route opened for one scope from serving another, even for the same bind identity.
// A slot's route may be open under a later epoch its scope was followed to; it still serves
// only calls for the same frozen scope.
type RouteKey = (BindIdentity, String, Option<String>);
type RouteSlot = Arc<AsyncMutex<SlotState>>;

/// One cached route and the stamp `scope.describe` gave the run's scope at the run's own epoch
/// when the route was opened, kept to compare the agent of a later epoch the route would
/// follow on a reopen.
#[derive(Default)]
struct SlotState {
    route: Option<RouteHandle>,
    stamp_at_run_epoch: Option<ScopeStamp>,
}

fn route_key(bind: &BindIdentity, provider: &str, selector: Option<&ScopeSelector>) -> RouteKey {
    (
        bind.clone(),
        provider.to_owned(),
        selector.map(|selector| {
            serde_json::to_string(selector).expect("scope selector is serializable")
        }),
    )
}

/// The waits before opening again after a provider's route kept answering that it never delivered
/// the request. The first new open comes at once; while the provider restarts, that open does the
/// waiting itself.
const UNDELIVERED_REOPEN_WAIT: (Duration, Duration) =
    (Duration::from_millis(100), Duration::from_secs(1));

type DescribeCheck = fn(&Value) -> Result<(), String>;

pub(crate) struct RoleRoute {
    conn: Arc<SubcConnection>,
    role: ServedRole,
    check_describe: Option<DescribeCheck>,
    routes: Mutex<HashMap<RouteKey, RouteSlot>>,
    /// Asks the daemon about a scope before a scoped open, so a run whose owner re-synced
    /// its scope at a later epoch opens there ([`followed_scope_selector`]). Without one,
    /// every scoped open uses the run's frozen epoch.
    describer: Option<Arc<dyn ScopeDescriber>>,
}

impl RoleRoute {
    pub(crate) fn new(
        conn: Arc<SubcConnection>,
        role: &'static str,
        version: &'static str,
        check_describe: DescribeCheck,
    ) -> Self {
        Self {
            conn,
            role: ServedRole {
                name: role,
                version,
                surface: RoleSurface::Tools,
            },
            check_describe: Some(check_describe),
            routes: Mutex::new(HashMap::new()),
            describer: None,
        }
    }

    /// Describe the run's scope before each scoped open; see [`Self::describer`].
    pub(crate) fn with_scope_describer(mut self, describer: Arc<dyn ScopeDescriber>) -> Self {
        self.describer = Some(describer);
        self
    }

    /// Protocols whose role contract has no discovery op open their bound route
    /// directly. Role selection is still enforced by the daemon at route open.
    pub(crate) fn without_discovery(
        conn: Arc<SubcConnection>,
        role: &'static str,
        version: &'static str,
    ) -> Self {
        Self {
            conn,
            role: ServedRole {
                name: role,
                version,
                surface: RoleSurface::Tools,
            },
            check_describe: None,
            routes: Mutex::new(HashMap::new()),
            describer: None,
        }
    }

    /// Opens the role where a module serves its sessions instead of among its tools.
    pub(crate) fn on_management(mut self) -> Self {
        self.role.surface = RoleSurface::Management;
        self
    }

    pub(crate) async fn close_session_routes(&self, bind: &BindIdentity) {
        let slots: Vec<_> = {
            let mut routes = self.routes.lock().unwrap();
            let keys: Vec<_> = routes
                .keys()
                .filter(|(key, _, _)| key == bind)
                .cloned()
                .collect();
            keys.into_iter()
                .filter_map(|key| routes.remove(&key))
                .collect()
        };
        for slot in slots {
            if let Some(route) = slot.lock().await.route.take() {
                let _ = self.conn.route_close(&route).await;
            }
        }
    }

    /// Sends one request of the role and reads its answer, by `deadline`. A provider that never got
    /// the request, because it is being restarted or its route is gone, is asked again on a fresh
    /// route until then. With `retry_transient`, a provider that answers `transient` is asked once
    /// more.
    pub(crate) async fn call<P: Serialize + Sync, A: DeserializeOwned>(
        &self,
        provider: &str,
        bind: &BindIdentity,
        scope: Option<&SessionScope>,
        request: &P,
        deadline: Instant,
        retry_transient: bool,
    ) -> Result<A, FetchError> {
        let body =
            serde_json::to_vec(request).map_err(|error| FetchError::Lost(error.to_string()))?;
        timeout_at(deadline, async {
            let selector = self.selector(scope, deadline).await?;
            let slot = self
                .routes
                .lock()
                .unwrap()
                .entry(route_key(bind, provider, selector.as_ref()))
                .or_insert_with(|| Arc::new(AsyncMutex::new(SlotState::default())))
                .clone();
            let mut guard = slot.lock().await;
            let mut retried = false;
            let mut reopen_wait = Duration::ZERO;
            let mut upgrade = crate::daemon_upgrade::Retry::default();
            loop {
                let deadline = upgrade
                    .deadline()
                    .map_or(deadline, |ceiling| ceiling.min(deadline));
                if Instant::now() >= deadline {
                    return Err(expired());
                }
                let result = self
                    .attempt(
                        provider,
                        bind,
                        scope,
                        selector.clone(),
                        &body,
                        deadline,
                        &mut guard,
                    )
                    .await;
                if let Err(error) = &result {
                    if upgrade.after_fetch(error, &self.conn).await {
                        continue;
                    }
                }
                if matches!(&result, Err(FetchError::ProviderRefused { code, .. })
                    if refused_before_delivery(code))
                {
                    tokio::time::sleep(reopen_wait).await;
                    let (first, longest) = UNDELIVERED_REOPEN_WAIT;
                    reopen_wait = (reopen_wait * 2).clamp(first, longest);
                    continue;
                }
                if retry_transient
                    && !retried
                    && matches!(
                        &result,
                        Err(
                            FetchError::Refused { code, .. }
                            | FetchError::ProviderRefused { code, .. }
                        ) if code == "transient"
                    )
                {
                    retried = true;
                    continue;
                }
                return result;
            }
        })
        .await
        .unwrap_or_else(|_| Err(expired()))
    }

    #[allow(clippy::too_many_arguments)]
    async fn attempt<A: DeserializeOwned>(
        &self,
        provider: &str,
        bind: &BindIdentity,
        scope: Option<&SessionScope>,
        selector: Option<ScopeSelector>,
        body: &[u8],
        deadline: Instant,
        guard: &mut MutexGuard<'_, SlotState>,
    ) -> Result<A, FetchError> {
        // Only a decoded answer returns the handle to the cache. Errors and cancelled futures
        // close their lease, so subsequent calls rediscover instead of reusing a poisoned route.
        let mut lease = RouteLease {
            conn: self.conn.clone(),
            route: guard.route.take(),
        };
        if lease
            .route
            .is_some_and(|route| !self.conn.route_is_open(&route))
        {
            lease.route = None;
        }
        if lease.route.is_none() {
            if let Some(check_describe) = self.check_describe {
                let (opened, describe) = self
                    .open_and_describe(
                        provider,
                        bind,
                        scope,
                        selector,
                        &mut guard.stamp_at_run_epoch,
                        deadline,
                    )
                    .await?;
                lease = opened;
                let describe = describe.map_err(refused)?;
                check_describe(&describe).map_err(|problems| FetchError::Refused {
                    code: broca_fetch_plan::admit::INVALID_ANSWER.into(),
                    detail: Some(serde_json::json!({"provider": provider, "problems": problems})),
                    retryable: false,
                })?;
            } else {
                lease = self
                    .open(
                        provider,
                        bind,
                        scope,
                        selector,
                        &mut guard.stamp_at_run_epoch,
                        deadline,
                    )
                    .await?;
            }
        }
        let answer = self
            .request(lease.route.as_ref().unwrap(), body.to_vec(), deadline)
            .await?;
        guard.route = lease.route.take();
        Ok(answer)
    }

    /// One discovery on a fresh route: open it and return its unchecked `role.describe` answer,
    /// or the provider's refusal of the describe as it sent it, without sending any op of the
    /// role; then close the route. Fetch-plan admission uses this to learn whether a provider
    /// serves the role before it admits a session's first send, so a session is never started
    /// against a provider that cannot serve it. It never touches the cached call routes.
    pub(crate) async fn describe(
        &self,
        provider: &str,
        bind: &BindIdentity,
        scope: Option<&SessionScope>,
        deadline: Instant,
    ) -> Result<Result<Value, subc_protocol::ErrorBody>, FetchError> {
        timeout_at(deadline, async {
            let selector = self.selector(scope, deadline).await?;
            let mut upgrade = crate::daemon_upgrade::Retry::default();
            loop {
                let deadline = upgrade
                    .deadline()
                    .map_or(deadline, |ceiling| ceiling.min(deadline));
                if Instant::now() >= deadline {
                    return Err(expired());
                }
                let (mut lease, describe) = self
                    .open_and_describe(provider, bind, scope, selector.clone(), &mut None, deadline)
                    .await?;
                if let Err(refusal) = &describe {
                    if upgrade
                        .after_refusal(&refusal.code, refusal.detail.as_ref(), &self.conn)
                        .await
                    {
                        continue;
                    }
                }
                if let Some(route) = lease.route.take() {
                    let _ = self.conn.route_close(&route).await;
                }
                return Ok(describe);
            }
        })
        .await
        .unwrap_or_else(|_| Err(expired()))
    }

    /// Open a route to `provider` under this role's `role_versions` and ask it `role.describe`.
    /// The returned lease owns the route; dropping it closes the route. A refusal of the
    /// describe is returned as sent, for the caller to classify.
    async fn open_and_describe(
        &self,
        provider: &str,
        bind: &BindIdentity,
        scope: Option<&SessionScope>,
        selector: Option<ScopeSelector>,
        stamp_at_run_epoch: &mut Option<ScopeStamp>,
        deadline: Instant,
    ) -> Result<(RouteLease, Result<Value, subc_protocol::ErrorBody>), FetchError> {
        let lease = self
            .open(
                provider,
                bind,
                scope,
                selector,
                stamp_at_run_epoch,
                deadline,
            )
            .await?;
        let describe = match self
            .exchange(
                lease.route.as_ref().expect("opened route"),
                serde_json::to_vec(&serde_json::json!({"method": "role.describe", "params": {}}))
                    .expect("describe request is serializable"),
                deadline,
            )
            .await?
        {
            Ok(reply) => Ok(decode(&reply)?),
            Err(refusal) => Err(refusal),
        };
        Ok((lease, describe))
    }

    /// Open a route to `provider`. `selector` is the run's frozen scope selector (or none); a
    /// scoped open asks the describer first and may follow the scope to a later live epoch
    /// ([`followed_scope_selector`]). `stamp_at_run_epoch` is the stamp kept for this route's
    /// slot: it is compared with a later epoch's agent, and replaced when the describe reads the
    /// scope live at the run's own epoch.
    async fn open(
        &self,
        provider: &str,
        bind: &BindIdentity,
        scope: Option<&SessionScope>,
        selector: Option<ScopeSelector>,
        stamp_at_run_epoch: &mut Option<ScopeStamp>,
        deadline: Instant,
    ) -> Result<RouteLease, FetchError> {
        let scoped = selector.is_some();
        let selector = match (scope, selector, &self.describer) {
            (Some(scope), Some(_), Some(describer)) => {
                let followed = crate::subc_plane::followed_scope_selector(
                    Some(&**describer),
                    scope,
                    stamp_at_run_epoch.as_ref(),
                    bind,
                    provider,
                )
                .await
                .map_err(scope_unverifiable)?;
                if let Some(stamp) = followed.stamp_at_run_epoch {
                    *stamp_at_run_epoch = Some(stamp);
                }
                Some(followed.selector)
            }
            (_, selector, _) => selector,
        };
        let route = self
            .conn
            .route_open_role_within(
                provider,
                bind,
                self.role,
                selector,
                RouteOpenRetry {
                    budget: deadline.saturating_duration_since(Instant::now()),
                    max_interval: Duration::from_secs(1),
                },
            )
            .await
            .map_err(|error| {
                if scoped {
                    crate::role_route_diagnostics::observe(provider, self.role.name, bind, &error);
                }
                open_error(error)
            })?;
        Ok(RouteLease {
            conn: self.conn.clone(),
            route: Some(route),
        })
    }

    async fn selector(
        &self,
        scope: Option<&SessionScope>,
        deadline: Instant,
    ) -> Result<Option<ScopeSelector>, FetchError> {
        let Some(scope) = scope else {
            return Ok(None);
        };
        let capabilities = self
            .conn
            .scoped_server_capabilities(deadline)
            .await
            .map_err(|error| FetchError::Lost(error.to_string()))?;
        if !capabilities
            .iter()
            .any(|capability| capability == subc_protocol::scope::CAP_SCOPES_V1)
        {
            return Err(FetchError::Refused {
                code: "scope_unsupported".into(),
                detail: None,
                retryable: false,
            });
        }
        crate::subc_plane::frozen_scope_selector(scope)
            .map(Some)
            .map_err(scope_unverifiable)
    }

    async fn request<A: DeserializeOwned>(
        &self,
        route: &RouteHandle,
        body: Vec<u8>,
        deadline: Instant,
    ) -> Result<A, FetchError> {
        match self.exchange(route, body, deadline).await? {
            Ok(reply) => decode(&reply),
            Err(refusal) => Err(refused(refusal)),
        }
    }

    /// One request on `route`: the reply bytes, or the error body the route answered with.
    async fn exchange(
        &self,
        route: &RouteHandle,
        body: Vec<u8>,
        deadline: Instant,
    ) -> Result<Result<Vec<u8>, subc_protocol::ErrorBody>, FetchError> {
        let remaining = deadline.saturating_duration_since(Instant::now());
        self.conn
            .route_unary_reply(route, body, remaining)
            .await
            .map_err(|error| FetchError::Lost(error.to_string()))
    }
}

fn decode<A: DeserializeOwned>(reply: &[u8]) -> Result<A, FetchError> {
    serde_json::from_slice(reply).map_err(|error| {
        FetchError::provider_refused(
            broca_fetch_plan::admit::INVALID_ANSWER.into(),
            None,
            &format!("provider role reply is not valid JSON: {error}"),
            false,
        )
    })
}

/// A role call's refusal by the provider; of those only `transient` may be retried.
fn refused(refusal: subc_protocol::ErrorBody) -> FetchError {
    let retryable = refusal.code == "transient";
    FetchError::provider_refused(refusal.code, refusal.detail, &refusal.message, retryable)
}

struct RouteLease {
    conn: Arc<SubcConnection>,
    route: Option<RouteHandle>,
}
impl Drop for RouteLease {
    fn drop(&mut self) {
        if let Some(route) = self.route.take() {
            let conn = self.conn.clone();
            // Closing a known handle must not extend the RPC deadline. Opens cancelled before
            // returning a handle are covered by the connection's late-open cleanup.
            tokio::spawn(async move {
                let _ = conn.route_close(&route).await;
            });
        }
    }
}

fn scope_unverifiable(detail: String) -> FetchError {
    FetchError::Refused {
        code: "scope_unverifiable".into(),
        detail: Some(Value::String(detail)),
        retryable: false,
    }
}

fn expired() -> FetchError {
    FetchError::Lost("role call deadline expired".into())
}
/// Role and tool-provider admission opens share the protocol's retry allowlist.
pub(crate) fn open_error(error: ConnError) -> FetchError {
    match error {
        ConnError::Rejected(message) => {
            let code = message.code();
            if code == subc_protocol::error_codes::UNKNOWN_MODULE {
                FetchError::UnknownModule
            } else if not_coming_back(&message) {
                FetchError::NotReturning { code: code.into() }
            } else {
                FetchError::Refused {
                    code: code.into(),
                    detail: None,
                    retryable: subc_protocol::error_codes::is_retryable_route_open(code),
                }
            }
        }
        error => FetchError::Lost(error.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cache_key_includes_scope_owner_ref_and_frozen_epoch() {
        let bind = BindIdentity::new("/project", "broca", "session");
        let selector = |owner: &str, reference: &str, epoch| {
            ScopeSelector::new(
                subc_protocol::Principal::Reserved {
                    module_id: owner.into(),
                },
                reference,
                epoch,
            )
        };
        let original = route_key(
            &bind,
            "provider",
            Some(&selector("owner", "scope", Some(1))),
        );
        assert_eq!(
            original,
            route_key(
                &bind,
                "provider",
                Some(&selector("owner", "scope", Some(1)))
            )
        );
        for other in [
            None,
            Some(selector("other", "scope", Some(1))),
            Some(selector("owner", "other", Some(1))),
            Some(selector("owner", "scope", Some(2))),
            Some(selector("owner", "scope", None)),
        ] {
            assert_ne!(original, route_key(&bind, "provider", other.as_ref()));
        }
    }

    #[test]
    fn admission_opens_use_the_protocol_retry_allowlist() {
        for (code, retryable) in [
            ("module_warming", true),
            ("module_reloading", true),
            ("target_unavailable", true),
            ("module_timeout", true),
            ("unknown_module", false),
            ("module_rejected", false),
            ("permission_denied", false),
            ("scope_not_carrier", false),
            ("future_code", false),
        ] {
            let body = subc_protocol::ErrorBody::new(code, "module_warming — diagnostic only");
            let error = ConnError::Rejected(crate::connection::decode_error_body(
                &serde_json::to_vec(&body).unwrap(),
            ));
            match open_error(error) {
                FetchError::UnknownModule => assert_eq!(code, "unknown_module"),
                FetchError::Refused {
                    code: actual,
                    retryable: actual_retryable,
                    ..
                } => {
                    assert_eq!(actual, code);
                    assert_eq!(actual_retryable, retryable, "{code}");
                }
                other => panic!("unexpected classification for {code}: {other:?}"),
            }
        }
        assert!(matches!(
            open_error(ConnError::Transport("lost".into())),
            FetchError::Lost(_)
        ));
    }
}
