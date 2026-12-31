//! Reading the package of a chat from the runner that has it.
//!
//! A runner serves a package in pages on its `llm-runner` role, to the module it exported the
//! package for. The daemon tells it which module asks. The route names the session that the chat
//! goes on in and no scope: the package belongs to a module, not to a scope. Like every operation
//! of that role, a page is asked for on the runner's management surface, and answered inside
//! `result`.

use std::sync::Arc;
use std::time::Duration;

use broca_fetch_plan::FetchError;
use broca_protocol::BindIdentity;
use cortexkit_role_llm_runner::{errors, ROLE, VERSION};
use serde_json::{json, Value};
use tokio::time::Instant;

use crate::compaction_plane::{describe_refusal_is_routing, describe_refusal_may_clear};
use crate::connection::SubcConnection;
use crate::role_route::RoleRoute;

/// How long one page may take, with the opening of the route.
const PAGE_BUDGET: Duration = Duration::from_secs(30);

/// Why a page couldn't be read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PackageRouteError {
    /// The runner can't be reached now, or says itself that asking again may help.
    Unavailable(String),
    /// The runner refused, and would again.
    Refused { code: String, message: String },
}

/// The packages of one runner, read for one session. The route closes when this is dropped.
pub struct SubcPackageRoute {
    route: Arc<RoleRoute>,
    runner_module: String,
    bind: BindIdentity,
}

impl SubcPackageRoute {
    pub fn new(conn: Arc<SubcConnection>, runner_module: &str, bind: &BindIdentity) -> Self {
        Self {
            route: Arc::new(RoleRoute::without_discovery(conn, ROLE, VERSION).on_management()),
            runner_module: runner_module.to_owned(),
            bind: bind.clone(),
        }
    }

    /// What the runner answers to `method`, which reads a page.
    pub async fn read(&self, method: &str, params: &Value) -> Result<Value, PackageRouteError> {
        let request = json!({ "method": method, "params": params });
        let deadline = Instant::now() + PAGE_BUDGET;
        let reply = self.route.call(
            &self.runner_module,
            &self.bind,
            None,
            &request,
            deadline,
            true,
        );
        answer_in(reply.await.map_err(read_error)?)
    }
}

/// The answer in a role's `reply`.
fn answer_in(reply: Value) -> Result<Value, PackageRouteError> {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Reply {
        result: Value,
    }
    match serde_json::from_value(reply) {
        Ok(Reply { result }) => Ok(result),
        Err(error) => Err(PackageRouteError::Refused {
            code: errors::HARNESS_MOVE_PACKAGE_INVALID.into(),
            message: format!("the runner's reply isn't one of its role: {error}"),
        }),
    }
}

impl Drop for SubcPackageRoute {
    fn drop(&mut self) {
        let (route, bind) = (Arc::clone(&self.route), self.bind.clone());
        // Outside a runtime the process is ending, and its routes end with it.
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move { route.close_session_routes(&bind).await });
        }
    }
}

fn read_error(error: FetchError) -> PackageRouteError {
    match error {
        FetchError::ProviderRefused { code, message, .. }
            if !errors::is_retryable(&code)
                && !describe_refusal_may_clear(&code)
                && !describe_refusal_is_routing(&code) =>
        {
            PackageRouteError::Refused { code, message }
        }
        FetchError::ProviderRefused { code, message, .. } => {
            PackageRouteError::Unavailable(format!("{code}: {message}"))
        }
        // No route came to be, whatever the daemon's reason.
        FetchError::Refused { code, .. } | FetchError::NotReturning { code } => {
            PackageRouteError::Unavailable(format!("the runner can't be reached: {code}"))
        }
        FetchError::UnknownModule => {
            PackageRouteError::Unavailable("the runner isn't running".into())
        }
        FetchError::Lost(reason) => PackageRouteError::Unavailable(reason),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_answer_is_taken_out_of_its_reply() {
        let page = json!({"package_id": "p"});
        assert_eq!(answer_in(json!({"result": page})), Ok(page.clone()));
        for reply in [page.clone(), json!({"result": page, "more": 1}), json!([])] {
            let refused = answer_in(reply).unwrap_err();
            assert!(
                matches!(&refused, PackageRouteError::Refused { code, .. }
                    if code == errors::HARNESS_MOVE_PACKAGE_INVALID),
                "{refused:?}"
            );
        }
    }

    /// Only a runner's own lasting refusal ends an import. Whatever keeps a page from being asked
    /// for may pass.
    #[test]
    fn a_page_is_refused_for_good_only_by_its_runner() {
        let refusal =
            |code: &str| FetchError::provider_refused(code.into(), None, "in words", false);
        for code in [
            errors::HARNESS_MOVE_PACKAGE_GONE,
            errors::HARNESS_MOVE_NOT_PERMITTED,
            errors::HARNESS_MOVE_MEDIA_GONE,
            "unknown_method",
        ] {
            assert_eq!(
                read_error(refusal(code)),
                PackageRouteError::Refused {
                    code: code.into(),
                    message: "in words".into()
                }
            );
        }
        let not_opened = |code: &str| FetchError::Refused {
            code: code.into(),
            detail: None,
            retryable: false,
        };
        for error in [
            refusal(errors::TRANSIENT),
            refusal(errors::HARNESS_MOVE_SOURCE_UNAVAILABLE),
            refusal("module_reloading"),
            refusal("unknown_module"),
            not_opened("permission_denied"),
            FetchError::UnknownModule,
            FetchError::NotReturning {
                code: "module_failed".into(),
            },
            FetchError::Lost("closed".into()),
        ] {
            let read = read_error(error.clone());
            assert!(
                matches!(read, PackageRouteError::Unavailable(_)),
                "{error:?}"
            );
        }
    }
}
