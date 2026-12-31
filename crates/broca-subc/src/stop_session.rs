//! Asking one tool module to stop everything it runs for a session (`tool.stop_session`).
//!
//! The module finds the session's work by the identity its route carries, so the route is opened
//! exactly as one for the session's tool calls: the same bind, and the session's scope at the epoch
//! that holds now.

use broca_protocol::{BindIdentity, SessionScope};
use cortexkit_role_tool_provider::stop_session::StopSessionArguments;
use cortexkit_role_tool_provider::STOP_SESSION_V1;
use serde_json::Value;
use subc_control::CatalogEntry;
use subc_protocol::ErrorBody;
use tokio::time::Instant;

use crate::connection::{never_delivered, refused_before_delivery, SubcConnection};
use crate::late_results::open_session_route;
use crate::subc_plane::tool_routes::FEDERATION_NEVER_SENT;
use crate::{catalog_entry_provides, find_module, ScopeDescriber};

/// How a module answered.
#[derive(Debug, Clone, PartialEq)]
pub enum StopSessionAnswer {
    /// The members of its reply as they came.
    Answered {
        items: Vec<Value>,
        more: Option<u64>,
    },
    /// The request was sent, and no answer came in time or it can't be read.
    NoAnswer,
    /// The module doesn't offer the operation.
    NotDeclared,
    /// The request never reached the module.
    Unreachable,
}

/// Asks `module` to stop what it runs for `session`, recorded under `scope`, and waits for the
/// answer until `deadline`. The module is asked once: whoever sends the same `request_id` again
/// gets the same answer from it.
#[allow(clippy::too_many_arguments)]
pub async fn stop_session(
    conn: &SubcConnection,
    describer: &dyn ScopeDescriber,
    module: &str,
    session: &BindIdentity,
    scope: Option<&SessionScope>,
    session_identity: bool,
    request_id: &str,
    deadline: Instant,
) -> StopSessionAnswer {
    let opening = async {
        let catalog = conn.provider_catalog().await.map_err(|error| {
            log_unreachable(module, &error);
            StopSessionAnswer::Unreachable
        })?;
        if let Some(answer) = without_asking(find_module(&catalog, module)) {
            return Err(answer);
        }
        open_session_route(conn, describer, module, session, scope, session_identity)
            .await
            .map_err(|error| {
                log_unreachable(module, &error);
                StopSessionAnswer::Unreachable
            })
    };
    let route = match tokio::time::timeout_at(deadline, opening).await {
        Ok(Ok((route, _))) => route,
        Ok(Err(answer)) => return answer,
        Err(_) => return StopSessionAnswer::Unreachable,
    };
    let body = serde_json::to_vec(&StopSessionArguments::new(request_id).into_request())
        .expect("a stop request serializes");
    let left = deadline.saturating_duration_since(Instant::now());
    let answer = conn
        .route_request_terminal_with_deadline(&route.handle, body, left)
        .await;
    match answer {
        Ok(Ok(body)) => read_answer(&body).unwrap_or(StopSessionAnswer::NoAnswer),
        Ok(Err(refusal)) => {
            let code = serde_json::from_slice::<ErrorBody>(&refusal)
                .map(|body| body.code)
                .unwrap_or_default();
            tracing::warn!(target: "stop_all", module, code,
                "a tool module refused to stop a session's work");
            if refused_before_delivery(&code) || FEDERATION_NEVER_SENT.contains(&code.as_str()) {
                StopSessionAnswer::Unreachable
            } else {
                StopSessionAnswer::NoAnswer
            }
        }
        Err(error) if never_delivered(&error) => {
            log_unreachable(module, &error);
            StopSessionAnswer::Unreachable
        }
        Err(_) => StopSessionAnswer::NoAnswer,
    }
}

fn log_unreachable(module: &str, error: &crate::connection::ConnError) {
    tracing::warn!(target: "stop_all", module, %error,
        "a tool module could not be reached to stop a session's work");
}

/// The answer for a module that isn't asked, `None` for one to ask. One that the daemon doesn't list
/// is unreachable: it isn't installed, or its computer isn't connected. So is one that doesn't run
/// and of which the daemon doesn't know what it offers.
fn without_asking(entry: Option<&CatalogEntry>) -> Option<StopSessionAnswer> {
    let Some(entry) = entry else {
        return Some(StopSessionAnswer::Unreachable);
    };
    if catalog_entry_provides(entry, STOP_SESSION_V1) {
        None
    } else if entry.capabilities.is_none() && !entry.is_running() {
        Some(StopSessionAnswer::Unreachable)
    } else {
        Some(StopSessionAnswer::NotDeclared)
    }
}

/// Reads only what the caller's answer needs. The items stay as they came, so kinds, outcomes and
/// members that a later module adds reach whoever shows them.
fn read_answer(body: &[u8]) -> Option<StopSessionAnswer> {
    let mut body: Value = serde_json::from_slice(body).ok()?;
    let Value::Array(items) = body.get_mut("items")?.take() else {
        return None;
    };
    let more = match body.get("more") {
        None | Some(Value::Null) => None,
        Some(more) => Some(more.as_u64()?),
    };
    Some(StopSessionAnswer::Answered { items, more })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn entry(members: Value) -> CatalogEntry {
        let mut entry = json!({"module_id": "aft", "roles": [], "control_ops": []});
        for (name, value) in members.as_object().unwrap() {
            entry[name] = value.clone();
        }
        serde_json::from_value(entry).unwrap()
    }

    #[test]
    fn items_of_a_later_module_are_not_changed() {
        let items = json!([
            {"kind": "shell", "id": "s1", "label": "Tests", "outcome": "stopped"},
            {"kind": "hologram", "label": "x", "outcome": "folded", "colour": {"r": [1, 2.5]}},
        ]);
        let body = json!({"items": items, "more": 3, "later": true}).to_string();
        assert_eq!(
            read_answer(body.as_bytes()),
            Some(StopSessionAnswer::Answered {
                items: items.as_array().unwrap().clone(),
                more: Some(3),
            })
        );
    }

    #[test]
    fn an_answer_that_cannot_be_read_is_none() {
        for body in [
            "",
            "[]",
            "{}",
            r#"{"items": {}}"#,
            r#"{"items": [], "more": "3"}"#,
        ] {
            assert_eq!(read_answer(body.as_bytes()), None, "{body}");
        }
    }

    #[test]
    fn only_a_module_that_offers_the_operation_is_asked() {
        let offers = json!({"capabilities": {"provides": [STOP_SESSION_V1]}});
        assert_eq!(without_asking(Some(&entry(offers))), None);
        let other = json!({"capabilities": {"provides": ["tool-provider/v1"]}});
        assert_eq!(
            without_asking(Some(&entry(other))),
            Some(StopSessionAnswer::NotDeclared)
        );
        assert_eq!(
            without_asking(Some(&entry(json!({})))),
            Some(StopSessionAnswer::NotDeclared),
            "a daemon that doesn't say what a running module offers"
        );
        assert_eq!(without_asking(None), Some(StopSessionAnswer::Unreachable));
    }
}
