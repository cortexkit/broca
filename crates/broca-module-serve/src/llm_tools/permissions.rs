//! Operator-only visibility and revocation of private-content grants. These operations
//! share the consent store, but never settle cards or release calls waiting on them.

use std::sync::Arc;

use broca_protocol::{BindPrincipal, SessionScope};
use broca_store::grants::{Grant, GrantKind, GrantsStore, ScopeIdentity};
use futures::StreamExt;
use serde::Deserialize;
use serde_json::{json, value::RawValue, Value};
use subc_protocol::tool_call::ToolCallRequest;

use super::consent::{ConsentIo, RunLiveness};

type Answer = Result<Box<RawValue>, Vec<u8>>;

/// How many runs one list asks about at the same time. Each question goes to the daemon.
const RUNS_ASKED_AT_ONCE: usize = 4;

pub struct Permissions {
    store: Arc<GrantsStore>,
    io: Option<Arc<dyn ConsentIo>>,
}

impl Permissions {
    pub fn new(store: Arc<GrantsStore>, io: Option<Arc<dyn ConsentIo>>) -> Self {
        Self { store, io }
    }

    pub async fn answer(&self, body: &[u8], principal: Option<&BindPrincipal>) -> Answer {
        self.answer_envelope(body, principal, |body| {
            let request: ToolCallRequest = serde_json::from_slice(body).map_err(|e| {
                error(
                    "invalid_params",
                    format!("invalid permissions request: {e}"),
                )
            })?;
            Ok((request.name, request.arguments))
        })
        .await
    }

    /// Answer the management envelope used by the manifest's operation list. Both entry points only
    /// parse their respective request formats; both then call the same operation implementation.
    pub async fn answer_management(
        &self,
        body: &[u8],
        principal: Option<&BindPrincipal>,
    ) -> Answer {
        self.answer_envelope(body, principal, |body| {
            let request: broca_wire::RouteRequest = serde_json::from_slice(body).map_err(|e| {
                error(
                    "invalid_params",
                    format!("invalid permissions request: {e}"),
                )
            })?;
            Ok((request.method, request.params))
        })
        .await
    }

    async fn answer_envelope(
        &self,
        body: &[u8],
        principal: Option<&BindPrincipal>,
        parse: impl FnOnce(&[u8]) -> Result<(String, Value), Vec<u8>>,
    ) -> Answer {
        // Admission precedes even reading grants: the inventory is operator authority too. Keep this
        // ahead of both envelope parsers so a refused caller cannot probe either parser's errors.
        if !operator_admitted(principal) {
            return Err(error(
                "permissions_operator_required",
                "permissions operations require the direct operator or reserved:cingulate",
            ));
        }
        let (name, params) = parse(body)?;
        self.answer_parsed(&name, params).await
    }

    async fn answer_parsed(&self, name: &str, params: Value) -> Answer {
        match name {
            "permissions.list" => {
                #[derive(Deserialize)]
                #[serde(deny_unknown_fields)]
                struct Params {
                    agent_id: Option<String>,
                }
                let params: Params = serde_json::from_value(params).map_err(|e| {
                    error(
                        "invalid_params",
                        format!("invalid permissions.list arguments: {e}"),
                    )
                })?;
                let mut grants = self.store.grants().map_err(store_error)?;
                if let Some(agent) = &params.agent_id {
                    grants.retain(|grant| &grant.holder == agent);
                }
                let ended = self.ended_runs(&grants).await;
                // The questions can take long, so the time is read after them.
                let now = super::held::epoch_ms();
                let mut rows = Vec::new();
                for grant in &grants {
                    if is_for_ended_run(grant, &ended) {
                        // Every later list would ask about this run again. A grant that couldn't be
                        // removed is left for the next list.
                        if let Err(error) = self.store.forget_ended_run(&grant.id) {
                            tracing::warn!(
                                target: "llm_tools.consent",
                                grant_id = %grant.id,
                                %error,
                                "a permission for an ended run could not be removed"
                            );
                        }
                    } else if visible(grant, now) {
                        rows.push(row(grant));
                    }
                }
                reply(json!({"grants":rows}))
            }
            "permissions.revoke" => {
                #[derive(Deserialize)]
                #[serde(deny_unknown_fields)]
                struct Params {
                    id: String,
                }
                let params: Params = serde_json::from_value(params).map_err(|e| {
                    error(
                        "invalid_params",
                        format!("invalid permissions.revoke arguments: {e}"),
                    )
                })?;
                let grant = self
                    .store
                    .grants()
                    .map_err(store_error)?
                    .into_iter()
                    .find(|g| g.id == params.id);
                let live = match grant {
                    Some(grant) => visible(&grant, super::held::epoch_ms()),
                    None => false,
                };
                let revoked = live && self.store.revoke(&params.id).map_err(store_error)?;
                reply(json!({"outcome":if revoked { "revoked" } else { "not_found" }}))
            }
            _ => Err(error("unknown_method", "unknown permissions operation")),
        }
    }

    /// The runs with a grant in `grants` that have provably ended. Each run is asked about once.
    async fn ended_runs(&self, grants: &[Grant]) -> Vec<ScopeIdentity> {
        let Some(io) = &self.io else {
            return Vec::new();
        };
        let mut runs: Vec<(ScopeIdentity, SessionScope)> = Vec::new();
        for grant in grants {
            let Some(run) = grant
                .scope
                .as_ref()
                .filter(|_| grant.kind == GrantKind::Run)
            else {
                continue;
            };
            if runs.iter().any(|(asked, _)| asked == run) {
                continue;
            }
            let owner = match BindPrincipal::from_owner_string(&run.owner) {
                owner @ (BindPrincipal::Direct | BindPrincipal::Reserved { .. }) => owner,
                _ => continue,
            };
            let session = SessionScope {
                owner,
                agent_id_frozen: false,
                scope_ref: run.scope_ref.clone(),
                scope_epoch: run.scope_epoch,
                agent_id: Some(grant.holder.clone()),
                run_id: None,
                flow_id: None,
                sender: None,
            };
            runs.push((run.clone(), session));
        }
        let questions: Vec<_> = runs
            .into_iter()
            .map(|(run, session)| {
                let io = io.clone();
                async move { (io.run_live(&session).await == RunLiveness::Ended).then_some(run) }
            })
            .collect();
        futures::stream::iter(questions)
            .buffered(RUNS_ASKED_AT_ONCE)
            .filter_map(std::future::ready)
            .collect()
            .await
    }
}

fn is_for_ended_run(grant: &Grant, ended: &[ScopeIdentity]) -> bool {
    grant.kind == GrantKind::Run
        && grant
            .scope
            .as_ref()
            .is_some_and(|scope| ended.contains(scope))
}

/// Whether `grant` is still authority that the operator can revoke. A run grant is, unless its run
/// is known to have ended: a failed question about the run must not hide it. Authorization still
/// requires a positive live answer in the consent coordinator.
fn visible(grant: &Grant, now: i64) -> bool {
    match grant.kind {
        GrantKind::Always => grant.project.is_some(),
        GrantKind::Hours24 => grant.expires_at_ms.is_some_and(|expiry| now < expiry),
        GrantKind::Run => true,
    }
}

pub(crate) fn operator_admitted(principal: Option<&BindPrincipal>) -> bool {
    matches!(principal, Some(BindPrincipal::Direct))
        || matches!(principal, Some(BindPrincipal::Reserved { module_id }) if module_id == "cingulate")
}

fn row(grant: &Grant) -> Value {
    let duration = match grant.kind {
        GrantKind::Run => "for this program run".to_owned(),
        GrantKind::Hours24 => "for 24 hours".to_owned(),
        GrantKind::Always => format!("always in {}", grant.project.as_deref().unwrap_or("")),
    };
    let mut row = json!({
        "id":grant.id, "agent_id":grant.holder,
        "holder":{"kind":"agent","agent_id":grant.holder},
        "module":"broca", "subject_label":"Private content",
        "scope":"provider",
        "scope_label":format!("Send private content to {} {duration}", grant.provider),
        "granted_at_ms":grant.created_at_ms, "card_ref":grant.source_card_id,
    });
    if let Some(expiry) = grant.expires_at_ms {
        row["expires_at_ms"] = json!(expiry);
    }
    // Without a time of its own the page would say that the permission lasts until it is revoked,
    // but it ends with the program run it was given for.
    if grant.kind == GrantKind::Run {
        row["ends_with_holder"] = json!(true);
    }
    row
}

fn reply(value: Value) -> Answer {
    Ok(RawValue::from_string(value.to_string()).expect("permissions reply encodes"))
}

fn error(code: &str, message: impl Into<String>) -> Vec<u8> {
    crate::system_one::refusal_body(&super::admission::refusal(code, message))
}

fn store_error(error: broca_store::grants::GrantsError) -> Vec<u8> {
    crate::system_one::refusal_body(&crate::system_one::internal_refusal(&format!(
        "permissions store failed: {error}"
    )))
}
