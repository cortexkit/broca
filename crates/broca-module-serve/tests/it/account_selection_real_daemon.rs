//! Account selection through the real `ck-subc` daemon: the real `ck-broca` binary, supervised by
//! the daemon, asks a stand-in routing module under either routing id which provider account each
//! new subscription run uses, and reports each run's admission, attempts and end to it. The
//! credentials vault (`claustrum`) is a stand-in too, registered from inside this process like
//! the routing module, and the Anthropic upstream is a local HTTP server.
//!
//! Each case runs on its own session of one rig, in order, because a rig costs a daemon and a
//! broca boot.

/// One record of a session's log, with its sequence number and the session it belongs to.
#[derive(Debug, Clone)]
struct FramedRecord {
    seq: u64,
    record: Record,
    session: broca_protocol::BindIdentity,
}

/// The auth selection a run's start froze.
fn auth_of(
    start: &broca_session_store::record::RunStart,
) -> Option<broca_records::record::AuthSelection> {
    serde_json::from_value(serde_json::to_value(&start.auth_selection).unwrap()).unwrap()
}

use super::send_reply::{self, SEND_REPLY_DEADLINE};
use super::session_client;
use crate::delivery_rig as usage_compat;
use broca_session_store::record::Record;

#[path = "../common/account_continue.rs"]
mod account_continue;
use account_continue::{Continuations, ContinuePlan};
use cortexkit_role_routing::account_release::AccountReleaseAnswer;
use cortexkit_role_routing::capabilities::ACCOUNT_RELEASE;
use cortexkit_role_routing::ops::ROUTE_ACCOUNT_RELEASE;
#[path = "account_selection_scopes.rs"]
mod account_selection_scopes;
#[path = "../common/broca_catalog_readiness.rs"]
mod broca_catalog_readiness;
#[path = "account_selection_vault_listing.rs"]
mod vault_listing;
use account_selection_scopes::RoutingScopeCapture;

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use broca_module_serve::client::{SendOutcome, SendSpec};
use broca_module_serve::SessionClient;
use broca_subc::SubcConnection;
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const MODEL: &str = "claude-opus-4-8";
#[cfg(feature = "test-clock")]
mod harness_switch;
#[cfg(feature = "test-clock")]
mod head_fallback;
mod openai_platform_media;
const ROUTING: &str = "routing-stand-in";
const VAULT: &str = "claustrum";

fn sibling_bin(name: &str, env_key: &str) -> PathBuf {
    broca_test_support::subc_bin(name, env_key)
}

// ---- the stand-in routing module --------------------------------------------------------------

#[derive(Clone)]
enum RoutingMode {
    /// Choose this account when broca offered it, else the first offered one, as routing
    /// chooses only among the offer. Refuse `no_route` when nothing is offered.
    Choose {
        account_id: &'static str,
        credential_id: &'static str,
    },
    /// Answer this account even when broca didn't offer it, as a faulty routing module might.
    ChooseUnoffered {
        account_id: &'static str,
        credential_id: &'static str,
    },
    Refuse {
        code: &'static str,
        retry_after_s: Option<u64>,
    },
    ConcurrencyFull {
        reset_at_ms: u64,
    },
    Hold {
        detail: Value,
    },
    AuthRequired,
    /// Reply with bytes broca cannot decode as an account decision.
    MalformedReply,
    /// Never answer `route.account_for`, as a stuck routing module would.
    Hang,
}

fn concurrency_full_detail(reset_at_ms: u64) -> Value {
    json!({"reason": "concurrency_full", "reset_at_ms": reset_at_ms})
}

const CONCURRENCY_FULL_MESSAGE: &str = "all eligible accounts are at their concurrency limit";

struct Routing {
    continuations: Continuations,
    mode: Mutex<RoutingMode>,
    /// Every request, as `{method, params}`.
    requests: Mutex<Vec<Value>>,
    /// Each admission routing chose an account for: its identity and the reply it got.
    admissions: Mutex<std::collections::HashMap<String, (Value, Vec<u8>)>>,
    scope_capture: RoutingScopeCapture,
}

/// What makes two `route.account_for` requests the same admission to routing for a request with
/// `caller`: `provider`, `model`, `affinity_model`, `conversation_key`, `mode`, `expected_pin`,
/// `requested_account`, `preferred_existing_account`, `pool`, `parent_conversation_key`,
/// `service_tier`, `warm_credential`, `fork_of` and `head_turn`. Candidates, the vault digest,
/// `caller` itself and the size and wait estimates are left out, so a retry of the same send after
/// a vault re-list is still the same admission.
fn admission_identity(params: &Value) -> Value {
    let members = [
        "provider",
        "model",
        "affinity_model",
        "conversation_key",
        "mode",
        "expected_pin",
        "requested_account",
        "preferred_existing_account",
        "pool",
        "parent_conversation_key",
        "service_tier",
        "warm_credential",
        "fork_of",
        "head_turn",
    ];
    members
        .into_iter()
        .map(|member| {
            (
                member.to_owned(),
                params.get(member).unwrap_or(&Value::Null).clone(),
            )
        })
        .collect::<serde_json::Map<String, Value>>()
        .into()
}

impl Routing {
    fn set(&self, mode: RoutingMode) {
        *self.mode.lock().unwrap() = mode;
    }

    /// Every request naming `admission_id`, as `(method, kind, params)`.
    fn for_admission(&self, admission_id: &str) -> Vec<(String, String, Value)> {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .filter(|request| request["params"]["admission_id"] == admission_id)
            .map(|request| {
                (
                    request["method"].as_str().unwrap_or_default().to_string(),
                    request["params"]["kind"]
                        .as_str()
                        .unwrap_or_default()
                        .to_string(),
                    request["params"].clone(),
                )
            })
            .collect()
    }

    fn account_for_count(&self, admission_id: &str) -> usize {
        self.for_admission(admission_id)
            .iter()
            .filter(|(method, ..)| method == "route.account_for")
            .count()
    }
}

fn disabled() -> subc_client_rs::HandlerOutcome {
    subc_client_rs::HandlerOutcome::ErrorWithDetail {
        code: "account_selection_disabled".into(),
        message: "account selection is disabled in routing policy".into(),
        detail: json!({ "code": "account_selection_disabled" }),
    }
}

/// The routing stand-in as the module SDK serves it.
struct RoutingModule(Arc<Routing>);

impl std::ops::Deref for RoutingModule {
    type Target = Routing;
    fn deref(&self) -> &Routing {
        &self.0
    }
}

#[async_trait]
impl subc_client_rs::ModuleHandler for RoutingModule {
    async fn on_bind(
        &self,
        bind: &subc_client_rs::RouteBindRequest,
    ) -> subc_client_rs::BindDecision {
        self.scope_capture.bind(bind);
        subc_client_rs::BindDecision::accept()
    }

    async fn handle(
        &self,
        ctx: subc_client_rs::RequestCtx,
        body: Vec<u8>,
    ) -> subc_client_rs::HandlerOutcome {
        let request: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
        self.scope_capture.request(ctx.route_handle(), &request);
        self.requests.lock().unwrap().push(request.clone());
        if request["method"] == "role.describe" {
            let mut description = self
                .continuations
                .describe()
                .with_capability(ACCOUNT_RELEASE);
            // A description that names a group without its operation is refused as a whole.
            description.ops.push(ROUTE_ACCOUNT_RELEASE.into());
            return subc_client_rs::HandlerOutcome::Response(
                serde_json::to_vec(&json!({"result": description})).unwrap(),
            );
        }
        if request["method"] == ROUTE_ACCOUNT_RELEASE {
            let admission = request["params"]["admission_id"].as_str().unwrap();
            let answer = AccountReleaseAnswer::new(admission).with_released();
            return subc_client_rs::HandlerOutcome::Response(
                serde_json::to_vec(&json!({"result": answer})).unwrap(),
            );
        }
        if request["method"] == "route.report" || request["method"] == "route.account_observe" {
            self.continuations.record_report(body.clone());
        }
        if request["method"] == "route.report" {
            return subc_client_rs::HandlerOutcome::Response(br#"{"result":{}}"#.to_vec());
        }
        if request["method"] == "route.account_observe" && self.continuations.started() {
            // Re-announcing a started admission for the offered account is a no-op, not a
            // conflict. Keep it in the capture so tests can verify its ordering.
            return subc_client_rs::HandlerOutcome::Response(br#"{"result":{}}"#.to_vec());
        }
        if request["method"] == "route.account_for" && request["params"]["mode"] == "continue" {
            return self.continuations.handle(body).await;
        }
        if request["method"] != "route.account_for" {
            // Serving is off: reports are refused, as routing refuses them today.
            return disabled();
        }
        let admission = request["params"]["admission_id"].clone();
        // Read the mode before matching, so no lock is held while a hung request waits.
        let mode = self.mode.lock().unwrap().clone();
        match mode {
            RoutingMode::MalformedReply => {
                subc_client_rs::HandlerOutcome::Response(b"not JSON".to_vec())
            }
            RoutingMode::Hang => std::future::pending::<subc_client_rs::HandlerOutcome>().await,
            RoutingMode::Choose {
                account_id,
                credential_id,
            }
            | RoutingMode::ChooseUnoffered {
                account_id,
                credential_id,
            } => {
                let unoffered = matches!(mode, RoutingMode::ChooseUnoffered { .. });
                // A repeated admission id replays its committed decision when the identity
                // matches and is a conflict when it does not, as routing does.
                let identity = admission_identity(&request["params"]);
                let key = admission.as_str().unwrap_or_default().to_string();
                if let Some((stored, reply)) = self.admissions.lock().unwrap().get(&key) {
                    return if *stored == identity {
                        subc_client_rs::HandlerOutcome::Response(
                            self.continuations.admit_replay(&key, reply),
                        )
                    } else {
                        subc_client_rs::HandlerOutcome::ErrorWithDetail {
                            code: "admission_conflict".into(),
                            message: "decided with different parameters".into(),
                            detail: json!({ "code": "admission_conflict", "retry_after_s": null,
                                "decision_id": "acd-e2e", "exclusions": [] }),
                        }
                    };
                }
                // Like routing, choose only among the offered accounts: the configured account
                // when broca offered it, else the first offered one. Every run asks, so a run
                // with one account offers just that one.
                let offered = request["params"]["candidates"]["accounts"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default();
                let configured = unoffered
                    || offered.iter().any(|candidate| {
                        candidate["account_id"] == account_id
                            && candidate["credential_id"] == credential_id
                    });
                if offered.is_empty() && !unoffered {
                    return subc_client_rs::HandlerOutcome::ErrorWithDetail {
                        code: "no_route".into(),
                        message: "no account was offered".into(),
                        detail: json!({ "code": "no_route", "retry_after_s": null,
                            "decision_id": "acd-none", "exclusions": [] }),
                    };
                }
                let (account_id, credential_id, provider) = match offered.first() {
                    Some(first) if !configured => (
                        first["account_id"].as_str().unwrap_or_default().to_owned(),
                        first["credential_id"]
                            .as_str()
                            .unwrap_or_default()
                            .to_owned(),
                        request["params"]["provider"]
                            .as_str()
                            .unwrap_or("anthropic")
                            .to_owned(),
                    ),
                    _ => (
                        account_id.to_owned(),
                        credential_id.to_owned(),
                        "anthropic".to_owned(),
                    ),
                };
                let method = credential_id
                    .split(':')
                    .next()
                    .unwrap_or("oauth")
                    .to_owned();
                let reply = json!({ "result": {
                    "admission": { "id": admission, "state": "reserved" },
                    "account": {
                        "provider": provider,
                        "account_id": account_id,
                        "credential_id": credential_id,
                        "refresh_adapter": provider,
                        "method": method,
                    },
                    "pin": { "id": "pin-e2e", "generation": 1, "mode": "run_frozen" },
                    "reason": { "code": "cold_best", "decision_id": "acd-e2e", "policy_version": 2 },
                }});
                let reply = serde_json::to_vec(&reply).unwrap();
                self.admissions
                    .lock()
                    .unwrap()
                    .insert(key, (identity, reply.clone()));
                subc_client_rs::HandlerOutcome::Response(reply)
            }
            RoutingMode::Refuse {
                code,
                retry_after_s,
            } => subc_client_rs::HandlerOutcome::ErrorWithDetail {
                code: code.into(),
                message: format!("no account admitted: {code}"),
                detail: json!({
                    "code": code,
                    "retry_after_s": retry_after_s,
                    "decision_id": "acd-refused",
                    "exclusions": [],
                }),
            },
            RoutingMode::ConcurrencyFull { reset_at_ms } => {
                subc_client_rs::HandlerOutcome::ErrorWithDetail {
                    code: "no_route".into(),
                    message: CONCURRENCY_FULL_MESSAGE.into(),
                    detail: concurrency_full_detail(reset_at_ms),
                }
            }
            RoutingMode::Hold { detail } => subc_client_rs::HandlerOutcome::ErrorWithDetail {
                code: "account_hold".into(),
                message: "account route is held".into(),
                detail,
            },
            RoutingMode::AuthRequired => subc_client_rs::HandlerOutcome::ErrorWithDetail {
                code: "auth_required".into(),
                message: "every candidate needs re-login".into(),
                detail: json!({ "code": "auth_required", "decision_id": "acd-login", "exclusions": [] }),
            },
        }
    }
}

// ---- the stand-in credentials vault -----------------------------------------------------------

struct Vault {
    continuation_accounts: bool,
    requests: Mutex<Vec<(String, Value)>>,
    held_listing: Option<vault_listing::HeldListing>,
    /// Credential ids whose scoped reads answer `not_found`.
    not_found: Mutex<HashSet<String>>,
    /// Credential ids whose scoped reads answer `needs_reauth`.
    needs_reauth: Mutex<HashSet<String>>,
    /// Optional account identities returned by scoped reads, enabled only by each owning rig.
    account_ids: Mutex<std::collections::HashMap<String, String>>,
    /// Once set, the listing has dropped `oauth:anthropic:work` and carries a new digest.
    relisted: std::sync::atomic::AtomicBool,
    /// Once set, the first `not_found` read sets `relisted`, so every listing before that read
    /// (broca's own timed refreshes included) still carries the old view.
    relist_on_not_found: std::sync::atomic::AtomicBool,
    /// Optional rows configured before broca can cache the vault's first listing.
    anthropic_apikey_listed: bool,
    openai_apikey_provider_id: Option<&'static str>,
    openrouter_listed: bool,
    deployment_key_listed: bool,
    /// The value of the session store's deployment-key record (`opaque:broca-deployment:<id>`).
    /// `None` answers `not_found`, as a vault without the record or its grant does.
    deployment_key: Mutex<Option<Vec<u8>>>,
    /// Once set, the Antigravity sign-in is served without its Google Cloud project.
    antigravity_without_project: std::sync::atomic::AtomicBool,
    /// What modules keep in the vault, by name: its version, its value in base64, and whether it
    /// is protected. One rig has at most one module that keeps something.
    module_secrets: Mutex<std::collections::BTreeMap<String, (u64, Value, bool)>>,
}

/// The prefix of the session store's deployment-key records, which the daemon reads at boot.
const DEPLOYMENT_KEY_RECORD: &str = "opaque:broca-deployment:";

impl Vault {
    /// The credential ids of the scoped reads runs made, in order. The daemon's reads of the new
    /// storage's deployment key are not a run's credential read, so they are left out.
    fn scoped_reads(&self) -> Vec<String> {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(method, _)| method == "credential.get_scoped")
            .map(|(_, params)| {
                params["credential_id"]
                    .as_str()
                    .unwrap_or_default()
                    .to_string()
            })
            .filter(|id| !id.starts_with(DEPLOYMENT_KEY_RECORD))
            .collect()
    }

    /// How many times the daemon read a deployment-key record.
    fn deployment_key_reads(&self) -> usize {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(method, params)| {
                method == "credential.get_scoped"
                    && params["credential_id"]
                        .as_str()
                        .is_some_and(|id| id.starts_with(DEPLOYMENT_KEY_RECORD))
            })
            .count()
    }

    /// The answer to one of the operations on what a module keeps for itself.
    fn module_secret(&self, operation: &str, params: &Value) -> Value {
        let refused = |code: &str| json!({ "error": { "class": "permanent", "code": code } });
        let name = params["name"].as_str().unwrap_or_default();
        let mut kept = self.module_secrets.lock().unwrap();
        let version = kept.get(name).map_or(0, |(version, ..)| *version);
        let expected = params["expected_version"].as_u64();
        if expected.is_some_and(|expected| expected != version) {
            return refused("module_secret_version_conflict");
        }
        match operation {
            "put" => {
                let protected = params["protected"].as_bool().unwrap_or(false);
                let row = (version + 1, params["value"].clone(), protected);
                kept.insert(name.to_owned(), row);
                json!({ "name": name, "version": version + 1, "created": version == 0 })
            }
            "get" => match kept.get(name) {
                Some((version, value, protected)) => json!({
                    "name": name, "version": version, "value": value, "protected": protected,
                }),
                None => refused("not_found"),
            },
            "delete" => match kept.remove(name) {
                Some(_) => json!({ "deleted": true }),
                None => refused("not_found"),
            },
            "list" => {
                let items = kept.iter().map(|(name, (version, _, protected))| {
                    json!({ "name": name, "version": version, "protected": protected,
                        "state": "active", "updated_at_ms": 1 })
                });
                json!({ "items": items.collect::<Vec<_>>() })
            }
            _ => refused("unknown_method"),
        }
    }

    fn list_calls(&self) -> usize {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(method, _)| method == "credential.list_scoped")
            .count()
    }
}

fn listed(id: &str, account_id: &str) -> Value {
    json!({
        "id": id,
        "categories": ["anthropic-native"],
        "type": "oauth",
        "serves": ["anthropic"],
        "provider_ids": ["anthropic"],
        "auth_method": "oauth",
        "refresh_adapter": "anthropic",
        "state": "active",
        "record_version": 1,
        "operations": ["read"],
        "account_id": account_id,
    })
}

/// The vault stand-in as the module SDK serves it.
struct VaultModule(Arc<Vault>);

impl std::ops::Deref for VaultModule {
    type Target = Vault;
    fn deref(&self) -> &Vault {
        &self.0
    }
}

#[async_trait]
impl subc_client_rs::ModuleHandler for VaultModule {
    async fn handle(
        &self,
        _ctx: subc_client_rs::RequestCtx,
        body: Vec<u8>,
    ) -> subc_client_rs::HandlerOutcome {
        let request: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
        let method = request["method"].as_str().unwrap_or_default().to_string();
        let params = request["params"].clone();
        self.requests
            .lock()
            .unwrap()
            .push((method.clone(), params.clone()));
        let result = match method.as_str() {
            "credential.list_scoped" => {
                if let Some(hold) = &self.held_listing {
                    hold.hold_reply().await;
                }
                let mut rows = vec![
                    listed("oauth:anthropic", "acct-a"),
                    listed("oauth:anthropic:acct-b", "acct-b"),
                    listed("oauth:anthropic:spare", "acct-s"),
                    // A record name that says nothing about its provider or method: the vault
                    // metadata alone makes it an anthropic subscription login.
                    listed("work-claude", "acct-o"),
                    json!({
                        "id": "oauth:meta",
                        "categories": ["llm-provider"],
                        "type": "oauth",
                        "serves": ["meta"],
                        "provider_ids": ["meta"],
                        "auth_method": "oauth",
                        "state": "active",
                        "record_version": 1,
                        "operations": ["read"],
                        "account_id": "acct-m",
                    }),
                    json!({
                        "id": "apikey:xai",
                        "categories": ["llm-provider"],
                        "type": "apikey",
                        "serves": ["xai"],
                        "provider_ids": ["xai"],
                        "auth_method": "apikey",
                        "state": "active",
                        "record_version": 1,
                        "operations": ["read"],
                        "account_id": "acct-x",
                    }),
                    json!({
                        "id": "antigravity:google",
                        "categories": ["llm-provider"],
                        "type": "oauth",
                        "serves": ["google"],
                        "provider_ids": ["google"],
                        "auth_method": "antigravity",
                        "state": "active",
                        "record_version": 1,
                        "operations": ["read"],
                        "account_id": "acct-g",
                    }),
                ];
                if self.continuation_accounts {
                    rows.extend([
                        listed("oauth:anthropic:acct1", "acct1"),
                        listed("oauth:anthropic:acct2", "acct2"),
                    ]);
                }
                if let Some(provider_id) = self.openai_apikey_provider_id {
                    rows.push(json!({
                        "id": "apikey:openai",
                        "categories": ["llm-provider"],
                        "type": "apikey",
                        "serves": ["openai"],
                        "provider_ids": [provider_id],
                        "auth_method": "apikey",
                        "state": "active",
                        "record_version": 1,
                        "operations": ["read"],
                    }));
                }
                if self.anthropic_apikey_listed {
                    rows.push(json!({
                        "id": "apikey:anthropic:work",
                        "categories": ["llm-provider"],
                        "type": "apikey",
                        "serves": ["anthropic"],
                        "provider_ids": ["anthropic"],
                        "auth_method": "apikey",
                        "state": "active",
                        "record_version": 1,
                        "operations": ["read"],
                    }));
                }
                let relisted = self.relisted.load(std::sync::atomic::Ordering::SeqCst);
                if self.openrouter_listed {
                    rows.push(json!({
                        "id": "apikey:openrouter",
                        "categories": ["llm-provider"],
                        "type": "apikey",
                        "serves": ["openrouter"],
                        "provider_ids": ["openrouter"],
                        "auth_method": "apikey",
                        "state": "active",
                        "record_version": 1,
                        "operations": ["read"],
                    }));
                }
                if !relisted {
                    rows.push(listed("oauth:anthropic:work", "acct-w"));
                }
                if self.deployment_key_listed {
                    rows.push(json!({
                        "id": format!("{DEPLOYMENT_KEY_RECORD}1"),
                        "categories": [],
                        "type": "opaque",
                        "serves": [],
                        "state": "active",
                        "record_version": 1,
                        "operations": ["read"],
                    }));
                }
                json!({
                    "credentials": rows,
                    "grants": 1,
                    "grant_tuples": [],
                    "view": if relisted { "vault-view-relisted" } else { "vault-view-e2e" },
                })
            }
            "credential.get_scoped" => {
                let id = params["credential_id"].as_str().unwrap_or_default();
                if id.starts_with(DEPLOYMENT_KEY_RECORD) {
                    match self.deployment_key.lock().unwrap().clone() {
                        Some(value) => json!({
                            "payload": value,
                            "expires_at_ms": null,
                            "record_version": 1,
                            "credential_id": id,
                        }),
                        None => json!({ "error": { "class": "permanent", "code": "not_found" } }),
                    }
                } else if self.not_found.lock().unwrap().contains(id) {
                    if self
                        .relist_on_not_found
                        .load(std::sync::atomic::Ordering::SeqCst)
                    {
                        self.relisted
                            .store(true, std::sync::atomic::Ordering::SeqCst);
                    }
                    json!({ "error": { "class": "permanent", "code": "not_found" } })
                } else if self.needs_reauth.lock().unwrap().contains(id) {
                    json!({ "error": { "class": "auth", "code": "needs_reauth" } })
                } else {
                    let mut reply = json!({
                        "payload": format!("token-{id}").into_bytes(),
                        "expires_at_ms": null,
                        "record_version": 1,
                        "credential_id": id,
                        "hosts": ["127.0.0.1", "localhost"],
                    });
                    if let Some(account_id) = self.account_ids.lock().unwrap().get(id) {
                        reply["account_id"] = json!(account_id);
                    }
                    if id == "antigravity:google"
                        && !self
                            .antigravity_without_project
                            .load(std::sync::atomic::Ordering::SeqCst)
                    {
                        reply["project_id"] = json!("fixture-project");
                    }
                    reply
                }
            }
            _ => match method.strip_prefix("module_secret.") {
                Some(operation) => self.module_secret(operation, &params),
                None => json!({}),
            },
        };
        subc_client_rs::HandlerOutcome::Response(
            serde_json::to_vec(&json!({ "result": result })).unwrap(),
        )
    }

    async fn on_bind(
        &self,
        _req: &subc_client_rs::RouteBindRequest,
    ) -> subc_client_rs::BindDecision {
        subc_client_rs::BindDecision::accept()
    }
}

fn management_manifest(id: &str, ops: &[&str]) -> subc_protocol::manifest::ModuleManifest {
    use subc_protocol::manifest::{
        Concurrency, ManagementOperation, ManagementOperationKind, ProviderRole,
    };
    subc_protocol::manifest::ModuleManifest::builder(id, env!("CARGO_PKG_VERSION"))
        .provides(vec![ProviderRole::ManagementSurface {
            operations: ops
                .iter()
                .map(|name| ManagementOperation {
                    name: name.to_string(),
                    kind: ManagementOperationKind::Mutate,
                    description: None,
                })
                .collect(),
            config_schema: json!({}),
            observability: Vec::new(),
            identity_scope: Vec::new(),
            concurrency: Concurrency::ModuleManaged,
        }])
        .build()
}

// ---- the Anthropic upstream -------------------------------------------------------------------

/// The rate-limit headers every response carries: a known one, an unknown one with an odd
/// value, and a header outside the family that must not be reported.
const UPSTREAM_HEADERS: &[(&str, &str)] = &[
    ("anthropic-ratelimit-unified-5h-utilization", "0.4200"),
    ("anthropic-ratelimit-unified-some-future-window", "x;q=1, 2"),
    ("anthropic-ratelimit-requests-remaining", "5"),
];

/// Anthropic's out-of-credit refusal for an API key. ASSUMED, NOT CAPTURED: built from Anthropic's
/// public error shape because no real refusal has been recorded yet. Replace it, and regenerate
/// `run_status.billing_exhausted_anthropic_apikey.json`, from the first real refusal.
/// OpenAI's refusal of a structured-output schema. RECONSTRUCTED, NOT CAPTURED: production
/// recorded the HTTP 400 with `error.type` `invalid_request_error`, `error.code`
/// `invalid_json_schema` and `error.param` `text.format.schema`; the message text is written for
/// the test in OpenAI's usual wording. Replace it, and regenerate
/// `run_status.request_invalid_openai.json`, from a captured body.
const OPENAI_INVALID_SCHEMA_BODY: &str = r#"{"error":{"message":"Invalid schema for response_format 'result': In context=(), 'required' is required to be supplied and to be an array including every key in properties. Missing 'reason'.","type":"invalid_request_error","param":"text.format.schema","code":"invalid_json_schema"}}"#;

const ANTHROPIC_CREDIT_BALANCE_BODY: &str = r#"{"type":"error","error":{"type":"invalid_request_error","message":"Your credit balance is too low to access the Anthropic API. Please go to Plans & Billing to upgrade or purchase credits."}}"#;

/// OpenRouter's 402 for a request its credit cannot pay for. RECONSTRUCTED from a production
/// refusal: the message is verbatim, but the production `metadata` held more fields than the one
/// kept here, and those were not recorded.
const OPENROUTER_CREDIT_402_BODY: &str = r#"{"error":{"message":"This request requires more credits, or fewer max_tokens. You requested up to 64000 tokens, but can only afford 41250. To increase, visit https://openrouter.ai/settings/credits and add more credits","code":402,"metadata":{"limit_source":"openrouter_credits"}}}"#;

/// Captured from Meta's Muse Responses endpoint: the reset is an absolute epoch timestamp.
const META_SUBSCRIPTION_QUOTA_429_BODY: &str = r#"{"error":{"code":"rate_limit_exceeded","message":"Subscription quota exhausted. Your usage window resets at 2026-10-26T00:00:00Z.","param":null,"resets_at":1792972800,"type":"rate_limit_error"}}"#;

fn reported_headers() -> Value {
    json!({
        "anthropic-ratelimit-unified-5h-utilization": "0.4200",
        "anthropic-ratelimit-unified-some-future-window": "x;q=1, 2",
    })
}

fn anthropic_sse(text: &str) -> Vec<u8> {
    let events = [
        ("message_start", r#"{"type":"message_start","message":{"id":"msg_1","type":"message","role":"assistant","content":[],"model":"m","usage":{"input_tokens":3,"output_tokens":0}}}"#.to_string()),
        ("content_block_start", r#"{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}"#.to_string()),
        ("content_block_delta", json!({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": text}}).to_string()),
        ("content_block_stop", r#"{"type":"content_block_stop","index":0}"#.to_string()),
        ("message_delta", r#"{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":2}}"#.to_string()),
        ("message_stop", r#"{"type":"message_stop"}"#.to_string()),
    ];
    let mut body = String::new();
    for (event, data) in events {
        body.push_str(&format!("event: {event}\ndata: {data}\n\n"));
    }
    body.into_bytes()
}

fn output_ceiling_sse() -> Vec<u8> {
    let events = [
        json!({"type":"message_start","message":{"id":"msg_cut","usage":{"input_tokens":3,"output_tokens":0}}}),
        json!({"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"tool_1","name":"write_file","input":{}}}),
        json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"content\":\"PRIVATE-TOOL-CONTENT"}}),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"message_delta","delta":{"stop_reason":"max_tokens"},"usage":{"output_tokens":8192}}),
        json!({"type":"message_stop"}),
    ];
    events
        .iter()
        .map(|event| format!("data: {event}\n\n"))
        .collect::<String>()
        .into_bytes()
}

#[derive(Default)]
struct Upstream {
    #[cfg(feature = "test-clock")]
    head_fallback: Mutex<Option<head_fallback::ProviderFixture>>,
    /// The model of a chat that moves between two runners. Both send it their requests.
    #[cfg(feature = "test-clock")]
    chat_model: Mutex<Option<harness_switch::ChatModel>>,
    responses: Mutex<Option<openai_platform_media::ResponsesFixture>>,
    /// Refuse this credential with a weekly quota wall; other credentials still complete.
    quota_wall_credential: Mutex<Option<String>>,
    /// Whether each request's authorization carried the token of each credential, by id.
    /// Booleans only: a token is never kept or printed.
    authorized_as: Mutex<Vec<String>>,
    /// While set, requests are held unanswered.
    hold: std::sync::atomic::AtomicBool,
    held: std::sync::atomic::AtomicUsize,
    reject_auth: std::sync::atomic::AtomicBool,
    large_reply: std::sync::atomic::AtomicBool,
    output_ceiling: std::sync::atomic::AtomicBool,
    context_overflow: std::sync::atomic::AtomicBool,
    billing_exhausted_xai: std::sync::atomic::AtomicBool,
    account_limit_exhausted_code_assist: std::sync::atomic::AtomicBool,
    account_limit_exhausted_meta: std::sync::atomic::AtomicBool,
    /// Answer Anthropic's out-of-credit 400 (its public shape; no real refusal is captured).
    credit_exhausted_anthropic: std::sync::atomic::AtomicBool,
    /// Answer OpenAI's request-validation 400 for a rejected structured-output schema.
    request_invalid_openai: std::sync::atomic::AtomicBool,
    grammar_limit_anthropic: std::sync::atomic::AtomicBool,
    schema_requests: Mutex<Vec<Value>>,
    /// Answer OpenRouter's 402 for an unaffordable request ([`OPENROUTER_CREDIT_402_BODY`]).
    credit_insufficient_openrouter: std::sync::atomic::AtomicBool,
    /// Answer an ordinary Anthropic rate-limit 429 with `retry-after: 0`, so the transport spends
    /// its whole in-step attempt budget without waiting.
    rate_limited_anthropic: std::sync::atomic::AtomicBool,
}

const CREDENTIALS: &[&str] = &[
    "oauth:anthropic:acct1",
    "oauth:anthropic:acct2",
    "oauth:anthropic",
    "oauth:anthropic:acct-b",
    "oauth:meta",
    "oauth:anthropic:work",
    "oauth:anthropic:spare",
    "work-claude",
    "apikey:xai",
    "antigravity:google",
    "apikey:anthropic:work",
    "apikey:openai",
    "apikey:openrouter",
];

async fn serve_upstream(upstream: Arc<Upstream>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            let upstream = Arc::clone(&upstream);
            tokio::spawn(async move {
                let mut request = Vec::new();
                let mut chunk = [0u8; 8192];
                let header_end = loop {
                    let Ok(read) = socket.read(&mut chunk).await else {
                        return;
                    };
                    if read == 0 {
                        return;
                    }
                    request.extend_from_slice(&chunk[..read]);
                    if let Some(end) = request.windows(4).position(|w| w == b"\r\n\r\n") {
                        break end + 4;
                    }
                };
                let head = String::from_utf8_lossy(&request[..header_end]).to_string();
                let length = head
                    .to_ascii_lowercase()
                    .lines()
                    .find_map(|line| {
                        line.strip_prefix("content-length:")
                            .map(str::trim)
                            .map(str::to_string)
                    })
                    .and_then(|value| value.parse::<usize>().ok())
                    .unwrap_or(0);
                while request.len() < header_end + length {
                    let Ok(read) = socket.read(&mut chunk).await else {
                        return;
                    };
                    if read == 0 {
                        return;
                    }
                    request.extend_from_slice(&chunk[..read]);
                }
                let header = |wanted: &str| {
                    head.lines().find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case(wanted)
                            .then(|| value.trim().to_string())
                    })
                };
                let authorization = header("authorization");
                // Anthropic API keys travel in `x-api-key`, not as a bearer token.
                let api_key = header("x-api-key");
                let as_credential = CREDENTIALS
                    .iter()
                    .find(|id| {
                        authorization.as_deref() == Some(format!("Bearer token-{id}").as_str())
                            || api_key.as_deref() == Some(format!("token-{id}").as_str())
                    })
                    .map(|id| id.to_string())
                    .unwrap_or_else(|| "unknown".into());
                let quota_wall = upstream.quota_wall_credential.lock().unwrap().as_deref()
                    == Some(as_credential.as_str());
                upstream.authorized_as.lock().unwrap().push(as_credential);
                if quota_wall {
                    let body = br#"{"type":"error","error":{"type":"rate_limit_error","message":"This request would exceed your account's rate limit. Please try again later."}}"#;
                    let reply = format!("HTTP/1.1 429 Too Many Requests\r\ncontent-type: application/json\r\nanthropic-ratelimit-unified-status: rejected\r\nanthropic-ratelimit-unified-representative-claim: seven_day\r\nanthropic-ratelimit-unified-reset: 4102444800\r\nretry-after: 604800\r\ncontent-length: {}\r\nconnection: close\r\n\r\n", body.len());
                    socket.write_all(reply.as_bytes()).await.unwrap();
                    socket.write_all(body).await.unwrap();
                    socket.shutdown().await.unwrap();
                    return;
                }
                if upstream
                    .grammar_limit_anthropic
                    .load(std::sync::atomic::Ordering::SeqCst)
                {
                    let body: Value =
                        serde_json::from_slice(&request[header_end..header_end + length]).unwrap();
                    let strict = body.pointer("/output_config/format").is_some()
                        || body["tools"]
                            .as_array()
                            .is_some_and(|tools| tools.iter().any(|tool| tool["strict"] == true));
                    upstream.schema_requests.lock().unwrap().push(body);
                    let (status, content_type, body) = if strict {
                        ("400 Bad Request", "application/json", br#"{"type":"error","error":{"type":"invalid_request_error","message":"The compiled grammar is too large, which would cause performance issues."}}"#.to_vec())
                    } else {
                        (
                            "200 OK",
                            "text/event-stream",
                            anthropic_sse(r#"{"answer":"ok"}"#),
                        )
                    };
                    let reply = format!("HTTP/1.1 {status}\r\ncontent-type: {content_type}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n", body.len());
                    socket.write_all(reply.as_bytes()).await.unwrap();
                    socket.write_all(&body).await.unwrap();
                    socket.shutdown().await.unwrap();
                    return;
                }
                if upstream.hold.load(std::sync::atomic::Ordering::SeqCst) {
                    upstream
                        .held
                        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    let mut byte = [0u8; 1];
                    while matches!(socket.read(&mut byte).await, Ok(n) if n > 0) {}
                    return;
                }
                if upstream
                    .reject_auth
                    .load(std::sync::atomic::Ordering::SeqCst)
                {
                    let body = br#"{"type":"error","error":{"type":"authentication_error","message":"credential rejected"}}"#;
                    let reply = format!("HTTP/1.1 401 Unauthorized\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n", body.len());
                    socket.write_all(reply.as_bytes()).await.unwrap();
                    socket.write_all(body).await.unwrap();
                    socket.shutdown().await.unwrap();
                    return;
                }
                if upstream
                    .billing_exhausted_xai
                    .load(std::sync::atomic::Ordering::SeqCst)
                {
                    let body = br#"{"code":"personal-team-blocked:spending-limit","error":"You have run out of credits or need a Grok subscription..."}"#;
                    let reply = format!("HTTP/1.1 403 Forbidden\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n", body.len());
                    socket.write_all(reply.as_bytes()).await.unwrap();
                    socket.write_all(body).await.unwrap();
                    socket.shutdown().await.unwrap();
                    return;
                }
                if upstream
                    .account_limit_exhausted_code_assist
                    .load(std::sync::atomic::Ordering::SeqCst)
                {
                    let body = br#"{"error":{"code":429,"message":"Individual quota reached. Please upgrade your subscription to increase your limits. Resets in 47h12m30s.","status":"RESOURCE_EXHAUSTED","details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"QUOTA_EXHAUSTED","domain":"cloudcode-pa.googleapis.com","metadata":{"uiMessage":"true","model":"gemini-3.8-flash-high","quotaResetDelay":"47h12m30.500000000s"}}]}}"#;
                    let reply = format!("HTTP/1.1 429 Too Many Requests\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n", body.len());
                    socket.write_all(reply.as_bytes()).await.unwrap();
                    socket.write_all(body).await.unwrap();
                    socket.shutdown().await.unwrap();
                    return;
                }
                if upstream
                    .account_limit_exhausted_meta
                    .load(std::sync::atomic::Ordering::SeqCst)
                {
                    let body = META_SUBSCRIPTION_QUOTA_429_BODY.as_bytes();
                    let reply = format!("HTTP/1.1 429 Too Many Requests\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n", body.len());
                    socket.write_all(reply.as_bytes()).await.unwrap();
                    socket.write_all(body).await.unwrap();
                    socket.shutdown().await.unwrap();
                    return;
                }
                if upstream
                    .credit_exhausted_anthropic
                    .load(std::sync::atomic::Ordering::SeqCst)
                {
                    let body = ANTHROPIC_CREDIT_BALANCE_BODY.as_bytes();
                    let reply = format!("HTTP/1.1 400 Bad Request\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n", body.len());
                    socket.write_all(reply.as_bytes()).await.unwrap();
                    socket.write_all(body).await.unwrap();
                    socket.shutdown().await.unwrap();
                    return;
                }
                if upstream
                    .request_invalid_openai
                    .load(std::sync::atomic::Ordering::SeqCst)
                {
                    let body = OPENAI_INVALID_SCHEMA_BODY.as_bytes();
                    let reply = format!("HTTP/1.1 400 Bad Request\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n", body.len());
                    socket.write_all(reply.as_bytes()).await.unwrap();
                    socket.write_all(body).await.unwrap();
                    socket.shutdown().await.unwrap();
                    return;
                }
                if upstream
                    .credit_insufficient_openrouter
                    .load(std::sync::atomic::Ordering::SeqCst)
                {
                    let body = OPENROUTER_CREDIT_402_BODY.as_bytes();
                    let reply = format!("HTTP/1.1 402 Payment Required\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n", body.len());
                    socket.write_all(reply.as_bytes()).await.unwrap();
                    socket.write_all(body).await.unwrap();
                    socket.shutdown().await.unwrap();
                    return;
                }
                if upstream
                    .rate_limited_anthropic
                    .load(std::sync::atomic::Ordering::SeqCst)
                {
                    let body = br#"{"type":"error","error":{"type":"rate_limit_error","message":"Number of request tokens has exceeded your per-minute rate limit"}}"#;
                    let reply = format!("HTTP/1.1 429 Too Many Requests\r\ncontent-type: application/json\r\nretry-after: 0\r\ncontent-length: {}\r\nconnection: close\r\n\r\n", body.len());
                    let _ = socket.write_all(reply.as_bytes()).await;
                    let _ = socket.write_all(body).await;
                    let _ = socket.shutdown().await;
                    return;
                }
                if upstream
                    .context_overflow
                    .load(std::sync::atomic::Ordering::SeqCst)
                {
                    let body = br#"{"type":"error","error":{"type":"invalid_request_error","message":"prompt is too long: 1002096 tokens > 1000000 maximum"}}"#;
                    let reply = format!("HTTP/1.1 400 Bad Request\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n", body.len());
                    socket.write_all(reply.as_bytes()).await.unwrap();
                    socket.write_all(body).await.unwrap();
                    socket.shutdown().await.unwrap();
                    return;
                }
                #[cfg(feature = "test-clock")]
                let fallback_reply = upstream
                    .head_fallback
                    .lock()
                    .unwrap()
                    .as_mut()
                    .map(|fixture| {
                        let request =
                            serde_json::from_slice(&request[header_end..header_end + length])
                                .unwrap();
                        fixture.answer(&request)
                    })
                    .or_else(|| {
                        let body = &request[header_end..header_end + length];
                        let mut model = upstream.chat_model.lock().unwrap();
                        model.as_mut().map(|model| model.answer(&head, body))
                    });
                #[cfg(not(feature = "test-clock"))]
                let fallback_reply: Option<Vec<u8>> = None;
                let responses_reply = upstream.responses.lock().unwrap().as_mut().map(|fixture| {
                    fixture.answer(&head, &request[header_end..header_end + length])
                });
                let body = if let Some(reply) = fallback_reply.or(responses_reply) {
                    reply
                } else if upstream
                    .output_ceiling
                    .swap(false, std::sync::atomic::Ordering::SeqCst)
                {
                    output_ceiling_sse()
                } else if upstream
                    .large_reply
                    .load(std::sync::atomic::Ordering::SeqCst)
                {
                    anthropic_sse(&"x".repeat(65536))
                } else {
                    anthropic_sse("hello")
                };
                let mut reply = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n",
                    body.len()
                );
                for (name, value) in UPSTREAM_HEADERS {
                    reply.push_str(&format!("{name}: {value}\r\n"));
                }
                reply.push_str("\r\n");
                let _ = socket.write_all(reply.as_bytes()).await;
                let _ = socket.write_all(&body).await;
                let _ = socket.shutdown().await;
            });
        }
    });
    url
}

// ---- the rig -----------------------------------------------------------------------------------

struct Rig {
    daemon: broca_test_support::RigChild,
    connection_file: PathBuf,
    state_root: PathBuf,
    project_root: PathBuf,
    root: PathBuf,
    routing: Arc<Routing>,
    routing_task: Option<tokio::task::JoinHandle<()>>,
    vault: Arc<Vault>,
    vault_task: tokio::task::JoinHandle<()>,
    upstream: Arc<Upstream>,
}

impl Drop for Rig {
    fn drop(&mut self) {
        if let Some(task) = self.routing_task.take() {
            task.abort();
        }
        self.vault_task.abort();
        // The test removes the rig directory after dropping the rig, and the daemon's modules
        // write into it. The tree kill stops the daemon before listing and killing its
        // processes, so it cannot respawn a module in between.
        broca_test_support::kill_and_reap_tree(&mut self.daemon);
    }
}

#[cfg(unix)]
fn children(pid: u32) -> Vec<u32> {
    std::process::Command::new("pgrep")
        .args(["-P", &pid.to_string()])
        .output()
        .map(|output| {
            String::from_utf8_lossy(&output.stdout)
                .lines()
                .filter_map(|line| line.trim().parse().ok())
                .collect()
        })
        .unwrap_or_default()
}

async fn register<H>(
    connection_file: &Path,
    id: &str,
    ops: &[&str],
    handler: H,
) -> tokio::task::JoinHandle<()>
where
    H: subc_client_rs::ModuleHandler + 'static,
{
    let mut manifest = management_manifest(id, ops);
    if ops.contains(&"route.account_for") {
        account_selection_scopes::declare_routing_scope_capabilities(&mut manifest);
    }
    let (_, serve) = subc_client_rs::serve_with_handle(connection_file, manifest, handler)
        .await
        .unwrap_or_else(|error| panic!("register the {id} stand-in: {error}"));
    tokio::spawn(async move {
        let _ = serve.await;
    })
}

impl Rig {
    async fn start() -> Option<Rig> {
        Self::start_with(json!({})).await
    }

    /// A rig whose `broca.jsonc` also holds the members of `broca_config`, such as
    /// `session_storage`, beside the provider endpoints every rig sets.
    async fn start_with(broca_config: Value) -> Option<Rig> {
        Self::start_with_routing_id(broca_config, ROUTING).await
    }

    async fn start_with_routing_id(broca_config: Value, routing_id: &str) -> Option<Rig> {
        Self::start_configured(broca_config, routing_id, None, |_, _, _| {}).await
    }

    async fn start_with_vault(configure: impl FnOnce(&mut Vault)) -> Option<Rig> {
        Self::start_configured(json!({}), ROUTING, None, |_, vault, _| configure(vault)).await
    }

    /// Write the clock before spawning broca, and set fixture answers before the stand-ins
    /// register with the daemon. Broca reads the clock at boot and can cache listings before READY.
    async fn start_configured(
        broca_config: Value,
        routing_id: &str,
        clock_ms: Option<u64>,
        configure: impl FnOnce(&Routing, &mut Vault, &Upstream),
    ) -> Option<Rig> {
        Self::start_with_owner(broca_config, routing_id, clock_ms, false, configure).await
    }

    async fn start_with_owner(
        broca_config: Value,
        routing_id: &str,
        clock_ms: Option<u64>,
        with_scope_owner: bool,
        configure: impl FnOnce(&Routing, &mut Vault, &Upstream),
    ) -> Option<Rig> {
        let modules = |root: &Path, daemon_config: &mut Value| {
            if with_scope_owner {
                account_selection_scopes::add_scope_owner(root, daemon_config);
            }
        };
        Self::start_with_modules(broca_config, routing_id, clock_ms, modules, configure).await
    }

    /// A rig whose daemon also supervises what `modules` adds to its configuration.
    async fn start_with_modules(
        broca_config: Value,
        routing_id: &str,
        clock_ms: Option<u64>,
        modules: impl FnOnce(&Path, &mut Value),
        configure: impl FnOnce(&Routing, &mut Vault, &Upstream),
    ) -> Option<Rig> {
        let daemon_bin = sibling_bin("ck-subc", "SUBC_CORE_BIN");
        if !daemon_bin.exists() {
            assert!(
                std::env::var_os("BROCA_REQUIRE_SUBC").is_none_or(|value| value.is_empty()),
                "account_selection_real_daemon: {daemon_bin:?} is missing, but BROCA_REQUIRE_SUBC \
                 requires it"
            );
            println!("SKIP account_selection_real_daemon: {daemon_bin:?} is missing");
            return None;
        }
        let daemon_bin =
            broca_test_support::ckdev_binary(&daemon_bin, broca_test_support::scratch_root());
        std::env::remove_var("SUBC_MODULE_ID");
        std::env::remove_var("SUBC_LAUNCH_NONCE");
        static NEXT_RIG: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let root = broca_test_support::scratch_root().join(format!(
            "broca-account-selection-{}-{}",
            std::process::id(),
            NEXT_RIG.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
        ));
        broca_test_support::remove_rig_dir(&root);
        let config_home = root.join("config");
        let runtime_dir = root.join("runtime");
        let data_home = root.join("data-home");
        let state_root = root.join("broca-state");
        let project_root = root.join("project");
        for dir in [
            &runtime_dir,
            &data_home,
            &project_root,
            &state_root.join("catalog"),
        ] {
            std::fs::create_dir_all(dir).unwrap();
        }
        if let Some(now_ms) = clock_ms {
            std::fs::write(
                state_root.join("test-clock"),
                json!({ "now_ms": now_ms }).to_string(),
            )
            .unwrap();
        }
        let upstream = Arc::new(Upstream::default());
        let upstream_url = serve_upstream(Arc::clone(&upstream)).await;
        // ck-broca carries no compiled-in model catalog. Seed the catalog file it saves and
        // falls back to when the catalog module is unreachable, as on a cold start.
        std::fs::write(
            state_root.join("catalog").join("fusiform-lkg.json"),
            serde_json::to_vec_pretty(&super::routing_fixture::with_served_routing(json!({
                "catalog_version": 1,
                "models": {
                    format!("anthropic/{MODEL}"): {
                        "capability.structured_output": true,
                        "capability.attachment": false,
                        "capability.reasoning": false,
                        "capability.tool_call": true,
                        "existence": "present",
                        "limit.context": 200000,
                        "limit.output": 8192,
                    },
                    "anthropic/claude-opus-5": {
                        "capability.attachment": false,
                        "capability.reasoning": false,
                        "capability.tool_call": true,
                        "existence": "present",
                        "limit.context": 200000,
                        "limit.output": 8192,
                    },
                    "meta/muse-spark-1.3-contributor": {
                        "capability.structured_output": true,
                        "capability.attachment": false,
                        "capability.reasoning": false,
                        "capability.tool_call": true,
                        "existence": "present",
                        "limit.context": 200000,
                        "limit.output": 8192,
                    },
                    "xai/grok-4.7": {
                        "capability.attachment": false,
                        "capability.reasoning": false,
                        "capability.tool_call": true,
                        "existence": "present",
                        "limit.context": 131072,
                        "limit.output": 4096,
                    },
                    "openai/gpt-5.5": {
                        "capability.attachment": false,
                        "capability.reasoning": false,
                        "capability.tool_call": true,
                        "existence": "present",
                        "limit.context": 400000,
                        "limit.output": 8192,
                    },
                    format!("openai/{}", openai_platform_media::MODEL):
                        openai_platform_media::catalog_row(&upstream_url),
                    "openrouter/openai/gpt-4.1": {
                        "capability.attachment": false,
                        "capability.reasoning": false,
                        "capability.tool_call": true,
                        "existence": "present",
                        "limit.context": 1047576,
                        "limit.output": 32768,
                    },
                    "google/antigravity-gemini-3.8-flash": {
                        "capability.attachment": false,
                        "capability.reasoning": true,
                        "capability.tool_call": true,
                        "existence": "present",
                        "limit.context": 1000000,
                        "limit.output": 8192,
                    },
                },
                "resolved_at_ms": 1,
                "source": "models.dev",
            })))
            .unwrap(),
        )
        .unwrap();
        let broca_config_path = root.join("broca.jsonc");
        // This in-process stand-in has no supervisor launch nonce. Name it explicitly rather
        // than claiming to exercise discovery of a supervised routing provider.
        // Sessions are stored plain unless a test asks otherwise, so the test reads them back
        // from disk (`stored_log`).
        let mut broca_settings = json!({
            "session_storage": { "encryption": "off" },
            "account_selection": { "routing_module": routing_id },
            "providers": {
                "anthropic": { "base_url": upstream_url },
                "xai": { "base_url": upstream_url },
                "openrouter": { "base_url": upstream_url },
                "google": { "base_url": upstream_url },
                "openai": { "base_url": upstream_url },
                "meta": { "base_url": upstream_url },
            }
        });
        broca_settings
            .as_object_mut()
            .unwrap()
            .extend(broca_config.as_object().unwrap().clone());
        std::fs::write(&broca_config_path, broca_settings.to_string()).unwrap();
        let methods = root.join("auth-methods.json");
        std::fs::write(
            &methods,
            br#"{"defaults":{"anthropic":"oauth","xai":"apikey","google":"antigravity","openai":"apikey","openrouter":"apikey","meta":"oauth"}}"#,
        )
        .unwrap();
        let config_path = config_home.join("cortexkit").join("subc.jsonc");
        std::fs::create_dir_all(config_path.parent().unwrap()).unwrap();
        let mut daemon_config = json!({
                "version": 1,
                "modules": {
                    "broca": {
                        "program": broca_test_support::ckdev_binary(
                            env!("CARGO_BIN_EXE_ck-broca"),
                            broca_test_support::scratch_root(),
                        ),
                        "args": [],
                        "env": {
                            "BROCA_STATE_ROOT": state_root,
                            "XDG_DATA_HOME": data_home,
                            "BROCA_CONFIG_PATH": broca_config_path,
                            "BROCA_AUTH_METHODS_PATH": methods,
                            "BROCA_TOOL_MODULE": "unused-tools",
                            "CK_LOG": "info,broca.lifecycle=debug",
                        },
                        "enabled": true,
                    }
                }
        });
        broca_test_support::save_verified_model_list(&data_home, &state_root);
        modules(&root, &mut daemon_config);
        std::fs::write(
            &config_path,
            serde_json::to_vec_pretty(&daemon_config).unwrap(),
        )
        .unwrap();
        let connection_file = runtime_dir.join("subc-connection.json");
        let daemon = broca_test_support::retry_executable_file_busy(|| {
            broca_test_support::tokio_rig_command(&daemon_bin, &root, "daemon")?
                .env("XDG_CONFIG_HOME", &config_home)
                .env("XDG_RUNTIME_DIR", &runtime_dir)
                .env("XDG_DATA_HOME", &data_home)
                .env_remove("BROCA_STATE_ROOT")
                .env_remove("BROCA_PROVIDER_BASE_URL")
                .env("SUBC_PORT", "0")
                .env_remove("SUBC_LAUNCH_NONCE")
                .env_remove("SUBC_LAUNCH_NONCE_FD")
                .env_remove("SUBC_MODULE_ID")
                .kill_on_drop(true)
                .spawn()
        })
        .expect("spawn ck-subc");
        let daemon = broca_test_support::RigChild::new(daemon, &root, "daemon");
        let deadline = Instant::now() + Duration::from_secs(20);
        while !connection_file.exists() {
            assert!(
                Instant::now() < deadline,
                "the daemon never published its connection file"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let routing = Arc::new(Routing {
            continuations: Default::default(),
            mode: Mutex::new(RoutingMode::Choose {
                account_id: "acct-a",
                credential_id: "oauth:anthropic",
            }),
            requests: Mutex::new(Vec::new()),
            admissions: Mutex::new(Default::default()),
            scope_capture: RoutingScopeCapture::default(),
        });
        let mut vault = Vault {
            continuation_accounts: Default::default(),
            requests: Mutex::new(Vec::new()),
            held_listing: None,
            not_found: Mutex::new(HashSet::new()),
            needs_reauth: Mutex::new(HashSet::new()),
            account_ids: Mutex::new(std::collections::HashMap::from([(
                "oauth:anthropic".to_owned(),
                "acct-a".to_owned(),
            )])),
            relisted: Default::default(),
            relist_on_not_found: Default::default(),
            anthropic_apikey_listed: Default::default(),
            openai_apikey_provider_id: None,
            openrouter_listed: Default::default(),
            deployment_key_listed: false,
            deployment_key: Mutex::new(None),
            antigravity_without_project: Default::default(),
            module_secrets: Default::default(),
        };
        configure(&routing, &mut vault, &upstream);
        let vault = Arc::new(vault);
        let routing_task = register(
            &connection_file,
            routing_id,
            &[
                "role.describe",
                "route.account_for",
                "route.account_observe",
                "route.report",
            ],
            RoutingModule(Arc::clone(&routing)),
        )
        .await;
        let vault_task = register(
            &connection_file,
            VAULT,
            &[
                "credential.list_scoped",
                "credential.get_scoped",
                "module_secret.put",
                "module_secret.get",
                "module_secret.delete",
                "module_secret.list",
            ],
            VaultModule(Arc::clone(&vault)),
        )
        .await;
        let rig = Rig {
            daemon,
            connection_file,
            state_root,
            project_root: project_root.canonicalize().unwrap(),
            root,
            routing,
            routing_task: Some(routing_task),
            vault,
            vault_task,
            upstream,
        };
        rig.wait_for_initial_ready().await;
        rig.wait_for_account_listing().await;
        Some(rig)
    }

    async fn wait_for_initial_ready(&self) {
        let catalog = SubcConnection::connect(&self.connection_file)
            .await
            .expect("connect to the account rig's daemon");
        // HELLO gives broca a catalog entry before its stores and recovery are ready.
        // Wait for the daemon to report ready before starting the route.open timeout.
        broca_test_support::wait_for(
            "broca ready to bind account rig routes",
            async {
                loop {
                    let entries = catalog.catalog_list().await.unwrap_or_else(|error| {
                        panic!("catalog.list: {error}\n{}", self.log_diagnostics("startup"))
                    });
                    if broca_catalog_readiness::registered_for_bind(&entries, "broca").is_ok() {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            },
            || self.log_diagnostics("startup"),
        )
        .await;
    }

    /// Broca refuses a send with the retryable `transient` until it has loaded the vault's
    /// credential listing, and that refusal starts no run, so it is sent again, as [`send`] does.
    async fn raw_send(&self, name: &str, send_id: &str, extra: Value) -> Result<Value, Value> {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            match self.raw_send_once(name, send_id, extra.clone()).await {
                Err(refused)
                    if refused["code"] == "transient"
                        && refused["detail"]["cause"] == "credentials_unavailable"
                        && Instant::now() < deadline =>
                {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                answer => return answer,
            }
        }
    }

    async fn raw_send_once(&self, name: &str, send_id: &str, extra: Value) -> Result<Value, Value> {
        let _client = self.client(name).await;
        let conn = SubcConnection::connect(&self.connection_file)
            .await
            .unwrap();
        let route = conn
            .route_open_management_within(
                "broca",
                &self.session(name),
                broca_subc::RouteOpenRetry::within(
                    Duration::from_secs(10),
                    Duration::from_millis(200),
                ),
            )
            .await
            .unwrap();
        let mut params = json!({"prompt": "hello", "model": {"provider": "anthropic", "model": MODEL}, "send_id": send_id});
        params
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        Self::request_on(&conn, &route, "session.send", params).await
    }

    /// A `session.send` to the fresh session `name` that must be refused before anything is
    /// durable: its error body parsed and as the exact bytes the serve path sent. Nothing in
    /// the session store changes: no session is created and no existing file changes size.
    async fn refused_send(&self, name: &str, send_id: &str) -> (Value, Vec<u8>) {
        self.refused_send_with_deadline(name, send_id, SEND_REPLY_DEADLINE)
            .await
    }

    async fn refused_send_with_deadline(
        &self,
        name: &str,
        send_id: &str,
        deadline: Duration,
    ) -> (Value, Vec<u8>) {
        let conn = SubcConnection::connect(&self.connection_file)
            .await
            .unwrap();
        let route = conn
            .route_open_management_within(
                "broca",
                &self.session(name),
                broca_subc::RouteOpenRetry::within(
                    Duration::from_secs(10),
                    Duration::from_millis(200),
                ),
            )
            .await
            .unwrap_or_else(|error| {
                panic!(
                    "route.open for {name}: {error}\n{}",
                    self.log_diagnostics(name)
                )
            });
        let before = super::stored_log::stored_files(&self.state_root);
        let reply = conn
            .route_request_terminal_with_deadline(
                &route,
                serde_json::to_vec(&json!({ "method": "session.send", "params": {
                    "prompt": "hello",
                    "model": { "provider": "anthropic", "model": MODEL },
                    "tools": [],
                    "send_id": send_id,
                }}))
                .unwrap(),
                deadline,
            )
            .await
            .unwrap();
        let bytes = reply.expect_err("the send is refused");
        // Long enough for a run that had been admitted to write its RunStarted.
        tokio::time::sleep(Duration::from_millis(500)).await;
        // A creating send opens its session to resolve the run, and a refused one deletes that
        // session again, which can finish after the refusal is answered (on a slow machine, after
        // the sleep above). So the files are compared once they match again; a session that is
        // never deleted, or a file that changed, fails here and shows the difference.
        let state_root = self.state_root.clone();
        broca_test_support::wait_for(
            "the refused send's session to be deleted",
            async {
                while super::stored_log::stored_files(&state_root) != before {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            },
            || {
                let now = super::stored_log::stored_files(&state_root);
                format!(
                    "a refused send writes nothing to the new storage; changed: {:?}",
                    now.iter()
                        .filter(|(path, size)| before.get(*path) != Some(*size))
                        .chain(before.iter().filter(|(path, _)| !now.contains_key(*path)))
                        .collect::<Vec<_>>()
                )
            },
        )
        .await;
        assert!(
            self.frames(name)
                .await
                .iter()
                .all(|frame| !matches!(frame.record, Record::RunStart(_))),
            "a refused send writes no RunStarted"
        );
        (serde_json::from_slice(&bytes).unwrap(), bytes)
    }

    /// One request on a fresh management route to session `name`: the result, or the whole
    /// refusal body (code, message and detail, which carries a classified refusal's `class`).
    async fn raw_request(&self, name: &str, method: &str, params: Value) -> Result<Value, Value> {
        Self::decode_reply(self.request_bytes(name, method, params).await)
    }

    /// The exact terminal frame body, before any client-side decoding.
    async fn request_bytes(
        &self,
        name: &str,
        method: &str,
        params: Value,
    ) -> Result<Vec<u8>, Vec<u8>> {
        let conn = SubcConnection::connect(&self.connection_file)
            .await
            .unwrap();
        let route = conn
            .route_open_management_within(
                "broca",
                &self.session(name),
                broca_subc::RouteOpenRetry::within(
                    Duration::from_secs(10),
                    Duration::from_millis(200),
                ),
            )
            .await
            .unwrap();
        Self::request_bytes_on(&conn, &route, method, params).await
    }

    async fn request_on(
        conn: &SubcConnection,
        route: &broca_subc::RouteHandle,
        method: &str,
        params: Value,
    ) -> Result<Value, Value> {
        Self::decode_reply(Self::request_bytes_on(conn, route, method, params).await)
    }

    async fn request_bytes_on(
        conn: &SubcConnection,
        route: &broca_subc::RouteHandle,
        method: &str,
        params: Value,
    ) -> Result<Vec<u8>, Vec<u8>> {
        conn.route_request_terminal_with_deadline(
            route,
            serde_json::to_vec(&json!({"method": method, "params": params})).unwrap(),
            send_reply::deadline(method),
        )
        .await
        .unwrap()
    }

    fn decode_reply(reply: Result<Vec<u8>, Vec<u8>>) -> Result<Value, Value> {
        match reply {
            Ok(bytes) => Ok(serde_json::from_slice::<Value>(&bytes).unwrap()["result"].clone()),
            Err(bytes) => Err(serde_json::from_slice(&bytes).unwrap()),
        }
    }

    /// The rig's shared failure dump for session `name`: the daemon's supervisor record of
    /// broca, the daemon and broca log tails, and the session's log record kinds.
    async fn diagnostics(&self, name: &str) -> String {
        format!(
            "{}{}",
            super::session_client::supervisor_diagnostics(&self.connection_file, "broca").await,
            self.log_diagnostics(name)
        )
    }

    /// The log tails and session log part of [`Self::diagnostics`], for a caller that cannot wait.
    fn log_diagnostics(&self, name: &str) -> String {
        super::session_client::rig_diagnostics(
            &self.root.join("data-home/cortexkit"),
            &self.state_root,
            name,
        )
    }

    /// `outcome`'s result, or a panic naming `what`, the refusal's class, code and reason, and
    /// the rig's failure dump.
    async fn expect_ok(&self, name: &str, what: &str, outcome: Result<Value, Value>) -> Value {
        match outcome {
            Ok(result) => result,
            Err(refusal) => panic!(
                "{what} on {name} was refused: {}\n{}",
                refusal_summary(&refusal),
                self.diagnostics(name).await
            ),
        }
    }

    /// `outcome`'s refusal, or a panic naming `what`, the answer it got instead, and the rig's
    /// failure dump.
    async fn expect_refused(&self, name: &str, what: &str, outcome: Result<Value, Value>) -> Value {
        match outcome {
            Err(refusal) => refusal,
            Ok(result) => panic!(
                "{what} on {name} was answered, not refused: {result}\n{}",
                self.diagnostics(name).await
            ),
        }
    }

    /// `run.status` on session `name` once it answers. A restarted broca marks the sessions its
    /// predecessor left with an unsealed run before it serves, then seals them in the background;
    /// until a session is sealed, its status is refused as transient
    /// ([`is_pending_crash_orphan_seal`]), which the caller is to retry. Only that refusal is
    /// retried, within the shared hang guard; any other refusal fails at once.
    async fn settled_status(&self, name: &str) -> Value {
        let mut last = None;
        let settled = broca_test_support::event_timeout(
            &format!("{name}: run.status past crash-orphan sealing"),
            async {
                loop {
                    match self.raw_request(name, "run.status", json!({})).await {
                        Ok(status) => return Ok(status),
                        Err(refusal) if is_pending_crash_orphan_seal(&refusal) => {
                            last = Some(refusal);
                        }
                        Err(refusal) => return Err(refusal),
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            },
            String::new,
        )
        .await;
        match settled {
            Ok(Ok(status)) => status,
            Ok(Err(refusal)) => panic!(
                "run.status on {name} was refused: {}\n{}",
                refusal_summary(&refusal),
                self.diagnostics(name).await
            ),
            Err(_) => panic!(
                "run.status on {name} still refused after {:?}; last refusal: {}\n{}",
                broca_test_support::EVENT_HANG_GUARD,
                last.as_ref().map_or("none".into(), refusal_summary),
                self.diagnostics(name).await
            ),
        }
    }

    async fn wait_held(&self) {
        broca_test_support::wait_until("provider call held", || async {
            let held = self.upstream.held.load(std::sync::atomic::Ordering::SeqCst);
            (held > 0)
                .then_some(())
                .ok_or_else(|| format!("held_calls={held}"))
        })
        .await;
    }

    async fn finished_run(&self, name: &str, id: &str) -> Vec<FramedRecord> {
        broca_test_support::wait_for(
            &format!("terminal for {name}/{id}"),
            async {
                loop {
                    let frames = self.frames(name).await;
                    let mut in_run = false;
                    let done = frames.iter().any(|f| match &f.record {
                        Record::RunStart(start) => {
                            in_run = start.run_id == id;
                            false
                        }
                        Record::RunEnd(_) => in_run,
                        _ => false,
                    });
                    if done {
                        return frames;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            },
            || self.log_diagnostics(name),
        )
        .await
    }

    /// Session `name`'s records, each as its debug text; empty while it doesn't exist.
    async fn wal_bytes(&self, name: &str) -> Vec<String> {
        self.frames(name)
            .await
            .iter()
            .map(|frame| format!("{:?}", frame.record))
            .collect()
    }

    /// The conversation key routing got for admission `id`, which must have been asked once.
    fn affinity(&self, id: &str) -> String {
        let requests = self.routing.requests.lock().unwrap();
        let admissions: Vec<_> = requests
            .iter()
            .filter(|r| r["method"] == "route.account_for" && r["params"]["admission_id"] == id)
            .collect();
        assert_eq!(admissions.len(), 1, "one admission for {id}");
        admissions[0]["params"]["conversation_key"]
            .as_str()
            .expect("a conversation key")
            .to_string()
    }

    fn assert_affinity(&self, id: &str, key: &str) {
        let requests = self.routing.requests.lock().unwrap();
        let admissions: Vec<_> = requests
            .iter()
            .filter(|r| r["method"] == "route.account_for" && r["params"]["admission_id"] == id)
            .collect();
        assert_eq!(admissions.len(), 1, "one admission for {id}");
        assert_eq!(admissions[0]["params"]["conversation_key"], key);
    }

    fn session(&self, name: &str) -> broca_protocol::BindIdentity {
        broca_protocol::BindIdentity::new(self.project_root.clone(), "runner", name)
    }

    /// The identity the daemon keys session `name` by. A route to the session binds it through
    /// the daemon, which records the session's address in its session inventory; the address
    /// resolver the daemon's inventory serves reads it back. A management route opened without a
    /// scope keys its session under `UNSCOPED_SESSION_ROOT`, not the rig's project folder, so
    /// state written for the session under any other identity is state the daemon never reads.
    async fn served_identity(&self, name: &str) -> broca_protocol::BindIdentity {
        let conn = SubcConnection::connect(&self.connection_file)
            .await
            .unwrap();
        conn.route_open_management_within(
            "broca",
            &self.session(name),
            broca_subc::RouteOpenRetry::within(Duration::from_secs(10), Duration::from_millis(200)),
        )
        .await
        .unwrap_or_else(|error| {
            panic!(
                "route.open for {name}: {error}\n{}",
                self.log_diagnostics(name)
            )
        });
        let identity =
            broca_test_support::resolve_session_address(&self.state_root, &self.session(name))
                .unwrap_or_else(|error| {
                    panic!(
                        "{name}: the daemon recorded no address when it bound the session: {error}"
                    )
                });
        assert_eq!(
            identity,
            broca_protocol::BindIdentity::new(
                broca_protocol::session::UNSCOPED_SESSION_ROOT,
                "runner",
                name
            ),
            "an unscoped route's session is keyed under the unscoped namespace"
        );
        identity
    }

    /// Creates the session `identity` in the session store, in the mode `deployment` creates
    /// sessions in, and returns the incarnation its head names, which `session.history` reports
    /// for a session served from there. Asserts the head is where the daemon looks for it:
    /// `session_storage_head` of the session's address, the path the daemon's check of whether
    /// the session store keeps a session reads.
    async fn create_held(
        &self,
        identity: &broca_protocol::BindIdentity,
        deployment: &broca_session_store::keys::DeploymentKey,
    ) -> String {
        let session = broca_session_store::session::Session::create(
            broca_session_store::backend::LocalBackend::new(
                self.state_root.join(broca_records::SESSION_STORAGE_DIR),
            ),
            broca_session_store::backend::SessionAddr(broca_core::session_addr(identity)),
            broca_session_store::head::SessionTriple {
                project_root: identity.project_root.display().to_string(),
                harness: identity.harness.clone(),
                session: identity.session.clone(),
            },
            deployment,
            false,
        )
        .await
        .unwrap();
        let incarnation = broca_session_store::codec::hex(&session.head().incarnation.0);
        drop(session);
        let head = broca_records::session_storage::session_storage_head(
            &self.state_root,
            broca_records::session_storage::StorageClass::Ordinary,
            &broca_core::session_addr(identity),
        );
        assert!(
            head.exists(),
            "{}: the session's head is where the daemon looks for it: {}",
            identity.session,
            head.display()
        );
        incarnation
    }

    /// The refusal of a `session.subscribe` on session `name`, shaped as [`Self::raw_request`]
    /// shapes one (code, message and detail), or a panic if the stream opened.
    async fn subscribe_refusal(&self, name: &str) -> Value {
        let conn = SubcConnection::connect(&self.connection_file)
            .await
            .unwrap();
        let route = conn
            .route_open_management_within(
                "broca",
                &self.session(name),
                broca_subc::RouteOpenRetry::within(
                    Duration::from_secs(10),
                    Duration::from_millis(200),
                ),
            )
            .await
            .unwrap();
        let mut stream = conn
            .subscribe(
                &route,
                serde_json::to_vec(
                    &json!({"method": "session.subscribe", "params": {"from": "start"}}),
                )
                .unwrap(),
            )
            .await
            .unwrap();
        let first = broca_test_support::wait_for(
            &format!("{name}: session.subscribe's first frame"),
            stream.next(),
            || self.log_diagnostics(name),
        )
        .await;
        match first {
            Err(broca_subc::ConnError::Rejected(refusal)) => json!({
                "code": refusal.code(),
                "message": refusal.message(),
                "detail": refusal.provider_detail(),
            }),
            other => panic!(
                "session.subscribe on {name} was not refused: {other:?}\n{}",
                self.diagnostics(name).await
            ),
        }
    }

    async fn client(&self, name: &str) -> SessionClient {
        let conn = SubcConnection::connect(&self.connection_file)
            .await
            .expect("connect a caller");
        match SessionClient::bind_with_timeout(
            conn,
            "broca",
            self.session(name),
            Duration::from_secs(30),
        )
        .await
        {
            Ok(client) => client,
            Err(error) => {
                eprintln!(
                    "{}{}",
                    super::session_client::supervisor_diagnostics(&self.connection_file, "broca")
                        .await,
                    super::session_client::rig_log_diagnostics(
                        &self.root.join("data-home/cortexkit"),
                        &self.state_root,
                    )
                );
                panic!("bind broca: {error:?}");
            }
        }
    }

    fn script_continuation_wall(
        routing: &Routing,
        vault: &mut Vault,
        upstream: &Upstream,
        answer: ContinuePlan,
    ) {
        routing.continuations.declare(true);
        routing.continuations.declare_resume(true);
        routing.continuations.script_next(answer);
        routing.set(RoutingMode::Choose {
            account_id: "acct1",
            credential_id: "oauth:anthropic:acct1",
        });
        vault.continuation_accounts = true;
        vault.account_ids.lock().unwrap().extend([
            ("oauth:anthropic:acct1".into(), "acct1".into()),
            ("oauth:anthropic:acct2".into(), "acct2".into()),
        ]);
        *upstream.quota_wall_credential.lock().unwrap() = Some("oauth:anthropic:acct1".into());
    }

    async fn continue_requests(&self) -> Vec<Vec<u8>> {
        broca_test_support::wait_until("routing received a continue request", || async {
            let requests = self.routing.continuations.requests();
            if requests.is_empty() {
                Err("no continue request".to_owned())
            } else {
                Ok(requests)
            }
        })
        .await
    }

    async fn continuation_observations(&self) -> Vec<Vec<u8>> {
        broca_test_support::wait_until(
            "routing received the continued run's terminal observation",
            || async {
                let reports = self.routing.continuations.reports();
                if reports.iter().any(|bytes| {
                    let report: Value = serde_json::from_slice(bytes).unwrap();
                    report["method"] == "route.account_observe"
                        && report["params"]["kind"] == "run_finished"
                }) {
                    Ok(reports)
                } else {
                    Err("no run_finished observation".to_owned())
                }
            },
        )
        .await
    }

    /// Session `name`'s records in the session store, in log order; empty while it doesn't exist.
    /// A management route opened without a scope keys its session under the unscoped
    /// namespace (see [`Self::served_identity`]).
    async fn frames(&self, name: &str) -> Vec<FramedRecord> {
        let identity = broca_protocol::BindIdentity::new(
            broca_protocol::session::UNSCOPED_SESSION_ROOT,
            "runner",
            name,
        );
        super::stored_log::stored_log_records(&self.state_root, &identity)
            .await
            .into_iter()
            .map(|(seq, record)| FramedRecord {
                seq,
                record,
                session: identity.clone(),
            })
            .collect()
    }

    /// Wait for the session to hold a record matching `done`.
    async fn wait_for(
        &self,
        name: &str,
        what: &str,
        done: impl Fn(&Record) -> bool,
    ) -> Vec<FramedRecord> {
        broca_test_support::wait_until(&format!("{name}: {what}"), || async {
            let frames = self.frames(name).await;
            if frames.iter().any(|frame| done(&frame.record)) {
                Ok(frames)
            } else {
                Err(format!(
                    "{:?}",
                    frames.iter().map(|f| &f.record).collect::<Vec<_>>()
                ))
            }
        })
        .await
    }

    async fn finished(&self, name: &str) -> Vec<FramedRecord> {
        self.wait_for(name, "terminal", |record| {
            matches!(record, Record::RunEnd(_))
        })
        .await
    }

    /// Wait until routing has every report kind in `kinds` for `admission_id`.
    async fn reports(&self, admission_id: &str, kinds: &[&str]) -> Vec<(String, String, Value)> {
        broca_test_support::wait_for(
            "routing report kinds",
            async {
                loop {
                    let seen = self.routing.for_admission(admission_id);
                    let have: Vec<&str> = seen.iter().map(|(_, kind, _)| kind.as_str()).collect();
                    if kinds.iter().all(|kind| have.contains(kind)) {
                        // Long enough for an unexpected extra report to arrive as well.
                        tokio::time::sleep(Duration::from_millis(300)).await;
                        return self.routing.for_admission(admission_id);
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            },
            || {
                format!(
                    "reports={:?}, expected={kinds:?}",
                    self.routing.for_admission(admission_id)
                )
            },
        )
        .await
    }

    /// Every request routing received after its first `mark` other than `route.account_for`, as
    /// `(method, kind)`, once an unexpected report has had as long to arrive as `reports` waits
    /// for one. A run whose decision holds no routing admission must leave this empty.
    /// What routing was told since `mark`. Asking what routing can do and which account to take
    /// isn't telling it anything.
    async fn reported_since(&self, mark: usize) -> Vec<(String, String)> {
        tokio::time::sleep(Duration::from_millis(300)).await;
        self.routing.requests.lock().unwrap()[mark..]
            .iter()
            .filter(|request| {
                !["route.account_for", "role.describe"]
                    .contains(&request["method"].as_str().unwrap())
            })
            .map(|request| {
                (
                    request["method"].as_str().unwrap_or_default().to_string(),
                    request["params"]["kind"]
                        .as_str()
                        .unwrap_or_default()
                        .to_string(),
                )
            })
            .collect()
    }

    async fn broca_metrics(&self) -> Value {
        let conn = SubcConnection::connect(&self.connection_file)
            .await
            .unwrap();
        conn.supervisor_health_probe("broca")
            .await
            .expect("broca health")
            .metrics
            .unwrap_or(Value::Null)
    }
}

/// A refusal body's class, code and reason, for a failure message.
fn refusal_summary(refusal: &Value) -> String {
    format!(
        "class={}, code={}, reason={}, detail={}",
        refusal["detail"]["class"], refusal["code"], refusal["message"], refusal["detail"]
    )
}

/// Whether `refusal` is the one a status poll gets while a restarted broca has marked the
/// session's unsealed run for its crash-orphan seal pass but not yet sealed it: the retryable
/// code `transient`, which the poller is to retry.
fn is_pending_crash_orphan_seal(refusal: &Value) -> bool {
    refusal["code"] == "transient"
        && refusal["detail"]["class"] == "transient"
        && refusal["message"]
            .as_str()
            .is_some_and(|message| message.contains("crash-orphan sealing is pending"))
}

fn spec<'a>(send_id: &'a str, auth: Option<broca_wire::AuthParams>) -> SendSpec<'a> {
    SendSpec {
        prompt: "hello",
        system: None,
        provider: "anthropic",
        model: MODEL,
        variant: None,
        service_tier: None,
        tools: None,
        send_id: Some(send_id),
        max_output_tokens: None,
        cache: None,
        budget: None,
        auth,
        one_shot: None,
        context_management: None,
        session_class: None,
        plan: None,
    }
}

/// Sends `send_id` and returns its run. Broca loads the vault's credential listing on the first
/// send that needs it and refuses that send with the retryable `transient` until the listing
/// arrives; a refused send starts no run, so it is sent again, as a caller would.
async fn send(
    client: &SessionClient,
    send_id: &str,
    auth: Option<broca_wire::AuthParams>,
) -> String {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        match session_client::send(client, spec(send_id, auth.clone())).await {
            Ok(SendOutcome::Active { run_id } | SendOutcome::Finished { run_id, .. }) => {
                return run_id
            }
            Ok(other) => panic!("unexpected send outcome {other:?}"),
            Err(broca_subc::ConnError::Rejected(refused))
                if refused.code() == "transient"
                    && refused
                        .message()
                        .contains("credential listing has not loaded")
                    && Instant::now() < deadline =>
            {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(error) => panic!("send: {error:?}"),
        }
    }
}

/// A real routed run must bind the continue question to the admission already chosen for
/// that run, and observe the offered account after moving credentials. The exhausted reset is
/// deliberately distant, so this run cannot take a same-account timed pause instead.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn account_continue_request_bytes_and_offered_account_observations_through_real_daemon() {
    use cortexkit_role_routing::account_continue::{
        parse_continue_request, ContinueAnswer, ContinueOffer, ContinueRequest, ExhaustedAccount,
    };

    let valid_until_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
        + 300_000;
    let rig = Rig::start_configured(
        json!({"session_storage":{"encryption":"off"}}),
        ROUTING,
        None,
        |routing, vault, upstream| {
            Rig::script_continuation_wall(
                routing,
                vault,
                upstream,
                ContinuePlan::Answer(ContinueAnswer::Offer(ContinueOffer::new(
                    "oauth:anthropic:acct2",
                    "acct2",
                    "decision-acct2",
                    valid_until_ms,
                ))),
            );
        },
    )
    .await
    .expect("account continuation requires the real daemon");
    let name = "continue-wire-contract";
    let identity = rig.served_identity(name).await;
    let plain = broca_session_store::keys::DeploymentKey::unloaded(1);
    rig.create_held(&identity, &plain).await;
    let client = rig.client(name).await;
    let sent = rig
        .raw_send(
            name,
            "continue-send",
            json!({"conversation_key":"continue:wire-contract"}),
        )
        .await
        .unwrap();
    let run_id = sent["run_id"].as_str().unwrap();
    let raw = rig.continue_requests().await;
    assert_eq!(raw.len(), 1, "one selection question at this wall");
    let envelope: Value = serde_json::from_slice(&raw[0]).unwrap();
    assert_eq!(envelope["method"], "route.account_for");
    let question =
        parse_continue_request(&envelope["params"], &rig.routing.continuations.describe()).unwrap();
    assert!(!question.selection_id.is_empty());
    assert_ne!(
        question.selection_id, run_id,
        "selection ids belong to walls, not runs"
    );
    let wall_reports = rig.reports(run_id, &["account_limit_exhausted"]).await;
    let wall = wall_reports
        .iter()
        .find(|(_, kind, _)| kind == "account_limit_exhausted")
        .unwrap();
    let exhausted = ExhaustedAccount::new(
        "oauth:anthropic:acct1",
        "acct1",
        "seven_day",
        wall.2["observed_at_ms"].as_u64().unwrap(),
    )
    .with_resets_at_ms(4_102_444_800_000)
    .with_retry_after_s(604_800);
    assert_eq!(envelope["params"], serde_json::to_value(ContinueRequest::new(
        run_id, run_id, "continue:wire-contract", "acd-e2e", exhausted, &question.selection_id,
    )).unwrap(), "continue carries the original admission and the failed attempt's own quota evidence, not fresh selection hints");
    let status = broca_test_support::wait_until("continued run completed", || async {
        let status = client.run_status(run_id).await.unwrap();
        if matches!(status, broca_wire::RunStatusResponse::Completed { .. }) {
            Ok(status)
        } else {
            Err(format!("{status:?}"))
        }
    })
    .await;
    assert_eq!(serde_json::to_value(status).unwrap()["state"], "completed");
    assert_eq!(
        rig.upstream.authorized_as.lock().unwrap().as_slice(),
        ["oauth:anthropic:acct1", "oauth:anthropic:acct2"]
    );
    let reports = rig.continuation_observations().await;
    let reports: Vec<Value> = reports
        .iter()
        .map(|bytes| serde_json::from_slice(bytes).unwrap())
        .collect();
    assert!(
        rig.routing
            .continuations
            .reports_after_continue()
            .iter()
            .all(|bytes| {
                serde_json::from_slice::<Value>(bytes).unwrap()["method"] != "route.report"
            }),
        "runs observe their admission; only decision models send route.report"
    );
    let wall_index = reports
        .iter()
        .position(|r| r["params"]["kind"] == "account_limit_exhausted")
        .unwrap();
    let offered_start = reports
        .iter()
        .position(|r| {
            r["method"] == "route.account_observe"
                && r["params"]["kind"] == "admission_started"
                && r["params"]["credential_id"] == "oauth:anthropic:acct2"
        })
        .unwrap();
    let start = &reports[offered_start]["params"];
    assert_eq!(start["admission_id"], run_id);
    assert_eq!(start["run_id"], run_id);
    assert_eq!(start["served_account_id"], "acct2");
    assert!(
        wall_index < offered_start,
        "the failed observation precedes use of the offer"
    );
    let attempts: Vec<_> = reports
        .iter()
        .enumerate()
        .filter(|(_, r)| r["method"] == "route.account_observe" && r["params"]["kind"] == "attempt")
        .collect();
    assert!(
        !attempts.is_empty(),
        "the offered account completed an attempt"
    );
    for (index, attempt) in attempts {
        assert!(
            offered_start < index,
            "admission_started marks the offer used before its first attempt"
        );
        assert_eq!(attempt["params"]["admission_id"], run_id);
        assert_eq!(attempt["params"]["credential_id"], "oauth:anthropic:acct2");
        assert_eq!(attempt["params"]["served_account_id"], "acct2");
    }
    let finished: Vec<_> = reports
        .iter()
        .filter(|r| r["params"]["kind"] == "run_finished")
        .collect();
    assert_eq!(finished.len(), 1);
    assert_eq!(finished[0]["params"]["admission_id"], run_id);
    assert_eq!(rig.routing.continuations.requests().len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn capture_concurrency_full_reader_replies() {
    use sha2::{Digest, Sha256};

    let samples = std::env::var_os("BROCA_CAPACITY_REFUSAL_SAMPLES").map(PathBuf::from);
    if !cfg!(feature = "test-clock") {
        assert!(
            samples.is_none(),
            "sample capture requires the test-clock feature"
        );
        return;
    }
    let now_ms = || {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
    };
    let paused_at_ms = now_ms();
    let plain = broca_session_store::keys::DeploymentKey::unloaded(1);

    // Advertise continuation and list both credentials before broca can cache either answer.
    // The provider's distant quota reset will rule out waiting on the current account.
    let routing_reset = paused_at_ms + 120_000;
    let concurrency_full = |reset| ContinuePlan::ErrorWithDetail {
        code: "no_route",
        message: CONCURRENCY_FULL_MESSAGE,
        detail: concurrency_full_detail(reset),
    };
    let second_reset = routing_reset + 120_000;
    let Some(rig) = Rig::start_configured(
        json!({}),
        ROUTING,
        Some(paused_at_ms),
        |routing, vault, upstream| {
            Rig::script_continuation_wall(
                routing,
                vault,
                upstream,
                concurrency_full(routing_reset),
            );
            routing
                .continuations
                .script_next(concurrency_full(second_reset));
        },
    )
    .await
    else {
        assert!(samples.is_none(), "sample capture requires the real daemon");
        return;
    };
    let set_clock = |now_ms| {
        let temp = rig.state_root.join("test-clock.capacity.tmp");
        std::fs::write(&temp, json!({"now_ms": now_ms}).to_string()).unwrap();
        std::fs::rename(temp, rig.state_root.join("test-clock")).unwrap();
    };

    let reset_at_ms = now_ms() + 30_000;
    rig.routing
        .set(RoutingMode::ConcurrencyFull { reset_at_ms });
    let (direct, direct_bytes) = rig.refused_send("capacity-direct", "capacity-send").await;
    assert_eq!(direct["code"], "account_selection_refused", "{direct}");
    let detail = &direct["detail"];
    assert_eq!(detail["class"], "transient");
    assert_eq!(detail["routing_code"], "no_route");
    assert_eq!(detail["resets_at_ms"], reset_at_ms);
    assert_eq!(
        detail["routing_detail"],
        concurrency_full_detail(reset_at_ms)
    );
    let retry = detail["retry_after_s"].as_u64().unwrap();
    assert!((reset_at_ms.saturating_sub(now_ms()).div_ceil(1000)..=30).contains(&retry));
    assert_eq!(detail["retry_after_secs"], retry as f64);

    // Ordered delivery can have a send receipt without a durable run start.
    let name = "capacity-ordered";
    rig.create_held(&rig.served_identity(name).await, &plain)
        .await;
    let reset_at_ms = now_ms() + 30_000;
    rig.routing
        .set(RoutingMode::ConcurrencyFull { reset_at_ms });
    let ordered_bytes = rig
        .request_bytes(
            name,
            "session.send",
            json!({"prompt": "hello", "model": {"provider": "anthropic", "model": MODEL},
                "tools": [], "send_id": "capacity-send", "delivery": ["steer", "idle_start"]}),
        )
        .await
        .unwrap();
    let ordered: Value = serde_json::from_slice(&ordered_bytes).unwrap();
    assert_eq!(ordered["result"]["state"], "pending", "{ordered}");
    let submission = ordered["result"]["submission_id"].as_str().unwrap();
    let ordered_send_status = broca_test_support::wait_until("ordered send finished", || async {
        let bytes = rig
            .request_bytes(
                name,
                "session.send_status",
                json!({"send_id": "capacity-send"}),
            )
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        if body["result"]["state"] == "pending" {
            return Err(body.to_string());
        }
        assert_eq!(body["result"]["state"], "finished", "{body}");
        assert_eq!(body["result"]["reason"], "error", "{body}");
        Ok(bytes)
    })
    .await;
    let send_status: Value = serde_json::from_slice(&ordered_send_status).unwrap();
    let run_id = send_status["result"]["run_id"].as_str().unwrap();
    assert_eq!(submission.strip_prefix("sub-"), Some(run_id));
    let ordered_run_status = rig
        .request_bytes(name, "run.status", json!({"run_id": run_id}))
        .await
        .unwrap();
    let ordered_status: Value = serde_json::from_slice(&ordered_run_status).unwrap();
    assert_eq!(
        ordered_status["result"]["state"], "error",
        "{ordered_status}"
    );
    let error = &ordered_status["result"]["error"];
    assert_eq!(error["class"], "transient");
    assert_eq!(error["provider_code"], "account_selection_refused");
    assert_eq!(error["resets_at_ms"], reset_at_ms);
    assert_eq!(
        error["detail"]["routing_detail"],
        concurrency_full_detail(reset_at_ms)
    );
    assert!(rig
        .frames(name)
        .await
        .iter()
        .all(|frame| !matches!(frame.record, Record::RunStart(_))));
    assert!(rig.upstream.authorized_as.lock().unwrap().is_empty());

    rig.routing.set(RoutingMode::Choose {
        account_id: "acct1",
        credential_id: "oauth:anthropic:acct1",
    });
    let name = "capacity-continuation";
    rig.create_held(&rig.served_identity(name).await, &plain)
        .await;
    let sent = rig
        .raw_send(
            name,
            "capacity-wall",
            json!({"conversation_key": "capacity:continuation"}),
        )
        .await
        .unwrap();
    let run_id = sent["run_id"].as_str().unwrap();
    let paused_status = broca_test_support::wait_until("continued run paused for routing", || async {
        let bytes = rig
            .request_bytes(name, "run.status", json!({"run_id": run_id}))
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        if body["result"]["state"] == "active" {
            return Err(body.to_string());
        }
        let status = &body["result"];
        assert_eq!(status["state"], "paused", "{body}");
        assert_eq!(status["pause_reason"], "account_limit", "{body}");
        assert_eq!(status["resume_not_before_ms"], routing_reset, "{body}");
        assert_eq!(status["awaits"]["party"], "runner", "{body}");
        assert_eq!(status["awaits"]["next_ms"], routing_reset, "{body}");
        assert_eq!(status["error"]["account_continue"], json!({
            "routing_code": "no_route", "reason": "concurrency_full", "until_ms": routing_reset,
        }));
        Ok(bytes)
    })
    .await;
    let frames = rig.frames(name).await;
    let pause = frames
        .iter()
        .find_map(|frame| match &frame.record {
            Record::Pause(pause) => pause
                .account_limit
                .as_ref()
                .map(|evidence| evidence.parse()),
            _ => None,
        })
        .expect("durable routing pause");
    assert_eq!(pause["resume_not_before_ms"], routing_reset);
    assert_eq!(rig.routing.continuations.requests().len(), 1);
    set_clock(routing_reset);
    let run_status = broca_test_support::wait_until("continued run ended", || async {
        let bytes = rig
            .request_bytes(name, "run.status", json!({"run_id": run_id}))
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        if body["result"]["state"] == "active" || body["result"]["state"] == "paused" {
            return Err(body.to_string());
        }
        assert_eq!(body["result"]["state"], "error", "{body}");
        Ok(bytes)
    })
    .await;
    let status: Value = serde_json::from_slice(&run_status).unwrap();
    let requests = rig.routing.continuations.requests();
    assert_eq!(
        requests.len(),
        2,
        "one continue request per wall for {status}"
    );
    for request in requests {
        let question: Value = serde_json::from_slice(&request).unwrap();
        assert_eq!(question["method"], "route.account_for");
        assert_eq!(question["params"]["run_id"], run_id);
    }
    let error = &status["result"]["error"];
    assert_eq!(error["class"], "transient");
    assert_eq!(error["provider_code"], "account_limit_exhausted");
    assert_eq!(error["resets_at_ms"], 4_102_444_800_000_u64);
    assert_eq!(error["retry_after_secs"], 604_800.0);
    assert_eq!(
        error["account_continue"],
        json!({"routing_code": "no_route", "reason": "concurrency_full", "until_ms": second_reset})
    );
    let awaits = &status["result"]["awaits"];
    assert_eq!(awaits["party"], "caller");
    assert_eq!(awaits["message"]["from"], "provider");
    let run_result = rig
        .request_bytes(name, "run.result", json!({"run_id": run_id}))
        .await
        .unwrap();
    let result: Value = serde_json::from_slice(&run_result).unwrap();
    assert_eq!(result["result"]["state"], "error", "{result}");
    assert_eq!(&result["result"]["error"], error);
    assert_eq!(&result["result"]["awaits"], awaits);

    if let Some(dir) = samples {
        std::fs::create_dir_all(&dir).unwrap();
        let mut sums = String::new();
        for (name, bytes) in [
            ("admission-direct.session.send.json", direct_bytes),
            ("admission-ordered.session.send.json", ordered_bytes),
            (
                "admission-ordered.session.send_status.json",
                ordered_send_status,
            ),
            ("admission-ordered.run.status.json", ordered_run_status),
            ("continuation-paused.run.status.json", paused_status),
            ("continuation.run.status.json", run_status),
            ("continuation.run.result.json", run_result),
        ] {
            std::fs::write(dir.join(name), &bytes).unwrap();
            sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(&bytes)));
        }
        std::fs::write(dir.join("SHA256SUMS"), sums).unwrap();
    }
    let root = rig.root.clone();
    drop(rig);
    broca_test_support::remove_rig_dir(root);
}

fn selection(frames: &[FramedRecord]) -> Value {
    let started = frames
        .iter()
        .find_map(|frame| match &frame.record {
            Record::RunStart(start) => Some(auth_of(start)),
            _ => None,
        })
        .expect("a run start");
    serde_json::to_value(started).unwrap()
}

/// The reference a run's frozen account decision carries for the account and credential routing
/// admitted it on, and its step events report.
fn routed_ref(account_id: &str, credential_id: &str) -> String {
    cortexkit_role_llm_runner::step_events::account_ref(account_id, credential_id)
}

fn session_affinity(frames: &[FramedRecord]) -> String {
    let session = frames
        .iter()
        .find_map(|frame| matches!(frame.record, Record::RunStart(_)).then_some(&frame.session))
        .expect("a run start");
    broca_module_serve::account_routing::conversation_key(session)
}

fn seq_of(frames: &[FramedRecord], pick: impl Fn(&Record) -> bool) -> Vec<u64> {
    frames
        .iter()
        .filter(|frame| pick(&frame.record))
        .map(|frame| frame.seq)
        .collect()
}

/// The `<session id>:<seq>` an event id names, split.
fn event(params: &Value) -> (String, u64) {
    let id = params["event_id"].as_str().expect("an event id");
    let (lineage, seq) = id.rsplit_once(':').expect("lineage:seq");
    assert!(
        lineage.len() == 32 && lineage.bytes().all(|byte| byte.is_ascii_hexdigit()),
        "a session id: {id}"
    );
    (lineage.to_string(), seq.parse().expect("a sequence number"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn explicit_routing_id_selects_accounts_and_receives_reports_through_the_real_daemon() {
    let Some(rig) = Rig::start_with_routing_id(json!({}), "configured-routing").await else {
        return;
    };
    let client = rig.client("renamed-routing").await;
    let run_id = send(&client, "send-renamed-routing", None).await;
    let frames = rig.finished("renamed-routing").await;
    let chosen = selection(&frames);
    assert_eq!(chosen["account_ref"], "acct-a");
    assert_eq!(chosen["credential_id"], "oauth:anthropic");
    assert_eq!(chosen["account_decision"]["path"], "routed");
    assert_eq!(chosen["account_decision"]["admission_id"], run_id);
    let reports = rig
        .reports(&run_id, &["admission_started", "attempt", "run_finished"])
        .await;
    let methods: Vec<_> = reports
        .iter()
        .map(|(method, kind, _)| (method.as_str(), kind.as_str()))
        .collect();
    assert_eq!(
        methods,
        vec![
            ("route.account_for", ""),
            ("route.account_observe", "admission_started"),
            ("route.account_observe", "attempt"),
            ("route.account_observe", "run_finished"),
        ]
    );
}

/// A served attempt on a routed API key carries routing's typed success, naming the account
/// routing admitted the run on. An API key's selection holds no account, so that name can only
/// come from routing's answer: the success shows the admission's answer reached the reporter.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_served_attempt_reports_a_typed_success_on_the_admitted_account_through_the_real_daemon()
{
    let Some(rig) = Rig::start_configured(json!({}), ROUTING, None, |routing, vault, _| {
        routing.continuations.declare_success(true);
        vault.anthropic_apikey_listed = true;
    })
    .await
    else {
        return;
    };
    let client = rig.client("served-success").await;
    let run_id = send(
        &client,
        "send-served-success",
        Some(broca_wire::AuthParams {
            pool: None,
            credential_id: None,
            method: "apikey".into(),
            account: None,
        }),
    )
    .await;
    let frames = rig.finished("served-success").await;
    let chosen = selection(&frames);
    assert_eq!(chosen["credential_id"], "apikey:anthropic:work");
    assert!(chosen.get("account_ref").is_none(), "{chosen}");
    let reports = rig
        .reports(&run_id, &["admission_started", "attempt", "run_finished"])
        .await;
    let attempts: Vec<_> = reports
        .iter()
        .filter(|(_, kind, _)| kind == "attempt")
        .map(|(_, _, body)| body)
        .collect();
    assert_eq!(attempts.len(), 1, "{reports:?}");
    let attempt = attempts[0];
    assert_eq!(
        attempt["attempt_outcome"],
        json!({"status": "served"}),
        "{attempt}"
    );
    assert_eq!(attempt["admission_id"], run_id);
    assert_eq!(attempt["credential_id"], "apikey:anthropic:work");
    assert_eq!(attempt["served_account_id"], "apikey:anthropic:work");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn routing_decides_reports_and_never_blocks_admission_through_the_real_daemon() {
    let Some(mut rig) = Rig::start().await else {
        return;
    };

    // 1. Routing chooses the configured account. It is asked once and gets every report:
    // admission, the attempt, the run's end.
    let client = rig.client("configured").await;
    let run_id = send(&client, "send-configured", None).await;
    let frames = rig.finished("configured").await;
    let mut chosen = selection(&frames);
    assert_eq!(
        chosen["account_decision"],
        json!({ "conversation_key": session_affinity(&frames), "conversation_key_source": "session", "path": "routed", "admission_id": run_id, "decision_id": "acd-e2e", "routed_ref": routed_ref("acct-a", "oauth:anthropic") })
    );
    chosen.as_object_mut().unwrap().remove("account_decision");
    assert_eq!(
        chosen,
        json!({
            "credential_id": "oauth:anthropic",
            "resolved_credential_id": "oauth:anthropic",
            "auth_method": "oauth",
            "account_ref": "acct-a",
            "vault_request": { "min_ttl_ms": 600000, "op": "get_scoped" },
        }),
        "the routed selection freezes the vault's identity and auth method"
    );
    let reports = rig
        .reports(&run_id, &["admission_started", "attempt", "run_finished"])
        .await;
    let kinds: Vec<&str> = reports
        .iter()
        .map(|(method, kind, _)| {
            if method == "route.account_for" {
                "for"
            } else {
                kind.as_str()
            }
        })
        .collect();
    assert_eq!(
        kinds,
        ["for", "admission_started", "attempt", "run_finished"]
    );
    let started_seq = seq_of(&frames, |r| matches!(r, Record::RunStart(_)));
    let attempt_seq = seq_of(&frames, |r| matches!(r, Record::Attempt(_)));
    let finished_seq = seq_of(&frames, |r| matches!(r, Record::RunEnd(_)));
    let (lineage, seq) = event(&reports[1].2);
    assert_eq!(vec![seq], started_seq);
    let (attempt_lineage, seq) = event(&reports[2].2);
    assert_eq!(
        vec![seq],
        attempt_seq,
        "the attempt report names its own record"
    );
    let (finish_lineage, seq) = event(&reports[3].2);
    assert_eq!(vec![seq], finished_seq);
    assert!(lineage == attempt_lineage && lineage == finish_lineage);
    assert_eq!(
        reports[2].2["headers"],
        reported_headers(),
        "verbatim, and only the family"
    );
    assert_eq!(reports[2].2["upstream_origin"], "upstream");
    assert_eq!(reports[3].2["headers"], reported_headers());
    assert_eq!(reports[3].2["terminal_reason"], "completed");

    // 2. Routing chooses: the run reads and uses exactly that credential, frozen with the
    // decision.
    rig.routing.set(RoutingMode::Choose {
        account_id: "acct-b",
        credential_id: "oauth:anthropic:acct-b",
    });
    let client = rig.client("routed").await;
    let run_id = send(&client, "send-routed", None).await;
    let frames = rig.finished("routed").await;
    let chosen = selection(&frames);
    assert_eq!(chosen["credential_id"], "oauth:anthropic:acct-b");
    assert_eq!(
        chosen["account_decision"],
        json!({ "conversation_key": session_affinity(&frames), "conversation_key_source": "session", "path": "routed", "admission_id": run_id, "decision_id": "acd-e2e", "routed_ref": routed_ref("acct-b", "oauth:anthropic:acct-b") })
    );
    assert_eq!(
        rig.vault.scoped_reads().last().map(String::as_str),
        Some("oauth:anthropic:acct-b")
    );
    assert_eq!(
        rig.upstream
            .authorized_as
            .lock()
            .unwrap()
            .last()
            .map(String::as_str),
        Some("oauth:anthropic:acct-b"),
        "the provider was called with the chosen account's token"
    );
    rig.reports(&run_id, &["admission_started", "attempt", "run_finished"])
        .await;
    assert_eq!(rig.routing.account_for_count(&run_id), 1);

    // 3. A caller pin narrows the offer to the pinned account, and routing still admits it:
    // routing is asked once, with that account alone, and gets the run's reports like any
    // other admission.
    let client = rig.client("pinned").await;
    let pinned_mark = rig.routing.requests.lock().unwrap().len();
    let run_id = send(
        &client,
        "send-pinned",
        Some(broca_wire::AuthParams {
            pool: None,
            credential_id: None,
            method: "oauth".into(),
            account: Some("spare".into()),
        }),
    )
    .await;
    let frames = rig.finished("pinned").await;
    let chosen = selection(&frames);
    assert_eq!(chosen["credential_id"], "oauth:anthropic:spare");
    assert_eq!(
        chosen["account_decision"],
        json!({ "conversation_key": session_affinity(&frames), "conversation_key_source": "session", "path": "routed", "admission_id": run_id, "decision_id": "acd-e2e", "routed_ref": routed_ref("acct-s", "oauth:anthropic:spare") })
    );
    let offered: Vec<Value> = rig.routing.requests.lock().unwrap()[pinned_mark..]
        .iter()
        .filter(|request| request["method"] == "route.account_for")
        .map(|request| request["params"]["candidates"]["accounts"].clone())
        .collect();
    assert_eq!(
        offered,
        [json!([{"account_id": "acct-s", "credential_id": "oauth:anthropic:spare"}])]
    );
    rig.reports(&run_id, &["admission_started", "attempt", "run_finished"])
        .await;

    // 4. A routing refusal refuses the send: typed, nothing written, nothing reported after.
    rig.routing.set(RoutingMode::Refuse {
        code: "account_pool_exhausted",
        retry_after_s: Some(60),
    });
    let conn = SubcConnection::connect(&rig.connection_file).await.unwrap();
    let route = conn
        .route_open_management_within(
            "broca",
            &rig.session("refused"),
            broca_subc::RouteOpenRetry::within(Duration::from_secs(10), Duration::from_millis(200)),
        )
        .await
        .unwrap();
    // Routing's requests for this send are the ones that arrive after this point. They are
    // picked out by position, not by recomputing the conversation key: the key hashes the
    // project root as broca received it, which the daemon normalised and the test cannot
    // spell the same way on every platform.
    let asked_before = rig.routing.requests.lock().unwrap().len();
    let reply = conn
        .route_request_terminal_with_deadline(
            &route,
            serde_json::to_vec(&json!({ "method": "session.send", "params": {
                "prompt": "hello",
                "model": { "provider": "anthropic", "model": MODEL },
                "tools": [],
                "send_id": "send-refused",
            }}))
            .unwrap(),
            SEND_REPLY_DEADLINE,
        )
        .await
        .unwrap();
    let error: Value = serde_json::from_slice(&reply.expect_err("refused")).unwrap();
    assert_eq!(error["code"], "account_limit_exhausted");
    assert_eq!(
        error["detail"],
        json!({
            "routing_code": "account_pool_exhausted",
            "class": "transient",
            "retry_after_s": 60,
            "retry_after_secs": 60.0,
            "decision_id": "acd-refused",
            "provider_code": "account_limit_exhausted",
            "routing_detail": {
                "code": "account_pool_exhausted", "retry_after_s": 60,
                "decision_id": "acd-refused", "exclusions": [],
            },
        })
    );
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        rig.frames("refused")
            .await
            .iter()
            .all(|frame| !matches!(frame.record, Record::RunStart(_))),
        "a refused admission writes no RunStarted"
    );
    let refused_admissions: Vec<String> = rig
        .routing
        .requests
        .lock()
        .unwrap()
        .iter()
        .skip(asked_before)
        .filter(|request| request["method"] == "route.account_for")
        .map(|request| {
            request["params"]["admission_id"]
                .as_str()
                .unwrap()
                .to_string()
        })
        .collect();
    assert_eq!(refused_admissions.len(), 1, "asked once");
    let refused: Vec<String> = rig
        .routing
        .for_admission(&refused_admissions[0])
        .into_iter()
        .map(|(method, ..)| method)
        .collect();
    assert_eq!(
        refused,
        ["route.account_for"],
        "nothing is reported for a refused admission"
    );

    // 5. Routing says every candidate needs a fresh login: the run is admitted on the configured
    // default account and paused for re-authentication; resending the same send_id (the vault
    // serves that credential) resumes it WITHOUT asking routing a second time. Routing's refusal
    // granted no admission, so the decision carries no admission id and the run is not reported.
    rig.routing.set(RoutingMode::AuthRequired);
    let client = rig.client("login").await;
    let login_mark = rig.routing.requests.lock().unwrap().len();
    let run_id = send(&client, "send-login", None).await;
    let frames = rig
        .wait_for("login", "pause", |record| {
            matches!(record, Record::Pause(_))
        })
        .await;
    assert_eq!(
        selection(&frames)["account_decision"],
        json!({ "conversation_key": session_affinity(&frames), "conversation_key_source": "session", "path": "auth_required", "decision_id": "acd-login" })
    );
    let paused = broca_test_support::wait_until("routing auth pause status", || async {
        let status = client.run_status(&run_id).await.unwrap();
        if matches!(status, broca_wire::RunStatusResponse::Paused { .. }) {
            Ok(status)
        } else {
            Err(format!("{status:?}"))
        }
    })
    .await;
    assert_eq!(
        serde_json::to_value(paused).unwrap()["auth"]["routing_code"],
        "auth_required"
    );
    rig.routing.set(RoutingMode::Choose {
        account_id: "acct-a",
        credential_id: "oauth:anthropic",
    });
    // The pause is durable before the session's actor has seen its run end; a retry sent in
    // between would join the still-active run instead of resuming it.
    broca_test_support::wait_until("paused session becomes idle", || async {
        let status = client.status().await;
        if matches!(status, Ok(broca_module::serve::StatusResponse::Idle)) {
            Ok(())
        } else {
            Err(format!("{status:?}"))
        }
    })
    .await;
    let resumed = send(&client, "send-login", None).await;
    assert_eq!(resumed, run_id);
    rig.finished("login").await;
    let reported = rig.reported_since(login_mark).await;
    assert!(
        reported.is_empty(),
        "a run admitted on a login refusal is never reported to routing: {reported:?}"
    );
    assert_eq!(
        rig.routing.account_for_count(&run_id),
        1,
        "a resume never asks routing again"
    );

    // 6. A crash mid-run, while the model call is in flight: the restarted module pauses the
    // run for the restart, sends again the model step the crash cut off, and reports the run's end once it
    // completes, without asking routing again. Unix only: the crash is a SIGKILL of the
    // daemon's broca child found with `pgrep -P`, and on Windows the daemon runs modules in a
    // job object that has no such child to signal.
    #[cfg(unix)]
    {
        rig.routing.set(RoutingMode::Choose {
            account_id: "acct-b",
            credential_id: "oauth:anthropic:acct-b",
        });
        rig.upstream
            .hold
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let client = rig.client("crash").await;
        let run_id = send(&client, "send-crash", None).await;
        rig.wait_held().await;
        let broca_pids = children(rig.daemon.id().unwrap());
        assert!(!broca_pids.is_empty(), "broca is supervised by the daemon");
        for pid in &broca_pids {
            let _ = std::process::Command::new("kill")
                .args(["-9", &pid.to_string()])
                .status();
        }
        rig.upstream
            .hold
            .store(false, std::sync::atomic::Ordering::SeqCst);
        // Reopening the session makes the restarted module pause the run the crash left in its
        // model step and continue it to its end.
        let reopened = rig.client("crash").await;
        let deadline = Instant::now() + Duration::from_secs(30);
        let frames = loop {
            let _ = reopened.status().await;
            let frames = rig.frames("crash").await;
            if frames
                .iter()
                .any(|frame| matches!(frame.record, Record::RunEnd(_)))
            {
                break frames;
            }
            assert!(
                Instant::now() < deadline,
                "the crashed run never ended: {frames:#?}"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        };
        let reports = rig
            .reports(&run_id, &["admission_started", "run_finished"])
            .await;
        let finished: Vec<_> = reports
            .iter()
            .filter(|(_, kind, _)| kind == "run_finished")
            .collect();
        assert_eq!(finished.len(), 1, "one report per terminal");
        assert_eq!(finished[0].2["terminal_reason"], "completed");
        assert!(
            frames.iter().any(|frame| matches!(
                &frame.record,
                Record::Pause(pause) if pause.reason == broca_protocol::PauseReason::Restart
            )),
            "the crash recovery pauses the run for the restart before continuing it: {frames:#?}"
        );
        assert_eq!(
            vec![event(&finished[0].2).1],
            seq_of(&frames, |r| matches!(r, Record::RunEnd(_)))
        );
        assert_eq!(
            rig.routing.account_for_count(&run_id),
            1,
            "the crash recovery never asks routing"
        );
    }

    // 6b. A retry of the same send after a vault re-list is the same admission. The first
    // attempt's chosen credential is not served (scoped not_found), so the send is refused
    // permanently and broca re-lists; the vault's listing has changed by then. The retry sends
    // the same admission with a different candidate list and digest, and routing gives it an
    // account instead of answering admission_conflict. While the model list's trust is checked, a
    // refused send also gives its admission back, so the retry asks under a second id of the run.
    rig.routing.set(RoutingMode::Choose {
        account_id: "acct-s",
        credential_id: "oauth:anthropic:spare",
    });
    rig.vault
        .not_found
        .lock()
        .unwrap()
        .insert("oauth:anthropic:spare".into());
    let lists_before = rig.vault.list_calls();
    // The vault changes its listing when it refuses the read, not before: broca also lists on
    // its own timer, and a timed listing between here and the first ask would otherwise hand
    // the first ask the new view too.
    rig.vault
        .relist_on_not_found
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let client = rig.client("relisted").await;
    let refused = session_client::send(&client, spec("send-relisted", None))
        .await
        .expect_err("the unserved credential refuses the first attempt");
    // A permanent refusal goes out as `account_selection_final`, as routing's own
    // `account_not_authorized` does.
    assert!(
        refused.to_string().contains("account_selection_final"),
        "{refused}"
    );
    broca_test_support::wait_until("vault re-list after not_found", || async {
        let calls = rig.vault.list_calls();
        (calls != lists_before)
            .then_some(())
            .ok_or_else(|| format!("list_calls={calls}, before={lists_before}"))
    })
    .await;
    rig.vault.not_found.lock().unwrap().clear();
    let run_id = send(&client, "send-relisted", None).await;
    let frames = rig.finished("relisted").await;
    let chosen = selection(&frames);
    assert_eq!(chosen["credential_id"], "oauth:anthropic:spare");
    let admission = chosen["account_decision"]["admission_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let mut admissions = vec![run_id.clone()];
    if broca_module_serve::catalog_trust::ENFORCED {
        assert_ne!(admission, run_id, "a released admission is not used again");
        assert!(
            broca_records::admission_id::is_of_run(&admission, &run_id),
            "{admission}"
        );
        // The run never started under the first id, so routing takes that account back by its
        // release. `run_finished` belongs to the second id alone.
        broca_test_support::wait_until("the unused account is released", || async {
            let seen = rig.routing.for_admission(&run_id);
            seen.iter()
                .any(|(method, ..)| method == ROUTE_ACCOUNT_RELEASE)
                .then_some(())
                .ok_or_else(|| format!("{seen:?}"))
        })
        .await;
        rig.reports(&admission, &["run_finished"]).await;
        let first = rig.routing.for_admission(&run_id);
        assert!(
            first.iter().all(|(_, kind, _)| kind != "run_finished"),
            "{first:?}"
        );
        admissions.push(admission.clone());
    } else {
        assert_eq!(admission, run_id, "the retry is the same admission");
    }
    assert_eq!(
        chosen["account_decision"],
        json!({ "conversation_key": session_affinity(&frames), "conversation_key_source": "session", "path": "routed", "admission_id": admission, "decision_id": "acd-e2e", "routed_ref": routed_ref("acct-s", "oauth:anthropic:spare") })
    );
    let asked: Vec<Value> = admissions
        .iter()
        .flat_map(|id| rig.routing.for_admission(id))
        .filter(|(method, ..)| method == "route.account_for")
        .map(|(_, _, params)| params)
        .collect();
    assert_eq!(asked.len(), 2, "the retry asked again");
    assert_ne!(
        asked[0]["candidates"], asked[1]["candidates"],
        "the re-list changed what the retry offered"
    );
    assert_eq!(asked[1]["candidates"]["view_digest"], "vault-view-relisted");
    assert_eq!(admission_identity(&asked[0]), admission_identity(&asked[1]));
    let not_found: Vec<_> = rig
        .routing
        .for_admission(&run_id)
        .into_iter()
        .filter(|(_, kind, _)| kind == "scoped_not_found")
        .collect();
    assert_eq!(not_found.len(), 1, "the refused attempt told routing once");
    assert_eq!(not_found[0].2["credential_id"], "oauth:anthropic:spare");
    assert_eq!(not_found[0].2["view_digest"], "vault-view-e2e");

    // 7. Routing gone: the send is refused routing_unavailable, transient, within the admission
    // budget, and nothing is written. broca does not take the configured default account.
    rig.routing_task.take().unwrap().abort();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let started = Instant::now();
    let (error, _) = rig
        .refused_send_with_deadline(
            "unreachable",
            "send-unreachable",
            broca_subc::connection::RESPONSE_TIMEOUT,
        )
        .await;
    assert!(
        started.elapsed() < Duration::from_secs(8),
        "the admission waited {:?}",
        started.elapsed()
    );
    assert_eq!(error["code"], "account_selection_refused", "{error}");
    assert_eq!(error["detail"]["class"], "transient", "{error}");
    let reason = error["detail"]["reason"].as_str().unwrap_or_default();
    assert!(
        matches!(reason, "unreachable" | "no_decision_within_budget"),
        "{error}"
    );
    let metrics = rig.broca_metrics().await;
    assert!(
        metrics["account_selection"][reason].as_u64() >= Some(1),
        "the {reason} counter: {metrics}"
    );

    let root = rig.root.clone();
    drop(rig);
    broca_test_support::remove_rig_dir(root);
}

/// Each way routing can fail to give a usable decision refuses the send as
/// `account_selection_refused`, class transient, with nothing written: the reply is compared byte
/// for byte with broca-wire's reference file for that reason, so the reference is what the
/// real serve path sends. broca never falls back to an account of its own choosing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn routing_unavailable_refuses_the_send_with_its_reference_reply() {
    let Some(rig) = Rig::start().await else {
        return;
    };
    let golden = |file: &str| {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../broca-wire/tests/golden")
            .join(file);
        std::fs::read(&path).unwrap_or_else(|error| panic!("read {}: {error}", path.display()))
    };
    for (mode, name, file, counter) in [
        (
            RoutingMode::MalformedReply,
            "unavailable-unreachable",
            "routing_unavailable.unreachable.json",
            "unreachable",
        ),
        (
            RoutingMode::Hang,
            "unavailable-budget",
            "routing_unavailable.no_decision_within_budget.json",
            "no_decision_within_budget",
        ),
        (
            // A credential broca never offers for an anthropic oauth send.
            RoutingMode::ChooseUnoffered {
                account_id: "acct-x",
                credential_id: "apikey:xai",
            },
            "unavailable-invalid-pick",
            "routing_unavailable.invalid_pick.json",
            "invalid_pick",
        ),
    ] {
        rig.routing.set(mode);
        let asked_before = rig.routing.requests.lock().unwrap().len();
        let (error, bytes) = rig.refused_send(name, &format!("send-{name}")).await;
        assert_eq!(
            String::from_utf8(bytes).unwrap(),
            String::from_utf8(golden(file)).unwrap(),
            "{name}: the serve path's reply is the reference reply"
        );
        assert_eq!(error["detail"]["class"], "transient");
        let asked: Vec<Value> = rig.routing.requests.lock().unwrap()[asked_before..]
            .iter()
            .filter(|request| request["method"] == "route.account_for")
            .cloned()
            .collect();
        assert_eq!(asked.len(), 1, "{name}: routing was asked once");
        let metrics = rig.broca_metrics().await;
        assert!(
            metrics["account_selection"][counter].as_u64() >= Some(1),
            "the {counter} counter: {metrics}"
        );
    }
    rig.routing.set(RoutingMode::Choose {
        account_id: "acct-a",
        credential_id: "oauth:anthropic",
    });

    let root = rig.root.clone();
    drop(rig);
    broca_test_support::remove_rig_dir(root);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn routing_refusals_keep_their_code_and_pool_limits_are_account_limits() {
    let Some(rig) = Rig::start().await else {
        return;
    };
    for (code, expected, class) in [
        (
            "no_eligible_account",
            "account_limit_exhausted",
            "transient",
        ),
        (
            "account_pool_reserve_limited",
            "account_limit_exhausted",
            "transient",
        ),
        (
            "account_pool_exhausted",
            "account_limit_exhausted",
            "transient",
        ),
        ("account_hold", "account_limit_exhausted", "transient"),
        (
            "account_quota_unknown",
            "account_limit_exhausted",
            "transient",
        ),
        // A routing code broca does not know is final until broca learns it, even with a wait.
        (
            "route_state_unavailable",
            "account_selection_final",
            "permanent",
        ),
    ] {
        rig.routing.set(RoutingMode::Refuse {
            code,
            retry_after_s: Some(1260),
        });
        let (error, _) = rig.refused_send(code, &format!("send-{code}")).await;
        assert_eq!(error["code"], expected, "{error}");
        assert_eq!(error["detail"]["class"], class);
        assert_eq!(error["detail"]["routing_code"], code);
        assert_eq!(
            error["detail"]["routing_detail"]["decision_id"],
            "acd-refused"
        );
        assert_eq!(error["detail"]["retry_after_secs"], 1260.0);
        assert!(!error.to_string().contains("unreachable"));
        assert!(!error.to_string().contains("could not be reached"));
    }
    let root = rig.root.clone();
    drop(rig);
    broca_test_support::remove_rig_dir(root);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn routing_hold_forms_preserve_end_times_without_writing() {
    let Some(rig) = Rig::start().await else {
        return;
    };
    let now_ms = || {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
    };
    for (name, detail, absolute_end, relative_seconds) in [
        (
            "hold-until",
            json!({"until_ms": 4_000_000_000_000_u64}),
            Some(4_000_000_000_000_u64),
            None,
        ),
        (
            "hold-until-wins",
            json!({"until_ms": 4_000_000_000_000_u64, "retry_after_s": 60,
                "reset_at": "not a date"}),
            Some(4_000_000_000_000_u64),
            None,
        ),
        ("hold-retry", json!({"retry_after_s": 60}), None, Some(60)),
        (
            "hold-retry-date",
            json!({"retry_after_s": 60, "reset_at": "2026-10-28T12:00:00Z"}),
            None,
            Some(60),
        ),
        (
            "hold-retry-invalid-date",
            json!({"retry_after_s": 60, "reset_at": "not a date"}),
            None,
            Some(60),
        ),
        (
            "hold-date-only",
            json!({"reset_at": "2026-10-28T12:00:00Z"}),
            None,
            None,
        ),
    ] {
        rig.routing.set(RoutingMode::Hold {
            detail: detail.clone(),
        });
        let asked_before = rig.routing.requests.lock().unwrap().len();
        let before = now_ms();
        let (error, _) = rig.refused_send(name, &format!("send-{name}")).await;
        let after = now_ms();
        assert_eq!(error["code"], "account_limit_exhausted", "{error}");
        let refused = &error["detail"];
        assert_eq!(refused["class"], "transient");
        assert_eq!(refused["routing_code"], "account_hold");
        assert_eq!(refused["provider_code"], "account_limit_exhausted");
        assert_eq!(refused["routing_detail"], detail);
        assert!(refused.get("resets_at_ms").is_none(), "{refused}");
        if let Some(end) = absolute_end {
            assert_eq!(refused["routing_detail"]["until_ms"], end);
            let wait = refused["retry_after_s"].as_u64().unwrap();
            assert!((end.saturating_sub(after).div_ceil(1000)
                ..=end.saturating_sub(before).div_ceil(1000))
                .contains(&wait));
            assert_eq!(refused["retry_after_secs"], wait as f64);
        } else if let Some(seconds) = relative_seconds {
            assert_eq!(refused["routing_detail"]["retry_after_s"], seconds);
            assert!(refused["routing_detail"].get("until_ms").is_none());
            assert_eq!(refused["retry_after_s"], seconds);
            assert_eq!(refused["retry_after_secs"], seconds as f64);
        } else {
            assert!(refused.get("retry_after_s").is_none());
            assert!(refused.get("retry_after_secs").is_none());
        }
        assert!(rig.frames(name).await.is_empty());
        let methods: Vec<String> = rig
            .routing
            .requests
            .lock()
            .unwrap()
            .iter()
            .skip(asked_before)
            .map(|request| request["method"].as_str().unwrap().to_owned())
            .filter(|method| method != "role.describe")
            .collect();
        assert_eq!(methods, ["route.account_for"]);
        assert!(rig.vault.scoped_reads().is_empty());
        assert!(rig.upstream.authorized_as.lock().unwrap().is_empty());
    }
    let root = rig.root.clone();
    drop(rig);
    broca_test_support::remove_rig_dir(root);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn account_selection_disabled_admits_the_send_on_the_static_credential() {
    let Some(rig) = Rig::start().await else {
        return;
    };
    rig.routing.set(RoutingMode::Refuse {
        code: "account_selection_disabled",
        retry_after_s: None,
    });
    let client = rig.client("selection-disabled").await;
    let mark = rig.routing.requests.lock().unwrap().len();
    let run_id = send(&client, "send-selection-disabled", None).await;
    let frames = rig.finished("selection-disabled").await;
    let chosen = selection(&frames);
    assert_eq!(chosen["credential_id"], "oauth:anthropic");
    assert_eq!(
        chosen["account_decision"],
        json!({
            "conversation_key": session_affinity(&frames),
            "conversation_key_source": "session",
            "path": "disabled",
            "decision_id": "acd-refused",
        })
    );
    assert_eq!(rig.routing.account_for_count(&run_id), 1);
    // Routing's refusal granted no admission, so broca reports nothing about the run.
    let reported = rig.reported_since(mark).await;
    assert!(
        reported.is_empty(),
        "a run admitted with selection disabled is never reported to routing: {reported:?}"
    );
    assert_eq!(
        rig.vault.scoped_reads().last().map(String::as_str),
        Some("oauth:anthropic")
    );
    assert_eq!(
        rig.upstream
            .authorized_as
            .lock()
            .unwrap()
            .last()
            .map(String::as_str),
        Some("oauth:anthropic"),
        "the admitted send uses the static account's token"
    );
    let root = rig.root.clone();
    drop(rig);
    broca_test_support::remove_rig_dir(root);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn account_not_authorized_refuses_permanently_without_pausing_or_writing() {
    let Some(rig) = Rig::start().await else {
        return;
    };
    rig.routing.set(RoutingMode::Refuse {
        code: "account_not_authorized",
        retry_after_s: Some(1260),
    });
    let (error, _) = rig
        .refused_send("not-authorized", "send-not-authorized")
        .await;
    assert_eq!(error["code"], "account_selection_final");
    assert_eq!(error["detail"]["class"], "permanent");
    assert_eq!(error["detail"]["routing_code"], "account_not_authorized");
    assert_eq!(
        error["detail"]["routing_detail"],
        json!({
            "code": "account_not_authorized",
            "retry_after_s": 1260,
            "decision_id": "acd-refused",
            "exclusions": [],
        })
    );
    assert!(rig.frames("not-authorized").await.is_empty());
    assert!(rig.vault.scoped_reads().is_empty());
    assert!(rig.upstream.authorized_as.lock().unwrap().is_empty());
    let root = rig.root.clone();
    drop(rig);
    broca_test_support::remove_rig_dir(root);
}

/// A routed run is admitted and stops before its first model step (its credential needs a
/// fresh login), broca is killed, and the resend of the same send resumes that run on exactly
/// the selection it froze: the vault's opaque credential id `work-claude`, read verbatim, and
/// the `oauth` method from the vault metadata, frozen beside it. The resume asks routing
/// nothing even though routing would now pick another account.
#[cfg(any(unix, windows))]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_routed_run_killed_before_its_first_step_resumes_on_its_frozen_selection() {
    let Some(rig) = Rig::start().await else {
        return;
    };
    rig.routing.set(RoutingMode::Choose {
        account_id: "acct-o",
        credential_id: "work-claude",
    });
    rig.vault
        .account_ids
        .lock()
        .unwrap()
        .insert("work-claude".into(), "acct-o".into());
    rig.vault
        .needs_reauth
        .lock()
        .unwrap()
        .insert("work-claude".into());
    let client = rig.client("frozen").await;
    let run_id = send(&client, "send-frozen", None).await;
    let frames = rig
        .wait_for("frozen", "pause", |record| {
            matches!(record, Record::Pause(_))
        })
        .await;
    assert!(
        !frames
            .iter()
            .any(|frame| matches!(frame.record, Record::StepStart(_))),
        "the run stopped before its first model step"
    );
    let frozen = selection(&frames);
    assert_eq!(frozen["credential_id"], "work-claude");
    assert_eq!(frozen["auth_method"], "oauth");
    assert_eq!(frozen["account_decision"]["path"], "routed");
    assert_eq!(rig.vault.scoped_reads(), ["work-claude"]);
    broca_test_support::wait_until("paused session becomes idle", || async {
        let status = client.status().await;
        if matches!(status, Ok(broca_module::serve::StatusResponse::Idle)) {
            Ok(())
        } else {
            Err(format!("{status:?}"))
        }
    })
    .await;
    drop(client);

    #[cfg(unix)]
    {
        let broca_pids = children(rig.daemon.id().unwrap());
        assert!(!broca_pids.is_empty(), "broca is supervised by the daemon");
        for pid in &broca_pids {
            let _ = std::process::Command::new("kill")
                .args(["-9", &pid.to_string()])
                .status();
        }
    }
    #[cfg(windows)]
    let old = {
        let broca = super::windows_supervisor::live_child(
            &rig.daemon,
            &rig.root.join("data-home"),
            "broca",
        )
        .expect("the rig supervises a live broca");
        broca.force_stop().unwrap();
        broca
    };
    // The login is repaired, and routing would now choose another account for a new admission.
    rig.vault.needs_reauth.lock().unwrap().clear();
    rig.routing.set(RoutingMode::Choose {
        account_id: "acct-b",
        credential_id: "oauth:anthropic:acct-b",
    });

    #[cfg(windows)]
    super::windows_supervisor::wait_for_replacement(
        &rig.daemon,
        &rig.root.join("data-home"),
        "broca",
        old.stamp(),
    )
    .await;
    let reopened = rig.client("frozen").await;
    let resumed = send(&reopened, "send-frozen", None).await;
    assert_eq!(resumed, run_id, "the resend resumes the admitted run");
    let frames = rig.finished("frozen").await;
    assert_eq!(
        seq_of(&frames, |record| matches!(record, Record::RunStart(_))).len(),
        1,
        "one admission"
    );
    assert_eq!(
        selection(&frames),
        frozen,
        "the frozen selection is unchanged"
    );
    for frame in &frames {
        if let Record::AuthRefrozen(refrozen) = &frame.record {
            let auth_selection: broca_records::record::AuthSelection =
                serde_json::from_value(serde_json::to_value(&refrozen.auth_selection).unwrap())
                    .unwrap();
            assert_eq!(auth_selection.credential_id, "work-claude");
            assert_eq!(auth_selection.auth_method.as_deref(), Some("oauth"));
        }
    }
    // The admission reads the credential once. On reopen the paused run's sign-in check and
    // its resumed step read it again; every read names the frozen id.
    let reads = rig.vault.scoped_reads();
    assert!(
        reads.len() >= 2 && reads.iter().all(|read| read == "work-claude"),
        "the resume read the frozen vault id verbatim, and nothing else: {reads:?}"
    );
    assert_eq!(
        rig.upstream
            .authorized_as
            .lock()
            .unwrap()
            .last()
            .map(String::as_str),
        Some("work-claude"),
        "the provider was called with the frozen credential's token"
    );
    assert_eq!(
        rig.routing.account_for_count(&run_id),
        1,
        "a resume never asks routing again"
    );

    let root = rig.root.clone();
    drop(rig);
    broca_test_support::remove_rig_dir(root);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn caller_conversation_key_reaches_routing_and_retry_identity() {
    let Some(rig) = Rig::start().await else {
        return;
    };
    rig.routing.set(RoutingMode::Choose {
        account_id: "acct-b",
        credential_id: "oauth:anthropic:acct-b",
    });
    let extra = json!({"conversation_key": "consult:42:subject:phase"});
    let first = rig.raw_send("keyed", "turn", extra.clone()).await.unwrap();
    let id = first["run_id"].as_str().unwrap();
    let frames = rig.finished_run("keyed", id).await;
    let client = rig.client("keyed").await;
    broca_test_support::wait_until("finished keyed run becomes idle", || async {
        let status = client.status().await;
        if matches!(status, Ok(broca_module::serve::StatusResponse::Idle)) {
            Ok(())
        } else {
            Err(format!("{status:?}"))
        }
    })
    .await;
    rig.assert_affinity(id, "consult:42:subject:phase");
    assert_eq!(
        selection(&frames)["account_decision"]["conversation_key_source"],
        "caller"
    );
    // Later episodes need the raw affinity in the log, not just its source or a digest.
    assert_eq!(
        selection(&frames)["account_decision"]["conversation_key"],
        "consult:42:subject:phase"
    );
    let before = rig.wal_bytes("keyed").await;
    let replay = rig.raw_send("keyed", "turn", extra).await.unwrap();
    assert_eq!(replay["state"], "finished");
    assert_eq!(replay["run_id"], id);
    let refusal = rig
        .raw_send(
            "keyed",
            "turn",
            json!({"conversation_key": "consult:43:subject:phase"}),
        )
        .await
        .unwrap_err();
    assert_eq!(refusal["code"], "send_id_reuse");
    assert_eq!(refusal["detail"]["field"], "conversation_key");
    assert_eq!(rig.wal_bytes("keyed").await, before);
    assert_eq!(rig.routing.account_for_count(id), 1);
}

/// Both executors freeze the same account selection for caller affinity, its inheritance and
/// the session-derived fallback. The store is plain only so the fixture needs no deployment key.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn store_and_wal_freeze_the_same_auth_selection_for_conversation_keys() {
    let Some(today) = Rig::start().await else {
        return;
    };
    let Some(store) = Rig::start_with(json!({"session_storage":{"encryption":"off"}})).await else {
        return;
    };
    let plain = broca_session_store::keys::DeploymentKey::unloaded(1);
    for rig in [&today, &store] {
        rig.routing.set(RoutingMode::Choose {
            account_id: "acct-b",
            credential_id: "oauth:anthropic:acct-b",
        });
    }
    for name in ["affinity-differential", "derived-differential"] {
        let identity = store.served_identity(name).await;
        assert_eq!(identity, today.served_identity(name).await);
        store.create_held(&identity, &plain).await;
    }
    for (name, send_id, extra, source) in [
        (
            "affinity-differential",
            "caller",
            json!({"conversation_key":"consult:differential"}),
            "caller",
        ),
        ("affinity-differential", "inherited", json!({}), "inherited"),
        ("derived-differential", "derived", json!({}), "session"),
    ] {
        let mut frozen = Vec::new();
        for (on_store, rig) in [(false, &today), (true, &store)] {
            let client = rig.client(name).await;
            broca_test_support::wait_until(&format!("idle before {name}/{send_id}"), || async {
                let status = client.status().await;
                if matches!(status, Ok(broca_module::serve::StatusResponse::Idle)) {
                    Ok(())
                } else {
                    Err(format!("{status:?}"))
                }
            })
            .await;
            let sent = rig.raw_send(name, send_id, extra.clone()).await.unwrap();
            let id = sent["run_id"].as_str().unwrap();
            broca_test_support::wait_until(&format!("finished {name}/{send_id}"), || async {
                let status = client.status().await;
                if matches!(status, Ok(broca_module::serve::StatusResponse::Idle)) {
                    Ok(())
                } else {
                    Err(format!("{status:?}"))
                }
            })
            .await;
            let identity = rig.served_identity(name).await;
            let mut selection = if on_store {
                let session = broca_session_store::session::Session::view(
                    broca_session_store::backend::LocalBackend::new(
                        rig.state_root.join(broca_records::SESSION_STORAGE_DIR),
                    ),
                    broca_session_store::backend::SessionAddr(broca_core::session_addr(&identity)),
                    &broca_session_store::head::SessionTriple {
                        project_root: identity.project_root.display().to_string(),
                        harness: identity.harness.clone(),
                        session: identity.session.clone(),
                    },
                    &plain,
                )
                .await
                .unwrap();
                session
                    .find_run_start(id)
                    .await
                    .unwrap()
                    .unwrap()
                    .auth_selection
                    .unwrap()
            } else {
                rig.finished_run(name, id)
                    .await
                    .iter()
                    .find_map(|frame| match &frame.record {
                        Record::RunStart(start) if start.run_id == id => {
                            Some(serde_json::to_value(auth_of(start).unwrap()).unwrap())
                        }
                        _ => None,
                    })
                    .unwrap()
            };
            let expected = if source == "session" {
                broca_module_serve::account_routing::conversation_key(&identity)
            } else {
                "consult:differential".into()
            };
            rig.assert_affinity(id, &expected);
            assert_eq!(selection["account_decision"]["conversation_key"], expected);
            assert_eq!(
                selection["account_decision"]["conversation_key_source"],
                source
            );
            // Admission ids belong to individual runs. Check that binding before normalizing
            // only this field; credential, vault request and the rest of the decision must agree.
            assert_eq!(selection["account_decision"]["admission_id"], id);
            selection["account_decision"]["admission_id"] = json!("@RUN@");
            frozen.push(selection);
        }
        assert_eq!(
            frozen[1], frozen[0],
            "{name}/{send_id}: frozen auth selections differ"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn malformed_conversation_keys_are_refused_without_wal_writes() {
    let Some(rig) = Rig::start().await else {
        return;
    };
    rig.routing.set(RoutingMode::Choose {
        account_id: "acct-b",
        credential_id: "oauth:anthropic:acct-b",
    });
    for key in [
        json!(""),
        json!("x".repeat(257)),
        json!("a b"),
        json!("a\n"),
        json!("é"),
        json!(42),
        Value::Null,
    ] {
        let before = rig.wal_bytes("invalid-key").await;
        let refusal = rig
            .raw_send("invalid-key", "turn", json!({"conversation_key": key}))
            .await
            .unwrap_err();
        assert_eq!(
            refusal,
            serde_json::from_str::<Value>(include_str!(
                "../../../broca-wire/tests/golden/invalid_params.conversation_key.json"
            ))
            .unwrap()
        );
        assert_eq!(refusal["code"], "invalid_params", "{refusal}");
        assert_eq!(refusal["detail"]["field"], "conversation_key", "{refusal}");
        assert_eq!(rig.wal_bytes("invalid-key").await, before);
    }
    assert!(
        rig.routing.requests.lock().unwrap().is_empty(),
        "refused before routing"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_conversation_key_survives_drain_and_crash_before_drain() {
    let Some(rig) = Rig::start().await else {
        return;
    };
    rig.routing.set(RoutingMode::Choose {
        account_id: "acct-b",
        credential_id: "oauth:anthropic:acct-b",
    });
    for crash in [false, true] {
        let name = if crash {
            "queue-crash-key"
        } else {
            "queue-live-key"
        };
        rig.upstream
            .held
            .store(0, std::sync::atomic::Ordering::SeqCst);
        rig.upstream
            .hold
            .store(true, std::sync::atomic::Ordering::SeqCst);
        // Every request this test waits on goes through `expect_ok`/`expect_refused`, so a
        // refusal is reported with its class, code and reason and the rig's failure dump.
        let _client = rig.client(name).await;
        let active = rig
            .expect_ok(
                name,
                "the active send",
                rig.raw_send(name, "active", json!({})).await,
            )
            .await;
        let active = active["run_id"]
            .as_str()
            .unwrap_or_else(|| panic!("the active send names its run: {active}"))
            .to_owned();
        rig.wait_held().await;
        let queued = rig
            .expect_ok(
                name,
                "the queued send",
                rig.raw_send(
                    name,
                    "queued",
                    json!({"conversation_key": "consult:queue:phase"}),
                )
                .await,
            )
            .await;
        assert_eq!(queued["state"], "pending");
        let before = rig.wal_bytes(name).await;
        assert_eq!(
            rig.expect_ok(
                name,
                "the queued send's retry",
                rig.raw_send(
                    name,
                    "queued",
                    json!({"conversation_key": "consult:queue:phase"})
                )
                .await,
            )
            .await,
            queued
        );
        let reuse = rig
            .expect_refused(
                name,
                "the queued send id with another key",
                rig.raw_send(
                    name,
                    "queued",
                    json!({"conversation_key": "consult:other:phase"}),
                )
                .await,
            )
            .await;
        assert_eq!(reuse["code"], "send_id_reuse");
        assert_eq!(reuse["detail"]["field"], "conversation_key");
        assert_eq!(rig.wal_bytes(name).await, before);
        let id = queued["submission_id"]
            .as_str()
            .unwrap()
            .strip_prefix("sub-")
            .unwrap();
        let frames = rig.frames(name).await;
        assert!(frames
            .iter()
            .any(|f| matches!(&f.record, Record::QueuedSend(_))));
        assert!(!frames
            .iter()
            .any(|f| matches!(&f.record, Record::RunStart(start) if start.run_id == id)));
        // The crash leg kills the daemon's broca child with `kill -9`, which Windows does not
        // have; there the daemon runs modules in a job object.
        if crash && cfg!(not(unix)) {
            continue;
        }
        if crash {
            #[cfg(unix)]
            {
                let pids = children(rig.daemon.id().unwrap());
                assert!(!pids.is_empty());
                for pid in pids {
                    assert!(std::process::Command::new("kill")
                        .args(["-9", &pid.to_string()])
                        .status()
                        .unwrap()
                        .success());
                }
            }
            rig.upstream
                .hold
                .store(false, std::sync::atomic::Ordering::SeqCst);
            let _reopened = rig.client(name).await;
            rig.settled_status(name).await;
        } else {
            rig.upstream
                .hold
                .store(false, std::sync::atomic::Ordering::SeqCst);
            rig.expect_ok(
                name,
                "run.cancel of the active run",
                rig.raw_request(name, "run.cancel", json!({"run_id": active}))
                    .await,
            )
            .await;
        }
        let frames = rig.finished_run(name, id).await;
        rig.assert_affinity(id, "consult:queue:phase");
        let auth = frames
            .iter()
            .find_map(|f| match &f.record {
                Record::RunStart(start) if start.run_id == id => auth_of(start),
                _ => None,
            })
            .unwrap();
        assert_eq!(
            auth.account_decision
                .as_ref()
                .unwrap()
                .conversation_key_source,
            Some(broca_records::record::ConversationKeySource::Caller)
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn steer_ignores_conversation_key_and_interrupt_uses_its_own() {
    let Some(rig) = Rig::start().await else {
        return;
    };
    rig.routing.set(RoutingMode::Choose {
        account_id: "acct-b",
        credential_id: "oauth:anthropic:acct-b",
    });
    rig.upstream
        .hold
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let client = rig.client("modes-key").await;
    let active = send(&client, "active", None).await;
    rig.wait_held().await;
    let steered = rig
        .raw_send(
            "modes-key",
            "steer",
            json!({"delivery": "steer", "conversation_key": "consult:steer:ignored"}),
        )
        .await
        .unwrap();
    assert_eq!(steered["state"], "active");
    assert_eq!(steered["run_id"], active);
    assert_eq!(
        rig.routing
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r["method"] == "route.account_for")
            .count(),
        1
    );
    // The running run kept its session-derived affinity. The test cannot recompute that key,
    // because it hashes the project root as the daemon normalised it, so it checks the key is
    // the session-derived kind and not the caller's.
    let session_key = rig.affinity(&active);
    assert!(
        session_key.starts_with("broca-session:"),
        "the running run's affinity is session-derived: {session_key}"
    );
    rig.upstream
        .hold
        .store(false, std::sync::atomic::Ordering::SeqCst);
    let interrupt = rig
        .raw_send(
            "modes-key",
            "interrupt",
            json!({"delivery": "interrupt", "conversation_key": "consult:interrupt:phase"}),
        )
        .await
        .unwrap();
    let id = interrupt["submission_id"]
        .as_str()
        .unwrap()
        .strip_prefix("sub-")
        .unwrap();
    rig.finished_run("modes-key", id).await;
    rig.assert_affinity(id, "consult:interrupt:phase");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn later_send_inherits_conversation_key_after_restart() {
    let Some(rig) = Rig::start().await else {
        return;
    };
    rig.routing.set(RoutingMode::Choose {
        account_id: "acct-b",
        credential_id: "oauth:anthropic:acct-b",
    });
    let name = "inherit-affinity";
    for (send_id, key, expected, source) in [
        (
            "first",
            Some("consult:inherit"),
            "consult:inherit",
            broca_records::record::ConversationKeySource::Caller,
        ),
        (
            "second",
            None,
            "consult:inherit",
            broca_records::record::ConversationKeySource::Inherited,
        ),
        (
            "override",
            Some("consult:override"),
            "consult:override",
            broca_records::record::ConversationKeySource::Caller,
        ),
    ] {
        // A durable terminal precedes the actor's idle transition; wait for admission readiness
        // so the next send starts an episode instead of joining the pending queue.
        let client = rig.client(name).await;
        broca_test_support::wait_until(&format!("session idle before {send_id}"), || async {
            let status = client.status().await;
            if matches!(status, Ok(broca_module::serve::StatusResponse::Idle)) {
                Ok(())
            } else {
                Err(format!("{status:?}"))
            }
        })
        .await;
        let extra = key
            .map(|key| json!({"conversation_key": key}))
            .unwrap_or_else(|| json!({}));
        let sent = rig.raw_send(name, send_id, extra).await.unwrap();
        let id = sent["run_id"]
            .as_str()
            .unwrap_or_else(|| panic!("expected an admitted episode for {send_id}: {sent}"));
        let frames = rig.finished_run(name, id).await;
        rig.assert_affinity(id, expected);
        let decision = frames
            .iter()
            .find_map(|frame| match &frame.record {
                Record::RunStart(start) if start.run_id == id => {
                    auth_of(start).and_then(|auth| auth.account_decision)
                }
                _ => None,
            })
            .unwrap();
        assert_eq!(decision.conversation_key_source.as_ref(), Some(&source));
        assert_eq!(decision.conversation_key.as_deref(), Some(expected));
        if send_id == "first" {
            // Restart the module after a finished episode to force affinity recovery from disk.
            #[cfg(unix)]
            for pid in children(rig.daemon.id().unwrap()) {
                assert!(std::process::Command::new("kill")
                    .args(["-9", &pid.to_string()])
                    .status()
                    .unwrap()
                    .success());
            }
            rig.client(name).await.status().await.unwrap();
        }
    }
    let client = rig.client("first-derived").await;
    let id = send(&client, "first", None).await;
    rig.finished_run("first-derived", &id).await;
    assert!(rig.affinity(&id).starts_with("broca-session:"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn paused_auth_routed_status_matches_golden_through_real_serve() {
    let Some(rig) = Rig::start().await else {
        return;
    };
    rig.routing.set(RoutingMode::Choose {
        account_id: "acct-b",
        credential_id: "oauth:anthropic:acct-b",
    });
    rig.upstream
        .reject_auth
        .store(true, std::sync::atomic::Ordering::SeqCst);
    rig.vault
        .account_ids
        .lock()
        .unwrap()
        .insert("oauth:anthropic:acct-b".into(), "acct-b".into());
    let client = rig.client("paused-auth-routed").await;
    let run_id = send(&client, "send-paused-auth-routed", None).await;
    let frames = rig
        .wait_for("paused-auth-routed", "auth pause", |record| {
            matches!(
                record,
                Record::Pause(pause) if pause.reason == broca_protocol::PauseReason::AuthRequired
            )
        })
        .await;
    assert_eq!(selection(&frames)["account_decision"]["path"], "routed");
    assert_eq!(selection(&frames)["account_ref"], "acct-b");
    assert_eq!(
        rig.upstream
            .authorized_as
            .lock()
            .unwrap()
            .last()
            .map(String::as_str),
        Some("oauth:anthropic:acct-b")
    );
    let status = broca_test_support::wait_until(
        "paused_auth_routed_status_matches_golden_through_real_serve: run status",
        || async {
            let status = client.run_status(&run_id).await.unwrap();
            if matches!(status, broca_wire::RunStatusResponse::Paused { .. }) {
                Ok(status)
            } else {
                Err(format!("{status:?}"))
            }
        },
    )
    .await;
    let bytes = serde_json::to_vec(&status).unwrap();
    use sha2::{Digest, Sha256};
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../broca-wire/tests/golden/run_status.paused_auth_routed.json");
    if std::env::var_os("BROCA_UPDATE_GOLDEN").is_some() {
        std::fs::write(&path, &bytes).unwrap();
    }
    let golden = std::fs::read(&path).expect("generate the routed auth golden through real serve");
    assert_eq!(
        format!("{:x}", Sha256::digest(&golden)),
        "1e94f0ff4f4da6bc39f1758fc87e004494dd94c423aae6273a6c8c8beeb06953"
    );
    assert_eq!(
        usage_compat::legacy_bytes(&without_awaits(&bytes, &golden), &golden),
        golden
    );
    let value = serde_json::to_value(status).unwrap();
    assert_eq!(value["auth"]["credential_id"], "oauth:anthropic:acct-b");
    assert_eq!(value["auth"]["account_ref"], "acct-b");
    assert_eq!(value["auth"]["path"], "routed");
}

/// A provider ceiling cuts one call, not the run. The second provider response is a normal answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn output_ceiling_refuses_the_incomplete_call_and_continues_through_real_serve() {
    let rig = Rig::start()
        .await
        .expect("the output-ceiling test requires the real daemon");
    rig.upstream
        .output_ceiling
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let client = rig.client("output-ceiling").await;
    let run_id = send(&client, "send-output-ceiling", None).await;
    let frames = rig.finished("output-ceiling").await;
    assert_eq!(
        frames
            .iter()
            .filter(|frame| matches!(frame.record, Record::Attempt(_)))
            .count(),
        2
    );
    assert_eq!(rig.upstream.authorized_as.lock().unwrap().len(), 2);
    assert!(!frames
        .iter()
        .any(|frame| matches!(frame.record, Record::ToolIntent(_))));
    assert!(frames.iter().any(|frame| matches!(&frame.record, Record::ToolOutcome(outcome)
        if outcome.tool_call_id.0 == "tool_1" && outcome.reason.as_deref() == Some("arguments_incomplete")
    )));
    let status =
        broca_test_support::wait_until("the run continues after refusing the cut call", || async {
            let status = client.run_status(&run_id).await.unwrap();
            if matches!(status, broca_wire::RunStatusResponse::Active { .. }) {
                Err(format!("{status:?}"))
            } else {
                Ok(status)
            }
        })
        .await;
    assert!(
        matches!(status, broca_wire::RunStatusResponse::Completed { .. }),
        "{status:?}"
    );
}

/// Regenerate only from the daemon's real reply with BROCA_UPDATE_GOLDEN=1.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn context_overflow_anthropic_status_matches_golden_through_real_serve() {
    let rig = Rig::start()
        .await
        .expect("the context-overflow golden requires the real daemon");
    rig.upstream
        .context_overflow
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let client = rig.client("context-overflow").await;
    let run_id = send(&client, "send-context-overflow", None).await;
    let frames = rig.finished("context-overflow").await;
    assert_eq!(
        frames
            .iter()
            .filter(|frame| matches!(frame.record, Record::Attempt(_)))
            .count(),
        1
    );
    assert_eq!(rig.upstream.authorized_as.lock().unwrap().len(), 1);
    let status = broca_test_support::wait_until(
        "context_overflow_anthropic_status_matches_golden_through_real_serve: run status",
        || async {
            let status = client.run_status(&run_id).await.unwrap();
            if matches!(status, broca_wire::RunStatusResponse::Error { .. }) {
                Ok(status)
            } else {
                Err(format!("{status:?}"))
            }
        },
    )
    .await;
    let value = serde_json::to_value(&status).unwrap();
    assert_eq!(value["state"], "error");
    assert_eq!(value["error"]["class"], "context_overflow");
    assert_eq!(value["error"]["provider_code"], "context_length_exceeded");
    assert_eq!(value["error"]["status"], 400);
    assert_eq!(value["retries_used"], 0);
    let bytes = serde_json::to_vec(&status).unwrap();
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../broca-wire/tests/golden/run_status.context_overflow_anthropic.json");
    if std::env::var_os("BROCA_UPDATE_GOLDEN").is_some() {
        std::fs::write(&path, &bytes).unwrap();
    }
    let golden = std::fs::read(&path)
        .expect("generate the context-overflow golden through the real serve path");
    assert_eq!(
        usage_compat::legacy_bytes(&without_awaits(&bytes, &golden), &golden),
        golden
    );
}

/// Regenerate only from the daemon's real reply with BROCA_UPDATE_GOLDEN=1.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn billing_exhausted_xai_status_matches_golden_through_real_serve() {
    vault_listing::billing_exhausted_xai_status().await;
}

/// The fake OpenAI upstream answers [`OPENAI_INVALID_SCHEMA_BODY`], a RECONSTRUCTED body: the
/// status, `error.type`, `error.code` and `error.param` of a production refusal, with message
/// text written for the test. Regenerate only from the daemon's real reply with
/// BROCA_UPDATE_GOLDEN=1.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn request_invalid_openai_status_matches_golden_through_real_serve() {
    let rig = Rig::start_with_vault(|vault| vault.openai_apikey_provider_id = Some("openai"))
        .await
        .expect("the request-invalid golden requires the real daemon");
    rig.upstream
        .request_invalid_openai
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let client = rig.client("request-invalid-openai").await;
    let mut openai_spec = spec("send-request-invalid-openai", None);
    openai_spec.provider = "openai";
    openai_spec.model = "gpt-5.5";
    let run_id = match session_client::send(&client, openai_spec)
        .await
        .expect("send")
    {
        SendOutcome::Active { run_id } | SendOutcome::Finished { run_id, .. } => run_id,
        other => panic!("unexpected send outcome {other:?}"),
    };
    let frames = rig.finished("request-invalid-openai").await;
    // One provider call: a request the provider refused as invalid is never re-sent.
    assert_eq!(
        frames
            .iter()
            .filter(|frame| matches!(frame.record, Record::Attempt(_)))
            .count(),
        1
    );
    assert_eq!(
        rig.upstream.authorized_as.lock().unwrap().as_slice(),
        ["apikey:openai"]
    );
    let status = broca_test_support::wait_until(
        "request_invalid_openai_status_matches_golden_through_real_serve: run status",
        || async {
            let status = client.run_status(&run_id).await.unwrap();
            if matches!(status, broca_wire::RunStatusResponse::Error { .. }) {
                Ok(status)
            } else {
                Err(format!("{status:?}"))
            }
        },
    )
    .await;
    let value = serde_json::to_value(&status).unwrap();
    assert_eq!(value["state"], "error");
    assert_eq!(value["error"]["class"], "permanent");
    assert_eq!(value["error"]["provider_code"], "request_invalid");
    assert_eq!(value["error"]["provider_subcode"], "invalid_json_schema");
    assert_eq!(value["error"]["status"], 400);
    // Not a credential's fault, so the run names no credential.
    assert!(value["error"].get("credential_id").is_none());
    assert_eq!(value["retries_used"], 0);
    let bytes = serde_json::to_vec(&status).unwrap();
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../broca-wire/tests/golden/run_status.request_invalid_openai.json");
    if std::env::var_os("BROCA_UPDATE_GOLDEN").is_some() {
        std::fs::write(&path, &bytes).unwrap();
    }
    let golden = std::fs::read(&path)
        .expect("generate the request-invalid golden through the real serve path");
    assert_eq!(
        usage_compat::legacy_bytes(&without_awaits(&bytes, &golden), &golden),
        golden
    );
}

/// An OpenRouter request its credit cannot pay for ends the run `credit_insufficient` after one
/// attempt, naming the key in `credential_id` and the affordable `max_tokens`. The upstream answers
/// [`OPENROUTER_CREDIT_402_BODY`], reconstructed from a production refusal.
/// Regenerate only from the daemon's real reply with BROCA_UPDATE_GOLDEN=1.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn credit_insufficient_openrouter_status_matches_golden_through_real_serve() {
    let rig = Rig::start_with_vault(|vault| vault.openrouter_listed = true)
        .await
        .expect("the credit-insufficient golden requires the real daemon");
    rig.upstream
        .credit_insufficient_openrouter
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let client = rig.client("credit-insufficient-openrouter").await;
    let mut openrouter_spec = spec("send-credit-insufficient-openrouter", None);
    openrouter_spec.provider = "openrouter";
    openrouter_spec.model = "openai/gpt-4.1";
    let run_id = match session_client::send(&client, openrouter_spec)
        .await
        .expect("send")
    {
        SendOutcome::Active { run_id } | SendOutcome::Finished { run_id, .. } => run_id,
        other => panic!("unexpected send outcome {other:?}"),
    };
    let frames = rig.finished("credit-insufficient-openrouter").await;
    assert_eq!(
        frames
            .iter()
            .filter(|frame| matches!(frame.record, Record::Attempt(_)))
            .count(),
        1,
        "an unaffordable request is never re-sent within the run"
    );
    assert!(rig
        .upstream
        .authorized_as
        .lock()
        .unwrap()
        .iter()
        .all(|id| id == "apikey:openrouter"));
    let status = broca_test_support::wait_until(
        "credit_insufficient_openrouter_status_matches_golden_through_real_serve: run status",
        || async {
            let status = client.run_status(&run_id).await.unwrap();
            if matches!(status, broca_wire::RunStatusResponse::Error { .. }) {
                Ok(status)
            } else {
                Err(format!("{status:?}"))
            }
        },
    )
    .await;
    let value = serde_json::to_value(&status).unwrap();
    assert_eq!(value["state"], "error");
    assert_eq!(value["error"]["class"], "permanent");
    assert_eq!(value["error"]["provider_code"], "credit_insufficient");
    assert_eq!(value["error"]["status"], 402);
    assert_eq!(value["error"]["credential_id"], "apikey:openrouter");
    assert_eq!(value["error"]["affordable_max_tokens"], 41250);
    assert!(value["error"].get("resets_at_ms").is_none());
    assert_eq!(value["retries_used"], 0);
    // An unaffordable request says nothing about whether the key is valid.
    assert!(
        vault_writes(&rig).is_empty(),
        "a credential-scoped refusal is never reported to the vault: {:?}",
        vault_writes(&rig)
    );
    assert_golden_file(
        &serde_json::to_vec(&status).unwrap(),
        "run_status.credit_insufficient_openrouter.json",
    );
}

/// The vault calls other than reads: credential list/get and the inventory watch
/// (`auth.watch_scoped`), which the daemon opens to follow each sign-in's charge basis.
fn vault_writes(rig: &Rig) -> Vec<String> {
    rig.vault
        .requests
        .lock()
        .unwrap()
        .iter()
        .map(|(method, _)| method.clone())
        .filter(|method| {
            !(method.starts_with("credential.list")
                || method.starts_with("credential.get")
                || method == "auth.watch_scoped")
        })
        .collect()
}

/// Send on the labelled Anthropic API key `apikey:anthropic:work`, pinned the way routing pins a
/// pooled key, and return the run's terminal `run.status` once it reports an error.
async fn pinned_anthropic_apikey_error_status(rig: &Rig, name: &str) -> (Value, Vec<u8>) {
    let client = rig.client(name).await;
    let run_id = send(
        &client,
        &format!("send-{name}"),
        Some(broca_wire::AuthParams {
            pool: None,
            credential_id: None,
            method: "apikey".into(),
            account: Some("work".into()),
        }),
    )
    .await;
    let frames = rig.finished(name).await;
    assert_eq!(
        selection(&frames)["credential_id"],
        "apikey:anthropic:work",
        "the run froze the pinned key"
    );
    assert!(
        rig.upstream
            .authorized_as
            .lock()
            .unwrap()
            .iter()
            .all(|id| id == "apikey:anthropic:work"),
        "every provider call carried the pinned key"
    );
    let status = broca_test_support::wait_until(
        "pinned_anthropic_apikey_error_status: run status",
        || async {
            let status = client.run_status(&run_id).await.unwrap();
            if matches!(status, broca_wire::RunStatusResponse::Error { .. }) {
                Ok(status)
            } else {
                Err(format!("{status:?}"))
            }
        },
    )
    .await;
    // Neither the out-of-credit 400 nor the rate-limit 429 says the key itself is invalid, so the
    // daemon must not report it to the vault: the only vault calls are credential list/get reads.
    assert!(
        vault_writes(rig).is_empty(),
        "a credential-scoped refusal is never reported to the vault: {:?}",
        vault_writes(rig)
    );
    (
        serde_json::to_value(&status).unwrap(),
        serde_json::to_vec(&status).unwrap(),
    )
}

fn assert_golden_file(bytes: &[u8], file: &str) {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../broca-wire/tests/golden")
        .join(file);
    if std::env::var_os("BROCA_UPDATE_GOLDEN").is_some() {
        std::fs::write(&path, bytes).unwrap();
    }
    let golden = std::fs::read(&path)
        .unwrap_or_else(|_| panic!("generate {file} through the real serve path"));
    assert_eq!(
        usage_compat::legacy_bytes(&without_awaits(bytes, &golden), &golden),
        golden
    );
}

/// `bytes` without its `awaits` member when `golden` predates it. `awaits` (llm-runner 0.8.45)
/// carries the run's own wall times, so these goldens pin every other byte and leave its values
/// to the awaits reader samples. Every other byte keeps its exact spelling.
fn without_awaits(bytes: &[u8], golden: &[u8]) -> Vec<u8> {
    #[derive(serde::Deserialize)]
    struct Body<'a> {
        #[serde(borrow)]
        awaits: Option<&'a serde_json::value::RawValue>,
    }
    let golden: Body<'_> = serde_json::from_slice(golden).unwrap();
    if golden.awaits.is_some() {
        return bytes.to_vec();
    }
    let body: Body<'_> = serde_json::from_slice(bytes).unwrap();
    let Some(awaits) = body.awaits else {
        return bytes.to_vec();
    };
    let text = std::str::from_utf8(bytes).unwrap();
    let member = format!(",\"awaits\":{}", awaits.get());
    assert_eq!(text.matches(&member).count(), 1, "{text}");
    text.replacen(&member, "", 1).into_bytes()
}

/// An Anthropic API key out of credit ends the run `billing_exhausted` after one attempt, naming
/// the key in `credential_id` (an API key has no `account_ref`). The upstream answers
/// [`ANTHROPIC_CREDIT_BALANCE_BODY`], Anthropic's public shape and not a captured refusal.
/// Regenerate only from the daemon's real reply with BROCA_UPDATE_GOLDEN=1.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn billing_exhausted_anthropic_apikey_status_matches_golden_through_real_serve() {
    let rig = Rig::start_with_vault(|vault| vault.anthropic_apikey_listed = true)
        .await
        .expect("the Anthropic billing-exhausted golden requires the real daemon");
    rig.upstream
        .credit_exhausted_anthropic
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let (value, bytes) =
        pinned_anthropic_apikey_error_status(&rig, "billing-exhausted-anthropic").await;
    assert_eq!(
        rig.upstream.authorized_as.lock().unwrap().len(),
        1,
        "never re-sent"
    );
    assert_eq!(value["state"], "error");
    assert_eq!(value["error"]["class"], "permanent");
    assert_eq!(value["error"]["provider_code"], "billing_exhausted");
    assert_eq!(value["error"]["status"], 400);
    assert_eq!(value["error"]["credential_id"], "apikey:anthropic:work");
    assert!(value["error"].get("account_ref").is_none());
    assert_eq!(value["retries_used"], 0);
    assert_golden_file(&bytes, "run_status.billing_exhausted_anthropic_apikey.json");
}

/// An ordinary Anthropic rate limit that outlasts the transport's in-step attempts ends the run
/// `transient` with the typed `rate_limited` code in place of Anthropic's `rate_limit_error`,
/// naming the key in `credential_id`. Regenerate only from the daemon's real reply with
/// BROCA_UPDATE_GOLDEN=1.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn transient_rate_limited_credential_status_matches_golden_through_real_serve() {
    let rig = Rig::start_with_vault(|vault| vault.anthropic_apikey_listed = true)
        .await
        .expect("the rate-limited golden requires the real daemon");
    rig.upstream
        .rate_limited_anthropic
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let (value, bytes) =
        pinned_anthropic_apikey_error_status(&rig, "rate-limited-credential").await;
    let sends = rig.upstream.authorized_as.lock().unwrap().len();
    assert!(
        sends > 1,
        "the 429 was retried within the step before ending the run: {sends}"
    );
    assert_eq!(value["state"], "error");
    assert_eq!(value["error"]["class"], "transient");
    assert_eq!(value["error"]["provider_code"], "rate_limited");
    assert_eq!(value["error"]["status"], 429);
    assert_eq!(value["error"]["credential_id"], "apikey:anthropic:work");
    assert!(value["error"].get("account_ref").is_none());
    assert_eq!(value["retries_used"], sends - 1);
    assert_golden_file(&bytes, "run_status.transient_rate_limited_credential.json");
}

/// A Code Assist request names its Google Cloud project, which comes with the Antigravity
/// sign-in. A sign-in served without one is refused at admission by name, before any run record
/// or model call, instead of ending the run on a render failure.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_antigravity_sign_in_without_a_project_is_refused_at_admission() {
    let rig = Rig::start()
        .await
        .expect("the Code Assist project check requires the real daemon");
    rig.vault
        .antigravity_without_project
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let client = rig.client("codeassist-no-project").await;
    let mut google_spec = spec("send-codeassist-no-project", None);
    google_spec.provider = "google";
    google_spec.model = "gemini-3.8-flash-high";
    let refusal = match session_client::send(&client, google_spec).await {
        Err(error) => error.to_string(),
        Ok(SendOutcome::Active { run_id } | SendOutcome::Finished { run_id, .. }) => {
            let status = client.run_status(&run_id).await.unwrap();
            panic!("the send started run {run_id}: {status:?}")
        }
        Ok(other) => panic!("unexpected send outcome {other:?}"),
    };
    assert!(
        refusal.contains("came without a Google Cloud project"),
        "refusal names the missing project: {refusal}"
    );
    assert!(
        rig.upstream.authorized_as.lock().unwrap().is_empty(),
        "no model call was made"
    );
}

#[cfg(feature = "test-clock")]
/// Regenerate only from the daemon's real reply with BROCA_UPDATE_GOLDEN=1.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn account_limit_exhausted_code_assist_status_matches_golden_through_real_serve() {
    let rig = Rig::start_configured(json!({}), ROUTING, Some(1_800_000_000_000), |_, _, _| {})
        .await
        .expect("the Code Assist quota golden requires the real daemon");
    rig.upstream
        .account_limit_exhausted_code_assist
        .store(true, std::sync::atomic::Ordering::SeqCst);
    rig.vault
        .account_ids
        .lock()
        .unwrap()
        .insert("antigravity:google".into(), "acct-g".into());
    let client = rig.client("codeassist-account-limit").await;
    let mut google_spec = spec("send-codeassist-account-limit", None);
    google_spec.provider = "google";
    google_spec.model = "gemini-3.8-flash-high";
    let run_id = match session_client::send(&client, google_spec)
        .await
        .expect("send")
    {
        SendOutcome::Active { run_id } | SendOutcome::Finished { run_id, .. } => run_id,
        other => panic!("unexpected send outcome {other:?}"),
    };
    let frames = rig.finished("codeassist-account-limit").await;
    assert_eq!(
        frames
            .iter()
            .filter(|frame| matches!(frame.record, Record::Attempt(_)))
            .count(),
        1
    );
    let status = broca_test_support::wait_until(
        "account_limit_exhausted_code_assist_status_matches_golden_through_real_serve: run status",
        || async {
            let status = client.run_status(&run_id).await.unwrap();
            if matches!(status, broca_wire::RunStatusResponse::Error { .. }) {
                Ok(status)
            } else {
                Err(format!("{status:?}"))
            }
        },
    )
    .await;
    let value = serde_json::to_value(&status).unwrap();
    assert_eq!(value["state"], "error");
    assert_eq!(value["error"]["class"], "transient");
    assert_eq!(value["error"]["provider_code"], "account_limit_exhausted");
    assert_eq!(value["error"]["status"], 429);
    assert_eq!(value["error"]["account_ref"], "acct-g");
    assert_eq!(value["error"]["credential_id"], "antigravity:google");
    assert_eq!(value["error"]["resets_at_ms"], 1_800_169_950_500_u64);
    assert_eq!(value["retries_used"], 0);
    let bytes = serde_json::to_vec(&status).unwrap();
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../broca-wire/tests/golden/run_status.account_limit_exhausted_code_assist.json");
    if std::env::var_os("BROCA_UPDATE_GOLDEN").is_some() {
        std::fs::write(&path, &bytes).unwrap();
    }
    let golden = std::fs::read(&path)
        .expect("generate the Code Assist account-limit golden through the real serve path");
    assert_eq!(
        usage_compat::legacy_bytes(&without_awaits(&bytes, &golden), &golden),
        golden
    );
}

/// Meta's captured Muse subscription-quota response ends the run as an account wall after one
/// attempt, with the provider's absolute reset carried into the real run.status reply.
/// Regenerate only from the daemon's real reply with BROCA_UPDATE_GOLDEN=1.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn meta_subscription_quota_status_matches_golden_through_real_serve() {
    let rig = Rig::start()
        .await
        .expect("the Meta subscription-quota golden requires the real daemon");
    rig.upstream
        .account_limit_exhausted_meta
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let client = rig.client("meta-subscription-quota").await;
    let mut meta_spec = spec("send-meta-subscription-quota", None);
    meta_spec.provider = "meta";
    meta_spec.model = "muse-spark-1.3-contributor";
    let run_id = match session_client::send(&client, meta_spec)
        .await
        .expect("send")
    {
        SendOutcome::Active { run_id } | SendOutcome::Finished { run_id, .. } => run_id,
        other => panic!("unexpected send outcome {other:?}"),
    };
    let frames = rig.finished("meta-subscription-quota").await;
    assert_eq!(
        frames
            .iter()
            .filter(|frame| matches!(frame.record, Record::Attempt(_)))
            .count(),
        1,
        "an exhausted subscription is never re-sent within the run"
    );
    assert_eq!(
        rig.upstream.authorized_as.lock().unwrap().as_slice(),
        ["oauth:meta"]
    );
    let status = broca_test_support::wait_until(
        "meta_subscription_quota_status_matches_golden_through_real_serve: run status",
        || async {
            let status = client.run_status(&run_id).await.unwrap();
            if matches!(status, broca_wire::RunStatusResponse::Error { .. }) {
                Ok(status)
            } else {
                Err(format!("{status:?}"))
            }
        },
    )
    .await;
    let value = serde_json::to_value(&status).unwrap();
    assert_eq!(value["state"], "error");
    assert_eq!(value["error"]["class"], "transient");
    assert_eq!(value["error"]["provider_code"], "account_limit_exhausted");
    assert_eq!(value["error"]["status"], 429);
    assert_eq!(value["error"]["credential_id"], "oauth:meta");
    // The run's account reference comes from the vault's read of the credential, which this
    // rig's Meta record answers without one.
    assert!(value["error"].get("account_ref").is_none());
    assert_eq!(value["error"]["resets_at_ms"], 1_792_972_800_000_u64);
    assert_eq!(value["error"]["resets_at_source"], "body");
    assert_eq!(value["retries_used"], 0);
    assert_golden_file(
        &serde_json::to_vec(&status).unwrap(),
        "run_status.account_limit_exhausted_meta.json",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn paused_auth_pinned_status_reports_the_pinned_account() {
    let Some(rig) = Rig::start().await else {
        return;
    };
    rig.upstream
        .reject_auth
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let client = rig.client("paused-auth-default").await;
    let run_id = send(
        &client,
        "send-paused-auth-default",
        Some(broca_wire::AuthParams {
            pool: None,
            credential_id: None,
            method: "oauth".into(),
            account: Some("spare".into()),
        }),
    )
    .await;
    let frames = rig
        .wait_for("paused-auth-default", "auth pause", |record| {
            matches!(
                record,
                Record::Pause(pause) if pause.reason == broca_protocol::PauseReason::AuthRequired
            )
        })
        .await;
    // A pin narrows routing's offer to the pinned account; routing still admits it.
    assert_eq!(selection(&frames)["account_decision"]["path"], "routed");
    let status = broca_test_support::wait_until(
        "paused_auth_pinned_status_reports_the_pinned_account: run status",
        || async {
            let status = client.run_status(&run_id).await.unwrap();
            if matches!(status, broca_wire::RunStatusResponse::Paused { .. }) {
                Ok(status)
            } else {
                Err(format!("{status:?}"))
            }
        },
    )
    .await;
    assert_eq!(
        serde_json::to_value(status).unwrap()["auth"],
        json!({"credential_id": "oauth:anthropic:spare", "path": "routed"})
    );
}

/// The golden comes from a real daemon with a scripted compiler refusal, never a live API.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grammar_too_large_status_and_memo_through_real_serve() {
    let rig = Rig::start()
        .await
        .expect("the grammar fallback golden requires the real daemon");
    rig.upstream
        .grammar_limit_anthropic
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let extra = json!({"structured_output":{"mode":"final_text","schema":{
        "type":"object","properties":{"answer":{"type":"string"}},"required":["answer"],"additionalProperties":false
    }}});
    let send = rig
        .raw_send("grammar-fallback", "grammar-first", extra.clone())
        .await
        .unwrap();
    let run = send["run_id"].as_str().unwrap();
    let frames = rig.finished_run("grammar-fallback", run).await;
    assert_eq!(
        frames
            .iter()
            .filter(|f| matches!(f.record, Record::StructuredDowngraded(_)))
            .count(),
        1
    );
    let client = rig.client("grammar-fallback").await;
    // The live actor can still report the run active for a moment after its terminal is
    // durable, so wait for the status to leave `active` before pinning it.
    let status = broca_test_support::wait_until(
        "grammar_too_large_status_and_memo_through_real_serve: run status",
        || async {
            let status = client.run_status(run).await.unwrap();
            if matches!(status, broca_wire::RunStatusResponse::Active { .. }) {
                Err(format!("{status:?}"))
            } else {
                Ok(status)
            }
        },
    )
    .await;
    let value = serde_json::to_value(&status).unwrap();
    assert_eq!(value["state"], "completed");
    assert_eq!(value["structured_output"]["enforcement"], "best_effort");
    assert_eq!(value["structured_output"]["reason"], "grammar_too_large");
    assert_eq!(value["structured_output"]["validation"], "passed");
    assert_eq!(value["retries_used"], 0);
    let bytes = serde_json::to_vec(&status).unwrap();
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../broca-wire/tests/golden/run_status.grammar_too_large.json");
    if std::env::var_os("BROCA_UPDATE_GOLDEN").is_some() {
        std::fs::write(&path, &bytes).unwrap();
    }
    let golden =
        std::fs::read(&path).expect("generate the grammar fallback golden through real serve");
    assert_eq!(
        usage_compat::legacy_bytes(&without_awaits(&bytes, &golden), &golden),
        golden
    );
    let second = rig
        .raw_send("grammar-memo", "grammar-second", extra)
        .await
        .unwrap();
    let second_frames = rig
        .finished_run("grammar-memo", second["run_id"].as_str().unwrap())
        .await;
    assert!(!second_frames
        .iter()
        .any(|f| matches!(f.record, Record::StructuredDowngraded(_))));
    let requests = rig.upstream.schema_requests.lock().unwrap();
    assert_eq!(requests.len(), 3, "memo admission sends no refused request");
    assert!(requests[0].pointer("/output_config/format").is_some());
    assert!(requests[1].pointer("/output_config/format").is_none());
    assert!(requests[2].pointer("/output_config/format").is_none());
}

/// A SESSION KEPT IN THE NEW STORAGE IS SERVED BY THE REAL DAEMON ONCE THE VAULT HOLDS ITS
/// DEPLOYMENT KEY, WITH NEW SESSIONS ENCRYPTED.
///
/// See [`held_sessions_across_the_deployment_key`].
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_real_daemon_serves_a_held_session_once_the_vault_holds_its_deployment_key() {
    held_sessions_across_the_deployment_key("on").await;
}

/// THE SAME, WITH NEW SESSIONS PLAIN: `session_storage.encryption` chooses only the mode of the
/// sessions the module creates, so an encrypted session it keeps is still refused until the key
/// loads, and a plain one is still served without it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_real_daemon_creating_plain_sessions_still_refuses_an_encrypted_one_until_its_key_loads(
) {
    held_sessions_across_the_deployment_key("off").await;
}

/// The real `ck-broca`, supervised by the real `ck-subc` with `session_storage.encryption` set to
/// `encryption`, discovers key 1 through the stand-in vault's scoped listing and retries the
/// read while the listed key's payload is unavailable.
///
/// Both held sessions are written at the identity the daemon itself recorded for them when their
/// routes bound ([`Rig::served_identity`]), with each head checked at the path the daemon reads
/// ([`Rig::create_held`]). While the stand-in answers `not_found`, every read of the encrypted
/// session (`session.head`, `session.read`, raw and display `session.history`, `run.status`,
/// `run.result`, `session.send_status` and `session.subscribe`) is refused as `transient`, with
/// cause `key_unavailable`. Each refusal shows the daemon found the head in the session store
/// rather than opening a log in today's storage. The plain session is served from the session
/// store meanwhile, and a session on today's storage is served too. Once the key can be read,
/// the daemon loads it without being asked and serves the encrypted session from the session
/// store (its own incarnation, not today's empty answer), with no restart.
/// The missing record is never reported to the vault as an auth failure.
async fn held_sessions_across_the_deployment_key(encryption: &str) {
    let Some(rig) = Rig::start_configured(
        json!({"session_storage": {"encryption": encryption}}),
        ROUTING,
        None,
        |_, vault, _| vault.deployment_key_listed = true,
    )
    .await
    else {
        return;
    };
    let key: [u8; 32] = std::array::from_fn(|i| (i as u8).wrapping_mul(29).wrapping_add(3));
    let (encrypted_name, plain_name) = ("held-encrypted", "held-plain");
    let encrypted = rig.served_identity(encrypted_name).await;
    let plain = rig.served_identity(plain_name).await;
    let encrypted_incarnation = rig
        .create_held(
            &encrypted,
            &broca_session_store::keys::DeploymentKey::new(1, &key),
        )
        .await;
    let plain_incarnation = rig
        .create_held(
            &plain,
            &broca_session_store::keys::DeploymentKey::unloaded(1),
        )
        .await;
    broca_test_support::wait_until("the daemon to read its deployment key", || async {
        match rig.vault.deployment_key_reads() {
            0 => Err("no read yet".to_string()),
            _ => Ok(()),
        }
    })
    .await;

    let assert_key_unavailable = |what: &str, refusal: &Value| {
        assert_eq!(refusal["code"], "transient", "{what}: {refusal}");
        assert_eq!(refusal["detail"]["class"], "transient", "{what}: {refusal}");
        assert_eq!(
            refusal["detail"]["cause"], "key_unavailable",
            "{what}: {refusal}"
        );
        assert!(
            refusal["message"]
                .as_str()
                .is_some_and(|message| message.contains("key_unavailable")),
            "{what}: {refusal}"
        );
    };
    for (method, params) in [
        ("session.head", json!({})),
        ("session.read", json!({})),
        ("session.history", json!({})),
        ("session.history", json!({"form": "display"})),
        ("run.status", json!({})),
        ("run.result", json!({"run_id": "never-ran"})),
        ("session.send_status", json!({"send_id": "never-sent"})),
    ] {
        let what = format!("{method} {params} before the deployment key loads");
        let refusal = rig
            .expect_refused(
                encrypted_name,
                &what,
                rig.raw_request(encrypted_name, method, params).await,
            )
            .await;
        assert_key_unavailable(&what, &refusal);
    }
    assert_key_unavailable(
        "session.subscribe before the deployment key loads",
        &rig.subscribe_refusal(encrypted_name).await,
    );

    let history = rig
        .expect_ok(
            plain_name,
            "session.history on a plain session before the deployment key loads",
            rig.raw_request(plain_name, "session.history", json!({}))
                .await,
        )
        .await;
    assert_eq!(
        history["incarnation"], plain_incarnation,
        "the plain session is served from the new storage: {history}"
    );
    let today = rig.raw_request("today", "session.head", json!({})).await;
    rig.expect_ok("today", "session.head on today's storage", today)
        .await;

    let hex: String = key.iter().map(|byte| format!("{byte:02x}")).collect();
    *rig.vault.deployment_key.lock().unwrap() = Some(hex.into_bytes());
    let history = broca_test_support::wait_until(
        "the encrypted session served once the key loads",
        || async {
            match rig
                .raw_request(encrypted_name, "session.history", json!({}))
                .await
            {
                Ok(history) => Ok(history),
                Err(refusal)
                    if refusal["message"]
                        .as_str()
                        .is_some_and(|message| message.contains("key_unavailable")) =>
                {
                    Err(refusal_summary(&refusal))
                }
                Err(refusal) => panic!(
                    "the held session was refused for another reason: {}\n{}",
                    refusal_summary(&refusal),
                    rig.diagnostics(encrypted_name).await
                ),
            }
        },
    )
    .await;
    assert_eq!(
        history["incarnation"], encrypted_incarnation,
        "the encrypted session is served from the new storage: {history}"
    );
    assert!(
        rig.vault
            .requests
            .lock()
            .unwrap()
            .iter()
            .all(|(method, _)| method != "credential.report_auth_failure"),
        "a missing deployment key is never reported as an auth failure"
    );
    let root = rig.root.clone();
    drop(rig);
    broca_test_support::remove_rig_dir(root);
}
