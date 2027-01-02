use super::*;
use cortexkit_role_llm_runner_conformance::RecordingRoutingPeer;
use futures::{SinkExt, StreamExt};

pub(super) const ROUTER: &str = "conformance-routing";
pub(super) const VAULT: &str = broca_module_serve::consumer_routes::CREDENTIALS_MODULE_ID;
const MODEL: &str = "conformance-routed-account";
pub(super) const SPENDING_FIXTURE_OWNER: &str = "conformance-spending";

#[test]
fn only_routed_cases_get_a_runner_and_a_restart_stops_only_its_own() {
    for session in [
        "cf-routed-account-portable-oauth",
        "cf-account_route_pinned-3",
        "step_events_one_per_recorded_step",
        "cf-fork_answer_ask_id_replays-46",
        "cf-fork_answer_survives_restart-78",
        "cf-fork_answer_account_for_pins_head_credential-70",
        "cf-fork_answer_conversation_key_bounded-75",
        "cf-fork_answer_account_held_refusal-71",
        "cf-fork_answer_account_blocked_refusal-72",
    ] {
        assert!(needs_vault_runner(session), "{session}");
    }
    for session in [
        "cf-fork_answer_base_matches_digest-32",
        "cf-fork_answer_refuses_mismatched_base-35",
        "cf-fork_answer_refuses_tool_call-39",
        "cf-fork_answer_model_failure_finishes-42",
        "cf-fork_answer_idle_expiry-50",
        "cf-fork_answer_never_writes_head-55",
        "cf-fork_answer_admits_only_fork_callers-60",
        "conformance-default",
    ] {
        assert!(!needs_vault_runner(session), "{session}");
    }
    let rig = Path::new("/scratch/suite/fork_answer_survives_restart");
    assert!(started_under(
        &rig.join("routed-accounts/cf-fork_answer_survives_restart-78/broca-state"),
        None,
        rig
    ));
    // The suite's own runners, and another case's, live elsewhere.
    for other in [
        "/scratch/routed-accounts/cf-routed-account-portable-oauth/broca-state",
        "/scratch/suite/fork_answer_ask_id_replays/routed-accounts/cf-x/broca-state",
        "/scratch/suite/fork_answer_survives_restart/broca-state",
    ] {
        assert!(!started_under(Path::new(other), None, rig), "{other}");
    }
    let short = Path::new("/tmp/bup-1-b-2/broca-state");
    assert!(started_under(short, Some(rig), rig));
    assert!(!started_under(
        short,
        Some(Path::new("/scratch/suite/different")),
        rig
    ));
}

/// A scripted turn as a Google Code Assist stream: one SSE event per part, each wrapping a
/// Gemini chunk in `response`, the last carrying the finish reason and usage.
pub(super) fn code_assist_stream(
    turn: &cortexkit_role_llm_runner_conformance::ScriptedTurn,
) -> String {
    use cortexkit_role_llm_runner_conformance::ScriptedPart;
    let mut parts: Vec<Value> = turn
        .parts
        .iter()
        .map(|part| match part {
            ScriptedPart::Text(text) => json!({"text": text}),
            ScriptedPart::Reasoning(text) => json!({"text": text, "thought": true}),
            ScriptedPart::ToolCall(call) => {
                json!({"functionCall": {"name": call.tool, "args": call.arguments}})
            }
        })
        .collect();
    if parts.is_empty() {
        parts.push(json!({"text": ""}));
    }
    let last = parts.len() - 1;
    let mut body = String::new();
    for (index, part) in parts.into_iter().enumerate() {
        let mut candidate = json!({"content": {"role": "model", "parts": [part]}});
        let mut chunk = json!({});
        if index == last {
            candidate["finishReason"] = json!("STOP");
            chunk["usageMetadata"] =
                json!({"promptTokenCount": 1, "candidatesTokenCount": 1, "totalTokenCount": 2});
        }
        chunk["candidates"] = json!([candidate]);
        body.push_str(&format!("data: {}\n\n", json!({"response": chunk})));
    }
    body
}

/// The provider id the fixture vault files its gateway keys under.
const GATEWAY_PROVIDER: &str = "kit-gateway";

/// Whether `method`'s credentials are keys, which the vault lists without a provider account:
/// routing names the key itself as the account.
fn is_key(method: &str) -> bool {
    matches!(method, "apikey" | "gateway")
}

pub(super) fn runner_declaration() -> Value {
    json!({"follows_account_choice":true})
}

pub(super) fn fixture(method: &str) -> Result<Value, HarnessError> {
    let provider = match method {
        "oauth" => "anthropic",
        "chatgpt" | "apikey" => "openai",
        "antigravity" => "google",
        // A company gateway's own provider id, which the catalog lacks: its keys serve
        // Anthropic, so a run on it borrows Anthropic's rows.
        "gateway" => GATEWAY_PROVIDER,
        _ => {
            return Err(HarnessError::new(format!(
                "no routed-account fixture for {method}"
            )))
        }
    };
    Ok(
        json!({"provider":provider,"account_id":if is_key(method) { format!("fixture-credential-{method}") } else { format!("fixture-{method}") },
        "credential_id":format!("fixture-credential-{method}")}),
    )
}

pub(super) fn send_fields(
    session: &str,
    first: bool,
    peer: &RecordingRoutingPeer,
) -> Map<String, Value> {
    let mut fields = json!({"model":{"provider":peer.fixture()["provider"],"model":format!("{PLAN_MODEL_PREFIX}{session}")},
        "auth":{"method":peer.method()}});
    if peer.method() == "apikey" {
        fields["auth"]["pool"] = json!("fixture-key-pool");
    }
    if first {
        fields["cache"] = json!({"key":session});
        fields["system"] = json!(format!("{SESSION_MARKER}{session}"));
        if session.starts_with("cf-on_spend_limit_refuse_mid_run-")
            || session.starts_with("cf-spend_declined_mid_run-")
        {
            fields["tools"] = json!([{
                "name": SCRIPTED_TOOL,
                "description": "Answers each call with its scripted result.",
                "input_schema": {"type": "object"},
                "module": TOOL_MODULE,
            }]);
        }
    }
    fields.as_object().unwrap().clone()
}

pub(super) async fn session_live(
    subject: &BrocaSubject,
    main: &Live,
    session: &str,
) -> Result<Option<Arc<Live>>, HarnessError> {
    let step_fixture = step_events::fixture_session(session);
    let billing_fixture = subject.shared.billing.get(session).is_some();
    if !needs_vault_runner(session) && !billing_fixture {
        return Ok(None);
    }
    if !session
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
    {
        return Err(HarnessError::new(
            "invalid routed-account fixture session name",
        ));
    }
    let mut instances = subject.routed_instances.lock().await;
    if let Some(live) = instances.get(session).and_then(std::sync::Weak::upgrade) {
        return Ok(Some(live));
    }
    // Mock model calls have no billable attempt records. Step-event fixtures use the native
    // provider and its test vault so their events join to real durable attempt identities.
    if step_fixture
        || spending_fixture(session)
        || selected_turn::session(session)
        || refusal_fixture(session)
        || billing_fixture
    {
        let peer = RecordingRoutingPeer::new("apikey", fixture("apikey")?)
            .map_err(|error| HarnessError::new(error.to_string()))?;
        subject
            .shared
            .routed_account_peers
            .lock()
            .unwrap()
            .insert(session.into(), peer);
    }
    // A separate daemon keeps the production vault/routing path real without changing the
    // unrelated mock-provider cases. The session route owns the daemon, not this weak cache.
    let rig_root = main
        .state_root
        .parent()
        .ok_or_else(|| HarnessError::new("runner fixture has no parent"))?;
    let root = rig_root.join("routed-accounts").join(session);
    #[cfg(unix)]
    let billing = subject.shared.billing.get(session);
    #[cfg(unix)]
    let live = match billing
        .as_ref()
        .and_then(|fixture| fixture.upgrade.as_ref())
    {
        Some(upgrade) => {
            let mut live = subject
                .start_configured_inner(upgrade.root(), Some(session), true, Some(upgrade))
                .await?;
            live.routed_parent = Some(rig_root.to_owned());
            live._billing_upgrade = Some(upgrade.clone());
            Arc::new(live)
        }
        None => Arc::new(subject.start_configured(&root, Some(session)).await?),
    };
    #[cfg(not(unix))]
    let live = Arc::new(subject.start_configured(&root, Some(session)).await?);
    instances.insert(session.into(), Arc::downgrade(&live));
    Ok(Some(live))
}

/// Whether `session` runs on its own vault-backed runner. The kit names a case's sessions after
/// the case. The routed-account cases' names carry `routed-account` and the account-route cases'
/// (`account_route_*`) carry `account_route`; both route accounts through the vault. The
/// step-event fixtures use the native provider and its test vault, and the fork cases that route
/// the head's account install a routing peer on their head.
pub(super) fn needs_vault_runner(session: &str) -> bool {
    #[cfg(all(debug_assertions, feature = "test-hooks"))]
    if key_search::is_fixture(session) {
        return true;
    }
    session.contains("routed-account")
        || session.contains("account_route")
        || step_events::fixture_session(session)
        || spending_fixture(session)
        || selected_turn::session(session)
        || refusal_fixture(session)
        || fork_answer::routed_session(session)
        || card_withdrawal::routing_session(session)
}

fn refusal_fixture(session: &str) -> bool {
    [
        "cf-on_spend_limit_refuse_before_start-",
        "cf-on_spend_limit_refuse_mid_run-",
        "cf-on_spend_limit_absent_pauses-",
    ]
    .iter()
    .any(|prefix| session.starts_with(prefix))
}

pub(super) fn spending_fixture(session: &str) -> bool {
    [
        "cf-spend-on-reminder-",
        "cf-spend_declined_first_step-",
        "cf-spend_declined_mid_run-",
        "cf-spend_declined_next_send-",
        "cf-spend_declined_receipt-",
    ]
    .iter()
    .any(|prefix| session.starts_with(prefix))
}

/// A daemon that can upgrade uses a short socket path outside the calling rig's folder. Keep
/// its owning root explicit for teardown; ordinary routed fixtures use their directory layout.
pub(super) fn started_under(
    state_root: &Path,
    routed_parent: Option<&Path>,
    rig_root: &Path,
) -> bool {
    match routed_parent {
        Some(parent) => parent == rig_root,
        None => state_root.starts_with(rig_root.join("routed-accounts")),
    }
}

/// Stops the routed-account runners started for sessions of the rig at `rig_root`, as restarting
/// that rig stops its own daemon, and forgets them, so a session's next route starts its runner
/// again on the same state root. A route that still holds a stopped runner keeps only a handle
/// to it.
pub(super) async fn stop_under(subject: &BrocaSubject, rig_root: &Path) {
    let mut stopped = Vec::new();
    subject
        .routed_instances
        .lock()
        .await
        .retain(|_, instance| match instance.upgrade() {
            Some(live)
                if started_under(&live.state_root, live.routed_parent.as_deref(), rig_root) =>
            {
                stopped.push(live);
                false
            }
            Some(_) => true,
            None => false,
        });
    for live in stopped {
        live.shut_down();
    }
    // A model call held when its runner stopped is never answered; let its stand-in task end.
    subject.shared.released.notify_waiters();
}

pub(super) fn seed_catalog(
    state_root: &Path,
    model_url: &str,
    session: &str,
) -> std::io::Result<()> {
    let path = state_root.join("catalog/fusiform-lkg.json");
    let mut value: Value = serde_json::from_slice(&std::fs::read(&path)?)?;
    for (provider, npm) in [
        ("anthropic", "@ai-sdk/anthropic"),
        ("openai", "@ai-sdk/openai"),
    ] {
        let model = format!("{provider}/{PLAN_MODEL_PREFIX}{session}");
        value["models"][&model] = json!({
            "existence":"present","limit.context":128000,"capability.tool_call":true,
            "capability.reasoning":false,"capability.attachment":false,
            "wire.npm":{"value":npm,"from":"fixture"},
            "wire.api":{"value":model_url,"from":"fixture"}
        });
        if provider == "anthropic" {
            // A fork-routing head can start at the fast tier. Its synthetic model must price
            // that tier just as a production model offering it must.
            value["models"][&model]["rate.input.mode.fast"] =
                json!({"currency":"USD","exponent":9,"state":"priced","units":2_000_000_000_u64});
            value["models"][&model]["rate.output.mode.fast"] =
                json!({"currency":"USD","exponent":9,"state":"priced","units":4_000_000_000_u64});
        }
        if provider == "openai" {
            // The HTTP stand-in serves Chat Completions SSE, not Responses SSE. ChatGPT
            // still selects its separate Responses family and WebSocket fixture by method.
            value["models"][&model]["wire.shape"] = json!({"value":"completions","from":"fixture"});
            #[cfg(all(debug_assertions, feature = "test-hooks"))]
            if key_search::is_fixture(session) {
                for field in ["rate.input", "rate.output"] {
                    value["models"][&model][field] = json!({"currency":"USD","exponent":9,
                        "state":"priced","units":2_000_000_000_u64});
                }
            }
        }
    }
    // Antigravity signs in to Google Code Assist, which names its backend model per reasoning
    // tier. The tier's model id carries the session, so the stand-in finds the session's script
    // from the Code Assist request's model, as it does from the plan model elsewhere.
    value["models"][format!("google/{PLAN_MODEL_PREFIX}{session}")] = json!({
        "existence":"present","limit.context":128000,"capability.tool_call":true,
        "capability.reasoning":true,"capability.attachment":false,
        "wire.npm":{"value":"@ai-sdk/google","from":"fixture"},
        "wire.api":{"value":model_url,"from":"fixture"},
        "route.reasoning_wire_ids":{"high":format!("{PLAN_MODEL_PREFIX}{session}")},
        "route.reasoning_default":"high"
    });
    if selected_turn::session(session) {
        selected_turn::seed_catalog(&mut value, model_url, session);
    }
    std::fs::write(path, serde_json::to_vec(&value)?)
}

pub(super) fn configure(
    root: &Path,
    model_url: &str,
    session: &str,
    daemon: &mut Value,
    settings: &mut Value,
) -> Result<(), HarnessError> {
    configure_native(root, model_url, Some(session), daemon, settings)?;
    settings["account_selection"] = json!({"routing_module":ROUTER});
    Ok(())
}

pub(super) fn configure_native(
    root: &Path,
    model_url: &str,
    session: Option<&str>,
    daemon: &mut Value,
    settings: &mut Value,
) -> Result<(), HarnessError> {
    daemon["modules"]["broca"]["env"]
        .as_object_mut()
        .unwrap()
        .remove("BROCA_PROVIDER_BASE_URL");
    let methods = root.join("routed-auth-methods.json");
    let selected = session.filter(|session| selected_turn::session(session));
    let api_key_fixture = selected.is_some();
    #[cfg(all(debug_assertions, feature = "test-hooks"))]
    let api_key_fixture = api_key_fixture || session.is_some_and(key_search::is_fixture);
    let openai = if api_key_fixture { "apikey" } else { "chatgpt" };
    std::fs::write(
        &methods,
        json!({"defaults":{"anthropic":"oauth","openai":openai,"google":"antigravity"}})
            .to_string(),
    )
    .map_err(|error| HarnessError::new(error.to_string()))?;
    daemon["modules"]["broca"]["env"]["BROCA_AUTH_METHODS_PATH"] = json!(methods);
    settings["providers"] = json!({"anthropic":{"base_url":model_url.trim_end_matches("/v1")},
        "openai":{"base_url":model_url}, "google":{"base_url":model_url}});
    if let Some(session) = selected {
        settings["providers"]["openai"]["base_url"] =
            json!(selected_turn::model_url(model_url, session));
    }
    Ok(())
}

pub(super) struct Services(Vec<tokio::task::JoinHandle<()>>);

impl Drop for Services {
    fn drop(&mut self) {
        for task in &self.0 {
            task.abort();
        }
    }
}

fn manifest(id: &str, ops: &[&str]) -> subc_protocol::manifest::ModuleManifest {
    subc_protocol::manifest::ModuleManifest::builder(id, env!("CARGO_PKG_VERSION"))
        .provides(vec![management_role(ops)])
        .build()
}

pub(super) fn management_role(ops: &[&str]) -> subc_protocol::manifest::ProviderRole {
    use subc_protocol::manifest::{
        Concurrency, ManagementOperation, ManagementOperationKind, ProviderRole,
    };
    ProviderRole::ManagementSurface {
        operations: ops
            .iter()
            .map(|name| ManagementOperation {
                name: (*name).into(),
                kind: ManagementOperationKind::Mutate,
                description: None,
            })
            .collect(),
        config_schema: json!({}),
        observability: vec![],
        identity_scope: vec![],
        concurrency: Concurrency::ModuleManaged,
    }
}

async fn register_service<H: subc_client_rs::ModuleHandler + 'static>(
    connection: &Path,
    manifest: subc_protocol::manifest::ModuleManifest,
    handler: H,
) -> Result<tokio::task::JoinHandle<()>, HarnessError> {
    let id = manifest.module_id.clone();
    let (_, serve) = subc_client_rs::serve_with_handle(connection, manifest, handler)
        .await
        .map_err(|error| HarnessError::new(format!("register {id}: {error}")))?;
    Ok(tokio::spawn(async move {
        let _ = serve.await;
    }))
}

struct Router {
    shared: Arc<Shared>,
    session: String,
    runner_slot: Value,
    callers: Mutex<HashMap<(u16, u32), Caller>>,
}

#[derive(Clone)]
struct Caller {
    module: String,
    capabilities: Vec<String>,
}

impl Router {
    fn bind(
        &self,
        route: (u16, u32),
        principal: &Option<subc_protocol::Principal>,
        capabilities: Option<&[String]>,
    ) {
        let mut callers = self.callers.lock().unwrap();
        callers.remove(&route);
        if let Some(subc_protocol::Principal::Reserved { module_id }) = principal {
            callers.insert(
                route,
                Caller {
                    module: module_id.clone(),
                    capabilities: capabilities.unwrap_or_default().to_vec(),
                },
            );
        }
    }

    fn request(&self, route: (u16, u32), request: &Value) -> Result<Value, HarnessError> {
        let caller = self
            .callers
            .lock()
            .unwrap()
            .get(&route)
            .cloned()
            .ok_or_else(|| {
                HarnessError::new("routing fixture requires an authenticated module route")
            })?;
        if caller.module != "broca"
            || self.runner_slot["follows_account_choice"] != Value::Bool(true)
        {
            return Err(HarnessError::new(
                "runner is not declared to follow account choices",
            ));
        }
        #[cfg(all(debug_assertions, feature = "test-hooks"))]
        if let Some(answer) = key_search::reply(&self.shared, &self.session, request) {
            return Ok(answer);
        }
        let card = card_withdrawal::routing_session(&self.session);
        if request["method"] == "role.describe" && !card {
            // Capability discovery decodes routing's role description, not the daemon's
            // registration description. The recording peer answers a tiered admission with
            // the requested tier, so its description must declare that contract.
            let describe = cortexkit_role_routing::describe::RoleDescribe::new(vec![], false)
                .with_capability(cortexkit_role_routing::capabilities::SERVICE_TIER);
            let describe = if refusal_fixture(&self.session) {
                describe.with_capability(cortexkit_role_routing::capabilities::ACCOUNT_FOR_CARD)
            } else {
                describe
            };
            return Ok(json!({"result":describe}));
        }
        let peer = self
            .shared
            .routed_account_peers
            .lock()
            .unwrap()
            .get(&self.session)
            .cloned()
            .ok_or_else(|| HarnessError::new("routing peer is not installed"))?;
        let method = request["method"]
            .as_str()
            .ok_or_else(|| HarnessError::new("routing request has no method"))?;
        if selected_turn::session(&self.session) {
            if let Some(refusal) = selected_turn::routing_refusal(
                &self.shared,
                &self.session,
                method,
                &request["params"],
            ) {
                return Ok(json!({"error":refusal}));
            }
        }
        // Forward the received parameters intact; identity comes from the daemon's bind,
        // never from caller.runner or any other request member.
        let params = request["params"].clone();
        if card {
            let mut answer =
                peer.request_on_route(&caller.module, &caller.capabilities, method, params)?;
            // Trial only: the kit's description leaves out what routing's own check requires, so
            // a runner can't take it for a readable one. Complete it here to test the release.
            if method == "role.describe" {
                answer["result"]["requirement_fields"] = json!(
                    cortexkit_role_routing::describe::RoleDescribe::new(vec![], false)
                        .requirement_fields
                );
            }
            Ok(answer)
        } else {
            let mut reply = peer.request(&caller.module, method, params)?;
            if spending_fixture(&self.session) && method == "route.account_for" {
                // Routing admits the paid account with a hold. The runner can ask the budget service
                // if it may send the first model request without first looking up an existing hold.
                if let Some(admission) = reply.get_mut("result").and_then(Value::as_object_mut) {
                    admission.insert(
                        "budget_hold".into(),
                        json!({
                            "hold_id": "fixture-admission-hold",
                            "expires_at_ms": 4_102_444_800_000_u64,
                            "owner": SPENDING_FIXTURE_OWNER,
                        }),
                    );
                }
            }
            Ok(reply)
        }
    }

    fn reply(&self, result: Result<Value, HarnessError>) -> subc_client_rs::HandlerOutcome {
        use subc_client_rs::HandlerOutcome;
        let result = result.and_then(|answer| {
            if card_withdrawal::routing_session(&self.session)
                || selected_turn::session(&self.session)
            {
                if let Some(error) = answer.get("error") {
                    let error: subc_protocol::ErrorBody = serde_json::from_value(error.clone())
                        .map_err(|error| {
                            HarnessError::new(format!("invalid routing peer ERROR: {error}"))
                        })?;
                    return Ok(match error.detail {
                        Some(detail) => HandlerOutcome::ErrorWithDetail {
                            code: error.code,
                            message: error.message,
                            detail,
                        },
                        None => HandlerOutcome::Error {
                            code: error.code,
                            message: error.message,
                        },
                    });
                }
            }
            Ok(HandlerOutcome::Response(
                serde_json::to_vec(&answer).unwrap(),
            ))
        });
        result.unwrap_or_else(|error| HandlerOutcome::Error {
            code: "fixture_routing".into(),
            message: error.to_string(),
        })
    }
}

#[async_trait]
impl subc_client_rs::ModuleHandler for Router {
    async fn on_bind(
        &self,
        req: &subc_client_rs::RouteBindRequest,
    ) -> subc_client_rs::BindDecision {
        self.bind(
            (req.handle.channel, req.handle.epoch),
            &req.principal,
            req.consumer_capabilities.as_deref(),
        );
        subc_client_rs::BindDecision::accept()
    }
    async fn handle(
        &self,
        ctx: subc_client_rs::RequestCtx,
        body: Vec<u8>,
    ) -> subc_client_rs::HandlerOutcome {
        let route = ctx.route_handle();
        let result = serde_json::from_slice(&body)
            .map_err(|error| HarnessError::new(error.to_string()))
            .and_then(|request: Value| {
                let answer = self.request((route.channel, route.epoch), &request)?;
                Ok((request, answer))
            });
        match result {
            Ok((_, answer)) if answer.get("error").is_some() && self.native_refusals() => {
                let error = &answer["error"];
                let code = error["code"].as_str().expect("fixture refusal code").into();
                let message = error["message"]
                    .as_str()
                    .expect("fixture refusal message")
                    .into();
                match error.get("detail") {
                    Some(detail) => subc_client_rs::HandlerOutcome::ErrorWithDetail {
                        code,
                        message,
                        detail: detail.clone(),
                    },
                    None => subc_client_rs::HandlerOutcome::Error { code, message },
                }
            }
            Ok((request, answer)) => {
                if let Some(refusal) =
                    spend_refuse::routing_answer(&self.shared, &self.session, &request)
                {
                    return refusal;
                }
                self.reply(Ok(answer))
            }
            Err(error) => self.reply(Err(error)),
        }
    }
}

impl Router {
    fn native_refusals(&self) -> bool {
        #[cfg(all(debug_assertions, feature = "test-hooks"))]
        if key_search::is_fixture(&self.session) {
            return true;
        }
        selected_turn::session(&self.session)
    }
}

/// The vault's rows: each method's fixture account and a spare. Each serves its vendor and is filed
/// under it and under the kit's routing pool for it, `kit-pool-<vendor>`, the way a paid key is
/// filed under the pool routing names it by: a send naming that pool as its `account_route` offers
/// routing the pool's accounts.
fn credentials() -> Vec<Value> {
    let mut rows = vec![];
    for method in ["oauth", "chatgpt", "apikey", "antigravity", "gateway"] {
        let fixture = fixture(method).unwrap();
        let filed_under = fixture["provider"].as_str().unwrap();
        let filed = [filed_under.to_string(), format!("kit-pool-{filed_under}")];
        let (vendor, category) = if method == "gateway" {
            ("anthropic", "llm-gateway")
        } else {
            (filed_under, "llm-provider")
        };
        for spare in [false, true] {
            let mut row = json!({"id":format!("{}{}",fixture["credential_id"].as_str().unwrap(),if spare {"-spare"} else {""}),
                "categories":[category],"type":if is_key(method) {"apikey"} else {"oauth"},"serves":[vendor],
                "provider_ids":filed,"auth_method":method,"state":"active","record_version":1,
                "operations":["read"],"account_id":format!("{}{}",fixture["account_id"].as_str().unwrap(),if spare {"-spare"} else {""})});
            if is_key(method) {
                row.as_object_mut().unwrap().remove("account_id");
            }
            rows.push(row);
        }
    }
    rows
}

/// The fixture vault. Its gateway keys answer with `gateway_root`, the model stand-in's address
/// as a gateway's root, which stands in for Anthropic's.
struct Vault {
    gateway_root: String,
    rows: Vec<Value>,
    budget_only: bool,
}

fn credential_payload(id: &str) -> Vec<u8> {
    format!("synthetic-fixture-token-{id}").into_bytes()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct HttpRequestEvidence {
    pub authority: String,
    pub target: String,
    pub credential_id: Option<String>,
}

pub(super) fn http_request_evidence(headers: &str) -> HttpRequestEvidence {
    let authorization = headers
        .lines()
        .find_map(|line| line.strip_prefix("authorization:"))
        .map(str::trim);
    let rows = credentials().into_iter();
    #[cfg(all(debug_assertions, feature = "test-hooks"))]
    let mut rows = rows.chain(key_search::credentials());
    #[cfg(not(all(debug_assertions, feature = "test-hooks")))]
    let mut rows = rows;
    let credential_id = rows.find_map(|row| {
        let id = row["id"].as_str()?;
        let expected = format!("bearer {}", String::from_utf8(credential_payload(id)).ok()?);
        (authorization == Some(expected.as_str())).then(|| id.to_owned())
    });
    HttpRequestEvidence {
        authority: headers
            .lines()
            .find_map(|line| line.strip_prefix("host:"))
            .map(str::trim)
            .unwrap_or_default()
            .into(),
        target: headers
            .lines()
            .next()
            .and_then(|line| line.split_whitespace().nth(1))
            .unwrap_or_default()
            .into(),
        credential_id,
    }
}

impl Vault {
    fn new(model_url: &str) -> Self {
        Self {
            gateway_root: model_url.trim_end_matches("/v1").to_owned(),
            rows: credentials(),
            budget_only: false,
        }
    }

    fn request(&self, request: &Value) -> Result<Value, HarnessError> {
        match request["method"].as_str() {
            Some("credential.list_scoped") => Ok(json!({"result":{"credentials":self.rows,
                "grants":1,"grant_tuples":[],"view":"routed-fixture"}})),
            Some("credential.get_scoped") => {
                let row = self
                    .rows
                    .iter()
                    .find(|row| row["id"] == request["params"]["credential_id"])
                    .ok_or_else(|| HarnessError::new("fixture credential not found"))?;
                let mut reply = json!({"result":{"payload":credential_payload(row["id"].as_str().unwrap()),
                    "expires_at_ms":null,"record_version":1,"credential_id":row["id"],"account_id":row["account_id"],"hosts":["127.0.0.1", "localhost"]}});
                // A Code Assist sign-in carries the Google Cloud project its requests name.
                if row["auth_method"] == "antigravity" {
                    reply["result"]["project_id"] = json!("fixture-project");
                }
                // A gateway key carries its gateway's address and the header its key goes in.
                // The key goes as a bearer token, so the stand-in tells which key paid as it
                // does for every other method.
                if row["auth_method"] == "gateway" {
                    let result = reply["result"].as_object_mut().unwrap();
                    result.insert("base_url".into(), json!(self.gateway_root));
                    result.insert(
                        "auth".into(),
                        json!({"header": "authorization", "scheme": "bearer"}),
                    );
                    result.insert("headers".into(), json!({}));
                    result.remove("account_id");
                }
                Ok(reply)
            }
            _ => Err(HarnessError::new("unsupported fixture vault method")),
        }
    }
}

#[async_trait]
impl subc_client_rs::ModuleHandler for Vault {
    async fn on_bind(
        &self,
        req: &subc_client_rs::RouteBindRequest,
    ) -> subc_client_rs::BindDecision {
        if self.budget_only && !card_withdrawal::is_runner(req.principal.as_ref()) {
            subc_client_rs::BindDecision::reject(
                "not_permitted",
                "withdrawal fixture grants cover broca only",
            )
        } else {
            subc_client_rs::BindDecision::accept()
        }
    }

    async fn handle(
        &self,
        _: subc_client_rs::RequestCtx,
        body: Vec<u8>,
    ) -> subc_client_rs::HandlerOutcome {
        let result = serde_json::from_slice(&body)
            .map_err(|error| HarnessError::new(error.to_string()))
            .and_then(|request| self.request(&request));
        match result {
            Ok(answer) => {
                subc_client_rs::HandlerOutcome::Response(serde_json::to_vec(&answer).unwrap())
            }
            Err(error) => subc_client_rs::HandlerOutcome::Error {
                code: "fixture_vault".into(),
                message: error.to_string(),
            },
        }
    }
}

pub(super) async fn register(
    connection: &Path,
    shared: Arc<Shared>,
    session: &str,
    model_url: &str,
) -> Result<Services, HarnessError> {
    let mut services = Services(vec![]);
    services.0.push(
        register_service(
            connection,
            router_manifest(session),
            Router {
                shared,
                session: session.into(),
                runner_slot: runner_declaration(),
                callers: Default::default(),
            },
        )
        .await?,
    );
    let mut vault = Vault::new(model_url);
    #[cfg(all(debug_assertions, feature = "test-hooks"))]
    if key_search::is_fixture(session) {
        vault.rows = key_search::credentials().into_iter().collect();
    }
    if selected_turn::session(session) {
        // The selected send leaves authentication to the runner. Offer only API keys so a
        // subscription credential cannot take precedence over the account the peer serves.
        vault.rows.retain(|row| row["auth_method"] == "apikey");
    }
    services
        .0
        .push(register_service(connection, vault_manifest(), vault).await?);
    Ok(services)
}

fn router_manifest(session: &str) -> subc_protocol::manifest::ModuleManifest {
    let mut ops = vec![
        "role.describe",
        "route.account_for",
        "route.account_observe",
    ];
    let releases = card_withdrawal::routing_session(session);
    #[cfg(all(debug_assertions, feature = "test-hooks"))]
    let releases = releases || key_search::is_fixture(session);
    if releases {
        ops.push("route.account_release");
    }
    manifest(ROUTER, &ops)
}

fn vault_manifest() -> subc_protocol::manifest::ModuleManifest {
    manifest(VAULT, &["credential.list_scoped", "credential.get_scoped"])
}

pub(super) async fn register_budget(
    connection: &Path,
    slot: Arc<card_withdrawal::BudgetSlot>,
    model_url: &str,
) -> Result<Services, HarnessError> {
    let mut services = Services(vec![]);
    let mut vault = Vault::new(model_url);
    vault.rows = vec![card_withdrawal::budget_credential()];
    vault.budget_only = true;
    services
        .0
        .push(register_service(connection, vault_manifest(), vault).await?);
    services.0.push(
        register_service(
            connection,
            card_withdrawal::budget_manifest(),
            card_withdrawal::BudgetOwner(slot),
        )
        .await?,
    );
    Ok(services)
}

fn io_error(error: impl std::fmt::Display) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, error.to_string())
}

pub(super) async fn serve_websocket(
    stream: tokio::net::TcpStream,
    shared: Arc<Shared>,
) -> std::io::Result<()> {
    use tokio_tungstenite::tungstenite::Message;
    // The real ChatGPT client offers permessage-deflate; the server must negotiate it.
    let mut config = tokio_tungstenite::tungstenite::protocol::WebSocketConfig::default();
    config.extensions.permessage_deflate = Some(Default::default());
    let mut socket = tokio_tungstenite::accept_async_with_config(stream, Some(config))
        .await
        .map_err(io_error)?;
    while let Some(frame) = socket.next().await {
        let text = match frame.map_err(io_error)? {
            Message::Text(text) => text,
            Message::Ping(bytes) => {
                socket.send(Message::Pong(bytes)).await.map_err(io_error)?;
                continue;
            }
            Message::Close(_) => break,
            _ => continue,
        };
        let wire: Value = serde_json::from_str(&text).map_err(io_error)?;
        if wire["type"] != "response.create" {
            return Err(io_error("unexpected routed WebSocket request"));
        }
        let response = &wire;
        let session = response["model"]
            .as_str()
            .and_then(|model| model.strip_prefix(PLAN_MODEL_PREFIX))
            .filter(|session| {
                shared
                    .routed_account_peers
                    .lock()
                    .unwrap()
                    .contains_key(*session)
            })
            .map(str::to_owned)
            .or_else(|| {
                response["prompt_cache_key"].as_str().and_then(|key| {
                    shared
                        .routed_account_peers
                        .lock()
                        .unwrap()
                        .keys()
                        .find(|session| {
                            broca_provider::hash::clamp_prompt_cache_key(session) == key
                        })
                        .cloned()
                })
            })
            .or_else(|| {
                let text = wire.to_string();
                let start = text.find(SESSION_MARKER)? + SESSION_MARKER.len();
                let session: String = text[start..]
                    .chars()
                    .take_while(|ch| ch.is_ascii_alphanumeric() || matches!(*ch, '-' | '_'))
                    .collect();
                shared
                    .routed_account_peers
                    .lock()
                    .unwrap()
                    .contains_key(&session)
                    .then_some(session)
            })
            .ok_or_else(|| io_error("unmatched routed WebSocket request"))?;
        let warm = response.get("generate") == Some(&Value::Bool(false));
        let turn_index = shared
            .requests
            .lock()
            .unwrap()
            .get(&session)
            .map_or(0, Vec::len);
        let (text, request_number) = if warm {
            (String::new(), None)
        } else {
            let turn = shared
                .scripts
                .lock()
                .unwrap()
                .get(&session)
                .and_then(|script| script.turns.get(turn_index))
                .cloned()
                .ok_or_else(|| io_error("routed request has no scripted turn"))?;
            let mut text = String::new();
            for part in &turn.parts {
                match part {
                    ScriptedPart::Text(part) => text.push_str(part),
                    _ => {
                        return Err(io_error(
                            "routed account fixture requires text-only scripted turns",
                        ))
                    }
                }
            }
            let request_number =
                shared.record_model_ingress(&session, response, &text_bytes(&wire));
            shared
                .requests
                .lock()
                .unwrap()
                .entry(session.clone())
                .or_default()
                .push(response["input"].as_array().cloned().unwrap_or_default());
            shared
                .bodies
                .lock()
                .unwrap()
                .entry(session.clone())
                .or_default()
                .push(wire.clone());
            (text, Some(request_number))
        };
        // A model hold applies here as on the HTTP stand-in: a case that holds a routed
        // ChatGPT step must see the request arrive and stay unanswered until it releases it.
        let gate = request_number.and_then(|number| shared.claim_model_hold(&session, number));
        if let Some(gate) = gate {
            shared.model_hold_event(&session, "held before routed response");
            HoldGate::set(&gate.arrived, &gate.arrived_wake);
            tokio::select! {
                () = HoldGate::wait(&gate.released, &gate.released_wake) => {
                    shared.model_hold_event(&session, "released: routed model resumed");
                }
                () = shared.released.notified() => {
                    shared.model_hold_event(&session, "released: shared kill wake ended the routed request");
                    return Ok(());
                }
            }
        }
        let id = format!("routed-{session}-{turn_index}");
        let item_id = format!("message-{id}");
        let item = json!({"type":"message","id":item_id,"role":"assistant","status":"completed",
            "content":[{"type":"output_text","text":text,"annotations":[]}]});
        let mut events = vec![
            json!({"type":"response.created","response":{"id":id,"status":"in_progress","output":[]}}),
        ];
        if !warm {
            events.extend([
                json!({"type":"response.output_item.added","output_index":0,"item":{"type":"message","id":item_id,"role":"assistant","status":"in_progress","content":[]}}),
                json!({"type":"response.content_part.added","item_id":item_id,"output_index":0,"content_index":0,"part":{"type":"output_text","text":"","annotations":[]}}),
                json!({"type":"response.output_text.delta","item_id":item_id,"output_index":0,"content_index":0,"delta":text}),
                json!({"type":"response.output_text.done","item_id":item_id,"output_index":0,"content_index":0,"text":text}),
                json!({"type":"response.content_part.done","item_id":item_id,"output_index":0,"content_index":0,"part":{"type":"output_text","text":text,"annotations":[]}}),
                json!({"type":"response.output_item.done","output_index":0,"item":item}),
            ]);
        }
        events.push(json!({"type":"response.completed","response":{"id":id,"status":"completed","model":response["model"],
            "output":if warm {json!([])} else {json!([item])}}}));
        for (sequence, mut event) in events.into_iter().enumerate() {
            event["sequence_number"] = json!(sequence);
            socket
                .send(Message::Text(event.to_string().into()))
                .await
                .map_err(io_error)?;
        }
    }
    Ok(())
}

fn text_bytes(value: &Value) -> Vec<u8> {
    serde_json::to_vec(value).expect("fixture JSON")
}

#[cfg(test)]
mod tests {
    use super::*;
    use cortexkit_role_llm_runner_conformance::ScriptedTurn;

    /// Exercise the routed-account kit obligations without running unrelated crash cases.
    /// The full kit still uses these same subject hooks and fixture for every listed method.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn routed_accounts_adapter_admits_and_releases_every_declared_method() {
        for (name, env) in [
            ("ck-subc", "SUBC_CORE_BIN"),
            ("fake-aft-stub", "FAKE_AFT_STUB_BIN"),
        ] {
            assert!(sibling_bin(name, env).is_file(), "{name} is required");
        }
        let scratch = broca_test_support::scratch_root().join("routed-accounts-targeted");
        std::fs::create_dir_all(&scratch).unwrap();
        let subject = BrocaSubject::new(&scratch).await;
        let live = subject.start(&scratch.join("main")).await.unwrap();
        let response = |reply| match reply {
            Reply::Response(value) => value,
            other => panic!("expected response, got {other:?}"),
        };
        let declaration = subject.routing_runner_declaration().await.unwrap();
        assert_eq!(declaration["follows_account_choice"], true);
        let discovery = broca_wire::broca_role_describe("targeted");
        let value = serde_json::to_value(discovery).unwrap();
        let checked = cortexkit_role_llm_runner::describe::check_describe(&value).unwrap();
        let methods = checked.routed_accounts.unwrap();
        assert!(methods.iter().any(|method| method == "apikey"));
        for method in methods {
            let fixture = subject.routed_account_fixture(&method).await.unwrap();
            let peer = RecordingRoutingPeer::new(&method, fixture).unwrap();
            let session = format!("routed-account-targeted-{method}");
            subject
                .install_script(
                    &session,
                    Script {
                        turns: vec![ScriptedTurn::new(vec![ScriptedPart::Text(
                            "routed account accepted".into(),
                        )])],
                    },
                )
                .await
                .unwrap();
            let route = subject
                .session_route(&live, &session, &subject.owner_stamp())
                .await
                .unwrap();
            subject
                .install_routing_peer(&session, peer.clone())
                .await
                .unwrap();
            let served = response(route.request("role.describe", json!({})).await.unwrap());
            assert_eq!(served["routed_accounts"], value["routed_accounts"]);
            let mut params = subject.send_fields(&session, true);
            params.insert("prompt".into(), json!("answer briefly"));
            params.insert("send_id".into(), json!(format!("first-{method}")));
            let admitted = response(
                route
                    .request("session.send", Value::Object(params))
                    .await
                    .unwrap(),
            );
            let run_id = admitted["run_id"].as_str().unwrap();
            broca_test_support::wait_until("routed-account completion", || async {
                let result = response(
                    route
                        .request("run.result", json!({"run_id":run_id}))
                        .await
                        .unwrap(),
                );
                if result["state"] == "completed" {
                    Ok(())
                } else {
                    Err(format!("{result}"))
                }
            })
            .await;
            let head = response(route.request("session.head", json!({})).await.unwrap());
            assert_eq!(head["last_run_state"]["run_id"], run_id);
            assert_eq!(head["last_run_state"]["state"], "completed");
            assert!(subject.model_invocations(&session).await.unwrap() > 0);
            broca_test_support::wait_until("routed-account release", || async {
                let calls = peer.calls();
                if calls.iter().any(|call| {
                    call.method == "route.account_observe" && call.body["kind"] == "run_finished"
                }) {
                    Ok(calls)
                } else {
                    Err(format!("calls: {calls:?}"))
                }
            })
            .await;
            let calls = peer.calls();
            let admission = calls
                .iter()
                .find(|call| call.method == "route.account_for")
                .expect("every declared method must admit");
            assert_eq!(admission.body["mode"], "admit");
            assert_eq!(admission.body["provider"], peer.fixture()["provider"]);
            let release = calls
                .iter()
                .find(|call| {
                    call.method == "route.account_observe" && call.body["kind"] == "run_finished"
                })
                .unwrap();
            assert_eq!(release.body["admission_id"], admission.body["admission_id"]);
            assert!(release.body["event_id"].is_string());
        }
    }

    struct PeerTransport(RecordingRoutingPeer);

    #[async_trait]
    impl broca_module_serve::account_routing::RoutingTransport for PeerTransport {
        async fn request(
            &self,
            body: Vec<u8>,
        ) -> broca_module_serve::account_routing::RoutingReply {
            let request: Value =
                serde_json::from_slice(&body).map_err(|error| error.to_string())?;
            let answer = self
                .0
                .request(
                    "broca",
                    request["method"].as_str().unwrap(),
                    request["params"].clone(),
                )
                .map_err(|error| error.to_string())?;
            Ok(Ok(serde_json::to_vec(&answer).unwrap()))
        }
    }

    #[tokio::test]
    async fn routed_accounts_oauth_fixture_completes_catalog_resolved_messages_request() {
        routed_accounts_fixture_completes_catalog_resolved_request(
            "oauth",
            "routed_accounts::tests::routed_accounts_oauth_fixture_completes_catalog_resolved_messages_request",
        )
        .await;
    }

    #[tokio::test]
    async fn routed_accounts_apikey_fixture_completes_catalog_resolved_chat_request() {
        routed_accounts_fixture_completes_catalog_resolved_request(
            "apikey",
            "routed_accounts::tests::routed_accounts_apikey_fixture_completes_catalog_resolved_chat_request",
        )
        .await;
    }

    async fn routed_accounts_fixture_completes_catalog_resolved_request(
        auth: &str,
        test_name: &str,
    ) {
        const CHILD: &str = "BROCA_ROUTED_MESSAGES_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", test_name, "--nocapture"])
                .env(CHILD, "1")
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }
        use broca_catalog::live::{AuthMethod, AuthMode, EpisodeRenderConfig, ResolveOptions};
        use broca_module_serve::account_routing::{
            AccountChoice, AccountSelectionConfig, ChoiceInputs, RoutingClient,
        };
        let shared = Arc::new(Shared::default());
        let session = format!("cf-routed-account-portable-{auth}");
        let session = session.as_str();
        let auth_method = AuthMethod::from_token(auth).unwrap();
        shared.scripts.lock().unwrap().insert(
            session.into(),
            Script {
                turns: vec![cortexkit_role_llm_runner_conformance::ScriptedTurn::new(
                    vec![ScriptedPart::Text("routed account accepted".into())],
                )],
            },
        );
        let ids = fixture(auth).unwrap();
        let provider = ids["provider"].as_str().unwrap();
        let peer = RecordingRoutingPeer::new(auth, ids.clone()).unwrap();
        shared
            .routed_account_peers
            .lock()
            .unwrap()
            .insert(session.into(), peer.clone());
        let model_url = start_model(shared.clone()).await;
        let root = broca_test_support::scratch_root()
            .join(format!("routed-native-{auth}-{}", std::process::id()));
        std::fs::create_dir_all(&root).unwrap();
        seed_structured_output_catalog(&root).unwrap();
        seed_catalog(&root, &model_url, session).unwrap();
        let response =
            serde_json::from_slice(&std::fs::read(root.join("catalog/fusiform-lkg.json")).unwrap())
                .unwrap();
        let cache = Arc::new(broca_catalog::CatalogCache::empty());
        cache
            .install_for_test(response, broca_catalog::CatalogSource::Fusiform)
            .unwrap();
        broca_catalog::install_global_catalog_cache(cache);
        let fields = send_fields(session, true, &peer);
        let model = fields["model"]["model"].as_str().unwrap();
        let binding = broca_protocol::BindIdentity::new("/fixture", "broca", session);
        let static_credential =
            broca_module_serve::auth_routing::CredentialId::new(auth_method, provider, None);
        let listing = serde_json::from_value(
            Vault::new(&model_url)
                .request(&json!({"method":"credential.list_scoped"}))
                .unwrap()["result"]
                .clone(),
        )
        .unwrap();
        let client = RoutingClient::new(
            Arc::new(PeerTransport(peer.clone())),
            AccountSelectionConfig::default(),
        );
        let chosen = broca_module_serve::account_routing::choose_account(
            &client,
            ChoiceInputs {
                catalog_serves: &|_: &str| true,
                account_route: None,
                decision_id: None,
                service_tier: None,
                pool: fields["auth"]["pool"].as_str(),
                credential_id: None,
                conversation_key: None,
                inherited_conversation_key: None,
                static_credential: &static_credential,
                caller_named_account: false,
                model,
                session: &binding,
                send_id: Some("fixture-send"),
                run_id: "fixture-run",
                initial_input_bytes: 14,
                hold_cap: Default::default(),
                head_turn: false,
                warm_credential: None,
            },
            async { Some(Arc::new(listing)) },
            Instant::now() + Duration::from_secs(5),
        )
        .await
        .unwrap();
        let AccountChoice::Routed {
            credential_id,
            account_id,
            method,
            ..
        } = chosen
        else {
            panic!("fixture did not route its account");
        };
        assert_eq!(credential_id, ids["credential_id"]);
        assert_eq!(account_id, ids["account_id"]);
        assert_eq!(method, auth_method);
        let vault = Vault::new(&model_url)
            .request(
                &json!({"method":"credential.get_scoped","params":{"credential_id":credential_id}}),
            )
            .unwrap();
        let token =
            String::from_utf8(serde_json::from_value(vault["result"]["payload"].clone()).unwrap())
                .unwrap();
        let mut daemon = json!({"modules":{"broca":{"env":{}}}});
        let mut settings = json!({});
        configure(&root, &model_url, "persona", &mut daemon, &mut settings).unwrap();
        let overrides =
            broca_module_serve::provider_overrides::ProviderOverrides::parse(&settings.to_string())
                .unwrap();
        let base_url = overrides.base_url(provider).unwrap();
        let persona = broca_module_serve::claude_code_identity::fresh_persona(
            "00000000-0000-4000-8000-000000000001",
            Some(&account_id),
            &credential_id,
            &binding,
            None,
            1,
        )
        .unwrap();
        let resolved = broca_catalog::live::resolve_catalog_episode_with_client(
            &format!("{provider}/{model}"),
            Some(2048),
            &AuthMode::Secret(token),
            &ResolveOptions {
                auth_method: Some(method),
                account_id: Some(&account_id),
                frozen_account_ref: Some(&account_id),
                session_id: Some(session),
                claude_code_persona: Some(&persona),
                ..Default::default()
            },
            broca_provider::build_provider_http_client(),
            EpisodeRenderConfig {
                base_url: Some(base_url),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(resolved.auth_method, Some(auth_method));
        assert_eq!(resolved.base_url, base_url);
        let frozen = resolved.provider.render_config_blob();
        assert_eq!(frozen["base_url"], resolved.base_url);
        resolved.provider.bind_run_transport(&binding);
        let options =
            broca_protocol::request::CallOptions::new(vec![broca_protocol::Message::new(
                broca_protocol::Role::User,
                vec![broca_protocol::ContentBlock::Text {
                    text: "answer briefly".into(),
                }],
            )]);
        let mut events = resolved
            .provider
            .step(broca_protocol::StepId(1), &options)
            .await;
        let mut completed = false;
        let mut attempts = 0;
        let mut answered = false;
        while let Some(event) = broca_test_support::wait_for(
            "catalog-selected routed fixture event",
            events.recv(),
            || format!("completed={completed} attempts={attempts}"),
        )
        .await
        {
            match event {
                broca_protocol::NormalizedEvent::Control(
                    broca_protocol::ProviderControl::StepFinished { .. },
                ) => completed = true,
                broca_protocol::NormalizedEvent::Control(
                    broca_protocol::ProviderControl::AssistantMessage { message },
                ) => {
                    let text: String = message
                        .content
                        .iter()
                        .filter_map(|block| match block {
                            broca_protocol::ContentBlock::Text { text } => Some(text.as_str()),
                            _ => None,
                        })
                        .collect();
                    assert_eq!(text, "routed account accepted");
                    answered = true;
                }
                broca_protocol::NormalizedEvent::Control(
                    broca_protocol::ProviderControl::AttemptFinished { attempt },
                ) => {
                    attempts += 1;
                    assert_eq!(attempt.transport.as_deref(), Some("https"));
                    assert_eq!(
                        attempt.outcome,
                        broca_protocol::AttemptOutcome::Complete,
                        "native fixture endpoint did not complete: {:?}; received requests={:?}",
                        attempt.outcome,
                        shared.routed_http_requests.lock().unwrap().get(session)
                    );
                }
                _ => {}
            }
        }
        assert!(completed);
        assert!(answered);
        let (family, family_token, target) = match auth_method {
            AuthMethod::Oauth => (
                broca_provider::spec::WireFamilyId::AnthropicMessages,
                "anthropic_messages",
                "/v1/messages?beta=true",
            ),
            AuthMethod::ApiKey => (
                broca_provider::spec::WireFamilyId::OpenAiChat,
                "openai_chat",
                "/v1/chat/completions",
            ),
            other => panic!("no portable HTTPS fixture for {other:?}"),
        };
        assert_eq!(resolved.family_id, family);
        assert_eq!(frozen["family_id"], family_token);
        assert_eq!(
            attempts, 1,
            "the scripted success must not rely on provider retries"
        );
        assert_eq!(
            shared.routed_http_requests.lock().unwrap()[session],
            vec![HttpRequestEvidence {
                authority: model_url
                    .strip_prefix("http://")
                    .unwrap()
                    .trim_end_matches("/v1")
                    .into(),
                target: target.into(),
                credential_id: Some(credential_id),
            }]
        );
        assert_eq!(shared.requests.lock().unwrap()[session].len(), 1);
        assert_eq!(
            peer.calls()
                .iter()
                .filter(|call| call.method == "route.account_for")
                .count(),
            1
        );
        if let Some(path) = std::env::var_os("BROCA_ROUTED_MESSAGES_EVIDENCE") {
            let requests = shared.routed_http_requests.lock().unwrap();
            let request = &requests[session][0];
            let evidence = json!({"provider":provider,"model":model,"auth_method":auth,
                "family":frozen["family_id"],"frozen_base_url":frozen["base_url"],
                "account_id":account_id,"credential_id":ids["credential_id"],
                "received_authority":request.authority,"received_target":request.target,
                "received_credential_id":request.credential_id,"attempts":attempts,
                "completed":completed,"answered":answered});
            std::fs::write(path, serde_json::to_vec_pretty(&evidence).unwrap()).unwrap();
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn routed_account_catalog_resolves_models_for_actual_native_provider_families() {
        use broca_provider::families::{renderer_version_for, resolve_frozen};
        let root = broca_test_support::scratch_root()
            .join(format!("routed-catalog-admission-{}", std::process::id()));
        std::fs::create_dir_all(&root).unwrap();
        seed_structured_output_catalog(&root).unwrap();
        seed_catalog(&root, "http://127.0.0.1:7/v1", "native-admission").unwrap();
        let response =
            serde_json::from_slice(&std::fs::read(root.join("catalog/fusiform-lkg.json")).unwrap())
                .unwrap();
        let cache = broca_catalog::CatalogCache::empty();
        cache
            .install_for_test(response, broca_catalog::CatalogSource::Fusiform)
            .unwrap();
        let catalog = cache.snapshot().unwrap();
        for (provider_id, family) in [
            (
                "anthropic",
                broca_provider::spec::WireFamilyId::AnthropicMessages,
            ),
            (
                "openai",
                broca_provider::spec::WireFamilyId::OpenAiResponsesChatgpt,
            ),
        ] {
            let (mut provider, model) = catalog
                .model_for_serving(provider_id, &format!("{PLAN_MODEL_PREFIX}native-admission"))
                .unwrap();
            provider.wire_family = family;
            let frozen = resolve_frozen(&provider, &model, 2048, renderer_version_for(family))
                .unwrap_or_else(|error| panic!("routed model must admit on {family:?}: {error}"));
            assert_eq!(frozen.family_id, family);
            assert_eq!(
                frozen.reasoning,
                broca_provider::policy::ReasoningPolicy::None
            );
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn routed_accounts_fixtures_offer_two_real_candidates_for_each_declared_method() {
        let listing: broca_subc::vault::ScopedList = serde_json::from_value(
            Vault::new("http://127.0.0.1:1/v1")
                .request(&json!({"method":"credential.list_scoped"}))
                .unwrap()["result"]
                .clone(),
        )
        .unwrap();
        let describe = serde_json::to_value(broca_wire::broca_role_describe("fixtures")).unwrap();
        let checked = cortexkit_role_llm_runner::describe::check_describe(&describe).unwrap();
        for method in checked.routed_accounts.unwrap() {
            let method = method.as_str();
            let ids = fixture(method).unwrap();
            let provider = ids["provider"].as_str().unwrap();
            let auth = broca_catalog::live::AuthMethod::from_token(method).unwrap();
            assert_eq!(ids.as_object().unwrap().len(), 3);
            let candidates = if auth == broca_catalog::live::AuthMethod::ApiKey {
                broca_module_serve::account_routing::Candidates::api_keys(
                    &listing,
                    provider,
                    &|_| true,
                )
            } else if auth == broca_catalog::live::AuthMethod::Gateway {
                broca_module_serve::account_routing::Candidates::gateway_keys(&listing, provider)
            } else {
                broca_module_serve::account_routing::Candidates::from_listing(
                    &listing, auth, provider,
                )
            };
            assert_eq!(candidates.distinct_accounts(), 2);
            assert!(candidates.offers(
                ids["account_id"].as_str().unwrap(),
                ids["credential_id"].as_str().unwrap()
            ));
            let peer = RecordingRoutingPeer::new(method, ids).unwrap();
            let fields = send_fields("session", true, &peer);
            assert_eq!(fields["auth"]["method"], method);
            assert!(fields["auth"].get("account").is_none());
            if method == "apikey" {
                assert_eq!(fields["auth"]["pool"], "fixture-key-pool");
                assert!(listing
                    .credentials
                    .iter()
                    .filter(|row| row.auth_method.as_deref() == Some(method))
                    .all(|row| row.account_id.is_none()));
            }
        }
        assert!(fixture("cursor").is_err());
        assert_eq!(runner_declaration()["follows_account_choice"], true);
    }

    #[test]
    fn routed_accounts_peer_gets_intact_parameters_and_daemon_attested_caller() {
        let shared = Arc::new(Shared::default());
        let ids = fixture("oauth").unwrap();
        let peer = RecordingRoutingPeer::new("oauth", ids.clone()).unwrap();
        shared
            .routed_account_peers
            .lock()
            .unwrap()
            .insert("session".into(), peer.clone());
        let mut router = Router {
            shared,
            session: "session".into(),
            runner_slot: runner_declaration(),
            callers: Default::default(),
        };
        router.bind(
            (7, 1),
            &Some(subc_protocol::Principal::Reserved {
                module_id: "broca".into(),
            }),
            None,
        );
        let described = router
            .request((7, 1), &json!({"method":"role.describe","params":{}}))
            .unwrap();
        let described: cortexkit_role_routing::describe::RoleDescribe =
            serde_json::from_value(described["result"].clone()).unwrap();
        cortexkit_role_routing::describe::check_describe(&described).unwrap();
        assert!(described.serves("service_tier"));
        let params = json!({"provider":ids["provider"],"model":MODEL,"conversation_key":"conversation",
            "admission_id":"admission","caller":{"runner":"spoofed"},"opaque":{"preserved":true},
            "service_tier":"fast"});
        let request = json!({"method":"route.account_for","params":params});
        let answer = router.request((7, 1), &request).unwrap();
        assert_eq!(
            answer["result"]["account"]["credential_id"],
            ids["credential_id"]
        );
        assert_eq!(answer["result"]["service_tier_chosen"], "fast");
        let calls = peer.calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].runner, "broca");
        assert_eq!(calls[0].body, params);
        router.bind((7, 1), &None, None);
        assert!(router.request((7, 1), &request).is_err());
        assert_eq!(peer.calls().len(), 1);
        router.bind(
            (7, 1),
            &Some(subc_protocol::Principal::Reserved {
                module_id: "broca".into(),
            }),
            None,
        );
        router.runner_slot["follows_account_choice"] = Value::Bool(false);
        assert!(router.request((7, 1), &request).is_err());
        assert_eq!(peer.calls().len(), 1);
    }

    #[test]
    fn withdrawal_adapter_forwards_routing_requests_and_frames_only_its_peer_errors() {
        use subc_client_rs::HandlerOutcome;
        let session = "cf-card_withdrawal_routing-2";
        let has_release = |session| {
            let manifest = serde_json::to_value(router_manifest(session)).unwrap();
            manifest["provides"][0]["operations"]
                .as_array()
                .unwrap()
                .iter()
                .any(|op| op["name"] == "route.account_release")
        };
        assert!(has_release(session));
        assert!(!has_release("cf-routed-account-portable-oauth"));
        let shared = Arc::new(Shared::default());
        let peer = RecordingRoutingPeer::new("oauth", fixture("oauth").unwrap()).unwrap();
        peer.set_account_refusal(Some("spend_limit_reached".into()));
        shared
            .routed_account_peers
            .lock()
            .unwrap()
            .insert(session.into(), peer.clone());
        let mut router = Router {
            shared,
            session: session.into(),
            runner_slot: runner_declaration(),
            callers: Default::default(),
        };
        let route = (3, 5);
        let params = json!({"provider":"anthropic","model":"fixture-model","conversation_key":"fixture-session",
            "admission_id":"original-id","card":"ask","caller":{"runner":"body-is-not-identity"},"opaque":[null,7]});
        let admit = json!({"method":"route.account_for","params":params});
        assert!(router.request(route, &admit).is_err());
        assert!(peer.calls().is_empty());
        let capabilities = vec!["actual-open-capability".to_owned()];
        router.bind(
            route,
            &Some(subc_protocol::Principal::Reserved {
                module_id: "broca".into(),
            }),
            Some(&capabilities),
        );
        assert_eq!(
            router.reply(router.request(route, &admit)),
            HandlerOutcome::Error {
                code: "spend_limit_reached".into(),
                message: "scripted routing refusal".into()
            }
        );
        let release = json!({"admission_id":"original-id","opaque":"must-survive"});
        // The routing peer journals releases even when it has no spending card configured.
        assert!(router
            .request(
                route,
                &json!({"method":"route.account_release","params":release})
            )
            .is_err());
        let calls = peer.calls();
        assert_eq!(calls.len(), 2);
        for (call, method, body) in [
            (&calls[0], "route.account_for", params),
            (&calls[1], "route.account_release", release),
        ] {
            assert_eq!(call.runner, "broca");
            assert_eq!(call.consumer_capabilities.as_ref(), Some(&capabilities));
            assert_eq!(call.method, method);
            assert_eq!(call.body, body);
        }
        let detail = json!({"card_id":"fixture-card","opaque":[null,7]});
        let answer =
            json!({"error":{"code":"spend_limit_reached","message":"with card","detail":detail}});
        assert_eq!(
            router.reply(Ok(answer.clone())),
            HandlerOutcome::ErrorWithDetail {
                code: "spend_limit_reached".into(),
                message: "with card".into(),
                detail
            }
        );
        router.session = "cf-routed-account-portable-oauth".into();
        assert_eq!(
            router.reply(Ok(answer.clone())),
            HandlerOutcome::Response(serde_json::to_vec(&answer).unwrap())
        );
    }

    #[test]
    fn routed_accounts_native_configuration_removes_mock_bypass() {
        let root = broca_test_support::scratch_root()
            .join(format!("routed-configuration-{}", std::process::id()));
        std::fs::create_dir_all(&root).unwrap();
        let mut daemon =
            json!({"modules":{"broca":{"env":{"BROCA_PROVIDER_BASE_URL":"http://wrong.invalid"}}}});
        let mut settings = json!({});
        configure(
            &root,
            "http://127.0.0.1:7/v1",
            "provider-overrides",
            &mut daemon,
            &mut settings,
        )
        .unwrap();
        assert!(daemon["modules"]["broca"]["env"]
            .get("BROCA_PROVIDER_BASE_URL")
            .is_none());
        assert_eq!(settings["account_selection"]["routing_module"], ROUTER);
        assert_eq!(
            settings["providers"]["anthropic"]["base_url"],
            "http://127.0.0.1:7"
        );
        assert_eq!(
            settings["providers"]["openai"]["base_url"],
            "http://127.0.0.1:7/v1"
        );
        let methods: Value =
            serde_json::from_slice(&std::fs::read(root.join("routed-auth-methods.json")).unwrap())
                .unwrap();
        assert_eq!(
            methods["defaults"],
            json!({"anthropic":"oauth","openai":"chatgpt","google":"antigravity"})
        );
        seed_structured_output_catalog(&root).unwrap();
        seed_catalog(&root, "http://127.0.0.1:7/v1", "native-session").unwrap();
        let catalog: Value =
            serde_json::from_slice(&std::fs::read(root.join("catalog/fusiform-lkg.json")).unwrap())
                .unwrap();
        assert!(catalog["models"]
            .get(format!("anthropic/{PLAN_MODEL_PREFIX}native-session"))
            .is_some());
        assert!(catalog["models"]
            .get(format!("openai/{PLAN_MODEL_PREFIX}native-session"))
            .is_some());
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn routed_accounts_websocket_fixture_answers_actual_flat_response_create() {
        use tokio_tungstenite::tungstenite::Message;
        let shared = Arc::new(Shared::default());
        let session = "cf-routed-account-websocket";
        shared.scripts.lock().unwrap().insert(
            session.into(),
            Script {
                turns: vec![cortexkit_role_llm_runner_conformance::ScriptedTurn::new(
                    vec![ScriptedPart::Text("routed fixture text".into())],
                )],
            },
        );
        let peer = RecordingRoutingPeer::new("chatgpt", fixture("chatgpt").unwrap()).unwrap();
        shared
            .routed_account_peers
            .lock()
            .unwrap()
            .insert(session.into(), peer.clone());
        let url = start_model(shared.clone())
            .await
            .replacen("http://", "ws://", 1)
            + "/responses";
        let (mut socket, _) = tokio_tungstenite::connect_async(url).await.unwrap();
        socket
            .send(Message::Text(
                json!({"type":"response.create","model":MODEL,"input":[],
            "prompt_cache_key":broca_provider::hash::clamp_prompt_cache_key(session)})
                .to_string()
                .into(),
            ))
            .await
            .unwrap();
        let mut delta = false;
        loop {
            let frame = broca_test_support::wait_for(
                "routed WebSocket fixture event",
                socket.next(),
                || "waiting for completion".into(),
            )
            .await
            .unwrap()
            .unwrap();
            let Message::Text(text) = frame else {
                continue;
            };
            let value: Value = serde_json::from_str(&text).unwrap();
            if value["type"] == "response.output_text.delta" {
                assert_eq!(value["delta"], "routed fixture text");
                delta = true;
            }
            if value["type"] == "response.completed" {
                assert_eq!(value["response"]["status"], "completed");
                break;
            }
        }
        assert!(delta);
        assert_eq!(shared.requests.lock().unwrap()[session].len(), 1);
        assert!(
            peer.calls().is_empty(),
            "model traffic synthesized a routing call"
        );
        socket.close(None).await.unwrap();
    }

    #[tokio::test]
    async fn routed_accounts_chatgpt_fixture_completes_actual_provider_decoder() {
        let shared = Arc::new(Shared::default());
        let session = "cf-routed-account-provider";
        shared.scripts.lock().unwrap().insert(
            session.into(),
            Script {
                turns: vec![cortexkit_role_llm_runner_conformance::ScriptedTurn::new(
                    vec![ScriptedPart::Text("provider fixture text".into())],
                )],
            },
        );
        let peer = RecordingRoutingPeer::new("chatgpt", fixture("chatgpt").unwrap()).unwrap();
        shared
            .routed_account_peers
            .lock()
            .unwrap()
            .insert(session.into(), peer.clone());
        let url = start_model(shared.clone()).await;
        let mut frozen = broca_provider::families::openai_responses_chatgpt_frozen_config(format!(
            "{PLAN_MODEL_PREFIX}{session}"
        ));
        frozen.base_url = Some(url);
        frozen.prompt_cache_key = Some(broca_provider::hash::clamp_prompt_cache_key(session));
        frozen.chatgpt_wire = Some(broca_provider::chatgpt_wire::ChatgptWire {
            profile: broca_provider::chatgpt_wire::ChatgptWireProfile::Codex0163,
            user_agent: "conformance".into(),
            originator: "codex_cli_rs".into(),
            session_id: session.into(),
            thread_id: session.into(),
            installation_id: "fixture-installation".into(),
            window_id: "fixture-window".into(),
            turn_id: "fixture-turn".into(),
            turn_started_at_unix_ms: 1,
            reasoning_summary: None,
        });
        let provider = broca_provider::live_provider_with_options(
            Some(broca_provider::build_provider_http_client()),
            frozen,
            broca_provider::wire::AuthHandle::None,
            broca_provider::ProviderOptions {
                auth_method: Some("chatgpt".into()),
                ..Default::default()
            },
        )
        .unwrap();
        provider.bind_run_transport(&broca_protocol::BindIdentity::new(
            "/fixture", "broca", session,
        ));
        let options =
            broca_protocol::request::CallOptions::new(vec![broca_protocol::Message::new(
                broca_protocol::Role::User,
                vec![broca_protocol::ContentBlock::Text {
                    text: "answer briefly".into(),
                }],
            )]);
        let mut events = provider.step(broca_protocol::StepId(1), &options).await;
        let mut completed = false;
        let mut websocket = false;
        let mut observed = vec![];
        while let Some(event) =
            broca_test_support::wait_for("ChatGPT fixture provider event", events.recv(), || {
                "waiting for actual provider completion".into()
            })
            .await
        {
            observed.push(format!("{event:?}"));
            match event {
                broca_protocol::NormalizedEvent::Control(
                    broca_protocol::ProviderControl::StepFinished { .. },
                ) => completed = true,
                broca_protocol::NormalizedEvent::Control(
                    broca_protocol::ProviderControl::AttemptFinished { attempt },
                ) => websocket |= attempt.transport.as_deref() == Some("websocket"),
                _ => {}
            }
        }
        assert!(
            completed && websocket,
            "the actual provider did not complete a WebSocket attempt: completed={completed}, websocket={websocket}, fixture_errors={:?}, events={observed:?}",
            shared.evidence.lock().unwrap()
        );
        assert_eq!(shared.requests.lock().unwrap()[session].len(), 1);
        assert!(
            peer.calls().is_empty(),
            "provider traffic synthesized a routing call"
        );
    }
}
