// An HTTP stand-in for a model provider's host, and runs on the paid-key pool through the
// production executor.

struct CapturedResumeRequest {
    headers: String,
    body: Vec<u8>,
}

struct ResumeHttpFixture {
    url: String,
    requests: Arc<Mutex<Vec<CapturedResumeRequest>>>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for ResumeHttpFixture {
    fn drop(&mut self) { self.task.abort(); }
}

async fn resume_http_fixture() -> ResumeHttpFixture {
    resume_http_fixture_with_body(None).await
}

async fn resume_http_fixture_with_body(script: Option<&'static str>) -> ResumeHttpFixture {
    resume_http_fixture_with_response(move |_| script.map(|body| (200, body.to_owned()))).await
}

async fn resume_http_fixture_with_response(
    script: impl Fn(&str) -> Option<(u16, String)> + Send + 'static,
) -> ResumeHttpFixture {
    resume_http_fixture_with_gate(script, None).await
}

async fn resume_http_fixture_with_gate(
    script: impl Fn(&str) -> Option<(u16, String)> + Send + 'static,
    first_reply: Option<tokio::sync::oneshot::Receiver<()>>,
) -> ResumeHttpFixture {
    let gates = first_reply.into_iter().map(|gate| (0, gate)).collect();
    resume_http_fixture_with_gates(script, gates).await
}

async fn resume_http_fixture_with_gates(
    script: impl Fn(&str) -> Option<(u16, String)> + Send + 'static,
    mut gates: std::collections::BTreeMap<usize, tokio::sync::oneshot::Receiver<()>>,
) -> ResumeHttpFixture {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/v1", listener.local_addr().unwrap());
    let requests = Arc::new(Mutex::new(Vec::new()));
    let captured = Arc::clone(&requests);
    let task = tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut bytes = Vec::new();
            let mut buffer = [0u8; 4096];
            let split = loop {
                let n = stream.read(&mut buffer).await.unwrap();
                assert!(n > 0, "request must contain HTTP headers");
                bytes.extend_from_slice(&buffer[..n]);
                if let Some(split) = bytes.windows(4).position(|w| w == b"\r\n\r\n") { break split + 4; }
            };
            let headers = String::from_utf8(bytes[..split].to_vec()).unwrap();
            // Refuse the ChatGPT WebSocket upgrade so only rendered HTTP requests are captured.
            if headers.starts_with("GET ") {
                stream.write_all(b"HTTP/1.1 426 Upgrade Required\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
                continue;
            }
            let length: usize = headers.lines().find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("content-length").then(|| value.trim().parse().unwrap())
            }).unwrap();
            while bytes.len() < split + length {
                let n = stream.read(&mut buffer).await.unwrap();
                assert!(n > 0, "request must contain the complete body");
                bytes.extend_from_slice(&buffer[..n]);
            }
            let anthropic = headers.lines().next().unwrap().contains("/messages ");
            let reply = script(&headers);
            let index = {
                let mut captured = captured.lock().unwrap();
                let index = captured.len();
                captured.push(CapturedResumeRequest {
                    headers,
                    body: bytes[split..split + length].to_vec(),
                });
                index
            };
            if let Some(release) = gates.remove(&index) {
                release.await.unwrap();
            }
            let (status, body) = reply.as_ref().map(|(status, body)| (*status, body.as_str())).unwrap_or_else(|| (200,
                if anthropic {
                    "data: {\"type\":\"message_start\",\"message\":{\"id\":\"resume\",\"role\":\"assistant\",\"content\":[],\"usage\":{\"input_tokens\":1}}}\n\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"done\"}}\n\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":1}}\n\ndata: {\"type\":\"message_stop\"}\n\n"
                } else {
                    "data: {\"id\":\"resume\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"done\"},\"finish_reason\":null}]}\n\ndata: {\"id\":\"resume\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":1}}\n\ndata: [DONE]\n\n"
                },
            ));
            let content_type = if status == 200 { "text/event-stream" } else { "application/json" };
            let response = format!("HTTP/1.1 {status} Fixture\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
            stream.write_all(response.as_bytes()).await.unwrap();
        }
    });
    ResumeHttpFixture { url, requests, task }
}

/// Admit and run one fresh run of `claude-haiku-4-5` under `provider` through the production
/// executor, on a session in the session store, with its vault (`listing`) and an HTTP stand-in
/// for Anthropic's host. Returns the request the stand-in received and the config the run froze.
async fn borrowed_rows_run(
    label: &str,
    provider: &str,
    listing: Arc<broca_module_serve::account_routing::ListingCache>,
) -> (CapturedResumeRequest, broca_core::RunConfig) {
    borrowed_rows_run_with(label, provider, listing, None).await
}

/// [`borrowed_rows_run`] with the reasoning variant the send names.
async fn borrowed_rows_run_with(
    label: &str,
    provider: &str,
    listing: Arc<broca_module_serve::account_routing::ListingCache>,
    variant: Option<&str>,
) -> (CapturedResumeRequest, broca_core::RunConfig) {
    let root = fresh_vault_root(label);
    let server = resume_http_fixture().await;
    let vault = CapturingVaultDaemon::start(&root).await;
    let executor = executor_with_vault_addressing(&root, &vault, Duration::from_secs(2), listing,
        supervised_broca_identity()).await
        .with_provider_overrides(broca_module_serve::provider_overrides::ProviderOverrides::parse(
            &serde_json::json!({"providers": {"anthropic": {"base_url": server.url}}}).to_string(),
        ).unwrap());
    let mut req = drift_request(&root);
    req.run_id = broca_protocol::RunId("borrowed".into());
    req.model = broca_protocol::request::ModelHandle::new(provider, "claude-haiku-4-5");
    req.variant = variant.map(str::to_owned);
    // A variant's thinking budget needs an output cap above it.
    req.generation.max_output_tokens = Some(if variant.is_some() { 32_000 } else { 1024 });
    req.input = vec![broca_protocol::Message::new(broca_protocol::Role::User,
        vec![broca_protocol::ContentBlock::Text { text: "hello".into() }])];
    let mut session = store_session().await;
    let parts = broca_session_loop::parts::SharedParts::new(Box::new(
        broca_session_loop::parts::MemoryParts::default(),
    ));
    // The send names the API-key method, as a pool route's caller does.
    let auth = broca_protocol::AuthRequest { method: "apikey".into(), account: None, pool: None,
        credential_id: None };
    let end = serve_store_run_with_control(&executor, &mut session, &parts, req.clone(),
        broca_module::executor::StoreRunMode::Fresh, Default::default(), Some(auth)).await;
    vault.assert_healthy();
    match end.result {
        Ok(finished) => assert_eq!(finished.reason, RunFinishReason::Completed, "{provider}"),
        Err(error) => panic!("{provider}: {error:?}"),
    }
    let (writer, _link) = broca_session_loop::shared::ActorWriter::new(&session, None);
    let config = store_history(&writer, &parts).await.unwrap().prior_run
        .expect("the run started").config;
    if provider == "anthropic-platform" && variant.is_none() {
        Box::pin(recorded_tier_reader::assert_recovery(&executor, &session, &parts, req, &server)).await;
    }
    let request = server.requests.lock().unwrap().pop().expect("one model call");
    drop(executor);
    let _ = std::fs::remove_dir_all(root);
    (request, config)
}

/// A paid Anthropic key filed under `anthropic-platform`, a provider the catalog lacks, runs on
/// Anthropic's rows: the provider receives the same request a plain `anthropic` key run sends,
/// with the key in `x-api-key` and no Claude Code persona, the run freezes the borrowed provider
/// and the pool key that paid, and its spend names `anthropic`.
#[tokio::test]
async fn a_pool_key_run_borrows_anthropic_rows_and_renders_the_same_request() {
    // It replaces the process-wide catalog, so it runs in a child process of its own.
    if !run_catalog_drift_child("a_pool_key_run_borrows_anthropic_rows_and_renders_the_same_request") {
        return;
    }
    let _catalog = install_test_catalog();
    let pool = {
        let cache = Arc::new(broca_module_serve::account_routing::ListingCache::default());
        cache.store(broca_subc::vault::ScopedList { credentials: vec![serde_json::from_value(
            serde_json::json!({"id": "apikey:anthropic:acct1", "type": "apikey", "categories": ["llm"],
                "serves": ["anthropic"], "state": "active", "record_version": 1,
                "operations": ["read"], "auth_method": "apikey",
                "provider_ids": ["anthropic-platform"]})).unwrap()],
            grants: 1, grant_tuples: vec![], view: "fixture".into() });
        cache
    };
    let (borrowed, config) = borrowed_rows_run("pool-borrowed", "anthropic-platform", pool).await;
    let (plain, _) = borrowed_rows_run("pool-plain", "anthropic",
        listed_credentials([("apikey:anthropic", "apikey:anthropic")])).await;

    assert_eq!(borrowed.body, plain.body, "the borrowed run renders Anthropic's request");
    let body: serde_json::Value = serde_json::from_slice(&borrowed.body).unwrap();
    assert_eq!(body["model"], "claude-haiku-4-5");
    let headers = borrowed.headers.to_ascii_lowercase();
    assert!(borrowed.headers.lines().next().unwrap().contains("/messages "), "{headers}");
    assert!(headers.contains("x-api-key:"), "a paid key goes in x-api-key");
    assert!(!headers.contains("authorization:"), "and never as a bearer token");
    assert!(!String::from_utf8_lossy(&borrowed.body).contains("Claude Code"),
        "a paid key run carries no Claude Code persona");

    assert_eq!(config.model.provider_module_id, "anthropic-platform", "the caller's provider is kept");
    assert_eq!(config.served_provider.as_deref(), Some("anthropic"));
    let selection = config.auth_selection.as_ref().expect("a vault run freezes its selection");
    assert_eq!(selection.credential_id, "apikey:anthropic-platform", "keyed on the caller's route");
    assert_eq!(selection.resolved_credential_id.as_deref(), Some("apikey:anthropic:acct1"),
        "and paid by the pool key the vault lists");
    assert_eq!(config.billed_provider(), "anthropic", "its spend names the rows it borrowed");
}

#[derive(Default)]
struct OpenAiPlatformRouting {
    requests: Mutex<Vec<serde_json::Value>>,
    refuse: std::sync::atomic::AtomicBool,
    unavailable: std::sync::atomic::AtomicBool,
    /// Routing declares no service levels.
    tierless: std::sync::atomic::AtomicBool,
    /// Routing's description can't be read.
    tiers_unreadable: std::sync::atomic::AtomicBool,
    #[cfg(all(debug_assertions, feature = "test-clock", feature = "test-hooks"))]
    other_keys: std::sync::atomic::AtomicBool,
    /// How often a run read routing's description for service levels.
    tier_probes: std::sync::atomic::AtomicUsize,
    /// The level routing answers instead of the one asked for; null leaves it out.
    answered_tier: Mutex<Option<serde_json::Value>>,
    output_limit: Mutex<Option<u32>>,
    /// Runs once, while routing answers the next admission: after the run's listing was read
    /// for its candidates and before its first model call.
    during_admission: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

#[async_trait::async_trait]
impl broca_module_serve::account_routing::RoutingTransport for OpenAiPlatformRouting {
    #[cfg(all(debug_assertions, feature = "test-clock", feature = "test-hooks"))]
    async fn capability(
        &self,
        name: &str,
    ) -> broca_module_serve::routing_capabilities::CapabilitySupport {
        use broca_module_serve::routing_capabilities::CapabilitySupport;
        if name == cortexkit_role_routing::capabilities::ACCOUNT_FOR_OTHER_KEY
            && self.other_keys.load(std::sync::atomic::Ordering::Relaxed)
        {
            CapabilitySupport::Declared
        } else {
            CapabilitySupport::Unknown
        }
    }

    async fn service_tier_supported(&self) -> Result<bool, String> {
        use std::sync::atomic::Ordering::Relaxed;
        self.tier_probes.fetch_add(1, Relaxed);
        if self.tiers_unreadable.load(Relaxed) {
            return Err("fixture could not read routing's description".into());
        }
        Ok(!self.tierless.load(Relaxed))
    }

    async fn request(&self, body: Vec<u8>) -> broca_module_serve::account_routing::RoutingReply {
        use serde_json::{json, Value};
        let request: Value = serde_json::from_slice(&body).unwrap();
        if request["method"] != "route.account_for" {
            return Ok(Ok(br#"{"result":{}}"#.to_vec()));
        }
        let params = &request["params"];
        if let Some(during) = self.during_admission.lock().unwrap().take() {
            during();
        }
        let account = if params["provider"] == "openai" {
            json!({"provider":"openai", "account_id":"acct-chatgpt",
                "credential_id":"chatgpt:openai", "method":"chatgpt"})
        } else {
            // A rig with keys at several providers offers only the asked provider's own keys.
            let offered = params["candidates"]["accounts"].as_array().map_or(&[][..], |rows| rows);
            let key = offered.iter().map(|row| &row["credential_id"])
                .find(|id| **id == OPENAI_ALIAS_KEY)
                .or_else(|| offered.first().map(|row| &row["credential_id"]))
                .cloned().unwrap_or_else(|| json!(OPENAI_ALIAS_KEY));
            json!({"provider":params["provider"], "account_id":key, "credential_id":key, "method":"apikey"})
        };
        let mut result = json!({"account":account});
        if let Some(decision) = params["decision_id"].as_str() {
            let admission = params["admission_id"].as_str().expect("a decision needs an admission");
            assert!(!admission.is_empty() && !decision.is_empty());
            result["admission"] = json!({"id":admission});
            result["reason"] = json!({"decision_id":decision});
            // A grant says by when its run must have started.
            let end = std::time::SystemTime::now() + std::time::Duration::from_secs(60);
            let end = end.duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as u64;
            result["pin"] = json!({"admission_valid_until_ms":end});
        }
        if let Some(output) = *self.output_limit.lock().unwrap() {
            result["limits"] = json!({"output_tokens":output,"source":{"output_tokens":{"from":"rule"}}});
        }
        let tier = self.answered_tier.lock().unwrap().clone()
            .unwrap_or_else(|| params["service_tier"].clone());
        if !tier.is_null() {
            result["service_tier_chosen"] = tier;
        }
        self.requests.lock().unwrap().push(request);
        if self.unavailable.load(std::sync::atomic::Ordering::Relaxed) {
            return Err("fixture could not open the routing route".into());
        }
        if self.refuse.load(std::sync::atomic::Ordering::Relaxed) {
            return Ok(Err(br#"{"code":"no_eligible_account","message":"no eligible account"}"#.to_vec()));
        }
        Ok(Ok(serde_json::to_vec(&json!({"result":result})).unwrap()))
    }
}

/// The account route selects keys from `openai-platform`; both `openai` and `openai-platform`
/// model handles render and bill against the `openai` catalog row.
#[tokio::test]
async fn openai_platform_account_route_uses_openai_wire_and_rates() {
    use broca_module_serve::account_routing::{ListingCache, RoutingClient};
    use serde_json::json;

    if !run_catalog_drift_child("openai_platform_account_route_uses_openai_wire_and_rates") {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("openai-platform-account-route");
    let http = resume_http_fixture().await;
    let vault = CapturingVaultDaemon::start(&root).await;
    let routing = Arc::new(OpenAiPlatformRouting::default());
    let pool = Arc::new(ListingCache::default());
    let keys = ["apikey:openai", "apikey:openai:fixture-b", "apikey:openai:fixture-c", "apikey:openai:fixture-d"];
    pool.store(broca_subc::vault::ScopedList {
        credentials: keys.iter().map(|id| serde_json::from_value(json!({
            "id": id, "type": "apikey", "categories": ["llm-provider"], "state": "active",
            "record_version": 1, "operations": ["read"], "auth_method": "apikey",
            "provider_ids": ["openai-platform"], "serves": ["openai"],
            "fusiform_provider_id": "openai",
        })).unwrap()).collect(),
        grants: 1, grant_tuples: vec![], view: "fixture".into(),
    });
    let executor = executor_with_vault_addressing(
        &root, &vault, Duration::from_secs(2), pool, supervised_broca_identity(),
    ).await.with_routing(Arc::new(RoutingClient::new(routing.clone(), Default::default())))
      .with_provider_overrides(broca_module_serve::provider_overrides::ProviderOverrides::parse(
          &json!({"providers":{"openai":{"base_url":http.url}}}).to_string(),
      ).unwrap());

    for provider in ["openai", "openai-platform"] {
        let mut req = drift_request(&root);
        let run_id = broca_protocol::RunId(format!("run-{provider}"));
        req.run_id = run_id.clone();
        req.model = broca_protocol::request::ModelHandle::new(provider, "test-standard-only");
        req.account_route = Some(broca_protocol::request::AccountRoute::new("openai-platform", "test-standard-only"));
        req.generation.max_output_tokens = Some(1024);
        req.input = vec![broca_protocol::Message::new(broca_protocol::Role::User,
            vec![broca_protocol::ContentBlock::Text { text: "hello".into() }])];
        let bind = req.session.clone();
        let mut session = store_session().await;
        let parts = broca_session_loop::parts::SharedParts::new(Box::new(
            broca_session_loop::parts::MemoryParts::default(),
        ));
        let end = serve_store_run_with_control(&executor, &mut session, &parts, req.clone(),
            broca_module::executor::StoreRunMode::Fresh, Default::default(), Some(broca_protocol::AuthRequest {
                method: "apikey".into(), account: None, pool: None, credential_id: None,
            })).await;
        assert_eq!(end.result.unwrap().reason, RunFinishReason::Completed, "{provider}");
        let (records, _) = broca_session_loop::billing::run_billing_inputs(&session, &run_id.0, &bind, &parts).await.unwrap();
        let segments = broca_core::billing::compute_segments_for_run(&records, &run_id, "instance");
        let [spend] = segments.as_slice() else { panic!("expected one billed spend segment") };
        assert_eq!(spend.resolved_credential_id.as_deref(), Some("apikey:openai:fixture-b"));
        assert_eq!(spend.charge_basis, None, "a new fact records no charge basis");
        assert_eq!((&*spend.provider, &*spend.model), ("openai", "test-standard-only"));
        let prices = broca_catalog::catalog().unwrap()
            .warm_cost_schedule(&spend.provider, &spend.model).unwrap();
        assert_eq!((prices.input, prices.output), (Some(1.0), Some(2.0)));
        if provider == OPENAI_ALIAS {
            Box::pin(recorded_tier_reader::assert_recovery(&executor, &session, &parts, req, &http)).await;
        }
    }

    let requests = routing.requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    for request in requests.iter() {
        let params = &request["params"];
        assert_eq!(params["provider"], "openai-platform");
        let offered: Vec<_> = params["candidates"]["accounts"].as_array().unwrap().iter()
            .map(|account| account["credential_id"].as_str().unwrap()).collect();
        assert_eq!(offered, keys);
    }
    let requests = http.requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    for request in requests.iter() {
        assert!(request.headers.lines().next().unwrap().contains("/v1/chat/completions "));
        assert!(request.headers.to_lowercase().contains("authorization: bearer "));
        let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
        assert_eq!(body["model"], "test-standard-only");
    }
    vault.assert_healthy();
}

const OPENAI_ALIAS: &str = "openai-platform";
const OPENAI_ALIAS_KEY: &str = "apikey:openai:fixture-b";

fn openai_alias_row(provider: &str, serves: &[&str]) -> serde_json::Value {
    serde_json::json!({
        "id":OPENAI_ALIAS_KEY, "type":"apikey", "categories":["llm-provider"],
        "state":"active", "record_version":1, "operations":["read"],
        "auth_method":"apikey", "provider_ids":[provider], "serves":serves,
        "fusiform_provider_id":"openai",
    })
}

fn chatgpt_row() -> serde_json::Value {
    serde_json::json!({"id":"chatgpt:openai", "type":"chatgpt", "categories":["llm-provider"],
        "state":"active", "record_version":1, "operations":["read"], "auth_method":"chatgpt",
        "provider_ids":["openai"], "serves":["openai"], "account_id":"acct-chatgpt"})
}

/// Keep `rows` as the vault's latest listing, read by a list call that starts now. Only a listing
/// stored with its ticket feeds the charge basis the spending check reads; `ListingCache::store`
/// alone updates account routing's rows and leaves every sign-in's coverage unknown.
fn list_rows(
    listing: &broca_module_serve::account_routing::ListingCache,
    rows: Vec<serde_json::Value>,
    view: &str,
) {
    let ticket = listing.list_ticket();
    listing.store_listed(ticket, serde_json::from_value(serde_json::json!({
        "credentials":rows, "grants":1, "grant_tuples":[], "view":view,
    })).unwrap());
}

/// An executor whose credentials come from `vault` and whose providers all answer at `url`.
async fn alias_executor(
    root: &std::path::Path,
    vault: &CapturingVaultDaemon,
    listing: Arc<broca_module_serve::account_routing::ListingCache>,
    url: &str,
) -> LiveLoopExecutor {
    let host = serde_json::json!({"base_url":url});
    let providers = serde_json::json!({"providers":{
        "openai":host, "fireworks-ai":host, "google":host, "xai":host,
    }});
    executor_with_vault_addressing(
        root, vault, Duration::from_secs(2), listing, supervised_broca_identity(),
    ).await.with_provider_overrides(
        broca_module_serve::provider_overrides::ProviderOverrides::parse(&providers.to_string()).unwrap(),
    )
}

struct AliasTierRig {
    serve: TierServeRig,
    vault: CapturingVaultDaemon,
    listing: Arc<broca_module_serve::account_routing::ListingCache>,
    http: ResumeHttpFixture,
    routing: Arc<OpenAiPlatformRouting>,
    export: Arc<broca_store::SqliteStore>,
}

impl AliasTierRig {
    async fn start(
        root: &std::path::Path,
        rows: Vec<serde_json::Value>,
        budget: Option<&budget_request_samples::AdmissionBudget>,
    ) -> Self {
        Self::start_with_routing(root, rows, budget, true).await
    }

    async fn start_with_routing(
        root: &std::path::Path,
        rows: Vec<serde_json::Value>,
        budget: Option<&budget_request_samples::AdmissionBudget>,
        enable_routing: bool,
    ) -> Self {
        use broca_module_serve::account_routing::ListingCache;
        use serde_json::json;

        let chatgpt = rows.iter().any(|row| row["id"] == "chatgpt:openai");
        let listing = budget.map_or_else(|| Arc::new(ListingCache::default()), |budget| budget.listing.clone());
        list_rows(&listing, rows, "fixture");
        let vault = CapturingVaultDaemon::start(root).await;
        if chatgpt {
            vault.record.lock().unwrap().credential_replies.insert(
                "chatgpt:openai".into(), [json!({"result": {
                    "payload": chatgpt_test_token(1, false).into_bytes(),
                    "record_version": 1, "account_id":"acct-chatgpt",
                    "hosts":["127.0.0.1"],
                }})].into(),
            );
        }
        let http = resume_http_fixture_with_response(|headers| {
            headers.lines().next().unwrap().contains("/responses ")
                .then(|| (200, CHATGPT_TIER_REPLY.to_owned()))
        }).await;
        Self::start_on(root, listing, vault, http, budget, enable_routing).await
    }

    async fn start_on(
        root: &std::path::Path,
        listing: Arc<broca_module_serve::account_routing::ListingCache>,
        vault: CapturingVaultDaemon,
        http: ResumeHttpFixture,
        budget: Option<&budget_request_samples::AdmissionBudget>,
        enable_routing: bool,
    ) -> Self {
        use broca_module_serve::account_routing::RoutingClient;

        let routing = Arc::new(OpenAiPlatformRouting::default());
        let mut executor = alias_executor(root, &vault, listing.clone(), &http.url).await;
        if enable_routing {
            executor = executor.with_routing(Arc::new(RoutingClient::new(routing.clone(), Default::default())));
        }
        if let Some(budget) = budget {
            executor = executor.with_spend_budget(budget.client.clone());
        }
        let export = Arc::new(broca_store::SqliteStore::open(root.join("run-index.db")).unwrap());
        let billing = broca_module::store_billing::StoreBilling {
            index: export.clone(),
        };
        let serve = TierServeRig::start_in(root, None, executor, None, Some(billing)).await;
        serve.registry.set_plan_admitter(Arc::new(HeadSelectionAdmitter));
        Self { serve, vault, listing, http, routing, export }
    }

    async fn config(&self, run: &str) -> broca_core::RunConfig {
        use broca_session_store::record::Record;
        let view = self.serve.runtime.current_view(&self.serve.session).await.unwrap().unwrap();
        let class = self.serve.runtime.class_of(&self.serve.session).unwrap().unwrap();
        let parts = self.serve.runtime.parts_for(class, view.head().cipher());
        let start = self.serve.records().await.into_iter().find_map(|record| match record {
            Record::RunStart(start) if start.run_id == run => Some(start),
            _ => None,
        }).expect("admitted run start");
        broca_session_loop::run::run_config_of_start(&start, parts).unwrap()
    }

    async fn assert_paid_send(&mut self, sent: &subc_protocol::Frame, provider: &str, model: &str, tier: &str, sends: usize) {
        use serde_json::{json, Value};

        let run = tier_run(sent);
        let (_, done) = self.serve.ended(&run).await;
        let result = tier_reply(&done);
        assert_eq!(result["result"]["state"], "completed", "{result}");
        assert_eq!(result["result"]["usage"].get("service_tier_applied"),
            (tier != "standard").then(|| json!(tier)).as_ref(), "{result}");
        let config = self.config(&run).await;
        assert_eq!(config.model.provider_module_id, provider);
        assert_eq!(config.model.model_id, model);
        assert_eq!(config.served_provider.as_deref(), (provider == OPENAI_ALIAS).then_some("openai"));
        let auth = config.auth_selection.unwrap();
        assert_eq!(auth.auth_method.as_deref(), Some("apikey"));
        assert_eq!(auth.resolved_credential_id.as_deref(), Some(OPENAI_ALIAS_KEY));
        let wire_tier = match tier { "fast" => "priority", "standard" => "default", tier => tier };
        let frozen = config.frozen_render_config;
        assert_eq!(frozen["service_tier"], wire_tier);
        assert!(frozen["speed"].is_null(), "{frozen}");
        assert!(frozen["wire_mode"].is_null(), "{frozen}");
        assert_eq!(frozen["wire_model_id"], model);
        let (segment, _) = exported_tier_usage(&self.export, &run).await;
        let segment: Value = serde_json::from_slice(&segment).unwrap();
        assert_eq!(segment["provider"], "openai", "{segment}");
        assert_eq!(segment["model"], model, "{segment}");
        assert!(segment.get("charge_basis").is_none(), "{segment}");
        assert_eq!(segment["resolved_credential_id"], OPENAI_ALIAS_KEY, "{segment}");
        let routing = self.routing.requests.lock().unwrap();
        assert_eq!(routing.len(), sends);
        let params = &routing.last().unwrap()["params"];
        assert_eq!(params["provider"], OPENAI_ALIAS);
        assert_eq!(params["model"], model);
        assert_eq!(params["service_tier"], tier);
        assert_eq!(params["candidates"]["accounts"], json!([
            {"account_id":OPENAI_ALIAS_KEY, "credential_id":OPENAI_ALIAS_KEY}
        ]));
        let requests = self.http.requests.lock().unwrap();
        assert_eq!(requests.len(), sends);
        let request = requests.last().unwrap();
        assert!(request.headers.starts_with("POST /v1/chat/completions "), "{}", request.headers);
        assert!(request.headers.to_ascii_lowercase().contains("authorization: bearer "));
        let body: Value = serde_json::from_slice(&request.body).unwrap();
        assert_eq!(body["model"], model);
        assert_eq!(body["service_tier"], wire_tier);
    }

    async fn close(self, root: &std::path::Path) {
        self.serve.close().await;
        self.vault.assert_healthy();
        drop(self.vault);
        drop(self.export);
        std::fs::remove_dir_all(root).unwrap();
    }

    async fn assert_unsent(&self, routing_requests: usize) {
        assert!(self.http.requests.lock().unwrap().is_empty());
        assert_eq!(self.routing.requests.lock().unwrap().len(), routing_requests);
        assert!(self.vault.scoped_reads().is_empty());
        assert!(!self.serve.records().await.iter().any(|record| {
            matches!(record, broca_session_store::record::Record::RunStart(_))
        }));
    }
}

#[tokio::test]
async fn saved_paid_alias_runs_at_its_selected_tier() {
    if !run_catalog_drift_child("saved_paid_alias_runs_at_its_selected_tier") {
        return;
    }
    use serde_json::json;
    let _catalog = install_queued_ultrafast_catalog();
    for (tier, routed) in [("fast", false), ("fast", true), ("ultrafast", false), ("ultrafast", true), ("standard", false)] {
        let root = fresh_vault_root("saved-paid-alias-tier");
        let mut rig = AliasTierRig::start(&root, vec![openai_alias_row(OPENAI_ALIAS, &["openai"])], None).await;
        let model = json!({"provider":OPENAI_ALIAS, "model":"test-ultrafast"});
        let mut plan_model = model.clone();
        plan_model["service_tier"] = json!(tier);
        let mut params = json!({"prompt":"first", "send_id":"first", "plan":selection_plan(Some(plan_model))});
        if routed {
            params["account_route"] = model.clone();
        }
        if tier == "standard" {
            params["service_tier"] = json!(tier);
        }
        let first = rig.serve.call("session.send", params).await;
        rig.assert_paid_send(&first, OPENAI_ALIAS, "test-ultrafast", tier, 1).await;

        // A later send can name the same model without any auth or account-route hints.
        let mut params = json!({"prompt":"later", "send_id":"later", "model":model});
        if tier == "standard" {
            params["service_tier"] = json!(tier);
        }
        let later = rig.serve.call("session.send", params).await;
        rig.assert_paid_send(&later, OPENAI_ALIAS, "test-ultrafast", tier, 2).await;
        if tier == "fast" && routed {
            let native = rig.serve.call("session.send", json!({
                "prompt":"native", "send_id":"native-explicit", "service_tier":"standard",
                "model":{"provider":"openai", "model":"test-standard-only"},
                "account_route":{"provider":OPENAI_ALIAS, "model":"test-standard-only"},
                "auth":{"method":"apikey"},
            })).await;
            rig.assert_paid_send(&native, "openai", "test-standard-only", "standard", 3).await;
        }
        rig.close(&root).await;
    }
}

fn assert_unsupported_tier(frame: &subc_protocol::Frame) {
    assert_eq!(frame.header.ty, subc_protocol::FrameType::Error, "{}", String::from_utf8_lossy(&frame.body));
    let reply = tier_reply(frame);
    assert_eq!(reply["code"], "invalid_params", "{reply}");
    assert_eq!(reply["detail"], serde_json::json!({"field":"service_tier", "reason":"unsupported_tier"}), "{reply}");
}

#[tokio::test]
async fn unresolved_paid_alias_never_guesses_a_catalog_provider() {
    if !run_catalog_drift_child("unresolved_paid_alias_never_guesses_a_catalog_provider") {
        return;
    }
    use serde_json::json;
    let _catalog = install_tier_catalog(true);
    assert!(broca_catalog::catalog().unwrap().serves_provider("anthropic"));
    for (rows, message) in [
        (vec![], "no usable sign-in or key for the provider 'openai-platform'"),
        (vec![openai_alias_row(OPENAI_ALIAS, &[])], "its credentials name no catalog provider"),
        (vec![openai_alias_row(OPENAI_ALIAS, &["openai", "anthropic"])], "its credentials serve several catalog providers (anthropic, openai)"),
    ] {
        let no_key = rows.is_empty();
        let root = fresh_vault_root("unresolved-paid-alias");
        let mut rig = AliasTierRig::start(&root, rows, None).await;
        for tier in ["fast", "ultrafast", "standard"] {
            let reply = rig.serve.call("session.send", json!({
                "prompt":"hello", "send_id":tier, "service_tier":tier,
                "model":{"provider":OPENAI_ALIAS,"model":"test-ultrafast"},
            })).await;
            if tier == "standard" {
                assert_eq!(reply.header.ty, subc_protocol::FrameType::Error);
                let error = tier_reply(&reply);
                assert!(error["message"].as_str().unwrap().contains(message), "{error}");
                if no_key {
                    assert_eq!(error["code"], "provider_not_signed_in", "{error}");
                    assert_eq!(
                        error["detail"],
                        json!({
                            "class":"permanent", "provider":OPENAI_ALIAS, "model":"test-ultrafast"
                        }),
                        "{error}"
                    );
                } else {
                    assert_eq!(error["code"], "open_failed", "{error}");
                }
            } else {
                assert_unsupported_tier(&reply);
            }
            rig.assert_unsent(0).await;
        }
        rig.close(&root).await;
    }
}

#[tokio::test]
async fn priced_paid_alias_still_obeys_tier_and_routing_refusals() {
    if !run_catalog_drift_child("priced_paid_alias_still_obeys_tier_and_routing_refusals") {
        return;
    }
    use serde_json::json;
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("paid-alias-refused");
    let rows = vec![openai_alias_row(OPENAI_ALIAS, &["openai"]), chatgpt_row()];
    let mut rig = AliasTierRig::start(&root, rows, None).await;
    let refused_plan = selection_plan(Some(json!({"provider":OPENAI_ALIAS,
        "model":"test-fast-only", "service_tier":"ultrafast"})));
    let reply = rig.serve.call("session.send", json!({
        "prompt":"hello", "send_id":"unpriced-plan", "plan":refused_plan,
    })).await;
    assert_eq!(reply.header.ty, subc_protocol::FrameType::Error);
    let reply = tier_reply(&reply);
    assert_eq!(reply["code"], "invalid_params", "{reply}");
    assert_eq!(reply["detail"], json!({"field":"plan.model.service_tier", "reason":"unsupported_tier"}), "{reply}");
    rig.assert_unsent(0).await;

    let mut params = json!({"prompt":"hello", "send_id":"unpriced", "service_tier":"ultrafast",
        "model":{"provider":OPENAI_ALIAS,"model":"test-fast-only"}});
    let reply = rig.serve.call("session.send", params.clone()).await;
    assert_unsupported_tier(&reply);
    rig.assert_unsent(0).await;

    params["model"]["model"] = json!("test-ultrafast");
    params["send_id"] = json!("routing-refused");
    rig.routing.refuse.store(true, std::sync::atomic::Ordering::Relaxed);
    let reply = rig.serve.call("session.send", params).await;
    assert_eq!(reply.header.ty, subc_protocol::FrameType::Error);
    let reply = tier_reply(&reply);
    assert_eq!(reply["code"], "account_limit_exhausted", "{reply}");
    assert_eq!(reply["detail"]["class"], "transient", "{reply}");
    assert_eq!(reply["detail"]["routing_code"], "no_eligible_account", "{reply}");
    rig.assert_unsent(1).await;
    rig.close(&root).await;
}

/// A saved key can change from plan-covered to metered without a model change.
/// A second key on the same route must not supply the selected key's answer.
#[tokio::test]
async fn spend_limit_follows_the_selected_keys_current_vault_answer() {
    if !run_catalog_drift_child("spend_limit_follows_the_selected_keys_current_vault_answer") {
        return;
    }
    use serde_json::json;
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("key-coverage");
    let budget = budget_request_samples::AdmissionBudget::start(&root, 1).await;
    let rows = |covered: bool| {
        let mut selected = openai_alias_row(OPENAI_ALIAS, &["openai"]);
        let mut other = selected.clone();
        other["id"] = json!("apikey:openai:fixture-a");
        let basis = |included: bool| if included { "subscription_included" } else { "metered_api" };
        selected["charge_basis"] = json!(basis(covered));
        selected["charge_basis_source"] = json!("override");
        other["charge_basis"] = json!(basis(!covered));
        other["charge_basis_source"] = json!("override");
        vec![other, selected]
    };
    let mut rig = AliasTierRig::start(&root, rows(true), Some(&budget)).await;
    let plan = selection_plan(Some(json!({"provider":OPENAI_ALIAS, "model":"test-ultrafast"})));
    let first = rig.serve.call("session.send", json!({"prompt":"first", "send_id":"first", "plan":plan})).await;
    let run = tier_run(&first);
    selection_completed(&mut rig.serve, &run).await;
    let auth = rig.config(&run).await.auth_selection.unwrap();
    assert_eq!(auth.resolved_credential_id.as_deref(), Some(OPENAI_ALIAS_KEY));
    assert_eq!(rig.http.requests.lock().unwrap().len(), 1);
    assert_eq!(budget.verdicts().len(), 0, "a covered API key needs no reservation");

    // The resolved id takes precedence over a routing key. On old selections,
    // only a recorded method proves that an unresolved key is a vault id.
    use broca_session_loop::spend_limit::BudgetOwner as _;
    let mut historical = auth;
    historical.credential_id = "apikey:openai:fixture-a".into();
    assert!(!budget.client.needs_check(&historical));
    historical.credential_id = OPENAI_ALIAS_KEY.into();
    historical.resolved_credential_id = Some("apikey:openai:fixture-a".into());
    assert!(budget.client.needs_check(&historical));
    historical.resolved_credential_id = None;
    historical.auth_method = Some("apikey".into());
    assert!(!budget.client.needs_check(&historical));
    historical.auth_method = None;
    assert!(budget.client.needs_check(&historical));

    list_rows(&rig.listing, rows(false), "changed");
    let later = rig.serve.call("session.send", json!({"prompt":"again", "send_id":"later"})).await;
    let run = tier_run(&later);
    selection_completed(&mut rig.serve, &run).await;
    assert_eq!(rig.http.requests.lock().unwrap().len(), 2);
    let asks = budget.verdicts();
    assert_eq!(asks.len(), 2, "a paid follow-up opens once and extends once");
    assert_eq!(asks[0].request_id, run);
    assert_eq!(asks[1].request_id, format!("{run}:step-1"));
    assert_eq!(asks[1].credential_id.as_deref(), Some(OPENAI_ALIAS_KEY));
    assert!(asks[1].est_cost_nanos > 0);
    budget.finish().await;
    rig.close(&root).await;
}

#[tokio::test]
async fn spend_limit_unknown_coverage_does_not_infer_a_plan_from_chatgpt() {
    if !run_catalog_drift_child("spend_limit_unknown_coverage_does_not_infer_a_plan_from_chatgpt") {
        return;
    }
    use serde_json::json;
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("unknown-coverage");
    let budget = budget_request_samples::AdmissionBudget::start(&root, 1).await;
    let mut rig = AliasTierRig::start(&root, vec![chatgpt_row()], Some(&budget)).await;
    let reply = rig.serve.call("session.send", json!({"prompt":"check", "send_id":"unknown",
        "model":{"provider":"openai", "model":"test-standard-only"}})).await;
    let run = tier_run(&reply);
    selection_completed(&mut rig.serve, &run).await;
    assert_eq!(rig.http.requests.lock().unwrap().len(), 1);
    let asks = budget.verdicts();
    assert_eq!(asks.len(), 2, "a missing answer needs a spending check");
    assert_eq!(asks[0].request_id, run);
    assert_eq!(asks[1].request_id, format!("{run}:step-1"));
    assert_eq!(asks[1].credential_id.as_deref(), Some("chatgpt:openai"));
    assert!(asks[1].est_cost_nanos > 0);
    budget.finish().await;
    rig.close(&root).await;
}

#[tokio::test]
async fn spend_limit_first_quote_matches_routed_request_body() {
    if !run_catalog_drift_child("spend_limit_first_quote_matches_routed_request_body") {
        return;
    }
    use serde_json::{json, Value};
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("paid-alias-output-limit");
    let budget = budget_request_samples::AdmissionBudget::start(&root, 1).await;
    let rows = vec![openai_alias_row(OPENAI_ALIAS, &["openai"])];
    let mut rig = AliasTierRig::start(&root, rows, Some(&budget)).await;
    *rig.routing.output_limit.lock().unwrap() = Some(64);
    let plan = selection_plan(Some(json!({"provider":OPENAI_ALIAS, "model":"test-ultrafast", "service_tier":"fast"})));
    let send = rig.serve.call("session.send", json!({"prompt":"example", "send_id":"first",
        "plan":plan, "generation":{"max_output_tokens":100}})).await;
    rig.assert_paid_send(&send, OPENAI_ALIAS, "test-ultrafast", "fast", 1).await;
    let input = {
        let requests = rig.http.requests.lock().unwrap();
        let body: Value = serde_json::from_slice(&requests[0].body).unwrap();
        assert_eq!(body["max_completion_tokens"], 64);
        assert!(body.get("max_tokens").is_none());
        requests[0].body.len() as u64 / 4
    };
    let verdicts = budget.verdicts();
    assert_eq!(verdicts.len(), 2);
    assert_eq!(verdicts[0].est_cost_nanos, 0);
    assert_eq!(verdicts[1].request_id, format!("{}:step-1", tier_run(&send)));
    assert_eq!(verdicts[1].est_cost_nanos, (input * 2 + 64 * 3) * 1_000);
    budget.finish().await;
    rig.close(&root).await;
}

#[tokio::test]
async fn paid_alias_followup_checks_its_applied_price_without_metering_chatgpt() {
    if !run_catalog_drift_child("paid_alias_followup_checks_its_applied_price_without_metering_chatgpt") {
        return;
    }
    use serde_json::{json, Value};
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("paid-alias-budget");
    let budget = budget_request_samples::AdmissionBudget::start(&root, 2).await;
    let mut plan = chatgpt_row();
    plan["charge_basis"] = json!("subscription_included");
    plan["charge_basis_source"] = json!("plan");
    let rows = vec![openai_alias_row(OPENAI_ALIAS, &["openai"]), plan];
    let mut rig = AliasTierRig::start(&root, rows, Some(&budget)).await;
    let plan = selection_plan(Some(json!({"provider":OPENAI_ALIAS, "model":"test-ultrafast", "service_tier":"fast"})));
    let first = rig.serve.call("session.send", json!({"prompt":"first", "send_id":"first",
        "plan":plan, "generation":{"max_output_tokens":100}})).await;
    rig.assert_paid_send(&first, OPENAI_ALIAS, "test-ultrafast", "fast", 1).await;
    let later = rig.serve.call("session.send", json!({"prompt":"later", "send_id":"later",
        "service_tier":"ultrafast", "generation":{"max_output_tokens":100}})).await;
    rig.assert_paid_send(&later, OPENAI_ALIAS, "test-ultrafast", "ultrafast", 2).await;

    // The explicit native model has no Ultrafast API prices; its own sign-in is a subscription.
    let native = rig.serve.call("session.send", json!({"prompt":"native", "send_id":"native",
        "model":{"provider":"openai", "model":"test-standard-only"}, "service_tier":"ultrafast"})).await;
    let native = tier_run(&native);
    let (_, done) = rig.serve.ended(&native).await;
    let result = tier_reply(&done);
    assert_eq!(result["result"]["state"], "completed", "{result}");
    assert_eq!(result["result"]["usage"]["service_tier_applied"], "ultrafast");
    let config = rig.config(&native).await;
    assert_eq!(config.model.provider_module_id, "openai");
    assert_eq!(config.model.model_id, "test-standard-only");
    assert_eq!(config.served_provider, None);
    let auth = config.auth_selection.unwrap();
    assert_eq!(auth.auth_method.as_deref(), Some("chatgpt"));
    let frozen = config.frozen_render_config;
    assert_eq!(frozen["service_tier"], "ultrafast");
    assert!(frozen["speed"].is_null() && frozen["wire_mode"].is_null(), "{frozen}");
    assert_eq!(frozen["wire_model_id"], "test-standard-only");
    let (segment, _) = exported_tier_usage(&rig.export, &native).await;
    let segment: Value = serde_json::from_slice(&segment).unwrap();
    assert_eq!(segment["provider"], "openai", "{segment}");
    assert_eq!(segment["model"], "test-standard-only", "{segment}");
    assert_eq!(segment["resolved_credential_id"], "chatgpt:openai", "{segment}");
    // The fact records no charge basis: the spending tracker values it.
    assert!(segment.get("charge_basis").is_none(), "{segment}");
    {
        let requests = rig.http.requests.lock().unwrap();
        assert_eq!(requests.len(), 3);
        assert!(chatgpt_header_is(&requests[2].headers, "chatgpt-account-id", "acct-chatgpt"));
        let body: Value = serde_json::from_slice(&requests[2].body).unwrap();
        assert_eq!(body["model"], "test-standard-only");
        assert_eq!(body["service_tier"], "ultrafast");
        let routing = rig.routing.requests.lock().unwrap();
        assert_eq!(routing.len(), 3);
        assert_eq!(routing[2]["params"]["provider"], "openai");
        assert_eq!(routing[2]["params"]["model"], "test-standard-only");

        // Paid turns each open at zero then extend once at the price of their own frozen mode.
        let verdicts = budget.verdicts();
        assert_eq!(verdicts.len(), 4, "{verdicts:?}");
        for (index, (run, input_rate, output_rate)) in [(tier_run(&first), 2, 3), (tier_run(&later), 3, 4)].into_iter().enumerate() {
            let [opening, step] = &verdicts[index*2..index*2+2] else { unreachable!() };
            assert_eq!(opening.request_id, run);
            assert_eq!(opening.est_cost_nanos, 0);
            assert_eq!(step.request_id, format!("{run}:step-1"));
            assert_eq!(step.credential_id.as_deref(), Some(OPENAI_ALIAS_KEY));
            let input_tokens = requests[index].body.len() as u64 / 4;
            assert_eq!(step.est_cost_nanos, (input_tokens * input_rate + 100 * output_rate) * 1_000);
        }
    }
    budget.finish().await;
    rig.close(&root).await;
}

/// A send on the paid-key pool route that names a reasoning variant sends it: the borrowed rows'
/// reasoning options resolve it as they do for the same send on `anthropic`.
#[tokio::test]
async fn a_pool_key_run_sends_the_variant_it_was_asked_for() {
    if !run_catalog_drift_child("a_pool_key_run_sends_the_variant_it_was_asked_for") {
        return;
    }
    let _catalog = install_test_catalog();
    let pool = {
        let cache = Arc::new(broca_module_serve::account_routing::ListingCache::default());
        cache.store(broca_subc::vault::ScopedList { credentials: vec![serde_json::from_value(
            serde_json::json!({"id": "apikey:anthropic:acct1", "type": "apikey", "categories": ["llm"],
                "serves": ["anthropic"], "state": "active", "record_version": 1,
                "operations": ["read"], "auth_method": "apikey",
                "provider_ids": ["anthropic-platform"]})).unwrap()],
            grants: 1, grant_tuples: vec![], view: "fixture".into() });
        cache
    };
    let (borrowed, _) =
        borrowed_rows_run_with("pool-variant", "anthropic-platform", pool, Some("high")).await;
    let (plain, _) = borrowed_rows_run_with("plain-variant", "anthropic",
        listed_credentials([("apikey:anthropic", "apikey:anthropic")]), Some("high")).await;
    let body: serde_json::Value = serde_json::from_slice(&borrowed.body).unwrap();
    let plain_body: serde_json::Value = serde_json::from_slice(&plain.body).unwrap();
    assert!(plain_body["thinking"].is_object(), "the plain run sends the variant: {plain_body}");
    assert_eq!(body["thinking"], plain_body["thinking"]);
    assert_eq!(body["output_config"], plain_body["output_config"]);
}

/// What one run on the gateway fixture sent the gateway and froze.
struct GatewayRun {
    request: CapturedResumeRequest,
    config: broca_records::record::RunConfig,
    segments: Vec<broca_core::billing::SpendSegment>,
    gateway_root: String,
}

/// Runs one turn with a company AI gateway key, filed under the gateway's own provider id
/// `anthropic-gw-acme`: the vault serves it with the gateway's address, the header and scheme
/// that carry it, and fixed headers. `auth` is the send's own `auth` member. The caller must
/// run in a catalog child process, because this installs the process-wide test catalog.
async fn gateway_run(label: &str, auth: Option<broca_protocol::AuthRequest>) -> GatewayRun {
    let _catalog = install_test_catalog();
    let root = fresh_vault_root(label);
    let server = resume_http_fixture().await;
    // The stand-in answers under `/v1`; the gateway's root stands in for Anthropic's, so the
    // request path `/v1/messages` lands below it.
    let gateway_root = server.url.trim_end_matches("/v1").to_owned();
    let vault = CapturingVaultDaemon::start(&root).await;
    vault.record.lock().unwrap().credential_replies.insert(
        "apikey:anthropic-gw-acme".into(),
        std::collections::VecDeque::from([serde_json::json!({"result": {
            "payload": "gateway-key".as_bytes(), "expires_at_ms": null, "record_version": 1,
            "credential_id": "apikey:anthropic-gw-acme", "hosts": ["127.0.0.1"],
            "base_url": gateway_root, "auth": {"header": "authorization", "scheme": "bearer"},
            "headers": {"x-team": "engineering"}, "invalid_key": null,
        }})]),
    );
    let listing = Arc::new(broca_module_serve::account_routing::ListingCache::default());
    listing.store(broca_subc::vault::ScopedList {
        credentials: vec![serde_json::from_value(serde_json::json!({
            "id": "apikey:anthropic-gw-acme", "type": "apikey", "categories": ["llm-gateway"],
            "serves": ["anthropic"], "state": "active", "record_version": 1,
            "operations": ["read", "list"], "auth_method": "gateway",
            "provider_ids": ["anthropic-gw-acme"]}))
        .unwrap()],
        grants: 1,
        grant_tuples: vec![],
        view: "fixture".into(),
    });
    // No provider override: the gateway's address comes from its credential alone.
    let executor = executor_with_vault_addressing(
        &root,
        &vault,
        Duration::from_secs(2),
        listing,
        supervised_broca_identity(),
    )
    .await;
    let mut req = drift_request(&root);
    req.run_id = broca_protocol::RunId("gateway".into());
    req.model = broca_protocol::request::ModelHandle::new("anthropic-gw-acme", "claude-haiku-4-5");
    req.generation.max_output_tokens = Some(1024);
    req.input = vec![broca_protocol::Message::new(
        broca_protocol::Role::User,
        vec![broca_protocol::ContentBlock::Text { text: "hello".into() }],
    )];
    let mut session = store_session().await;
    let parts = broca_session_loop::parts::SharedParts::new(Box::new(
        broca_session_loop::parts::MemoryParts::default(),
    ));
    let end = serve_store_run_with_control(
        &executor,
        &mut session,
        &parts,
        req,
        broca_module::executor::StoreRunMode::Fresh,
        Default::default(),
        auth,
    )
    .await;
    vault.assert_healthy();
    match end.result {
        Ok(finished) => assert_eq!(finished.reason, RunFinishReason::Completed),
        Err(error) => panic!("{error:?}"),
    }
    let (writer, _link) = broca_session_loop::shared::ActorWriter::new(&session, None);
    let config = store_history(&writer, &parts)
        .await
        .unwrap()
        .prior_run
        .expect("the run started")
        .config;
    let gateway = server.requests.lock().unwrap().pop().expect("one model call");
    let (records, _) = broca_session_loop::billing::run_billing_inputs(
        &session,
        "gateway",
        &broca_protocol::BindIdentity::new(&root, "test", "session"),
        &parts,
    )
    .await
    .unwrap();
    let segments = broca_core::billing::compute_segments_for_run(&records, &broca_protocol::RunId("gateway".into()), "instance");
    drop(executor);
    let _ = std::fs::remove_dir_all(root);
    GatewayRun {
        request: gateway,
        config,
        segments,
        gateway_root,
    }
}

/// A send naming the gateway's method goes to the gateway, with the gateway's header, scheme
/// and fixed headers, renders a paid key's request, and is priced at Anthropic's rates.
#[tokio::test]
async fn a_gateway_key_run_goes_to_its_gateway_with_the_gateways_headers() {
    // It replaces the process-wide catalog, so it runs in a child process of its own.
    if !run_catalog_drift_child("a_gateway_key_run_goes_to_its_gateway_with_the_gateways_headers")
    {
        return;
    }
    let auth = broca_protocol::AuthRequest {
        method: "gateway".into(),
        account: None,
        pool: None,
        credential_id: None,
    };
    let GatewayRun {
        request: gateway,
        config,
        segments,
        gateway_root,
    } = gateway_run("gateway-key", Some(auth)).await;
    let (plain, _) = borrowed_rows_run(
        "gateway-plain",
        "anthropic",
        listed_credentials([("apikey:anthropic", "apikey:anthropic")]),
    )
    .await;

    let request_line = gateway.headers.lines().next().unwrap().to_owned();
    assert!(request_line.contains(" /v1/messages "), "{request_line}");
    let headers = gateway.headers.to_ascii_lowercase();
    assert!(headers.contains("authorization: bearer gateway-key"), "the key in the gateway's header");
    assert!(headers.contains("x-team: engineering"), "with the gateway's fixed headers");
    assert!(!headers.contains("x-api-key:"), "and never in Anthropic's own header");
    assert_eq!(gateway.body, plain.body, "a gateway run renders a paid key's request");
    assert!(!String::from_utf8_lossy(&gateway.body).contains("Claude Code"));

    assert_eq!(config.model.provider_module_id, "anthropic-gw-acme");
    assert_eq!(config.served_provider.as_deref(), Some("anthropic"));
    assert_eq!(
        config.frozen_render_config["base_url"],
        serde_json::json!(gateway_root),
        "the run freezes the gateway's address, so a resume sends there"
    );
    let selection = config.auth_selection.as_ref().expect("a vault run freezes its selection");
    assert_eq!(selection.resolved_credential_id.as_deref(), Some("apikey:anthropic-gw-acme"));
    assert_eq!(config.billed_provider(), "anthropic", "its spend names the rows it borrowed");
    assert_eq!(segments.len(), 1);
    assert_eq!(segments[0].provider, "anthropic", "the provider the spend is priced as");
    assert_eq!(
        segments[0].charge_basis, None,
        "the fact records no charge basis: the spending tracker prices it"
    );
    // Sample files for the modules that read these bytes, written only when asked: the
    // gateway run's spend segment (the usage export's `segment_json`), its frozen run config
    // and the request the gateway received, through the serializers the export and the session
    // store use. The key is synthetic.
    if let Some(dir) = std::env::var_os("BROCA_GATEWAY_SAMPLES") {
        let dir = std::path::PathBuf::from(dir);
        std::fs::create_dir_all(&dir).unwrap();
        let write = |name: &str, bytes: &[u8]| std::fs::write(dir.join(name), bytes).unwrap();
        write(
            "gateway-run-export-fact-segment.json",
            &serde_json::to_vec_pretty(&segments[0]).unwrap(),
        );
        write(
            "gateway-run-frozen-run-config.json",
            &serde_json::to_vec_pretty(&config).unwrap(),
        );
        write("gateway-run-request-body.json", &gateway.body);
        write("gateway-run-request-headers.txt", gateway.headers.as_bytes());
    }
}

/// A send with no `auth` member on the gateway's provider id is a gateway run too: the vault
/// lists only gateway keys under that id, so the method is `gateway`. Prefrontal sends gateway
/// routes this way, because routing's `route.select` names the provider and no method.
#[tokio::test]
async fn a_send_without_auth_on_a_gateway_provider_runs_on_the_gateway_key() {
    if !run_catalog_drift_child("a_send_without_auth_on_a_gateway_provider_runs_on_the_gateway_key")
    {
        return;
    }
    let run = gateway_run("gateway-no-auth", None).await;
    let headers = run.request.headers.to_ascii_lowercase();
    assert!(headers.contains("authorization: bearer gateway-key"), "the gateway's key and header");
    assert!(headers.contains("x-team: engineering"), "with the gateway's fixed headers");
    assert_eq!(run.config.frozen_render_config["base_url"], serde_json::json!(run.gateway_root));
    let selection = run.config.auth_selection.as_ref().expect("a vault run freezes its selection");
    assert_eq!(selection.credential_id, "gateway:anthropic-gw-acme", "the gateway method");
    assert_eq!(selection.resolved_credential_id.as_deref(), Some("apikey:anthropic-gw-acme"));
    assert_eq!(run.segments.len(), 1);
    assert_eq!(run.segments[0].charge_basis, None);
}
