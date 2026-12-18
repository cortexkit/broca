// End to end: an OpenCode Go model refused as retired, through the production store run and
// the production fork call, with an HTTP 410 stand-in provider, a synthetic vault and a
// stand-in router. Nothing here reaches a real provider or router.

const GO_MODEL: &str = "deepseek-v4-pro";
const GO_RETIRED_BODY: &str = r#"{"error":{"type":"ModelDeprecated","message":"Model deepseek-v4-pro has been deprecated. Use deepseek-v4.1-flash instead."}}"#;

/// A router that admits every Go run on its one key, keeps every request, and declares the
/// retirement group and its prerequisite when `declares`.
#[derive(Default)]
struct RetirementRouting {
    requests: Mutex<Vec<serde_json::Value>>,
    declares: bool,
}

#[async_trait::async_trait]
impl broca_module_serve::account_routing::RoutingTransport for RetirementRouting {
    async fn observe_backoff_supported(&self) -> Result<bool, String> {
        Ok(self.declares)
    }
    async fn capability(
        &self,
        name: &str,
    ) -> broca_module_serve::routing_capabilities::CapabilitySupport {
        use broca_module_serve::routing_capabilities::CapabilitySupport;
        use cortexkit_role_routing::capabilities::OBSERVE_MODEL_RETIRED;
        if self.declares && name == OBSERVE_MODEL_RETIRED {
            CapabilitySupport::Declared
        } else {
            CapabilitySupport::NotDeclared
        }
    }
    async fn request(&self, body: Vec<u8>) -> broca_module_serve::account_routing::RoutingReply {
        let request: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let admit = request["method"] == "route.account_for";
        self.requests.lock().unwrap().push(request);
        if !admit {
            return Ok(Ok(br#"{"result":{}}"#.to_vec()));
        }
        Ok(Ok(serde_json::to_vec(&serde_json::json!({"result": {"account": {
            "provider": "opencode-go", "account_id": "apikey:opencode-go",
            "credential_id": "apikey:opencode-go", "method": "apikey",
        }}}))
        .unwrap()))
    }
}

impl RetirementRouting {
    fn observed(&self) -> Vec<serde_json::Value> {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .filter(|request| request["method"] == "route.account_observe")
            .map(|request| request["params"].clone())
            .collect()
    }
}

/// One fresh routed run of the Go model through the production store run, against a provider
/// that refuses every request as a retired model. Returns how the run ended, the reports
/// routing got, and how many requests the provider got.
async fn go_retired_store_run(
    label: &str,
    declares: bool,
) -> (
    Result<RunFinishReason, String>,
    Vec<serde_json::Value>,
    usize,
) {
    use broca_module_serve::account_routing::{ListingCache, RoutingClient};
    let root = fresh_vault_root(label);
    let http = resume_http_fixture_with_response(|_| Some((410, GO_RETIRED_BODY.to_owned()))).await;
    let vault = CapturingVaultDaemon::start(&root).await;
    let routing = Arc::new(RetirementRouting {
        declares,
        ..Default::default()
    });
    let listing = Arc::new(ListingCache::default());
    listing.store(broca_subc::vault::ScopedList {
        credentials: vec![serde_json::from_value(serde_json::json!({
            "id": "apikey:opencode-go", "type": "apikey", "categories": ["llm-provider"],
            "state": "active", "record_version": 1, "operations": ["read"],
            "auth_method": "apikey", "provider_ids": ["opencode-go"], "serves": ["opencode-go"],
        }))
        .unwrap()],
        grants: 1,
        grant_tuples: vec![],
        view: "fixture".into(),
    });
    let executor = executor_with_vault_addressing(
        &root,
        &vault,
        Duration::from_secs(2),
        listing,
        supervised_broca_identity(),
    )
    .await
    .with_routing(Arc::new(RoutingClient::new(routing.clone(), Default::default())))
    .with_provider_overrides(
        broca_module_serve::provider_overrides::ProviderOverrides::parse(
            &serde_json::json!({"providers": {"opencode-go": {"base_url": http.url}}}).to_string(),
        )
        .unwrap(),
    );
    let mut req = drift_request(&root);
    req.run_id = broca_protocol::RunId(format!("{label}-run"));
    req.model = broca_protocol::request::ModelHandle::new("opencode-go", GO_MODEL);
    req.generation.max_output_tokens = Some(1024);
    req.input = vec![broca_protocol::Message::new(
        broca_protocol::Role::User,
        vec![broca_protocol::ContentBlock::Text {
            text: "hello".into(),
        }],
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
        Some(broca_protocol::AuthRequest {
            method: "apikey".into(),
            account: None,
            pool: None,
            credential_id: None,
        }),
    )
    .await;
    let ended = end
        .result
        .map(|finished| finished.reason)
        .map_err(|error| format!("{error:?}"));
    let observed = broca_test_support::wait_until("routing hears the run end", || {
        let routing = Arc::clone(&routing);
        async move {
            let observed = routing.observed();
            if observed.iter().any(|params| params["kind"] == "run_finished") {
                Ok(observed)
            } else {
                Err(format!("{} reports so far", observed.len()))
            }
        }
    })
    .await;
    let calls = http.requests.lock().unwrap().len();
    vault.assert_healthy();
    drop(executor);
    let _ = std::fs::remove_dir_all(root);
    (ended, observed, calls)
}

fn report_kinds(reports: &[serde_json::Value]) -> Vec<&str> {
    reports
        .iter()
        .map(|params| params["kind"].as_str().unwrap())
        .collect()
}

/// A fresh routed run on an OpenCode Go model whose provider answers 410 `ModelDeprecated`
/// sends routing one `model_retired` after the refused attempt's report and before the run's
/// end, under the run's own admission, naming the model the admission was asked for and the
/// suggestion. The provider is asked once and no provider message reaches routing. The same run
/// against a router not declaring the group sends exactly the other reports.
#[tokio::test]
async fn a_routed_go_run_refused_as_retired_reports_it_between_attempt_and_end() {
    if !run_catalog_drift_child("a_routed_go_run_refused_as_retired_reports_it_between_attempt_and_end") {
        return;
    }
    let _catalog = install_test_catalog();
    let (ended, reports, calls) = go_retired_store_run("go-retired-declared", true).await;
    assert_eq!(ended, Ok(RunFinishReason::Error));
    assert_eq!(calls, 1, "the refusal is not re-sent");
    assert_eq!(
        report_kinds(&reports),
        ["admission_started", "attempt", "model_retired", "run_finished"]
    );
    let retired = &reports[2];
    assert_eq!(
        retired["event_id"],
        format!("{}:model_retired", reports[1]["event_id"].as_str().unwrap())
    );
    assert_eq!(retired["admission_id"], "go-retired-declared-run");
    assert_eq!(retired["provider"], "opencode-go");
    assert_eq!(retired["model"], GO_MODEL);
    assert_eq!(retired["provider_code"], "ModelDeprecated");
    assert_eq!(retired["status"], 410);
    assert_eq!(retired["replacement"], "deepseek-v4.1-flash");
    assert!(retired["observed_at_ms"].as_u64().is_some());
    for params in &reports {
        assert!(!params.to_string().contains("deprecated."), "{}", params["kind"]);
    }

    let (ended, quiet, calls) = go_retired_store_run("go-retired-undeclared", false).await;
    assert_eq!(ended, Ok(RunFinishReason::Error));
    assert_eq!(calls, 1);
    assert_eq!(
        report_kinds(&quiet),
        ["admission_started", "attempt", "run_finished"]
    );
}

/// A routed fork call on an OpenCode Go head, whose base request names the head run's model as
/// its target as a base rebuilt from the head's records does, sends one `model_retired` under
/// the fork's own admission and attempt, naming the provider and model of the account route the
/// fork's admission was asked under, before it releases that admission. The fork ends on the
/// ordinary model error.
#[tokio::test]
async fn a_routed_go_fork_refused_as_retired_reports_it_before_its_release() {
    let fork_routing = Arc::new(ForkRouting {
        requests: Mutex::new(Vec::new()),
        reply: Some(fork_chosen("head-account", "apikey:opencode-go", None)),
        release_fails: false,
        fork_of: false,
    });
    struct Declaring(Arc<ForkRouting>);
    #[async_trait::async_trait]
    impl broca_module_serve::account_routing::RoutingTransport for Declaring {
        async fn observe_backoff_supported(&self) -> Result<bool, String> {
            Ok(true)
        }
        async fn capability(
            &self,
            name: &str,
        ) -> broca_module_serve::routing_capabilities::CapabilitySupport {
            use broca_module_serve::routing_capabilities::CapabilitySupport;
            use cortexkit_role_routing::capabilities::OBSERVE_MODEL_RETIRED;
            if name == OBSERVE_MODEL_RETIRED {
                CapabilitySupport::Declared
            } else {
                self.0.capability(name).await
            }
        }
        async fn service_tier_supported(&self) -> Result<bool, String> {
            Ok(true)
        }
        async fn request(&self, body: Vec<u8>) -> broca_module_serve::account_routing::RoutingReply {
            self.0.request(body).await
        }
    }
    let (root, _vault, executor, _unused) =
        fork_fixture("go-retired", Arc::clone(&fork_routing)).await;
    let executor = executor.with_routing(Arc::new(RoutingClient::new(
        Arc::new(Declaring(Arc::clone(&fork_routing))),
        Default::default(),
    )));
    let server =
        resume_http_fixture_with_response(|_| Some((410, GO_RETIRED_BODY.to_owned()))).await;
    let job = go_fork_job(&root, &server.url);
    let outcome = executor.fork_call(job).await;
    assert!(
        matches!(outcome, ForkCallOutcome::ModelFailed { .. }),
        "{outcome:?}"
    );
    assert_eq!(server.requests.lock().unwrap().len(), 1, "one fork step");
    let requests = fork_routing.requests.lock().unwrap();
    let methods: Vec<_> = requests
        .iter()
        .map(|request| {
            (
                request["method"].as_str().unwrap(),
                request["params"]["kind"].as_str().unwrap_or(""),
            )
        })
        .collect();
    assert_eq!(
        methods,
        [
            ("route.account_for", ""),
            ("route.account_observe", "model_retired"),
            ("route.account_observe", "run_finished"),
        ]
    );
    assert_eq!(
        requests[1]["params"],
        serde_json::json!({
            "event_id": "fork-admission:0:model_retired",
            "caller": {"runner": "broca"},
            "kind": "model_retired",
            "admission_id": "fork-admission",
            "provider": "routing-provider",
            "model": "routing-model",
            "provider_code": "ModelDeprecated",
            "status": 410,
            "observed_at_ms": requests[1]["params"]["observed_at_ms"],
            "replacement": "deepseek-v4.1-flash",
        })
    );
    assert!(requests[1]["params"]["observed_at_ms"].as_u64().is_some());
    assert_eq!(requests[2]["params"]["admission_id"], "fork-admission");
}

/// [`fork_job`] on an OpenCode Go head: the head's frozen Go chat config against `url`, its
/// routed key, and a base request whose target model is the head run's model, as the request
/// rebuilt from the head's records carries it.
fn go_fork_job(root: &std::path::Path, url: &str) -> ForkCallJob {
    let mut job = fork_job(root, url);
    let model = broca_protocol::ModelHandle::new("opencode-go", GO_MODEL);
    let mut frozen = broca_provider::families::openai_chat_frozen_config(GO_MODEL);
    frozen.base_url = Some(url.into());
    let config = &mut job.base.config;
    config.model = model.clone();
    config.renderer_version = frozen.renderer_version;
    config.frozen_render_config = serde_json::to_value(&frozen).unwrap();
    config.auth_selection = Some(
        serde_json::from_value(serde_json::json!({
            "credential_id": "apikey:opencode-go", "auth_method": "apikey",
            "account_ref": "head-account",
            "account_decision": {"path": "routed", "admission_id": "head-admission",
                "decision_id": "head-decision", "conversation_key": "head-key"},
        }))
        .unwrap(),
    );
    // The fork call sets the Go session id before it renders, so the expected digest is taken
    // from a render with that id set too.
    frozen.opencode_go_session_id = Some(broca_module_serve::opencode_go_identity::for_session(
        &job.head,
    ));
    job.base.opts.target_model = Some(model.clone());
    job.request.target_model = Some(model);
    let provider = broca_catalog::live::provider_for_recorded_config_with_quota_observer(
        "opencode-go",
        GO_MODEL,
        frozen,
        &AuthMode::Secret("stand-in-token".into()),
        &Default::default(),
        Some(AuthMethod::ApiKey),
        Some("head-account"),
        None,
        build_provider_http_client(),
        &broca_core::clock::Clock::default(),
        None,
    )
    .unwrap();
    job.base.request_body_sha256 =
        broca_core::render::request_digest_hex(&provider.try_render_request(&job.base.opts).unwrap());
    job
}
