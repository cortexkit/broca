// Drive the shipping serve adapter and executor without a native daemon or live credentials.
use broca_protocol::RunId;

struct TierServeRig {
    reader: tokio::io::ReadHalf<tokio::io::DuplexStream>,
    writer: tokio::io::WriteHalf<tokio::io::DuplexStream>,
    serve: tokio::task::JoinHandle<()>,
    registry: Arc<broca_module::LineageRegistry>,
    runtime: Arc<broca_module::store_open::StoreRuntime>,
    session: BindIdentity,
    corr: u64,
    subc: Option<tokio::task::JoinHandle<()>>,
    provider: &'static str,
    vault: Option<CapturingVaultDaemon>,
    service: Option<linked_payer_integration::Service>,
}

impl TierServeRig {
    async fn start(root: &std::path::Path, url: &str) -> Self {
        let (live, subc) = stand_in_executor(root).await;
        Self::start_in(root, Some(url), live, Some(subc), None).await
    }

    async fn start_paid(root: &std::path::Path, url: &str) -> Self {
        let (live, vault) = Self::paid_executor(root, url).await;
        let mut rig = Self::start_with_executor(root, live).await;
        rig.provider = OPENAI_ALIAS;
        rig.vault = Some(vault);
        rig
    }

    async fn paid_executor(
        root: &std::path::Path,
        url: &str,
    ) -> (LiveLoopExecutor, CapturingVaultDaemon) {
        use broca_module_serve::account_routing::{ListingCache, RoutingClient};
        use serde_json::json;

        let listing = Arc::new(ListingCache::default());
        list_rows(&listing, vec![openai_alias_row(OPENAI_ALIAS, &["openai"])], "fixture");
        let vault = CapturingVaultDaemon::start(root).await;
        let live = executor_with_vault_addressing(
            root, &vault, Duration::from_secs(2), listing, supervised_broca_identity(),
        )
        .await
        .with_routing(Arc::new(RoutingClient::new(
            Arc::new(OpenAiPlatformRouting::default()), Default::default(),
        )))
        .with_provider_overrides(
            broca_module_serve::provider_overrides::ProviderOverrides::parse(
                &json!({"providers":{"openai":{"base_url":url}}}).to_string(),
            )
            .unwrap(),
        );
        (live, vault)
    }

    /// A rig whose runs `live` executes, as it is configured.
    async fn start_with_executor(root: &std::path::Path, live: LiveLoopExecutor) -> Self {
        Self::start_in(root, None, live, None, None).await
    }

    async fn start_in(
        root: &std::path::Path,
        url: Option<&str>,
        live: LiveLoopExecutor,
        subc: Option<tokio::task::JoinHandle<()>>,
        billing: Option<broca_module::store_billing::StoreBilling>,
    ) -> Self {
        Self::start_bound(root, url, live, subc, billing, None, None).await
    }

    /// Like [`Self::start_in`], but a session with a scope binds as its owner.
    /// Install the restart clock and enable recovery before the first bind can open the session.
    async fn start_bound(
        root: &std::path::Path,
        url: Option<&str>,
        live: LiveLoopExecutor,
        subc: Option<tokio::task::JoinHandle<()>>,
        billing: Option<broca_module::store_billing::StoreBilling>,
        scope: Option<subc_protocol::scope::ScopeStamp>,
        restart: Option<Arc<broca_module::retention::RetentionService>>,
    ) -> Self {
        Self::start_bound_with_service(root, url, live, subc, billing, scope, restart, None).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn start_bound_with_service(
        root: &std::path::Path,
        url: Option<&str>,
        mut live: LiveLoopExecutor,
        subc: Option<tokio::task::JoinHandle<()>>,
        billing: Option<broca_module::store_billing::StoreBilling>,
        scope: Option<subc_protocol::scope::ScopeStamp>,
        restart: Option<Arc<broca_module::retention::RetentionService>>,
        service: Option<linked_payer_integration::Service>,
    ) -> Self {
        use broca_module::{DefaultOpener, LineageRegistry};
        use subc_protocol::{
            Flags, Frame, FrameType, ModuleHelloAckBody, Priority, PROTOCOL_VERSION,
        };
        live.provider_base_url = url.map(str::to_owned);
        let store = Arc::new(broca_store::SqliteStore::open(root.join("store.db")).unwrap());
        broca_store::session_refs::migrate(
            &root.join("store.db"),
            &broca_store::session_refs::StoredSessions::new(root),
        )
        .unwrap();
        let executor: Arc<dyn RunExecutor> = Arc::new(live);
        let mut key = broca_session_store::keys::DeploymentKey::new(1, &[7; 32]);
        if let Some(service) = &service {
            key = key.creating(service.cipher);
        }
        let mut runtime = broca_module::store_open::StoreRuntime::open(
            root,
            key,
            Arc::clone(&executor),
            std::time::Duration::from_millis(100),
        )
        .await
        .unwrap();
        if let Some(billing) = billing {
            runtime = runtime.with_billing(billing);
        }
        let runtime = Arc::new(runtime);
        let opener = DefaultOpener::new(
            Arc::new(broca_core::FileLeaseStore::new(root.join("leases"))),
            executor,
            Arc::new(broca_module::store_open::StoreSlot::loaded(Arc::clone(&runtime))),
        );
        let registry = LineageRegistry::new(Arc::new(opener));
        let registry = Arc::new(registry);
        if let Some(retention) = restart {
            registry.set_retention_service(retention);
            registry.enable_restart_resumes();
        }
        registry.set_session_address_inventory(store);
        let (client, server) = tokio::io::duplex(1024 * 1024);
        let describer = service.as_ref().map(|service| service.describer.clone());
        let (mut reader, mut writer) = tokio::io::split(client);
        let (read, write) = tokio::io::split(server);
        let handler = registry.clone();
        let serve = tokio::spawn(async move {
            broca_module_serve::serve::serve_connection_configured(
                read,
                write,
                "broca",
                handler.clone(),
                handler,
                broca_module_serve::serve::VaultGauge::not_in_use(),
                None,
                Default::default(),
                None,
                None,
                describer,
            )
            .await
            .unwrap();
        });
        let hello = subc_transport::read_frame(&mut reader)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(hello.header.ty, FrameType::Hello);
        let ack = Frame::build(
            FrameType::HelloAck,
            Flags::new(false, Priority::Passive, false),
            0,
            0,
            hello.header.corr,
            serde_json::to_vec(&ModuleHelloAckBody {
                resume_token: None,
                negotiated_ver: PROTOCOL_VERSION,
                subc_ops: vec![],
                subc_capabilities: service
                    .iter()
                    .map(|_| subc_protocol::scope::CAP_SCOPES_V1.into())
                    .collect(),
                storage: None,
                machine_id: None,
            })
            .unwrap(),
        )
        .unwrap();
        subc_transport::write_frame(&mut writer, &ack)
            .await
            .unwrap();
        // The address this rig's route actually reaches: the same resolution a served bind
        // performs, so a session recorded under another address before 0.34 is still found.
        let session = registry
            .resolve_session_address(&BindIdentity::new("", "tier-test", "session"), None, None)
            .await
            .expect("the session address resolves from the inventory, as a served bind does");
        let mut rig = Self {
            reader,
            writer,
            serve,
            registry,
            runtime,
            session,
            corr: 0,
            subc,
            provider: "openai",
            vault: None,
            service,
        };
        rig.bind_session(
            7,
            "session",
            scope.as_ref().map(|scope| scope.owner.clone()),
            scope,
        )
        .await;
        rig
    }

    async fn bind_session(
        &mut self,
        channel: u16,
        session: &str,
        principal: Option<subc_protocol::Principal>,
        scope: Option<subc_protocol::scope::ScopeStamp>,
    ) {
        let bind = subc_protocol::session::ModuleControlRequest::RouteBind {
            route_channel: channel,
            epoch: 1,
            target: subc_protocol::RouteTarget::ManagementSurface {
                module_id: "broca".into(),
            },
            identity: subc_protocol::BindIdentity::new("tier-test", session),
            principal,
            consumer_capabilities: None,
            admission_facts: None,
            scope,
            role_versions: None,
            call_mode: None,
        };
        let reply = self.exchange(0, serde_json::to_value(bind).unwrap()).await;
        assert_eq!(
            reply.header.ty,
            subc_protocol::FrameType::Response,
            "{}",
            String::from_utf8_lossy(&reply.body)
        );
    }

    async fn exchange(&mut self, channel: u16, value: serde_json::Value) -> subc_protocol::Frame {
        use subc_protocol::{Flags, Frame, FrameType, Priority};
        self.corr += 1;
        let frame = Frame::build(
            FrameType::Request,
            Flags::new(false, Priority::Interactive, false),
            channel,
            u32::from(channel != 0),
            self.corr,
            serde_json::to_vec(&value).unwrap(),
        )
        .unwrap();
        subc_transport::write_frame(&mut self.writer, &frame)
            .await
            .unwrap();
        let reply = loop {
            let frame = subc_transport::read_frame(&mut self.reader)
                .await
                .unwrap()
                .unwrap();
            if frame.header.ty != FrameType::Request {
                break frame;
            }
            let service = self
                .service
                .as_ref()
                .expect("only a scoped rig asks the service");
            if let Some(answer) = service.answer(frame) {
                subc_transport::write_frame(&mut self.writer, &answer)
                    .await
                    .unwrap();
            }
        };
        assert_eq!(reply.header.corr, self.corr);
        reply
    }

    async fn call(&mut self, method: &str, params: serde_json::Value) -> subc_protocol::Frame {
        self.exchange(7, serde_json::json!({"method":method,"params":params}))
            .await
    }

    async fn send(&mut self, id: &str, tier: Option<&str>) -> subc_protocol::Frame {
        let mut params = serde_json::json!({"prompt":"hello","send_id":id,
            "model":self.model("test-ultrafast")});
        if let Some(tier) = tier {
            params["service_tier"] = serde_json::json!(tier);
        }
        self.call("session.send", params).await
    }

    fn model(&self, model: &str) -> serde_json::Value {
        serde_json::json!({"provider": self.provider, "model":model})
    }

    fn fast_selection(&self) -> serde_json::Value {
        let mut model = self.model("test-ultrafast");
        model["service_tier"] = "fast".into();
        model
    }

    async fn ended(&mut self, run: &str) -> (subc_protocol::Frame, subc_protocol::Frame) {
        let registry = self.registry.clone();
        let session = self.session.clone();
        let run_id = RunId(run.to_owned());
        broca_test_support::wait_until("tier run public terminal", || {
            let registry = registry.clone();
            let session = session.clone();
            let run_id = run_id.clone();
            async move {
                let status =
                    broca_module::ServeHandler::run_status(registry.as_ref(), &session, run_id)
                        .await
                        .map_err(|error| error.to_string())?;
                let value = serde_json::to_value(status).unwrap();
                if matches!(value["state"].as_str(), Some("active" | "unknown")) {
                    Err(value.to_string())
                } else {
                    Ok(())
                }
            }
        })
        .await;
        let status = self
            .call("run.status", serde_json::json!({"run_id":run}))
            .await;
        let result = self
            .call("run.result", serde_json::json!({"run_id":run}))
            .await;
        (status, result)
    }

    /// The session's records in the session store, in log order; empty while it doesn't exist.
    async fn records(&self) -> Vec<broca_session_store::record::Record> {
        match self.runtime.current_view(&self.session).await {
            Ok(Some(view)) => view
                .open_log_records()
                .await
                .unwrap()
                .into_iter()
                .map(|(_, record)| record)
                .collect(),
            _ => Vec::new(),
        }
    }

    async fn close(self) {
        assert!(self.registry.stop_and_seal().await);
        drop(self.writer);
        drop(self.reader);
        self.serve.await.unwrap();
        if let Some(subc) = self.subc {
            subc.abort();
            let _ = subc.await;
        }
        if let Some(vault) = self.vault {
            vault.assert_healthy();
        }
    }
}

/// Keep something this build wrote as a sample for the modules that read it.
fn tier_sample(name: &str, bytes: &[u8]) {
    tier_sample_in("writer", name, bytes);
}

/// `kind` is `writer` for what this build writes, and `reader` for what it only has to read, such
/// as records of an older or a later build. The two are never mixed: a reader is checked against
/// both before any writer ships.
fn tier_sample_in(kind: &str, name: &str, bytes: &[u8]) {
    if let Some(dir) = std::env::var_os("BROCA_SERVICE_TIER_SAMPLES_DIR") {
        let dir = std::path::PathBuf::from(dir).join(kind);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(name), bytes).unwrap();
    }
}

#[tokio::test]
async fn head_selection_reader_samples() {
    if !run_catalog_drift_child("head_selection_reader_samples") {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("head-selection-readers");
    let http = resume_http_fixture().await;
    let mut rig = TierServeRig::start_paid(&root, &http.url).await;
    let describe = rig.call("role.describe", serde_json::json!({})).await;
    tier_sample("role.describe.json", &describe.body);
    let unwritten = rig.call("session.head", serde_json::json!({})).await;
    tier_sample("session.head-unwritten.json", &unwritten.body);
    let run = tier_run(&rig.send("first", Some("fast")).await);
    rig.ended(&run).await;
    let head = rig.call("session.head", serde_json::json!({})).await;
    assert_eq!(tier_reply(&head)["result"]["model"]["model"], "test-ultrafast");
    tier_sample("session.head.json", &head.body);
    rig.close().await;
    std::fs::remove_dir_all(root).unwrap();
}

fn tier_reply(frame: &subc_protocol::Frame) -> serde_json::Value {
    serde_json::from_slice(&frame.body).unwrap()
}

fn tier_run(frame: &subc_protocol::Frame) -> String {
    assert_eq!(
        frame.header.ty,
        subc_protocol::FrameType::Response,
        "{}",
        String::from_utf8_lossy(&frame.body)
    );
    let value = tier_reply(frame);
    value["result"]["run_id"]
        .as_str()
        .or_else(|| {
            value["result"]["submission_id"]
                .as_str()
                .and_then(|id| id.strip_prefix("sub-"))
        })
        .unwrap_or_else(|| panic!("admitted run identity: {value}"))
        .to_owned()
}

struct HeadSelectionAdmitter;

#[async_trait::async_trait]
impl broca_fetch_plan::PlanAdmitter for HeadSelectionAdmitter {
    async fn admit(
        &self,
        plan: &broca_fetch_plan::Plan,
        _: &BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
    ) -> Result<broca_fetch_plan::Admitted, broca_fetch_plan::Refusal> {
        Ok(broca_fetch_plan::Admitted {
            manifest: broca_records::record::PlanManifest {
                route_providers: Vec::new(),
                rich_ui: None,
                plan: broca_records::record::OpaqueJson::from_json_text(plan.text.clone()).unwrap(),
                plan_identity: plan.identity.clone(),
                composition_digest: cortexkit_role_tool_provider::catalog::composition_digest(
                    &serde_json::json!({"providers":[],"step_transform_items":[]}),
                )
                .unwrap(),
                fetches: vec![],
                tools: Arc::new(vec![]),
                system_text: String::new(),
                system_digest: String::new(),
                join_version: 1,
                role_versions: Default::default(),
                declarations: vec![],
            },
        })
    }
}

fn selection_plan(model: Option<serde_json::Value>) -> serde_json::Value {
    let composition = serde_json::json!({"providers":[],"step_transform_items":[]});
    let mut plan = serde_json::json!({"tool_items":[],"system_text_items":[],
        "step_transform_items":[],"composition":composition,
        "composition_digest":cortexkit_role_tool_provider::catalog::composition_digest(&composition).unwrap()});
    if let Some(model) = model {
        plan["model"] = model;
    }
    plan
}

async fn selection_first(rig: &mut TierServeRig, plan: serde_json::Value) -> String {
    rig.registry.set_plan_admitter(Arc::new(HeadSelectionAdmitter));
    let sent = rig.call("session.send", serde_json::json!({"send_id":"first","prompt":"hello",
        "model":rig.model("test-standard-only"),"service_tier":"standard","plan":plan})).await;
    let run = tier_run(&sent);
    selection_completed(rig, &run).await;
    run
}

async fn selection_completed(rig: &mut TierServeRig, run: &str) {
    let (_, result) = rig.ended(run).await;
    assert_eq!(tier_reply(&result)["result"]["state"], "completed", "{result:?}");
}

#[tokio::test]
async fn head_selection_creating_send_plan_drives_first_run() {
    if !run_catalog_drift_child("head_selection_creating_send_plan_drives_first_run") {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("selection-create");
    let http = resume_http_fixture().await;
    let mut rig = TierServeRig::start_paid(&root, &http.url).await;
    rig.registry.set_plan_admitter(Arc::new(HeadSelectionAdmitter));
    let sent = rig.call("session.send", serde_json::json!({"send_id":"first","prompt":"hello",
        "plan":selection_plan(Some(rig.fast_selection()))})).await;
    let run = tier_run(&sent);
    selection_completed(&mut rig, &run).await;
    let body: serde_json::Value = serde_json::from_slice(&http.requests.lock().unwrap()[0].body).unwrap();
    assert_eq!(body["model"], "test-ultrafast");
    assert_eq!(body["service_tier"], "priority");
    let head = tier_reply(&rig.call("session.head", serde_json::json!({})).await);
    assert_eq!(head["result"]["model"]["model"], "test-ultrafast");
    assert_eq!(head["result"]["service_tier"], "fast");
    rig.close().await;
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn head_selection_refreshed_model_is_used_by_next_run() {
    if !run_catalog_drift_child("head_selection_refreshed_model_is_used_by_next_run") {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("selection-refresh-run");
    let http = resume_http_fixture().await;
    let mut rig = TierServeRig::start_paid(&root, &http.url).await;
    selection_first(&mut rig, selection_plan(None)).await;
    let refresh = rig.call("session.refresh", serde_json::json!({"plan":selection_plan(Some(rig.fast_selection())),
        "generation":1,"policy":"on_prefix_rebuild"})).await;
    assert_eq!(refresh.header.ty, subc_protocol::FrameType::Response, "{refresh:?}");
    let head = rig.call("session.head", serde_json::json!({})).await;
    assert_eq!(tier_reply(&head)["result"]["model"]["model"], "test-ultrafast");
    assert_eq!(tier_reply(&head)["result"]["service_tier"], "fast");
    tier_sample("session.head-refreshed.json", &head.body);
    assert!(
        rig.records().await.iter().any(|record| matches!(
            record,
            broca_session_store::record::Record::SessionRefresh(refresh) if refresh.generation == 1
        )),
        "the refresh is recorded"
    );
    let absent = rig.call("session.refresh", serde_json::json!({"plan":selection_plan(None),
        "generation":2,"policy":"on_prefix_rebuild"})).await;
    assert_eq!(absent.header.ty, subc_protocol::FrameType::Response, "{absent:?}");
    assert_eq!(tier_reply(&rig.call("session.head", serde_json::json!({})).await)["result"]["service_tier"], "fast");
    rig.close().await;
    let mut reopened = TierServeRig::start_paid(&root, &http.url).await;
    let sent = reopened.call("session.send", serde_json::json!({"send_id":"after-restart","prompt":"hello"})).await;
    let run = tier_run(&sent);
    selection_completed(&mut reopened, &run).await;
    let body: serde_json::Value = serde_json::from_slice(&http.requests.lock().unwrap().last().unwrap().body).unwrap();
    assert_eq!(body["model"], "test-ultrafast");
    assert_eq!(body["service_tier"], "priority");
    reopened.close().await;
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn head_selection_send_model_overrides_plan_model() {
    if !run_catalog_drift_child("head_selection_send_model_overrides_plan_model") {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("selection-send-model");
    let http = resume_http_fixture().await;
    let mut rig = TierServeRig::start_paid(&root, &http.url).await;
    let plan = selection_plan(Some(rig.fast_selection()));
    selection_first(&mut rig, plan).await;
    let body: serde_json::Value = serde_json::from_slice(&http.requests.lock().unwrap()[0].body).unwrap();
    assert_eq!(body["model"], "test-standard-only");
    assert_eq!(body["service_tier"], "default");
    let head = tier_reply(&rig.call("session.head", serde_json::json!({})).await);
    assert_eq!(head["result"]["model"]["model"], "test-ultrafast");
    assert_eq!(head["result"]["service_tier"], "fast");
    let sent = rig.call("session.send", serde_json::json!({"send_id":"own-model-default-tier","prompt":"hello",
        "model":rig.model("test-other-fast")})).await;
    selection_completed(&mut rig, &tier_run(&sent)).await;
    let body: serde_json::Value = serde_json::from_slice(&http.requests.lock().unwrap().last().unwrap().body).unwrap();
    assert_eq!(body["model"], "test-other-fast");
    assert_eq!(body["service_tier"], "priority");
    let head = tier_reply(&rig.call("session.head", serde_json::json!({})).await);
    assert_eq!(head["result"]["model"]["model"], "test-ultrafast");
    assert_eq!(head["result"]["service_tier"], "fast");
    let sent = rig.call("session.send", serde_json::json!({"send_id":"inherit-override","prompt":"hello"})).await;
    selection_completed(&mut rig, &tier_run(&sent)).await;
    let body: serde_json::Value = serde_json::from_slice(&http.requests.lock().unwrap().last().unwrap().body).unwrap();
    assert_eq!(body["model"], "test-ultrafast");
    assert_eq!(body["service_tier"], "priority");
    rig.close().await;
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn head_selection_refresh_does_not_change_running_tier() {
    if !run_catalog_drift_child("head_selection_refresh_does_not_change_running_tier") {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("selection-running-tier");
    let release = Arc::new(tokio::sync::Notify::new());
    let http = tier_http_fixture(vec![None, None], false, Some(release.clone())).await;
    let mut rig = TierServeRig::start_paid(&root, &http.url).await;
    rig.registry.set_plan_admitter(Arc::new(HeadSelectionAdmitter));
    let sent = rig.call("session.send", serde_json::json!({"send_id":"first","prompt":"hello",
        "plan":selection_plan(Some(rig.fast_selection()))})).await;
    let run = tier_run(&sent);
    broca_test_support::wait_until("held selection request", || std::future::ready(
        if http.requests.lock().unwrap().is_empty() { Err("not requested".to_owned()) } else { Ok(()) }
    )).await;
    let standard = selection_plan(Some(rig.model("test-ultrafast")));
    let refreshed = rig.call("session.refresh", serde_json::json!({"plan":standard,"generation":1,"policy":"immediately"})).await;
    assert_eq!(refreshed.header.ty, subc_protocol::FrameType::Response, "{refreshed:?}");
    let refused = rig.call("session.send", serde_json::json!({"send_id":"change-tier","prompt":"hello",
        "delivery":"steer","service_tier":"standard"})).await;
    assert_eq!(tier_reply(&refused)["detail"], serde_json::json!({"field":"service_tier","reason":"run_tier_fixed"}));
    let steer = rig.call("session.send", serde_json::json!({"send_id":"join-tier","prompt":"hello","delivery":"steer"})).await;
    assert_eq!(steer.header.ty, subc_protocol::FrameType::Response, "{steer:?}");
    release.notify_one();
    let (_, result) = rig.ended(&run).await;
    assert_eq!(tier_reply(&result)["result"]["state"], "completed");
    assert_eq!(tier_reply(&result)["result"]["usage"]["service_tier_applied"], "fast");
    {
        let requests = http.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        for request in requests.iter() {
            let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
            assert_eq!(body["service_tier"], "priority");
        }
    }
    assert!(tier_reply(&rig.call("session.head", serde_json::json!({})).await)["result"].get("service_tier").is_none());
    rig.close().await;
    std::fs::remove_dir_all(root).unwrap();
}

async fn selection_refusal(model: serde_json::Value, detail: serde_json::Value) {
    let root = fresh_vault_root("selection-refusal");
    let http = resume_http_fixture().await;
    let mut rig = if model["provider"] == OPENAI_ALIAS {
        TierServeRig::start_paid(&root, &http.url).await
    } else {
        TierServeRig::start(&root, &http.url).await
    };
    selection_first(&mut rig, selection_plan(None)).await;
    let before = rig.records().await;
    let head = rig.call("session.head", serde_json::json!({})).await;
    let response = rig.call("session.refresh", serde_json::json!({"plan":selection_plan(Some(model)),
        "generation":1,"policy":"immediately"})).await;
    assert_eq!(response.header.ty, subc_protocol::FrameType::Error, "{response:?}");
    let error = tier_reply(&response);
    assert_eq!(error["code"], "invalid_params");
    assert_eq!(error["detail"], detail);
    assert_eq!(rig.records().await, before);
    assert_eq!(rig.call("session.head", serde_json::json!({})).await.body, head.body);
    assert_eq!(http.requests.lock().unwrap().len(), 1);
    rig.close().await;
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn head_selection_refuses_malformed_model_without_write() {
    if !run_catalog_drift_child("head_selection_refuses_malformed_model_without_write") {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    selection_refusal(serde_json::json!({"provider":"openai","model":"test-ultrafast","unknown":true}),
        serde_json::json!({"field":"plan.model"})).await;
}

#[tokio::test]
async fn head_selection_refuses_unsupported_model_without_write() {
    if !run_catalog_drift_child("head_selection_refuses_unsupported_model_without_write") {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    selection_refusal(serde_json::json!({"provider":"openai","model":"missing-model"}),
        serde_json::json!({"field":"plan.model","reason":"unsupported_model"})).await;
}

#[tokio::test]
async fn head_selection_missing_sign_in_is_unsupported_model_without_write() {
    if !run_catalog_drift_child("head_selection_missing_sign_in_is_unsupported_model_without_write") {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("selection-no-sign-in");
    let http = resume_http_fixture().await;
    let (mut live, vault) = TierServeRig::paid_executor(&root, &http.url).await;
    let plan = selection_plan(Some(serde_json::json!({"provider":OPENAI_ALIAS,"model":"test-ultrafast","service_tier":"fast"})));
    assert!(matches!(live.check_plan_selection(&plan).await, Ok(Some(_))));
    live.vault = None;
    let result = live.check_plan_selection(&plan).await;
    assert_eq!(result, Err(cortexkit_role_llm_runner::head_selection::PlanModelProblem::UnsupportedModel));
    assert!(http.requests.lock().unwrap().is_empty());
    vault.assert_healthy();
    drop(vault);
    // The executor owns the SQLite store; Windows cannot delete its open database files.
    drop(live);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn head_selection_refuses_unsupported_tier_without_write() {
    if !run_catalog_drift_child("head_selection_refuses_unsupported_tier_without_write") {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    for tier in ["unknown-tier", "fast"] {
        selection_refusal(serde_json::json!({"provider":OPENAI_ALIAS,"model":"test-standard-only","service_tier":tier}),
            serde_json::json!({"field":"plan.model.service_tier","reason":"unsupported_tier"})).await;
    }
}

#[tokio::test]
async fn head_selection_creating_refusals_do_not_create_a_session() {
    if !run_catalog_drift_child("head_selection_creating_refusals_do_not_create_a_session") {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    for (model, detail) in [
        (serde_json::json!({"provider":"openai"}), serde_json::json!({"field":"plan.model"})),
        (serde_json::json!({"provider":"openai","model":"missing-model"}), serde_json::json!({"field":"plan.model","reason":"unsupported_model"})),
        (serde_json::json!({"provider":OPENAI_ALIAS,"model":"test-standard-only","service_tier":"fast"}), serde_json::json!({"field":"plan.model.service_tier","reason":"unsupported_tier"})),
    ] {
        let root = fresh_vault_root("selection-create-refusal");
        let http = resume_http_fixture().await;
        let mut rig = if model["provider"] == OPENAI_ALIAS {
            TierServeRig::start_paid(&root, &http.url).await
        } else {
            TierServeRig::start(&root, &http.url).await
        };
        rig.registry.set_plan_admitter(Arc::new(HeadSelectionAdmitter));
        let response = rig.call("session.send", serde_json::json!({"send_id":"refused","prompt":"hello",
            "model":rig.model("test-ultrafast"),"plan":selection_plan(Some(model))})).await;
        assert_eq!(response.header.ty, subc_protocol::FrameType::Error, "{response:?}");
        assert_eq!(tier_reply(&response)["detail"], detail);
        assert!(
            rig.runtime.current_view(&rig.session).await.unwrap().is_none(),
            "a refused creating send creates no session"
        );
        assert!(http.requests.lock().unwrap().is_empty());
        rig.close().await;
        std::fs::remove_dir_all(root).unwrap();
    }
}

async fn cold_plan_send_rig(
    root: &std::path::Path,
    reply: ListingReply,
    provider_url: &str,
) -> (TierServeRig, CapturingVaultDaemon, Arc<broca_module_serve::account_routing::ListingCache>) {
    let daemon = CapturingVaultDaemon::start(root).await;
    daemon.record.lock().unwrap().listing = Some(reply);
    let listing = Arc::new(broca_module_serve::account_routing::ListingCache::default());
    let live = executor_with_vault_addressing(
        root, &daemon, crate::VAULT_READY_TIMEOUT, listing.clone(), supervised_broca_identity(),
    ).await.with_provider_overrides(runtime_overrides(provider_url));
    let rig = TierServeRig::start_with_executor(root, live).await;
    rig.registry.set_plan_admitter(Arc::new(HeadSelectionAdmitter));
    assert!(listing.get().is_none());
    (rig, daemon, listing)
}

async fn cold_plan_send(rig: &mut TierServeRig) -> subc_protocol::Frame {
    let plan = selection_plan(Some(serde_json::json!({"provider":"deepseek","model":"deepseek-v4-flash"})));
    rig.call("session.send", serde_json::json!({"send_id":"first","prompt":"hello","plan":plan})).await
}

#[tokio::test]
async fn creating_plan_send_waits_for_cold_vault_listing() {
    if !run_catalog_drift_child("creating_plan_send_waits_for_cold_vault_listing") {
        return;
    }
    let _catalog = install_test_catalog();
    let root = fresh_vault_root("cold-plan-send");
    let http = resume_http_fixture().await;
    let reply = ListingReply::Listed { listing: listed_credentials([]).get().unwrap().0, release: None };
    let (mut rig, daemon, _) = cold_plan_send_rig(&root, reply, &http.url).await;
    let sent = tokio::time::timeout(2 * crate::VAULT_READY_TIMEOUT, cold_plan_send(&mut rig)).await.unwrap();
    let run = tier_run(&sent);
    selection_completed(&mut rig, &run).await;
    let requests = daemon.requests();
    assert_eq!(methods(&requests), ["credential.list_scoped", "credential.get_scoped"]);
    assert_eq!(requests[1].1["credential_id"], "apikey:deepseek");
    daemon.assert_healthy();
    rig.close().await;
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn creating_plan_send_refuses_transiently_when_vault_is_silent() {
    if !run_catalog_drift_child("creating_plan_send_refuses_transiently_when_vault_is_silent") {
        return;
    }
    let _catalog = install_test_catalog();
    let root = fresh_vault_root("cold-plan-silent");
    let http = resume_http_fixture().await;
    let (mut rig, daemon, listing) = cold_plan_send_rig(&root, ListingReply::Silent, &http.url).await;
    let reply = tokio::time::timeout(2 * crate::VAULT_READY_TIMEOUT, cold_plan_send(&mut rig)).await.unwrap();
    assert_eq!(reply.header.ty, subc_protocol::FrameType::Error);
    assert_eq!(tier_reply(&reply), serde_json::json!({
        "code": "transient", "message": "the vault credential listing has not loaded yet",
        "detail": {"class": "transient", "cause": "credentials_unavailable"},
    }));
    assert_eq!(methods(&daemon.requests()), ["credential.list_scoped"]);
    assert!(listing.get().is_none());
    assert!(rig.runtime.current_view(&rig.session).await.unwrap().is_none());
    daemon.assert_healthy();
    rig.close().await;
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn creating_plan_send_refuses_unsupported_model_after_empty_vault_listing() {
    if !run_catalog_drift_child("creating_plan_send_refuses_unsupported_model_after_empty_vault_listing") {
        return;
    }
    let _catalog = install_test_catalog();
    let root = fresh_vault_root("cold-plan-no-credential");
    let http = resume_http_fixture().await;
    let release = Arc::new(tokio::sync::Notify::new());
    let reply = ListingReply::Listed {
        listing: Arc::new(broca_subc::vault::ScopedList {
            credentials: vec![], grants: 1, grant_tuples: vec![], view: "fixture".into(),
        }),
        release: Some(release.clone()),
    };
    let (mut rig, daemon, listing) = cold_plan_send_rig(&root, reply, &http.url).await;
    let reply = {
        let send = cold_plan_send(&mut rig);
        tokio::pin!(send);
        // Hold the vault reply briefly: an unsupported-model refusal may only follow the listing.
        assert!(tokio::time::timeout(Duration::from_millis(200), &mut send).await.is_err(),
            "the send answered before the vault released its listing");
        release.notify_one();
        tokio::time::timeout(2 * crate::VAULT_READY_TIMEOUT, send).await.unwrap()
    };
    assert_eq!(reply.header.ty, subc_protocol::FrameType::Error);
    assert_eq!(reply.body, br#"{"code":"invalid_params","message":"plan.model is not a supported model and tier selection","detail":{"field":"plan.model","reason":"unsupported_model"}}"#);
    assert!(listing.get().unwrap().0.credentials.is_empty());
    assert_eq!(methods(&daemon.requests()), ["credential.list_scoped"]);
    assert!(rig.runtime.current_view(&rig.session).await.unwrap().is_none());
    daemon.assert_healthy();
    rig.close().await;
    std::fs::remove_dir_all(root).unwrap();
}

async fn tier_http_fixture(reports: Vec<Option<&'static str>>,
    two_steps: bool,
    hold: Option<Arc<tokio::sync::Notify>>,
) -> ResumeHttpFixture {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/v1", listener.local_addr().unwrap());
    let requests = Arc::new(Mutex::new(Vec::new()));
    let captured = requests.clone();
    let task = tokio::spawn(async move {
        for (index, report) in reports.into_iter().enumerate() {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut bytes = Vec::new();
            let mut chunk = [0u8; 4096];
            let split = loop {
                let n = stream.read(&mut chunk).await.unwrap();
                assert!(n > 0);
                bytes.extend_from_slice(&chunk[..n]);
                if let Some(at) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
                    break at + 4;
                }
            };
            let headers = String::from_utf8(bytes[..split].to_vec()).unwrap();
            let length: usize = headers
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("content-length")
                        .then(|| value.trim().parse().unwrap())
                })
                .unwrap();
            while bytes.len() < split + length {
                let n = stream.read(&mut chunk).await.unwrap();
                assert!(n > 0);
                bytes.extend_from_slice(&chunk[..n]);
            }
            captured.lock().unwrap().push(CapturedResumeRequest {
                headers,
                body: bytes[split..split + length].to_vec(),
            });
            if index == 0 {
                if let Some(hold) = &hold {
                    hold.notified().await;
                }
            }
            let tool = two_steps && index == 0;
            let delta = if tool {
                serde_json::json!({"role":"assistant","tool_calls":[{"index":0,"id":"tier-call","type":"function","function":{"name":"not_offered","arguments":"{}"}}]})
            } else {
                serde_json::json!({"role":"assistant","content":"done"})
            };
            let first = serde_json::json!({"id":"tier","choices":[{"index":0,"delta":delta,"finish_reason":null}]});
            let mut last = serde_json::json!({"id":"tier","choices":[{"index":0,"delta":{},"finish_reason":if tool {"tool_calls"} else {"stop"}}],"usage":{"prompt_tokens":2,"completion_tokens":1}});
            if let Some(report) = report {
                last["service_tier"] = serde_json::json!(report);
            }
            let body = format!("data: {first}\n\ndata: {last}\n\ndata: [DONE]\n\n");
            let response = format!("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
            // A test that cuts its service during a held answer leaves nobody to read it.
            let _ = stream.write_all(response.as_bytes()).await;
        }
    });
    ResumeHttpFixture {
        url,
        requests,
        task,
    }
}

#[tokio::test]
async fn service_tier_usage_reports_standard_absence_and_conflict_after_reopen() {
    if !run_catalog_drift_child(
        "service_tier_usage_reports_standard_absence_and_conflict_after_reopen",
    ) {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    for (name, reports, expected) in [
        ("stated", vec![Some("default")], Some("standard")),
        (
            "missing-does-not-vote",
            vec![None, Some("priority")],
            Some("fast"),
        ),
        ("conflicting", vec![Some("default"), Some("priority")], None),
        (
            "open-served",
            vec![Some("provider-special")],
            Some("provider-special"),
        ),
    ] {
        let root = fresh_vault_root(&format!("tier-usage-{name}"));
        let http = tier_http_fixture(reports.clone(), reports.len() == 2, None).await;
        let mut rig = TierServeRig::start_paid(&root, &http.url).await;
        let run = tier_run(&rig.send(name, Some("fast")).await);
        let (status, result) = rig.ended(&run).await;
        assert_eq!(http.requests.lock().unwrap().len(), reports.len());
        for frame in [&status, &result] {
            let value = tier_reply(frame);
            assert_eq!(value["result"]["usage"]["service_tier_applied"], "fast");
            assert_eq!(
                value["result"]["usage"]
                    .get("service_tier_served")
                    .and_then(serde_json::Value::as_str),
                expected,
                "{name}: {value}"
            );
        }
        if name == "stated" || name == "conflicting" {
            tier_sample(&format!("run.status-{name}.json"), &status.body);
            tier_sample(&format!("run.result-{name}.json"), &result.body);
        }
        rig.close().await;
        let mut reopened = TierServeRig::start_paid(&root, &http.url).await;
        let (cold_status, cold_result) = reopened.ended(&run).await;
        assert_eq!(
            status.body, cold_status.body,
            "status must rebuild its tier consensus from the durable steps"
        );
        assert_eq!(
            result.body, cold_result.body,
            "result must rebuild its tier consensus from the durable steps"
        );
        reopened.close().await;
        std::fs::remove_dir_all(root).unwrap();
    }
}

/// A steer can only join the held run at its fixed tier. A send waiting to start another
/// run has no implicit claim on that tier, even if the caller retries before it starts.
#[tokio::test]
async fn service_tier_only_a_joining_send_is_fixed_to_the_running_tier() {
    if !run_catalog_drift_child("service_tier_only_a_joining_send_is_fixed_to_the_running_tier") {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("tier-fixed-queue");
    let release = Arc::new(tokio::sync::Notify::new());
    let http = tier_http_fixture(vec![None, None], false, Some(release.clone())).await;
    let mut rig = TierServeRig::start_paid(&root, &http.url).await;
    let run = tier_run(&rig.send("held-ultra", Some("ultrafast")).await);
    broca_test_support::wait_until("ultrafast request reaches HTTP", || {
        std::future::ready(if http.requests.lock().unwrap().len() == 1 {
            Ok(())
        } else {
            Err("not received".to_owned())
        })
    })
    .await;
    use serde_json::json;
    let before = rig.records().await;
    for (i, delivery) in [json!("steer"), json!(["steer", "idle_start"]), json!(["tool_result"])]
        .into_iter().enumerate()
    {
        let refusal = rig.call("session.send", json!({
            "prompt":"join", "send_id":format!("cannot-change-{i}"),
            "delivery":delivery, "service_tier":"standard"
        })).await;
        assert_eq!(tier_reply(&refusal)["detail"],
            json!({"field":"service_tier","reason":"run_tier_fixed"}), "{delivery}");
    }
    assert_eq!(rig.records().await, before);
    let queued = rig.send("queued-default", None).await;


    assert_eq!(tier_reply(&queued)["result"]["state"], "pending");
    let repeated = rig.send("queued-default", None).await;
    assert_eq!(
        queued.body, repeated.body,
        "waiting for a new run must not alter caller retry identity"
    );
    let queued_request = rig
        .records()
        .await
        .into_iter()
        .find_map(|record| match record {
            broca_session_store::record::Record::QueuedSend(queued) => {
                queued.request.as_ref().map(|request| request.parse())
            }
            _ => None,
        })
        .expect("the queued send is recorded");
    assert_eq!(queued_request.get("service_tier_level"), Some(&json!(null)), "{queued_request}");
    release.notify_one();
    rig.ended(&run).await;
    broca_test_support::wait_until("the queued send's run is sent", || {
        std::future::ready(if http.requests.lock().unwrap().len() == 2 {
            Ok(())
        } else {
            Err("not received".to_owned())
        })
    })
    .await;
    let drained = tier_reply(
        &rig.call("session.send_status", serde_json::json!({"send_id":"queued-default"}))
            .await,
    );
    let drained_run = drained["result"]["run_id"].as_str().unwrap().to_owned();
    assert_ne!(drained_run, run);
    let (_, result) = rig.ended(&drained_run).await;
    assert_eq!(tier_reply(&result)["result"]["state"], "completed", "{result:?}");
    assert!(tier_reply(&result)["result"]["usage"].get("service_tier_applied").is_none());
    {
        let requests = http.requests.lock().unwrap();
        let bodies: Vec<serde_json::Value> = requests.iter()
            .map(|r| serde_json::from_slice(&r.body).unwrap()).collect();
        assert_eq!(bodies.len(), 2);
        assert_eq!(bodies[0]["service_tier"], "ultrafast");
        assert!(bodies[1].get("service_tier").is_none());
    }
    rig.close().await;
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn service_tier_new_turn_uses_its_own_preference_or_plan_at_enqueue() {
    use serde_json::json;
    if !run_catalog_drift_child("service_tier_new_turn_uses_its_own_preference_or_plan_at_enqueue") {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    for (label, delivery, explicit, wire) in [
        ("queue", json!("queue"), Some("standard"), "default"),
        ("idle", json!(["idle_start"]), Some("standard"), "default"),
        ("interrupt", json!("interrupt"), Some("fast"), "priority"),
        ("plan", json!("queue"), None, "priority"),
        ("mixed", json!(["tool_result", "idle_start"]), None, "priority"),
    ] {
        let root = fresh_vault_root(&format!("tier-{label}"));
        let release = Arc::new(tokio::sync::Notify::new());
        let http = tier_http_fixture(vec![None, None], false, Some(release.clone())).await;
        let mut rig = TierServeRig::start_paid(&root, &http.url).await;
        rig.registry.set_plan_admitter(Arc::new(HeadSelectionAdmitter));
        let model = rig.model("test-ultrafast");
        let plan_chooses_fast = explicit.is_none();
        let initial = if plan_chooses_fast { rig.fast_selection() } else { model.clone() };
        let first = rig.call("session.send", json!({
            "prompt":"first", "send_id":"first", "plan":selection_plan(Some(initial)),
            "service_tier":"ultrafast"
        })).await;
        let first = tier_run(&first);
        broca_test_support::wait_until("held tier request", || std::future::ready(
            if http.requests.lock().unwrap().len() == 1 { Ok(()) } else { Err("not requested".to_owned()) }
        )).await;
        let mut request = json!({"prompt":"next", "send_id":"next", "delivery":delivery, "model":model});
        if let Some(level) = explicit {
            request["service_tier"] = json!(level);
        }
        let queued = rig.call("session.send", request.clone()).await;
        let reply = tier_reply(&queued);
        assert_eq!(reply["result"]["state"], "pending", "{label}: {reply}");
        let next = tier_run(&queued);
        assert_ne!(first, next);
        if label != "interrupt" {
            let refresh_model = if plan_chooses_fast {
                let mut standard = rig.model("test-ultrafast");
                standard["service_tier"] = json!("standard");
                standard
            } else {
                rig.fast_selection()
            };
            let refresh = rig.call("session.refresh", json!({
                "generation":1, "plan":selection_plan(Some(refresh_model)), "policy":"immediately"
            })).await;
            assert_eq!(refresh.header.ty, subc_protocol::FrameType::Response, "{refresh:?}");
            assert_eq!(rig.call("session.send", request).await.body, queued.body);
        }
        release.notify_one();
        let (_, prior) = rig.ended(&first).await;
        let state = if label == "interrupt" { "cancelled" } else { "completed" };
        assert_eq!(tier_reply(&prior)["result"]["state"], state, "{label}");
        let (_, result) = rig.ended(&next).await;
        let result = tier_reply(&result);
        assert_eq!(result["result"]["state"], "completed", "{label}: {result}");
        assert_eq!(result["result"]["usage"].get("service_tier_applied"),
            (wire == "priority").then(|| json!("fast")).as_ref(), "{label}");
        {
            let requests = http.requests.lock().unwrap();
            assert_eq!(requests.len(), 2, "{label}");
            let body: serde_json::Value = serde_json::from_slice(&requests[1].body).unwrap();
            assert_eq!(body["service_tier"], wire, "{label}");
        }
        rig.close().await;
        std::fs::remove_dir_all(root).unwrap();
    }
}

#[tokio::test]
async fn service_tier_waiting_orders_join_only_a_matching_run_after_restart() {
    use broca_session_store::record::Record;
    use serde_json::json;
    if !run_catalog_drift_child("service_tier_waiting_orders_join_only_a_matching_run_after_restart") {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("tier-ordered-restart");
    let http = resume_http_fixture().await;
    let mut rig = TierServeRig::start_paid(&root, &http.url).await;
    let run = tier_run(&rig.send("first", Some("standard")).await);
    selection_completed(&mut rig, &run).await;
    let mut waiting = Vec::new();
    for mode in ["steer", "tool_result"] {
        for tier in [Some("fast"), None] {
            let id = format!("{mode}-{}", tier.unwrap_or("any"));
            let mut request = json!({"send_id":id, "prompt":id, "delivery":[mode],
                "model":rig.model("test-ultrafast")});
            if let Some(level) = tier {
                request["service_tier"] = json!(level);
            }
            let reply = tier_reply(&rig.call("session.send", request).await);
            assert_eq!(reply["result"]["state"], "pending", "{id}: {reply}");
            waiting.push((reply["result"]["submission_id"].as_str().unwrap().to_owned(), mode, tier));
        }
    }
    rig.close().await;
    let mut standard_run = None;
    for level in ["standard", "fast"] {
        let http = tier_http_fixture(vec![None, None], true, None).await;
        let mut rig = TierServeRig::start_paid(&root, &http.url).await;
        let run = tier_run(&rig.send(level, Some(level)).await);
        selection_completed(&mut rig, &run).await;
        assert_eq!(http.requests.lock().unwrap().len(), 2);
        let first = standard_run.get_or_insert_with(|| run.clone());
        let records = rig.records().await;
        for (submission, mode, tier) in &waiting {
            let delivered: Vec<_> = records.iter().filter_map(|record| match record {
                Record::Delivery(d) if &d.submission_id == submission => Some((&d.run_id, d.mode.as_str())),
                _ => None,
            }).collect();
            match tier {
                Some(_) if level == "standard" => assert!(delivered.is_empty(), "{delivered:?}"),
                Some(_) => assert_eq!(delivered, [(&run, *mode)]),
                None => assert_eq!(delivered, [(&*first, *mode)]),
            }
        }
        rig.close().await;
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn service_tier_writer_admits_maps_refuses_and_describes_through_serve() {
    if !run_catalog_drift_child(
        "service_tier_writer_admits_maps_refuses_and_describes_through_serve",
    ) {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("tier-writer-serve");
    let http = resume_http_fixture().await;
    let mut rig = TierServeRig::start_paid(&root, &http.url).await;
    let describe = rig.call("role.describe", serde_json::json!({})).await;
    let value = tier_reply(&describe);
    let described = &value["result"];
    assert!(described["capabilities"]
        .as_array()
        .unwrap()
        .iter()
        .any(|c| c == "service_tier"));
    assert_eq!(
        described["service_tiers"]["openai.chatgpt_responses"]["levels"],
        serde_json::json!(["fast", "ultrafast"])
    );
    tier_sample("role.describe.json", &describe.body);
    for (id, tier, wire) in [
        ("fast", "fast", "priority"),
        ("ultra", "ultrafast", "ultrafast"),
        ("standard", "standard", "default"),
    ] {
        let sent = rig.send(id, Some(tier)).await;
        let run = tier_run(&sent);
        let (status, result) = rig.ended(&run).await;
        assert_eq!(
            tier_reply(&result)["result"]["state"],
            "completed",
            "{}",
            String::from_utf8_lossy(&result.body)
        );
        for frame in [&status, &result] {
            let reply = tier_reply(frame);
            let usage = &reply["result"]["usage"];
            assert_eq!(
                usage
                    .get("service_tier_applied")
                    .and_then(serde_json::Value::as_str),
                (tier != "standard").then_some(tier)
            );
            assert!(
                usage.get("service_tier_served").is_none(),
                "a missing report never confirms the applied tier"
            );
        }
        let requests = http.requests.lock().unwrap();
        let body: serde_json::Value =
            serde_json::from_slice(&requests.last().unwrap().body).unwrap();
        assert_eq!(body["service_tier"], wire);
        if tier == "fast" {
            tier_sample("fast-request.json", &requests.last().unwrap().body);
            tier_sample("run.status-absent.json", &status.body);
            tier_sample("run.result-absent.json", &result.body);
        }
    }
    let fast = tier_run(&rig.send("fast-before-default", Some("fast")).await);
    rig.ended(&fast).await;
    let standard = tier_run(&rig.send("default-after-fast", None).await);
    let (_, result) = rig.ended(&standard).await;
    assert!(tier_reply(&result)["result"]["usage"]
        .get("service_tier_applied")
        .is_none());
    let body: serde_json::Value =
        serde_json::from_slice(&http.requests.lock().unwrap().last().unwrap().body).unwrap();
    assert!(
        body.get("service_tier").is_none(),
        "an idle send with no tier starts at standard, not the preceding run's fast tier"
    );
    let before = http.requests.lock().unwrap().len();
    for tier in ["future-tier", "default", "priority", "flex", "spot"] {
        let refusal = rig.send(tier, Some(tier)).await;
        assert_eq!(refusal.header.ty, subc_protocol::FrameType::Error);
        let value = tier_reply(&refusal);
        assert_eq!(value["code"], "invalid_params");
        assert_eq!(
            value["detail"],
            serde_json::json!({"field":"service_tier","reason":"unsupported_tier"})
        );
        if matches!(tier, "future-tier" | "default") {
            assert_eq!(value["message"], "Choose a service tier of standard, fast, ultrafast, priority, flex, or spot and try again.");
        } else {
            assert!(value["message"].as_str().unwrap().contains(tier), "{value}");
        }
        if tier == "future-tier" {
            tier_sample("unsupported-level.json", &refusal.body);
        }
    }
    assert_eq!(http.requests.lock().unwrap().len(), before);
    for tier in ["fast", "ultrafast"] {
        let refusal = rig
            .call(
                "session.send",
                serde_json::json!({"prompt":"hello","send_id":format!("unpriced-{tier}"),
            "model":rig.model("test-standard-only"),"service_tier":tier}),
            )
            .await;
        let value = tier_reply(&refusal);
        assert_eq!(
            value["detail"],
            serde_json::json!({"field":"service_tier","reason":"unsupported_tier"})
        );
        assert!(value["message"].as_str().unwrap().contains(tier));
        assert!(value["message"]
            .as_str()
            .unwrap()
            .contains("test-standard-only"));
    }
    assert_eq!(http.requests.lock().unwrap().len(), before);
    rig.close().await;
    std::fs::remove_dir_all(root).unwrap();
}

const CHATGPT_TIER_REPLY: &str = concat!(
    "data: {\"type\":\"response.output_text.delta\",\"output_index\":0,",
    "\"content_index\":0,\"delta\":\"done\"}\n\n",
    "event: response.completed\n",
    "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_test\",",
    "\"status\":\"completed\",\"service_tier\":\"default\",",
    "\"usage\":{\"input_tokens\":2,\"output_tokens\":1}}}\n\n",
);

#[tokio::test]
async fn chatgpt_service_tier_admission_does_not_require_api_prices() {
    if !run_catalog_drift_child("chatgpt_service_tier_admission_does_not_require_api_prices") {
        return;
    }
    use broca_session_store::record::Record;
    use serde_json::json;

    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("chatgpt-service-tier");
    let rows = vec![chatgpt_row(), openai_alias_row(OPENAI_ALIAS, &["openai"])];
    let mut rig = AliasTierRig::start(&root, rows, None).await;

    let refusal = rig.serve
        .call("session.send", json!({
            "prompt":"hello", "send_id":"apikey-ultrafast",
            "model":{"provider":OPENAI_ALIAS,"model":"test-fast-only"},
            "auth":{"method":"apikey"}, "service_tier":"ultrafast",
        }))
        .await;
    assert_eq!(refusal.header.ty, subc_protocol::FrameType::Error);
    let refusal = tier_reply(&refusal);
    assert_eq!(refusal["code"], "invalid_params");
    assert_eq!(
        refusal["detail"],
        json!({"field":"service_tier","reason":"unsupported_tier"})
    );
    assert!(!rig.serve
        .records()
        .await
        .iter()
        .any(|record| matches!(record, Record::RunStart(_))));
    assert!(rig.http.requests.lock().unwrap().is_empty());

    for (index, (auth, model, tier, wire)) in [
        ("chatgpt", "test-fast-only", "ultrafast", "ultrafast"),
        ("chatgpt", "test-fast-only", "fast", "priority"),
        ("chatgpt", "test-standard-only", "fast", "priority"),
        ("apikey", "test-fast-responses", "fast", "priority"),
    ].into_iter().enumerate() {
        let api = auth == "apikey";
        let provider = if api { OPENAI_ALIAS } else { "openai" };
        let sent = rig.serve
            .call("session.send", json!({
                "prompt":"hello", "send_id":format!("{model}-{tier}"),
                "model":{"provider":provider,"model":model},
                "auth":{"method":auth}, "service_tier":tier,
            }))
            .await;
        let run = tier_run(&sent);
        let (status, result) = rig.serve.ended(&run).await;
        let (segment, attempt) = exported_tier_usage(&rig.export, &run).await;
        if index == 0 {
            tier_sample("run.status.json", &status.body);
            tier_sample("export-segment.json", &segment);
            tier_sample("export-attempt.json", &attempt);
        }
        let abstract_tier = api.then(|| json!("standard"));
        let raw_tier = api.then(|| json!("default"));
        for frame in [&status, &result] {
            let reply = tier_reply(frame);
            assert_eq!(reply["result"]["state"], "completed", "{reply}");
            let usage = &reply["result"]["usage"];
            assert_eq!(usage["service_tier_applied"], tier);
            assert_eq!(usage.get("service_tier_served"), abstract_tier.as_ref(), "{usage}");
            let generation = usage["generation"].as_array().unwrap();
            let [generation] = generation.as_slice() else {
                panic!("expected one generation: {usage}");
            };
            assert_eq!(generation["output_tokens"], 1);
            assert_eq!(generation.get("service_tier"), raw_tier.as_ref(), "{generation}");
        }
        let segment: serde_json::Value = serde_json::from_slice(&segment).unwrap();
        assert_eq!(segment["usage"]["output_tokens"], 1);
        if api {
            assert_eq!(segment["usage_by_service_tier"]["default"], segment["usage"]);
        } else {
            assert!(segment.get("usage_by_service_tier").is_none(), "{segment}");
        }
        let attempt: serde_json::Value = serde_json::from_slice(&attempt).unwrap();
        assert!(attempt.get("requested_service_tier").is_none(), "{attempt}");
        assert_eq!(attempt["service_tier_requested"], tier);
        assert_eq!(attempt["service_tier_applied"], tier);
        assert_eq!(attempt.get("service_tier_served"), abstract_tier.as_ref(), "{attempt}");
        let rows = attempt["usage_by_model"].as_array().unwrap();
        let [row] = rows.as_slice() else {
            panic!("expected one usage share: {attempt}");
        };
        assert_eq!(row["usage"]["output_tokens"], 1);
        assert_eq!(row.get("served_service_tier"), raw_tier.as_ref(), "{attempt}");
        let requests = rig.http.requests.lock().unwrap();
        assert_eq!(requests.len(), index + 1);
        let request = &requests[index];
        assert_eq!(
            chatgpt_header_is(&request.headers, "chatgpt-account-id", "acct-chatgpt"),
            !api,
        );
        if api {
            assert!(request.headers.starts_with("POST /v1/responses "), "{}", request.headers);
        }
        let body = std::str::from_utf8(&request.body).unwrap();
        assert!(body.contains(&format!(r#""service_tier":"{wire}""#)), "{body}");
    }
    rig.close(&root).await;
}

#[tokio::test]
async fn chatgpt_fast_without_routing_is_refused_before_any_request() {
    if !run_catalog_drift_child("chatgpt_fast_without_routing_is_refused_before_any_request") {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("chatgpt-fast-without-routing");
    let mut rig = AliasTierRig::start_with_routing(&root, vec![chatgpt_row()], None, false).await;
    let response = rig.serve.call("session.send", serde_json::json!({
        "prompt":"hello", "send_id":"fast", "service_tier":"fast",
        "model":{"provider":"openai", "model":"test-standard-only"},
        "auth":{"method":"chatgpt"},
    })).await;
    assert_unsupported_tier(&response);
    rig.assert_unsent(0).await;
    rig.close(&root).await;
}

#[tokio::test]
async fn chatgpt_reuse_during_routing_outage_keeps_only_the_confirmed_tier() {
    use broca_records::record::ACCOUNT_DECISION_UNREACHABLE;
    use broca_session_store::record::Record;
    use serde_json::json;
    use std::sync::atomic::Ordering;

    if !run_catalog_drift_child("chatgpt_reuse_during_routing_outage_keeps_only_the_confirmed_tier") {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("chatgpt-tier-outage");
    let mut rig = AliasTierRig::start(&root, vec![chatgpt_row()], None).await;
    let send = |id, tier| json!({
        "prompt":"hello", "send_id":id, "service_tier":tier,
        "model":{"provider":"openai", "model":"test-standard-only"},
        "auth":{"method":"chatgpt"},
    });
    let first = rig.serve.call("session.send", send("initial-fast", "fast")).await;
    selection_completed(&mut rig.serve, &tier_run(&first)).await;

    rig.routing.unavailable.store(true, Ordering::Relaxed);
    let reused = rig.serve.call("session.send", send("reused-fast", "fast")).await;
    let reused = tier_run(&reused);
    selection_completed(&mut rig.serve, &reused).await;
    let config = rig.config(&reused).await;
    assert_eq!(config.frozen_render_config["service_tier_applied"], "fast");
    let auth = config.auth_selection.unwrap();
    assert_eq!(auth.resolved_credential_id.as_deref(), Some("chatgpt:openai"));
    assert_eq!(auth.account_decision.unwrap().path, ACCOUNT_DECISION_UNREACHABLE);

    let reads = rig.vault.scoped_reads();
    let refused = rig.serve.call("session.send", send("not-proved", "ultrafast")).await;
    assert_eq!(refused.header.ty, subc_protocol::FrameType::Error);
    let refused = tier_reply(&refused);
    assert_eq!(refused["code"], "account_selection_refused", "{refused}");
    assert_eq!(refused["detail"]["reason"], "unreachable", "{refused}");
    assert_eq!(refused["detail"]["class"], "transient", "{refused}");
    assert_eq!(rig.vault.scoped_reads(), reads, "declined reuse reads no credential");
    assert_eq!(rig.http.requests.lock().unwrap().len(), 2);
    assert_eq!(rig.serve.records().await.iter().filter(|record| matches!(record, Record::RunStart(_))).count(), 2);

    let standard = rig.serve.call("session.send", send("standard", "standard")).await;
    let standard = tier_run(&standard);
    selection_completed(&mut rig.serve, &standard).await;
    let config = rig.config(&standard).await;
    assert_eq!(config.frozen_render_config["service_tier_applied"], "standard");
    {
        let requests = rig.http.requests.lock().unwrap();
        assert_eq!(requests.len(), 3);
        for (request, wire) in requests.iter().zip(["priority", "priority", "default"]) {
            let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
            assert_eq!(body["service_tier"], wire, "{body}");
            assert!(chatgpt_header_is(&request.headers, "chatgpt-account-id", "acct-chatgpt"));
        }
    }
    rig.close(&root).await;
}

/// Read committed facts, then encode their typed contents with the export serializer.
async fn exported_tier_usage(export: &broca_store::SqliteStore, run: &str) -> (Vec<u8>, Vec<u8>) {
    use broca_core::system_one_fact::UsageExportSegment;

    broca_test_support::wait_until("tier run's segment and attempt facts", || async move {
        let page = export.read_export_page(None, 100).unwrap();
        let mut segment = None;
        let mut attempt = None;
        for fact in page.facts {
            match fact.segment {
                UsageExportSegment::Session(fact) if fact.run_id.0 == run => {
                    assert!(segment.replace(serde_json::to_vec(&fact).unwrap()).is_none());
                }
                UsageExportSegment::Attempt(fact)
                    if fact.run_id.0 == run && fact.usage_by_model.is_some() =>
                {
                    assert!(attempt.replace(serde_json::to_vec(&fact).unwrap()).is_none());
                }
                _ => {}
            }
        }
        segment.zip(attempt).ok_or_else(|| "the run's spend is not yet visible".to_owned())
    })
    .await
}

/// What a rig's session made of three service tier sends: a creating send whose plan's model
/// selection names `fast`, a later send naming `fast` itself, and a later send naming `fast` for
/// a model with no price at that tier. For each send, its answer, its run's end, and the model
/// and tier the provider was sent, with the run ids left out.
async fn tier_story() -> Vec<serde_json::Value> {
    let root = fresh_vault_root("tier-store");
    let http = resume_http_fixture().await;
    let mut rig = TierServeRig::start_paid(&root, &http.url).await;
    rig.registry.set_plan_admitter(Arc::new(HeadSelectionAdmitter));
    let mut story = Vec::new();
    let sends = [
        serde_json::json!({"send_id":"first","prompt":"hello",
            "plan":selection_plan(Some(rig.fast_selection()))}),
        serde_json::json!({"send_id":"second","prompt":"again",
            "model":rig.model("test-ultrafast"),"service_tier":"fast"}),
        serde_json::json!({"send_id":"third","prompt":"once more",
            "model":rig.model("test-standard-only"),"service_tier":"fast"}),
    ];
    for params in sends {
        let sent = rig.call("session.send", params).await;
        let mut answer = tier_reply(&sent);
        if sent.header.ty != subc_protocol::FrameType::Response {
            story.push(answer);
            continue;
        }
        let run = tier_run(&sent);
        let (_, result) = rig.ended(&run).await;
        if let Some(result) = answer["result"].as_object_mut() {
            result.retain(|key, _| key != "run_id" && key != "submission_id");
        }
        let body: serde_json::Value =
            serde_json::from_slice(&http.requests.lock().unwrap().last().unwrap().body).unwrap();
        story.push(serde_json::json!({
            "answer": answer,
            "state": tier_reply(&result)["result"]["state"],
            "sent": {"model": body["model"], "service_tier": body["service_tier"]},
        }));
    }
    rig.close().await;
    std::fs::remove_dir_all(root).unwrap();
    story
}

/// A session admits and sends service tiers: a creating send whose plan's model selection
/// names `fast`, and a later send naming `fast`, are both sent at the provider's priority tier,
/// and a level the send's model has no price for is refused before anything is sent.
#[tokio::test]
async fn a_session_admits_and_sends_service_tiers() {
    if !run_catalog_drift_child("a_session_admits_and_sends_service_tiers") {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let story = tier_story().await;
    assert_eq!(
        story[0]["sent"],
        serde_json::json!({"model": "test-ultrafast", "service_tier": "priority"}),
        "{story:?}"
    );
    assert_eq!(story[1]["sent"], story[0]["sent"], "{story:?}");
    assert_eq!(
        story[2]["detail"],
        serde_json::json!({"field":"service_tier","reason":"unsupported_tier"}),
        "{story:?}"
    );
}
