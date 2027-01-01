use super::*;
use crate::llm_tools::held_images_tests::{stamp, Io, Marked};
use crate::llm_tools::{consent::Consent, held::HeldCalls, Asks, LlmTools};
use crate::system_one::test_sign_in::{Billing, SignIn};
use broca_protocol::{BindPrincipal, SendScope};
use broca_store::grants::{GrantsStore, HeldState};
use broca_subc::{ConsentRecord, ConsentState};
use std::collections::BTreeMap;
use tokio_util::sync::CancellationToken;

struct Unmarked;

#[async_trait]
impl Asks for Unmarked {
    async fn marked(
        &self,
        _: &broca_subc::StampedScope,
    ) -> Result<broca_subc::PrivateContent, broca_subc::PrivateContentError> {
        Ok(broca_subc::PrivateContent::unmarked())
    }

    async fn flow_providers(
        &self,
        _: &str,
    ) -> Result<broca_subc::FlowPolicy, broca_subc::FlowProvidersError> {
        Ok(broca_subc::FlowPolicy::Allowed(
            broca_subc::ApprovedFlowProviders {
                version: 1,
                code_hash: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
                    .into(),
                providers: vec![JEV.split_once('/').unwrap().0.into()],
            },
        ))
    }
}

struct ToolPin {
    provider: Arc<StandIn>,
    used: Arc<Mutex<Vec<String>>>,
    source: Arc<dyn CredentialSource>,
}

#[async_trait]
impl ClassifierProvider for ToolPin {
    fn egress_host(&self) -> String {
        "stand-in.invalid".into()
    }

    fn credential_id(&self) -> Option<String> {
        self.source.credential_id()
    }

    fn credential(&self) -> Option<Arc<dyn CredentialSource>> {
        Some(self.source.clone())
    }

    fn with_credential(
        &self,
        source: Arc<dyn CredentialSource>,
    ) -> Option<Arc<dyn ClassifierProvider>> {
        Some(Arc::new(Self {
            provider: self.provider.clone(),
            used: self.used.clone(),
            source,
        }))
    }

    async fn call(&self, body: String) -> ProviderReply {
        // Read the secret first, as a production adapter does, so the tool's credential gate
        // sees the sign-in this call would send with.
        if let Err(error) = self.source.secret().await {
            return error.into();
        }
        self.used
            .lock()
            .unwrap()
            .push(self.source.credential_id().unwrap());
        self.provider.call(body).await
    }
}

/// The routing accounts of [`Keys`], read as synthetic vault sign-ins.
struct ToolKeys;

#[async_trait]
impl RoutingCredentials for ToolKeys {
    async fn candidates(&self, provider: &str) -> Result<Candidates, String> {
        Keys.candidates(provider).await
    }

    fn source(&self, credential_id: &str) -> Arc<dyn CredentialSource> {
        SignIn::row(credential_id)
    }
}

pub(super) struct ToolRig {
    router: Arc<Router>,
    tools: Arc<LlmTools>,
    credentials: Arc<Mutex<Vec<String>>>,
    pub(super) provider: Arc<StandIn>,
    grants: Arc<GrantsStore>,
    pub(super) store: Arc<SystemOneStore>,
    pub(super) catalog: Arc<FrozenCatalog>,
    io: Arc<Io>,
    consent: Arc<Consent>,
    billing: Billing,
}

impl ToolRig {
    /// The call held for the person's consent under `key`.
    pub(super) fn held(&self, key: &str) -> broca_store::grants::HeldCall {
        self.grants
            .recovering(self.router.now() as i64)
            .unwrap()
            .into_iter()
            .find(|row| row.call_key == key)
            .expect("call held")
    }

    /// Approves a held call and waits until its approved run settles.
    pub(super) async fn approve(&self, row: &broca_store::grants::HeldCall) {
        *self.io.answer.lock().unwrap() = Some(ConsentRecord {
            elicitation_id: "card".into(),
            state: ConsentState::Answered,
            fields: BTreeMap::from([
                ("requester_ref".into(), json!(row.dedup_key)),
                ("answered_choice_id".into(), json!("allow_run")),
            ]),
        });
        self.consent
            .wait_once(&row.dedup_key, self.router.now() as i64)
            .await
            .unwrap();
        self.tools.recover_authorized().unwrap();
        wait_for("approved classifier settles", || {
            self.grants
                .lookup(&row.batch_id, self.router.now() as i64)
                .unwrap()
                .is_some_and(|row| row.state == HeldState::Final)
        })
        .await;
    }

    fn new(asks: Arc<dyn Asks>) -> Self {
        Self::with_stores(
            asks,
            SystemOneStore::open_in_memory().unwrap(),
            GrantsStore::open_in_memory().unwrap(),
        )
    }

    pub(super) fn with_stores(
        asks: Arc<dyn Asks>,
        store: SystemOneStore,
        grants: GrantsStore,
    ) -> Self {
        Self::with_model(asks, store, grants, JEV)
    }

    fn with_model(
        asks: Arc<dyn Asks>,
        store: SystemOneStore,
        grants: GrantsStore,
        model: &str,
    ) -> Self {
        let store = Arc::new(store);
        let router = Router::new(true, true);
        *router.models.lock().unwrap() = vec![model.to_owned()];
        let provider = Arc::new(StandIn::default());
        provider.script("sample", vec![Script::Answer(answered(Some(19)))]);
        let credentials = Arc::new(Mutex::new(vec![]));
        let pin = Arc::new(ToolPin {
            provider: provider.clone(),
            used: credentials.clone(),
            source: SignIn::row("fixed-key"),
        });
        // Every sign-in the rig can send with is billed per token unless a test says otherwise.
        let billing = Billing::metered(&["fixed-key", "apikey:a", "apikey:b"]);
        let clock = router.clone();
        let mut rows = catalog().0.clone();
        let jev = rows.get_mut(JEV).unwrap();
        jev.model_name = Some("Jev".into());
        jev.provider_name = Some("TypeSafe".into());
        let catalog = Arc::new(FrozenCatalog::new(rows));
        let service = SystemOne::new(
            store.clone(),
            "tool-process",
            catalog.clone(),
            vec![if model == CLEF {
                ModelPin::clef(pin)
            } else {
                ModelPin::jev(pin)
            }],
            Config::default(),
            Arc::default(),
        )
        .with_clock(Arc::new(move || clock.now() as i64))
        .with_routing(Routing {
            client: Arc::new(RoutingClient::new(router.clone(), Default::default())),
            credentials: Arc::new(ToolKeys),
            module_id: "broca".into(),
        })
        .with_tool_billing(billing.lookup());
        let grants = Arc::new(grants);
        let held = Arc::new(HeldCalls::new(grants.clone(), "tool-process".into()));
        let io = Arc::new(Io::default());
        let clock = router.clone();
        let consent = Arc::new(
            Consent::new(grants.clone(), io.clone())
                .with_clock(Arc::new(move || clock.now() as i64)),
        );
        // The test records the answer directly, without racing the consent watcher.
        let stop = CancellationToken::new();
        stop.cancel();
        let tools = Arc::new(
            LlmTools::new(
                Arc::new(service.fork_for_tools()),
                crate::config::LlmToolsConfig {
                    private_content_providers: vec![],
                },
                asks,
            )
            .with_held(held)
            .with_consent(consent.clone(), stop),
        );
        Self {
            router,
            tools,
            credentials,
            provider,
            grants,
            store,
            catalog,
            io,
            consent,
            billing,
        }
    }

    pub(super) async fn call(
        &self,
        scope: &SendScope,
        key: &str,
        model: Option<&str>,
    ) -> Result<Box<RawValue>, Vec<u8>> {
        let mut arguments = json!({"questions":{"q":{"type":"noul","instructions":"true?"}},"item":{"state":"sample"},"max_cost_usd":1.0});
        if let Some(model) = model {
            arguments["model"] = json!(model);
        }
        let request = json!({"name":"llm_classify","arguments":arguments,"call_key":key});
        self.tools
            .answer(
                &serde_json::to_vec(&request).unwrap(),
                Some(&BindPrincipal::Reserved {
                    module_id: "basal".into(),
                }),
                scope,
            )
            .await
    }
}

fn flow() -> SendScope {
    let SendScope::Stamped(mut bind) = stamp() else {
        unreachable!()
    };
    bind.scope.flow_id = Some("flow-1".into());
    bind.scope.run_id = None;
    bind.scope.agent_id = None;
    SendScope::Stamped(bind)
}

fn sample(name: &str, bytes: &[u8]) {
    if let Some(dir) = std::env::var_os("BROCA_LLM_CLASSIFY_SAMPLE_DIR") {
        let dir = std::path::PathBuf::from(dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(name), bytes).unwrap();
    }
}

#[tokio::test]
async fn classify_tool_routes_basal_flow_and_program_run() {
    for (kind, scope) in [("flow", flow()), ("run", stamp())] {
        let rig = ToolRig::new(Arc::new(Unmarked));
        let reply = rig.call(&scope, "unpinned", None).await.unwrap();
        let answer: Value = serde_json::from_str(reply.get()).unwrap();
        assert_eq!(answer["model"], JEV);
        assert!(answer["cost_usd"].as_f64().unwrap() > 0.0);
        let selects = rig.router.bodies("route.select");
        assert_eq!(selects.len(), 1);
        assert_eq!(
            selects[0]["consumer"],
            format!("broca.classifier.basal.{kind}")
        );
        assert_eq!(selects[0]["requirements"]["iq"], 1);
        assert_eq!(selects[0]["requirements"]["questions"], 1);
        assert_eq!(selects[0]["runners"], json!(["broca"]));
        assert!(selects[0].get("pin").is_none());
        assert_eq!(&*rig.credentials.lock().unwrap(), &["apikey:a"]);
        let accounts = rig.router.bodies("route.account_for");
        assert_eq!(accounts.len(), 1);
        assert_eq!(accounts[0]["decision_id"], "decision-0");
        assert!(!rig.router.pin_held.load(Ordering::SeqCst));
        if kind == "flow" {
            sample(
                "routing-select.json",
                &rig.router.select_bytes.lock().unwrap()[0],
            );
            sample("answered.json", reply.get().as_bytes());
        }
    }
}

#[tokio::test]
async fn classify_tool_pin_keeps_its_static_credential_when_unpinned_routes() {
    let rig = ToolRig::new(Arc::new(Unmarked));
    let pinned = rig.call(&flow(), "pinned", Some(JEV)).await.unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(pinned.get()).unwrap()["model"],
        JEV
    );
    assert!(rig.router.calls.lock().unwrap().is_empty());
    let _ = rig.call(&flow(), "unpinned", None).await.unwrap();
    assert_eq!(
        &*rig.credentials.lock().unwrap(),
        &["fixed-key", "apikey:a"]
    );
    assert_eq!(rig.router.bodies("route.select").len(), 1);
}

#[tokio::test]
async fn classify_tool_replays_without_a_second_select_or_provider_call() {
    let rig = ToolRig::new(Arc::new(Unmarked));
    let scope = flow();
    let (first, concurrent) = tokio::join!(
        rig.call(&scope, "repeat", None),
        rig.call(&scope, "repeat", None)
    );
    let first = first.unwrap();
    assert_eq!(first.get(), concurrent.unwrap().get());
    assert_eq!(
        first.get(),
        rig.call(&scope, "repeat", None).await.unwrap().get()
    );
    assert_eq!(rig.provider.calls("sample"), 1);
    assert_eq!(rig.router.bodies("route.select").len(), 1);
    assert_eq!(rig.router.bodies("route.account_for").len(), 1);
}

#[tokio::test]
async fn classify_tool_private_content_holds_before_account_admission_and_resumes() {
    let rig = ToolRig::new(Arc::new(Marked));
    let scope = stamp();
    let key = "consent";
    let held = rig.call(&scope, key, None).await.unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(held.get()).unwrap()["held"]["reason"],
        "consent"
    );
    let row = rig.held(key);
    assert_eq!(row.provider, JEV.split_once('/').unwrap().0);
    assert_eq!(row.model, JEV);
    assert_eq!(rig.call(&scope, key, None).await.unwrap().get(), held.get());
    assert_eq!(rig.router.bodies("route.select").len(), 1);
    assert!(rig.router.bodies("route.account_for").is_empty());
    assert!(rig.router.bodies("route.report").is_empty());
    assert_eq!(rig.provider.calls("sample"), 0);

    rig.approve(&row).await;
    let reply = rig.call(&scope, key, None).await.unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(reply.get()).unwrap()["model"],
        JEV
    );
    assert_eq!(rig.router.bodies("route.select").len(), 1);
    assert_eq!(
        rig.router.bodies("route.account_for")[0]["decision_id"],
        "decision-0"
    );
    assert_eq!(rig.provider.calls("sample"), 1);
    assert!(!rig.router.pin_held.load(Ordering::SeqCst));
}

/// The person approved a held call, and routing gives no answer the moment it runs, as when broca
/// starts before routing does. Nothing was sent and nothing was decided about the call, so the
/// approval stands and the call runs on its retry schedule.
#[tokio::test]
async fn classify_tool_approved_call_waits_out_a_routing_outage() {
    let rig = ToolRig::new(Arc::new(Marked));
    let scope = stamp();
    rig.call(&scope, "approved", None).await.unwrap();
    let row = rig
        .grants
        .recovering(rig.router.now() as i64)
        .unwrap()
        .into_iter()
        .find(|row| row.call_key == "approved")
        .expect("routed call held");
    *rig.io.answer.lock().unwrap() = Some(ConsentRecord {
        elicitation_id: "card".into(),
        state: ConsentState::Answered,
        fields: BTreeMap::from([
            ("requester_ref".into(), json!(row.dedup_key)),
            ("answered_choice_id".into(), json!("allow_run")),
        ]),
    });
    rig.consent
        .wait_once(&row.dedup_key, rig.router.now() as i64)
        .await
        .unwrap();

    rig.router.clear();
    rig.router.unreachable.store(true, Ordering::SeqCst);
    rig.tools.recover_authorized().unwrap();
    wait_for("the approved call asks routing", || {
        !rig.router.calls.lock().unwrap().is_empty()
    })
    .await;
    rig.router.unreachable.store(false, Ordering::SeqCst);
    let current = || {
        rig.grants
            .lookup(&row.batch_id, rig.router.now() as i64)
            .unwrap()
            .unwrap()
    };
    // Each round is one retry interval. More than one, because the first attempt may end only
    // after the clock moved.
    for _ in 0..10 {
        if current().state == HeldState::Final {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        tokio::time::pause();
        tokio::time::advance(std::time::Duration::from_millis(
            crate::llm_tools::held::RETRY_FIRST_MS as u64 + 1,
        ))
        .await;
        tokio::time::resume();
        rig.tools.recover_authorized().unwrap();
    }
    let settled = current().final_result.expect("the approved call settles");
    assert!(
        !settled.is_error,
        "the approved call never ran: {}",
        settled.body
    );
    assert_eq!(rig.provider.calls("sample"), 1);
}

/// A call routing gave no answer to spent nothing and settled nothing: its key stays open, and a
/// repeat runs it once.
#[tokio::test]
async fn classify_tool_routing_outage_leaves_the_call_key_open() {
    let rig = ToolRig::new(Arc::new(Unmarked));
    let scope = stamp();
    rig.router.unreachable.store(true, Ordering::SeqCst);
    let refused = rig.call(&scope, "outage", None).await.unwrap_err();
    let refused: Value = serde_json::from_slice(&refused).unwrap();
    assert_eq!(refused["detail"]["class"], "transient", "{refused}");
    assert_eq!(refused["detail"]["no_spend"], true, "{refused}");
    rig.router.unreachable.store(false, Ordering::SeqCst);
    let answer = rig.call(&scope, "outage", None).await.unwrap();
    assert_eq!(rig.provider.calls("sample"), 1);
    let again = rig.call(&scope, "outage", None).await.unwrap();
    assert_eq!(again.get(), answer.get());
    assert_eq!(rig.provider.calls("sample"), 1);
}

/// Once an attempt has gone out the call may have cost something. When it then breaks off with
/// nothing recorded, the call ends: the same key gets the same refusal, which doesn't claim that
/// nothing was spent, and nothing more is sent.
#[tokio::test]
async fn classify_tool_failure_after_a_sent_attempt_ends_the_call() {
    let rig = ToolRig::new(Arc::new(Unmarked));
    let scope = stamp();
    rig.provider.script(
        "sample",
        vec![Script::Panic, Script::Answer(answered(Some(19)))],
    );
    let bytes = rig.call(&scope, "broken", None).await.unwrap_err();
    let refused: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(refused["detail"]["class"], "transient", "{refused}");
    assert!(refused["detail"].get("no_spend").is_none(), "{refused}");
    assert_eq!(rig.provider.calls("sample"), 1);
    let again = rig.call(&scope, "broken", None).await.unwrap_err();
    let again: Value = serde_json::from_slice(&again).unwrap();
    assert_eq!(again, refused);
    assert_eq!(rig.provider.calls("sample"), 1);
}

/// Routing chose the model, and its answer can't be used. The caller and routing both get the cost
/// the provider metered.
#[tokio::test]
async fn classify_tool_unusable_routed_answer_keeps_its_measured_cost() {
    let rig = ToolRig::new(Arc::new(Unmarked));
    let scope = stamp();
    rig.provider
        .script("sample", vec![Script::Attributed(unusable(19))]);
    let refused = rig.call(&scope, "unusable", None).await.unwrap_err();
    let refusal = refusal_of(&refused);
    assert_eq!(refusal["code"], "provider_error");
    // 19 tokens at 0.042 USD per million.
    assert_eq!(refusal["detail"]["cost_usd"], json!(0.000000798));
    assert!(refusal["detail"].get("cost_unknown").is_none());
    let report = &rig.router.bodies("route.report")[0];
    assert_eq!(report["usage"]["input_tokens"], 19, "{report}");
    assert_eq!(
        rig.call(&scope, "unusable", None).await.unwrap_err(),
        refused
    );
    assert_eq!(rig.provider.calls("sample"), 1);
}

#[tokio::test]
async fn classify_tool_fallback_report_matches_own_refusal_without_the_spend_mark() {
    for (model, expected, script, sends) in [
        (JEV, "auth_failed", Script::Status(401, None), 2),
        (CLEF, "account_not_entitled", billing::workers_payment(), 1),
    ] {
        let rig = ToolRig::with_model(
            Arc::new(Unmarked),
            SystemOneStore::open_in_memory().unwrap(),
            GrantsStore::open_in_memory().unwrap(),
            model,
        );
        rig.router
            .describe
            .lock()
            .unwrap()
            .capabilities
            .retain(|cap| cap != "report_usage_run_id");
        rig.provider.script("sample", vec![script]);
        let scope = stamp();
        let refused = rig.call(&scope, "refusal", None).await.unwrap_err();
        let refusal = refusal_of(&refused);
        assert_eq!(refusal["code"], expected);
        assert_eq!(refusal["detail"]["no_spend"], true);
        let reports = rig.router.bodies("route.report");
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0]["runner_code"], expected);
        assert_eq!(reports[0]["refusal_class"], "credential_refused");
        assert_eq!(rig.router.selects.load(Ordering::SeqCst), 1);
        assert_eq!(rig.provider.calls("sample"), sends);
        let observations = rig.router.bodies("route.account_observe");
        assert_eq!(observations[sends]["kind"], "credential_refused");
        if sends == 2 {
            assert_eq!(observations[1]["kind"], "attempt");
        }
        assert_eq!(
            rig.call(&scope, "refusal", None).await.unwrap_err(),
            refused
        );
        assert_eq!(rig.router.bodies("route.report").len(), 1);
        assert_eq!(rig.provider.calls("sample"), sends);
    }
}

/// The disk stops taking writes once the request is out. The call can't be recorded, and its answer
/// must still say that it may have cost money, however often the caller repeats it.
#[tokio::test]
async fn classify_tool_store_failure_after_a_sent_attempt_leaves_its_cost_unknown() {
    use cortexkit_llm_tools::errors::RefusalSpend;

    let root = broca_test_support::scratch_root().join(format!(
        "classify-tool-store-failure-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let path = root.join("system-one.db");
    let rig = ToolRig::with_stores(
        Arc::new(Unmarked),
        SystemOneStore::open(&path).unwrap(),
        GrantsStore::open_in_memory().unwrap(),
    );
    let database = rusqlite::Connection::open(&path).unwrap();
    let scope = stamp();
    let spend = |bytes: &[u8]| {
        let refusal: cortexkit_role_classifier::errors::Refusal =
            serde_json::from_slice(bytes).unwrap();
        cortexkit_llm_tools::errors::refusal_spend(&refusal).unwrap()
    };

    // Before anything is sent, the same failure is free, and the key can be called again.
    database
        .execute_batch(
            "CREATE TRIGGER store_full BEFORE UPDATE OF routing_runs ON batch \
             BEGIN SELECT RAISE(ABORT, 'the disk is full'); END;",
        )
        .unwrap();
    let refused = rig.call(&scope, "full", None).await.unwrap_err();
    assert_eq!(spend(&refused), RefusalSpend::NoSpend);
    assert_eq!(rig.provider.calls("sample"), 0);

    // This trigger lets the write through that says a request is about to leave, and no later one.
    database
        .execute_batch(
            "DROP TRIGGER store_full; \
             CREATE TRIGGER store_full BEFORE UPDATE OF routing_runs ON batch \
             WHEN json_extract(OLD.routing_runs, '$.runs[0].dispatched') = 1 \
             BEGIN SELECT RAISE(ABORT, 'the disk is full'); END;",
        )
        .unwrap();
    for attempt in ["the call that sent", "a repeat"] {
        let refused = rig.call(&scope, "full", None).await.unwrap_err();
        assert_eq!(spend(&refused), RefusalSpend::ChargeCeiling, "{attempt}");
        assert_eq!(refusal_of(&refused)["detail"]["class"], "transient");
        assert_eq!(rig.provider.calls("sample"), 1, "{attempt}");
    }

    database.execute_batch("DROP TRIGGER store_full;").unwrap();
    let settled = rig.call(&scope, "full", None).await.unwrap_err();
    assert_eq!(spend(&settled), RefusalSpend::ChargeCeiling);
    assert_eq!(rig.call(&scope, "full", None).await.unwrap_err(), settled);
    assert_eq!(rig.provider.calls("sample"), 1);
}

/// The disk refuses only the write that says a request is about to leave, so the request stays
/// here. The refusal says that nothing was spent, and the same key can be called again.
#[tokio::test]
async fn classify_tool_unannounced_request_is_free_and_leaves_the_key_open() {
    let root = broca_test_support::scratch_root().join(format!(
        "classify-tool-unannounced-request-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let path = root.join("system-one.db");
    let rig = ToolRig::with_stores(
        Arc::new(Unmarked),
        SystemOneStore::open(&path).unwrap(),
        GrantsStore::open_in_memory().unwrap(),
    );
    let database = rusqlite::Connection::open(&path).unwrap();
    // The writes that end the refused call are let through: they store what the call believes.
    database
        .execute_batch(
            "CREATE TRIGGER store_full BEFORE UPDATE OF routing_runs ON batch \
             WHEN json_extract(OLD.routing_runs, '$.runs[0].dispatched') = 0 \
             AND json_extract(NEW.routing_runs, '$.runs[0].dispatched') = 1 \
             AND NOT json_extract(NEW.routing_runs, '$.runs[0].finished') \
             BEGIN SELECT RAISE(ABORT, 'the disk is full'); END;",
        )
        .unwrap();
    let scope = stamp();
    let refused = refusal_of(&rig.call(&scope, "unsent", None).await.unwrap_err());
    assert_eq!(refused["code"], "internal_error", "{refused}");
    assert_eq!(refused["detail"]["no_spend"], true, "{refused}");
    assert_eq!(rig.provider.calls("sample"), 0);

    database.execute_batch("DROP TRIGGER store_full;").unwrap();
    let answer = rig.call(&scope, "unsent", None).await.unwrap();
    assert_eq!(
        rig.call(&scope, "unsent", None).await.unwrap().get(),
        answer.get()
    );
    assert_eq!(rig.provider.calls("sample"), 1);
    drop((database, rig));
    broca_test_support::remove_rig_dir(root);
}

#[tokio::test]
async fn classify_tool_routing_refusal_keeps_detail_and_replays_no_spend() {
    let rig = ToolRig::new(Arc::new(Unmarked));
    *rig.router.refused.lock().unwrap() =
        Some(("no_route", "no decision model can serve this request"));
    let bytes = rig.call(&flow(), "refused", None).await.unwrap_err();
    let refused: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(refused["code"], "routing_refused");
    assert_eq!(refused["detail"]["routing_code"], "no_route");
    assert_eq!(
        refused["detail"]["routing_reason"],
        "no decision model can serve this request"
    );
    assert_eq!(refused["detail"]["no_spend"], true);
    assert!(refused["detail"].get("cost_unknown").is_none());
    assert!(refused["detail"].get("cost_usd").is_none());
    assert_eq!(rig.call(&flow(), "refused", None).await.unwrap_err(), bytes);
    assert_eq!(rig.router.bodies("route.select").len(), 1);
    assert!(rig.router.bodies("route.account_for").is_empty());
    assert_eq!(rig.provider.calls("sample"), 0);
    sample("routing-refused.json", &bytes);
}

#[tokio::test]
async fn classify_tool_rejects_a_nondecision_or_subscription_selection_without_spend() {
    for (model, price) in [
        ("openai/gpt-chat", None),
        (
            JEV,
            Some(
                cortexkit_role_routing::price::Price::subscription_equivalent(
                    cortexkit_role_routing::price::RatesPerMtok::new(1.into(), 0.into()),
                    1.into(),
                ),
            ),
        ),
    ] {
        let rig = ToolRig::new(Arc::new(Unmarked));
        let (provider, model) = model.split_once('/').unwrap();
        let route = RouteRef::new(provider, model);
        let mut selected = SelectAnswer::new(
            "rejected",
            route.clone(),
            RunnerRef::new("broca", route),
            1_000_000,
            1_000,
            rig.router.now() + 60_000,
            "stand-in decision",
        );
        selected.price = price;
        *rig.router.override_answer.lock().unwrap() = Some(("route.select", json!(selected)));
        let answer = rig.call(&flow(), "rejected", None).await.unwrap_err();
        let refused: Value = serde_json::from_slice(&answer).unwrap();
        assert_eq!(refused["code"], "routing_refused");
        assert_eq!(refused["detail"]["no_spend"], true);
        assert_eq!(
            rig.router.bodies("route.report")[0]["outcome"],
            "launch_failed"
        );
        assert_eq!(
            rig.call(&flow(), "rejected", None).await.unwrap_err(),
            answer
        );
        assert_eq!(rig.router.bodies("route.select").len(), 1);
        assert!(rig.router.bodies("route.account_for").is_empty());
        assert_eq!(rig.provider.calls("sample"), 0);
    }
}

fn refusal_of(bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).unwrap()
}

/// What `route.account_observe` observed for this rig, by kind.
fn observed(rig: &ToolRig, kind: &str) -> usize {
    rig.router
        .bodies("route.account_observe")
        .iter()
        .filter(|body| body["kind"] == kind)
        .count()
}

/// Routing is offered only the sign-ins billed per token, and an account it admits outside
/// them is released and refused before any send.
#[tokio::test]
async fn classify_tool_offers_routing_only_sign_ins_billed_per_token() {
    let rig = ToolRig::new(Arc::new(Unmarked));
    // The stand-in router admits `apikey:a` for the first decision whatever it was offered.
    rig.billing
        .set("apikey:a", broca_core::ChargeBasis::SubscriptionIncluded);
    let bytes = rig.call(&flow(), "mismatch", None).await.unwrap_err();
    let refused = refusal_of(&bytes);
    assert_eq!(refused["code"], "routing_refused", "{refused}");
    assert_eq!(refused["detail"]["no_spend"], true);
    assert!(refused["message"].as_str().unwrap().contains("apikey:a"));
    let accounts = rig.router.bodies("route.account_for");
    assert_eq!(accounts.len(), 1);
    assert_eq!(
        accounts[0]["candidates"]["accounts"]
            .as_array()
            .unwrap()
            .iter()
            .map(|account| account["credential_id"].clone())
            .collect::<Vec<_>>(),
        [json!("apikey:b")]
    );
    assert_eq!(rig.provider.calls("sample"), 0);
    assert!(rig.credentials.lock().unwrap().is_empty());
    assert_eq!(observed(&rig, "attempt"), 0);
    assert!(
        !rig.router.pin_held.load(Ordering::SeqCst),
        "admission kept"
    );
    assert_eq!(
        rig.router.bodies("route.report")[0]["outcome"],
        "launch_failed"
    );
    assert_eq!(
        rig.call(&flow(), "mismatch", None).await.unwrap_err(),
        bytes
    );
    assert_eq!(rig.router.bodies("route.account_for").len(), 1);
}

#[tokio::test]
async fn classify_tool_without_a_metered_sign_in_asks_for_no_account() {
    let rig = ToolRig::new(Arc::new(Unmarked));
    rig.billing
        .set("apikey:a", broca_core::ChargeBasis::SubscriptionIncluded);
    rig.billing.forget("apikey:b");
    let refused = refusal_of(&rig.call(&flow(), "unbilled", None).await.unwrap_err());
    assert_eq!(refused["code"], "routing_refused", "{refused}");
    assert_eq!(refused["detail"]["no_spend"], true);
    assert!(rig.router.bodies("route.account_for").is_empty());
    assert_eq!(
        rig.router.bodies("route.report")[0]["outcome"],
        "launch_failed"
    );
    assert_eq!(rig.provider.calls("sample"), 0);
}

/// A plan change after routing admitted the account is caught at the send itself: nothing is
/// sent or observed as an attempt, and the admission is released.
#[tokio::test]
async fn classify_tool_plan_change_after_account_admission_sends_nothing() {
    let rig = ToolRig::new(Arc::new(Unmarked));
    // Offered (1) and admitted (2) as billed per token; the send's own read (3) is not.
    rig.billing.change_after(
        "apikey:a",
        2,
        Some(broca_core::ChargeBasis::SubscriptionIncluded),
    );
    let refused = refusal_of(&rig.call(&flow(), "late", None).await.unwrap_err());
    assert_eq!(refused["code"], "routing_refused", "{refused}");
    assert_eq!(refused["detail"]["no_spend"], true);
    assert_eq!(rig.billing.lookups("apikey:a"), 3);
    assert_eq!(rig.provider.calls("sample"), 0);
    assert!(rig.credentials.lock().unwrap().is_empty());
    assert_eq!(observed(&rig, "attempt"), 0);
    assert_eq!(rig.router.bodies("route.account_for").len(), 1);
    assert!(
        !rig.router.pin_held.load(Ordering::SeqCst),
        "admission kept"
    );
}

#[tokio::test]
async fn classify_tool_replays_a_routed_answer_after_coverage_changes() {
    let rig = ToolRig::new(Arc::new(Unmarked));
    let first = rig.call(&flow(), "covered", None).await.unwrap();
    rig.billing
        .set("apikey:a", broca_core::ChargeBasis::SubscriptionIncluded);
    rig.billing.forget("apikey:b");
    assert_eq!(
        rig.call(&flow(), "covered", None).await.unwrap().get(),
        first.get()
    );
    assert_eq!(rig.provider.calls("sample"), 1);
    assert_eq!(rig.router.bodies("route.account_for").len(), 1);
}
