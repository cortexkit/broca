//! A routed batch whose model list is withdrawn while a request waits for its credential. The
//! item fails with the retryable error, and routing hears nothing about the request.

use super::*;
use crate::catalog_trust::TestTrust;
use crate::system_one::{
    credential::{CredentialError, NoCredential, ProviderSecret},
    workers_ai::{WorkersAi, CLEF_MODEL_PATH},
    workers_ai_tests::{self, Answer, Cloudflare, ACCOUNT},
};
use fusiform_protocol::{CatalogTrust, CatalogTrustFormat, CatalogTrustState};

const A: &str = "b5c5d3e41310b47d2bf2e7e3663c8c4f";
const B: &str = "c6d6e4f52421c58e3c03f8f4774d9d50";

fn record(state: CatalogTrustState) -> CatalogTrust {
    CatalogTrust {
        format: CatalogTrustFormat::V1,
        state,
        id: A.into(),
        since_ms: 1,
        key_list_seq: 0,
        reason: String::new(),
    }
}

/// Withdraws the list during secret read number `withdraw_at`, counted from one.
#[derive(Clone)]
struct SlowKeys {
    trust: Arc<TestTrust>,
    reads: Arc<AtomicUsize>,
    withdraw_at: usize,
}

#[async_trait]
impl RoutingCredentials for SlowKeys {
    async fn candidates(&self, provider: &str) -> Result<Candidates, String> {
        Keys.candidates(provider).await
    }

    fn source(&self, _: &str) -> Arc<dyn CredentialSource> {
        Arc::new(self.clone())
    }
}

#[async_trait]
impl CredentialSource for SlowKeys {
    fn credential_id(&self) -> Option<String> {
        Some("apikey:a".into())
    }

    async fn bearer(&self) -> Result<Option<String>, CredentialError> {
        Ok(Some("fixture-provider-token".into()))
    }

    async fn secret(&self) -> Result<Option<ProviderSecret>, CredentialError> {
        if self.reads.fetch_add(1, Ordering::SeqCst) + 1 == self.withdraw_at {
            self.trust
                .answer(Some(record(CatalogTrustState::Withdrawn)));
        }
        // No permission given before this read is still usable after it.
        self.trust.expire_permission();
        Ok(self.bearer().await?.map(|token| ProviderSecret {
            token,
            account_id: Some(ACCOUNT.into()),
            auth_selection: self.credential_id(),
            hosts: Default::default(),
        }))
    }
}

/// Held back on the first attempt, and on the retry of a request the provider was too busy to
/// run, which it doesn't bill.
#[tokio::test]
async fn a_request_held_back_is_no_attempt_and_costs_nothing() {
    for sent in [0, 1] {
        let root = broca_test_support::scratch_root().join(format!("routed-withheld-{sent}"));
        std::fs::create_dir_all(&root).unwrap();
        let cloudflare = Arc::new(Cloudflare::default());
        let busy = Answer::Error {
            status: 429,
            code: Some(cortexkit_model_batch::status::workers_ai_codes::OUT_OF_CAPACITY),
            retry_after_s: Some(0),
        };
        cloudflare.script("x", vec![busy]);
        let base = workers_ai_tests::start(cloudflare.clone()).await;
        let config = Config::default();
        let client = WorkersAi::new(
            Some(&base),
            CLEF_MODEL_PATH,
            Arc::new(NoCredential),
            config.attempt_timeout,
        )
        .unwrap();
        let trust = Arc::new(TestTrust::open(&root, record(CatalogTrustState::Verified)));
        let router = Router::new(true, true);
        *router.models.lock().unwrap() = vec![CLEF.into()];
        let catalog = FrozenCatalog::new(catalog().0.clone());
        catalog.list.lock().unwrap().trust_id = Some(A);
        let store = SystemOneStore::open(root.join("system-one.db"))
            .unwrap()
            .with_feature_floor(root.join(broca_records::FEATURE_FLOOR_FILENAME));
        let store = Arc::new(store);
        let clock = router.clone();
        let service = SystemOne::new(
            store.clone(),
            "routed-process",
            Arc::new(catalog),
            vec![ModelPin::clef(Arc::new(client))],
            config,
            Arc::default(),
        )
        .with_clock(Arc::new(move || clock.now() as i64))
        .with_routing(Routing {
            client: Arc::new(RoutingClient::new(router.clone(), Default::default())),
            credentials: Arc::new(SlowKeys {
                trust: trust.clone(),
                reads: Arc::default(),
                withdraw_at: sent + 1,
            }),
            module_id: "broca".into(),
        })
        .with_catalog_trust(trust.reader.clone());
        let service = Arc::new(service);
        let reply = service
            .clone()
            .spawn_call(routed_request(&["x"]), test_scope())
            .await
            .unwrap_or_else(|body| panic!("{}", String::from_utf8_lossy(&body)));
        let reply: Value = serde_json::from_str(reply.get()).unwrap();
        let error = &reply["items"][0]["error"];
        assert_eq!(error["code"], "provider_error", "{reply}");
        assert_eq!(error["class"], "transient", "{reply}");
        assert_eq!(
            error["message"],
            "The model list was withdrawn. The next request was not sent."
        );
        assert!(error.get("retry_after_ms").is_none(), "{reply}");
        assert_eq!(cloudflare.received().len(), sent);
        let attempts = router
            .bodies("route.account_observe")
            .into_iter()
            .filter(|body| body["kind"] == "attempt")
            .count();
        assert_eq!(attempts, sent);
        assert_eq!(router.selects.load(Ordering::SeqCst), 1, "no other account");
        let batch = store.lookup(STORE_ROLE, "routed").unwrap().unwrap();
        assert_eq!(batch.spent_nanos, 0);
        let routing = store.routing(STORE_ROLE, "routed").unwrap().unwrap();
        let journal: Value = serde_json::from_str(&routing.runs).unwrap();
        assert_eq!(journal["runs"][0]["dispatched"], sent, "{journal}");
        drop((service, store));
        trust.writes_ended().await;
        broca_test_support::remove_rig_dir(root);
    }
}

#[derive(Clone)]
struct Refreshed {
    catalog: Arc<FrozenCatalog>,
    stale_row: bool,
}

const NEW_RATE: i64 = 330_000_000;

impl BatchCatalog for Refreshed {
    fn row(&self, model: &str) -> Option<ModelBatchRow> {
        self.listed(model).map(|listed| listed.row)
    }

    fn listed(&self, model: &str) -> Option<crate::system_one::ListedRow> {
        let mut listed = self.catalog.listed(model)?;
        listed.row.attachment = listed.trust_id.as_deref() == Some(A);
        if self.stale_row && listed.trust_id.as_deref() == Some(B) {
            // Return a row from the displaced list even though the newly installed list is B.
            listed.trust_id = Some(A.into());
            listed.row.input_rate_nanos = Some(UNMARKED_LIST.input_rate_nanos);
        }
        Some(listed)
    }
}

#[async_trait]
impl crate::catalog_trust::ListSource for Refreshed {
    fn installed(&self) -> Option<Option<String>> {
        Some(
            self.catalog
                .list
                .lock()
                .unwrap()
                .trust_id
                .map(str::to_owned),
        )
    }

    async fn refresh(&self) -> Result<(), crate::catalog_refresh::PollError> {
        *self.catalog.list.lock().unwrap() = ModelList {
            trust_id: Some(B),
            input_rate_nanos: NEW_RATE,
        };
        Ok(())
    }
}

struct RelistRig {
    root: std::path::PathBuf,
    cloudflare: Arc<Cloudflare>,
    base: String,
    router: Arc<Router>,
    catalog: Refreshed,
    trust: Arc<TestTrust>,
    list: Arc<crate::catalog_trust::SendList>,
}

impl RelistRig {
    async fn new(tag: &str, stale_row: bool) -> Self {
        let root = broca_test_support::scratch_root().join(format!("routed-relist-{tag}"));
        std::fs::create_dir_all(&root).unwrap();
        let cloudflare = Arc::new(Cloudflare::default());
        let answer = r#"{"model":"clef","answers":{"q":{"type":"noul","noul":0.25}},"usage":{"input_tokens":10}}"#;
        for state in ["x", "y"] {
            cloudflare.script(state, vec![Answer::Result(answer.into())]);
        }
        let base = workers_ai_tests::start(cloudflare.clone()).await;
        let router = Router::new(true, true);
        *router.models.lock().unwrap() = vec![CLEF.into()];
        let catalog = Arc::new(FrozenCatalog::new(catalog().0.clone()));
        catalog.list.lock().unwrap().trust_id = Some(A);
        let catalog = Refreshed { catalog, stale_row };
        let trust = Arc::new(TestTrust::open(&root, record(CatalogTrustState::Verified)));
        let list = crate::catalog_trust::SendList::new(trust.reader.clone(), catalog.clone());
        Self {
            root,
            cloudflare,
            base,
            router,
            catalog,
            trust,
            list,
        }
    }

    fn process(&self, owner: &str, withdraw_at: usize) -> Arc<SystemOne> {
        let config = Config::default();
        let store = SystemOneStore::open(self.root.join("system-one.db"))
            .unwrap()
            .with_feature_floor(self.root.join(broca_records::FEATURE_FLOOR_FILENAME));
        let client = WorkersAi::new(
            Some(&self.base),
            CLEF_MODEL_PATH,
            Arc::new(NoCredential),
            config.attempt_timeout,
        )
        .unwrap();
        let clock = self.router.clone();
        Arc::new(
            SystemOne::new(
                Arc::new(store),
                owner,
                Arc::new(self.catalog.clone()),
                vec![ModelPin::clef(Arc::new(client))],
                config,
                Arc::default(),
            )
            .with_clock(Arc::new(move || clock.now() as i64))
            .with_routing(Routing {
                client: Arc::new(RoutingClient::new(self.router.clone(), Default::default())),
                credentials: Arc::new(SlowKeys {
                    trust: self.trust.clone(),
                    reads: Arc::default(),
                    withdraw_at,
                }),
                module_id: "broca".into(),
            })
            .with_catalog_trust(self.trust.reader.clone())
            .with_send_list(self.list.clone()),
        )
    }

    async fn prepare(&self, request: &str) -> Value {
        let initial = self
            .process("prepared", 2)
            .spawn_call(request.to_owned(), test_scope())
            .await
            .unwrap();
        let initial: Value = serde_json::from_str(initial.get()).unwrap();
        assert!(initial["items"][0]["answers"].is_object(), "{initial}");
        assert_eq!(initial["items"][1]["error"]["code"], "provider_error");
        assert_eq!(self.cloudflare.received().len(), 1);
        initial
    }

    fn trust_replacement(&self) {
        self.trust.answer(Some(CatalogTrust {
            id: B.into(),
            ..record(CatalogTrustState::Verified)
        }));
        self.trust.expire_permission();
    }
}

#[tokio::test]
async fn routed_classifier_relist_keeps_the_decision_and_prices_paid_answers_once() {
    let rig = RelistRig::new("answered", false).await;
    let mut request: Value = serde_json::from_str(&routed_request(&["x", "y"])).unwrap();
    request["items"][0]["images"] = json!(["data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg=="]);
    let request = request.to_string();
    let initial = rig.prepare(&request).await;
    rig.trust_replacement();
    let service = rig.process("reopened", usize::MAX);
    let reply = service
        .clone()
        .spawn_call(request, test_scope())
        .await
        .unwrap();
    let reply: Value = serde_json::from_str(reply.get()).unwrap();
    assert_eq!(reply["items"][0], initial["items"][0]);
    assert!(reply["items"][1]["answers"].is_object(), "{reply}");
    assert_eq!(reply["cost_usd"].as_f64(), Some(0.00000372));
    assert_eq!(reply["decision_id"], initial["decision_id"]);
    assert_eq!(rig.router.selects.load(Ordering::SeqCst), 1);
    assert_eq!(rig.cloudflare.received().len(), 2);
    let row = service
        .store()
        .lookup(STORE_ROLE, "routed")
        .unwrap()
        .unwrap();
    assert_eq!(row.trust_id.as_deref(), Some(B));
    assert_eq!(row.spent_nanos, 3_720);
}

#[tokio::test]
async fn routed_classifier_relist_without_a_usable_list_keeps_only_saved_work() {
    let rig = RelistRig::new("withdrawn", false).await;
    let request = routed_request(&["x", "y"]);
    let initial = rig.prepare(&request).await;
    rig.trust.answer(Some(record(CatalogTrustState::Withdrawn)));
    rig.trust.expire_permission();
    let service = rig.process("reopened", usize::MAX);
    let before = saved(&service);
    let reply = service
        .clone()
        .spawn_call(request.clone(), test_scope())
        .await
        .unwrap();
    let reply: Value = serde_json::from_str(reply.get()).unwrap();
    assert_eq!(reply["items"][0], initial["items"][0]);
    assert_eq!(reply["decision_id"], initial["decision_id"]);
    assert_list_unavailable(&reply["items"][1]["error"]);

    let mut fresh: Value = serde_json::from_str(&request).unwrap();
    fresh["batch_id"] = json!("fresh");
    let refusal = service
        .clone()
        .spawn_call(fresh.to_string(), test_scope())
        .await
        .unwrap_err();
    assert_list_unavailable(&serde_json::from_slice::<Value>(&refusal).unwrap());
    assert!(service
        .store()
        .lookup(STORE_ROLE, "fresh")
        .unwrap()
        .is_none());
    assert_unreplaced(&rig, &service, &before);
}

#[tokio::test]
async fn routed_classifier_relist_refuses_a_row_from_the_displaced_list() {
    let rig = RelistRig::new("stale-row", true).await;
    let request = routed_request(&["x", "y"]);
    let initial = rig.prepare(&request).await;
    rig.trust_replacement();
    let service = rig.process("reopened", usize::MAX);
    let before = saved(&service);
    let reply = service
        .clone()
        .spawn_call(request, test_scope())
        .await
        .unwrap();
    let reply: Value = serde_json::from_str(reply.get()).unwrap();
    assert_eq!(rig.catalog.catalog.list.lock().unwrap().trust_id, Some(B));
    assert_eq!(reply["items"][0], initial["items"][0]);
    assert_list_unavailable(&reply["items"][1]["error"]);
    assert_unreplaced(&rig, &service, &before);
}

#[tokio::test]
async fn routed_classifier_relist_checks_spend_before_replacing_the_row() {
    let rig = RelistRig::new("spent", false).await;
    let mut request: Value = serde_json::from_str(&routed_request(&["x", "y"])).unwrap();
    let parsed = serde_json::from_value(request.clone()).unwrap();
    let estimate = crate::system_one::classify::estimate(&parsed, 1, NEW_RATE)
        .unwrap()
        .cost_nanos;
    // The new estimate fits by itself, but the paid item used 420 nanos of the ceiling.
    request["max_cost_usd"] = json!((estimate + 200) as f64 / 1e9);
    rig.prepare(&request.to_string()).await;
    rig.trust_replacement();
    let service = rig.process("reopened", usize::MAX);
    let before = saved(&service);
    let refusal = service
        .clone()
        .spawn_call(request.to_string(), test_scope())
        .await
        .unwrap_err();
    let refusal: Value = serde_json::from_slice(&refusal).unwrap();
    assert_eq!(refusal["code"], "cost_exceeded", "{refusal}");
    assert_unreplaced(&rig, &service, &before);

    request["batch_id"] = json!("fresh");
    request["items"] = json!([{"state": "y"}]);
    let fresh = service
        .spawn_call(request.to_string(), test_scope())
        .await
        .unwrap();
    let fresh: Value = serde_json::from_str(fresh.get()).unwrap();
    assert!(fresh["items"][0]["answers"].is_object(), "{fresh}");
    assert_eq!(rig.cloudflare.received().len(), 2);
}

fn assert_list_unavailable(error: &Value) {
    assert_eq!(error["code"], "provider_error", "{error}");
    assert_eq!(
        error["message"],
        crate::system_one::list_admission::UNAVAILABLE
    );
    let class = error.get("class").unwrap_or(&error["detail"]["class"]);
    assert_eq!(class, "transient");
}

fn saved(service: &SystemOne) -> broca_store::system_one::StoredBatch {
    service
        .store()
        .lookup(STORE_ROLE, "routed")
        .unwrap()
        .unwrap()
}

fn assert_unreplaced(
    rig: &RelistRig,
    service: &SystemOne,
    before: &broca_store::system_one::StoredBatch,
) {
    let after = saved(service);
    assert_eq!(after.frozen_row, before.frozen_row);
    assert_eq!(after.trust_id.as_deref(), Some(A));
    assert_eq!(after.outcomes, before.outcomes);
    assert_eq!(after.spent_nanos, 420);
    assert_eq!(rig.router.selects.load(Ordering::SeqCst), 1);
    assert_eq!(rig.cloudflare.received().len(), 1);
}
