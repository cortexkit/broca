use super::*;
use crate::system_one::{
    BatchCatalog, ClassifierProvider, Config, ModelPin, ProviderReply, SystemOne,
};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::{mpsc, Semaphore};

struct Catalog;

impl BatchCatalog for Catalog {
    fn row(&self, _: &str) -> Option<broca_catalog::ModelBatchRow> {
        Some(broca_catalog::ModelBatchRow {
            kind: Some("decision".into()),
            context_tokens: None,
            attachment: false,
            input_rate_nanos: Some(42_000_000),
            output_rate_nanos: Some(0),
            model_name: None,
            provider_name: None,
        })
    }
}

struct Provider {
    calls: AtomicUsize,
    entered: mpsc::UnboundedSender<()>,
    release: Semaphore,
}

#[async_trait::async_trait]
impl ClassifierProvider for Provider {
    fn egress_host(&self) -> String {
        "localhost".into()
    }

    fn credential_id(&self) -> Option<String> {
        Some("apikey:typesafe".into())
    }

    async fn call(&self, _: String) -> ProviderReply {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.entered.send(()).unwrap();
        let _permit = self.release.acquire().await.unwrap();
        ProviderReply::Answered(br#"{"model":"jev-1.13.0","answers":{"q":{"type":"noul","noul":0.5}},"usage":{"input_tokens":100}}"#.to_vec())
    }
}

struct Rig {
    tools: Arc<LlmTools>,
    provider: Arc<Provider>,
    store: Arc<broca_store::SystemOneStore>,
    export: Arc<broca_store::SqliteStore>,
    provider_entered: mpsc::UnboundedReceiver<()>,
    publish_entered: mpsc::UnboundedReceiver<()>,
    publish_release: std::sync::mpsc::Sender<()>,
}

impl Rig {
    fn new() -> Self {
        let (entered, provider_entered) = mpsc::unbounded_channel();
        let provider = Arc::new(Provider {
            calls: AtomicUsize::new(0),
            entered,
            release: Semaphore::new(0),
        });
        let store = Arc::new(broca_store::SystemOneStore::open_in_memory().unwrap());
        let export = Arc::new(broca_store::SqliteStore::open_in_memory().unwrap());
        let system = SystemOne::new(
            store.clone(),
            "spend-ordering",
            Arc::new(Catalog),
            vec![ModelPin::jev(
                crate::system_one::test_sign_in::SignedIn::new(
                    provider.clone(),
                    crate::system_one::test_sign_in::SignIn::row("apikey:typesafe"),
                ),
            )],
            Config::default(),
            Arc::default(),
        )
        .with_store_role(crate::system_one::LLM_CLASSIFY_STORE_ROLE)
        .with_tool_billing(
            crate::system_one::test_sign_in::Billing::metered(&["apikey:typesafe"]).lookup(),
        )
        .with_export(export.clone());
        let (entered, publish_entered) = mpsc::unbounded_channel();
        let (publish_release, released) = std::sync::mpsc::channel();
        let released = Mutex::new(released);
        *system.fact_publish_hook.lock().unwrap() = Some(Arc::new(move || {
            entered.send(()).unwrap();
            // Dropping publish_release lets recv return if the test fails before opening the gate.
            let _ = released.lock().unwrap().recv();
        }));
        let tools = Arc::new(LlmTools::new(
            Arc::new(system),
            crate::config::LlmToolsConfig {
                private_content_providers: vec!["typesafe".into()],
            },
            Arc::new(NoPrivateContent),
        ));
        Self {
            tools,
            provider,
            store,
            export,
            provider_entered,
            publish_entered,
            publish_release,
        }
    }

    fn invoke(&self) -> tokio::task::JoinHandle<(Answer, usize)> {
        let tools = self.tools.clone();
        let export = self.export.clone();
        tokio::spawn(async move {
            let answer = tools
                .answer(
                    &serde_json::to_vec(&json!({
                        "name": CLASSIFY_TOOL_NAME,
                        "call_key": "single-flight",
                        "arguments": {
                            "model": "typesafe/jev-1.13.0",
                            "item": {"state": "traffic"},
                            "questions": {"q": {"type": "noul", "instructions": "Is traffic urgent?"}},
                            "max_cost_usd": 1.0
                        }
                    }))
                    .unwrap(),
                    Some(&BindPrincipal::Reserved { module_id: "owner".into() }),
                    &SendScope::Stamped(broca_protocol::BindScope {
                        scope: broca_protocol::SessionScope { owner: BindPrincipal::Reserved { module_id: "owner".into() }, agent_id_frozen: false, scope_ref: "run".into(),
                        scope_epoch: 1,
                        flow_id: None,
                        sender: None,
                        agent_id: Some("agent".into()),
                        run_id: Some("run".into()), },
                        owner_authorized: true,
                        kind: broca_protocol::ScopeKind::Head,
                        parent: None,
                        parent_state: None,
                    }),
                )
                .await;
            let facts_at_answer = export.read_export_page(None, 100).unwrap().facts.len();
            (answer, facts_at_answer)
        })
    }

    fn flight(&self) -> (String, watch::Receiver<Option<Answer>>) {
        let flights = self.tools.flights.lock().unwrap();
        let (batch, flight) = flights.iter().next().unwrap();
        (batch.clone(), flight.result.clone())
    }

    fn facts(&self) -> usize {
        self.export.read_export_page(None, 100).unwrap().facts.len()
    }
}

#[tokio::test]
async fn stored_replay_waits_for_spend_publication_after_leader_disconnects() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut rig = Rig::new();
        let leader = rig.invoke();
        rig.provider_entered.recv().await.unwrap();
        let (batch, flight) = rig.flight();
        rig.provider.release.add_permits(1);
        rig.publish_entered.recv().await.unwrap();
        leader.abort();
        assert!(leader.await.unwrap_err().is_cancelled());

        let stored = rig.store.lookup(crate::system_one::LLM_CLASSIFY_STORE_ROLE, &batch).unwrap().unwrap();
        assert_eq!(stored.outcomes.len(), 1);
        assert_eq!(rig.store.pending_facts().unwrap().len(), 1);
        assert_eq!(rig.facts(), 0);

        // The follower sees the stored outcome while fact_publish_hook holds its export pending.
        let mut follower = rig.invoke();
        let premature = tokio::select! {
            answer = &mut follower => Some(answer.unwrap()),
            entered = rig.publish_entered.recv() => { entered.unwrap(); None },
        };
        if premature.is_some() {
            assert_eq!(rig.facts(), 0);
        }
        rig.publish_release.send(()).unwrap();
        rig.publish_release.send(()).unwrap();
        let shared = await_flight(flight).await.unwrap();
        let (answer, facts_at_answer) = match premature {
            Some(answer) => answer,
            None => follower.await.unwrap(),
        };
        let answer = answer.unwrap();
        assert_eq!(shared.get(), answer.get());
        assert_eq!(rig.facts(), 1);
        assert_eq!(rig.provider.calls.load(Ordering::SeqCst), 1);
        assert_eq!(facts_at_answer, 1, "stored replay released an answer before its spend fact; the detached publisher committed the fact only after its gate opened");
    })
    .await
    .expect("spend publication must not strand a replay waiter");
}

#[tokio::test]
async fn shared_execution_publishes_spend_before_waking_waiters() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut rig = Rig::new();
        let leader = rig.invoke();
        rig.provider_entered.recv().await.unwrap();
        let (_, flight) = rig.flight();
        leader.abort();
        assert!(leader.await.unwrap_err().is_cancelled());
        assert!(rig.store.pending_facts().unwrap().is_empty());
        rig.provider.release.add_permits(1);

        // Join the actual flight before a stored replay can bypass its result channel.
        let follower = await_flight(flight);
        tokio::pin!(follower);
        let answer = tokio::select! {
            answer = &mut follower => answer.unwrap(),
            entered = rig.publish_entered.recv() => {
                entered.unwrap();
                assert_eq!(rig.facts(), 0);
                rig.publish_release.send(()).unwrap();
                follower.await.unwrap()
            },
        };
        assert_eq!(
            rig.facts(),
            1,
            "shared answer must have a published spend fact"
        );
        let (replay, facts_at_answer) = rig.invoke().await.unwrap();
        assert_eq!(replay.unwrap().get(), answer.get());
        assert_eq!(facts_at_answer, 1);
        assert_eq!(rig.facts(), 1);
        assert_eq!(rig.provider.calls.load(Ordering::SeqCst), 1);
    })
    .await
    .expect("leader cancellation must not strand the shared execution");
}

fn catalog_rig() -> (LlmTools, Arc<crate::account_routing::ListingCache>) {
    let (entered, _) = mpsc::unbounded_channel();
    let system = SystemOne::new(
        Arc::new(broca_store::SystemOneStore::open_in_memory().unwrap()),
        "catalog",
        Arc::new(Catalog),
        vec![ModelPin::jev(Arc::new(Provider {
            calls: AtomicUsize::new(0),
            entered,
            release: Semaphore::new(0),
        }))],
        Config::default(),
        Arc::default(),
    )
    .with_store_role(crate::system_one::LLM_CLASSIFY_STORE_ROLE);
    let listing = Arc::new(crate::account_routing::ListingCache::default());
    let tools = LlmTools::new(
        Arc::new(system),
        crate::config::LlmToolsConfig {
            private_content_providers: vec![],
        },
        Arc::new(NoPrivateContent),
    )
    .with_listing(listing.clone());
    (tools, listing)
}

fn credential(provider: &str, state: &str, operations: &[&str]) -> Value {
    json!({
        "id":"test-key", "state":state, "record_version":1, "categories":[], "type":"apikey",
        "serves":[], "operations":operations, "auth_method":"apikey", "provider_ids":[provider],
    })
}

fn listing(credentials: Vec<Value>) -> broca_subc::vault::ScopedList {
    serde_json::from_value(json!({
        "view":"vault-view", "grants":0, "grant_tuples":[], "credentials":credentials,
    }))
    .unwrap()
}

fn catalog_answer(tools: &LlmTools, digest_only: bool) -> Value {
    let answer = tools
        .catalog(&json!({"digest_only": digest_only}), None)
        .unwrap();
    serde_json::from_str(answer.get()).unwrap()
}

#[test]
fn classify_catalog_omits_tool_without_a_decision_model_login() {
    let (tools, cache) = catalog_rig();
    cache.store(listing(vec![credential("anthropic", "active", &["read"])]));
    assert_eq!(catalog_answer(&tools, false)["tools"], json!([]));
}

#[test]
fn classify_catalog_omits_tool_with_an_unusable_decision_model_login() {
    let (tools, cache) = catalog_rig();
    for (state, operations) in [("needs_reauth", &["read"][..]), ("active", &[][..])] {
        cache.store(listing(vec![credential("typesafe", state, operations)]));
        assert_eq!(catalog_answer(&tools, false)["tools"], json!([]), "{state}");
    }
}

#[test]
fn classify_catalog_bytes_match_before_first_listing_and_with_a_usable_login() {
    let (tools, cache) = catalog_rig();
    let expected = include_str!("../../tests/fixtures/llm-tools/classify-catalog.json").trim_end();
    assert_eq!(tools.catalog(&json!({}), None).unwrap().get(), expected);
    cache.store(listing(vec![credential("typesafe", "active", &["read"])]));
    assert_eq!(tools.catalog(&json!({}), None).unwrap().get(), expected);
    cache.store(listing(vec![]));
    assert_eq!(catalog_answer(&tools, false)["tools"], json!([]));
}

#[test]
fn classify_catalog_changes_consumer_fingerprint_when_a_login_appears_or_disappears() {
    let (tools, cache) = catalog_rig();
    cache.store(listing(vec![]));
    let without_login = catalog_answer(&tools, false);
    cache.store(listing(vec![credential("typesafe", "active", &["read"])]));
    let with_login = catalog_answer(&tools, false);
    for key in ["catalog_digest", "generation"] {
        assert_ne!(without_login[key], with_login[key], "unchanged {key}");
    }
    assert_eq!(without_login["tools"], json!([]));
    assert_eq!(with_login["tools"][0]["name"], CLASSIFY_TOOL_NAME);
    assert_eq!(
        catalog_answer(&tools, true),
        json!({
            "catalog_digest": with_login["catalog_digest"],
            "generation": with_login["generation"],
        }),
    );
    cache.store(listing(vec![]));
    assert_eq!(catalog_answer(&tools, false), without_login);
}

/// The guide comes with the tool and is part of what the digest covers, so an agent's guide is
/// renewed when only its text changes.
#[test]
fn the_catalog_gives_each_listed_tool_its_guide() {
    let (tools, _) = catalog_rig();
    let answer = catalog_answer(&tools, false);
    let guides = answer["capability_guides"].as_object().unwrap();
    assert_eq!(guides.keys().collect::<Vec<_>>(), [classify::TAG]);
    let typed: cortexkit_role_tool_provider::catalog::CatalogAnswer =
        serde_json::from_value(answer.clone()).unwrap();
    cortexkit_role_tool_provider::catalog::check_capability_guides(&typed).unwrap();

    let mut covered = answer.clone();
    covered.as_object_mut().unwrap().remove("catalog_digest");
    assert_eq!(answer["catalog_digest"], json!(hash(&covered)));

    // The model itself is offered none of these tools, so it gets no guide for them.
    let asked = json!({"params": {"tools": [CLASSIFY_TOOL_NAME], "direct": []}});
    let direct = tools.catalog(&asked, None).unwrap();
    let direct: Value = serde_json::from_str(direct.get()).unwrap();
    assert_eq!(direct["tools"], json!([]));
    assert_eq!(direct.get("capability_guides"), None);
}
