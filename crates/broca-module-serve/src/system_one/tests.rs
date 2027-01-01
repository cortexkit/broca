//! System One's `classify.run` engine against an in-process stand-in provider. The provider
//! side is gated by held futures (a semaphore the test releases), never by sleeps.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use broca_catalog::ModelBatchRow;
use broca_store::SystemOneStore;
use serde_json::{json, Value};
use tokio::sync::{Notify, Semaphore};

use super::*;

const JEV: &str = JEV_1_13_0;

#[path = "tests/routed.rs"]
mod routed;

pub(crate) use routed::with_test_routing;

impl SystemOne {
    /// Exercise the fixed adapter path used by pre-routing batches, without selecting a route.
    pub(crate) async fn spawn_legacy_call_for_test(
        self: Arc<Self>,
        params: String,
        scope: broca_store::system_one::BatchScope,
    ) -> Result<Box<RawValue>, Vec<u8>> {
        self.spawn_batch_task(move |service| async move {
            classify::run(&service, &params, &scope, None)
                .await
                .map_err(|error| refusal_body(&error))
        })
        .await
    }
}

/// What the stand-in answers for one item, by its state.
#[derive(Clone)]
enum Script {
    Unconnected,
    Credential,
    CredentialUnavailable,
    AccountError,
    AccountLimit(u64),
    Reply(ProviderReply),
    HeldReply(Arc<Semaphore>, ProviderReply),
    Attributed(String),
    Answer(String),
    Status(u16, Option<u64>),
    /// Wait for a permit on the semaphore, then answer.
    Held(Arc<Semaphore>, String),
    TimedHeld(Arc<Semaphore>, String),
    Panic,
}

#[derive(Default)]
struct StandIn {
    scripts: Mutex<HashMap<String, Vec<Script>>>,
    calls: Mutex<HashMap<String, usize>>,
    bodies: Mutex<Vec<String>>,
    held: AtomicUsize,
    entered: Notify,
}

fn key(state: &Value) -> String {
    String::from_utf8(serde_jcs::to_vec(state).unwrap()).unwrap()
}

impl StandIn {
    /// Script the answers for `state`, one per call; the last repeats.
    fn script(&self, state: &str, scripts: Vec<Script>) {
        self.scripts
            .lock()
            .unwrap()
            .insert(key(&json!(state)), scripts);
    }

    fn calls(&self, state: &str) -> usize {
        self.calls
            .lock()
            .unwrap()
            .get(&key(&json!(state)))
            .copied()
            .unwrap_or(0)
    }
}

#[async_trait]
impl ClassifierProvider for StandIn {
    fn egress_host(&self) -> String {
        "stand-in.invalid".into()
    }

    fn credential_id(&self) -> Option<String> {
        Some("apikey:typesafe".into())
    }

    async fn call(&self, body: String) -> ProviderReply {
        self.bodies.lock().unwrap().push(body.clone());
        let request: Value = serde_json::from_str(&body).unwrap();
        let key = key(&request["state"]);
        let n = {
            let mut calls = self.calls.lock().unwrap();
            let n = calls.entry(key.clone()).or_default();
            *n += 1;
            *n
        };
        let script = {
            let scripts = self.scripts.lock().unwrap();
            scripts
                .get(&key)
                .map(|list| list[(n - 1).min(list.len() - 1)].clone())
        };
        match script {
            Some(Script::Unconnected) => ProviderReply::Unconnected("could not connect".into()),
            Some(Script::Credential) => ProviderReply::Credential("needs a new sign-in".into()),
            Some(Script::CredentialUnavailable) => {
                ProviderReply::CredentialUnavailable("the vault couldn't be reached".into())
            }
            Some(Script::AccountError) => ProviderReply::ClassifiedError {
                error: cortexkit_role_classifier::errors::ItemError::for_code(
                    cortexkit_role_classifier::errors::ACCOUNT_NOT_ENTITLED,
                    "insufficient quota",
                ),
                provider_code: Some("insufficient_quota".into()),
                may_have_spent: false,
                reported: None,
                credential_refusal_proof: None,
            },
            Some(Script::AccountLimit(wait)) => ProviderReply::WorkersAiError {
                status: 429,
                code: Some(3036),
                retry_after_ms: Some(wait),
                reported: None,
                credential_refusal_proof: None,
            },
            Some(Script::Attributed(body)) => ProviderReply::AttributedAnswer {
                body: body.into_bytes(),
                auth_selection: Some("apikey:a".into()),
                account_ref: Some("provider-account-123".into()),
            },
            None => ProviderReply::Status {
                status: 500,
                retry_after_ms: None,
            },
            Some(Script::Answer(body)) => ProviderReply::Answered(body.into_bytes()),
            Some(Script::Status(status, retry_after_ms)) => ProviderReply::Status {
                status,
                retry_after_ms,
            },
            Some(Script::Reply(reply)) => reply,
            Some(Script::Held(gate, body)) => {
                self.held_reply(gate, ProviderReply::Answered(body.into_bytes()))
                    .await
            }
            Some(Script::HeldReply(gate, reply)) => self.held_reply(gate, reply).await,
            Some(Script::TimedHeld(gate, body)) => {
                self.held.fetch_add(1, Ordering::SeqCst);
                self.entered.notify_waiters();
                let reply = tokio::select! {
                    biased;
                    _ = tokio::time::sleep(std::time::Duration::from_secs(10)) => ProviderReply::Transport("adapter response deadline elapsed".into()),
                    permit = gate.acquire() => {
                        drop(permit.unwrap());
                        ProviderReply::Answered(body.into_bytes())
                    }
                };
                self.held.fetch_sub(1, Ordering::SeqCst);
                reply
            }
            Some(Script::Panic) => panic!("the stand-in provider panicked on purpose"),
        }
    }
}

impl StandIn {
    async fn held_reply(&self, gate: Arc<Semaphore>, reply: ProviderReply) -> ProviderReply {
        self.held.fetch_add(1, Ordering::SeqCst);
        self.entered.notify_waiters();
        let _permit = gate.acquire().await.unwrap();
        self.held.fetch_sub(1, Ordering::SeqCst);
        reply
    }
}

struct Rows(HashMap<String, ModelBatchRow>);

impl BatchCatalog for Rows {
    fn row(&self, catalog_id: &str) -> Option<ModelBatchRow> {
        self.0.get(catalog_id).cloned()
    }
}

fn row(kind: Option<&str>) -> ModelBatchRow {
    ModelBatchRow {
        model_name: None,
        provider_name: None,
        kind: kind.map(str::to_owned),
        context_tokens: None,
        attachment: false,
        input_rate_nanos: Some(42_000_000),
        output_rate_nanos: Some(0),
    }
}

fn catalog() -> Arc<Rows> {
    Arc::new(Rows(HashMap::from([
        (JEV.to_owned(), row(Some("decision"))),
        ("openai/gpt-chat".to_owned(), row(Some("chat"))),
        ("openai/kindless".to_owned(), row(None)),
        (
            "cloudflare-workers-ai/@cf/cloudflare/clef".to_owned(),
            row(Some("decision")),
        ),
    ])))
}

struct Rig {
    service: Arc<SystemOne>,
    stand_in: Arc<StandIn>,
    gauge: Arc<AtomicUsize>,
    store: Arc<SystemOneStore>,
}

fn rig_with(store: Arc<SystemOneStore>, config: Config) -> Rig {
    rig_owned(store, config, "this-process")
}

/// A rig whose service holds batches as `owner`, so two rigs on one store play two processes.
fn rig_owned(store: Arc<SystemOneStore>, config: Config, owner: &str) -> Rig {
    let stand_in = Arc::new(StandIn::default());
    let gauge = Arc::new(AtomicUsize::new(0));
    let service = Arc::new(SystemOne::new(
        Arc::clone(&store),
        owner,
        catalog(),
        vec![ModelPin::jev(stand_in.clone())],
        config,
        Arc::clone(&gauge),
    ));
    Rig {
        service,
        stand_in,
        gauge,
        store,
    }
}

fn rig() -> Rig {
    rig_with(
        Arc::new(SystemOneStore::open_in_memory().unwrap()),
        Config::default(),
    )
}

#[tokio::test]
async fn usage_fact_conflict_does_not_block_classify_or_later_facts() {
    use broca_store::export_index::SystemOneFactEmission;
    use broca_store::system_one::{BatchClaim, Claimed, Outcome, PaidRecord, StoredOutcome};

    let root = broca_test_support::scratch_root().join(format!(
        "system-one-export-before-ack-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let store_path = root.join("system-one.db");
    let export_path = root.join("run-index.db");
    let initial = rig_with(
        Arc::new(SystemOneStore::open(&store_path).unwrap()),
        Config::default(),
    );
    let export = broca_store::SqliteStore::open(&export_path).unwrap();
    let fact = broca_store::system_one::FactContext {
        source_instance_id: export.source_instance_id().into(),
        provider: "typesafe".into(),
        model: "jev-1.13.0".into(),
        auth_selection: None,
        account_ref: None,
        spend_nanos: 42,
    };
    for batch_id in ["identical", "old"] {
        assert!(matches!(
            initial
                .store
                .claim(&BatchClaim {
                    role: STORE_ROLE,
                    batch_id,
                    model: JEV,
                    identity: "{}",
                    body_digest: batch_id,
                    frozen_row: "{}",
                    trust_id: None,
                    scope: &test_scope(),
                    ceiling_nanos: None,
                    owner: &initial.service.owner,
                    now_ms: 1,
                })
                .unwrap(),
            Claimed::Fresh
        ));
        assert!(initial
            .store
            .record_paid(
                STORE_ROLE,
                batch_id,
                &initial.service.owner,
                &StoredOutcome {
                    index: 0,
                    outcome: Outcome::Answered("{}".into()),
                    input_tokens: Some(1),
                    output_tokens: None,
                },
                &PaidRecord {
                    spend_nanos: 42,
                    now_ms: 1,
                    fact: Some(&fact)
                },
            )
            .unwrap());
    }
    let pending = initial.store.pending_facts().unwrap();
    assert_eq!(pending.len(), 2);
    // This writer records no charge basis. Both pending rows are replaced by the bytes an older
    // writer left in the outbox, stamped with one, so the flush below replays old rows.
    let stamped = |fact: &broca_core::system_one_fact::SystemOneFact| {
        assert_eq!(fact.charge_basis, None);
        assert_eq!(fact.charge_basis_mapping_version, None);
        assert_eq!(fact.charge_basis_overrides, None);
        let mut fact = fact.clone();
        fact.charge_basis = Some(broca_core::ChargeBasis::MeteredApi);
        fact.charge_basis_mapping_version = Some(1);
        fact.charge_basis_overrides = Some("none".into());
        fact
    };
    let identical = &stamped(&pending[0].fact);
    let old = &stamped(&pending[1].fact);
    {
        let conn = rusqlite::Connection::open(&store_path).unwrap();
        for fact in [identical, old] {
            assert_eq!(
                conn.execute(
                    "UPDATE usage_outbox SET fact_json=?2 WHERE fact_id=?1",
                    rusqlite::params![fact.fact_id, serde_json::to_string(fact).unwrap()],
                )
                .unwrap(),
                1
            );
        }
    }
    assert_eq!(
        export.emit_system_one_fact(identical).unwrap(),
        SystemOneFactEmission::Inserted
    );
    // The export already holds this writer's bytes for the old row's fact: the newer row that
    // omits the charge-basis fields is a genuine conflict with the pending old bytes.
    let conflicting = &pending[1].fact;
    assert_eq!(
        export.emit_system_one_fact(conflicting).unwrap(),
        SystemOneFactEmission::Inserted
    );
    let before = export.read_export_page(None, 10).unwrap();
    drop(initial);
    drop(export);

    let export = Arc::new(broca_store::SqliteStore::open(&export_path).unwrap());
    let mut rig = rig_owned(
        Arc::new(SystemOneStore::open(&store_path).unwrap()),
        Config::default(),
        "reopened-process",
    );
    Arc::get_mut(&mut rig.service).unwrap().export = Some(export.clone());
    assert_eq!(
        export.emit_system_one_fact(identical).unwrap(),
        SystemOneFactEmission::AlreadyPresent
    );
    assert_eq!(
        export.emit_system_one_fact(old).unwrap(),
        SystemOneFactEmission::ConflictingBytes
    );
    rig.stand_in.script(
        "new",
        vec![Script::Answer(noul("0.5", Some(r#"{"input_tokens":10}"#)))],
    );
    let request = params("new", JEV, &["new"], None);
    let (_, events) = broca_test_support::capture_logs(async {
        rig.service.flush_facts().unwrap();
        rig.service.flush_facts().unwrap();
    })
    .await;
    assert_eq!(
        events
            .iter()
            .filter(|event| event.message().contains("usage export fact conflicts"))
            .count(),
        1
    );
    assert_eq!(export.read_export_page(None, 10).unwrap(), before);
    assert!(rig.service.health()["spend_nanos_by_model"]
        .as_object()
        .unwrap()
        .is_empty());
    let remaining = rig.store.pending_facts().unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].fact, *old);
    assert_eq!(remaining[0].spend_nanos, 42);
    let first = admitted(&rig, request.clone()).await;
    let replay = admitted(&rig, request).await;
    assert_eq!(first, replay);
    assert_eq!(
        rig.service.fact_scans.load(Ordering::Relaxed),
        2,
        "scan the initial outbox and once after the new fact, but not on replay"
    );
    assert_eq!(rig.stand_in.calls("new"), 1);
    // Ignored inserts can leave sequence gaps, but only the later paid fact is new.
    let tail = export.read_export_page(before.next, 10).unwrap();
    assert_eq!(tail.facts.len(), 1);
    let broca_core::system_one_fact::UsageExportSegment::SystemOne(new) = &tail.facts[0].segment
    else {
        panic!("expected a System One fact");
    };
    assert_eq!(new.batch_id, "new");
    assert_eq!(new.usage.input_tokens, Some(10));
    assert_eq!(tail.high_water, tail.facts[0].export_seq);
    let remaining = rig.store.pending_facts().unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].fact, *old);
    drop(rig);
    drop(export);
    broca_test_support::remove_rig_dir(root);
}

#[test]
fn unchanged_empty_usage_outbox_is_not_rescanned() {
    let mut rig = rig();
    let service = Arc::get_mut(&mut rig.service).unwrap();
    service.export = Some(Arc::new(
        broca_store::SqliteStore::open_in_memory().unwrap(),
    ));
    service.flush_facts().unwrap();
    service.flush_facts().unwrap();
    assert_eq!(service.fact_scans.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn legacy_pinned_batch_replays_captured_bytes_on_the_classifier() {
    let rig = rig();
    rig.stand_in.script(
        "legacy",
        vec![Script::Answer(noul(
            "0.50",
            Some(r#"{"input_tokens":10,"output_tokens":0}"#),
        ))],
    );
    let describe = serde_json::to_string(&rig.service.describe()).unwrap();
    let request = params("legacy", JEV, &["legacy"], None);
    let reply = admitted(&rig, request.clone()).await;
    let replay = rig
        .service
        .clone()
        .spawn_call(request, test_scope())
        .await
        .unwrap();
    assert_eq!(replay.get(), reply);
    assert_eq!(rig.stand_in.calls("legacy"), 1);
    let stored = rig.store.lookup(STORE_ROLE, "legacy").unwrap().unwrap();
    let row = serde_json::to_string(&json!({
        "model": stored.model, "identity": stored.identity,
        "body_digest": stored.args_digest, "frozen_row": stored.frozen_row,
        "ceiling_nanos": stored.ceiling_nanos, "spent_nanos": stored.spent_nanos,
        "outcome": match &stored.outcomes[0].outcome { broca_store::system_one::Outcome::Answered(body) => body, _ => panic!("not answered") },
        "input_tokens": stored.outcomes[0].input_tokens, "output_tokens": stored.outcomes[0].output_tokens,
    })).unwrap();
    assert_eq!(
        describe,
        r#"{"role":"classifier/v1","limits":{"max_items":16,"max_request_bytes":1048576},"models":[{"model":"typesafe/jev-1.13.0","max_questions":64,"max_items":16,"images":null,"price":{"input_per_mtok_usd":0.042,"output_per_mtok_usd":0},"egress_host":"stand-in.invalid"}],"image_reference":{}}"#
    );
    assert_eq!(
        reply,
        r#"{"batch_id":"legacy","model":"typesafe/jev-1.13.0","items":[{"index":0,"answers":{"q":{"type":"noul","noul":0.50}},"usage":{"input_tokens":10,"output_tokens":0}}],"usage":{"input_tokens":10,"output_tokens":0},"cost_usd":4.2e-7}"#
    );
    assert_eq!(
        row,
        r#"{"body_digest":"a659464c0315a5d18658622688ba2230d6bc1686047b2db193f2bb8a80b3cafc","ceiling_nanos":null,"frozen_row":"{\"input_rate_nanos\":42000000,\"output_rate_nanos\":0}","identity":"{\"model\":\"typesafe/jev-1.13.0\",\"questions\":\"5e487dd1b0e0d97c4ba5ad2e74a59a2ad6d9a1135a40a3ae19cbb852dcebb017\",\"items\":[\"2b214277bf53050b2588f585fcd9ea30da86927860b5ac6d6047b3137b720d3a\"]}","input_tokens":10,"model":"typesafe/jev-1.13.0","outcome":"{\"q\":{\"type\":\"noul\",\"noul\":0.50}}","output_tokens":0,"spent_nanos":420}"#
    );
}

fn noul(value: &str, usage: Option<&str>) -> String {
    let usage = usage.map_or(String::new(), |usage| format!(",\"usage\":{usage}"));
    format!(r#"{{"model":"jev-1.13.0","answers":{{"q":{{"type":"noul","noul":{value}}}}}{usage}}}"#)
}

fn params(batch: &str, model: &str, states: &[&str], max_cost_usd: Option<f64>) -> String {
    let mut params = json!({
        "batch_id": batch,
        "model": model,
        "questions": {"q": {"type": "noul", "instructions": "Is it flagged?"}},
        "items": states.iter().map(|state| json!({"state": state})).collect::<Vec<_>>(),
    });
    if let Some(max) = max_cost_usd {
        params["max_cost_usd"] = json!(max);
    }
    params.to_string()
}

/// The reply text of an admitted call.
async fn admitted(rig: &Rig, params: String) -> String {
    match Arc::clone(&rig.service)
        .spawn_legacy_call_for_test(params, test_scope())
        .await
    {
        Ok(reply) => reply.get().to_owned(),
        Err(body) => panic!("refused: {}", String::from_utf8_lossy(&body)),
    }
}

async fn refused(rig: &Rig, params: String) -> Value {
    match Arc::clone(&rig.service)
        .spawn_legacy_call_for_test(params, test_scope())
        .await
    {
        Ok(reply) => panic!("admitted: {}", reply.get()),
        Err(body) => serde_json::from_slice(&body).unwrap(),
    }
}

fn items(reply: &str) -> Vec<Value> {
    serde_json::from_str::<Value>(reply).unwrap()["items"]
        .as_array()
        .unwrap()
        .clone()
}

/// The exact text of item `i`'s answers in a reply.
fn answers_text(reply: &str, i: usize) -> String {
    #[derive(serde::Deserialize)]
    struct Raw<'a> {
        #[serde(borrow)]
        items: Vec<RawItem<'a>>,
    }
    #[derive(serde::Deserialize)]
    struct RawItem<'a> {
        #[serde(borrow, default)]
        answers: Option<&'a RawValue>,
    }
    let raw: Raw<'_> = serde_json::from_str(reply).unwrap();
    raw.items[i].answers.expect("answered").get().to_owned()
}

#[tokio::test]
async fn answers_keep_the_providers_number_spelling_and_request_order() {
    let rig = rig();
    let spelled = r#"{"q":{"type":"noul","noul":0.1234567890123456789},"x":{"type":"score","score":1.50,"probabilities":{"0":5E-1}}}"#;
    rig.stand_in.script(
        "a",
        vec![Script::Answer(format!(
            r#"{{"model":"jev-1.13.0","answers":{spelled}}}"#
        ))],
    );
    rig.stand_in
        .script("b", vec![Script::Answer(noul("0.20", None))]);
    let reply = admitted(&rig, params("order", JEV, &["a", "b"], None)).await;
    assert_eq!(answers_text(&reply, 0), spelled);
    assert_eq!(
        answers_text(&reply, 1),
        r#"{"q":{"type":"noul","noul":0.20}}"#
    );
    let items = items(&reply);
    assert_eq!(
        (items[0]["index"].clone(), items[1]["index"].clone()),
        (json!(0), json!(1))
    );
    let replay = admitted(&rig, params("order", JEV, &["a", "b"], None)).await;
    assert_eq!(replay, reply, "a replay is the same reply byte for byte");
    assert_eq!(rig.stand_in.calls("a"), 1);
    let sent: Value = serde_json::from_str(&rig.stand_in.bodies.lock().unwrap()[0]).unwrap();
    assert_eq!(
        sent["model"], "jev-1.13.0",
        "the pinned row sends TypeSafe's versioned id, never the moving jev-latest alias"
    );
}

/// Jev 1.14 is pinned beside 1.13: its wire model is its catalog id's model part, the same
/// derivation that gives 1.13 the `cortexkit-role-classifier` crate's `models::JEV_1_13_0`, and
/// it is listed only while the catalog holds its row with kind `decision`.
#[tokio::test]
async fn jev_1_14_sends_its_own_version_and_lists_with_its_catalog_row() {
    assert_eq!(
        ModelPin::jev(Arc::new(StandIn::default())).provider_model,
        cortexkit_role_classifier::provider::models::JEV_1_13_0
    );
    let stand_in = Arc::new(StandIn::default());
    let with_row = |present: bool| {
        let mut rows = HashMap::from([(JEV.to_owned(), row(Some("decision")))]);
        if present {
            rows.insert(JEV_1_14_0.to_owned(), row(Some("decision")));
        }
        Arc::new(SystemOne::new(
            Arc::new(SystemOneStore::open_in_memory().unwrap()),
            "this-process",
            Arc::new(Rows(rows)),
            vec![
                ModelPin::jev(stand_in.clone()),
                ModelPin::jev_1_14(stand_in.clone()),
            ],
            Config::default(),
            Arc::default(),
        ))
    };
    let listed = |service: &SystemOne| -> Vec<String> {
        serde_json::to_value(service.describe()).unwrap()["models"]
            .as_array()
            .unwrap()
            .iter()
            .map(|model| model["model"].as_str().unwrap().to_owned())
            .collect()
    };
    assert_eq!(listed(&with_row(false)), [JEV]);
    let service = with_row(true);
    assert_eq!(listed(&service), [JEV, JEV_1_14_0]);
    stand_in.script(
        "a",
        vec![Script::Answer(
            r#"{"model":"jev-1.14.0","answers":{"q":{"type":"noul","noul":0.3}}}"#.to_owned(),
        )],
    );
    let rig = Rig {
        service,
        stand_in: stand_in.clone(),
        gauge: Arc::default(),
        store: Arc::new(SystemOneStore::open_in_memory().unwrap()),
    };
    admitted(&rig, params("jev-1.14", JEV_1_14_0, &["a"], None)).await;
    let sent: Value = serde_json::from_str(&stand_in.bodies.lock().unwrap()[0]).unwrap();
    assert_eq!(sent["model"], "jev-1.14.0");
}

#[tokio::test]
async fn jev_1_16_sends_its_own_version_and_lists_with_its_catalog_row() {
    let stand_in = Arc::new(StandIn::default());
    let with_row = |kind: Option<&str>| {
        let mut rows = HashMap::from([
            (JEV.to_owned(), row(Some("decision"))),
            (JEV_1_14_0.to_owned(), row(Some("decision"))),
        ]);
        if let Some(kind) = kind {
            let mut jev = row(Some(kind));
            jev.context_tokens = Some(64_000);
            jev.input_rate_nanos = Some(21_000_000);
            rows.insert(JEV_1_16_0.to_owned(), jev);
        }
        Arc::new(SystemOne::new(
            Arc::new(SystemOneStore::open_in_memory().unwrap()),
            "this-process",
            Arc::new(Rows(rows)),
            vec![
                ModelPin::jev(stand_in.clone()),
                ModelPin::jev_1_14(stand_in.clone()),
                ModelPin::jev_1_16(stand_in.clone()),
            ],
            Config::default(),
            Arc::default(),
        ))
    };
    let listed = |service: &SystemOne| {
        serde_json::to_value(service.describe()).unwrap()["models"]
            .as_array()
            .unwrap()
            .clone()
    };
    for kind in [None, Some("chat")] {
        let models = listed(&with_row(kind));
        assert_eq!(models.len(), 2);
        assert_eq!(models[0]["model"], JEV);
        assert_eq!(models[1]["model"], JEV_1_14_0);
    }
    let service = with_row(Some("decision"));
    let models = listed(&service);
    assert_eq!(models.len(), 3);
    assert_eq!(models[2]["model"], JEV_1_16_0);
    assert_eq!(models[2]["price"]["input_per_mtok_usd"], json!(0.021));
    assert_eq!(models[2]["price"]["output_per_mtok_usd"], json!(0));
    stand_in.script(
        "a",
        vec![Script::Answer(
            r#"{"model":"jev-1.16.0","answers":{"q":{"type":"noul","noul":0.3}}}"#.to_owned(),
        )],
    );
    let rig = Rig {
        service,
        stand_in: stand_in.clone(),
        gauge: Arc::default(),
        store: Arc::new(SystemOneStore::open_in_memory().unwrap()),
    };
    admitted(&rig, params("jev-1.16", JEV_1_16_0, &["a"], None)).await;
    let sent: Value = serde_json::from_str(&stand_in.bodies.lock().unwrap()[0]).unwrap();
    assert_eq!(sent["model"], "jev-1.16.0");
}

/// A reply naming another model is still answered and stored; only the difference is
/// reported, so the row's pin, not the provider's alias resolution, decides what is billed.
#[tokio::test]
async fn a_reply_from_another_model_is_answered_and_reported() {
    use super::classify::answered_by_another_model;
    assert_eq!(
        answered_by_another_model("jev-1.13.0", Some("jev-1.14.0")),
        Some("jev-1.14.0")
    );
    assert_eq!(
        answered_by_another_model("jev-1.13.0", Some("jev-1.13.0")),
        None
    );
    assert_eq!(answered_by_another_model("jev-1.13.0", None), None);
    let rig = rig();
    rig.stand_in.script(
        "a",
        vec![Script::Answer(
            r#"{"model":"jev-1.14.0","answers":{"q":{"type":"noul","noul":0.3}}}"#.to_owned(),
        )],
    );
    let reply = admitted(&rig, params("other-model", JEV, &["a"], None)).await;
    assert_eq!(
        answers_text(&reply, 0),
        r#"{"q":{"type":"noul","noul":0.3}}"#
    );
}

/// The crash test: a call is cut off after one outcome is durable (its task is dropped while
/// the provider holds the second item). The re-send asks the provider only for the items
/// with no stored outcome, and serves the stored one byte for byte.
#[tokio::test]
async fn a_resend_after_an_interrupted_call_asks_only_unanswered_items() {
    let rig = rig();
    let gate = Arc::new(Semaphore::new(0));
    rig.stand_in.script(
        "a",
        vec![Script::Answer(noul(
            "0.1000",
            Some(r#"{"input_tokens":5}"#),
        ))],
    );
    rig.stand_in.script(
        "b",
        vec![
            Script::Held(Arc::clone(&gate), noul("0.2", None)),
            Script::Answer(noul("0.2", None)),
        ],
    );
    rig.stand_in
        .script("c", vec![Script::Answer(noul("0.3", None))]);
    let body = params("crash", JEV, &["a", "b", "c"], None);
    let service = Arc::clone(&rig.service);
    let call = {
        let body = body.clone();
        tokio::spawn(async move { classify::run(&service, &body, &test_scope(), None).await })
    };
    while rig.stand_in.held.load(Ordering::SeqCst) == 0 {
        rig.stand_in.entered.notified().await;
    }
    let stored = rig.store.outcomes(STORE_ROLE, "crash").unwrap();
    assert_eq!(stored.len(), 1, "item 0 is durable before item 1 is sent");
    call.abort();
    let _ = call.await;
    // The dropped call's hold is released on its own; wait for the blocking release.
    for _ in 0..1000 {
        if !rig.service.claims.lock().unwrap().contains_key("crash") {
            break;
        }
        tokio::task::yield_now().await;
    }
    let mut reply = None;
    for _ in 0..1000 {
        match Arc::clone(&rig.service)
            .spawn_legacy_call_for_test(body.clone(), test_scope())
            .await
        {
            Ok(text) => {
                reply = Some(text.get().to_owned());
                break;
            }
            Err(_) => tokio::task::yield_now().await,
        }
    }
    let reply = reply.expect("the batch was released");
    assert_eq!(
        answers_text(&reply, 0),
        r#"{"q":{"type":"noul","noul":0.1000}}"#
    );
    assert_eq!(
        rig.stand_in.calls("a"),
        1,
        "the stored answer is never re-asked"
    );
    assert_eq!(
        rig.stand_in.calls("b"),
        2,
        "the interrupted item is asked again"
    );
    assert_eq!(
        rig.stand_in.calls("c"),
        1,
        "the never-sent item is asked once"
    );
}

/// A partial batch stays running while its owner's lifetime lock is held. Once the owner
/// disappears, startup releases it and a re-send asks only the unanswered item.
#[tokio::test]
async fn a_batch_a_dead_process_held_is_released_at_startup_and_resumed() {
    let path = broca_test_support::scratch_root()
        .join(format!("system-one-dead-holder-{}.db", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let first = rig_with(
        Arc::new(SystemOneStore::open(&path).unwrap()),
        Config::default(),
    );
    let body = params("dead", JEV, &["a", "b"], None);
    use broca_store::system_one::{BatchClaim, Outcome, StoredOutcome};
    use sha2::{Digest, Sha256};
    let request = cortexkit_role_classifier::request::parse_request(&body).unwrap();
    let identity = serde_json::to_string(
        &cortexkit_role_classifier::identity::BatchIdentity::of(&request).unwrap(),
    )
    .unwrap();
    let digest = format!("{:x}", Sha256::digest(identity.as_bytes()));
    first
        .store
        .claim(&BatchClaim {
            role: STORE_ROLE,
            batch_id: "dead",
            model: JEV,
            identity: &identity,
            body_digest: &digest,
            frozen_row: r#"{"input_rate_nanos":42000000,"output_rate_nanos":0}"#,
            trust_id: None,
            scope: &test_scope(),
            ceiling_nanos: None,
            owner: &first.service.owner,
            now_ms: 1,
        })
        .unwrap();
    first
        .store
        .record(
            STORE_ROLE,
            "dead",
            &first.service.owner,
            &StoredOutcome {
                index: 0,
                outcome: Outcome::Answered(r#"{"q":{"type":"noul","noul":0.5}}"#.into()),
                input_tokens: None,
                output_tokens: None,
            },
            0,
            2,
        )
        .unwrap();

    let second = rig_owned(
        Arc::new(SystemOneStore::open(&path).unwrap()),
        Config::default(),
        "next-process",
    );
    second
        .stand_in
        .script("b", vec![Script::Answer(noul("0.6", None))]);
    let blocked = refused(&second, body.clone()).await;
    assert_eq!(blocked["code"], "batch_in_progress");
    assert_eq!(
        second.service.release_abandoned().unwrap(),
        0,
        "a live owner must keep its claim"
    );
    drop(first);
    assert_eq!(second.service.release_abandoned().unwrap(), 1);
    let reply = admitted(&second, body).await;
    assert_eq!(
        answers_text(&reply, 0),
        r#"{"q":{"type":"noul","noul":0.5}}"#
    );
    assert_eq!(
        second.stand_in.calls("a"),
        0,
        "the stored answer is served from the store"
    );
    assert_eq!(second.stand_in.calls("b"), 1);
}

#[tokio::test]
async fn a_concurrent_call_for_a_held_batch_is_refused_at_once() {
    let rig = rig();
    let gate = Arc::new(Semaphore::new(0));
    rig.stand_in.script(
        "a",
        vec![Script::Held(Arc::clone(&gate), noul("0.4", None))],
    );
    let body = params("flight", JEV, &["a"], None);
    let first = tokio::spawn(
        Arc::clone(&rig.service).spawn_legacy_call_for_test(body.clone(), test_scope()),
    );
    while rig.stand_in.held.load(Ordering::SeqCst) == 0 {
        rig.stand_in.entered.notified().await;
    }
    assert_eq!(
        rig.gauge.load(Ordering::SeqCst),
        1,
        "the running call is counted"
    );
    let second = refused(&rig, body.clone()).await;
    assert_eq!(second["code"], "batch_in_progress");
    assert_eq!(second["detail"]["class"], "transient");
    assert!(second["detail"]["retry_after_ms"].is_u64());
    gate.add_permits(1);
    first.await.unwrap().unwrap();
    assert_eq!(rig.gauge.load(Ordering::SeqCst), 0);
    admitted(&rig, body).await;
    assert_eq!(rig.stand_in.calls("a"), 1);
}

#[tokio::test]
async fn a_different_body_under_a_recorded_id_is_refused_naming_the_field() {
    let rig = rig();
    for state in ["a", "b", "c"] {
        rig.stand_in
            .script(state, vec![Script::Answer(noul("0.1", None))]);
    }
    admitted(&rig, params("reuse", JEV, &["a", "b"], None)).await;
    let changed = refused(&rig, params("reuse", JEV, &["a", "c"], None)).await;
    assert_eq!(changed["code"], "batch_id_reuse");
    assert_eq!(changed["detail"]["field"], "items[1]");
    let added = refused(&rig, params("reuse", JEV, &["a", "b", "c"], None)).await;
    assert_eq!(added["detail"]["field"], "items");
    assert_eq!(rig.stand_in.calls("c"), 0);
    // A different ceiling is not a different body.
    admitted(&rig, params("reuse", JEV, &["a", "b"], Some(5.0))).await;
}

/// Usage that costs `usd` at Jev's 0.042 USD per million input tokens.
fn costing(usd: f64) -> String {
    format!(
        r#"{{"input_tokens":{}}}"#,
        (usd * 1e6 / 0.042).ceil() as u64 + 1
    )
}

#[tokio::test]
async fn a_looser_resend_cannot_raise_the_ceiling() {
    let rig = rig();
    rig.stand_in.script(
        "t",
        vec![Script::Status(503, None), Script::Answer(noul("0.7", None))],
    );
    rig.stand_in
        .script("s", vec![Script::Answer(noul("0.7", Some(&costing(2.0))))]);
    let first = admitted(&rig, params("loose", JEV, &["t", "s"], Some(1.0))).await;
    assert_eq!(items(&first)[0]["error"]["code"], "provider_error");
    let resend = admitted(&rig, params("loose", JEV, &["t", "s"], Some(1000.0))).await;
    assert_eq!(items(&resend)[0]["error"]["code"], "cost_exceeded");
    assert_eq!(
        rig.stand_in.calls("t"),
        1,
        "an item over the ceiling is not sent"
    );
}

#[tokio::test]
async fn a_tighter_resend_is_recorded_before_anything_is_sent() {
    let rig = rig();
    rig.stand_in.script(
        "a",
        vec![
            Script::Unconnected,
            Script::Unconnected,
            Script::Answer(noul("0.7", Some(&costing(2.0)))),
        ],
    );
    rig.stand_in.script(
        "x",
        vec![
            Script::Unconnected,
            Script::Unconnected,
            Script::Answer(noul("0.7", None)),
        ],
    );
    admitted(&rig, params("tight", JEV, &["a", "x"], Some(1000.0))).await;
    admitted(&rig, params("tight", JEV, &["a", "x"], Some(1.0))).await;
    assert_eq!(
        rig.store.ledger(STORE_ROLE, "tight").unwrap().unwrap().0,
        Some(1_000_000_000)
    );
    let third = admitted(&rig, params("tight", JEV, &["a", "x"], Some(1000.0))).await;
    let third = items(&third);
    assert!(third[0]["answers"].is_object());
    assert_eq!(third[1]["error"]["code"], "cost_exceeded");
    assert_eq!(rig.stand_in.calls("x"), 2);
}

/// A call releases its stored hold (here, successfully) before it answers, so a caller that
/// re-sends the same batch the moment it is answered is served, not refused
/// `batch_in_progress` by the finished call.
/// The release a dropped hold would start is held shut for the whole test: if a normally
/// ended call left its release to that path, the re-send would find the row still `running`
/// every time, not only when the release thread happened to lose the race.
#[tokio::test]
async fn an_immediate_resend_after_a_reply_finds_the_batch_released() {
    let rig = rig();
    rig.stand_in.script(
        "a",
        vec![Script::Answer(noul("0.4", None)), Script::Status(500, None)],
    );
    rig.stand_in.script(
        "t",
        vec![Script::Status(503, None), Script::Answer(noul("0.5", None))],
    );
    let (_shut, gate) = std::sync::mpsc::channel::<()>();
    *rig.service.fallback_release_gate.lock().unwrap() = Some(gate);
    let body = params("prompt", JEV, &["a", "t"], None);
    let first = admitted(&rig, body.clone()).await;
    assert_eq!(items(&first)[1]["error"]["code"], "provider_error");
    let again = admitted(&rig, body).await;
    let again = items(&again);
    assert_eq!(again[0]["answers"], items(&first)[0]["answers"]);
    assert!(again[1]["answers"].is_object());
    assert_eq!((rig.stand_in.calls("a"), rig.stand_in.calls("t")), (1, 2));
}

#[tokio::test]
async fn stored_permanent_errors_are_served_and_transient_ones_retried() {
    let rig = rig();
    rig.stand_in.script(
        "p",
        vec![Script::Status(422, None), Script::Answer(noul("0.1", None))],
    );
    rig.stand_in.script(
        "t",
        vec![Script::Status(503, None), Script::Answer(noul("0.2", None))],
    );
    let first = admitted(&rig, params("stored", JEV, &["p", "t"], None)).await;
    let first = items(&first);
    assert_eq!(first[0]["error"]["code"], "invalid_item");
    assert_eq!(first[0]["error"]["class"], "permanent");
    assert_eq!(first[1]["error"]["code"], "provider_error");
    let again = admitted(&rig, params("stored", JEV, &["p", "t"], None)).await;
    let again = items(&again);
    assert_eq!(again[0]["error"], first[0]["error"]);
    assert!(again[1]["answers"].is_object());
    assert_eq!((rig.stand_in.calls("p"), rig.stand_in.calls("t")), (1, 2));
}

#[tokio::test]
async fn an_auth_failure_stops_the_call_and_is_never_stored() {
    let rig = rig();
    rig.stand_in
        .script("a", vec![Script::Answer(noul("0.1", None))]);
    rig.stand_in.script(
        "b",
        vec![Script::Status(401, None), Script::Answer(noul("0.2", None))],
    );
    rig.stand_in
        .script("c", vec![Script::Answer(noul("0.3", None))]);
    let first = admitted(&rig, params("auth", JEV, &["a", "b", "c"], None)).await;
    let first = items(&first);
    assert!(first[0]["answers"].is_object());
    assert_eq!(first[1]["error"]["code"], "auth_failed");
    assert_eq!(first[2]["error"]["code"], "auth_failed");
    assert_eq!(rig.stand_in.calls("c"), 0, "nothing is sent after the stop");
    let again = admitted(&rig, params("auth", JEV, &["a", "b", "c"], None)).await;
    assert!(items(&again).iter().all(|item| item["answers"].is_object()));
    assert_eq!(
        (
            rig.stand_in.calls("a"),
            rig.stand_in.calls("b"),
            rig.stand_in.calls("c")
        ),
        (1, 2, 1)
    );
}

#[tokio::test]
async fn an_auth_failure_on_the_first_provider_call_is_a_refusal_that_writes_nothing() {
    let rig = rig();
    rig.stand_in.script(
        "a",
        vec![Script::Status(401, None), Script::Answer(noul("0.1", None))],
    );
    rig.stand_in
        .script("b", vec![Script::Answer(noul("0.2", None))]);
    let refusal = refused(&rig, params("first", JEV, &["a", "b"], None)).await;
    assert_eq!(refusal["code"], "auth_failed");
    assert_eq!(refusal["detail"]["credential"], "apikey:typesafe");
    assert_eq!(rig.store.ledger(STORE_ROLE, "first").unwrap(), None);
    assert_eq!(rig.stand_in.calls("b"), 0);
    // Nothing was recorded, so any body may use the id now.
    rig.stand_in
        .script("z", vec![Script::Answer(noul("0.3", None))]);
    admitted(&rig, params("first", JEV, &["z"], None)).await;
}

/// A vault that can't answer now isn't a sign-in problem: the item fails retryably, as a
/// routed call's would, and the batch goes on instead of refusing with `auth_failed`.
#[tokio::test]
async fn an_unreadable_credential_is_a_provider_error_not_an_auth_refusal() {
    let rig = rig();
    rig.stand_in
        .script("a", vec![Script::CredentialUnavailable]);
    rig.stand_in
        .script("b", vec![Script::Answer(noul("0.2", None))]);
    let first = admitted(&rig, params("vault-down", JEV, &["a", "b"], None)).await;
    assert_eq!(items(&first)[0]["error"]["code"], "provider_error");
    assert!(items(&first)[1]["error"].is_null(), "{first}");
}

/// A credential the vault refuses still refuses the batch on its first item.
#[tokio::test]
async fn a_refused_credential_on_the_first_item_is_an_auth_refusal() {
    let rig = rig();
    rig.stand_in.script("a", vec![Script::Credential]);
    let refusal = refused(&rig, params("refused-key", JEV, &["a"], None)).await;
    assert_eq!(refusal["code"], "auth_failed");
}

#[tokio::test]
async fn a_rate_limit_is_stored_for_its_item_and_stops_the_rest_unstored() {
    let rig = rig();
    rig.stand_in
        .script("a", vec![Script::Answer(noul("0.1", None))]);
    rig.stand_in.script(
        "b",
        vec![
            Script::Status(429, Some(60_000)),
            Script::Answer(noul("0.2", None)),
        ],
    );
    rig.stand_in
        .script("c", vec![Script::Answer(noul("0.3", None))]);
    let first = admitted(&rig, params("limit", JEV, &["a", "b", "c"], None)).await;
    let first = items(&first);
    assert_eq!(first[1]["error"]["code"], "rate_limited");
    assert_eq!(first[1]["error"]["retry_after_ms"], 60_000);
    assert_eq!(first[2]["error"]["code"], "rate_limited");
    assert_eq!(
        rig.stand_in.calls("b"),
        1,
        "a wait longer than the bound is not sat out"
    );
    assert_eq!(rig.store.outcomes(STORE_ROLE, "limit").unwrap().len(), 2);
    admitted(&rig, params("limit", JEV, &["a", "b", "c"], None)).await;
    assert_eq!((rig.stand_in.calls("b"), rig.stand_in.calls("c")), (2, 1));
}

#[tokio::test]
async fn only_a_refusal_the_provider_marks_retryable_is_retried_in_the_call() {
    let config = Config {
        max_retry_wait: std::time::Duration::from_millis(5),
        ..Config::default()
    };
    let rig = rig_with(Arc::new(SystemOneStore::open_in_memory().unwrap()), config);
    rig.stand_in.script(
        "marked",
        vec![
            Script::Status(529, Some(1)),
            Script::Answer(noul("0.1", None)),
        ],
    );
    rig.stand_in.script(
        "unmarked",
        vec![Script::Status(429, None), Script::Answer(noul("0.1", None))],
    );
    let reply = admitted(&rig, params("retry-a", JEV, &["marked"], None)).await;
    assert!(items(&reply)[0]["answers"].is_object());
    assert_eq!(rig.stand_in.calls("marked"), 2);
    let reply = admitted(&rig, params("retry-b", JEV, &["unmarked"], None)).await;
    assert_eq!(items(&reply)[0]["error"]["code"], "rate_limited");
    assert_eq!(rig.stand_in.calls("unmarked"), 1);
}

#[tokio::test]
async fn the_catalog_row_decides_the_kind_refusals() {
    let rig = rig();
    let chat = refused(&rig, params("k1", "openai/gpt-chat", &["a"], None)).await;
    assert_eq!(chat["code"], "model_not_classifier");
    assert_eq!(chat["detail"]["kind"], "chat");
    assert_eq!(chat["detail"]["model"], "openai/gpt-chat");
    let kindless = refused(&rig, params("k2", "openai/kindless", &["a"], None)).await;
    assert_eq!(kindless["code"], "model_not_classifier");
    assert!(kindless["detail"].get("kind").is_none(), "{kindless}");
    let unknown = refused(&rig, params("k3", "nobody/nothing", &["a"], None)).await;
    assert_eq!(unknown["code"], "model_unknown");
    let unrouted = refused(
        &rig,
        params(
            "k4",
            "cloudflare-workers-ai/@cf/cloudflare/clef",
            &["a"],
            None,
        ),
    )
    .await;
    assert_eq!(unrouted["code"], "model_unavailable");
    assert_eq!(rig.stand_in.calls("a"), 0);
    assert_eq!(rig.store.ledger(STORE_ROLE, "k1").unwrap(), None);
}

#[tokio::test]
async fn extraction_catalog_kind_is_refused_as_stated() {
    let mut rig = rig();
    Arc::get_mut(&mut rig.service).unwrap().catalog =
        Arc::new(Rows(HashMap::from([(JEV.into(), row(Some("extraction")))])));
    assert!(rig.service.describe().models.is_empty());
    let refusal = refused(&rig, params("extraction", JEV, &["not-sent"], None)).await;
    assert_eq!(refusal["code"], "model_not_classifier");
    assert_eq!(refusal["detail"]["model"], JEV);
    assert_eq!(refusal["detail"]["kind"], "extraction");
    assert_eq!(rig.stand_in.calls("not-sent"), 0);
    assert!(rig
        .store
        .lookup(STORE_ROLE, "extraction")
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn validation_refusals_name_the_field_and_write_nothing() {
    let rig = rig();
    let null_state = json!({
        "batch_id": "v", "model": JEV,
        "questions": {"q": {"type": "noul", "instructions": "?"}},
        "items": [{"state": "a"}, {"state": null}],
    });
    let refusal = refused(&rig, null_state.to_string()).await;
    assert_eq!(
        (refusal["code"].clone(), refusal["detail"]["field"].clone()),
        (json!("invalid_params"), json!("items[1].state"))
    );
    let big = params("v", JEV, &[&"x".repeat(1024 * 1024)], None);
    let refusal = refused(&rig, big).await;
    assert_eq!(refusal["detail"]["field"], "params");
    assert_eq!(rig.store.ledger(STORE_ROLE, "v").unwrap(), None);
}

#[tokio::test]
async fn a_panic_answers_its_call_and_releases_the_batch() {
    let rig = rig();
    rig.stand_in
        .script("a", vec![Script::Panic, Script::Answer(noul("0.9", None))]);
    let refusal = refused(&rig, params("panic", JEV, &["a"], None)).await;
    assert_eq!(refusal["code"], INTERNAL_ERROR);
    assert_eq!(refusal["detail"]["class"], "transient");
    assert_eq!(rig.gauge.load(Ordering::SeqCst), 0);
    let mut reply = None;
    for _ in 0..1000 {
        if let Ok(text) = Arc::clone(&rig.service)
            .spawn_legacy_call_for_test(params("panic", JEV, &["a"], None), test_scope())
            .await
        {
            reply = Some(text);
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(reply.is_some(), "the panicked call's hold was released");
}

#[tokio::test]
async fn usage_and_cost_stay_absent_where_unreported() {
    let rig = rig();
    rig.stand_in
        .script("a", vec![Script::Answer(noul("0.1", None))]);
    rig.stand_in.script(
        "b",
        vec![Script::Answer(noul("0.2", Some(r#"{"input_tokens":7}"#)))],
    );
    let reply: Value =
        serde_json::from_str(&admitted(&rig, params("usage", JEV, &["a", "b"], None)).await)
            .unwrap();
    assert!(reply["items"][0].get("usage").is_none());
    assert_eq!(reply["items"][1]["usage"], json!({"input_tokens": 7}));
    assert_eq!(reply["usage"], json!({"input_tokens": 7}));
    assert!(reply.get("cost_usd").is_none(), "item 0 reported no tokens");

    rig.stand_in.script(
        "c",
        vec![Script::Answer(noul(
            "0.3",
            Some(r#"{"input_tokens":1000000}"#),
        ))],
    );
    let reply: Value =
        serde_json::from_str(&admitted(&rig, params("cost", JEV, &["c"], None)).await).unwrap();
    assert_eq!(reply["cost_usd"], json!(0.042));
}

#[tokio::test]
async fn describe_lists_exactly_the_routed_classifier_rows() {
    let rig = rig();
    let describe = serde_json::to_value(rig.service.describe()).unwrap();
    assert_eq!(describe["role"], "classifier/v1");
    let models = describe["models"].as_array().unwrap();
    assert_eq!(models.len(), 1, "{describe}");
    assert_eq!(models[0]["model"], JEV);
    assert_eq!(models[0]["images"], Value::Null);
    assert!(models[0].get("context_tokens").is_none());
    assert_eq!(models[0]["egress_host"], "stand-in.invalid");
    assert_eq!(models[0]["price"]["input_per_mtok_usd"], json!(0.042));
    cortexkit_role_classifier::describe::check_describe(&rig.service.describe()).unwrap();

    let empty = SystemOne::new(
        Arc::new(SystemOneStore::open_in_memory().unwrap()),
        "p",
        Arc::new(Rows(HashMap::new())),
        vec![ModelPin::jev(rig.stand_in.clone())],
        Config::default(),
        Arc::new(AtomicUsize::new(0)),
    );
    assert!(
        empty.describe().models.is_empty(),
        "a model the catalog drops is not listed"
    );
}

#[tokio::test]
async fn retention_deletes_a_batch_seven_days_after_its_first_admission() {
    let now = Arc::new(std::sync::atomic::AtomicI64::new(1_000_000));
    let clock = Arc::clone(&now);
    let store = Arc::new(SystemOneStore::open_in_memory().unwrap());
    let stand_in = Arc::new(StandIn::default());
    let service = Arc::new(
        SystemOne::new(
            Arc::clone(&store),
            "p",
            catalog(),
            vec![ModelPin::jev(stand_in.clone())],
            Config::default(),
            Arc::new(AtomicUsize::new(0)),
        )
        .with_clock(Arc::new(move || clock.load(Ordering::SeqCst))),
    );
    stand_in.script("a", vec![Script::Answer(noul("0.1", None))]);
    Arc::clone(&service)
        .spawn_legacy_call_for_test(params("old", JEV, &["a"], None), test_scope())
        .await
        .unwrap();
    now.fetch_add(broca_store::system_one::RETENTION_MS - 1, Ordering::SeqCst);
    assert_eq!(service.sweep().await.unwrap(), 0);
    now.fetch_add(1, Ordering::SeqCst);
    assert_eq!(service.sweep().await.unwrap(), 1);
    Arc::clone(&service)
        .spawn_legacy_call_for_test(params("old", JEV, &["a"], None), test_scope())
        .await
        .unwrap();
    assert_eq!(
        stand_in.calls("a"),
        2,
        "after retention a re-send is a new batch"
    );
}

/// Serving batches writes only its database and owner-lifetime lock, leaving the run index
/// and the session-store tree byte for byte as they were.
#[tokio::test]
async fn the_store_never_touches_the_run_index_or_any_session_log() {
    let root = broca_test_support::scratch_root()
        .join(format!("system-one-state-root-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(root.join("session-store/logs/ab")).unwrap();
    std::fs::write(root.join("run-index.db"), b"run index bytes").unwrap();
    std::fs::write(root.join("session-store/logs/ab/change"), b"log bytes").unwrap();
    use sha2::{Digest, Sha256};
    let owner_file = root.join(format!(
        "system-one.db.owner-{:x}.lock",
        Sha256::digest(b"this-process")
    ));
    // The live store holds an OS lock on its owner file, and Windows refuses to read a locked
    // range, so the snapshot never reads that file; its emptiness is checked by length below.
    let snapshot = |root: &std::path::Path| {
        let mut files = Vec::new();
        let mut stack = vec![root.to_path_buf()];
        while let Some(dir) = stack.pop() {
            for entry in std::fs::read_dir(&dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    stack.push(path);
                } else if path != owner_file {
                    let meta = std::fs::metadata(&path).unwrap();
                    files.push((
                        path.clone(),
                        std::fs::read(&path).unwrap(),
                        meta.modified().unwrap(),
                    ));
                }
            }
        }
        files.sort();
        files
    };
    let before = snapshot(&root);
    let rig = rig_with(
        Arc::new(SystemOneStore::open(root.join("system-one.db")).unwrap()),
        Config::default(),
    );
    rig.stand_in
        .script("a", vec![Script::Answer(noul("0.1", None))]);
    rig.stand_in.script("b", vec![Script::Status(503, None)]);
    admitted(&rig, params("files", JEV, &["a", "b"], None)).await;
    admitted(&rig, params("files", JEV, &["a", "b"], None)).await;
    rig.service.sweep().await.unwrap();
    assert_eq!(std::fs::metadata(&owner_file).unwrap().len(), 0);
    let after: Vec<_> = snapshot(&root)
        .into_iter()
        .filter(|(path, _, _)| path != &root.join("system-one.db"))
        .collect();
    assert_eq!(
        after, before,
        "only system-one.db and its exact owner-lifetime lock are new; nothing else changed"
    );
}

fn test_scope() -> broca_store::system_one::BatchScope {
    broca_store::system_one::BatchScope::Run {
        agent_id: "agent".into(),
        run_id: "run".into(),
    }
}

/// A service on a shared `store` under store `role`, calling `stand_in`, exporting facts to
/// `export`: two of these on one store play the `classifier/v1` route and the
/// `llm.classify/v1` tool in one process.
fn role_service(
    store: &Arc<SystemOneStore>,
    role: &str,
    config: Config,
    stand_in: &Arc<StandIn>,
    export: &Arc<broca_store::SqliteStore>,
) -> Arc<SystemOne> {
    Arc::new(
        SystemOne::new(
            Arc::clone(store),
            "this-process",
            catalog(),
            vec![ModelPin::jev(stand_in.clone())],
            config,
            Arc::new(AtomicUsize::new(0)),
        )
        .with_store_role(role)
        .with_export(Arc::clone(export)),
    )
}

/// Wait, at most ten seconds, until `n` provider calls are held inside the stand-in.
async fn wait_held(stand_in: &StandIn, n: usize) {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            // Registered before the count is read, so an entry between the two still wakes us.
            let entered = stand_in.entered.notified();
            tokio::pin!(entered);
            entered.as_mut().enable();
            if stand_in.held.load(Ordering::SeqCst) >= n {
                return;
            }
            entered.await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{n} provider calls were never held at once"));
}

/// The batch id a keyed `llm.classify/v1` call derives: the lowercase hex SHA-256 of the JCS
/// encoding of the caller, the scope's owner and identity, and the caller's raw `call_key`.
fn derived_batch_id(
    principal: &str,
    owner: &str,
    scope_ref: &str,
    scope_epoch: u64,
    call_key: &str,
) -> String {
    use sha2::Digest;
    let encoded = serde_jcs::to_vec(&json!({
        "principal": principal,
        "owner": owner,
        "scope_ref": scope_ref,
        "scope_epoch": scope_epoch,
        "call_key": call_key,
    }))
    .unwrap();
    sha2::Sha256::digest(encoded)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// A tool call and a `classifier/v1` batch that share a batch id run at the same time on one
/// store: each is held, answered, stored and billed under its own role, and a re-send of
/// either replays its own bytes.
#[tokio::test]
async fn a_tool_call_and_a_classifier_batch_with_one_batch_id_both_execute() {
    use broca_core::system_one_fact::UsageExportSegment;
    use broca_store::system_one::{BatchScope, Outcome};
    let store = Arc::new(SystemOneStore::open_in_memory().unwrap());
    let export = Arc::new(broca_store::SqliteStore::open_in_memory().unwrap());
    let stand_in = Arc::new(StandIn::default());
    let classifier = role_service(&store, STORE_ROLE, Config::default(), &stand_in, &export);
    let tool = role_service(
        &store,
        LLM_CLASSIFY_STORE_ROLE,
        Config::default(),
        &stand_in,
        &export,
    );
    let d = derived_batch_id("reserved:core", "owner", "scope-ref", 1, "call-1");
    let gate = Arc::new(Semaphore::new(0));
    stand_in.script(
        "tool-item",
        vec![Script::Held(
            Arc::clone(&gate),
            noul("0.1", Some(r#"{"input_tokens":10}"#)),
        )],
    );
    stand_in.script(
        "classifier-item",
        vec![Script::Held(
            Arc::clone(&gate),
            noul("0.2", Some(r#"{"input_tokens":20}"#)),
        )],
    );
    // A different scope too, so sharing one batch row would surface batch_scope_mismatch.
    let tool_scope = BatchScope::Run {
        agent_id: "agent".into(),
        run_id: "tool-run".into(),
    };
    let tool_body = params(&d, JEV, &["tool-item"], Some(1.0));
    let classifier_body = params(&d, JEV, &["classifier-item"], None);
    let tool_call =
        tokio::spawn(Arc::clone(&tool).spawn_call(tool_body.clone(), tool_scope.clone()));
    let classifier_call = tokio::spawn(
        Arc::clone(&classifier).spawn_legacy_call_for_test(classifier_body.clone(), test_scope()),
    );
    // Both provider calls are in flight together: neither call was refused or queued behind
    // the other.
    wait_held(&stand_in, 2).await;
    gate.add_permits(2);
    let reply =
        |result: Result<Result<Box<RawValue>, Vec<u8>>, tokio::task::JoinError>| match result
            .unwrap()
        {
            Ok(reply) => reply.get().to_owned(),
            Err(body) => panic!("refused: {}", String::from_utf8_lossy(&body)),
        };
    let tool_reply = reply(tool_call.await);
    let classifier_reply = reply(classifier_call.await);
    assert_eq!(
        answers_text(&tool_reply, 0),
        r#"{"q":{"type":"noul","noul":0.1}}"#
    );
    assert_eq!(
        answers_text(&classifier_reply, 0),
        r#"{"q":{"type":"noul","noul":0.2}}"#
    );

    let tool_row = tool
        .stored_batch(&d)
        .await
        .unwrap()
        .expect("the tool's row");
    let classifier_row = classifier
        .stored_batch(&d)
        .await
        .unwrap()
        .expect("the classifier's row");
    assert_eq!(tool_row.scope, Some(tool_scope.clone()));
    assert_eq!(classifier_row.scope, Some(test_scope()));
    assert_eq!(
        tool_row.outcomes[0].outcome,
        Outcome::Answered(r#"{"q":{"type":"noul","noul":0.1}}"#.into())
    );
    assert_eq!(
        classifier_row.outcomes[0].outcome,
        Outcome::Answered(r#"{"q":{"type":"noul","noul":0.2}}"#.into())
    );
    assert!(!tool_row.running && !classifier_row.running);

    let facts = export.read_export_page(None, 100).unwrap().facts;
    // (fact id, batch id, run id) of each exported fact.
    let facts: Vec<(String, String, Option<String>)> = facts
        .iter()
        .map(|fact| match &fact.segment {
            UsageExportSegment::SystemOne(fact) => (
                fact.fact_id.clone(),
                fact.batch_id.clone(),
                fact.run_id.clone(),
            ),
            _ => panic!("not a System One fact"),
        })
        .collect();
    assert_eq!(facts.len(), 2, "one spend fact for each role's call");
    assert_ne!(facts[0].0, facts[1].0, "the two facts have different ids");
    assert!(facts.iter().all(|(_, batch_id, _)| *batch_id == d));
    let mut runs: Vec<_> = facts.iter().map(|(_, _, run_id)| run_id.clone()).collect();
    runs.sort();
    assert_eq!(runs, [Some("run".to_owned()), Some("tool-run".to_owned())]);

    // Each re-send is served from its own role's record, with no provider call.
    let tool_again = Arc::clone(&tool)
        .spawn_call(tool_body, tool_scope)
        .await
        .unwrap();
    assert_eq!(tool_again.get(), tool_reply);
    assert_eq!(
        admitted_by(&classifier, classifier_body).await,
        classifier_reply
    );
    assert_eq!(
        (
            stand_in.calls("tool-item"),
            stand_in.calls("classifier-item")
        ),
        (1, 1)
    );
    assert_eq!(export.read_export_page(None, 100).unwrap().facts.len(), 2);
}

async fn admitted_by(service: &Arc<SystemOne>, params: String) -> String {
    match Arc::clone(service)
        .spawn_legacy_call_for_test(params, test_scope())
        .await
    {
        Ok(reply) => reply.get().to_owned(),
        Err(body) => panic!("refused: {}", String::from_utf8_lossy(&body)),
    }
}

/// The tool's instance has its own process-call and per-model semaphores. With every limit at
/// one and the tool's only call stuck at the provider, the tool's next call waits, and a
/// `classifier/v1` call for the same model still completes.
#[tokio::test]
async fn a_stuck_tool_call_leaves_classifier_calls_their_own_slots() {
    let config = Config {
        process_calls: 1,
        model_calls: 1,
        ..Config::default()
    };
    let store = Arc::new(SystemOneStore::open_in_memory().unwrap());
    let export = Arc::new(broca_store::SqliteStore::open_in_memory().unwrap());
    let stand_in = Arc::new(StandIn::default());
    let classifier = role_service(&store, STORE_ROLE, config.clone(), &stand_in, &export);
    let tool = role_service(&store, LLM_CLASSIFY_STORE_ROLE, config, &stand_in, &export);
    let stuck_gate = Arc::new(Semaphore::new(0));
    stand_in.script(
        "stuck",
        vec![Script::Held(Arc::clone(&stuck_gate), noul("0.1", None))],
    );
    stand_in.script("queued", vec![Script::Answer(noul("0.2", None))]);
    stand_in.script("classified", vec![Script::Answer(noul("0.3", None))]);
    let stuck = tokio::spawn(
        Arc::clone(&tool).spawn_call(params("stuck", JEV, &["stuck"], None), test_scope()),
    );
    wait_held(&stand_in, 1).await;
    let queued = tokio::spawn(
        Arc::clone(&tool).spawn_call(params("queued", JEV, &["queued"], None), test_scope()),
    );
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert!(
        !queued.is_finished() && stand_in.calls("queued") == 0,
        "the tool's own slots are full, so its next call waits"
    );

    let classified = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        Arc::clone(&classifier).spawn_legacy_call_for_test(
            params("classified", JEV, &["classified"], None),
            test_scope(),
        ),
    )
    .await
    .expect("a classifier call waited on the tool's semaphores")
    .unwrap_or_else(|body| panic!("refused: {}", String::from_utf8_lossy(&body)));
    assert!(items(classified.get())[0]["answers"].is_object());
    assert_eq!(stand_in.calls("classified"), 1);
    assert!(!queued.is_finished(), "the tool stays stuck meanwhile");

    stuck_gate.add_permits(1);
    for call in [stuck, queued] {
        tokio::time::timeout(std::time::Duration::from_secs(10), call)
            .await
            .expect("the tool's calls finish once released")
            .unwrap()
            .unwrap();
    }
}

/// A call admitted earlier and executed now (one held for consent, say) keeps the retention
/// window of its admission: the batch goes seven days after that, not after its execution.
#[tokio::test]
async fn an_earlier_admission_anchors_the_batch_retention() {
    const DAY_MS: i64 = 24 * 60 * 60 * 1000;
    let now = Arc::new(std::sync::atomic::AtomicI64::new(100 * DAY_MS));
    let clock = Arc::clone(&now);
    let stand_in = Arc::new(StandIn::default());
    let service = Arc::new(
        SystemOne::new(
            Arc::new(SystemOneStore::open_in_memory().unwrap()),
            "p",
            catalog(),
            vec![ModelPin::jev(stand_in.clone())],
            Config::default(),
            Arc::new(AtomicUsize::new(0)),
        )
        .with_store_role(LLM_CLASSIFY_STORE_ROLE)
        .with_clock(Arc::new(move || clock.load(Ordering::SeqCst))),
    );
    stand_in.script("a", vec![Script::Answer(noul("0.1", None))]);
    let admitted_at = 99 * DAY_MS;
    let body = params("held-then-run", JEV, &["a"], None);
    Arc::clone(&service)
        .spawn_call_admitted_at(body.clone(), test_scope(), Some(admitted_at))
        .await
        .unwrap();
    let row = service
        .stored_batch("held-then-run")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.admitted_at_ms, admitted_at);
    now.store(
        admitted_at + broca_store::system_one::RETENTION_MS - 1,
        Ordering::SeqCst,
    );
    assert_eq!(service.sweep().await.unwrap(), 0);
    now.fetch_add(1, Ordering::SeqCst);
    assert_eq!(
        service.sweep().await.unwrap(),
        1,
        "seven days after admission, a day earlier than after execution"
    );
    Arc::clone(&service)
        .spawn_call(body, test_scope())
        .await
        .unwrap();
    assert_eq!(stand_in.calls("a"), 2, "past retention the key is new work");
}

#[tokio::test]
async fn health_counts_new_outcomes_and_provider_codes_without_item_content() {
    let rig = rig();
    rig.stand_in
        .script("private-state", vec![Script::Status(400, None)]);
    admitted(&rig, params("private-batch", JEV, &["private-state"], None)).await;
    let before = rig.service.health();
    assert_eq!(before["batches_answered"], 1);
    assert_eq!(before["items_failed"], 1);
    assert_eq!(before["last_provider_error"]["typesafe"], "400");
    assert!(!before.to_string().contains("private"));
    admitted(&rig, params("private-batch", JEV, &["private-state"], None)).await;
    let after = rig.service.health();
    assert_eq!(after["batches_answered"], 2);
    assert_eq!(after["items_failed"], 1);
    assert_eq!(after["batches_in_flight"], 0);
}
