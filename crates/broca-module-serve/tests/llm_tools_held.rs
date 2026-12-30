use std::sync::{
    atomic::{AtomicI64, AtomicUsize, Ordering},
    Arc,
};

use broca_module_serve::{
    llm_tools::{
        held::{not_started, HeldCalls},
        LlmTools, NoPrivateContent,
    },
    system_one::{
        BatchCatalog, ClassifierProvider, Config, ModelPin, ProviderReply, SystemOne,
        LLM_CLASSIFY_STORE_ROLE,
    },
};
use broca_protocol::{BindPrincipal, BindScope, SendScope, SessionScope};
use broca_store::{grants::*, system_one::BatchScope};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

const SEVEN_DAYS_MS: i64 = 604_800_000;
const JEV: &str = "typesafe/jev-1.13.0";

fn scope() -> ScopeIdentity {
    ScopeIdentity {
        owner: "reserved:owner".into(),
        scope_ref: "run".into(),
        scope_epoch: 1,
    }
}

fn principal(name: &str) -> BindPrincipal {
    BindPrincipal::Reserved {
        module_id: name.into(),
    }
}

fn stamp() -> SendScope {
    SendScope::Stamped(BindScope {
        scope: SessionScope {
            owner: principal("owner"),
            agent_id_frozen: false,
            scope_ref: "run".into(),
            scope_epoch: 1,
            flow_id: None,
            sender: None,
            agent_id: Some("agent".into()),
            run_id: Some("run".into()),
        },
        owner_authorized: true,
        kind: broca_protocol::ScopeKind::Head,
        parent: None,
        parent_state: None,
    })
}

fn hash(value: Value) -> String {
    format!("{:x}", Sha256::digest(serde_jcs::to_vec(&value).unwrap()))
}

fn arguments() -> Value {
    json!({"model":JEV,"questions":{"q":{"type":"noul","instructions":"Is this likely?"}},"item":{"state":"hello"},"max_cost_usd":1})
}

fn request(who: &str, key: &str, at: i64) -> HoldRequest {
    let args = arguments();
    let batch_id = hash(
        json!({"principal":format!("reserved:{who}"),"owner":"reserved:owner","scope_ref":"run","scope_epoch":1,"call_key":key}),
    );
    let params = json!({"batch_id":batch_id,"model":args["model"],"questions":args["questions"],"items":[args["item"].clone()],"max_cost_usd":args["max_cost_usd"]}).to_string();
    HoldRequest { project_id: None, batch_id, scope: scope(), batch_scope: BatchScope::Run { agent_id: "agent".into(), run_id: "run".into() },
        principal: format!("reserved:{who}"), call_key: key.into(), agent_id: "agent".into(), provider: "typesafe".into(), model: JEV.into(),
        request: params, args_digest: hash(args), frozen_row: json!({"input_rate_nanos":42_000_000,"output_rate_nanos":0,"charge_basis":"metered_api"}).to_string(), trust_id: None,
        dedup_key: "one-card".into(), admitted_at_ms: at }
}

fn insert(store: &GrantsStore, who: &str, key: &str, at: i64) -> HeldCall {
    match store.hold(request(who, key, at)).unwrap() {
        HoldAdmission::Inserted(row) => row,
        other => panic!("unexpected admission: {other:?}"),
    }
}

fn card() -> Card {
    Card {
        project_id: None,
        dedup_key: "one-card".into(),
        scope: scope(),
        agent_id: "agent".into(),
        provider: "typesafe".into(),
        content: "approved card text".into(),
        card_id: Some("card-1".into()),
        state: CardState::Pending,
    }
}

/// Answer the test card `allow_run` for the live run, which mints the run grant `card-1`.
fn grant(store: &GrantsStore) {
    store
        .apply_answer(
            &scope(),
            CardAnswer {
                dedup_key: "one-card".into(),
                card_id: "card-1".into(),
                decision: Decision::AllowRun,
                run_live: true,
                answered_at_ms: None,
            },
            1000,
        )
        .unwrap();
}

/// Authorize a held call under the run grant `card-1`, minting it first if needed.
fn authorize(store: &GrantsStore, batch_id: &str, now: i64) -> bool {
    if store.grant_from_card("card-1").unwrap().is_none() {
        grant(store);
    }
    store.authorize(batch_id, "card-1", 0, now).unwrap()
}

#[test]
fn schema_and_private_file_survive_reopen() {
    let root = broca_test_support::scratch_root();
    let path = root.join("grants.db");
    let store = GrantsStore::open(&path).unwrap();
    let row = insert(&store, "p1", "raw:not-hex", 1000);
    drop(store);
    let conn = rusqlite::Connection::open(&path).unwrap();
    for table in [
        "grants",
        "denies",
        "generations",
        "cards",
        "held_calls",
        "cursors",
        "late_results",
    ] {
        assert_eq!(
            conn.query_row(
                "SELECT count(*) FROM sqlite_master WHERE type='table' AND name=?1",
                [table],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
            1,
            "missing table {table}"
        );
    }
    let project_columns: i64 = conn
        .query_row(
            "SELECT count(*) FROM pragma_table_info('grants') WHERE name='project' AND [notnull]=0",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(project_columns, 1);
    drop(conn);
    let reopened = GrantsStore::open(&path).unwrap();
    assert_eq!(reopened.lookup(&row.batch_id, 1000).unwrap(), Some(row));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(path).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
}

#[test]
fn always_answer_after_reopen_uses_the_frozen_project_and_cannot_be_recreated_after_revoke() {
    let path = broca_test_support::scratch_root().join("always-grants.db");
    let store = GrantsStore::open(&path).unwrap();
    let mut request = request("p1", "always", 1000);
    request.project_id = Some("project-a".into());
    let row = match store.hold(request).unwrap() {
        HoldAdmission::Inserted(row) => row,
        other => panic!("unexpected admission: {other:?}"),
    };
    let mut card = card();
    card.project_id = Some("project-a".into());
    store.put_card(&card).unwrap();
    drop(store);
    let store = GrantsStore::open(&path).unwrap();
    assert_eq!(
        store
            .lookup(&row.batch_id, 1000)
            .unwrap()
            .unwrap()
            .project_id
            .as_deref(),
        Some("project-a")
    );
    assert_eq!(
        store
            .card("one-card")
            .unwrap()
            .unwrap()
            .project_id
            .as_deref(),
        Some("project-a")
    );
    let answer = || CardAnswer {
        dedup_key: "one-card".into(),
        card_id: "card-1".into(),
        decision: Decision::AllowAlways,
        run_live: false,
        answered_at_ms: None,
    };
    store
        .apply_answer(&scope(), answer(), 1000 + HOLD_MS + 1)
        .unwrap();
    let grant = store.grants().unwrap().pop().unwrap();
    assert_eq!(grant.kind, GrantKind::Always);
    assert_eq!(grant.project.as_deref(), Some("project-a"));
    assert!(store.revoke(&grant.id).unwrap());
    drop(store);
    let store = GrantsStore::open(&path).unwrap();
    store
        .apply_answer(&scope(), answer(), 1000 + HOLD_MS + 2)
        .unwrap();
    assert!(store.grants().unwrap().is_empty());
    assert_eq!(store.generation("agent", "typesafe").unwrap(), 1);
}

#[test]
fn legacy_cards_and_held_calls_without_project_remain_readable_and_never_mint_always() {
    let store = GrantsStore::open_in_memory().unwrap();
    let row = insert(&store, "p1", "no-project", 1000);
    let card = card();
    for body in [
        serde_json::to_value(&row).unwrap(),
        serde_json::to_value(&card).unwrap(),
    ] {
        assert!(body.get("project_id").is_none());
    }
    let legacy_row: HeldCall = serde_json::from_value(serde_json::to_value(&row).unwrap()).unwrap();
    let legacy_card: Card = serde_json::from_value(serde_json::to_value(&card).unwrap()).unwrap();
    assert!(legacy_row.project_id.is_none());
    assert!(legacy_card.project_id.is_none());
    store.put_card(&legacy_card).unwrap();
    store
        .apply_answer(
            &scope(),
            CardAnswer {
                dedup_key: "one-card".into(),
                card_id: "card-1".into(),
                decision: Decision::AllowAlways,
                run_live: true,
                answered_at_ms: None,
            },
            1001,
        )
        .unwrap();
    assert!(store.grants().unwrap().is_empty());
    assert_eq!(
        store.card("one-card").unwrap().unwrap().state,
        CardState::Pending
    );
}

#[test]
fn joining_replacement_and_restart_never_extend_individual_deadlines() {
    let root = broca_test_support::scratch_root();
    let path = root.join("deadlines.db");
    let store = GrantsStore::open(&path).unwrap();
    let first = insert(&store, "p1", "first", 1000);
    store.put_card(&card()).unwrap();
    let second = insert(&store, "p1", "second", 301_000);
    let mut replacement = card();
    replacement.card_id = Some("replacement".into());
    replacement.content = "another model".into();
    store.put_card(&replacement).unwrap();
    assert!(matches!(
        store.hold(request("p1", "first", 400_000)).unwrap(),
        HoldAdmission::Replay(_)
    ));
    drop(store);
    let held = HeldCalls::new(
        Arc::new(GrantsStore::open(&path).unwrap()),
        "restart".into(),
    );
    held.expire_due(601_000).unwrap();
    let expired = held
        .store
        .lookup(&first.batch_id, 601_000)
        .unwrap()
        .unwrap();
    let waiting = held
        .store
        .lookup(&second.batch_id, 601_000)
        .unwrap()
        .unwrap();
    assert_eq!(
        expired.deadline_at_ms, 601_000,
        "first deadline is fixed at admission plus ten minutes"
    );
    assert_eq!(expired.final_result.unwrap().body, not_started("pending"));
    assert_eq!(
        waiting.deadline_at_ms, 901_000,
        "joining call gets its own ten minutes"
    );
    assert_eq!(waiting.card_id.as_deref(), Some("replacement"));
    assert_eq!(waiting.state, HeldState::Held);
    held.expire_due(901_000).unwrap();
    assert_eq!(
        held.store
            .lookup(&second.batch_id, 901_000)
            .unwrap()
            .unwrap()
            .state,
        HeldState::Final
    );
}

#[test]
fn authorization_cas_survives_restart_and_late_deadline() {
    let root = broca_test_support::scratch_root();
    let path = root.join("authorized.db");
    let store = GrantsStore::open(&path).unwrap();
    let row = insert(&store, "p1", "race", 1000);
    store.put_card(&card()).unwrap();
    assert!(authorize(&store, &row.batch_id, 600_999));
    assert!(!authorize(&store, &row.batch_id, 600_999));
    drop(store);
    let held = HeldCalls::new(
        Arc::new(GrantsStore::open(&path).unwrap()),
        "restart".into(),
    );
    held.expire_due(900_000).unwrap();
    assert!(
        !held
            .store
            .finish_unstarted(&row.batch_id, &not_started("denied"), 900_000)
            .unwrap(),
        "authorized must never become not_started"
    );
    assert!(!held
        .store
        .expire_held(&row.batch_id, &not_started("pending"), 900_000)
        .unwrap());
    assert_eq!(
        held.store
            .lookup(&row.batch_id, 900_000)
            .unwrap()
            .unwrap()
            .state,
        HeldState::Authorized
    );
    assert!(held
        .store
        .complete_authorized(&row.batch_id, "{\"answer\":true}", 900_000)
        .unwrap());
    assert!(!held
        .store
        .complete_authorized(&row.batch_id, "{}", 900_001)
        .unwrap());
    assert_eq!(
        held.store
            .lookup(&row.batch_id, 900_001)
            .unwrap()
            .unwrap()
            .final_result
            .unwrap()
            .kind,
        FinalKind::Result
    );
}

#[test]
fn deadline_cas_prevents_late_authorization_and_double_settlement() {
    let store = GrantsStore::open_in_memory().unwrap();
    let row = insert(&store, "p1", "timeout", 1000);
    store.put_card(&card()).unwrap();
    assert!(!store.expire_held(&row.batch_id, "{}", 600_999).unwrap());
    assert!(!authorize(&store, &row.batch_id, 601_000));
    assert!(store
        .expire_held(&row.batch_id, &not_started("pending"), 601_000)
        .unwrap());
    assert!(!authorize(&store, &row.batch_id, 601_001));
    assert!(!store
        .finish_unstarted(&row.batch_id, &not_started("denied"), 601_001)
        .unwrap());
    assert_eq!(
        store
            .late_results("reserved:p1", 0, 10, 601_001)
            .unwrap()
            .len(),
        1
    );
}

#[test]
fn retention_clears_request_keeps_digest_and_ack_does_not_shorten_replay() {
    let store = Arc::new(GrantsStore::open_in_memory().unwrap());
    let row = insert(&store, "p1", "retained", 1000);
    store.put_card(&card()).unwrap();
    assert!(store
        .finish_unstarted(&row.batch_id, &not_started("denied"), 2000)
        .unwrap());
    let final_row = store.lookup(&row.batch_id, 2000).unwrap().unwrap();
    assert_eq!(
        final_row.request, None,
        "final rows must clear request content"
    );
    assert_eq!(final_row.args_digest, row.args_digest);
    let seq = store.late_head("reserved:p1").unwrap();
    assert_eq!(store.acknowledge("reserved:p1", seq).unwrap(), 1);
    assert!(store
        .late_results("reserved:p1", 0, 10, 3000)
        .unwrap()
        .is_empty());
    assert_eq!(
        store
            .lookup(&row.batch_id, 1000 + SEVEN_DAYS_MS - 1)
            .unwrap(),
        Some(final_row)
    );
    assert_eq!(store.sweep(1000 + SEVEN_DAYS_MS - 1).unwrap(), 0);
    assert_eq!(store.sweep(1000 + SEVEN_DAYS_MS).unwrap(), 1);
    assert!(store
        .lookup(&row.batch_id, 1000 + SEVEN_DAYS_MS)
        .unwrap()
        .is_none());
    assert!(matches!(
        store
            .hold(request("p1", "retained", 1000 + SEVEN_DAYS_MS))
            .unwrap(),
        HoldAdmission::Inserted(_)
    ));
}

#[test]
fn unacknowledged_delivery_expires_at_admission_not_settlement() {
    let store = GrantsStore::open_in_memory().unwrap();
    let row = insert(&store, "p1", "unacked", 1000);
    store.put_card(&card()).unwrap();
    authorize(&store, &row.batch_id, 2000);
    store
        .complete_authorized(&row.batch_id, "{}", 86_401_000)
        .unwrap();
    assert_eq!(
        store
            .late_results("reserved:p1", 0, 10, 1000 + SEVEN_DAYS_MS - 1)
            .unwrap()
            .len(),
        1
    );
    assert!(store
        .late_results("reserved:p1", 0, 10, 1000 + SEVEN_DAYS_MS)
        .unwrap()
        .is_empty());
    assert_eq!(store.sweep(1000 + SEVEN_DAYS_MS).unwrap(), 1);
}

#[test]
fn hold_replay_checks_identity_and_digest_without_changing_first_admission() {
    let store = GrantsStore::open_in_memory().unwrap();
    let row = insert(&store, "p1", "identity", 1000);
    let mut changed = request("p1", "identity", 3000);
    changed.scope.scope_epoch = 2;
    assert_eq!(store.hold(changed).unwrap(), HoldAdmission::ScopeMismatch);
    let mut changed = request("p1", "identity", 3000);
    changed.args_digest = "different".into();
    assert_eq!(store.hold(changed).unwrap(), HoldAdmission::ArgsMismatch);
    assert_eq!(
        store.hold(request("p1", "identity", 3000)).unwrap(),
        HoldAdmission::Replay(row)
    );
}

#[test]
fn answer_page_is_atomic_first_decision_wins_and_revoke_survives_replay() {
    let root = broca_test_support::scratch_root();
    let path = root.join("answers.db");
    let store = GrantsStore::open(&path).unwrap();
    store.put_card(&card()).unwrap();
    let allow = || CardAnswer {
        dedup_key: "one-card".into(),
        card_id: "card-1".into(),
        decision: Decision::Allow24h,
        run_live: true,
        answered_at_ms: None,
    };
    let bad = CardAnswer {
        dedup_key: "unknown".into(),
        card_id: "missing".into(),
        decision: Decision::Deny,
        run_live: true,
        answered_at_ms: None,
    };
    assert!(store
        .apply_answer_page(&scope(), "page-1", &[allow(), bad], 1000)
        .is_err());
    assert!(store.grants().unwrap().is_empty());
    assert_eq!(store.answer_cursor(&scope()).unwrap(), None);
    assert_eq!(
        store.card("one-card").unwrap().unwrap().state,
        CardState::Pending
    );
    store
        .apply_answer_page(&scope(), "page-1", &[allow()], 1000)
        .unwrap();
    let grant = store.grants().unwrap().remove(0);
    assert_eq!(grant.expires_at_ms, Some(86_401_000));
    assert_eq!(grant.project, None);
    assert!(store.revoke(&grant.id).unwrap());
    assert_eq!(store.generation("agent", "typesafe").unwrap(), 1);
    drop(store);
    let store = GrantsStore::open(path).unwrap();
    store
        .apply_answer_page(
            &scope(),
            "page-2",
            &[
                allow(),
                CardAnswer {
                    dedup_key: "one-card".into(),
                    card_id: "duplicate".into(),
                    decision: Decision::Deny,
                    run_live: true,
                    answered_at_ms: None,
                },
            ],
            2000,
        )
        .unwrap();
    assert!(
        store.grants().unwrap().is_empty(),
        "replayed card must not recreate revoked grant"
    );
    assert!(!store.denied("agent", &scope(), "typesafe").unwrap());
    assert_eq!(store.generation("agent", "typesafe").unwrap(), 1);
    assert_eq!(
        store.answer_cursor(&scope()).unwrap().as_deref(),
        Some("page-2")
    );
}

#[test]
fn run_answers_are_epoch_scoped_and_late_run_allow_cannot_mint() {
    let store = GrantsStore::open_in_memory().unwrap();
    store.put_card(&card()).unwrap();
    store
        .apply_answer_page(
            &scope(),
            "page",
            &[CardAnswer {
                dedup_key: "one-card".into(),
                card_id: "card-1".into(),
                decision: Decision::AllowRun,
                run_live: false,
                answered_at_ms: None,
            }],
            1000,
        )
        .unwrap();
    assert!(store.grants().unwrap().is_empty());
    let mut deny = card();
    deny.dedup_key = "deny-card".into();
    deny.card_id = Some("card-2".into());
    store.put_card(&deny).unwrap();
    store
        .apply_answer_page(
            &scope(),
            "page-2",
            &[CardAnswer {
                dedup_key: "deny-card".into(),
                card_id: "card-2".into(),
                decision: Decision::Deny,
                run_live: true,
                answered_at_ms: None,
            }],
            1000,
        )
        .unwrap();
    assert!(store.denied("agent", &scope(), "typesafe").unwrap());
    let mut next = scope();
    next.scope_epoch = 2;
    assert!(!store.denied("agent", &next, "typesafe").unwrap());
    assert_eq!(store.answer_cursor(&next).unwrap(), None);
}

struct AbsentCatalog;
impl BatchCatalog for AbsentCatalog {
    fn row(&self, _: &str) -> Option<broca_catalog::ModelBatchRow> {
        None
    }
}

struct JevCatalog;
impl BatchCatalog for JevCatalog {
    fn row(&self, model: &str) -> Option<broca_catalog::ModelBatchRow> {
        (model == JEV).then(|| broca_catalog::ModelBatchRow {
            kind: Some("decision".into()),
            model_name: Some("Jev 1.13".into()),
            provider_name: Some("TypeSafe".into()),
            context_tokens: None,
            attachment: false,
            input_rate_nanos: Some(42_000_000),
            output_rate_nanos: Some(0),
        })
    }
}

#[derive(Default)]
struct Provider(AtomicUsize);
#[async_trait::async_trait]
impl ClassifierProvider for Provider {
    fn egress_host(&self) -> String {
        "localhost".into()
    }
    fn credential_id(&self) -> Option<String> {
        None
    }
    async fn call(&self, _: String) -> ProviderReply {
        self.0.fetch_add(1, Ordering::SeqCst);
        ProviderReply::Answered(br#"{"model":"jev-1.13.0","answers":{"q":{"type":"noul","noul":0.5}},"usage":{"input_tokens":100}}"#.to_vec())
    }
}

fn tools(
    catalog: impl BatchCatalog + 'static,
    held: Arc<HeldCalls>,
    provider: Arc<dyn ClassifierProvider>,
    batches: Arc<broca_store::SystemOneStore>,
    clock: Arc<AtomicI64>,
) -> Arc<LlmTools> {
    let system = SystemOne::new(
        batches,
        "held-tests",
        Arc::new(catalog),
        vec![ModelPin::jev(provider)],
        Config::default(),
        Arc::default(),
    )
    .with_store_role(LLM_CLASSIFY_STORE_ROLE)
    .with_clock(Arc::new(move || clock.load(Ordering::SeqCst)));
    Arc::new(
        LlmTools::new(
            Arc::new(system),
            Default::default(),
            Arc::new(NoPrivateContent),
        )
        .with_held(held),
    )
}

async fn answer(tools: &Arc<LlmTools>, name: &str, arguments: Value, who: &str) -> Value {
    serde_json::from_str(
        tools
            .answer(
                json!({"name":name,"arguments":arguments})
                    .to_string()
                    .as_bytes(),
                Some(&principal(who)),
                &stamp(),
            )
            .await
            .unwrap()
            .get(),
    )
    .unwrap()
}

#[tokio::test]
async fn two_principals_restart_authorize_and_deliver_under_raw_keys() {
    let root = broca_test_support::scratch_root();
    let path = root.join("two-principals.db");
    let store = GrantsStore::open(&path).unwrap();
    let first = insert(&store, "p1", "raw:key with spaces", 1000);
    let second = insert(&store, "p2", "raw:key with spaces", 1000);
    assert_ne!(first.batch_id, second.batch_id);
    store.put_card(&card()).unwrap();
    drop(store);
    let held = Arc::new(HeldCalls::new(
        Arc::new(GrantsStore::open(path).unwrap()),
        "restart".into(),
    ));
    for row in [&first, &second] {
        assert!(authorize(&held.store, &row.batch_id, 2000));
        held.store
            .complete_authorized(
                &row.batch_id,
                &json!({"content":[{"type":"text","text":row.principal}]}).to_string(),
                3000,
            )
            .unwrap();
    }
    let tools = tools(
        AbsentCatalog,
        held.clone(),
        Arc::new(Provider::default()),
        Arc::new(broca_store::SystemOneStore::open_in_memory().unwrap()),
        Arc::new(AtomicI64::new(4000)),
    );
    let p2 = answer(&tools, "late_results", json!({"since":null}), "p2").await;
    let p1 = answer(&tools, "late_results", json!({"since":null}), "p1").await;
    assert!(
        held.acknowledge(&json!({"through":p1["cursor"]}), Some(&principal("p2")))
            .is_err(),
        "a cursor is bound to the principal that received it"
    );
    for (page, who) in [(&p1, "reserved:p1"), (&p2, "reserved:p2")] {
        serde_json::from_value::<cortexkit_role_tool_provider::late_results::LateResultsReply>(
            page.clone(),
        )
        .unwrap();
        assert_eq!(
            page["entries"].as_array().unwrap().len(),
            1,
            "late feed must isolate principals"
        );
        assert_eq!(page["entries"][0]["call_key"], "raw:key with spaces");
        assert_eq!(page["entries"][0]["custodian"], who);
        assert_eq!(page["entries"][0]["result"]["content"][0]["text"], who);
        assert_eq!(page["entries"][0]["owner"], "reserved:owner");
    }
    answer(
        &tools,
        "late_results.ack",
        json!({"through":p2["cursor"]}),
        "p2",
    )
    .await;
    assert_eq!(
        answer(&tools, "late_results", json!({"since":null}), "p2").await["entries"],
        json!([])
    );
    assert_eq!(
        answer(&tools, "late_results", json!({"since":null}), "p1").await["entries"],
        p1["entries"]
    );
    assert!(
        held.store.lookup(&second.batch_id, 4000).unwrap().is_some(),
        "ack must preserve replay"
    );
}

#[tokio::test]
async fn held_and_final_replay_precede_catalog_and_keep_original_bytes() {
    let store = Arc::new(GrantsStore::open_in_memory().unwrap());
    let row = insert(&store, "p1", "held-replay", 1000);
    store.put_card(&card()).unwrap();
    let held = Arc::new(HeldCalls::new(store.clone(), "start".into()));
    let provider = Arc::new(Provider::default());
    let tools = tools(
        AbsentCatalog,
        held,
        provider.clone(),
        Arc::new(broca_store::SystemOneStore::open_in_memory().unwrap()),
        Arc::new(AtomicI64::new(2000)),
    );
    let body =
        json!({"name":"llm_classify","arguments":arguments(),"call_key":"held-replay"}).to_string();
    let first = tools
        .answer(body.as_bytes(), Some(&principal("p1")), &stamp())
        .await
        .unwrap();
    let held_reply: Value = serde_json::from_str(first.get()).unwrap();
    assert_eq!(held_reply["held"]["reason"], "consent");
    assert_eq!(held_reply["held"]["detail"]["call_key"], "held-replay");
    assert_eq!(
        store.card("one-card").unwrap().unwrap().card_id.as_deref(),
        Some("card-1")
    );
    store
        .finish_unstarted(&row.batch_id, &not_started("denied"), 2000)
        .unwrap();
    let denied = tools
        .answer(body.as_bytes(), Some(&principal("p1")), &stamp())
        .await
        .unwrap_err();
    let refusal: cortexkit_role_classifier::errors::Refusal =
        serde_json::from_slice(&denied).unwrap();
    assert_eq!(refusal.code, "not_started");
    assert_eq!(
        refusal.detail.class,
        cortexkit_role_classifier::errors::ErrorClass::Permanent
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&denied).unwrap()["detail"]["consent"],
        "denied"
    );
    assert_eq!(denied, not_started("denied").as_bytes());
    let mut other_scope = stamp();
    if let SendScope::Stamped(bind) = &mut other_scope {
        bind.scope.run_id = Some("another-run".into());
    }
    let error: Value = serde_json::from_slice(
        &tools
            .answer(body.as_bytes(), Some(&principal("p1")), &other_scope)
            .await
            .unwrap_err(),
    )
    .unwrap();
    assert_eq!(error["code"], "batch_scope_mismatch");
    let mut changed = arguments();
    changed["max_cost_usd"] = json!(2);
    let body =
        json!({"name":"llm_classify","arguments":changed,"call_key":"held-replay"}).to_string();
    let error: Value = serde_json::from_slice(
        &tools
            .answer(body.as_bytes(), Some(&principal("p1")), &stamp())
            .await
            .unwrap_err(),
    )
    .unwrap();
    assert_eq!(error["code"], "batch_id_reuse");
    assert_eq!(provider.0.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn authorized_recovery_executes_frozen_request_after_deadline_and_preserves_retention_anchor()
{
    let root = broca_test_support::scratch_root();
    let path = root.join("recovery.db");
    let store = GrantsStore::open(&path).unwrap();
    let row = insert(&store, "p1", "authorized-replay", 1000);
    store.put_card(&card()).unwrap();
    assert!(authorize(&store, &row.batch_id, 2000));
    drop(store);
    let held = Arc::new(HeldCalls::new(
        Arc::new(GrantsStore::open(&path).unwrap()),
        "restart".into(),
    ));
    held.expire_due(86_401_000).unwrap();
    let provider = Arc::new(Provider::default());
    let batches = Arc::new(broca_store::SystemOneStore::open_in_memory().unwrap());
    let clock = Arc::new(AtomicI64::new(86_401_000));
    let tools = tools(
        JevCatalog,
        held.clone(),
        provider.clone(),
        batches.clone(),
        clock.clone(),
    );
    tools.recover_authorized().unwrap();
    let body =
        json!({"name":"llm_classify","arguments":arguments(),"call_key":"authorized-replay"})
            .to_string();
    let reply = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        tools.answer(body.as_bytes(), Some(&principal("p1")), &stamp()),
    )
    .await
    .unwrap()
    .unwrap();
    let result: Value = serde_json::from_str(reply.get()).unwrap();
    assert_eq!(result["answers"]["q"]["noul"], 0.5);
    assert_eq!(
        provider.0.load(Ordering::SeqCst),
        1,
        "startup recovery and replay must join one execution"
    );
    let final_row = held
        .store
        .lookup(&row.batch_id, 86_401_000)
        .unwrap()
        .unwrap();
    assert_eq!(final_row.state, HeldState::Final);
    assert_eq!(final_row.final_result.unwrap().kind, FinalKind::Result);
    assert_eq!(
        batches
            .lookup(LLM_CLASSIFY_STORE_ROLE, &row.batch_id)
            .unwrap()
            .unwrap()
            .admitted_at_ms,
        1000
    );
    clock.store(1000 + SEVEN_DAYS_MS - 1, Ordering::SeqCst);
    assert_eq!(
        tools
            .answer(body.as_bytes(), Some(&principal("p1")), &stamp())
            .await
            .unwrap()
            .get(),
        reply.get()
    );
    assert!(held
        .store
        .lookup(&row.batch_id, 1000 + SEVEN_DAYS_MS)
        .unwrap()
        .is_none());
    batches.sweep(1000 + SEVEN_DAYS_MS).unwrap();
    assert!(batches
        .lookup(LLM_CLASSIFY_STORE_ROLE, &row.batch_id)
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn late_cursor_validation_pagination_and_restart_event_identity() {
    let store = Arc::new(GrantsStore::open_in_memory().unwrap());
    for key in ["a", "b", "c"] {
        let row = insert(&store, "p1", key, 1000);
        store
            .finish_unstarted(&row.batch_id, &not_started("denied"), 2000)
            .unwrap();
    }
    let old = HeldCalls::new(store.clone(), "old".into());
    let page: Value = serde_json::from_str(
        old.read(
            &json!({"since":null,"limit":1}),
            Some(&principal("p1")),
            3000,
        )
        .unwrap()
        .get(),
    )
    .unwrap();
    assert_eq!(page["entries"].as_array().unwrap().len(), 1);
    assert_eq!(page["more"], true);
    let new = HeldCalls::new(store, "new".into());
    let error: Value = serde_json::from_slice(
        &new.read(
            &json!({"since":page["cursor"]}),
            Some(&principal("p1")),
            3000,
        )
        .unwrap_err(),
    )
    .unwrap();
    assert_eq!(error["code"], "cursor_incarnation_changed");
    let again: Value = serde_json::from_str(
        new.read(
            &json!({"since":null,"limit":1}),
            Some(&principal("p1")),
            3000,
        )
        .unwrap()
        .get(),
    )
    .unwrap();
    serde_json::from_value::<cortexkit_role_tool_provider::late_results::LateResultsReply>(
        again.clone(),
    )
    .unwrap();
    assert_eq!(
        again["entries"], page["entries"],
        "event id and raw key must survive restart"
    );
    let second: Value = serde_json::from_str(
        new.read(
            &json!({"since":again["cursor"],"limit":1}),
            Some(&principal("p1")),
            3000,
        )
        .unwrap()
        .get(),
    )
    .unwrap();
    assert_eq!(second["entries"][0]["call_key"], "b");
    let mut future = again["cursor"].clone();
    future["seq"] = json!(999);
    for arguments in [
        json!({"since":future}),
        json!({"since":{"provider_incarnation":"old","seq":0}}),
    ] {
        assert!(new.read(&arguments, Some(&principal("p1")), 3000).is_err());
    }
    assert!(new.read(&json!({"since":null}), None, 3000).is_err());
    assert!(new
        .acknowledge(&json!({"through":again["cursor"]}), None)
        .is_err());
    assert!(new
        .acknowledge(
            &json!({"through":{"provider_incarnation":"new","seq":999}}),
            Some(&principal("p1"))
        )
        .is_err());
}

struct SlowProvider {
    entered: tokio::sync::Semaphore,
    release: tokio::sync::Semaphore,
}

#[async_trait::async_trait]
impl ClassifierProvider for SlowProvider {
    fn egress_host(&self) -> String {
        "localhost".into()
    }
    fn credential_id(&self) -> Option<String> {
        None
    }
    async fn call(&self, body: String) -> ProviderReply {
        self.entered.add_permits(1);
        self.release.acquire().await.unwrap().forget();
        Provider::default().call(body).await
    }
}

#[tokio::test]
async fn approval_before_deadline_allows_slow_execution_past_deadline() {
    let store = Arc::new(GrantsStore::open_in_memory().unwrap());
    let row = insert(&store, "p1", "slow", 1000);
    store.put_card(&card()).unwrap();
    assert!(authorize(&store, &row.batch_id, 600_999));
    let held = Arc::new(HeldCalls::new(store, "start".into()));
    let clock = Arc::new(AtomicI64::new(600_999));
    let provider = Arc::new(SlowProvider {
        entered: tokio::sync::Semaphore::new(0),
        release: tokio::sync::Semaphore::new(0),
    });
    let tools = tools(
        JevCatalog,
        held.clone(),
        provider.clone(),
        Arc::new(broca_store::SystemOneStore::open_in_memory().unwrap()),
        clock.clone(),
    );
    let task = tokio::spawn(async move {
        let body =
            json!({"name":"llm_classify","arguments":arguments(),"call_key":"slow"}).to_string();
        tools
            .answer(body.as_bytes(), Some(&principal("p1")), &stamp())
            .await
    });
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        provider.entered.acquire(),
    )
    .await
    .unwrap()
    .unwrap()
    .forget();
    clock.store(900_000, Ordering::SeqCst);
    held.expire_due(900_000).unwrap();
    assert_eq!(
        held.store
            .lookup(&row.batch_id, 900_000)
            .unwrap()
            .unwrap()
            .state,
        HeldState::Authorized
    );
    provider.release.add_permits(1);
    tokio::time::timeout(std::time::Duration::from_secs(5), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        held.store
            .lookup(&row.batch_id, 900_000)
            .unwrap()
            .unwrap()
            .final_result
            .unwrap()
            .kind,
        FinalKind::Result
    );
}

#[test]
fn independent_connections_race_authorization_and_deadline_with_one_winner() {
    let root = broca_test_support::scratch_root();
    let path = root.join("race.db");
    let store = GrantsStore::open(&path).unwrap();
    let row = insert(&store, "p1", "race", 1000);
    store.put_card(&card()).unwrap();
    let other = GrantsStore::open(&path).unwrap();
    grant(&store);
    let barrier = Arc::new(std::sync::Barrier::new(2));
    let ready = barrier.clone();
    let batch = row.batch_id.clone();
    let authorize = std::thread::spawn(move || {
        ready.wait();
        authorize(&other, &batch, 600_999)
    });
    barrier.wait();
    let expired = store
        .expire_held(&row.batch_id, &not_started("pending"), 601_000)
        .unwrap();
    let authorized = authorize.join().unwrap();
    assert_ne!(expired, authorized, "exactly one compare-and-set may win");
    assert_eq!(
        store.lookup(&row.batch_id, 601_000).unwrap().unwrap().state,
        if authorized {
            HeldState::Authorized
        } else {
            HeldState::Final
        }
    );
}

#[tokio::test]
async fn authorized_permanent_failure_is_final_replayed_and_delivered_as_result() {
    let store = Arc::new(GrantsStore::open_in_memory().unwrap());
    let row = insert(&store, "p1", "failed", 1000);
    store.put_card(&card()).unwrap();
    authorize(&store, &row.batch_id, 2000);
    let held = Arc::new(HeldCalls::new(store, "start".into()));
    let tools = tools(
        JevCatalog,
        held.clone(),
        Arc::new(UnmeasuredProvider),
        Arc::new(broca_store::SystemOneStore::open_in_memory().unwrap()),
        Arc::new(AtomicI64::new(4000)),
    );
    let body =
        json!({"name":"llm_classify","arguments":arguments(),"call_key":"failed"}).to_string();
    let failure = tools
        .answer(body.as_bytes(), Some(&principal("p1")), &stamp())
        .await
        .unwrap_err();
    assert_eq!(
        serde_json::from_slice::<Value>(&failure).unwrap()["code"],
        "cost_unmeasured"
    );
    assert_eq!(
        held.store
            .lookup(&row.batch_id, 4000)
            .unwrap()
            .unwrap()
            .state,
        HeldState::Final
    );
    assert_eq!(
        tools
            .answer(body.as_bytes(), Some(&principal("p1")), &stamp())
            .await
            .unwrap_err(),
        failure
    );
    let page = answer(&tools, "late_results", json!({"since":null}), "p1").await;
    assert_eq!(page["entries"][0]["kind"], "result");
    assert_eq!(page["entries"][0]["result"]["isError"], true);
    serde_json::from_value::<cortexkit_role_tool_provider::late_results::LateResultsReply>(page)
        .unwrap();
}

struct UnmeasuredProvider;
#[async_trait::async_trait]
impl ClassifierProvider for UnmeasuredProvider {
    fn egress_host(&self) -> String {
        "localhost".into()
    }
    fn credential_id(&self) -> Option<String> {
        None
    }
    async fn call(&self, _: String) -> ProviderReply {
        ProviderReply::Answered(
            br#"{"model":"jev-1.13.0","answers":{"q":{"type":"noul","noul":0.5}}}"#.to_vec(),
        )
    }
}

#[test]
fn expired_key_reuse_gets_a_new_late_event_identity() {
    let store = Arc::new(GrantsStore::open_in_memory().unwrap());
    let first = insert(&store, "p1", "reuse-after-seven-days", 1000);
    store
        .finish_unstarted(&first.batch_id, &not_started("denied"), 2000)
        .unwrap();
    let held = HeldCalls::new(store.clone(), "same-process".into());
    let before: Value = serde_json::from_str(
        held.read(&json!({"since":null}), Some(&principal("p1")), 3000)
            .unwrap()
            .get(),
    )
    .unwrap();
    store.sweep(1000 + SEVEN_DAYS_MS).unwrap();
    let next = insert(&store, "p1", "reuse-after-seven-days", 1000 + SEVEN_DAYS_MS);
    assert_eq!(first.batch_id, next.batch_id);
    store
        .finish_unstarted(
            &next.batch_id,
            &not_started("pending"),
            2000 + SEVEN_DAYS_MS,
        )
        .unwrap();
    let after: Value = serde_json::from_str(
        held.read(
            &json!({"since":null}),
            Some(&principal("p1")),
            3000 + SEVEN_DAYS_MS,
        )
        .unwrap()
        .get(),
    )
    .unwrap();
    assert_eq!(
        before["entries"][0]["call_key"],
        after["entries"][0]["call_key"]
    );
    assert_ne!(
        before["entries"][0]["event_id"], after["entries"][0]["event_id"],
        "new admission must not deduplicate as the previous seven-day-old result"
    );
}

#[derive(Default)]
struct CapturedProvider(std::sync::Mutex<String>);

#[async_trait::async_trait]
impl ClassifierProvider for CapturedProvider {
    fn egress_host(&self) -> String {
        "localhost".into()
    }
    fn credential_id(&self) -> Option<String> {
        None
    }
    async fn call(&self, body: String) -> ProviderReply {
        *self.0.lock().unwrap() = body;
        Provider::default().call(String::new()).await
    }
}

#[tokio::test]
async fn authorized_replay_uses_first_admitted_request_bytes() {
    let store = Arc::new(GrantsStore::open_in_memory().unwrap());
    let mut args = arguments();
    args["item"]["state"] = json!({"a":1,"b":2});
    let mut first = request("p1", "frozen-bytes", 1000);
    first.args_digest = hash(args.clone());
    first.request = first.request.replace("\"hello\"", "{\"b\":2,\"a\":1}");
    let row = match store.hold(first).unwrap() {
        HoldAdmission::Inserted(row) => row,
        other => panic!("unexpected admission: {other:?}"),
    };
    store.put_card(&card()).unwrap();
    authorize(&store, &row.batch_id, 2000);
    let provider = Arc::new(CapturedProvider::default());
    let tools = tools(
        JevCatalog,
        Arc::new(HeldCalls::new(store, "start".into())),
        provider.clone(),
        Arc::new(broca_store::SystemOneStore::open_in_memory().unwrap()),
        Arc::new(AtomicI64::new(3000)),
    );
    let body =
        json!({"name":"llm_classify","arguments":args,"call_key":"frozen-bytes"}).to_string();
    tools
        .answer(body.as_bytes(), Some(&principal("p1")), &stamp())
        .await
        .unwrap();
    let payload = provider.0.lock().unwrap();
    assert!(payload.find("\"b\"").unwrap() < payload.find("\"a\"").unwrap(), "authorized replay must use the first admitted request, not the retry's canonically equal JSON");
}

/// A provider that refuses its first call with a rate limit naming a two-minute wait, then
/// answers.
#[derive(Default)]
struct RateLimitedOnce(AtomicUsize);

#[async_trait::async_trait]
impl ClassifierProvider for RateLimitedOnce {
    fn egress_host(&self) -> String {
        "localhost".into()
    }
    fn credential_id(&self) -> Option<String> {
        None
    }
    async fn call(&self, body: String) -> ProviderReply {
        if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
            return ProviderReply::Status {
                status: 429,
                retry_after_ms: Some(120_000),
            };
        }
        Provider::default().call(body).await
    }
}

/// A provider whose first call ends without an answer, as an execution would that stopped
/// between the batch claim and the provider's reply, so nothing is recorded. Later calls
/// answer.
#[derive(Default)]
struct EndsFirstCall(AtomicUsize);

#[async_trait::async_trait]
impl ClassifierProvider for EndsFirstCall {
    fn egress_host(&self) -> String {
        "localhost".into()
    }
    fn credential_id(&self) -> Option<String> {
        None
    }
    async fn call(&self, body: String) -> ProviderReply {
        if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
            panic!("the execution ends before the provider answers");
        }
        Provider::default().call(body).await
    }
}

/// Wait up to half a second for `calls` to reach `count`; `false` when it never did.
async fn reaches(calls: &AtomicUsize, count: usize) -> bool {
    tokio::time::timeout(
        std::time::Duration::from_millis(500),
        broca_test_support::wait_until("provider call count", || async {
            if calls.load(Ordering::SeqCst) >= count {
                Ok(())
            } else {
                Err("not yet".to_owned())
            }
        }),
    )
    .await
    .is_ok()
}

/// An authorized call whose provider refused it transiently has that refusal recorded, and a
/// recorded outcome is final for its call key: the refusal is the held call's result, delivered
/// as a late result, and nothing sends the call again.
#[tokio::test]
async fn a_recorded_transient_refusal_is_the_authorized_calls_late_result() {
    let store = Arc::new(GrantsStore::open_in_memory().unwrap());
    let row = insert(&store, "p1", "rate-limited", 1000);
    store.put_card(&card()).unwrap();
    assert!(authorize(&store, &row.batch_id, 2000));
    let held = Arc::new(HeldCalls::new(store, "start".into()));
    let provider = Arc::new(RateLimitedOnce::default());
    let clock = Arc::new(AtomicI64::new(2000));
    let tools = tools(
        JevCatalog,
        held.clone(),
        provider.clone(),
        Arc::new(broca_store::SystemOneStore::open_in_memory().unwrap()),
        clock.clone(),
    );
    let body = json!({"name":"llm_classify","arguments":arguments(),"call_key":"rate-limited"})
        .to_string();
    let failure = tools
        .answer(body.as_bytes(), Some(&principal("p1")), &stamp())
        .await
        .unwrap_err();
    let refusal: Value = serde_json::from_slice(&failure).unwrap();
    assert_eq!(refusal["code"], "rate_limited", "{refusal}");
    let settled = held.store.lookup(&row.batch_id, 2000).unwrap().unwrap();
    assert_eq!(settled.state, HeldState::Final);
    let page = answer(&tools, "late_results", json!({"since":null}), "p1").await;
    assert_eq!(page["entries"][0]["kind"], "result", "{page}");
    assert_eq!(page["entries"][0]["result"]["isError"], true, "{page}");
    assert_eq!(
        page["entries"][0]["result"]["errorCode"], "rate_limited",
        "{page}"
    );
    tools.recover_authorized().unwrap();
    clock.store(2000 + 120_000, Ordering::SeqCst);
    held.expire_due(2000 + 120_000).unwrap();
    assert_eq!(
        tools
            .answer(body.as_bytes(), Some(&principal("p1")), &stamp())
            .await
            .unwrap_err(),
        failure,
        "a repeat answers the recorded refusal"
    );
    assert!(
        !reaches(&provider.0, 2).await,
        "nothing sends the call again"
    );
}

/// An authorized call whose attempt ended without recording anything is retried by the
/// held-call timer, not by every recovery pass: never before its backoff has passed, and then
/// without any caller or card activity, ending in a late result.
#[tokio::test]
async fn an_authorized_call_that_recorded_nothing_is_retried_by_the_timer_after_its_backoff() {
    let store = Arc::new(GrantsStore::open_in_memory().unwrap());
    let row = insert(&store, "p1", "retried", 1000);
    store.put_card(&card()).unwrap();
    assert!(authorize(&store, &row.batch_id, 2000));
    let held = Arc::new(HeldCalls::new(store, "start".into()));
    let provider = Arc::new(EndsFirstCall::default());
    let clock = Arc::new(AtomicI64::new(2000));
    let tools = tools(
        JevCatalog,
        held.clone(),
        provider.clone(),
        Arc::new(broca_store::SystemOneStore::open_in_memory().unwrap()),
        clock.clone(),
    );
    let body =
        json!({"name":"llm_classify","arguments":arguments(),"call_key":"retried"}).to_string();
    let failure: Value = serde_json::from_slice(
        &tools
            .answer(body.as_bytes(), Some(&principal("p1")), &stamp())
            .await
            .unwrap_err(),
    )
    .unwrap();
    assert_eq!(failure["detail"]["cost_unknown"], true, "{failure}");
    assert_eq!(provider.0.load(Ordering::SeqCst), 1);
    assert_eq!(
        held.store
            .lookup(&row.batch_id, 2000)
            .unwrap()
            .unwrap()
            .state,
        HeldState::Authorized
    );
    tools.recover_authorized().unwrap();
    assert!(
        !reaches(&provider.0, 2).await,
        "recovery must not resend before the retry is due"
    );
    let due = 2000 + broca_module_serve::llm_tools::held::RETRY_FIRST_MS;
    clock.store(due - 1, Ordering::SeqCst);
    held.expire_due(due - 1).unwrap();
    assert!(
        !reaches(&provider.0, 2).await,
        "the timer must wait out the backoff"
    );
    clock.store(due, Ordering::SeqCst);
    held.expire_due(due).unwrap();
    assert!(
        reaches(&provider.0, 2).await,
        "the timer must retry once the backoff has passed"
    );
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        broca_test_support::wait_until("retried call settles", || async {
            match held.store.lookup(&row.batch_id, due).unwrap() {
                Some(row) if row.state == HeldState::Final => Ok(()),
                _ => Err("still authorized".to_owned()),
            }
        }),
    )
    .await
    .unwrap();
    let page = answer(&tools, "late_results", json!({"since":null}), "p1").await;
    assert_eq!(page["entries"][0]["kind"], "result", "{page}");
    assert_eq!(
        page["entries"][0]["result"]["structuredContent"]["answers"]["q"]["noul"], 0.5,
        "{page}"
    );
    assert_eq!(provider.0.load(Ordering::SeqCst), 2);
}

/// The timer deletes what is past its retention once a minute, not on every pass, and still ends a
/// call on the pass at its deadline.
#[test]
fn the_timer_deletes_once_a_minute_and_ends_calls_on_time() {
    let store = Arc::new(GrantsStore::open_in_memory().unwrap());
    let ended = Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen = ended.clone();
    let listener: Arc<broca_store::grants::HeldCallTerminal> =
        Arc::new(move |batch_id: &str, _| seen.lock().unwrap().push(batch_id.to_owned()));
    store.on_held_call_terminal(&listener);
    let taken = || std::mem::take(&mut *ended.lock().unwrap());
    let held = HeldCalls::new(store.clone(), "start".into());
    let mut swept = None;

    let old = insert(&store, "p1", "old", 1000);
    let too_old = 1000 + broca_store::grants::RETENTION_MS;
    held.pass(too_old - 30_000, &mut swept).unwrap();
    assert_eq!(
        taken(),
        std::slice::from_ref(&old.batch_id),
        "its own deadline is long past"
    );

    let new = insert(&store, "p1", "new", too_old - 625_000);
    held.pass(new.deadline_at_ms - 1, &mut swept).unwrap();
    assert!(taken().is_empty());
    held.pass(new.deadline_at_ms, &mut swept).unwrap();
    assert_eq!(taken(), [new.batch_id]);

    held.pass(too_old, &mut swept).unwrap();
    assert!(taken().is_empty(), "the minute isn't over");
    held.pass(too_old + 30_000, &mut swept).unwrap();
    assert_eq!(taken(), [old.batch_id]);
}

/// The clock was a year ahead when the timer last deleted, and is then set right: the next pass
/// deletes again, rather than only when the clock reaches that year.
#[test]
fn a_clock_set_back_does_not_put_the_next_deletion_off() {
    const YEAR_MS: i64 = 365 * 24 * 60 * 60 * 1000;
    let store = Arc::new(GrantsStore::open_in_memory().unwrap());
    let ended = Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen = ended.clone();
    let listener: Arc<broca_store::grants::HeldCallTerminal> =
        Arc::new(move |batch_id: &str, _| seen.lock().unwrap().push(batch_id.to_owned()));
    store.on_held_call_terminal(&listener);
    let held = HeldCalls::new(store.clone(), "start".into());
    let now = 1000 + broca_store::grants::RETENTION_MS;
    let mut swept = None;
    held.pass(now + YEAR_MS, &mut swept).unwrap();

    let old = insert(&store, "p1", "old", 1000);
    held.pass(now, &mut swept).unwrap();
    // It is past its retention, so what is reported of it is its deletion.
    assert_eq!(*ended.lock().unwrap(), [old.batch_id]);
}

/// A call whose card filing never resolved still has its ten-minute deadline: the timer ends
/// it `not_started` / `pending` and delivers that as a late result.
#[test]
fn a_filing_call_ends_pending_at_its_deadline() {
    let store = Arc::new(GrantsStore::open_in_memory().unwrap());
    let row = insert(&store, "p1", "filing", 1000);
    assert_eq!(row.state, HeldState::Filing);
    let held = HeldCalls::new(store.clone(), "start".into());
    held.expire_due(600_999).unwrap();
    assert_eq!(
        store.lookup(&row.batch_id, 600_999).unwrap().unwrap().state,
        HeldState::Filing
    );
    held.expire_due(601_000).unwrap();
    let expired = store.lookup(&row.batch_id, 601_000).unwrap().unwrap();
    assert_eq!(expired.state, HeldState::Final);
    assert_eq!(expired.final_result.unwrap().body, not_started("pending"));
    assert_eq!(
        store
            .late_results("reserved:p1", 0, 10, 601_000)
            .unwrap()
            .len(),
        1
    );
}

/// The deadline timer selects due rows by their state and deadline columns, so it never reads
/// the request of a call that is not due.
#[test]
fn the_deadline_timer_reads_only_due_rows() {
    let path = broca_test_support::scratch_root().join("due-rows.db");
    let store = Arc::new(GrantsStore::open(&path).unwrap());
    let due = insert(&store, "p1", "due", 1000);
    let waiting = insert(&store, "p1", "waiting", 300_000);
    store.put_card(&card()).unwrap();
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute(
        "UPDATE held_calls SET body='not a held call' WHERE batch_id=?1",
        [&waiting.batch_id],
    )
    .unwrap();
    drop(conn);
    HeldCalls::new(store.clone(), "start".into())
        .expire_due(601_000)
        .unwrap();
    assert_eq!(
        store.lookup(&due.batch_id, 601_000).unwrap().unwrap().state,
        HeldState::Final
    );
}

/// Seven days after a 24-hour grant expired it is deleted, and an answered card no held call
/// refers to any more goes with it. A live grant and a card with calls stay.
#[test]
fn retention_ages_out_expired_grants_and_settled_cards() {
    let store = GrantsStore::open_in_memory().unwrap();
    store.put_card(&card()).unwrap();
    store
        .apply_answer(
            &scope(),
            CardAnswer {
                dedup_key: "one-card".into(),
                card_id: "card-1".into(),
                decision: Decision::Allow24h,
                run_live: false,
                answered_at_ms: None,
            },
            1000,
        )
        .unwrap();
    let mut kept = card();
    kept.dedup_key = "kept-card".into();
    kept.card_id = Some("card-2".into());
    kept.project_id = Some("project".into());
    store.put_card(&kept).unwrap();
    store
        .apply_answer(
            &scope(),
            CardAnswer {
                dedup_key: "kept-card".into(),
                card_id: "card-2".into(),
                decision: Decision::AllowAlways,
                run_live: false,
                answered_at_ms: None,
            },
            1000,
        )
        .unwrap();
    let mut waiting = request("p1", "kept", 86_401_000 + SEVEN_DAYS_MS - 1);
    waiting.dedup_key = "kept-card".into();
    store.hold(waiting).unwrap();
    let expired_at = 1000 + 86_400_000;
    store.sweep(expired_at + SEVEN_DAYS_MS - 1).unwrap();
    assert_eq!(store.grants().unwrap().len(), 2);
    assert!(store.card("one-card").unwrap().is_some());
    store.sweep(expired_at + SEVEN_DAYS_MS).unwrap();
    let grants = store.grants().unwrap();
    assert_eq!(grants.len(), 1, "{grants:?}");
    assert_eq!(grants[0].kind, GrantKind::Always);
    assert!(store.card("one-card").unwrap().is_none());
    assert!(store.card("kept-card").unwrap().is_some());
}

#[test]
fn held_calls_are_indexed_by_dedup_key() {
    let path = broca_test_support::scratch_root().join("indexes.db");
    drop(GrantsStore::open(&path).unwrap());
    let conn = rusqlite::Connection::open(&path).unwrap();
    let leading: Vec<String> = conn
        .prepare("SELECT ii.name FROM pragma_index_list('held_calls') il JOIN pragma_index_info(il.name) ii WHERE ii.seqno=0")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert!(
        leading.iter().any(|column| column == "dedup_key"),
        "{leading:?}"
    );
}

#[path = "llm_tools_held/withdraw.rs"]
mod withdraw;
