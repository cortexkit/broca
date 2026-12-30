//! What `tool.withdraw` answers for each state a call can be in, and whom it refuses.

use super::*;

struct Rig {
    store: Arc<GrantsStore>,
    tools: Arc<LlmTools>,
}

/// The model tools at two seconds, after a call `waiting` of `p1` was held on the filed card.
fn rig() -> Rig {
    let store = Arc::new(GrantsStore::open_in_memory().unwrap());
    insert(&store, "p1", "waiting", 1000);
    store.put_card(&card()).unwrap();
    let tools = tools(
        AbsentCatalog,
        Arc::new(HeldCalls::new(store.clone(), "withdraw".into())),
        Arc::new(Provider::default()),
        Arc::new(broca_store::SystemOneStore::open_in_memory().unwrap()),
        Arc::new(AtomicI64::new(2000)),
    );
    Rig { store, tools }
}

impl Rig {
    async fn ask(&self, request: Value, who: &str, scope: &SendScope) -> Result<Value, Value> {
        let answer = self
            .tools
            .answer(request.to_string().as_bytes(), Some(&principal(who)), scope)
            .await;
        answer
            .map(|body| serde_json::from_str(body.get()).unwrap())
            .map_err(|body| serde_json::from_slice(&body).unwrap())
    }

    async fn withdraw(&self, arguments: Value, who: &str) -> Result<Value, Value> {
        let request = json!({"name":"tool.withdraw","arguments":arguments});
        self.ask(request, who, &stamp()).await
    }

    fn waits(&self) -> bool {
        let row = self
            .store
            .lookup(&request("p1", "waiting", 1000).batch_id, 2000);
        row.unwrap().unwrap().state == HeldState::Held
    }
}

#[tokio::test]
async fn a_withdrawal_answers_how_far_the_call_got() {
    let rig = rig();
    let result = json!({"content":[{"type":"text","text":"done"}]});
    let running = insert(&rig.store, "p1", "running", 1000);
    let ended = insert(&rig.store, "p1", "ended", 1000);
    rig.store.put_card(&card()).unwrap();
    for row in [&running, &ended] {
        assert!(authorize(&rig.store, &row.batch_id, 2000));
    }
    assert!(rig
        .store
        .complete_authorized(&ended.batch_id, &result.to_string(), 2000)
        .unwrap());
    for (key, consent) in [
        ("late", "pending"),
        ("denied", "denied"),
        ("no-card", "consent_unavailable"),
    ] {
        let row = insert(&rig.store, "p1", key, 1000);
        rig.store
            .finish_unstarted(&row.batch_id, &not_started(consent), 2000)
            .unwrap();
    }
    for (key, answer) in [
        ("waiting", json!({"answer":"withdrawn"})),
        (
            "running",
            json!({"answer":"already_started","outcome":"unknown"}),
        ),
        (
            "ended",
            json!({"answer":"completed","result":result,"result_retained":true}),
        ),
        ("late", json!({"answer":"refused","reason":"expired"})),
        ("denied", json!({"answer":"refused","reason":"denied"})),
        (
            "no-card",
            json!({"answer":"refused","reason":"consent_unavailable"}),
        ),
        ("never-sent", json!({"answer":"unknown_call"})),
    ] {
        for _ in 0..2 {
            let answered = rig.withdraw(json!({"call_key":key}), "p1").await;
            assert_eq!(answered.unwrap(), answer, "{key}");
        }
    }
}

/// The caller, or the scope's owner that names it, may take the call back. Everyone else, and a
/// route under another scope or an earlier epoch, is refused, and the call goes on waiting.
#[tokio::test]
async fn only_the_calls_caller_or_its_scopes_owner_takes_it_back() {
    let rig = rig();
    let waiting = json!({"call_key":"waiting"});
    let answer = rig.withdraw(waiting.clone(), "p2").await.unwrap();
    assert_eq!(answer, json!({"answer":"unknown_call"}));
    let named = json!({"call_key":"waiting","carrier":"reserved:p1"});
    let other_scope = json!({"call_key":"waiting",
        "scope":{"owner":"reserved:owner","ref":"run","scope_epoch":2}});
    for (arguments, who, code) in [
        (named.clone(), "p2", "withdraw_carrier_mismatch"),
        (waiting.clone(), "owner", "withdraw_carrier_required"),
        (other_scope, "p1", "withdraw_scope_mismatch"),
        (json!({"call_key":""}), "p1", "invalid_request"),
    ] {
        let refused = rig.withdraw(arguments, who).await.unwrap_err();
        assert_eq!(refused["code"], code, "{refused}");
    }
    let request = json!({"name":"tool.withdraw","arguments":waiting});
    let mut earlier = stamp();
    let mut other_run = stamp();
    if let (SendScope::Stamped(earlier), SendScope::Stamped(other_run)) =
        (&mut earlier, &mut other_run)
    {
        earlier.scope.scope_epoch = 0;
        other_run.scope.scope_ref = "other-run".into();
    }
    for scope in [earlier, other_run, SendScope::Unstamped] {
        let refused = rig.ask(request.clone(), "p1", &scope).await.unwrap_err();
        assert_eq!(refused["code"], "withdraw_not_permitted", "{refused}");
    }
    let mut keyed = request.clone();
    keyed["call_key"] = json!("its-own");
    let refused = rig.ask(keyed, "p1", &stamp()).await.unwrap_err();
    assert_eq!(refused["code"], "invalid_request", "{refused}");
    assert!(rig.waits());

    let answer = rig.withdraw(named, "owner").await.unwrap();
    assert_eq!(answer, json!({"answer":"withdrawn"}));
    assert!(!rig.waits());
}

#[tokio::test]
async fn the_provider_names_the_withdrawal_among_its_operations() {
    let rig = rig();
    let described = answer(&rig.tools, "role.describe", json!({}), "p1").await;
    let operations = described["majors"][0]["ops"].as_array().unwrap();
    assert!(
        operations.contains(&json!("tool.withdraw")),
        "{operations:?}"
    );
}
