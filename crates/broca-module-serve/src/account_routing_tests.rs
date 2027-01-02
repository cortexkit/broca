//! Tests for account selection through routing. The observe bodies are compared, as parsed
//! JSON, with the bodies routing's own tests send for broca (prefrontal
//! `crates/prefrontal-routing-module/src/account_selection.rs`, the `broca_*` and
//! `observations_and_releases_*` tests at 92b42c1de), so a drift in either side's field names
//! shows here.

use super::*;

#[path = "paid_routing_replay.rs"]
mod paid_routing_replay;
use broca_protocol::{AttemptAccountLimit, AttemptAccountObservation, AttemptOutcome};
use broca_subc::vault::ScopedCredential;
use std::sync::atomic::AtomicUsize;

#[path = "account_routing_open_inventory_tests.rs"]
mod open_inventory;
#[path = "account_routing_transport_tests.rs"]
mod transport_tests;

#[path = "account_routing_model_retired_tests.rs"]
mod model_retired_tests;

#[path = "account_reuse_decline_tests.rs"]
mod reuse_decline_tests;

#[test]
fn routing_admission_golden_matches_the_live_parameter_builder() {
    use broca_session_store::record::Record;

    let bytes: Vec<u8> =
        include_str!("../../broca-session-store/src/codec/fixtures/routing-admission-pause.hex")
            .lines()
            .flat_map(|line| {
                let (pairs, remainder) = line.as_bytes().as_chunks::<2>();
                assert!(remainder.is_empty());
                pairs
            })
            .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
            .collect();
    let Record::Pause(pause) = Record::decode(77, &bytes).unwrap() else {
        unreachable!()
    };
    let saved = pause.validated_routing_admission(true).unwrap().unwrap();
    let route =
        serde_json::from_value(json!({"provider":"synthetic-gateway", "model":"synthetic-model"}))
            .unwrap();
    let candidates = Candidates {
        view_digest: "synthetic-view".into(),
        accounts: vec![
            Candidate {
                account_id: "account-z".into(),
                credential_id: "credit-a".into(),
            },
            Candidate {
                account_id: "account-a".into(),
                credential_id: "credit-z".into(),
            },
        ],
    };
    let params = account_for_params(&AccountForRequest {
        account_route: Some(&route),
        decision_id: Some("synthetic-decision"),
        service_tier: Some("ultrafast"),
        pool: Some("synthetic-pool"),
        credential_id: Some("credit-z"),
        provider: "actual-provider",
        model: "actual-model",
        conversation_key: "private-conversation-sentinel",
        admission_id: "run",
        initial_input_bytes: 123,
        candidates: &candidates,
        hold_cap: AccountHoldCap {
            max_s: 42,
            evidence_unknown: false,
        },
        head_turn: true,
        warm_credential: Some("credit-a"),
    });
    assert_eq!(saved.params_json(), params);
}

/// Every sign-in method takes its account from routing, so broca declares all of them. The match
/// names every method, so adding one fails to compile here until it's listed below too.
#[test]
fn routed_accounts_discovery_lists_every_sign_in_method() {
    let every = [
        AuthMethod::ApiKey,
        AuthMethod::Oauth,
        AuthMethod::Antigravity,
        AuthMethod::Chatgpt,
        AuthMethod::Gateway,
    ];
    for method in every {
        match method {
            AuthMethod::ApiKey
            | AuthMethod::Oauth
            | AuthMethod::Antigravity
            | AuthMethod::Chatgpt
            | AuthMethod::Gateway => {}
        }
    }
    for describe in [
        broca_wire::broca_role_describe("test"),
        broca_wire::broca_role_describe_with_writers("test", true, true, true),
    ] {
        let value = serde_json::to_value(&describe).unwrap();
        let checked = cortexkit_role_llm_runner::describe::check_describe(&value).unwrap();
        assert!(checked.declares(cortexkit_role_llm_runner::capabilities::ROUTED_ACCOUNTS));
        assert_eq!(
            value["routed_accounts"],
            json!(["oauth", "chatgpt", "apikey", "antigravity", "gateway"])
        );
        let listed = checked.routed_accounts.as_ref().unwrap();
        for method in every {
            assert!(
                listed.iter().any(|listed| listed == method.as_token()),
                "{method:?}"
            );
        }
    }
}

/// Routing's test clock, used in its pinned bodies.
const NOW: i64 = 1_790_683_200_000;

/// A routing stand-in: answers each request from a script and keeps every request it got.
#[derive(Default)]
struct FakeRouting {
    requests: Mutex<Vec<Value>>,
    request_bytes: Mutex<Vec<Vec<u8>>>,
    reply: Mutex<Option<RoutingReply>>,
    /// Never answer, as a hung routing module would.
    hang: bool,
    answered: AtomicUsize,
    tiers: bool,
    /// Routing's description can't be read when a run that names a level asks about it.
    tiers_unreadable: bool,
    tier_probes: AtomicUsize,
    backoff: bool,
    credential_refused: bool,
    /// The optional groups routing's description declares; `None` when it can't be read.
    declared: Option<Vec<&'static str>>,
    /// What [`RoutingTransport::ended_scope`] answers: the run's scope ended before the routing
    /// route could open.
    ended_scope: Option<String>,
}

impl FakeRouting {
    fn answering(reply: RoutingReply) -> Arc<Self> {
        Arc::new(Self {
            reply: Mutex::new(Some(reply)),
            ..Self::default()
        })
    }

    fn refusing(code: &str, detail: Value) -> Arc<Self> {
        Self::answering(Ok(Err(serde_json::to_vec(&json!({
            "code": code,
            "message": format!("refused: {code}"),
            "detail": detail,
        }))
        .unwrap())))
    }

    fn choosing(account_id: &str, credential_id: &str) -> Arc<Self> {
        Self::answering(Ok(Ok(serde_json::to_vec(&json!({ "result": {
            "admission": { "id": "run-1", "state": "reserved" },
            "account": {
                "provider": "anthropic",
                "account_id": account_id,
                "credential_id": credential_id,
                "refresh_adapter": "anthropic",
                "method": "oauth",
            },
            "pin": { "id": "pin-1", "generation": 1, "mode": "run_frozen" },
            "reason": { "code": "cold_best", "decision_id": "acd-7", "policy_version": 2 },
        }}))
        .unwrap())))
    }

    fn hung() -> Arc<Self> {
        Arc::new(Self {
            hang: true,
            ..Self::default()
        })
    }

    fn methods(&self) -> Vec<String> {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .map(|request| request["method"].as_str().unwrap_or_default().to_string())
            .collect()
    }

    fn observed(&self) -> Vec<Value> {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .filter(|request| request["method"] == ACCOUNT_OBSERVE_OP)
            .map(|request| request["params"].clone())
            .collect()
    }
}

#[async_trait::async_trait]
impl RoutingTransport for FakeRouting {
    async fn observe_credential_refused_supported(&self) -> Result<bool, String> {
        Ok(self.credential_refused)
    }
    async fn observe_backoff_supported(&self) -> Result<bool, String> {
        Ok(self.backoff)
    }
    async fn service_tier_supported(&self) -> Result<bool, String> {
        self.tier_probes.fetch_add(1, Ordering::SeqCst);
        if self.tiers_unreadable {
            return Err("fixture could not read routing's description".into());
        }
        Ok(self.tiers)
    }
    async fn capability(&self, name: &str) -> crate::routing_capabilities::CapabilitySupport {
        use crate::routing_capabilities::CapabilitySupport;
        match &self.declared {
            None => CapabilitySupport::Unknown,
            Some(declared) if declared.contains(&name) => CapabilitySupport::Declared,
            Some(_) => CapabilitySupport::NotDeclared,
        }
    }
    async fn request(&self, body: Vec<u8>) -> RoutingReply {
        self.request_bytes.lock().unwrap().push(body.clone());
        self.requests
            .lock()
            .unwrap()
            .push(serde_json::from_slice(&body).unwrap());
        if self.hang {
            std::future::pending::<()>().await;
        }
        self.answered.fetch_add(1, Ordering::SeqCst);
        self.reply
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_else(|| Ok(Ok(br#"{"result":{}}"#.to_vec())))
    }
    fn ended_scope(&self) -> Option<String> {
        self.ended_scope.clone()
    }
}

fn client(routing: &Arc<FakeRouting>) -> RoutingClient {
    RoutingClient::new(
        Arc::clone(routing) as Arc<dyn RoutingTransport>,
        AccountSelectionConfig::default(),
    )
}

#[tokio::test]
async fn tierless_account_request_does_not_probe_router_discovery() {
    let routing = FakeRouting::choosing("acct-a", "credential-a");
    let client = client(&routing);
    let params = json!({"provider":"anthropic","model":"fixture","admission_id":"run"});
    let outcome = client
        .account_for(
            params.clone(),
            tokio::time::Instant::now() + ADMISSION_BUDGET,
        )
        .await;
    assert!(matches!(outcome, AccountForOutcome::Chosen { .. }));
    assert_eq!(
        routing.tier_probes.load(Ordering::SeqCst),
        0,
        "a tierless admission must not issue role.describe"
    );
    assert_eq!(
        *routing.requests.lock().unwrap(),
        vec![json!({"method":ACCOUNT_FOR_OP,"params":params})]
    );
}

/// A router that declares service levels or doesn't, whose every admission answers `chosen` as
/// its level, or leaves the level out when `chosen` is null.
fn answering_level(tiers: bool, chosen: &Value, decided: bool) -> Arc<FakeRouting> {
    let mut result = json!({"account":{"account_id":"acct-a","credential_id":"opaque-a"}});
    if decided {
        result["admission"] = json!({"id":"example-admission"});
        result["reason"] = json!({"decision_id":"example-decision"});
    }
    if !chosen.is_null() {
        result["service_tier_chosen"] = chosen.clone();
    }
    Arc::new(FakeRouting {
        tiers,
        reply: Mutex::new(Some(Ok(Ok(
            serde_json::to_vec(&json!({"result":result})).unwrap()
        )))),
        ..FakeRouting::default()
    })
}

/// A router that declares no service levels is never asked about a run that names one: the level
/// is not left out of the question, and the refusal is final.
#[tokio::test]
async fn a_router_without_service_tiers_refuses_every_named_level_unasked() {
    for asked in ["standard", "fast", "ultrafast", "priority", "flex", "spot"] {
        let routing = answering_level(false, &json!(asked), false);
        let outcome = client(&routing)
            .account_for(
                json!({"service_tier":asked}),
                tokio::time::Instant::now() + ADMISSION_BUDGET,
            )
            .await;
        assert_eq!(
            outcome,
            AccountForOutcome::TierRefused(TierRefusal::Unsupported {
                asked: asked.into()
            })
        );
        assert!(routing.requests.lock().unwrap().is_empty(), "{asked}");
        assert_eq!(routing.tier_probes.load(Ordering::SeqCst), 1);
    }
}

/// Every answer to every request, spelled out: only a speed steps down, only along ultrafast,
/// fast, standard, and only when no decision fixed the level.
#[tokio::test]
async fn an_answered_service_tier_is_accepted_only_where_the_request_allows_it() {
    let answers = [
        json!(null),
        json!("standard"),
        json!("fast"),
        json!("ultrafast"),
        json!("priority"),
        json!("flex"),
        json!("spot"),
        json!("future"),
        json!(5),
    ];
    let unbound: [(Option<&str>, &[Value]); 7] = [
        (None, &[json!(null), json!("standard")]),
        (Some("standard"), &[json!("standard")]),
        (Some("fast"), &[json!("fast"), json!("standard")]),
        (
            Some("ultrafast"),
            &[json!("ultrafast"), json!("fast"), json!("standard")],
        ),
        (Some("priority"), &[json!("priority")]),
        (Some("flex"), &[json!("flex")]),
        (Some("spot"), &[json!("spot")]),
    ];
    for (asked, stepped) in unbound {
        for decided in [false, true] {
            for answer in &answers {
                let allowed = match asked {
                    Some(asked) if decided => answer == asked,
                    _ => stepped.contains(answer),
                };
                let mut params = json!({});
                if let Some(asked) = asked {
                    params["service_tier"] = asked.into();
                }
                if decided {
                    params["admission_id"] = "example-admission".into();
                    params["decision_id"] = "example-decision".into();
                }
                let routing = answering_level(true, answer, decided);
                let outcome = client(&routing)
                    .account_for(
                        params.clone(),
                        tokio::time::Instant::now() + ADMISSION_BUDGET,
                    )
                    .await;
                let label = format!("asked {asked:?}, decided {decided}, answered {answer}");
                if allowed {
                    // The level of a request that named none is left to the request itself.
                    let kept = asked.and(answer.as_str());
                    assert!(
                        matches!(&outcome, AccountForOutcome::Chosen { service_tier_chosen, .. }
                            if service_tier_chosen.as_deref() == kept),
                        "{label}: {outcome:?}"
                    );
                } else {
                    assert!(
                        matches!(
                            outcome,
                            AccountForOutcome::TierRefused(TierRefusal::Answer { .. })
                        ),
                        "{label}: {outcome:?}"
                    );
                }
                assert_eq!(
                    routing.requests.lock().unwrap()[0]["params"],
                    params,
                    "{label}"
                );
                assert_eq!(
                    routing.tier_probes.load(Ordering::SeqCst),
                    usize::from(asked.is_some()),
                    "{label}"
                );
            }
        }
    }
}

/// The shared sample's fallback table decides every answer to a request no decision fixed.
#[test]
fn the_shared_fallback_table_decides_every_answer() {
    let sample: Value = serde_json::from_str(include_str!(
        "../../broca-wire/tests/fixtures/service-levels/provider-levels.json"
    ))
    .unwrap();
    let table = sample["fallback"].as_object().unwrap();
    assert_eq!(table.len(), 6);
    for (asked, accepted) in table {
        for answer in table.keys() {
            assert_eq!(
                tier::check_answer(&json!({"service_tier":asked}), Some(answer)).is_ok(),
                accepted.as_array().unwrap().contains(&json!(answer)),
                "asked {asked}, answered {answer}"
            );
        }
    }
}

/// A listed credential with the metadata the vault sends: the provider it serves and how it
/// authenticates. The id is an opaque record name; nothing reads it for either.
fn row(id: &str, account_id: Option<&str>, provider: &str, method: &str) -> ScopedCredential {
    ScopedCredential {
        id: id.into(),
        categories: vec!["llm-provider".into()],
        credential_type: method.into(),
        serves: vec![provider.into()],
        refresh_adapter: Some(provider.into()),
        state: "active".into(),
        record_version: 1,
        operations: vec!["read".into()],
        account_id: account_id.map(str::to_string),
        email: None,
        org_name: None,
        provider_ids: vec![provider.into()],
        auth_method: Some(method.into()),
        charge_basis: None,
        charge_basis_source: None,
        charge_basis_until_ms: None,
        incarnation: None,
    }
}

/// An anthropic subscription login, as the vault lists one.
fn anthropic(id: &str, account_id: &str) -> ScopedCredential {
    row(id, Some(account_id), "anthropic", "oauth")
}

fn listing(rows: Vec<ScopedCredential>) -> Arc<ScopedList> {
    Arc::new(ScopedList {
        credentials: rows,
        grants: 1,
        grant_tuples: Vec::new(),
        view: "vault-view-1".into(),
    })
}

fn two_accounts() -> Arc<ScopedList> {
    listing(vec![
        anthropic("oauth:anthropic", "acct-a"),
        anthropic("oauth:anthropic:acct-b", "acct-b"),
        row("apikey:anthropic", None, "anthropic", "apikey"),
        row("chatgpt:openai", Some("acct-c"), "openai", "chatgpt"),
    ])
}

fn session() -> BindIdentity {
    BindIdentity::new("/tmp/project", "runner", "session")
}

async fn choose(
    client: &RoutingClient,
    static_credential: &str,
    caller_named_account: bool,
    listing: Option<Arc<ScopedList>>,
) -> Result<AccountChoice, ChoiceRefusal> {
    choose_for_session(
        client,
        static_credential,
        caller_named_account,
        listing,
        &session(),
    )
    .await
}

async fn choose_for_session(
    client: &RoutingClient,
    static_credential: &str,
    caller_named_account: bool,
    listing: Option<Arc<ScopedList>>,
    session: &BindIdentity,
) -> Result<AccountChoice, ChoiceRefusal> {
    let static_credential = CredentialId::parse(static_credential).unwrap();
    choose_account(
        client,
        ChoiceInputs {
            catalog_serves: &|_: &str| true,
            account_route: None,
            pool: None,
            credential_id: None,
            service_tier: None,
            decision_id: None,
            hold_cap: Default::default(),
            conversation_key: None,
            inherited_conversation_key: None,
            static_credential: &static_credential,
            caller_named_account,
            model: "claude-opus-5-5",
            session,
            send_id: None,
            run_id: "run-1",
            initial_input_bytes: 42,
            head_turn: false,
            warm_credential: None,
        },
        async move { listing },
        tokio::time::Instant::now() + ADMISSION_BUDGET,
    )
    .await
}

fn path_of(choice: &AccountChoice) -> &str {
    choice.decision().map(|d| d.path.as_str()).unwrap_or("none")
}

#[tokio::test]
async fn only_a_completion_and_a_side_question_ask_routing_to_skip_the_spending_card() {
    use cortexkit_role_routing::account::parse_account_for_request_serving;
    use cortexkit_role_routing::capabilities::ACCOUNT_FOR_CARD;
    let completion = broca_module::completion_session::completion_session("sample", 12, 1);
    for declared in [Some(vec![ACCOUNT_FOR_CARD]), Some(vec![]), None] {
        let expected = declared
            .as_ref()
            .is_some_and(|caps| caps.contains(&ACCOUNT_FOR_CARD));
        let chosen = FakeRouting::choosing("acct-a", "oauth:anthropic");
        let routing = Arc::new(FakeRouting {
            reply: Mutex::new(chosen.reply.lock().unwrap().clone()),
            declared,
            ..Default::default()
        });
        let client = client(&routing);
        for key in [&session(), &completion] {
            choose_for_session(&client, "oauth:anthropic", false, Some(two_accounts()), key)
                .await
                .unwrap();
        }
        client
            .account_for_pinned(
                head_turn_params(false),
                tokio::time::Instant::now() + ADMISSION_BUDGET,
            )
            .await;
        let requests = routing.requests.lock().unwrap();
        assert_eq!(requests.len(), 3);
        for (request, never) in requests.iter().zip([false, expected, expected]) {
            let params = &request["params"];
            assert_eq!(
                params.get("card"),
                never.then_some(&json!("never")),
                "{params}"
            );
            let capabilities = routing.declared.as_deref().unwrap_or_default();
            parse_account_for_request_serving(params, capabilities).unwrap();
        }
    }
}

// ---- admission ------------------------------------------------------------------------------

#[test]
fn account_for_hold_cap_params_preserve_legacy_members_and_bound_the_previous_account() {
    use broca_core::SameAccountWait::{Max, Minutes};
    let previous = |frozen: Value| -> broca_records::record::RunConfig {
        serde_json::from_value(json!({
            "model":{"provider_module_id":"anthropic","model_id":"previous-model"},
            "tools":[], "tool_choice":{"type":"auto"}, "generation":{},
            "response_format":{"type":"text"}, "context_epoch":0, "renderer_version":1,
            "auth_selection":{"credential_id":"oauth:anthropic:previous","account_ref":"previous-account"},
            "frozen_render_config": frozen
        })).unwrap()
    };
    let five = previous(json!({"cache":{"class":"markers","ttl":"5m"}}));
    let hour = previous(json!({"cache":{"class":"markers","ttl":"1h"}}));
    let unknown = previous(Value::Null);
    let legacy = json!({
        "provider":"anthropic", "model":"new-model", "affinity_model":"new-model",
        "conversation_key":"conversation", "caller":{"runner":"broca"},
        "admission_id":"run-1", "mode":"admit", "initial_input_bytes":42,
        "initial_input_estimated":true,
        "candidates":{"view_digest":"vault-view-1","accounts":[
            {"account_id":"acct-a","credential_id":"oauth:anthropic"},
            {"account_id":"acct-b","credential_id":"oauth:anthropic:acct-b"}
        ]}
    });
    let candidates = Candidates::from_listing(&two_accounts(), AuthMethod::Oauth, "anthropic");
    for (name, setting, previous, accepted, seconds, unknown_evidence) in [
        (
            "default 15 bounded by cache",
            Minutes(15),
            Some(&five),
            Some(Some(900_000)),
            199,
            false,
        ),
        (
            "minute cap",
            Minutes(1),
            Some(&five),
            Some(Some(900_000)),
            60,
            false,
        ),
        (
            "max one hour",
            Max,
            Some(&hour),
            Some(Some(900_000)),
            3499,
            false,
        ),
        (
            "unknown TTL five minutes",
            Max,
            Some(&unknown),
            Some(Some(900_000)),
            199,
            false,
        ),
        ("disabled", Minutes(0), Some(&hour), None, 0, false),
        ("no previous run", Minutes(15), None, None, 0, false),
        (
            "no accepted response on previous account",
            Minutes(15),
            Some(&five),
            Some(None),
            0,
            false,
        ),
        ("expired", Max, Some(&five), Some(Some(0)), 0, false),
        (
            "subsecond floors to zero",
            Max,
            Some(&five),
            Some(Some(700_999)),
            0,
            false,
        ),
        ("unloaded", Minutes(15), Some(&five), None, 0, true),
    ] {
        let cap = account_hold_cap(setting, previous, 1_000_500, |account| {
            assert_eq!(account, "previous-account");
            accepted
        });
        assert_eq!(
            cap,
            AccountHoldCap {
                max_s: seconds,
                evidence_unknown: unknown_evidence
            },
            "{name}"
        );
        let mut params = account_for_params(&AccountForRequest {
            account_route: None,
            pool: None,
            credential_id: None,
            service_tier: None,
            decision_id: None,
            provider: "anthropic",
            model: "new-model",
            conversation_key: "conversation",
            admission_id: "run-1",
            initial_input_bytes: 42,
            candidates: &candidates,
            hold_cap: cap,
            head_turn: false,
            warm_credential: None,
        });
        let mut expected = legacy.clone();
        expected["hold_wait_max_s"] = json!(seconds);
        assert_eq!(params, expected, "{name}");
        assert_eq!(
            params.as_object_mut().unwrap().remove("hold_wait_max_s"),
            Some(json!(seconds))
        );
        assert_eq!(
            params, legacy,
            "the new hold member must not alter existing params: {name}"
        );
    }
}

#[tokio::test]
async fn account_for_counts_only_sent_unknown_hold_caps_not_real_zero() {
    let before = account_limit_hold_cap_unknown();
    let credential = CredentialId::parse("oauth:anthropic").unwrap();
    for (unknown, pinned, expected) in [(false, false, 0), (true, false, 1)] {
        let routing = FakeRouting::choosing("acct-b", "oauth:anthropic:acct-b");
        let client = client(&routing);
        choose_account(
            &client,
            ChoiceInputs {
                catalog_serves: &|_: &str| true,
                account_route: None,
                pool: None,
                credential_id: None,
                service_tier: None,
                decision_id: None,
                hold_cap: AccountHoldCap {
                    max_s: 0,
                    evidence_unknown: unknown,
                },
                conversation_key: None,
                inherited_conversation_key: None,
                static_credential: &credential,
                caller_named_account: pinned,
                model: "claude-opus-5-5",
                session: &session(),
                send_id: None,
                run_id: "run-1",
                initial_input_bytes: 42,
                head_turn: false,
                warm_credential: None,
            },
            async { Some(two_accounts()) },
            tokio::time::Instant::now() + ADMISSION_BUDGET,
        )
        .await
        .unwrap();
        assert_eq!(account_limit_hold_cap_unknown(), before + expected);
        if !pinned {
            assert_eq!(
                routing.requests.lock().unwrap()[0]["params"]["hold_wait_max_s"],
                0
            );
        }
    }
}

#[tokio::test]
async fn account_selection_disabled_keeps_the_static_credential() {
    let routing = FakeRouting::refusing(
        SELECTION_DISABLED,
        json!({ "code": SELECTION_DISABLED, "decision_id": "acd-disabled" }),
    );
    let client = client(&routing);
    let (choice, events) = broca_test_support::capture_logs(choose(
        &client,
        "oauth:anthropic",
        false,
        Some(two_accounts()),
    ))
    .await;
    let AccountChoice::Static(decision) =
        choice.expect("the operator off-switch keeps the static account fallback")
    else {
        panic!("selection off must retain the static credential")
    };
    assert_eq!(
        decision.path,
        broca_records::record::ACCOUNT_DECISION_DISABLED
    );
    assert_eq!(decision.admission_id, None);
    assert_eq!(decision.decision_id.as_deref(), Some("acd-disabled"));
    assert_eq!(routing.methods(), vec![ACCOUNT_FOR_OP]);
    assert_eq!(client.counters.get("disabled"), 1);
    assert_eq!(client.counters.get("refused"), 0);
    let event = events
        .iter()
        .find(|event| {
            event.fields.get("routing_code").map(String::as_str) == Some(SELECTION_DISABLED)
        })
        .expect("the static fallback log preserves routing's code");
    assert_eq!(event.target, "routing");
    assert_eq!(
        event.fields.get("decision_id").map(String::as_str),
        Some("acd-disabled")
    );
}

/// Routing being down refuses the send, typed and transient, instead of admitting it on an
/// account routing never chose. Asked once, never retried here: the caller retries the send.
#[tokio::test]
async fn routing_unreachable_refuses_the_send_routing_unavailable() {
    let routing = FakeRouting::answering(Err("route.open refused: target_unavailable".into()));
    let client = client(&routing);
    let refusal = choose(&client, "oauth:anthropic", false, Some(two_accounts()))
        .await
        .expect_err("broca never picks an account when routing cannot answer");
    assert_eq!(
        refusal,
        ChoiceRefusal::Unavailable(RoutingUnavailable::unreachable())
    );
    let error = broca_core::RunError::from(refusal);
    assert_eq!(error.admission_error_class(), ErrorClass::Transient);
    assert_eq!(routing.methods(), vec![ACCOUNT_FOR_OP]);
    assert_eq!(client.counters.get("unreachable"), 1);
    assert_eq!(client.counters.snapshot()["unreachable"], 1);
}

#[tokio::test]
async fn a_malformed_routing_reply_is_refused_as_unreachable() {
    for reply in [
        Ok(Ok(b"not json".to_vec())),
        Ok(Ok(br#"{"result":{"account":{}}}"#.to_vec())),
        Ok(Err(b"not an error body".to_vec())),
    ] {
        let routing = FakeRouting::answering(reply);
        let client = client(&routing);
        let refusal = choose(&client, "oauth:anthropic", false, Some(two_accounts()))
            .await
            .unwrap_err();
        assert_eq!(
            refusal,
            ChoiceRefusal::Unavailable(RoutingUnavailable::unreachable())
        );
    }
}

// Paused clock with tokio's Instant: the budget is measured in virtual time, so the bound
// checks the code's own waiting and not how promptly the host scheduled this test.
#[tokio::test(start_paused = true)]
async fn a_hung_routing_costs_at_most_the_admission_budget() {
    let routing = FakeRouting::hung();
    let client = client(&routing);
    let static_credential = CredentialId::parse("oauth:anthropic").unwrap();
    let budget = Duration::from_millis(250);
    let started = tokio::time::Instant::now();
    let (choice, events) = broca_test_support::capture_logs(choose_account(
        &client,
        ChoiceInputs {
            catalog_serves: &|_: &str| true,
            account_route: None,
            pool: None,
            credential_id: None,
            service_tier: None,
            decision_id: None,
            hold_cap: Default::default(),
            conversation_key: None,
            inherited_conversation_key: None,
            static_credential: &static_credential,
            caller_named_account: false,
            model: "claude-opus-5-5",
            session: &session(),
            send_id: None,
            run_id: "run-1",
            initial_input_bytes: 0,
            head_turn: false,
            warm_credential: None,
        },
        async { Some(two_accounts()) },
        tokio::time::Instant::now() + budget,
    ))
    .await;
    let refusal = choice.unwrap_err();
    let elapsed = started.elapsed();
    assert_eq!(
        refusal,
        ChoiceRefusal::Unavailable(RoutingUnavailable::no_decision_within_budget(
            ADMISSION_BUDGET.as_millis() as u64
        ))
    );
    assert_eq!(client.counters.get("no_decision_within_budget"), 1);
    assert_eq!(
        routing.methods(),
        vec![ACCOUNT_FOR_OP],
        "the request was sent"
    );
    assert!(
        elapsed >= budget && elapsed < budget + Duration::from_millis(500),
        "waited {elapsed:?} for a {budget:?} budget"
    );
    assert!(events.iter().any(|event| {
        event.target == "routing"
            && event.level == tracing::Level::WARN
            && event.message().contains("is refused routing_unavailable")
    }));
    // The production budget leaves the caller's 10 s send deadline room for a 5 s vault read.
    assert!(ADMISSION_BUDGET <= Duration::from_secs(2));
}

// Paused clock with tokio's Instant: the budget is measured in virtual time, so the bound
// checks the code's own waiting and not how promptly the host scheduled this test.
#[tokio::test(start_paused = true)]
async fn a_slow_listing_shares_the_admission_budget_and_is_refused_as_unreachable() {
    let routing = FakeRouting::choosing("acct-b", "oauth:anthropic:acct-b");
    let client = client(&routing);
    let static_credential = CredentialId::parse("oauth:anthropic").unwrap();
    let started = tokio::time::Instant::now();
    let refusal = choose_account(
        &client,
        ChoiceInputs {
            catalog_serves: &|_: &str| true,
            account_route: None,
            pool: None,
            credential_id: None,
            service_tier: None,
            decision_id: None,
            hold_cap: Default::default(),
            conversation_key: None,
            inherited_conversation_key: None,
            static_credential: &static_credential,
            caller_named_account: false,
            model: "claude-opus-5-5",
            session: &session(),
            send_id: None,
            run_id: "run-1",
            initial_input_bytes: 0,
            head_turn: false,
            warm_credential: None,
        },
        std::future::pending::<Option<Arc<ScopedList>>>(),
        tokio::time::Instant::now() + Duration::from_millis(200),
    )
    .await
    .unwrap_err();
    assert!(started.elapsed() < Duration::from_millis(700));
    // No static fallback: without candidates there is nothing to offer, so the send is
    // refused as transient and retried.
    assert_eq!(
        refusal,
        ChoiceRefusal::Unavailable(RoutingUnavailable::unreachable())
    );
    assert!(routing.methods().is_empty());
}

/// A caller's pin narrows the offer to the pinned account, and routing still admits it.
#[tokio::test]
async fn a_caller_pin_offers_only_the_pinned_account_to_routing() {
    let routing = FakeRouting::choosing("acct-work", "oauth:anthropic:work");
    let client = client(&routing);
    let pinned = listing(vec![
        anthropic("oauth:anthropic:work", "acct-work"),
        anthropic("oauth:anthropic:home", "acct-home"),
    ]);
    let choice = choose(&client, "oauth:anthropic:work", true, Some(pinned))
        .await
        .unwrap();
    assert_eq!(path_of(&choice), "routed");
    assert_eq!(routing.methods(), vec![ACCOUNT_FOR_OP]);
    assert_eq!(
        routing.requests.lock().unwrap()[0]["params"]["candidates"]["accounts"],
        json!([{"account_id":"acct-work","credential_id":"oauth:anthropic:work"}])
    );
}

/// One account still asks: routing's blocks and caps apply to it like any other.
#[tokio::test]
async fn one_candidate_account_still_asks_routing() {
    let routing = FakeRouting::choosing("acct-a", "oauth:anthropic");
    let client = client(&routing);
    // Two records of ONE account are one candidate account.
    let one = listing(vec![
        anthropic("oauth:anthropic", "acct-a"),
        anthropic("oauth:anthropic:again", "acct-a"),
    ]);
    let choice = choose(&client, "oauth:anthropic", false, Some(one))
        .await
        .unwrap();
    assert_eq!(path_of(&choice), "routed");
    assert_eq!(routing.methods(), vec![ACCOUNT_FOR_OP]);
}

/// An API key with no pool, hint or decision asks routing too, offering every listed key.
#[tokio::test]
async fn an_api_key_run_without_hints_asks_routing_with_every_key() {
    let routing = api_key_router("apikey", "key-b");
    let client = client(&routing);
    let choice = choose(&client, "apikey:anthropic", false, Some(api_keys()))
        .await
        .unwrap();
    assert_eq!(path_of(&choice), "routed");
    assert_eq!(
        routing.requests.lock().unwrap()[0]["params"]["candidates"]["accounts"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
}

fn api_keys() -> Arc<ScopedList> {
    let mut a = row("key-a", None, "anthropic", "apikey");
    a.refresh_adapter = None;
    let mut b = a.clone();
    b.id = "key-b".into();
    listing(vec![a, b])
}

async fn choose_api_key(
    client: &RoutingClient,
    pool: Option<&str>,
    credential_id: Option<&str>,
    pinned: bool,
    rows: Option<Arc<ScopedList>>,
) -> Result<AccountChoice, ChoiceRefusal> {
    choose_api_key_with_decision(client, pool, credential_id, pinned, rows, None).await
}

async fn choose_api_key_with_decision(
    client: &RoutingClient,
    pool: Option<&str>,
    credential_id: Option<&str>,
    pinned: bool,
    rows: Option<Arc<ScopedList>>,
    decision_id: Option<&str>,
) -> Result<AccountChoice, ChoiceRefusal> {
    let key = CredentialId::parse("apikey:anthropic:configured").unwrap();
    choose_account(
        client,
        ChoiceInputs {
            catalog_serves: &|_: &str| true,
            account_route: None,
            static_credential: &key,
            caller_named_account: pinned,
            pool,
            credential_id,
            decision_id,
            service_tier: None,
            conversation_key: None,
            inherited_conversation_key: None,
            hold_cap: Default::default(),
            model: "claude-opus-5-5",
            session: &session(),
            send_id: None,
            run_id: "run-1",
            initial_input_bytes: 42,
            head_turn: false,
            warm_credential: None,
        },
        async { rows },
        tokio::time::Instant::now() + ADMISSION_BUDGET,
    )
    .await
}

/// A gateway run offers routing the gateway keys listed under its gateway's provider id, each
/// as its own account, and takes routing's answer only when it names one of them as a gateway
/// key.
#[tokio::test]
async fn a_gateway_run_offers_its_gateways_keys_and_takes_only_a_gateway_answer() {
    let gateway_key = |id: &str, provider: &str| {
        let mut key = row(id, None, provider, "gateway");
        key.serves = vec!["anthropic".into()];
        key.categories = vec!["llm-gateway".into()];
        key.refresh_adapter = None;
        key
    };
    let mut no_read = gateway_key("apikey:anthropic-gw-acme:listed", "anthropic-gw-acme");
    no_read.operations = vec!["list".into()];
    let rows = listing(vec![
        gateway_key("apikey:anthropic-gw-acme", "anthropic-gw-acme"),
        gateway_key("apikey:anthropic-gw-other", "anthropic-gw-other"),
        no_read,
        row("apikey:anthropic", None, "anthropic-gw-acme", "apikey"),
    ]);
    assert_eq!(
        Candidates::gateway_keys(&rows, "anthropic-gw-acme").accounts,
        [Candidate {
            account_id: "apikey:anthropic-gw-acme".into(),
            credential_id: "apikey:anthropic-gw-acme".into(),
        }]
    );
    let choose = |routing: &Arc<FakeRouting>| {
        let key = CredentialId::new(AuthMethod::Gateway, "anthropic-gw-acme", None);
        let client = client(routing);
        let rows = rows.clone();
        async move {
            choose_account(
                &client,
                ChoiceInputs {
                    catalog_serves: &|_: &str| false,
                    account_route: None,
                    static_credential: &key,
                    caller_named_account: false,
                    pool: None,
                    credential_id: None,
                    decision_id: None,
                    service_tier: None,
                    conversation_key: None,
                    inherited_conversation_key: None,
                    hold_cap: Default::default(),
                    model: "claude-opus-5-5",
                    session: &session(),
                    send_id: None,
                    run_id: "run-1",
                    initial_input_bytes: 42,
                    head_turn: false,
                    warm_credential: None,
                },
                async { Some(rows) },
                tokio::time::Instant::now() + ADMISSION_BUDGET,
            )
            .await
        }
    };
    let routing = api_key_router("gateway", "apikey:anthropic-gw-acme");
    assert!(matches!(
        choose(&routing).await,
        Ok(AccountChoice::Routed { .. })
    ));
    let offered = routing.requests.lock().unwrap()[0]["params"].clone();
    assert_eq!(offered["provider"], "anthropic-gw-acme", "{offered}");
    // A sample file of the request, for the routing module to check its reader against,
    // written only when asked.
    if let Some(dir) = std::env::var_os("BROCA_ROUTING_SLOT_SAMPLE_DIR") {
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            std::path::Path::new(&dir).join("gateway-account-for.json"),
            serde_json::to_vec(&offered).unwrap(),
        )
        .unwrap();
    }
    for (method, id) in [
        ("apikey", "apikey:anthropic-gw-acme"),
        ("gateway", "apikey:anthropic-gw-other"),
    ] {
        assert_eq!(
            choose(&api_key_router(method, id)).await,
            Err(ChoiceRefusal::Unavailable(
                RoutingUnavailable::invalid_pick()
            )),
            "{method} {id}"
        );
    }
}

/// A paid-key run on a catalog model, routed through a pool its keys are filed under, offers
/// routing the pool's keys: the provider the request names, not the one the run's model names.
#[tokio::test]
async fn an_account_route_offers_the_keys_of_the_provider_it_names() {
    let routing = decision_router(
        "run-1",
        "acd_1",
        "anthropic-platform",
        "apikey",
        "apikey:anthropic:acct1",
        "apikey:anthropic:acct1",
    );
    let pool_key = |id: &str| {
        let mut key = row(id, None, "anthropic-platform", "apikey");
        key.serves = vec!["anthropic".into()];
        key.refresh_adapter = None;
        key
    };
    let mut catalog_key = row("apikey:anthropic", None, "anthropic", "apikey");
    catalog_key.refresh_adapter = None;
    // Keys that list no provider ids and serve several catalog providers, or none, belong to
    // no provider: routing excludes them, so they are never offered.
    let unlisted = |id: &str, serves: &[&str]| {
        let mut key = row(id, None, "unused", "apikey");
        key.provider_ids.clear();
        key.serves = serves.iter().map(|vendor| (*vendor).to_owned()).collect();
        key.refresh_adapter = None;
        key
    };
    let rows = listing(vec![
        pool_key("apikey:anthropic:acct1"),
        pool_key("apikey:anthropic:acct2"),
        catalog_key,
        unlisted("apikey:gateway", &["google", "deepseek"]),
        unlisted("apikey:nothing", &[]),
    ]);
    let route =
        broca_protocol::request::AccountRoute::new("anthropic-platform", "claude-haiku-5-5");
    let key = CredentialId::parse("apikey:anthropic").unwrap();
    let choice = choose_account(
        &client(&routing),
        ChoiceInputs {
            catalog_serves: &|_: &str| true,
            account_route: Some(&route),
            static_credential: &key,
            caller_named_account: false,
            pool: Some("anthropic-platform"),
            credential_id: None,
            decision_id: Some("acd_1"),
            service_tier: None,
            conversation_key: None,
            inherited_conversation_key: None,
            hold_cap: Default::default(),
            model: "claude-haiku-5-5",
            session: &session(),
            send_id: None,
            run_id: "run-1",
            initial_input_bytes: 42,
            head_turn: false,
            warm_credential: None,
        },
        async { Some(rows) },
        tokio::time::Instant::now() + ADMISSION_BUDGET,
    )
    .await
    .unwrap();
    assert_eq!(path_of(&choice), "routed");
    let params = routing.requests.lock().unwrap()[0]["params"].clone();
    assert_eq!(params["provider"], "anthropic-platform");
    let offered: Vec<_> = params["candidates"]["accounts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|account| account["credential_id"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(
        offered,
        ["apikey:anthropic:acct1", "apikey:anthropic:acct2"]
    );
}

/// A key belongs to a provider by routing's rule: its `provider_ids` when it lists any, else the
/// one catalog provider among the vendors it serves.
#[test]
fn a_key_belongs_to_providers_by_routing_rule() {
    use crate::account_routing::key_belongs_to;
    let catalog = |id: &str| ["anthropic", "google", "deepseek"].contains(&id);
    let key = |provider_ids: &[&str], serves: &[&str]| {
        let mut key = row("apikey:k", None, "unused", "apikey");
        key.provider_ids = provider_ids.iter().map(|id| (*id).to_owned()).collect();
        key.serves = serves.iter().map(|vendor| (*vendor).to_owned()).collect();
        key
    };
    // Listed provider ids decide alone, whatever the key serves.
    let pool = key(&["anthropic-platform"], &["anthropic"]);
    assert!(key_belongs_to(&pool, "anthropic-platform", &catalog));
    assert!(!key_belongs_to(&pool, "anthropic", &catalog));
    // No provider ids: the one catalog provider it serves, ignoring vendors the catalog lacks.
    let one = key(&[], &["deepseek", "deepseek-internal"]);
    assert!(key_belongs_to(&one, "deepseek", &catalog));
    assert!(!key_belongs_to(&one, "deepseek-internal", &catalog));
    // Several catalog providers, or none: no provider.
    let several = key(&[], &["google", "deepseek"]);
    assert!(!key_belongs_to(&several, "google", &catalog));
    assert!(!key_belongs_to(&several, "deepseek", &catalog));
    assert!(!key_belongs_to(&key(&[], &[]), "anthropic", &catalog));
}

#[test]
fn an_openai_platform_key_is_not_offered_for_the_chatgpt_pool() {
    let mut key = row("apikey:openai:fixture", None, "openai-platform", "apikey");
    key.serves = vec!["openai".into()];
    let chatgpt = row(
        "chatgpt:fixture",
        Some("chatgpt-account"),
        "openai",
        "chatgpt",
    );
    let rows = listing(vec![key, chatgpt]);
    let catalog = |provider: &str| provider == "openai";

    let platform = Candidates::api_keys(&rows, "openai-platform", &catalog);
    assert_eq!(platform.accounts.len(), 1);
    assert!(platform.offers("apikey:openai:fixture", "apikey:openai:fixture"));
    assert!(Candidates::api_keys(&rows, "openai", &catalog)
        .accounts
        .is_empty());
    let subscription = Candidates::from_listing(&rows, AuthMethod::Chatgpt, "openai");
    assert_eq!(subscription.accounts.len(), 1);
    assert!(subscription.offers("chatgpt-account", "chatgpt:fixture"));
}

fn api_key_router(method: &str, credential_id: &str) -> Arc<FakeRouting> {
    FakeRouting::answering(Ok(Ok(serde_json::to_vec(&json!({"result":{
        "account":{"account_id":credential_id,"credential_id":credential_id,"method":method}
    }}))
    .unwrap())))
}

#[tokio::test]
async fn apikey_pool_routes_the_answered_key_not_the_hint() {
    let routing = api_key_router("apikey", "key-b");
    let result = choose_api_key(
        &client(&routing),
        Some("keys"),
        Some("key-a"),
        false,
        Some(api_keys()),
    )
    .await;
    if let Some(dir) = std::env::var_os("BROCA_APIKEY_SAMPLE_DIR") {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .join(dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("role.describe.json"),
            serde_json::to_vec(&broca_wire::broca_role_describe("sample")).unwrap(),
        )
        .unwrap();
        let requests = routing.requests.lock().unwrap();
        let params = requests
            .iter()
            .find(|request| request["method"] == ACCOUNT_FOR_OP)
            .map(|request| &request["params"]);
        std::fs::write(
            dir.join("route.account_for.params.json"),
            params
                .map(|params| serde_json::to_vec(params).unwrap())
                .unwrap_or_default(),
        )
        .unwrap();
    }
    let choice = result.unwrap();
    assert!(
        matches!(choice, AccountChoice::Routed { credential_id, method: AuthMethod::ApiKey, .. } if credential_id == "key-b")
    );
    let requests = routing.requests.lock().unwrap();
    assert_eq!(requests[0]["params"]["pool"], "keys");
    assert_eq!(
        requests[0]["params"]["requested_account"],
        json!({"credential_id":"key-a"})
    );
    assert_eq!(requests[0]["params"]["mode"], "admit");
    assert_eq!(
        requests[0]["params"]["candidates"]["accounts"],
        json!([
            {"account_id":"key-a","credential_id":"key-a"},
            {"account_id":"key-b","credential_id":"key-b"}
        ])
    );
}

#[tokio::test]
async fn apikey_vault_account_identity_is_offered_and_checked_with_the_key() {
    let mut rows = (*api_keys()).clone();
    rows.credentials[1].account_id = Some("key-owner".into());
    let rows = Some(Arc::new(rows));
    let wrong_account = api_key_router("apikey", "key-b");
    assert_eq!(
        choose_api_key(
            &client(&wrong_account),
            Some("keys"),
            None,
            false,
            rows.clone()
        )
        .await,
        Err(ChoiceRefusal::Unavailable(
            RoutingUnavailable::invalid_pick()
        ))
    );
    let routing = FakeRouting::answering(Ok(Ok(serde_json::to_vec(&json!({"result":{
        "account":{"method":"apikey","account_id":"key-owner","credential_id":"key-b"}
    }}))
    .unwrap())));
    assert!(
        matches!(choose_api_key(&client(&routing), Some("keys"), None, false, rows).await.unwrap(),
        AccountChoice::Routed { account_id, credential_id, .. } if account_id == "key-owner" && credential_id == "key-b")
    );
}

#[tokio::test]
async fn apikey_decision_without_hints_still_requires_routing() {
    let routing = decision_router(
        "run-1",
        "route-decision",
        "anthropic",
        "apikey",
        "key-a",
        "key-a",
    );
    assert!(matches!(
        choose_api_key_with_decision(
            &client(&routing),
            None,
            None,
            false,
            Some(api_keys()),
            Some("route-decision")
        )
        .await
        .unwrap(),
        AccountChoice::Routed { .. }
    ));
    assert_eq!(
        routing.requests.lock().unwrap()[0]["params"]["decision_id"],
        "route-decision"
    );
}

#[tokio::test]
async fn apikey_routing_refuses_wrong_method_or_unloadable_pick() {
    for (method, id) in [("oauth", "key-b"), ("apikey", "unknown"), ("", "key-b")] {
        let routing = api_key_router(method, id);
        assert_eq!(
            choose_api_key(
                &client(&routing),
                Some("keys"),
                None,
                false,
                Some(api_keys())
            )
            .await,
            Err(ChoiceRefusal::Unavailable(
                RoutingUnavailable::invalid_pick()
            ))
        );
    }
    for field in ["state", "operations", "auth_method", "provider_ids"] {
        let mut rows = (*api_keys()).clone();
        let picked = &mut rows.credentials[1];
        match field {
            "state" => picked.state = "needs_reauth".into(),
            "operations" => picked.operations.clear(),
            "auth_method" => picked.auth_method = Some("oauth".into()),
            "provider_ids" => picked.provider_ids = vec!["openai".into()],
            _ => unreachable!(),
        }
        let routing = api_key_router("apikey", "key-b");
        assert_eq!(
            choose_api_key(
                &client(&routing),
                Some("keys"),
                None,
                false,
                Some(Arc::new(rows))
            )
            .await,
            Err(ChoiceRefusal::Unavailable(
                RoutingUnavailable::invalid_pick()
            )),
            "{field}"
        );
    }
}

#[tokio::test]
async fn apikey_unhinted_asks_routing_and_pinned_keeps_the_exact_vault_record() {
    use crate::auth_routing::{resolve_credential_id, MethodConfig};
    use crate::vault_config::VaultAddressing;
    let cache = Arc::new(ListingCache::default());
    cache.store(crate::auth_routing::row_listing());
    let methods = MethodConfig::from_listing(cache.clone());
    let addressing = VaultAddressing::new(cache);
    for (account, expected) in [
        (None, "apikey:openai"),
        (Some("acct1"), "apikey:openai:acct1"),
    ] {
        let key = resolve_credential_id(
            "openai",
            Some(AuthMethod::ApiKey),
            account,
            &methods,
            AuthMethod::Oauth,
        );
        let routing = FakeRouting::refusing(SELECTION_DISABLED, json!({}));
        let choice = choose_account(
            &client(&routing),
            ChoiceInputs {
                catalog_serves: &|_: &str| true,
                account_route: None,
                static_credential: &key,
                caller_named_account: account.is_some(),
                pool: None,
                credential_id: None,
                decision_id: None,
                service_tier: None,
                conversation_key: None,
                inherited_conversation_key: None,
                hold_cap: Default::default(),
                model: "claude-opus-5-5",
                session: &session(),
                send_id: None,
                run_id: "run-1",
                initial_input_bytes: 42,
                head_turn: false,
                warm_credential: None,
            },
            async { Some(api_keys()) },
            tokio::time::Instant::now() + ADMISSION_BUDGET,
        )
        .await
        .unwrap();
        assert!(!matches!(choice, AccountChoice::Routed { .. }));
        assert_eq!(
            addressing.vault_id_for(&key).unwrap().as_deref(),
            Some(expected)
        );
        if account.is_some() {
            // A pinned paid key with no decision keeps the key without asking.
            assert_eq!(path_of(&choice), "pinned");
            assert!(routing.methods().is_empty());
        } else {
            // An unhinted key asks; here routing declines to select, so the key is static.
            assert_eq!(routing.methods(), vec![ACCOUNT_FOR_OP]);
        }
    }
}

#[tokio::test]
async fn apikey_hint_requires_listing_but_not_multiple_keys_or_provider_metadata() {
    let routing = api_key_router("apikey", "key-a");
    assert!(matches!(
        choose_api_key(&client(&routing), Some("keys"), None, false, None).await,
        Err(ChoiceRefusal::Unavailable(_))
    ));
    assert!(routing.methods().is_empty());
    let mut rows = (*api_keys()).clone();
    rows.credentials.truncate(1);
    rows.credentials[0].provider_ids.clear();
    let choice = choose_api_key(
        &client(&routing),
        None,
        Some("key-a"),
        false,
        Some(Arc::new(rows)),
    )
    .await
    .unwrap();
    assert!(
        matches!(choice, AccountChoice::Routed { credential_id, .. } if credential_id == "key-a")
    );
    let disabled = FakeRouting::refusing(SELECTION_DISABLED, json!({}));
    assert!(
        matches!(choose_api_key(&client(&disabled), Some("keys"), None, false, Some(api_keys())).await,
        Err(ChoiceRefusal::Refused(refusal)) if refusal.routing_code == SELECTION_DISABLED)
    );
}

#[tokio::test]
async fn apikey_pin_with_pool_or_hint_is_refused_before_routing() {
    for (pool, hint) in [(Some("keys"), None), (None, Some("key-a"))] {
        let routing = api_key_router("apikey", "key-b");
        let result = choose_api_key(&client(&routing), pool, hint, true, Some(api_keys())).await;
        assert!(
            matches!(result, Err(ChoiceRefusal::Refused(refusal)) if refusal.routing_detail.as_deref() == Some(&json!({"field":"auth.account"})))
        );
        assert!(routing.methods().is_empty());
    }
}

#[tokio::test]
async fn a_routing_answer_names_the_credential_and_the_decision() {
    let routing = FakeRouting::choosing("acct-b", "oauth:anthropic:acct-b");
    let client = client(&routing);
    let choice = choose(&client, "oauth:anthropic", false, Some(two_accounts()))
        .await
        .unwrap();
    assert_eq!(
        choice,
        AccountChoice::Routed {
            admission_valid_until_ms: None,
            service_tier_chosen: None,
            budget_hold: None,
            limits: None,
            account_id: "acct-b".into(),
            credential_id: "oauth:anthropic:acct-b".into(),
            method: AuthMethod::Oauth,
            decision: AccountDecision {
                conversation_key: Some(conversation_key(&session())),
                conversation_key_source: Some(
                    broca_records::record::ConversationKeySource::Session
                ),
                path: "routed".into(),
                admission_id: Some("run-1".into()),
                decision_id: Some("acd-7".into()),
                routed_ref: None,
                paid_credits: None,
            },
            view_digest: "vault-view-1".into(),
        }
    );
    let request = routing.requests.lock().unwrap()[0].clone();
    assert_eq!(
        request["params"],
        json!({
            "provider": "anthropic",
            "model": "claude-opus-5-5",
            "affinity_model": "claude-opus-5-5",
            "conversation_key": conversation_key(&session()),
            "caller": { "runner": "broca" },
            "admission_id": "run-1",
            "mode": "admit",
            "initial_input_bytes": 42,
            "hold_wait_max_s": 0,
            "initial_input_estimated": true,
            "candidates": {
                "view_digest": "vault-view-1",
                "accounts": [
                    { "account_id": "acct-a", "credential_id": "oauth:anthropic" },
                    { "account_id": "acct-b", "credential_id": "oauth:anthropic:acct-b" },
                ],
            },
        }),
        "only this provider's oauth rows that name an account are candidates"
    );
}

#[tokio::test]
async fn caller_affinity_changes_only_the_conversation_key_in_the_routing_body() {
    let routing = FakeRouting::choosing("acct-b", "oauth:anthropic:acct-b");
    let client = client(&routing);
    choose(&client, "oauth:anthropic", false, Some(two_accounts()))
        .await
        .unwrap();
    let legacy = routing.requests.lock().unwrap()[0]["params"].clone();
    let credential = CredentialId::parse("oauth:anthropic").unwrap();
    let choice = choose_account(
        &client,
        ChoiceInputs {
            catalog_serves: &|_: &str| true,
            account_route: None,
            pool: None,
            credential_id: None,
            service_tier: None,
            decision_id: None,
            hold_cap: Default::default(),
            conversation_key: Some("consult:42:subject:phase"),
            inherited_conversation_key: None,
            static_credential: &credential,
            caller_named_account: false,
            model: "claude-opus-5-5",
            session: &session(),
            send_id: None,
            run_id: "run-1",
            initial_input_bytes: 42,
            head_turn: false,
            warm_credential: None,
        },
        async { Some(two_accounts()) },
        tokio::time::Instant::now() + ADMISSION_BUDGET,
    )
    .await
    .unwrap();
    assert_eq!(
        choice.decision().unwrap().conversation_key_source,
        Some(broca_records::record::ConversationKeySource::Caller)
    );
    let mut expected = legacy;
    expected["conversation_key"] = json!("consult:42:subject:phase");
    assert_eq!(
        serde_json::to_vec(&routing.requests.lock().unwrap()[1]["params"]).unwrap(),
        serde_json::to_vec(&expected).unwrap()
    );
}

/// A pick broca did not offer (here another provider's credential) is a routing defect: the
/// send is refused `account_selection_refused` with reason `invalid_pick`, still transient, and one
/// ERROR names the candidate count and the picked id.
#[tokio::test]
async fn a_routing_pick_broca_did_not_offer_is_refused_and_logged_as_an_error() {
    let routing = FakeRouting::choosing("acct-c", "chatgpt:openai");
    let client = client(&routing);
    let (result, events) = broca_test_support::capture_logs(choose(
        &client,
        "oauth:anthropic",
        false,
        Some(two_accounts()),
    ))
    .await;
    let refusal = result.unwrap_err();
    assert_eq!(
        refusal,
        ChoiceRefusal::Unavailable(RoutingUnavailable::invalid_pick())
    );
    assert_eq!(
        broca_core::RunError::from(refusal).admission_error_class(),
        ErrorClass::Transient
    );
    assert_eq!(client.counters.get("invalid_pick"), 1);
    let errors: Vec<_> = events
        .iter()
        .filter(|event| event.level == tracing::Level::ERROR)
        .collect();
    assert_eq!(errors.len(), 1, "one ERROR per occurrence");
    let error = &errors[0];
    assert_eq!(
        error.message(),
        "routing picked a credential or account outside the candidates broca offered for this provider; the run is refused routing_unavailable"
    );
    assert_eq!(
        error.fields.get("credential_id").map(String::as_str),
        Some("chatgpt:openai")
    );
    assert_eq!(
        error.fields.get("candidate_count").map(String::as_str),
        Some("2")
    );
}

/// A router that repeats its first grant to every ask under the same admission id, as routing
/// does whatever the ask's candidates are, and grants the first candidate otherwise.
#[derive(Default)]
struct RepeatingRouting {
    requests: Mutex<Vec<Value>>,
    granted: Mutex<std::collections::HashMap<String, Value>>,
}

#[async_trait::async_trait]
impl RoutingTransport for RepeatingRouting {
    async fn capability(&self, name: &str) -> crate::routing_capabilities::CapabilitySupport {
        use crate::routing_capabilities::CapabilitySupport;
        if name == cortexkit_role_routing::capabilities::ACCOUNT_RELEASE {
            CapabilitySupport::Declared
        } else {
            CapabilitySupport::Unknown
        }
    }

    async fn request(&self, body: Vec<u8>) -> RoutingReply {
        let request: Value = serde_json::from_slice(&body).unwrap();
        self.requests.lock().unwrap().push(request.clone());
        let mut result = json!({});
        if request["method"] == cortexkit_role_routing::ops::ROUTE_ACCOUNT_RELEASE {
            let id = request["params"]["admission_id"].as_str().unwrap();
            result = json!(
                cortexkit_role_routing::account_release::AccountReleaseAnswer::new(id)
                    .with_state("released")
                    .with_lease_ended()
            );
        } else if request["method"] == ACCOUNT_FOR_OP {
            let params = &request["params"];
            let id = params["admission_id"].as_str().unwrap().to_owned();
            let offered = params["candidates"]["accounts"][0].clone();
            let mut granted = self.granted.lock().unwrap();
            let mut account = granted.entry(id).or_insert(offered).clone();
            account["provider"] = json!("anthropic");
            account["method"] = json!("oauth");
            result = json!({"account": account, "reason": {"decision_id": "acd-7"}});
        }
        Ok(Ok(serde_json::to_vec(&json!({ "result": result })).unwrap()))
    }
}

/// Routing granted a send an account and its answer was lost, and the account has left broca's
/// list since. The repeated grant can't be used, so the send is refused. Its admission is given
/// back once, and the next try asks under a new id and gets an account that is offered. A run
/// that started keeps its admission: nothing is given back for it.
#[tokio::test]
async fn an_unusable_grant_is_given_back_and_the_next_try_asks_afresh() {
    let routing = Arc::new(RepeatingRouting::default());
    let client = RoutingClient::new(
        Arc::clone(&routing) as Arc<dyn RoutingTransport>,
        AccountSelectionConfig::default(),
    );
    let observed = |routing: &RepeatingRouting| -> Vec<Value> {
        let requests = routing.requests.lock().unwrap();
        let reports = requests
            .iter()
            .filter(|request| request["method"] != ACCOUNT_FOR_OP);
        reports.map(|request| request["params"].clone()).collect()
    };
    // The answer to this ask is the one that was lost.
    choose(&client, "oauth:anthropic", false, Some(two_accounts()))
        .await
        .unwrap();
    let left = || listing(vec![anthropic("oauth:anthropic:acct-b", "acct-b")]);
    let invalid = ChoiceRefusal::Unavailable(RoutingUnavailable::invalid_pick());

    // A run that isn't known to be unstarted.
    let refused = choose(&client, "oauth:anthropic", false, Some(left())).await;
    assert_eq!(refused.unwrap_err(), invalid);

    let unstarted = client.for_unstarted_run();
    let refused = choose(&unstarted, "oauth:anthropic", false, Some(left())).await;
    assert_eq!(refused.unwrap_err(), invalid);
    // Another client for the same run, as each try of a send makes one.
    let chosen = choose(
        &client.for_unstarted_run(),
        "oauth:anthropic",
        false,
        Some(left()),
    )
    .await
    .unwrap();
    let AccountChoice::Routed {
        credential_id,
        decision,
        ..
    } = &chosen
    else {
        panic!("{chosen:?}");
    };
    assert_eq!(credential_id, "oauth:anthropic:acct-b");
    let id = decision.admission_id.as_deref().unwrap();
    assert!(id != "run-1" && is_of_run(id, "run-1"), "{id}");

    broca_test_support::wait_until("the unusable grant is given back", || async {
        match observed(&routing).is_empty() {
            true => Err("no report yet".to_owned()),
            false => Ok(()),
        }
    })
    .await;
    let reports = observed(&routing);
    assert_eq!(reports.len(), 1, "{reports:?}");
    assert_eq!(reports[0], json!({"admission_id": "run-1"}));
}

/// An offered credential under another account than the one routing names is not a pick broca
/// offered either.
#[tokio::test]
async fn a_pick_pairing_an_offered_credential_with_another_account_is_invalid() {
    let routing = FakeRouting::choosing("acct-a", "oauth:anthropic:acct-b");
    let client = client(&routing);
    let refusal = choose(&client, "oauth:anthropic", false, Some(two_accounts()))
        .await
        .unwrap_err();
    assert_eq!(
        refusal,
        ChoiceRefusal::Unavailable(RoutingUnavailable::invalid_pick())
    );
}

/// Provider and method come from the vault's metadata, never from the credential id. The ids
/// here would parse to other providers and methods; the metadata says anthropic/oauth, so they
/// are anthropic's candidates and routing's pick of one is used verbatim. A row whose id reads
/// as an anthropic oauth login but whose metadata says otherwise is not offered.
#[tokio::test]
async fn candidates_and_the_routed_pick_come_from_vault_metadata_not_the_id() {
    let routing = FakeRouting::choosing("acct-y", "apikey:openai:work");
    let client = client(&routing);
    let rows = listing(vec![
        anthropic("oauth:openai:personal", "acct-x"),
        anthropic("apikey:openai:work", "acct-y"),
        row(
            "oauth:anthropic:looks-right",
            Some("acct-z"),
            "openai",
            "oauth",
        ),
        row(
            "oauth:anthropic:apikey",
            Some("acct-w"),
            "anthropic",
            "apikey",
        ),
    ]);
    let choice = choose(&client, "oauth:anthropic", false, Some(rows))
        .await
        .unwrap();
    let request = routing.requests.lock().unwrap()[0].clone();
    assert_eq!(
        request["params"]["candidates"]["accounts"],
        json!([
            { "account_id": "acct-y", "credential_id": "apikey:openai:work" },
            { "account_id": "acct-x", "credential_id": "oauth:openai:personal" },
        ])
    );
    match choice {
        AccountChoice::Routed {
            credential_id,
            method,
            ..
        } => {
            assert_eq!(
                credential_id, "apikey:openai:work",
                "the vault id, verbatim"
            );
            assert_eq!(method, AuthMethod::Oauth, "the method from metadata");
        }
        other => panic!("expected a routed choice, got {other:?}"),
    }
}

#[test]
fn candidates_accept_new_provider_ids_without_parsing_credential_names() {
    let mut credential = row(
        "oauth:future-provider:work",
        Some("acct-future"),
        "future-provider",
        "oauth",
    );
    credential.provider_ids.push("another-new-provider".into());
    let rows = listing(vec![credential]);
    let candidates = Candidates::from_listing(&rows, AuthMethod::Oauth, "future-provider");
    assert!(candidates.offers_for_method(
        "acct-future:org",
        "oauth:future-provider:work",
        AuthMethod::Oauth
    ));
    assert!(
        Candidates::from_listing(&rows, AuthMethod::Oauth, "anthropic")
            .accounts
            .is_empty()
    );
}

/// Fresh listings log only sign-ins whose normalized answer is new or changed. Sharing the logger
/// across clients with different row subsets repeats nothing; non-model records and credential
/// metadata are not logged.
#[tokio::test]
async fn charge_basis_answers_log_per_sign_in_only_on_change_across_listing_subsets() {
    let mut key = row("apikey:openai:key", None, "openai", "apikey");
    key.account_id = Some("token-handle-secret-sentinel".into());
    key.email = Some("private-email-sentinel".into());
    let mut login = anthropic("oauth:anthropic:login", "account-a");
    login.charge_basis = Some("subscription_included".into());
    login.charge_basis_source = Some("plan".into());
    login.charge_basis_until_ms = Some(123);
    let mut gateway = row("gateway:company", None, "anthropic", "gateway");
    gateway.categories = vec!["llm-gateway".into()];
    gateway.charge_basis = Some("metered_api".into());
    gateway.charge_basis_source = Some("override".into());
    let mut deployment_key = row("opaque:deployment-key", None, "openai", "apikey");
    deployment_key.categories.clear();
    deployment_key.auth_method = None;
    let first = listing(vec![key, login, gateway, deployment_key]);
    let charge_basis_log = Arc::new(ChargeBasisLog::default());
    let cache = ListingCache::with_charge_basis_log(Arc::clone(&charge_basis_log));

    let (_, events) = broca_test_support::capture_logs(async {
        cache.store((*first).clone());

        // The separate model-tool vault client shares the logger but can receive a different
        // subset of rows. Its unchanged key must not re-log, and rows absent from this listing must not be treated as removed.
        charge_basis_log.observe(&listing(vec![first.credentials[0].clone()]));

        let mut unchanged = (*first).clone();
        unchanged.view = "different-view".into();
        unchanged.credentials[0].account_id = Some("a-different-secret".into());
        unchanged.credentials[0].record_version += 1;
        cache.store(unchanged);

        let mut changed = (*first).clone();
        changed.credentials[0].charge_basis = Some("metered_api".into());
        changed.credentials[0].charge_basis_source = Some("override".into());
        changed.credentials[0].charge_basis_until_ms = Some(456);
        cache.store(changed.clone());

        charge_basis_log.observe(&listing(vec![first.credentials[1].clone()]));
        cache.store(changed);
    })
    .await;

    let lines: Vec<_> = events
        .iter()
        .filter(|event| {
            event.target == "accounts"
                && event.level == tracing::Level::INFO
                && event.message() == "vault charge basis answer"
        })
        .collect();
    let answers: Vec<(&str, &str, &str, Option<&str>, &str)> = lines
        .iter()
        .map(|event| {
            (
                event.fields["credential_id"].as_str(),
                event.fields["basis"].as_str(),
                event.fields["source"].as_str(),
                event.fields.get("until_ms").map(String::as_str),
                event.message(),
            )
        })
        .collect();
    assert_eq!(
        answers,
        [
            (
                "apikey:openai:key",
                "unknown",
                "unknown",
                None,
                "vault charge basis answer"
            ),
            (
                "gateway:company",
                "metered_api",
                "override",
                None,
                "vault charge basis answer"
            ),
            (
                "oauth:anthropic:login",
                "subscription_included",
                "plan",
                Some("123"),
                "vault charge basis answer"
            ),
            (
                "apikey:openai:key",
                "metered_api",
                "override",
                Some("456"),
                "vault charge basis answer"
            ),
        ]
    );
    // The message plus the id, basis, source and, only when the vault gave one, the end time.
    assert!(lines
        .iter()
        .all(|event| event.fields.len() == 4 + usize::from(event.fields.contains_key("until_ms"))));
    let captured = format!("{events:?}");
    assert!(!captured.contains("token-handle-secret-sentinel"));
    assert!(!captured.contains("private-email-sentinel"));
    assert!(!captured.contains("a-different-secret"));
}

/// A listed credential missing `provider_ids` or `auth_method` is never offered: it is not
/// guessed from its id. Each is warned about once (naming only the id and the missing field)
/// for as long as it stays unmapped, not once per admission, and counted; one that gains its
/// metadata leaves the count.
#[tokio::test]
async fn an_unmapped_credential_is_never_offered_warned_once_and_counted() {
    let mut no_providers = anthropic("oauth:anthropic:acct-c", "acct-c");
    no_providers.provider_ids.clear();
    let mut no_method = anthropic("oauth:anthropic:acct-d", "acct-d");
    no_method.auth_method = None;
    let rows = listing(vec![
        anthropic("oauth:anthropic", "acct-a"),
        anthropic("oauth:anthropic:acct-b", "acct-b"),
        no_providers.clone(),
        no_method,
    ]);
    let cache = ListingCache::default();
    let (_, events) = broca_test_support::capture_logs(async {
        for _ in 0..3 {
            cache.store((*rows).clone());
        }
    })
    .await;
    assert_eq!(cache.unmapped().count(), 2);
    let warnings: Vec<_> = events
        .iter()
        .filter(|event| event.level == tracing::Level::WARN)
        .collect();
    assert_eq!(warnings.len(), 2, "{warnings:?}");
    assert!(warnings.iter().all(|event| {
        event.message()
            == "vault credential has incomplete metadata, so it is never offered for account selection until the vault lists it with both"
    }));
    assert!(warnings.iter().any(|event| {
        event.fields.get("credential_id").map(String::as_str) == Some("oauth:anthropic:acct-c")
            && event.fields.get("missing").map(String::as_str) == Some("provider_ids")
    }));
    assert!(warnings.iter().any(|event| {
        event.fields.get("credential_id").map(String::as_str) == Some("oauth:anthropic:acct-d")
            && event.fields.get("missing").map(String::as_str) == Some("auth_method")
    }));

    let routing = FakeRouting::choosing("acct-b", "oauth:anthropic:acct-b");
    let client = client(&routing);
    choose(&client, "oauth:anthropic", false, Some(rows.clone()))
        .await
        .unwrap();
    assert_eq!(
        routing.requests.lock().unwrap()[0]["params"]["candidates"]["accounts"],
        json!([
            { "account_id": "acct-a", "credential_id": "oauth:anthropic" },
            { "account_id": "acct-b", "credential_id": "oauth:anthropic:acct-b" },
        ]),
        "unmapped credentials are not routed"
    );

    // Routing picking an unmapped credential anyway is a pick broca did not offer.
    let routing = FakeRouting::choosing("acct-c", "oauth:anthropic:acct-c");
    let client = self::client(&routing);
    assert_eq!(
        choose(&client, "oauth:anthropic", false, Some(rows.clone()))
            .await
            .unwrap_err(),
        ChoiceRefusal::Unavailable(RoutingUnavailable::invalid_pick())
    );

    let mut fixed = (*rows).clone();
    fixed.credentials[2].provider_ids = vec!["anthropic".into()];
    cache.store(fixed);
    assert_eq!(cache.unmapped().count(), 1);
}

/// A non-model record that broca's exact grant lists, such as the session store's
/// deployment key, has no category, no auth_method and no provider ids. It is not a model
/// credential, so it is neither warned about nor counted as unmapped, and never offered.
#[tokio::test]
async fn an_uncategorized_exact_grant_record_is_not_judged_for_routing_metadata() {
    let mut deployment_key = anthropic("opaque:broca-deployment:1", "unused");
    deployment_key.categories.clear();
    deployment_key.credential_type = "unknown".into();
    deployment_key.serves.clear();
    deployment_key.refresh_adapter = None;
    deployment_key.account_id = None;
    deployment_key.provider_ids.clear();
    deployment_key.auth_method = None;
    let mut model_without_method = anthropic("oauth:anthropic:acct-d", "acct-d");
    model_without_method.auth_method = None;
    let rows = listing(vec![
        anthropic("oauth:anthropic", "acct-a"),
        deployment_key,
        model_without_method,
    ]);
    let cache = ListingCache::default();
    let (_, events) = broca_test_support::capture_logs(async {
        cache.store((*rows).clone());
    })
    .await;
    let unmapped: Vec<_> = cache.unmapped().snapshot().into_keys().collect();
    assert_eq!(
        unmapped,
        ["oauth:anthropic:acct-d"],
        "only the model credential is judged"
    );
    let warnings: Vec<_> = events
        .iter()
        .filter(|event| event.level == tracing::Level::WARN)
        .collect();
    assert!(
        warnings
            .iter()
            .all(|event| !format!("{:?}", event.fields).contains("opaque:broca-deployment:1")),
        "{warnings:?}"
    );
    assert_eq!(
        Candidates::from_listing(&rows, AuthMethod::Oauth, "anthropic").accounts,
        [Candidate {
            account_id: "acct-a".into(),
            credential_id: "oauth:anthropic".into()
        }]
    );
    assert!(Candidates::api_keys(&rows, "anthropic", &|_| true)
        .accounts
        .is_empty());
}

/// `health.check` reports the unmapped count inside the account-selection block.
#[test]
fn health_reports_the_unmapped_count_in_the_account_block() {
    let routing = FakeRouting::refusing(SELECTION_DISABLED, json!({}));
    let client = client(&routing);
    let cache = ListingCache::default();
    let mut unmapped = anthropic("oauth:anthropic:acct-c", "acct-c");
    unmapped.auth_method = None;
    cache.store((*listing(vec![anthropic("oauth:anthropic", "acct-a"), unmapped])).clone());
    publish_counters(client.counters());
    publish_unmapped(cache.unmapped());
    let metrics = published_metrics();
    assert_eq!(metrics["unmapped_credentials"], 1);
    assert_eq!(metrics["routed"], 0, "the counters stay in the same block");
}

#[tokio::test]
async fn two_admissions_of_the_same_send_send_the_same_admission_id() {
    let mut bodies = Vec::new();
    for _ in 0..2 {
        let routing = FakeRouting::choosing("acct-a", "oauth:anthropic");
        let client = client(&routing);
        choose(&client, "oauth:anthropic", false, Some(two_accounts()))
            .await
            .unwrap();
        bodies.push(routing.requests.lock().unwrap()[0].clone());
    }
    assert_eq!(bodies[0]["params"]["admission_id"], "run-1");
    assert_eq!(
        serde_json::to_vec(&bodies[0]).unwrap(),
        serde_json::to_vec(&bodies[1]).unwrap(),
        "a retry of the same send must present the same admission, byte for byte"
    );
}

/// An admission's error frame the daemon wrote (the routing target warming, gone or timed out,
/// or no single routing provider listed) says routing wasn't reached: the send is refused
/// for the moment, never as a routing refusal under the daemon's code.
#[tokio::test]
async fn an_admission_error_frame_routing_did_not_write_is_unreachable() {
    for code in [
        "target_unavailable",
        "module_warming",
        "unknown_module",
        "routing_unavailable",
    ] {
        let routing = FakeRouting::refusing(code, json!({}));
        let client = client(&routing);
        let refusal = choose(&client, "oauth:anthropic", false, Some(two_accounts()))
            .await
            .unwrap_err();
        assert_eq!(
            refusal,
            ChoiceRefusal::Unavailable(RoutingUnavailable::unreachable()),
            "{code}"
        );
        assert_eq!(client.counters.get("unreachable"), 1, "{code}");
    }
}

#[tokio::test]
async fn undeclared_disabled_and_unsupported_codes_are_refusals_not_fallbacks() {
    for code in ["disabled", "unsupported"] {
        let routing = FakeRouting::refusing(code, json!({}));
        let client = client(&routing);
        let ChoiceRefusal::Refused(refusal) =
            choose(&client, "oauth:anthropic", false, Some(two_accounts()))
                .await
                .unwrap_err()
        else {
            panic!("routing answered a refusal")
        };
        assert_eq!(refusal.routing_code, code);
        // Codes broca does not know are final: a refusal, never a fallback and never a wait.
        assert_eq!(refusal.class, ErrorClass::Permanent);
        assert_eq!(client.counters.get("disabled"), 0);
    }
}

#[tokio::test]
async fn account_selection_unsupported_is_refused_permanent_with_its_code_and_detail() {
    assert_eq!(
        refusal_for("account_selection_unsupported").await,
        permanent("account_selection_unsupported")
    );
}

#[tokio::test]
async fn auth_required_admits_for_a_fresh_login() {
    let routing = FakeRouting::refusing(AUTH_REQUIRED, json!({ "decision_id": "acd-9" }));
    let client = client(&routing);
    let choice = choose(&client, "oauth:anthropic", false, Some(two_accounts()))
        .await
        .unwrap();
    assert_eq!(
        choice,
        AccountChoice::AuthRequired(AccountDecision {
            conversation_key: Some(conversation_key(&session())),
            conversation_key_source: Some(broca_records::record::ConversationKeySource::Session),
            path: "auth_required".into(),
            admission_id: None,
            decision_id: Some("acd-9".into()),
            routed_ref: None,
            paid_credits: None,
        })
    );
}

async fn refusal_for(code: &str) -> AccountSelectionRefusal {
    let routing = FakeRouting::refusing(
        code,
        json!({ "code": code, "retry_after_s": 1260, "decision_id": "acd-3", "exclusions": [] }),
    );
    let client = client(&routing);
    let refusal = choose(&client, "oauth:anthropic", false, Some(two_accounts()))
        .await
        .expect_err("refused");
    assert_eq!(routing.methods(), vec![ACCOUNT_FOR_OP], "asked once");
    assert_eq!(client.counters.get(&format!("refused.{code}")), 1);
    match refusal {
        ChoiceRefusal::Refused(refusal) => refusal,
        other => panic!("expected routing's refusal, got {other:?}"),
    }
}

#[tokio::test]
async fn a_spending_refusal_does_not_log_the_saved_request_or_an_echo() {
    let routing=FakeRouting::answering(Ok(Err(serde_json::to_vec(&json!({
        "code":SPEND_LIMIT_REACHED,"message":"example-echo-message",
        "detail":{"decision_id":conversation_key(&session()), "private":"example-echo-detail",
            "limit":{"scope":"overall", "period":"day", "limit_nanos":20, "spent_nanos":19, "resets_at_ms":30}}
    })).unwrap())));
    let client = client(&routing);
    let (result, events) = broca_test_support::capture_logs(choose(
        &client,
        "apikey:anthropic",
        false,
        Some(two_accounts()),
    ))
    .await;
    assert!(
        matches!(result,Err(ChoiceRefusal::Refused(r)) if r.routing_code == SPEND_LIMIT_REACHED)
    );
    assert_eq!(routing.methods(), [ACCOUNT_FOR_OP]);
    let key = conversation_key(&session());
    assert_eq!(
        routing.requests.lock().unwrap()[0]["params"]["conversation_key"],
        key
    );
    assert!(events.iter().any(|e| e.target == "routing"
        && e.fields
            .get("routing_code")
            .is_some_and(|v| v == SPEND_LIMIT_REACHED)));
    let logs = format!("{events:?}");
    assert!(
        !logs.contains(&key),
        "the conversation key appeared in the refusal log"
    );
    assert!(!logs.contains("example-echo-message"));
    assert!(!logs.contains("example-echo-detail"));
}

#[tokio::test]
async fn a_spending_refusal_keeps_the_limit_but_never_forwards_a_request_echo() {
    let limit = json!({"scope":"overall", "period":"day", "limit_nanos":20,
        "spent_nanos":19, "resets_at_ms":30});
    let valid = json!({"limit":limit,"card_id":"fixture-card"});
    let without_card = json!({"limit":limit});
    let mut reserved = valid.clone();
    reserved["limit"]["held_nanos"] = json!(17);
    let mut future = reserved.clone();
    future["limit"]["later_member"] = json!(1);
    future["later_member"] = json!(1);
    future["causes"] = json!([{"code":"future_reason","detail":"echoed-question"}]);
    let mut impossible = reserved.clone();
    impossible["limit"]["held_nanos"] = json!(20);
    let mut nested = valid.clone();
    nested["limit"]["extra"] = json!("echoed-question");
    for (detail, expected) in [
        (valid.clone(), Some(&valid)),
        (future, Some(&reserved)),
        (impossible, None),
        (
            json!({"limit":limit,"decision_id":"echoed-question"}),
            Some(&without_card),
        ),
        (
            json!({"limit":limit,"params":{"pool":"echoed-question"}}),
            Some(&without_card),
        ),
        (json!({"params":{"pool":"echoed-question"}}), None),
        (json!({"limit":{"scope":"overall"}}), None),
        (json!({"limit":limit,"card_id":1}), None),
        (
            json!({"limit":["overall",null,"day",20,19,17,30,null]}),
            None,
        ),
        (nested, Some(&valid)),
    ] {
        let routing = FakeRouting::refusing(SPEND_LIMIT_REACHED, detail);
        let client = client(&routing);
        let (choice, events) = broca_test_support::capture_logs(choose(
            &client,
            "apikey:anthropic",
            false,
            Some(two_accounts()),
        ))
        .await;
        let Err(ChoiceRefusal::Refused(r)) = choice else {
            panic!("expected a refusal")
        };
        let requests = routing.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        let admission_id = requests[0]["params"]["admission_id"].as_str().unwrap();
        assert!(!admission_id.is_empty());
        let warnings: Vec<_> = events
            .iter()
            .filter(|event| {
                event.level == tracing::Level::WARN
                    && event.message() == "routing returned invalid spending limit details"
            })
            .collect();
        assert_eq!(warnings.len(), usize::from(expected.is_none()));
        if expected.is_none() {
            assert_eq!(warnings[0].fields["admission_id"], admission_id);
        }
        assert!(!format!("{events:?}").contains("echoed-question"));
        assert_eq!(r.routing_code, SPEND_LIMIT_REACHED);
        assert_eq!(r.class, ErrorClass::Transient);
        assert!(!format!("{r:?}").contains("echoed-question"));
        assert_eq!(r.routing_detail.as_deref(), expected);
        assert_eq!(r.decision_id, None);
        let wire = broca_wire::AccountSelectionRefused::new(
            r.routing_code,
            r.class,
            r.retry_after_s,
            r.decision_id,
        )
        .with_routing_detail(r.routing_detail, r.resets_at_ms);
        assert!(!serde_json::to_string(&wire)
            .unwrap()
            .contains("echoed-question"));
    }
}

#[tokio::test]
async fn ordinary_refusal_diagnostics_name_known_causes_but_not_private_values() {
    let key = conversation_key(&session());
    for (code, detail, expected) in [
        (
            "invalid_request",
            json!({"field":"conversation_key"}),
            Some("conversation_key"),
        ),
        ("invalid_request", json!({"field":key}), None),
        (
            "no_route",
            json!({"reason":"concurrency_full"}),
            Some("concurrency_full"),
        ),
        ("no_route", json!({"reason":key}), None),
        (
            "account_unservable",
            json!({"reason":"candidates_disjoint","offered_credential_ids":["example-private-login"]}),
            Some("candidates_disjoint"),
        ),
        ("account_unservable", json!({"reason":key}), None),
    ] {
        let routing = FakeRouting::refusing(code, detail.clone());
        let client = client(&routing);
        let (choice, events) = broca_test_support::capture_logs(choose(
            &client,
            "apikey:anthropic",
            false,
            Some(two_accounts()),
        ))
        .await;
        let Err(ChoiceRefusal::Refused(r)) = choice else {
            panic!("expected a refusal")
        };
        assert_eq!(r.routing_detail.as_deref(), Some(&detail));
        assert_eq!(
            routing.requests.lock().unwrap()[0]["params"]["conversation_key"],
            key
        );
        let event = events
            .iter()
            .find(|e| e.message().starts_with("route.account_for round trip"))
            .unwrap();
        assert_eq!(
            event.fields.get("refusal_hint").map(String::as_str),
            expected
        );
        let logs = format!("{events:?}");
        assert!(!logs.contains(&key) && !logs.contains("example-private-login"));
    }
}

#[tokio::test]
async fn refusal_log_names_send_and_routing_decision() {
    let routing = FakeRouting::refusing(
        "account_hold",
        json!({
            "code": "account_hold",
            "retry_after_s": 1260,
            "decision_id": "acd-refused",
            "exclusions": [],
        }),
    );
    let client = client(&routing);
    let credential = CredentialId::parse("oauth:anthropic").unwrap();
    let session = session();
    let (result, events) = broca_test_support::capture_logs(choose_account(
        &client,
        ChoiceInputs {
            catalog_serves: &|_: &str| true,
            account_route: None,
            pool: None,
            credential_id: None,
            service_tier: None,
            decision_id: None,
            hold_cap: Default::default(),
            conversation_key: None,
            inherited_conversation_key: None,
            static_credential: &credential,
            caller_named_account: false,
            model: "claude-opus-5-5",
            session: &session,
            send_id: Some("send-refused"),
            run_id: "run-refused",
            initial_input_bytes: 42,
            head_turn: false,
            warm_credential: None,
        },
        async { Some(two_accounts()) },
        tokio::time::Instant::now() + ADMISSION_BUDGET,
    ))
    .await;

    let ChoiceRefusal::Refused(refusal) = result.expect_err("routing refusal passes through")
    else {
        panic!("expected routing's refusal")
    };
    assert_eq!(refusal.routing_code, "account_hold");
    assert_eq!(refusal.class, ErrorClass::Transient);
    assert_eq!(refusal.retry_after_s, Some(1260));
    assert_eq!(refusal.decision_id.as_deref(), Some("acd-refused"));
    let event = events
        .iter()
        .find(|event| event.target == "routing" && event.level == tracing::Level::WARN)
        .expect("routing refusal warning");
    assert_eq!(
        event.fields.get("send_id").map(String::as_str),
        Some("send-refused")
    );
    assert_eq!(
        event.fields.get("decision_id").map(String::as_str),
        Some("acd-refused")
    );
    let key = conversation_key(&session);
    let requests = routing.requests.lock().unwrap();
    let params = &requests[0]["params"];
    assert_eq!(params["conversation_key"], key);
    assert!(!params["candidates"]["accounts"]
        .as_array()
        .unwrap()
        .is_empty());
    assert!(
        !event.fields.contains_key("params"),
        "the diagnostic must not dump the routing request"
    );
    assert!(!format!("{events:?}").contains(&key));
}

fn transient(code: &str) -> AccountSelectionRefusal {
    AccountSelectionRefusal {
        routing_code: code.into(),
        retry_after_s: Some(1260),
        resets_at_ms: None,
        routing_detail: Some(Box::new(json!({
            "code": code, "retry_after_s": 1260, "decision_id": "acd-3", "exclusions": []
        }))),
        decision_id: Some("acd-3".into()),
        class: ErrorClass::Transient,
    }
}

fn permanent(code: &str) -> AccountSelectionRefusal {
    AccountSelectionRefusal {
        class: ErrorClass::Permanent,
        ..transient(code)
    }
}

#[tokio::test]
async fn account_hold_is_refused_transient() {
    let before = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let refusal = refusal_for("account_hold").await;
    let after = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let reset = refusal.resets_at_ms.expect("legacy hold has an end time");
    assert!((before + 1_260_000..=after + 1_260_000).contains(&reset));
    assert_eq!(
        refusal,
        AccountSelectionRefusal {
            resets_at_ms: Some(reset),
            ..transient("account_hold")
        }
    );
}

#[tokio::test]
async fn account_pool_exhausted_is_refused_not_a_fallback() {
    assert_eq!(
        refusal_for("account_pool_exhausted").await,
        transient("account_pool_exhausted")
    );
}

#[tokio::test]
async fn account_pool_reserve_limited_is_refused_transient() {
    assert_eq!(
        refusal_for("account_pool_reserve_limited").await,
        transient("account_pool_reserve_limited")
    );
}

#[tokio::test]
async fn outage_no_eligible_account_is_an_account_limit_not_unreachable() {
    let now_ms = || {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
    };
    let deadline = 4_000_000_000_000_u64;
    let detail = json!({
        "code": "no_eligible_account", "retry_after_s": 1260,
        "reset_at_ms": deadline, "decision_id": "acd-reserve",
        "exclusions": [{"account_id": "acct-a", "reason": "weekly_reserve"}],
    });
    let routing = FakeRouting::refusing("no_eligible_account", detail.clone());
    let client = client(&routing);
    let before = now_ms();
    let (result, events) = broca_test_support::capture_logs(choose(
        &client,
        "oauth:anthropic",
        false,
        Some(two_accounts()),
    ))
    .await;
    let after = now_ms();
    let ChoiceRefusal::Refused(refusal) = result.unwrap_err() else {
        panic!("routing answered, so it is not unavailable")
    };
    let body = broca_wire::AccountSelectionRefused::new(
        refusal.routing_code,
        refusal.class,
        refusal.retry_after_s,
        refusal.decision_id,
    )
    .with_routing_detail(refusal.routing_detail, refusal.resets_at_ms);
    let wire = serde_json::to_value(body).unwrap();
    assert_eq!(wire["code"], "account_limit_exhausted");
    assert_eq!(wire["detail"]["provider_code"], "account_limit_exhausted");
    assert_eq!(wire["detail"]["class"], "transient");
    assert_eq!(wire["detail"]["routing_code"], "no_eligible_account");
    assert_eq!(wire["detail"]["routing_detail"], detail);
    assert_eq!(
        wire["detail"]["routing_detail"]["reset_at_ms"],
        4_000_000_000_000_u64
    );
    assert!(wire["detail"].get("resets_at_ms").is_none());
    let wait = wire["detail"]["retry_after_s"].as_u64().unwrap();
    assert!((deadline.saturating_sub(after).div_ceil(1000)
        ..=deadline.saturating_sub(before).div_ceil(1000))
        .contains(&wait));
    assert_eq!(wire["detail"]["retry_after_secs"], wait as f64);
    assert!(!wire.to_string().contains("unreachable"));
    assert!(!wire.to_string().contains("could not be reached"));
    assert!(
        events.iter().any(|event| {
            event.message() == "route.account_for round trip"
                && event.fields.get("outcome").map(String::as_str) == Some("no_eligible_account")
        }),
        "round-trip outcome names routing's code: {events:?}"
    );
    assert!(events
        .iter()
        .all(|event| !event.message().contains("unreachable")));
    assert_eq!(client.counters.get("unreachable"), 0);
}

/// A routing code broca does not know is final until broca learns it: permanent, kept verbatim,
/// and sent with the outer code `account_selection_final`, never a wait.
#[tokio::test]
async fn an_unknown_routing_refusal_is_final_and_preserved() {
    assert_eq!(
        refusal_for("new_routing_refusal").await,
        permanent("new_routing_refusal")
    );
    assert_eq!(
        refusal_for("route_state_unavailable").await,
        permanent("route_state_unavailable")
    );
    let body = broca_wire::AccountSelectionRefused::new(
        "route_state_unavailable".into(),
        classify_refusal("route_state_unavailable"),
        None,
        None,
    );
    assert_eq!(body.code, broca_wire::ACCOUNT_SELECTION_FINAL);
    assert_eq!(body.detail.provider_code, None);
}

#[test]
fn published_and_deployed_refusal_classes_are_mapped_by_name() {
    for code in [
        "account_hold",
        "account_pool_exhausted",
        "account_pool_reserve_limited",
        "account_quota_unknown",
        "account_selection_unavailable",
        "routing_not_ready",
        "pin_generation_conflict",
        "no_eligible_account",
        "store_error",
        "internal_error",
    ] {
        assert_eq!(classify_refusal(code), ErrorClass::Transient, "{code}");
    }
    for code in [
        "invalid_request",
        "unknown_decision",
        "admission_conflict",
        "account_unservable",
        "unscoped_caller",
        "account_not_authorized",
        "account_selection_unsupported",
        // A code broca does not know is final until broca learns it.
        "future_code",
    ] {
        assert_eq!(classify_refusal(code), ErrorClass::Permanent, "{code}");
    }
    assert_eq!(classify_refusal(AUTH_REQUIRED), ErrorClass::Auth);
    let outcome = classify_account_for_reply(Err(serde_json::to_vec(&json!({
        "code": SELECTION_DISABLED,
        "message": "account selection is switched off",
        "detail": { "decision_id": "acd-off" },
    }))
    .unwrap()));
    assert_eq!(outcome.kind(), SELECTION_DISABLED);
    assert_eq!(
        outcome,
        AccountForOutcome::SelectionDisabled {
            decision_id: Some("acd-off".into())
        }
    );
}

/// Routing's `no_route` is final, except when every route was full of running admissions
/// (`concurrency_full`): that is a wait, timed by its `reset_at_ms`, and keeps routing's detail.
#[test]
fn a_concurrency_full_refusal_waits_and_any_other_no_route_is_final() {
    let refused = |detail: Value| {
        let outcome = classify_account_for_reply_at(
            Err(serde_json::to_vec(&json!({
                "code": "no_route", "message": "no route", "detail": detail,
            }))
            .unwrap()),
            NOW as u64,
        );
        let AccountForOutcome::Refused(refusal) = outcome else {
            panic!("expected a refusal, got {outcome:?}")
        };
        refusal
    };
    let full = refused(json!({"reason": "concurrency_full", "reset_at_ms": NOW as u64 + 30_000}));
    assert_eq!(full.class, ErrorClass::Transient);
    assert_eq!(full.routing_code, "no_route");
    assert_eq!(full.resets_at_ms, Some(NOW as u64 + 30_000));
    assert_eq!(full.retry_after_s, Some(30));
    assert_eq!(
        full.routing_detail
            .as_deref()
            .map(|detail| &detail["reason"]),
        Some(&json!("concurrency_full"))
    );
    assert_eq!(
        broca_wire::AccountSelectionRefused::new("no_route".into(), full.class, None, None).code,
        broca_wire::ACCOUNT_SELECTION_REFUSED
    );
    for detail in [
        json!({"reason": "no_available_model"}),
        json!({}),
        Value::Null,
    ] {
        assert_eq!(
            refused(detail.clone()).class,
            ErrorClass::Permanent,
            "{detail}"
        );
    }
}

fn assert_hold_timing(detail: Value, reset: Option<u64>, wait: Option<u64>) {
    let outcome = classify_account_for_reply_at(
        Err(serde_json::to_vec(&json!({
            "code": "account_hold", "message": "held", "detail": detail,
        }))
        .unwrap()),
        NOW as u64,
    );
    let AccountForOutcome::Refused(refusal) = outcome else {
        panic!("expected a hold")
    };
    assert_eq!(refusal.resets_at_ms, reset);
    assert_eq!(refusal.retry_after_s, wait);
    assert_eq!(refusal.class, ErrorClass::Transient);
    let body = broca_wire::AccountSelectionRefused::new(
        refusal.routing_code,
        refusal.class,
        refusal.retry_after_s,
        refusal.decision_id,
    )
    .with_routing_detail(refusal.routing_detail.clone(), refusal.resets_at_ms);
    assert_eq!(body.code, "account_limit_exhausted");
    assert_eq!(body.detail.resets_at_ms, None);
    assert_eq!(body.detail.retry_after_s, wait);
    assert_eq!(body.detail.routing_detail.as_deref(), Some(&detail));
    assert_eq!(body.detail.retry_after_secs, wait.map(|s| s as f64));
    assert_eq!(*refusal.routing_detail.unwrap(), detail);
}

#[test]
fn account_hold_until_ms_takes_precedence_over_legacy_retry() {
    assert_hold_timing(
        json!({"until_ms": 0, "retry_after_s": 60}),
        Some(0),
        Some(0),
    );
    assert_hold_timing(
        json!({"until_ms": NOW + 60_001, "retry_after_s": 900, "reset_at": "not a date"}),
        Some(NOW as u64 + 60_001),
        Some(61),
    );
}

#[test]
fn account_hold_legacy_retry_seconds_are_used_without_parsing_reset_at() {
    assert_hold_timing(
        json!({"retry_after_s": 60, "reset_at": "2026-10-28T12:00:00Z"}),
        Some(NOW as u64 + 60_000),
        Some(60),
    );
    assert_hold_timing(
        json!({"retry_after_s": 60, "reset_at": "not a date"}),
        Some(NOW as u64 + 60_000),
        Some(60),
    );
}

#[test]
fn account_hold_legacy_retry_without_reset_at_has_an_end_time() {
    assert_hold_timing(
        json!({"retry_after_s": 60}),
        Some(NOW as u64 + 60_000),
        Some(60),
    );
    assert_hold_timing(json!({"retry_after_s": 0}), Some(NOW as u64), Some(0));
}

#[test]
fn account_hold_legacy_retry_saturates_without_overflow() {
    assert_hold_timing(
        json!({"retry_after_s": u64::MAX}),
        Some(u64::MAX),
        Some((u64::MAX - NOW as u64).div_ceil(1000)),
    );
}

#[test]
fn account_hold_without_timing_remains_an_untimed_account_limit() {
    assert_hold_timing(json!({}), None, None);
    assert_hold_timing(json!({"reset_at": "2026-10-28T12:00:00Z"}), None, None);
}

/// A relative hint can include an extra minute that the router did not put in
/// its recheck deadline. Convert the deadline once, when we receive the reply.
#[test]
fn pool_rechecks_use_the_deadline_even_when_the_legacy_delay_differs() {
    let now = NOW as u64;
    for (detail, wait) in [
        (
            json!({"reset_at_ms":now+90_000,"retry_after_s":150}),
            Some(90),
        ),
        (
            json!({"reset_at_ms":now+120_000,"retry_after_s":180}),
            Some(120),
        ),
        (
            json!({"reset_at_ms":now+120_001,"retry_after_s":181}),
            Some(121),
        ),
        (
            json!({"reset_at_ms":now+120_001,"retry_after_s":30}),
            Some(121),
        ),
        (
            json!({"reset_at_ms":now+1,"retry_after_ms":90_000}),
            Some(1),
        ),
        (json!({"reset_at_ms":now-1,"retry_after_s":60}), Some(0)),
        (json!({"retry_after_s":180}), Some(180)),
        (json!({"retry_after_ms":1001}), Some(2)),
        (json!({}), None),
    ] {
        for code in ["account_pool_exhausted", "account_pool_reserve_limited"] {
            let reply = json!({"code":code, "detail":detail});
            let AccountForOutcome::Refused(refusal) =
                classify_account_for_reply_at(Err(serde_json::to_vec(&reply).unwrap()), now)
            else {
                panic!("expected a refusal for {reply}")
            };
            assert_eq!(refusal.retry_after_s, wait, "{reply}");
            assert_eq!(refusal.resets_at_ms, detail["reset_at_ms"].as_u64());
            assert_eq!(refusal.routing_detail.as_deref(), Some(&detail));
        }
    }
}

#[test]
fn a_reset_time_without_a_wait_produces_a_retry_hint() {
    let reset = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
        + 60_000;
    for (code, field) in [
        ("account_pool_exhausted", "reset_at_ms"),
        ("account_hold", "until_ms"),
        ("account_quota_unknown", "reset_at_ms"),
        ("account_pool_reserve_limited", "reset_at_ms"),
    ] {
        let outcome = classify_account_for_reply(Err(serde_json::to_vec(&json!({
            "code": code, "message": "account limited", "detail": {field: reset}
        }))
        .unwrap()));
        let AccountForOutcome::Refused(refusal) = outcome else {
            panic!("expected refusal")
        };
        assert_eq!(refusal.resets_at_ms, Some(reset));
        assert!(matches!(refusal.retry_after_s, Some(59..=60)));
        let body = broca_wire::AccountSelectionRefused::new(
            refusal.routing_code,
            refusal.class,
            refusal.retry_after_s,
            refusal.decision_id,
        )
        .with_routing_detail(refusal.routing_detail, refusal.resets_at_ms);
        assert_eq!(body.code, "account_limit_exhausted");
        assert_eq!(body.detail.resets_at_ms, None);
        assert_eq!(body.detail.routing_detail.unwrap()[field], reset);
        assert_eq!(body.detail.retry_after_s, refusal.retry_after_s);
        assert_eq!(
            body.detail.retry_after_secs,
            refusal.retry_after_s.map(|seconds| seconds as f64)
        );
    }
}

#[tokio::test]
async fn account_quota_unknown_is_refused_transient() {
    assert_eq!(
        refusal_for("account_quota_unknown").await,
        transient("account_quota_unknown")
    );
}

#[tokio::test]
async fn account_selection_unavailable_is_refused_transient_not_a_fallback() {
    assert_eq!(
        refusal_for("account_selection_unavailable").await,
        transient("account_selection_unavailable")
    );
}

/// Routing answers this while it starts, and on a new computer until its first model list is there.
#[test]
fn a_routing_that_is_not_ready_is_asked_again_after_its_pause() {
    let body =
        br#"{"code":"routing_not_ready","message":"loading","detail":{"retry_after_ms":1500}}"#;
    let AccountForOutcome::Refused(refusal) = classify_account_for_reply(Err(body.to_vec())) else {
        panic!("a refusal by name");
    };
    assert_eq!(refusal.class, ErrorClass::Transient);
    assert_eq!(refusal.retry_after_s, Some(2));
}

#[tokio::test]
async fn account_not_authorized_is_refused_permanent_with_its_code_and_detail() {
    assert_eq!(
        refusal_for("account_not_authorized").await,
        permanent("account_not_authorized")
    );
}

#[tokio::test]
async fn admission_conflict_is_refused_permanent() {
    assert_eq!(
        refusal_for("admission_conflict").await,
        permanent("admission_conflict")
    );
}

#[tokio::test]
async fn invalid_request_is_refused_permanent() {
    assert_eq!(
        refusal_for("invalid_request").await,
        permanent("invalid_request")
    );
}

#[test]
fn a_refusal_without_a_wait_or_decision_copies_their_absence() {
    let outcome = classify_account_for_reply(Err(
        br#"{"code":"invalid_request","message":"m","detail":{"code":"invalid_request","retry_after_s":null,"decision_id":null,"exclusions":[]}}"#.to_vec(),
    ));
    assert_eq!(
        outcome,
        AccountForOutcome::Refused(AccountSelectionRefusal {
            routing_code: "invalid_request".into(),
            retry_after_s: None,
            resets_at_ms: None,
            routing_detail: Some(Box::new(json!({
                "code": "invalid_request", "retry_after_s": null,
                "decision_id": null, "exclusions": []
            }))),
            decision_id: None,
            class: ErrorClass::Permanent,
        })
    );
}

// ---- configuration --------------------------------------------------------------------------

/// There is no switch that bypasses routing. The removed `legacy_static` key, on or off, is
/// refused by the strict loader like any unknown key, so a leftover setting fails the load
/// loudly instead of being silently ignored.
#[test]
fn the_removed_break_glass_and_any_unknown_key_are_refused() {
    assert_eq!(
        AccountSelectionConfig::parse("{}").unwrap(),
        AccountSelectionConfig::default()
    );
    let named = AccountSelectionConfig::parse(
        r#"{ // a routing module of its own
            "account_selection": { "routing_module": "routing-b", },
            "providers": {} }"#,
    )
    .unwrap();
    assert_eq!(named.routing_module.as_deref(), Some("routing-b"));
    for leftover in [
        r#"{"account_selection":{"legacy_static":true}}"#,
        r#"{"account_selection":{"legacy_static":false,"routing_module":"routing-b"}}"#,
    ] {
        let error = AccountSelectionConfig::parse(leftover).unwrap_err();
        assert!(error.contains("unknown field `legacy_static`"), "{error}");
    }
    let error = AccountSelectionConfig::parse(r#"{"account_selection":{"legacy_statc":true}}"#)
        .unwrap_err();
    assert!(error.contains("unknown field"), "{error}");
}

#[test]
fn routing_config_preserves_explicit_ids_including_the_legacy_default() {
    for text in ["{}", r#"{"account_selection":{}}"#] {
        let config = AccountSelectionConfig::parse(text).unwrap();
        assert_eq!(
            config.routing_module, None,
            "the default is discovered, not named"
        );
    }
    for id in ["prefrontal-routing", "striatum", "routing-b", " routing-b "] {
        let config = AccountSelectionConfig::parse(
            &json!({"account_selection":{"routing_module":id}}).to_string(),
        )
        .unwrap();
        assert_eq!(config.routing_module.as_deref(), Some(id));
    }
}

// ---- report bodies --------------------------------------------------------------------------

fn attempt(http_status: Option<u16>, mut observation: AttemptAccountObservation) -> ModelAttempt {
    observation.failure_received_at_ms = Some(NOW as u64);
    ModelAttempt {
        content_progress: Default::default(),
        attempt: 0,
        request_body_len: 10,
        request_body_sha256: "aa".into(),
        http_status,
        content_type: None,
        response_body_len: 0,
        response_body_sha256: "bb".into(),
        response_body_cap: None,
        outcome: match http_status {
            Some(200..=299) => AttemptOutcome::Complete,
            Some(_) => AttemptOutcome::HttpError,
            None => AttemptOutcome::ConnectFailed,
        },
        ts_ms: NOW as u64,
        sent_at_ms: None,
        transport: None,
        websocket_request: None,
        cache_evidence: None,
        websocket_close_code: None,
        input_transformations: None,
        input_transformations_unmeasured: false,
        credential_refresh: None,
        served_account_ref: None,
        stopped_usage: None,
        tier_observation: None,
        account_observation: Box::new(observation),
    }
}

fn headers(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect()
}

#[path = "account_routing_tests/model_retirement.rs"]
mod model_retirement;

#[test]
fn admission_started_matches_routings_pinned_body() {
    let routing_pin = json!({
        "event_id": "lineage:4", "caller": { "runner": "broca" },
        "kind": "admission_started", "admission_id": "adm-finish", "run_id": "run-finish"
    });
    assert_eq!(
        admission_started_body("lineage:4", "adm-finish", "run-finish"),
        routing_pin
    );
}

fn report_key_limit(client: Arc<RoutingClient>, decision: &AccountDecision) -> bool {
    let Some(reporter) = RunReporter::start_for_decision(
        client,
        decision,
        "run-1".into(),
        None,
        Arc::new(AtomicU64::new(3)),
        Some(next_session_id()),
    ) else {
        return false;
    };
    broca_core::AccountReporter::run_started(reporter.as_ref(), 1);
    let observed = attempt(
        Some(429),
        AttemptAccountObservation {
            limit: Some(AttemptAccountLimit {
                disposition: broca_protocol::provider::AccountLimitDisposition::ACCOUNT,
                observed_at_ms: 12_000,
                resets_at_ms: Some(42_000),
                resets_at_source: Some("retry_after".into()),
                limit_window: None,
            }),
            ..Default::default()
        },
    );
    broca_core::AccountReporter::attempt_recorded(reporter.as_ref(), 2, &observed);
    reporter.finish(3, RunFinishReason::Error);
    true
}

async fn wait_for_reporter_release(routing: &Arc<FakeRouting>) {
    broca_test_support::wait_until("admission reporters release routing", || async {
        if Arc::strong_count(routing) == 1 {
            Ok(())
        } else {
            Err("a routing client or reporter is still active".into())
        }
    })
    .await;
}

#[tokio::test]
async fn static_key_limits_send_nothing_but_routed_limits_name_the_issued_admission() {
    // A key is static only when routing declines to select (selection disabled): it was asked,
    // but issued no admission, so a limit on that key reports nothing.
    for routed in [false, true] {
        let routing = if routed {
            FakeRouting::answering(Ok(Ok(serde_json::to_vec(&json!({"result":{
                "admission":{"id":"run-1","state":"reserved"},
                "account":{"account_id":"key-b","credential_id":"key-b","method":"apikey"}
            }}))
            .unwrap())))
        } else {
            FakeRouting::refusing(
                SELECTION_DISABLED,
                json!({ "code": SELECTION_DISABLED, "decision_id": "acd-disabled" }),
            )
        };
        let client = Arc::new(client(&routing));
        let choice = choose_api_key(
            &client,
            routed.then_some("key-pool"),
            None,
            false,
            Some(api_keys()),
        )
        .await
        .unwrap();
        let decision = choice.decision().unwrap();
        let started = report_key_limit(Arc::clone(&client), decision);
        drop(client);
        wait_for_reporter_release(&routing).await;
        let reports = routing.observed();
        if routed {
            assert!(started);
            assert_eq!(decision.admission_id.as_deref(), Some("run-1"));
            assert_eq!(reports.len(), 3);
            assert_eq!(reports[0]["kind"], "admission_started");
            assert_eq!(reports[1]["kind"], "account_limit_exhausted");
            assert_eq!(reports[1]["admission_id"], "run-1");
            assert_eq!(reports[1]["observed_at_ms"], 12_000);
            assert_eq!(reports[2]["kind"], "run_finished");
            let requests = routing.requests.lock().unwrap();
            let admission = requests
                .iter()
                .find(|request| request["method"] == ACCOUNT_FOR_OP)
                .unwrap();
            assert_eq!(admission["params"]["admission_id"], "run-1");
        } else {
            assert!(reports.is_empty(), "static-key reports: {reports:?}");
            assert!(!started);
            assert_eq!(decision.admission_id, None);
            assert_eq!(routing.methods(), vec![ACCOUNT_FOR_OP]);
        }
    }
}

#[tokio::test]
async fn legacy_unheld_admissions_never_start_reporters() {
    for path in [
        "pinned",
        "single_candidate",
        "candidates_unknown",
        "disabled",
        "legacy_static",
        "auth_required",
        "future_static",
    ] {
        let routing = Arc::new(FakeRouting::default());
        let client = Arc::new(client(&routing));
        let decision = AccountDecision {
            conversation_key: None,
            conversation_key_source: None,
            path: path.into(),
            admission_id: Some("fabricated-by-an-older-runner".into()),
            decision_id: None,
            routed_ref: None,
            paid_credits: None,
        };
        let started = report_key_limit(Arc::clone(&client), &decision);
        drop(client);
        wait_for_reporter_release(&routing).await;
        let reports = routing.observed();
        assert!(!started, "{path} created a reporter: {reports:?}");
        assert!(reports.is_empty(), "{path} emitted reports: {reports:?}");
    }
}

#[test]
fn attempt_with_headers_matches_routings_pinned_body() {
    let routing_pin = json!({
        "event_id": "lineage:1",
        "caller": { "runner": "broca" },
        "kind": "attempt",
        "admission_id": "adm-raw",
        "upstream_origin": "upstream",
        "observed_at_ms": NOW,
        "view_digest": "credential-read-view",
        "headers": {
            "anthropic-ratelimit-unified-5h-utilization": "0.995",
            "anthropic-ratelimit-unified-5h-reset": ((NOW + 3_600_000) / 1000).to_string(),
            "anthropic-ratelimit-unified-fallback-percentage": "0.12345"
        }
    });
    let observed = attempt(
        Some(200),
        AttemptAccountObservation {
            failure_received_at_ms: None,
            ratelimit_headers: headers(&[
                ("anthropic-ratelimit-unified-5h-utilization", "0.995"),
                (
                    "anthropic-ratelimit-unified-5h-reset",
                    &((NOW + 3_600_000) / 1000).to_string(),
                ),
                ("anthropic-ratelimit-unified-fallback-percentage", "0.12345"),
            ]),
            limit: None,
            model_retired: None,
            empty_balance_proof: None,
        },
    );
    assert_eq!(
        attempt_body(
            "lineage:1",
            "adm-raw",
            &observed,
            Some("credential-read-view")
        ),
        routing_pin
    );
}

#[test]
fn attempt_without_a_status_line_matches_routings_pinned_body() {
    let routing_pin = json!({ "event_id": "lineage:3", "caller": { "runner": "broca" },
        "kind": "attempt", "admission_id": "adm-transport",
        "upstream_origin": "upstream", "terminal_reason": "transport_failure" });
    let observed = attempt(None, AttemptAccountObservation::default());
    assert_eq!(
        attempt_body("lineage:3", "adm-transport", &observed, Some("ignored")),
        routing_pin
    );
}

#[test]
fn account_limit_exhausted_uses_receipt_time_not_attempt_end() {
    let mut observed = attempt(
        Some(429),
        AttemptAccountObservation {
            failure_received_at_ms: None,
            ratelimit_headers: BTreeMap::new(),
            limit: Some(AttemptAccountLimit {
                disposition: broca_protocol::provider::AccountLimitDisposition::ACCOUNT,
                observed_at_ms: 12_000,
                resets_at_ms: Some(42_000),
                resets_at_source: Some("retry_after".into()),
                limit_window: None,
            }),
            model_retired: None,
            empty_balance_proof: None,
        },
    );
    observed.ts_ms = 19_000;
    let report = attempt_body("receipt-event", "admitted-run", &observed, None);
    assert_eq!(report["kind"], "account_limit_exhausted");
    assert_eq!(report["admission_id"], "admitted-run");
    assert_eq!(report["observed_at_ms"], 12_000);
}

#[test]
fn account_limit_exhausted_matches_routings_pinned_body() {
    let routing_pin = json!({
        "event_id": "e-2",
        "caller": { "runner": "broca" },
        "kind": "account_limit_exhausted",
        "admission_id": "adm-1",
        "limit_window": "seven_day",
        "resets_at_ms": NOW + 3_600_000,
        "resets_at_source": "header",
        "observed_at_ms": NOW + 1_000,
    });
    let limit = AttemptAccountLimit {
        disposition: broca_protocol::provider::AccountLimitDisposition::ACCOUNT,
        observed_at_ms: (NOW + 1_000) as u64,
        resets_at_ms: Some((NOW + 3_600_000) as u64),
        resets_at_source: Some("header".into()),
        limit_window: Some("seven_day".into()),
    };
    let mut observed = attempt(
        Some(429),
        AttemptAccountObservation {
            failure_received_at_ms: None,
            ratelimit_headers: BTreeMap::new(),
            limit: Some(limit.clone()),
            model_retired: None,
            empty_balance_proof: None,
        },
    );
    observed.ts_ms = (NOW + 1_000) as u64;
    assert_eq!(attempt_body("e-2", "adm-1", &observed, None), routing_pin);

    // With headers, the same body plus the headers and their origin, nothing else.
    observed.account_observation.ratelimit_headers =
        headers(&[("anthropic-ratelimit-unified-status", "rejected")]);
    let mut expected = routing_pin;
    expected["upstream_origin"] = json!("upstream");
    expected["headers"] = json!({ "anthropic-ratelimit-unified-status": "rejected" });
    assert_eq!(attempt_body("e-2", "adm-1", &observed, None), expected);
}

/// Routing's pin spells the terminal `success`; broca sends its own terminal reason name
/// (`completed`), which routing keeps without reading. Every other member must match.
#[test]
fn run_finished_matches_routings_pinned_body() {
    let routing_pin = json!({ "event_id": "lineage:5", "caller": { "runner": "broca" },
        "kind": "run_finished", "admission_id": "adm-finish", "run_id": "run-finish",
        "terminal_reason": "success", "upstream_origin": "upstream", "headers": {
            "anthropic-ratelimit-unified-7d-utilization": "1.0"
        } });
    let latest = headers(&[("anthropic-ratelimit-unified-7d-utilization", "1.0")]);
    let mut body = run_finished_body(
        "lineage:5",
        "adm-finish",
        "run-finish",
        RunFinishReason::Completed,
        Some(&latest),
    );
    assert_eq!(body["terminal_reason"], "completed");
    body["terminal_reason"] = json!("success");
    assert_eq!(body, routing_pin);

    // Routing's follow-up pin removes the headers and keeps the rest.
    let mut no_headers = routing_pin;
    no_headers.as_object_mut().unwrap().remove("headers");
    let mut body = run_finished_body(
        "lineage:5",
        "adm-finish",
        "run-finish",
        RunFinishReason::Completed,
        None,
    );
    body["terminal_reason"] = json!("success");
    assert_eq!(body, no_headers);
}

#[test]
fn scoped_not_found_carries_what_routing_excludes_by() {
    assert_eq!(
        scoped_not_found_body(
            "adm-1:scoped_not_found:1",
            "adm-1",
            "oauth:anthropic:acct-b",
            "view-1"
        ),
        json!({
            "event_id": "adm-1:scoped_not_found:1",
            "caller": { "runner": "broca" },
            "kind": "scoped_not_found",
            "admission_id": "adm-1",
            "credential_id": "oauth:anthropic:acct-b",
            "view_digest": "view-1",
        })
    );
}

#[test]
fn headers_pass_through_unknown_names_and_odd_values_verbatim() {
    let odd = headers(&[
        ("anthropic-ratelimit-unified-5h-utilization", " 0.9950 "),
        ("anthropic-ratelimit-unified-7d-utilization", "1e-3"),
        ("anthropic-ratelimit-unified-some-future-window", ""),
        ("anthropic-ratelimit-unified-status", "allowed_warning"),
    ]);
    let observed = attempt(
        Some(200),
        AttemptAccountObservation {
            failure_received_at_ms: None,
            ratelimit_headers: odd.clone(),
            limit: None,
            model_retired: None,
            empty_balance_proof: None,
        },
    );
    let body = attempt_body("e", "adm", &observed, None);
    assert_eq!(body["headers"], json!(odd));
}

// ---- the reporter ---------------------------------------------------------------------------

async fn settle(routing: &FakeRouting, expected: usize) {
    for _ in 0..200 {
        if routing.observed().len() >= expected {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // Long enough for an unexpected extra report to arrive as well.
    tokio::time::sleep(Duration::from_millis(50)).await;
}

/// A session id no other fixture in this process shares, which names the reports' records.
fn next_session_id() -> String {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    format!("session-{}", NEXT.fetch_add(1, Ordering::Relaxed))
}

#[tokio::test]
async fn run_finished_is_sent_once_for_every_terminal_reason() {
    for reason in [
        RunFinishReason::Completed,
        RunFinishReason::Interrupted,
        RunFinishReason::Cancelled,
        RunFinishReason::Error,
    ] {
        let routing = FakeRouting::refusing(SELECTION_DISABLED, json!({}));
        let client = Arc::new(client(&routing));
        let durable = Arc::new(AtomicU64::new(100));
        let session_id = next_session_id();
        let reporter = RunReporter::start(
            Arc::clone(&client),
            "run-1".into(),
            "run-1".into(),
            None,
            durable,
            session_id.clone(),
        );
        broca_core::AccountReporter::run_started(reporter.as_ref(), 1);
        reporter.finish(9, reason);
        // A second finish for the same run is never sent: the report task has ended.
        reporter.finish(10, reason);
        settle(&routing, 2).await;
        let observed = routing.observed();
        let kinds: Vec<_> = observed.iter().map(|body| body["kind"].clone()).collect();
        assert_eq!(
            kinds,
            vec![json!("admission_started"), json!("run_finished")],
            "{reason:?}"
        );
        assert_eq!(observed[1]["event_id"], format!("{session_id}:9"));
        assert_eq!(
            observed[1]["terminal_reason"],
            serde_json::to_value(reason).unwrap()
        );
        assert_eq!(client.counters.get("observe_disabled"), 2);
    }
}

/// Reports a run that started and ended.
fn reports_of_a_whole_run(routing: &Arc<FakeRouting>) {
    let reporter = RunReporter::start(
        Arc::new(client(routing)),
        "run-1".into(),
        "run-1".into(),
        None,
        Arc::new(AtomicU64::new(100)),
        next_session_id(),
    );
    broca_core::AccountReporter::run_started(reporter.as_ref(), 1);
    reporter.finish(9, RunFinishReason::Completed);
}

fn kinds(reports: &[Value]) -> Vec<&str> {
    let kinds = reports.iter().map(|body| body["kind"].as_str().unwrap());
    kinds.collect()
}

/// Routing refuses every report while it starts. Each is offered again until routing takes it, and
/// the next one only then, so that routing never hears of a run's end before its start.
#[tokio::test(start_paused = true)]
async fn a_report_routing_cannot_take_yet_is_offered_again_before_the_next() {
    for (code, detail) in [
        ("routing_not_ready", json!({"retry_after_ms": 1000})),
        ("account_selection_unavailable", json!({"retry_after_s": 1})),
    ] {
        let routing = FakeRouting::refusing(code, detail);
        reports_of_a_whole_run(&routing);
        tokio::time::sleep(Duration::from_secs(20)).await;
        let refused = routing.observed();
        assert!(refused.len() > 2, "{code}: {refused:?}");
        assert!(kinds(&refused)
            .iter()
            .all(|kind| *kind == "admission_started"));
        assert!(
            refused.iter().all(|body| *body == refused[0]),
            "{refused:?}"
        );

        *routing.reply.lock().unwrap() = Some(Ok(Ok(br#"{"result":{}}"#.to_vec())));
        tokio::time::sleep(Duration::from_secs(20)).await;
        let observed = routing.observed();
        let taken = kinds(&observed[refused.len()..]);
        assert_eq!(taken, ["admission_started", "run_finished"], "{code}");
    }
}

/// Each time that routing isn't ready has two minutes of its own.
#[tokio::test(start_paused = true)]
async fn a_second_start_of_routing_is_waited_out_like_the_first() {
    let routing = FakeRouting::refusing("routing_not_ready", json!({}));
    let not_ready = routing.reply.lock().unwrap().clone();
    let reporter = RunReporter::start(
        Arc::new(client(&routing)),
        "run-1".into(),
        "run-1".into(),
        None,
        Arc::new(AtomicU64::new(100)),
        next_session_id(),
    );
    broca_core::AccountReporter::run_started(reporter.as_ref(), 1);
    tokio::time::sleep(Duration::from_secs(100)).await;
    *routing.reply.lock().unwrap() = None;
    tokio::time::sleep(Duration::from_secs(100)).await;
    *routing.reply.lock().unwrap() = not_ready;
    reporter.finish(9, RunFinishReason::Completed);
    tokio::time::sleep(Duration::from_secs(60)).await;
    let observed = routing.observed();
    let ends = kinds(&observed)
        .into_iter()
        .filter(|kind| *kind == "run_finished");
    assert!(ends.count() > 2, "{observed:?}");
}

/// A refusal that lasts isn't asked away: two minutes after the first one, each further report is
/// offered once.
#[tokio::test(start_paused = true)]
async fn reports_do_not_pile_up_behind_a_routing_that_stays_unready() {
    let routing = FakeRouting::refusing("routing_not_ready", json!({"retry_after_ms": 60_000}));
    reports_of_a_whole_run(&routing);
    tokio::time::sleep(Duration::from_secs(119)).await;
    let early = routing.observed();
    // Never more than ten seconds between two offers, however long a pause routing asks for.
    assert!(early.len() >= 11, "{}", early.len());
    tokio::time::sleep(Duration::from_secs(600)).await;
    let observed = routing.observed();
    let ends = kinds(&observed)
        .into_iter()
        .filter(|kind| *kind == "run_finished");
    assert_eq!(ends.count(), 1);
    assert!(observed.len() <= early.len() + 2, "{}", observed.len());
}

#[tokio::test]
async fn stopped_step_estimates_do_not_reach_account_observations() {
    let routing = FakeRouting::refusing(SELECTION_DISABLED, json!({}));
    let reporter = RunReporter::start(
        Arc::new(client(&routing)),
        "run-1".into(),
        "run-1".into(),
        None,
        Arc::new(AtomicU64::new(3)),
        next_session_id(),
    );
    let headers = headers(&[("anthropic-ratelimit-unified-status", "allowed")]);
    let mut stopped = attempt(
        Some(200),
        AttemptAccountObservation {
            ratelimit_headers: headers.clone(),
            ..Default::default()
        },
    );
    stopped.outcome = AttemptOutcome::Cancelled;
    stopped.stopped_usage = Some(Box::new(broca_protocol::provider::StoppedAttemptUsage {
        began: true,
        usage: broca_protocol::Usage {
            input_tokens: Some(31),
            output_tokens: Some(867_530),
            ..Default::default()
        },
        estimated: vec!["output_tokens".into()],
    }));
    broca_core::AccountReporter::run_started(reporter.as_ref(), 1);
    broca_core::AccountReporter::attempt_recorded(reporter.as_ref(), 2, &stopped);
    reporter.finish(3, RunFinishReason::Cancelled);
    broca_test_support::wait_until("routing sees the stopped attempt and terminal", || async {
        let observed = routing.observed();
        (observed
            .last()
            .is_some_and(|body| body["kind"] == "run_finished"))
        .then_some(())
        .ok_or_else(|| format!("observations: {observed:?}"))
    })
    .await;
    let observed = routing.observed();
    let [start, attempt, end] = observed.as_slice() else {
        panic!("expected three reports: {observed:?}")
    };
    assert_eq!(start["kind"], "admission_started");
    assert_eq!(attempt["kind"], "attempt");
    assert_eq!(attempt["headers"], json!(headers));
    assert_eq!(end["headers"], json!(headers));
    assert_eq!(end["terminal_reason"], "cancelled");
    for body in observed {
        for field in [
            "usage",
            "stopped_usage",
            "input_tokens",
            "output_tokens",
            "estimated",
        ] {
            assert!(body.get(field).is_none(), "unexpected {field}: {body}");
        }
        assert!(
            !body.to_string().contains("867530"),
            "estimate leaked: {body}"
        );
    }
}

#[tokio::test]
async fn terminal_transient_backoff_is_gated_and_precedes_release() {
    for supported in [false, true] {
        let routing = Arc::new(FakeRouting {
            backoff: supported,
            ..FakeRouting::default()
        });
        let client = Arc::new(client(&routing));
        let session_id = next_session_id();
        let reporter = RunReporter::start(
            client,
            "adm-key".into(),
            "run-key".into(),
            None,
            Arc::new(AtomicU64::new(10)),
            session_id.clone(),
        );
        let observed = attempt(Some(429), AttemptAccountObservation::default());
        broca_core::AccountReporter::attempt_recorded(reporter.as_ref(), 2, &observed);
        let error = serde_json::from_value(
            json!({"class":"transient","message":"slow down","status":429,
            "retry_after_secs":1.125,"provider_code":"rate_limited"}),
        )
        .unwrap();
        reporter.terminal_transient(3, &error);
        reporter.finish(3, RunFinishReason::Error);
        broca_test_support::wait_until("API-key release report", || async {
            let observed = routing.observed();
            if observed
                .last()
                .is_some_and(|body| body["kind"] == "run_finished")
            {
                Ok(observed)
            } else {
                Err(format!("reports: {observed:?}"))
            }
        })
        .await;
        let reports = routing.observed();
        assert_eq!(reports.len(), if supported { 3 } else { 2 });
        if supported {
            assert_eq!(
                reports[1],
                json!({"event_id":format!("{session_id}:3:backoff"),"kind":"transient_backoff",
                "caller":{"runner":"broca"},"admission_id":"adm-key","retry_at_ms":NOW + 1125})
            );
            assert_ne!(reports[1]["event_id"], reports[2]["event_id"]);
        }
        assert_eq!(reports.last().unwrap()["admission_id"], "adm-key");
    }
}

#[tokio::test]
async fn terminal_transient_backoff_uses_receipt_time_not_settlement_time() {
    for (receipt, retry_seconds, expected) in [
        (Some(12_000), None, Some(17_000)),
        (Some(12_000), Some(1.25), Some(13_250)),
        (None, None, None),
    ] {
        let routing = Arc::new(FakeRouting {
            backoff: true,
            ..FakeRouting::default()
        });
        let session_id = next_session_id();
        let reporter = RunReporter::start(
            Arc::new(client(&routing)),
            "adm-receipt".into(),
            "run-receipt".into(),
            None,
            Arc::new(AtomicU64::new(4)),
            session_id.clone(),
        );
        let mut observed = attempt(Some(503), AttemptAccountObservation::default());
        observed.account_observation.failure_received_at_ms = receipt;
        observed.ts_ms = 19_000;
        broca_core::AccountReporter::attempt_recorded(reporter.as_ref(), 2, &observed);
        let error = serde_json::from_value(json!({
            "class":"transient", "message":"unavailable", "status":503,
            "retry_after_secs":retry_seconds,
        }))
        .unwrap();
        reporter.terminal_transient(4, &error);
        reporter.finish(4, RunFinishReason::Error);
        drop(reporter);
        broca_test_support::wait_until("receipt reports drained", || async {
            if Arc::strong_count(&routing) == 1 {
                Ok(())
            } else {
                Err("reporter still owns routing".into())
            }
        })
        .await;
        let reports = routing.observed();
        let backoff: Vec<_> = reports
            .iter()
            .filter(|report| report["kind"] == "transient_backoff")
            .collect();
        if let Some(expected) = expected {
            assert_eq!(backoff.len(), 1);
            assert_eq!(backoff[0]["retry_at_ms"], expected);
        } else {
            assert!(
                backoff.is_empty(),
                "missing receipt must never use attempt end"
            );
        }
    }
}

#[tokio::test]
async fn terminal_transient_backoff_requires_a_failed_final_attempt_outcome() {
    for (outcome, status, backoff) in [
        (AttemptOutcome::Complete, Some(503), false),
        (AttemptOutcome::ToolArgsTrailingGarbage, Some(200), false),
        (AttemptOutcome::Cancelled, None, false),
        (AttemptOutcome::SealedInFlight, None, false),
        (AttemptOutcome::Unknown("future".into()), None, false),
        (AttemptOutcome::ProviderError, Some(200), true),
        (AttemptOutcome::IdleTimeout, Some(101), true),
        (AttemptOutcome::SocketSilent, Some(101), true),
        // A connection that never opened got no answer, so it says nothing about the login.
        (AttemptOutcome::ConnectFailed, None, false),
        (AttemptOutcome::HttpError, Some(503), true),
    ] {
        let routing = Arc::new(FakeRouting {
            backoff: true,
            ..FakeRouting::default()
        });
        let session_id = next_session_id();
        let reporter = RunReporter::start(
            Arc::new(client(&routing)),
            "adm-final-attempt".into(),
            "run-final-attempt".into(),
            None,
            Arc::new(AtomicU64::new(4)),
            session_id.clone(),
        );
        let mut observed = attempt(Some(503), AttemptAccountObservation::default());
        observed.ts_ms = 1_000;
        observed.account_observation.failure_received_at_ms = Some(1_000);
        broca_core::AccountReporter::attempt_recorded(reporter.as_ref(), 2, &observed);
        // The recorded outcome, not the status, decides whether the final attempt failed.
        observed.http_status = status;
        observed.outcome = outcome.clone();
        observed.ts_ms = 42_000;
        observed.account_observation.failure_received_at_ms = Some(42_000);
        broca_core::AccountReporter::attempt_recorded(reporter.as_ref(), 3, &observed);
        let error =
            serde_json::from_value(json!({"class":"transient","message":"failed"})).unwrap();
        reporter.terminal_transient(4, &error);
        reporter.finish(4, RunFinishReason::Error);
        let reports = broca_test_support::wait_until("final attempt release report", || async {
            let reports = routing.observed();
            if reports
                .last()
                .is_some_and(|body| body["kind"] == "run_finished")
            {
                Ok(reports)
            } else {
                Err(format!("reports: {reports:?}"))
            }
        })
        .await;
        assert_eq!(reports.len(), if backoff { 4 } else { 3 }, "{outcome:?}");
        if backoff {
            assert_eq!(reports[2]["kind"], "transient_backoff");
            assert_eq!(reports[2]["retry_at_ms"], 47_000);
        } else {
            assert!(reports
                .iter()
                .all(|body| body["kind"] != "transient_backoff"));
        }
    }
}

#[tokio::test]
async fn terminal_transient_backoff_excludes_account_limits_and_invalid_delays() {
    for extra in [
        json!({"provider_code":"account_limit_exhausted","status":429,"retry_after_secs":1.0}),
        json!({"provider_code":"rate_limited","retry_after_secs":-1.0}),
        json!({"class":"auth_required","status":401,"retry_after_secs":1.0}),
        json!({"class":"permanent","provider_code":"billing_exhausted","retry_after_secs":1.0}),
    ] {
        let routing = Arc::new(FakeRouting {
            backoff: true,
            ..FakeRouting::default()
        });
        let session_id = next_session_id();
        let reporter = RunReporter::start(
            Arc::new(client(&routing)),
            "adm-key".into(),
            "run-key".into(),
            None,
            Arc::new(AtomicU64::new(10)),
            session_id.clone(),
        );
        broca_core::AccountReporter::attempt_recorded(
            reporter.as_ref(),
            2,
            &attempt(Some(429), AttemptAccountObservation::default()),
        );
        let mut error = json!({"class":"transient","message":"refused"});
        error
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        reporter.terminal_transient(3, &serde_json::from_value(error).unwrap());
        reporter.finish(3, RunFinishReason::Error);
        let reports = broca_test_support::wait_until("untimed API-key release report", || async {
            let observed = routing.observed();
            if observed
                .last()
                .is_some_and(|body| body["kind"] == "run_finished")
            {
                Ok(observed)
            } else {
                Err(format!("reports: {observed:?}"))
            }
        })
        .await;
        assert_eq!(reports.len(), 2);
    }
}

async fn terminal_credential_reports(
    error: broca_protocol::ProviderError,
    method: &str,
    credential_id: Option<&str>,
) -> Vec<Value> {
    let routing = Arc::new(FakeRouting {
        backoff: true,
        credential_refused: true,
        ..FakeRouting::default()
    });
    let session_id = next_session_id();
    let reporter = RunReporter::start(
        Arc::new(client(&routing)),
        "adm-refused".into(),
        "run-refused".into(),
        None,
        Arc::new(AtomicU64::new(10)),
        session_id.clone(),
    );
    broca_core::AccountReporter::run_started(reporter.as_ref(), 1);
    let observation = AttemptAccountObservation {
        failure_received_at_ms: None,
        limit: error
            .is_account_limit_exhausted()
            .then(|| AttemptAccountLimit {
                disposition: broca_protocol::provider::AccountLimitDisposition::ACCOUNT,
                observed_at_ms: NOW as u64,
                resets_at_ms: Some((NOW + 60_000) as u64),
                resets_at_source: Some("header".into()),
                limit_window: None,
            }),
        ..Default::default()
    };
    broca_core::AccountReporter::attempt_recorded(
        reporter.as_ref(),
        2,
        &attempt(error.status, observation),
    );
    reporter.terminal_credential_refused(3, &error, Some(method), credential_id);
    reporter.terminal_transient(3, &error);
    reporter.finish(3, RunFinishReason::Error);
    broca_test_support::wait_until("credential refusal release report", || async {
        let reports = routing.observed();
        if reports
            .last()
            .is_some_and(|body| body["kind"] == "run_finished")
        {
            Ok(reports)
        } else {
            Err(format!("reports: {reports:?}"))
        }
    })
    .await
}

fn terminal_error(extra: Value) -> broca_protocol::ProviderError {
    let mut error = json!({"class":"permanent","message":"refused"});
    error
        .as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    serde_json::from_value(error).unwrap()
}

#[tokio::test]
async fn credential_refused_without_balance_proof_does_not_block_any_method() {
    for method in ["apikey", "oauth", "chatgpt"] {
        for code in [
            "billing_exhausted",
            "credit_insufficient",
            "account_not_entitled",
            "usage_not_included",
        ] {
            let reports = terminal_credential_reports(
                terminal_error(json!({"provider_code":code,"status":402,"retry_after_secs":60.0})),
                method,
                Some("vault-key"),
            )
            .await;
            assert_eq!(reports.len(), 3, "{method}: {code}: {reports:?}");
            assert_eq!(reports[0]["kind"], "admission_started");
            assert_eq!(reports[1]["kind"], "attempt");
            assert_eq!(reports[2]["kind"], "run_finished");
        }
    }
}

#[tokio::test]
async fn credential_refused_proof_must_name_the_terminal_key() {
    use broca_protocol::provider::EmptyBalanceProof;

    for (proof, credential, reports_refusal) in [
        (Some(EmptyBalanceProof::OpenAi), "credential-a", true),
        (Some(EmptyBalanceProof::OpenAi), "credential-b", false),
        (None, "credential-a", false),
    ] {
        let routing = Arc::new(FakeRouting {
            backoff: true,
            credential_refused: true,
            ..FakeRouting::default()
        });
        let reporter = RunReporter::start(
            Arc::new(client(&routing)),
            "admitted".into(),
            "run".into(),
            None,
            Arc::new(AtomicU64::new(3)),
            next_session_id(),
        );
        let mut selection = continue_selection();
        selection.auth_method = Some("apikey".into());
        reporter.admitted_on("acct-a".into(), "credential-a".into());
        let mut failed = attempt(
            Some(429),
            AttemptAccountObservation {
                empty_balance_proof: proof,
                ..Default::default()
            },
        );
        failed.sent_at_ms = Some(NOW as u64);
        failed.transport = Some("https".into());
        reporter.attempt_recorded_on(2, &failed, Some(&selection));
        let error = terminal_error(json!({"provider_code":"billing_exhausted","status":429}));
        reporter.terminal_credential_refused(3, &error, Some("apikey"), Some(credential));
        reporter.finish(3, RunFinishReason::Error);
        let reports = broca_test_support::wait_until("payment release report", || async {
            let reports = routing.observed();
            if reports
                .last()
                .is_some_and(|body| body["kind"] == "run_finished")
            {
                Ok(reports)
            } else {
                Err(format!("reports: {reports:?}"))
            }
        })
        .await;
        assert_eq!(reports.len(), 2 + usize::from(reports_refusal));
        if reports_refusal {
            assert_eq!(reports[1]["kind"], "credential_refused");
            assert_eq!(reports[1]["credential_id"], credential);
            assert_eq!(reports[1]["provider_code"], "billing_exhausted");
        }
    }
}

#[tokio::test]
async fn credential_refused_requires_router_group() {
    for (backoff, supported) in [(true, false), (false, true), (false, false), (true, true)] {
        let routing = Arc::new(FakeRouting {
            backoff,
            credential_refused: supported,
            ..FakeRouting::default()
        });
        client(&routing)
            .observe(json!({"kind":"credential_refused","admission_id":"adm-refused"}))
            .await;
        assert_eq!(routing.observed().len(), usize::from(backoff && supported));
    }
}

#[tokio::test]
async fn credential_refused_auth_is_only_for_api_keys() {
    for method in ["apikey", "oauth", "chatgpt"] {
        for status in [401, 403] {
            let reports = terminal_credential_reports(
                terminal_error(json!({"class":"auth_required","status":status,"provider_code":"invalid_api_key"})),
                method,
                Some("vault-key"),
            ).await;
            let refused: Vec<_> = reports
                .iter()
                .filter(|body| body["kind"] == "credential_refused")
                .collect();
            assert_eq!(
                refused.len(),
                usize::from(method == "apikey"),
                "{method}: {status}"
            );
            if method == "apikey" {
                assert_eq!(refused[0]["provider_code"], "invalid_api_key");
            }
        }
    }
    for extra in [
        json!({"class":"permanent","status":403}),
        json!({"class":"auth_required","status":500}),
    ] {
        let reports =
            terminal_credential_reports(terminal_error(extra), "apikey", Some("vault-key")).await;
        assert_eq!(reports.len(), 3);
    }
}

#[tokio::test]
async fn credential_refused_auth_without_provider_code_still_blocks_key() {
    let reports = terminal_credential_reports(
        terminal_error(json!({"class":"auth_required","status":401})),
        "apikey",
        Some("vault-key"),
    )
    .await;
    assert_eq!(reports.len(), 4);
    assert_eq!(reports[2]["kind"], "credential_refused");
    assert_eq!(reports[2]["admission_id"], "adm-refused");
    assert_eq!(reports[2]["credential_id"], "vault-key");
    assert!(reports[2].get("provider_code").is_none());
    assert!(reports[2].get("retry_at_ms").is_none());
}

#[tokio::test]
async fn credential_refused_excludes_resettable_and_transient_limits() {
    for (code, class, attempt_kind, backoff) in [
        // A billing code alone does not prove that the key's prepaid balance is empty.
        ("billing_exhausted", "permanent", "attempt", false),
        (
            "account_limit_exhausted",
            "transient",
            "account_limit_exhausted",
            false,
        ),
        ("rate_limited", "transient", "attempt", true),
    ] {
        let reports = terminal_credential_reports(
            terminal_error(
                json!({"class":class,"provider_code":code,"status":429,"retry_after_secs":1.0}),
            ),
            "apikey",
            None,
        )
        .await;
        assert_eq!(reports[1]["kind"], attempt_kind);
        assert_eq!(
            reports
                .iter()
                .filter(|body| body["kind"] == "credential_refused")
                .count(),
            0,
            "{code}"
        );
        assert_eq!(
            reports
                .iter()
                .filter(|body| body["kind"] == "transient_backoff")
                .count(),
            usize::from(backoff),
            "{code}"
        );
    }
}

#[tokio::test]
async fn credential_refused_request_bytes_preserve_code_and_absence() {
    let routing = Arc::new(FakeRouting {
        backoff: true,
        credential_refused: true,
        ..FakeRouting::default()
    });
    for (name, code) in [
        ("billing", Some("billing_exhausted")),
        ("auth-no-code", None),
    ] {
        client(&routing)
            .observe(credential_refused_body(
                "lineage:3:credential_refused",
                "adm-refused",
                Some("vault-key"),
                code,
            ))
            .await;
        let bytes = routing
            .request_bytes
            .lock()
            .unwrap()
            .last()
            .unwrap()
            .clone();
        let parsed: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(parsed["method"], "route.account_observe");
        let mut expected = json!({"event_id":"lineage:3:credential_refused","caller":{"runner":"broca"},"kind":"credential_refused","admission_id":"adm-refused","credential_id":"vault-key"});
        if let Some(code) = code {
            expected["provider_code"] = json!(code);
        }
        assert_eq!(parsed["params"], expected);
        let hex: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
        println!("credential-refused-sample {name} {hex}");
    }
    assert!(credential_refused_body("event", "adm", None, None)
        .get("credential_id")
        .is_none());
}

#[tokio::test]
async fn backoff_reports_never_reach_router_without_its_group() {
    let routing = Arc::new(FakeRouting::default());
    client(&routing)
        .observe(json!({"kind":"transient_backoff","event_id":"end:backoff",
        "admission_id":"run-key","retry_at_ms":NOW + 1000}))
        .await;
    assert!(routing.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn an_attempt_is_reported_only_once_its_record_is_durable_and_in_order() {
    let routing = FakeRouting::refusing(SELECTION_DISABLED, json!({}));
    let client = Arc::new(client(&routing));
    let durable = Arc::new(AtomicU64::new(2));
    let session_id = next_session_id();
    let reporter = RunReporter::start(
        Arc::clone(&client),
        "run-1".into(),
        "run-1".into(),
        Some("vault-view-1".into()),
        Arc::clone(&durable),
        session_id.clone(),
    );
    let first = attempt(
        Some(200),
        AttemptAccountObservation {
            failure_received_at_ms: None,
            ratelimit_headers: headers(&[("anthropic-ratelimit-unified-5h-utilization", "0.25")]),
            limit: None,
            model_retired: None,
            empty_balance_proof: None,
        },
    );
    let second = attempt(Some(200), AttemptAccountObservation::default());
    broca_core::AccountReporter::attempt_recorded(reporter.as_ref(), 3, &first);
    broca_core::AccountReporter::attempt_recorded(reporter.as_ref(), 5, &second);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        routing.observed().is_empty(),
        "record 3 is not durable yet, so nothing is reported"
    );
    durable.store(5, Ordering::Release);
    reporter.finish(6, RunFinishReason::Completed);
    settle(&routing, 3).await;
    let observed = routing.observed();
    assert_eq!(observed.len(), 3);
    assert_eq!(observed[0]["event_id"], format!("{session_id}:3"));
    assert_eq!(observed[0]["view_digest"], "vault-view-1");
    assert_eq!(observed[1]["event_id"], format!("{session_id}:5"));
    assert_eq!(observed[1].get("headers"), None);
    // run_finished carries the latest reading seen, even when the last attempt had none.
    assert_eq!(
        observed[2]["headers"],
        json!({ "anthropic-ratelimit-unified-5h-utilization": "0.25" })
    );
}

// Paused clock with tokio's Instant: the budget is measured in virtual time, so the bound
// checks the code's own waiting and not how promptly the host scheduled this test.
#[tokio::test(start_paused = true)]
async fn a_hung_routing_never_holds_the_reporting_run() {
    let routing = FakeRouting::hung();
    let client = Arc::new(client(&routing));
    let session_id = next_session_id();
    let reporter = RunReporter::start(
        Arc::clone(&client),
        "run-1".into(),
        "run-1".into(),
        None,
        Arc::new(AtomicU64::new(100)),
        session_id.clone(),
    );
    let started = tokio::time::Instant::now();
    broca_core::AccountReporter::run_started(reporter.as_ref(), 1);
    broca_core::AccountReporter::attempt_recorded(
        reporter.as_ref(),
        2,
        &attempt(Some(200), AttemptAccountObservation::default()),
    );
    reporter.finish(3, RunFinishReason::Completed);
    assert!(
        started.elapsed() < Duration::from_millis(50),
        "the hooks queue and return"
    );
}

#[tokio::test]
async fn a_scoped_not_found_is_reported_and_a_still_listed_credential_alarms() {
    let routing = FakeRouting::refusing(SELECTION_DISABLED, json!({}));
    let client = Arc::new(client(&routing));
    report_scoped_not_found(
        Arc::clone(&client),
        "run-1".into(),
        "oauth:anthropic:acct-b".into(),
        "vault-view-1".into(),
        async { Some(two_accounts()) },
    );
    settle(&routing, 1).await;
    let observed = routing.observed();
    assert_eq!(observed.len(), 1);
    assert_eq!(observed[0]["kind"], "scoped_not_found");
    assert_eq!(observed[0]["credential_id"], "oauth:anthropic:acct-b");
    assert_eq!(observed[0]["view_digest"], "vault-view-1");
    assert_eq!(client.counters.get("scoped_not_found"), 1);
    assert_eq!(client.counters.get("scoped_not_found_still_listed"), 1);

    // A re-list that dropped the credential raises no alarm.
    report_scoped_not_found(
        Arc::clone(&client),
        "run-2".into(),
        "oauth:anthropic:acct-b".into(),
        "vault-view-1".into(),
        async { Some(listing(vec![anthropic("oauth:anthropic", "acct-a")])) },
    );
    settle(&routing, 2).await;
    assert_eq!(client.counters.get("scoped_not_found_still_listed"), 1);
}

fn decision_router(
    run: &str,
    decision: &str,
    provider: &str,
    method: &str,
    account: &str,
    credential: &str,
) -> Arc<FakeRouting> {
    let reply = decision_reply(run, decision, provider, method, account, credential);
    FakeRouting::answering(Ok(Ok(serde_json::to_vec(&reply).unwrap())))
}

fn decision_reply(
    run: &str,
    decision: &str,
    provider: &str,
    method: &str,
    account: &str,
    credential: &str,
) -> Value {
    json!({"result": {
        "admission":{"id": admission_id(run), "state":"reserved"},
        "account":{"provider":provider,"account_id":account,"credential_id":credential,"method":method},
        "pin":{"id":"pin-1","generation":1,"mode":"admit","admission_valid_until_ms":1800000060000u64,"lease_valid_until_ms":1800000120000u64,"affinity_expires_at_ms":1800604800000u64},
        "reason":{"code":"decision","decision_id":decision,"policy_version":"2","quota_age_band":"full"}
    }})
}

#[tokio::test]
async fn restricted_admission_controls() {
    let credential = CredentialId::parse("oauth:anthropic").unwrap();
    let session = session();
    for name in [
        "ordinary-disabled",
        "unknown",
        "exact",
        "disabled",
        "different",
        "missing",
        "other-run",
        "missing-admission",
    ] {
        let caller = (name != "ordinary-disabled").then_some("selected");
        let routing = match name {
            "ordinary-disabled" | "disabled" => {
                FakeRouting::refusing(SELECTION_DISABLED, json!({}))
            }
            "unknown" => FakeRouting::refusing("unknown_decision", json!({})),
            _ => {
                let mut answer = decision_reply(
                    "run-1",
                    "selected",
                    "anthropic",
                    "oauth",
                    "acct-b",
                    "oauth:anthropic:acct-b",
                );
                if name == "different" {
                    answer["result"]["reason"]["decision_id"] = json!("other");
                }
                if name == "missing" {
                    answer["result"]["reason"]
                        .as_object_mut()
                        .unwrap()
                        .remove("decision_id");
                }
                if name == "other-run" {
                    answer["result"]["admission"]["id"] = json!("unrelated");
                }
                if name == "missing-admission" {
                    answer["result"]
                        .as_object_mut()
                        .unwrap()
                        .remove("admission");
                }
                FakeRouting::answering(Ok(Ok(serde_json::to_vec(&answer).unwrap())))
            }
        };
        let choice = choose_account(
            &client(&routing),
            ChoiceInputs {
                catalog_serves: &|_: &str| true,
                account_route: None,
                pool: None,
                credential_id: None,
                service_tier: None,
                decision_id: caller,
                hold_cap: Default::default(),
                conversation_key: None,
                inherited_conversation_key: None,
                static_credential: &credential,
                caller_named_account: false,
                model: "claude-opus-5-5",
                session: &session,
                send_id: None,
                run_id: "run-1",
                initial_input_bytes: 42,
                head_turn: false,
                warm_credential: None,
            },
            async { Some(two_accounts()) },
            tokio::time::Instant::now() + ADMISSION_BUDGET,
        )
        .await;
        match name {
            "ordinary-disabled" => assert!(matches!(choice, Ok(AccountChoice::Static(_)))),
            "unknown" | "disabled" => {
                let expected = if name == "unknown" {
                    "unknown_decision"
                } else {
                    SELECTION_DISABLED
                };
                assert!(
                    matches!(choice, Err(ChoiceRefusal::Refused(r)) if r.routing_code == expected)
                );
            }
            "exact" => assert!(
                matches!(choice, Ok(AccountChoice::Routed { decision, .. }) if decision.decision_id.as_deref() == caller)
            ),
            _ => assert!(
                matches!(choice, Err(ChoiceRefusal::Unavailable(_))),
                "{name}"
            ),
        }
        let requests = routing.requests.lock().unwrap();
        let admissions: Vec<_> = requests
            .iter()
            .filter(|r| r["method"] == "route.account_for")
            .collect();
        assert_eq!(admissions.len(), 1);
        assert_eq!(admissions[0]["params"]["decision_id"].as_str(), caller);
        assert_eq!(
            admissions[0]["params"]["admission_id"],
            admission_id("run-1")
        );
        assert!(admissions[0]["params"].get("cost").is_none());
    }
}

#[tokio::test]
async fn a_caller_decision_is_forwarded_even_with_a_pin_and_its_admission_is_reported() {
    let routing = decision_router(
        "run-caller",
        "caller-decision",
        "anthropic",
        "oauth",
        "acct-b",
        "oauth:anthropic:acct-b",
    );
    let client = client(&routing);
    let credential = CredentialId::parse("oauth:anthropic").unwrap();
    let session = session();
    let choice = choose_account(
        &client,
        ChoiceInputs {
            catalog_serves: &|_: &str| true,
            account_route: None,
            pool: None,
            credential_id: None,
            service_tier: None,
            decision_id: Some("caller-decision"),
            hold_cap: Default::default(),
            conversation_key: None,
            inherited_conversation_key: None,
            static_credential: &credential,
            caller_named_account: true,
            model: "claude-opus-5-5",
            session: &session,
            send_id: None,
            run_id: "run-caller",
            initial_input_bytes: 42,
            head_turn: false,
            warm_credential: None,
        },
        async { Some(two_accounts()) },
        tokio::time::Instant::now() + ADMISSION_BUDGET,
    )
    .await
    .unwrap();
    assert_eq!(
        routing.requests.lock().unwrap()[0]["params"]["decision_id"],
        "caller-decision"
    );
    let decision = choice.decision().unwrap();
    assert_eq!(decision.decision_id.as_deref(), Some("caller-decision"));
    // Routing reserves the admission broca's `account_for` named, decision or not, and counts
    // the run only once broca reports it started; so the run holds that admission and reports.
    let sent = routing.requests.lock().unwrap()[0]["params"]["admission_id"].clone();
    assert_eq!(
        decision.admission_id.as_deref(),
        Some(admission_id("run-caller").as_str())
    );
    assert_eq!(sent, json!(admission_id("run-caller")));
}

#[tokio::test]
async fn an_unknown_caller_decision_never_falls_back_to_a_static_account() {
    let routing = FakeRouting::refusing("unknown_decision", json!({}));
    let client = client(&routing);
    let credential = CredentialId::parse("oauth:anthropic").unwrap();
    let session = session();
    let result = choose_account(
        &client,
        ChoiceInputs {
            catalog_serves: &|_: &str| true,
            account_route: None,
            pool: None,
            credential_id: None,
            service_tier: None,
            decision_id: Some("expired"),
            hold_cap: Default::default(),
            conversation_key: None,
            inherited_conversation_key: None,
            static_credential: &credential,
            caller_named_account: false,
            model: "claude-opus-5-5",
            session: &session,
            send_id: None,
            run_id: "run-caller",
            initial_input_bytes: 42,
            head_turn: false,
            warm_credential: None,
        },
        async { Some(listing(vec![anthropic("oauth:anthropic", "acct-a")])) },
        tokio::time::Instant::now() + ADMISSION_BUDGET,
    )
    .await;
    assert!(
        matches!(result, Err(ChoiceRefusal::Refused(refusal)) if refusal.routing_code == "unknown_decision")
    );
    assert_eq!(routing.methods(), vec!["route.account_for"]);
}

async fn choose_with_auth_hints(
    client: &RoutingClient,
    credential: &str,
    view: Option<Arc<ScopedList>>,
) -> Result<AccountChoice, ChoiceRefusal> {
    let credential = CredentialId::parse(credential).unwrap();
    choose_account(
        client,
        ChoiceInputs {
            catalog_serves: &|_: &str| true,
            account_route: None,
            decision_id: None,
            service_tier: None,
            pool: Some("selected-pool"),
            credential_id: Some("preferred"),
            conversation_key: None,
            inherited_conversation_key: None,
            static_credential: &credential,
            caller_named_account: false,
            model: "fixture",
            session: &session(),
            send_id: None,
            run_id: "run-hints",
            initial_input_bytes: 1,
            hold_cap: Default::default(),
            head_turn: false,
            warm_credential: None,
        },
        async { view },
        tokio::time::Instant::now() + ADMISSION_BUDGET,
    )
    .await
}

#[tokio::test]
async fn auth_routing_hints_consult_routing_even_for_one_candidate() {
    let routing = FakeRouting::choosing("acct-a", "oauth:anthropic");
    let choice = choose_with_auth_hints(
        &client(&routing),
        "oauth:anthropic",
        Some(listing(vec![anthropic("oauth:anthropic", "acct-a")])),
    )
    .await
    .unwrap();
    assert!(
        matches!(choice, AccountChoice::Routed {credential_id, ..} if credential_id == "oauth:anthropic")
    );
    let requests = routing.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0]["params"]["pool"], "selected-pool");
    assert_eq!(
        requests[0]["params"]["requested_account"]["credential_id"],
        "preferred"
    );
}

#[tokio::test]
async fn auth_routing_hints_refuse_an_unknown_candidate_view() {
    let routing = FakeRouting::choosing("acct-a", "oauth:anthropic");
    assert!(matches!(
        choose_with_auth_hints(&client(&routing), "oauth:anthropic", None).await,
        Err(ChoiceRefusal::Unavailable(_))
    ));
    assert!(routing.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn auth_routing_hints_cannot_fall_back_when_selection_is_disabled() {
    let routing = FakeRouting::refusing(SELECTION_DISABLED, json!({}));
    assert!(
        matches!(choose_with_auth_hints(&client(&routing), "oauth:anthropic", Some(two_accounts())).await,
        Err(ChoiceRefusal::Refused(refusal)) if refusal.routing_code == SELECTION_DISABLED)
    );
}

/// An Antigravity run with two Google accounts asks routing which one to use, as Claude and
/// ChatGPT runs do, rather than taking the default credential: that default may be the account
/// whose quota is spent while the other has room.
#[tokio::test]
async fn an_antigravity_run_with_two_accounts_asks_routing_for_one() {
    let routing = FakeRouting::choosing("acct-g2", "antigravity:google:second");
    let choice = choose(
        &client(&routing),
        "antigravity:google",
        false,
        Some(listing(vec![
            row(
                "antigravity:google",
                Some("acct-g1"),
                "google",
                "antigravity",
            ),
            row(
                "antigravity:google:second",
                Some("acct-g2"),
                "google",
                "antigravity",
            ),
        ])),
    )
    .await
    .unwrap();
    assert!(
        matches!(&choice, AccountChoice::Routed { credential_id, .. }
            if credential_id == "antigravity:google:second"),
        "{choice:?}"
    );
    assert_eq!(routing.methods(), ["route.account_for"]);
}

/// A wall on `account`, as the run loop states it, for a run routed under `decision-a`.
fn continue_wall<'a>(
    selection: &'a broca_records::record::AuthSelection,
    config: &'a broca_records::record::RunConfig,
    refusals: &'a [broca_session_loop::account_move::Refusal],
    reask: bool,
) -> broca_session_loop::account_move::Wall<'a> {
    broca_session_loop::account_move::Wall {
        run_id: "run-1",
        step_id: 2,
        selection,
        predecessor: "decision-a",
        credential_id: &selection.credential_id,
        account: "acct-a",
        limit_window: "seven_day",
        resets_at_ms: Some(NOW as u64 + 3_600_000),
        retry_after_s: None,
        observed_at_ms: NOW as u64,
        attempt_seq: 41,
        refusals,
        renderer_version: config.renderer_version,
        render_config: &config.frozen_render_config,
        run_config: config,
        routed_limits: false,
        reask,
        waited: 0,
        head_turn: false,
    }
}

fn continue_selection() -> broca_records::record::AuthSelection {
    serde_json::from_value(json!({
        "credential_id": "credential-a",
        "account_ref": "acct-a",
        "auth_method": "oauth",
        "account_decision": {
            "path": "routed",
            "admission_id": "run-1",
            "decision_id": "decision-a",
            "conversation_key": "broca-session:abc",
        },
    }))
    .unwrap()
}

fn continue_config() -> broca_records::record::RunConfig {
    serde_json::from_value(json!({
        "model": {"provider_module_id": "anthropic", "model_id": "m"},
        "tools": [],
        "tool_choice": {"type": "auto"},
        "generation": {},
        "response_format": {"type": "text"},
        "context_epoch": 0,
        "renderer_version": 1,
        "frozen_render_config": {},
    }))
    .unwrap()
}

/// The continue request names the run, its original admission and conversation key, the
/// decision it uses now and the walled account with the refused attempt's evidence, in
/// routing's own types and field names.
#[test]
fn a_continue_request_is_built_from_the_wall_and_the_runs_selection() {
    let selection = continue_selection();
    let config = continue_config();
    let refused = vec![broca_session_loop::account_move::Refusal::usage_limit(
        "acct-a",
    )];
    let wall = continue_wall(&selection, &config, &refused, false);
    let request = continue_request(&wall).unwrap();
    let id = continue_selection_id(&wall);
    assert_eq!(
        serde_json::to_value(&request).unwrap(),
        json!({
            "mode": "continue",
            "run_id": "run-1",
            "admission_id": "run-1",
            "conversation_key": "broca-session:abc",
            "previous_decision_id": "decision-a",
            "exhausted": {
                "credential_id": "credential-a",
                "account": "acct-a",
                "limit_window": "seven_day",
                "resets_at_ms": NOW as u64 + 3_600_000,
                "observed_at_ms": NOW as u64,
            },
            "selection_id": id,
        })
    );
    // The id names the wall: the same for the same wall, new for a second question at it.
    assert_eq!(continue_selection_id(&wall), id);
    assert!(id.len() <= cortexkit_role_routing::account::ADMISSION_ID_MAX_CHARS);
    let again = continue_wall(&selection, &config, &refused, true);
    assert_ne!(continue_selection_id(&again), id);
    // Each question after a wait for a saved reset is new, too, also one repeated after it.
    let mut ids = vec![id.clone(), continue_selection_id(&again)];
    for (waited, reask) in [(1, false), (1, true), (2, false), (11, false)] {
        let mut after_a_wait = continue_wall(&selection, &config, &refused, reask);
        after_a_wait.waited = waited;
        let new = continue_selection_id(&after_a_wait);
        assert!(!ids.contains(&new), "{waited} {reask}");
        ids.push(new);
    }
    // Routing's own parser reads the request back as the same question.
    let describe = cortexkit_role_routing::describe::RoleDescribe::new(Vec::new(), false)
        .with_capability(cortexkit_role_routing::capabilities::ACCOUNT_CONTINUE);
    let parsed = cortexkit_role_routing::account_continue::parse_continue_request(
        &serde_json::to_value(&request).unwrap(),
        &describe,
    )
    .unwrap();
    assert!(parsed.same_question(&request));
    // The provider's own retry-after, when the refused error gave one, goes with the evidence.
    let mut with_retry = continue_wall(&selection, &config, &refused, false);
    with_retry.retry_after_s = Some(604_800);
    let request = continue_request(&with_retry).unwrap();
    assert_eq!(
        serde_json::to_value(&request).unwrap()["exhausted"]["retry_after_s"],
        604_800
    );
}

#[test]
fn paid_continuation_repeats_identical_bytes_until_a_confirmed_hold() {
    use cortexkit_role_routing::account_continue::parse_continue_request;
    use cortexkit_role_routing::capabilities::{
        ACCOUNT_CONTINUE, ACCOUNT_CONTINUE_BILLING, ACCOUNT_FOR_CARD,
    };
    use cortexkit_role_routing::describe::RoleDescribe;

    let selection = continue_selection();
    let config = continue_config();
    let mut wall = continue_wall(&selection, &config, &[], false);
    wall.limit_window = "billing_exhausted";
    wall.resets_at_ms = None;
    let build = |hold_seq| paid_continue_request(&wall, hold_seq).unwrap();
    let request = build(None);
    let json = serde_json::to_value(&request).unwrap();
    assert_eq!(
        json["exhausted"],
        json!({
            "credential_id": "credential-a", "account": "acct-a",
            "limit_window": "billing_exhausted", "observed_at_ms": NOW as u64,
        })
    );
    assert_eq!(
        serde_json::to_vec(&request).unwrap(),
        serde_json::to_vec(&build(None)).unwrap()
    );
    assert_ne!(request.selection_id, build(Some(8)).selection_id);
    assert_ne!(build(Some(8)).selection_id, build(Some(11)).selection_id);
    assert_eq!(
        serde_json::to_vec(&build(Some(8))).unwrap(),
        serde_json::to_vec(&build(Some(8))).unwrap()
    );
    let normal = RoleDescribe::new(Vec::new(), false).with_capability(ACCOUNT_CONTINUE);
    assert!(parse_continue_request(&json, &normal).is_err());
    assert!(parse_continue_request(
        &json,
        &normal.clone().with_capability(ACCOUNT_CONTINUE_BILLING)
    )
    .is_ok());
    assert!(json.get("card").is_none());
    let mut required = vec![
        ACCOUNT_CONTINUE,
        crate::routing_capabilities::ACCOUNT_CONTINUE_RESUME,
    ];
    paid_continuation::require(&build(None), true, &mut required);
    assert_eq!(
        required,
        [
            ACCOUNT_CONTINUE,
            crate::routing_capabilities::ACCOUNT_CONTINUE_RESUME,
            ACCOUNT_CONTINUE_BILLING,
            ACCOUNT_FOR_CARD
        ]
    );
}

#[tokio::test]
async fn paid_continuation_never_sends_a_cardless_question_without_both_declarations() {
    use cortexkit_role_routing::capabilities::{
        ACCOUNT_CONTINUE, ACCOUNT_CONTINUE_BILLING, ACCOUNT_FOR_CARD,
    };
    let selection = continue_selection();
    let config = continue_config();
    let mut wall = continue_wall(&selection, &config, &[], false);
    wall.limit_window = "billing_exhausted";
    wall.resets_at_ms = None;
    let request = paid_continue_request(&wall, None).unwrap();
    for (cards, billing) in [(false, true), (true, false), (true, true)] {
        let mut declared = vec![
            ACCOUNT_CONTINUE,
            crate::routing_capabilities::ACCOUNT_CONTINUE_RESUME,
        ];
        if cards {
            declared.push(ACCOUNT_FOR_CARD);
        }
        if billing {
            declared.push(ACCOUNT_CONTINUE_BILLING);
        }
        let peer = Arc::new(FakeRouting {
            declared: Some(declared),
            ..FakeRouting::default()
        });
        let client = RoutingClient::new(peer.clone(), AccountSelectionConfig::default());
        let ask = || {
            client.account_continue_for_turn(
                &request,
                tokio::time::Instant::now() + Duration::from_secs(3),
                Some(true),
            )
        };
        if cards && billing {
            let _ = ask().await;
            let _ = ask().await;
            let bytes = peer.request_bytes.lock().unwrap();
            assert_eq!(bytes.len(), 2);
            assert_eq!(bytes[0], bytes[1]);
            let body: Value = serde_json::from_slice(&bytes[0]).unwrap();
            assert_eq!(body["params"]["card"], "never");
            assert_eq!(body["params"]["selection_id"], request.selection_id);
        } else {
            assert!(matches!(ask().await, ContinueOutcome::NotDeclared));
            assert!(peer.request_bytes.lock().unwrap().is_empty());
        }
    }
}

#[test]
fn spend_limit_admission_offer_keeps_the_budget_hold() {
    let response = json!({"result": {
        "account": {"account_id": "example-account", "credential_id": "example-credential"},
        "budget_hold": {"hold_id": "example-hold", "expires_at_ms": 1_900_000_120_000_u64}
    }});
    let outcome = classify_account_for_reply(Ok(serde_json::to_vec(&response).unwrap()));
    assert!(
        matches!(outcome, AccountForOutcome::Chosen { budget_hold: Some(hold), .. }
        if hold.hold_id == "example-hold" && hold.expires_at_ms == 1_900_000_120_000)
    );
}

#[test]
fn spend_limit_admission_preserves_a_limit_with_a_future_member() {
    let detail = json!({"limit": {
        "scope": "overall", "period": "day", "limit_nanos": 20,
        "spent_nanos": 19, "resets_at_ms": 30
    }});
    let mut extended = detail.clone();
    extended["limit"]["later_member"] = json!(1);
    let outcome = classify_account_for_reply(Err(serde_json::to_vec(&json!({
        "code": "spend_limit_reached", "detail": extended
    }))
    .unwrap()));
    let AccountForOutcome::Refused(refusal) = outcome else {
        panic!("expected a refusal, got {outcome:?}");
    };
    assert_eq!(refusal.routing_detail.as_deref(), Some(&detail));
}

#[test]
fn spend_limit_admission_refusal_is_transient_and_keeps_detail() {
    let detail = json!({"limit": {
        "scope": "project", "id": "example-project", "period": "day",
        "limit_nanos": 20, "spent_nanos": 19, "resets_at_ms": 30
    }, "card_id": "example-card"});
    let outcome = classify_account_for_reply(Err(serde_json::to_vec(&json!({
        "code": "spend_limit_reached", "detail": detail
    }))
    .unwrap()));
    let AccountForOutcome::Refused(refusal) = outcome else {
        panic!("expected a refusal, got {outcome:?}");
    };
    assert_eq!(refusal.routing_code, "spend_limit_reached");
    assert_eq!(refusal.class, ErrorClass::Transient);
    assert_eq!(refusal.routing_detail.as_deref(), Some(&detail));
    assert_eq!(refusal.resets_at_ms, None);
    let wire = broca_wire::AccountSelectionRefused::new(
        refusal.routing_code,
        refusal.class,
        refusal.retry_after_s,
        refusal.decision_id,
    )
    .with_routing_detail(refusal.routing_detail, refusal.resets_at_ms);
    assert_eq!(wire.code, "account_selection_refused");
    assert_eq!(wire.detail.class.as_str(), "transient");
}

#[test]
fn spend_limit_continuation_keeps_the_hold_code_and_detail() {
    use cortexkit_role_routing::account_continue::ContinueAnswer;
    let detail = json!({"limit": {
        "scope": "overall", "period": "day",
        "limit_nanos": 20, "spent_nanos": 19, "resets_at_ms": 30
    }});
    let outcome = classify_continue_reply(Ok(serde_json::to_vec(&json!({"result": {
        "kind": "hold", "routing_code": "spend_limit_reached", "until_ms": 30, "detail": detail
    }}))
    .unwrap()));
    assert!(
        matches!(outcome, ContinueOutcome::Answered(ContinueAnswer::Hold(hold))
        if hold.routing_code == "spend_limit_reached" && hold.until_ms == Some(30) && hold.detail == detail)
    );

    let refusal = classify_continue_reply(Err(serde_json::to_vec(&json!({
        "code": "spend_limit_reached", "detail": detail
    }))
    .unwrap()));
    assert!(
        matches!(refusal, ContinueOutcome::Answered(ContinueAnswer::Refuse(answer))
        if answer.routing_code == "spend_limit_reached" && answer.detail == detail)
    );
}

#[test]
fn continue_replies_are_read_as_offer_hold_refusal_or_nothing() {
    use cortexkit_role_routing::account_continue::ContinueAnswer;
    let reply = |value: Value| Ok(serde_json::to_vec(&value).unwrap());
    let offer = classify_continue_reply(reply(json!({"result": {
        "kind": "offer", "credential_id": "credential-b", "account": "acct-b",
        "decision_id": "decision-b", "valid_until_ms": 9,
    }})));
    assert!(matches!(
        offer,
        ContinueOutcome::Answered(ContinueAnswer::Offer(ref offer))
            if offer.account == "acct-b" && offer.decision_id == "decision-b"
    ));
    let hold = classify_continue_reply(reply(json!({"result": {
        "kind": "hold", "routing_code": "no_compatible_account", "detail": {}, "until_ms": 7,
    }})));
    assert!(matches!(
        hold,
        ContinueOutcome::Answered(ContinueAnswer::Hold(ref hold))
            if hold.routing_code == "no_compatible_account" && hold.until_ms == Some(7)
    ));
    let refused = classify_continue_reply(Err(serde_json::to_vec(
        &json!({"code": "invalid_request", "message": "no", "detail": {"field": "mode"}}),
    )
    .unwrap()));
    assert!(matches!(
        refused,
        ContinueOutcome::Answered(ContinueAnswer::Refuse(ref refusal))
            if refusal.routing_code == "invalid_request"
    ));
    assert!(matches!(
        classify_continue_reply(reply(json!({"result": {"kind": "maybe"}}))),
        ContinueOutcome::Unreachable(_)
    ));
}

/// Known daemon errors prove routing never received the question. Unknown codes remain
/// unreachable rather than inventing a routing refusal or erasing a possibly completed ask.
#[test]
fn daemon_error_frames_are_not_asked_but_unknown_codes_are_unreachable() {
    for code in [
        "target_unavailable",
        "unknown_module",
        "module_removed",
        "module_warming",
        "routing_unavailable",
        "routing_ambiguous",
    ] {
        let reply = classify_continue_reply(Err(serde_json::to_vec(
            &json!({"code": code, "message": "not routing", "detail": {}}),
        )
        .unwrap()));
        assert!(
            matches!(reply, ContinueOutcome::NotAsked),
            "{code}: {reply:?}"
        );
    }
    assert!(matches!(
        classify_continue_reply(Err(serde_json::to_vec(
            &json!({"code":"some_future_code","message":"unknown"})
        )
        .unwrap())),
        ContinueOutcome::Unreachable(_)
    ));
    for code in [
        "account_hold",
        "admission_conflict",
        "unknown_decision",
        "account_not_authorized",
    ] {
        let reply = classify_continue_reply(Err(serde_json::to_vec(
            &json!({"code": code, "message": "routing's own", "detail": {}}),
        )
        .unwrap()));
        assert!(
            matches!(
                reply,
                ContinueOutcome::Answered(cortexkit_role_routing::account_continue::ContinueAnswer::Refuse(ref refusal))
                    if refusal.routing_code == code
            ),
            "{code}: {reply:?}"
        );
    }
}

/// Without routing serving continuation (both `account_continue` and `account_continue_resume`
/// declared), nothing is sent; with it, the request goes over the admission route as
/// `route.account_for`.
#[tokio::test]
async fn a_continue_request_is_sent_only_to_a_router_that_serves_continuation() {
    let selection = continue_selection();
    let config = continue_config();
    let wall = continue_wall(&selection, &config, &[], false);
    let request = continue_request(&wall).unwrap();
    let routing = FakeRouting::answering(Ok(Ok(b"{}".to_vec())));
    let outcome = client(&routing)
        .account_continue(
            false,
            &request,
            tokio::time::Instant::now() + ADMISSION_BUDGET,
        )
        .await;
    assert_eq!(outcome, ContinueOutcome::NotDeclared);
    assert!(routing.requests.lock().unwrap().is_empty());
    // The transport checks the capabilities again on the route it sends on.
    let serving = |routing: Arc<FakeRouting>| {
        Arc::new(FakeRouting {
            declared: Some(vec![
                "account_continue",
                crate::routing_capabilities::ACCOUNT_CONTINUE_RESUME,
            ]),
            reply: Mutex::new(routing.reply.lock().unwrap().take()),
            hang: routing.hang,
            ..FakeRouting::default()
        })
    };
    let routing = serving(FakeRouting::answering(Ok(Ok(serde_json::to_vec(
        &json!({"result": {
            "kind": "refuse", "routing_code": "account_pinned", "detail": {},
        }}),
    )
    .unwrap()))));
    let outcome = client(&routing)
        .account_continue(
            true,
            &request,
            tokio::time::Instant::now() + ADMISSION_BUDGET,
        )
        .await;
    assert!(matches!(outcome, ContinueOutcome::Answered(_)));
    assert_eq!(
        *routing.requests.lock().unwrap(),
        vec![json!({"method": ACCOUNT_FOR_OP, "params": serde_json::to_value(&request).unwrap()})]
    );
    // A router that doesn't answer within the budget is no answer.
    let routing = serving(FakeRouting::hung());
    let outcome = client(&routing)
        .account_continue(
            true,
            &request,
            tokio::time::Instant::now() + std::time::Duration::from_millis(20),
        )
        .await;
    assert_eq!(outcome, ContinueOutcome::NoAnswerWithinBudget);
}

/// Routing's `catalog_withdrawn` is a passing refusal, as its contract says. A client that follows
/// this runner's own trust in its list takes it for a withdrawal of the list, for a new admission
/// and for a run that asks for another account.
#[tokio::test]
async fn a_withdrawn_list_is_told_apart_only_by_a_client_that_follows_the_trust() {
    use fusiform_protocol::{CatalogTrust, CatalogTrustFormat, CatalogTrustState};
    let state = broca_test_support::scratch_root().join("routing-list-trust");
    broca_owner_only::create_dir(&state).unwrap();
    let verified = CatalogTrust {
        format: CatalogTrustFormat::V1,
        state: CatalogTrustState::Verified,
        id: "a".repeat(32),
        since_ms: 0,
        key_list_seq: 0,
        reason: String::new(),
    };
    let observed = move || crate::catalog_trust::TrustObservation::Record(verified.clone());
    let trust = CatalogTrustReader::with_test_source(&state, observed);
    let selection = continue_selection();
    let config = continue_config();
    let request = continue_request(&continue_wall(&selection, &config, &[], false)).unwrap();
    let refused = json!({"code": "catalog_withdrawn", "message": "the model list is not trusted now",
        "detail": {"state": "withdrawn"}});
    for follows in [false, true] {
        let routing = Arc::new(FakeRouting {
            declared: Some(vec![
                "account_continue",
                crate::routing_capabilities::ACCOUNT_CONTINUE_RESUME,
            ]),
            reply: Mutex::new(Some(Ok(Err(serde_json::to_vec(&refused).unwrap())))),
            ..FakeRouting::default()
        });
        let client = client(&routing);
        if follows {
            client.follow_list_trust(trust.clone());
        }
        let deadline = tokio::time::Instant::now() + ADMISSION_BUDGET;
        let check = trust.check().await;
        let admission = client.account_for(json!({"provider": "p"}), deadline).await;
        assert_eq!(trust.is_current(&check), !follows);
        let check = trust.check().await;
        let moved = client.account_continue(true, &request, deadline).await;
        assert_eq!(trust.is_current(&check), !follows);
        if follows {
            assert_eq!(admission, AccountForOutcome::CatalogWithdrawn);
            assert_eq!(moved, ContinueOutcome::CatalogWithdrawn);
        } else {
            let AccountForOutcome::Refused(refusal) = admission else {
                panic!("{admission:?}");
            };
            assert_eq!(refusal.routing_code, "catalog_withdrawn");
            assert_eq!(refusal.class, ErrorClass::Transient);
            assert_eq!(refusal.retry_after_s, None);
            assert!(matches!(moved, ContinueOutcome::Answered(_)), "{moved:?}");
        }
    }
}

/// After a move, routing hears `admission_started` again under the run's original admission,
/// naming the offered credential and account, after the refused attempt and before any attempt
/// on the new account.
#[tokio::test]
async fn a_move_is_reported_once_in_order_under_the_original_admission() {
    let routing = Arc::new(FakeRouting::default());
    let client = Arc::new(client(&routing));
    let session_id = next_session_id();
    let reporter = RunReporter::start(
        Arc::clone(&client),
        "adm-move".into(),
        "run-move".into(),
        None,
        Arc::new(AtomicU64::new(100)),
        session_id.clone(),
    );
    broca_core::AccountReporter::run_started(reporter.as_ref(), 1);
    broca_core::AccountReporter::attempt_recorded(
        reporter.as_ref(),
        5,
        &attempt(Some(429), AttemptAccountObservation::default()),
    );
    let mut moved = continue_selection();
    moved.credential_id = "credential-b".into();
    moved.account_ref = Some("acct-b".into());
    reporter.moved(6, &moved);
    broca_core::AccountReporter::attempt_recorded(
        reporter.as_ref(),
        7,
        &attempt(Some(200), AttemptAccountObservation::default()),
    );
    reporter.finish(9, RunFinishReason::Completed);
    settle(&routing, 5).await;
    let observed = routing.observed();
    let kinds: Vec<_> = observed.iter().map(|body| body["kind"].clone()).collect();
    assert_eq!(
        kinds,
        vec![
            json!("admission_started"),
            json!("attempt"),
            json!("admission_started"),
            json!("attempt"),
            json!("run_finished"),
        ]
    );
    assert_eq!(
        observed[2],
        json!({
            "event_id": format!("{session_id}:6"),
            "caller": {"runner": "broca"},
            "kind": "admission_started",
            "admission_id": "adm-move",
            "run_id": "run-move",
            "credential_id": "credential-b",
            "served_account_id": "acct-b",
        })
    );
    assert!(observed
        .iter()
        .all(|body| body["admission_id"] == "adm-move"));
}

/// Every attempt observation of a store run names the credential it was sent on and the account
/// that served it: the walled attempt names A, every attempt after the move names B, even when
/// the report of the move itself never reaches routing. A limit observation names them too.
#[tokio::test]
async fn attempt_observations_name_the_account_each_attempt_was_sent_on() {
    let routing = Arc::new(FakeRouting::default());
    let client = Arc::new(client(&routing));
    let session_id = next_session_id();
    let reporter = RunReporter::start(
        Arc::clone(&client),
        "adm-move".into(),
        "run-move".into(),
        None,
        Arc::new(AtomicU64::new(100)),
        session_id.clone(),
    );
    let mut on_a = continue_selection();
    on_a.credential_id = "credential-a".into();
    on_a.account_ref = Some("acct-a".into());
    let wall = AttemptAccountObservation {
        limit: Some(AttemptAccountLimit {
            disposition: broca_protocol::provider::AccountLimitDisposition::ACCOUNT,
            observed_at_ms: 1_000,
            resets_at_ms: Some(9_000),
            resets_at_source: None,
            limit_window: Some("seven_day".into()),
        }),
        ..Default::default()
    };
    reporter.attempt_recorded_on(
        4,
        &attempt(Some(200), AttemptAccountObservation::default()),
        Some(&on_a),
    );
    reporter.attempt_recorded_on(5, &attempt(Some(429), wall), Some(&on_a));
    // The move's own report is not queued here: the attempts alone must name B.
    let mut on_b = continue_selection();
    on_b.credential_id = "credential-b".into();
    on_b.account_ref = Some("acct-b".into());
    let mut served_b = attempt(Some(200), AttemptAccountObservation::default());
    served_b.served_account_ref = Some("acct-b".into());
    reporter.attempt_recorded_on(7, &served_b, Some(&on_b));
    reporter.finish(9, RunFinishReason::Completed);
    settle(&routing, 4).await;
    let observed = routing.observed();
    let named: Vec<_> = observed
        .iter()
        .map(|body| {
            (
                body["kind"].clone(),
                body["credential_id"].clone(),
                body["served_account_id"].clone(),
            )
        })
        .collect();
    assert_eq!(
        named,
        vec![
            (json!("attempt"), json!("credential-a"), json!("acct-a")),
            (
                json!("account_limit_exhausted"),
                json!("credential-a"),
                json!("acct-a")
            ),
            (json!("attempt"), json!("credential-b"), json!("acct-b")),
            (json!("run_finished"), Value::Null, Value::Null),
        ]
    );
    // Routing's contract parses every one of them, with the account it names.
    for body in &observed {
        let parsed = cortexkit_role_routing::observe::parse_account_observe_request(body).unwrap();
        assert_eq!(
            parsed.served_account_id.as_deref(),
            body["served_account_id"].as_str()
        );
        assert_eq!(
            parsed.credential_id.as_deref(),
            body["credential_id"].as_str()
        );
    }
}

/// After a move, nothing the run saw on the account it left is reported as the new account's:
/// the run's end carries no rate-limit headers from before the move, and attempts on the new
/// account carry no listing digest from the old account's admission.
#[tokio::test]
async fn a_move_drops_what_the_old_account_saw_from_later_reports() {
    let routing = Arc::new(FakeRouting::default());
    let client = Arc::new(client(&routing));
    let session_id = next_session_id();
    let reporter = RunReporter::start(
        Arc::clone(&client),
        "adm-move".into(),
        "run-move".into(),
        Some("listing-of-a".into()),
        Arc::new(AtomicU64::new(100)),
        session_id.clone(),
    );
    let mut on_a = continue_selection();
    on_a.credential_id = "credential-a".into();
    on_a.account_ref = Some("acct-a".into());
    let exhausted = AttemptAccountObservation {
        ratelimit_headers: BTreeMap::from([(
            "anthropic-ratelimit-unified-status".to_owned(),
            "rejected".to_owned(),
        )]),
        ..Default::default()
    };
    reporter.attempt_recorded_on(4, &attempt(Some(200), exhausted), Some(&on_a));
    let mut on_b = continue_selection();
    on_b.credential_id = "credential-b".into();
    on_b.account_ref = Some("acct-b".into());
    reporter.moved(6, &on_b);
    reporter.attempt_recorded_on(
        7,
        &attempt(Some(200), AttemptAccountObservation::default()),
        Some(&on_b),
    );
    reporter.finish(9, RunFinishReason::Completed);
    settle(&routing, 4).await;
    let observed = routing.observed();
    assert_eq!(observed[0]["view_digest"], "listing-of-a");
    assert_eq!(
        observed[0]["headers"]["anthropic-ratelimit-unified-status"],
        "rejected"
    );
    assert_eq!(observed[2]["kind"], "attempt");
    assert_eq!(observed[2]["served_account_id"], "acct-b");
    assert!(observed[2].get("view_digest").is_none(), "{}", observed[2]);
    assert_eq!(observed[3]["kind"], "run_finished");
    assert!(observed[3].get("headers").is_none(), "{}", observed[3]);
}

/// A run moves only when routing is known to declare both `account_continue` and
/// `account_continue_resume`. An unreadable description, or either one alone, sends nothing:
/// no continue request, and so no move and no report of one.
#[tokio::test]
async fn a_continue_request_needs_both_capabilities_declared() {
    use crate::routing_capabilities::ACCOUNT_CONTINUE_RESUME;
    use cortexkit_role_routing::capabilities::ACCOUNT_CONTINUE;
    let selection = continue_selection();
    let config = continue_config();
    let wall = continue_wall(&selection, &config, &[], false);
    let request = continue_request(&wall).unwrap();
    let refusal = serde_json::to_vec(&json!({"result": {
        "kind": "refuse", "routing_code": "account_pinned", "detail": {},
    }}))
    .unwrap();
    for (declared, asks) in [
        (None, false),
        (Some(vec![]), false),
        (Some(vec![ACCOUNT_CONTINUE]), false),
        (Some(vec![ACCOUNT_CONTINUE_RESUME]), false),
        (Some(vec![ACCOUNT_CONTINUE, ACCOUNT_CONTINUE_RESUME]), true),
    ] {
        let routing = Arc::new(FakeRouting {
            reply: Mutex::new(Some(Ok(Ok(refusal.clone())))),
            declared: declared.clone(),
            ..FakeRouting::default()
        });
        let client = client(&routing);
        assert_eq!(
            client.answers_moved_runs_with_current_account().await,
            asks,
            "{declared:?}"
        );
        let outcome = client
            .account_continue_if_served(&request, tokio::time::Instant::now() + ADMISSION_BUDGET)
            .await;
        if asks {
            assert!(
                matches!(outcome, ContinueOutcome::Answered(_)),
                "{declared:?}"
            );
            assert_eq!(routing.methods(), vec![ACCOUNT_FOR_OP.to_owned()]);
        } else {
            assert_eq!(outcome, ContinueOutcome::NotDeclared, "{declared:?}");
            assert!(
                routing.requests.lock().unwrap().is_empty(),
                "{declared:?}: nothing is sent to routing"
            );
        }
    }
}

/// The attempt reports one run sends: an attempt with `status` on credential `vault-key`, its
/// selection naming `account_ref`, after routing admitted the run on `admitted` and, with
/// `moved_to`, after the run moved to that account. Routing declares `declared`.
async fn served_attempt_reports(
    declared: Option<Vec<&'static str>>,
    admitted: Option<&str>,
    account_ref: Option<&str>,
    status: u16,
    moved_to: Option<&str>,
) -> Vec<Value> {
    let recorded = attempt(Some(status), AttemptAccountObservation::default());
    attempt_reports(declared, admitted, account_ref, recorded, moved_to).await
}

/// [`served_attempt_reports`] for the attempt `recorded`.
async fn attempt_reports(
    declared: Option<Vec<&'static str>>,
    admitted: Option<&str>,
    account_ref: Option<&str>,
    recorded: ModelAttempt,
    moved_to: Option<&str>,
) -> Vec<Value> {
    let routing = Arc::new(FakeRouting {
        declared,
        ..FakeRouting::default()
    });
    let session_id = next_session_id();
    let reporter = RunReporter::start(
        Arc::new(client(&routing)),
        "adm-served".into(),
        "run-served".into(),
        None,
        Arc::new(AtomicU64::new(10)),
        session_id.clone(),
    );
    if let Some(account) = admitted {
        reporter.admitted_on(account.into(), "vault-key".into());
    }
    broca_core::AccountReporter::run_started(reporter.as_ref(), 1);
    let selection = |account: Option<&str>| -> broca_records::record::AuthSelection {
        serde_json::from_value(json!({
            "credential_id": "vault-key",
            "account_ref": account,
            "auth_method": "apikey",
        }))
        .unwrap()
    };
    let mut seq = 2;
    if let Some(account) = moved_to {
        reporter.moved(seq, &selection(Some(account)));
        seq += 1;
    }
    reporter.attempt_recorded_on(seq, &recorded, Some(&selection(account_ref)));
    reporter.finish(seq + 1, RunFinishReason::Completed);
    broca_test_support::wait_until("the run's reports", || async {
        let reports = routing.observed();
        if reports
            .last()
            .is_some_and(|body| body["kind"] == "run_finished")
        {
            Ok(reports)
        } else {
            Err(format!("reports: {reports:?}"))
        }
    })
    .await
    .into_iter()
    .filter(|body| body["kind"] == "attempt")
    .collect()
}

const OBSERVE_SUCCESS: &str = cortexkit_role_routing::capabilities::ACCOUNT_OBSERVE_SUCCESS;

#[tokio::test]
async fn a_served_attempt_names_the_admitted_account_as_a_typed_success() {
    let reports =
        served_attempt_reports(Some(vec![OBSERVE_SUCCESS]), Some("acct-1"), None, 200, None).await;
    assert_eq!(reports.len(), 1, "{reports:?}");
    let report = &reports[0];
    assert_eq!(report["attempt_outcome"], json!({"status": "served"}));
    assert_eq!(report["admission_id"], "adm-served");
    assert_eq!(report["served_account_id"], "acct-1");
    assert_eq!(report["credential_id"], "vault-key");
    // Routing's own reader takes it, with every companion it requires.
    let parsed = cortexkit_role_routing::observe::parse_account_observe_request_serving(
        report,
        &[OBSERVE_SUCCESS],
    )
    .unwrap();
    assert_eq!(
        parsed.attempt_outcome.map(|outcome| outcome.status),
        Some(cortexkit_role_routing::attempt::AttemptStatus::Served)
    );
}

#[tokio::test]
async fn a_typed_success_goes_only_to_a_router_that_declares_it() {
    for declared in [None, Some(vec![])] {
        let reports =
            served_attempt_reports(declared.clone(), Some("acct-1"), None, 200, None).await;
        assert_eq!(reports.len(), 1, "{declared:?}: {reports:?}");
        assert!(
            reports[0].get("attempt_outcome").is_none(),
            "{declared:?}: {reports:?}"
        );
        // The attempt itself is still reported.
        assert_eq!(reports[0]["credential_id"], "vault-key", "{declared:?}");
    }
}

/// A step a Responses socket streamed to completion was served, though its status is the
/// socket's upgrade (101) rather than a 2xx; a socket attempt cut short was not. A resumed
/// socket run types a step only when its own record names the account.
#[tokio::test]
async fn a_step_served_over_a_socket_is_a_typed_success() {
    let socket = |outcome: AttemptOutcome| {
        let mut recorded = attempt(Some(101), AttemptAccountObservation::default());
        recorded.transport = Some("websocket".into());
        recorded.outcome = outcome;
        recorded
    };
    let served = attempt_reports(
        Some(vec![OBSERVE_SUCCESS]),
        Some("acct-1"),
        None,
        socket(AttemptOutcome::Complete),
        None,
    )
    .await;
    assert_eq!(
        served[0]["attempt_outcome"],
        json!({"status": "served"}),
        "{served:?}"
    );
    assert_eq!(served[0]["served_account_id"], "acct-1");
    let cut = attempt_reports(
        Some(vec![OBSERVE_SUCCESS]),
        Some("acct-1"),
        None,
        socket(AttemptOutcome::EofBeforeCompletion),
        None,
    )
    .await;
    assert!(cut[0].get("attempt_outcome").is_none(), "{cut:?}");
    // A socket run resumed after a restart holds no answer from routing: it names the account
    // its own record holds, and with none it types no step.
    let resumed = attempt_reports(
        Some(vec![OBSERVE_SUCCESS]),
        None,
        Some("acct-rec"),
        socket(AttemptOutcome::Complete),
        None,
    )
    .await;
    assert_eq!(
        resumed[0]["attempt_outcome"],
        json!({"status": "served"}),
        "{resumed:?}"
    );
    assert_eq!(resumed[0]["served_account_id"], "acct-rec");
    let untied = attempt_reports(
        Some(vec![OBSERVE_SUCCESS]),
        None,
        None,
        socket(AttemptOutcome::Complete),
        None,
    )
    .await;
    assert!(untied[0].get("attempt_outcome").is_none(), "{untied:?}");
    assert!(untied[0].get("served_account_id").is_none(), "{untied:?}");
    // A 101 over HTTPS is no answer to a request.
    let mut https = socket(AttemptOutcome::Complete);
    https.transport = Some("https".into());
    let https = attempt_reports(
        Some(vec![OBSERVE_SUCCESS]),
        Some("acct-1"),
        None,
        https,
        None,
    )
    .await;
    assert!(https[0].get("attempt_outcome").is_none(), "{https:?}");
}

#[tokio::test]
async fn an_attempt_the_provider_did_not_serve_carries_no_success() {
    for status in [429, 503] {
        let reports = served_attempt_reports(
            Some(vec![OBSERVE_SUCCESS]),
            Some("acct-1"),
            None,
            status,
            None,
        )
        .await;
        assert_eq!(reports.len(), 1, "{status}: {reports:?}");
        assert!(
            reports[0].get("attempt_outcome").is_none(),
            "{status}: {reports:?}"
        );
    }
}

#[tokio::test]
async fn a_success_never_guesses_the_account() {
    // A run resumed after a restart doesn't hold routing's answer: it names the account its
    // record holds, and with none it reports the attempt without a success.
    let named = served_attempt_reports(
        Some(vec![OBSERVE_SUCCESS]),
        None,
        Some("acct-rec"),
        200,
        None,
    )
    .await;
    assert_eq!(
        named[0]["attempt_outcome"],
        json!({"status": "served"}),
        "{named:?}"
    );
    assert_eq!(named[0]["served_account_id"], "acct-rec");
    let unknown = served_attempt_reports(Some(vec![OBSERVE_SUCCESS]), None, None, 200, None).await;
    assert!(unknown[0].get("attempt_outcome").is_none(), "{unknown:?}");
    assert!(unknown[0].get("served_account_id").is_none(), "{unknown:?}");
}

#[tokio::test]
async fn after_a_move_a_success_names_the_offered_account() {
    let reports = served_attempt_reports(
        Some(vec![OBSERVE_SUCCESS]),
        Some("acct-1"),
        None,
        200,
        Some("acct-2"),
    )
    .await;
    assert_eq!(
        reports[0]["attempt_outcome"],
        json!({"status": "served"}),
        "{reports:?}"
    );
    assert_eq!(reports[0]["served_account_id"], "acct-2");
}

/// Writes `bytes`, a request exactly as broca sent it, under `BROCA_HEAD_TURN_SAMPLE_DIR` when
/// set, for routing to check against its parser.
fn head_turn_sample(name: &str, bytes: &[u8]) {
    if let Some(directory) = std::env::var_os("BROCA_HEAD_TURN_SAMPLE_DIR") {
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(std::path::PathBuf::from(directory).join(name), bytes).unwrap();
    }
}

/// An admission for a head's turn, with or without the mark.
fn head_turn_params(head_turn: bool) -> Value {
    let candidates = Candidates::from_listing(&two_accounts(), AuthMethod::Oauth, "anthropic");
    account_for_params(&AccountForRequest {
        account_route: None,
        pool: None,
        credential_id: None,
        service_tier: None,
        decision_id: None,
        provider: "anthropic",
        model: "model-a",
        conversation_key: "broca-session:abc",
        admission_id: "run-1",
        initial_input_bytes: 42,
        candidates: &candidates,
        hold_cap: AccountHoldCap::default(),
        head_turn,
        warm_credential: None,
    })
}

/// Any other run is asked unmarked, even of a router that declares the mark.
#[tokio::test]
async fn a_run_that_isnt_a_heads_turn_is_never_marked() {
    use cortexkit_role_routing::capabilities::ACCOUNT_HEAD_TURN;
    let chosen = FakeRouting::choosing("acct-a", "credential-a");
    let routing = Arc::new(FakeRouting {
        reply: Mutex::new(chosen.reply.lock().unwrap().clone()),
        declared: Some(vec![ACCOUNT_HEAD_TURN]),
        ..FakeRouting::default()
    });
    client(&routing)
        .account_for(
            head_turn_params(false),
            tokio::time::Instant::now() + ADMISSION_BUDGET,
        )
        .await;
    head_turn_sample(
        "worker-run.account_for.json",
        &routing.request_bytes.lock().unwrap()[0],
    );
    let requests = routing.requests.lock().unwrap();
    assert!(requests[0]["params"].get("head_turn").is_none());
}

/// A head's turn carries `head_turn: true`; every other run carries no member, so its params
/// are unchanged.
#[test]
fn only_a_heads_turn_is_marked_in_account_for() {
    let marked = head_turn_params(true);
    let mut plain = head_turn_params(false);
    assert_eq!(marked["head_turn"], json!(true));
    assert!(plain.get("head_turn").is_none(), "{plain}");
    plain["head_turn"] = json!(true);
    assert_eq!(plain, marked, "the mark is the only difference");
    // Routing's own parser admits the mark from a router that declares it, and refuses it
    // from one that doesn't.
    use cortexkit_role_routing::account::parse_account_for_request_serving;
    use cortexkit_role_routing::capabilities::ACCOUNT_HEAD_TURN;
    assert!(
        parse_account_for_request_serving(&marked, &[ACCOUNT_HEAD_TURN])
            .unwrap()
            .head_turn
    );
    assert!(parse_account_for_request_serving::<&str>(&marked, &[]).is_err());
}

/// The mark goes only to a router that declares `account_head_turn`. One that doesn't, or
/// whose description can't be read, is asked as for any other run.
#[tokio::test]
async fn a_heads_turn_is_marked_only_for_a_router_that_declares_it() {
    use cortexkit_role_routing::capabilities::ACCOUNT_HEAD_TURN;
    for (declared, sent) in [
        (Some(vec![ACCOUNT_HEAD_TURN]), true),
        (Some(vec![]), false),
        (None, false),
    ] {
        let routing = FakeRouting::choosing("acct-a", "credential-a");
        let routing = Arc::new(FakeRouting {
            reply: Mutex::new(routing.reply.lock().unwrap().clone()),
            declared: declared.clone(),
            ..FakeRouting::default()
        });
        let outcome = client(&routing)
            .account_for(
                head_turn_params(true),
                tokio::time::Instant::now() + ADMISSION_BUDGET,
            )
            .await;
        assert!(
            matches!(outcome, AccountForOutcome::Chosen { .. }),
            "{declared:?}"
        );
        head_turn_sample(
            match &declared {
                Some(groups) if groups.contains(&ACCOUNT_HEAD_TURN) => "head-run.account_for.json",
                Some(_) => "head-run.undeclared-router.account_for.json",
                None => "head-run.unreadable-description.account_for.json",
            },
            &routing.request_bytes.lock().unwrap()[0],
        );
        let requests = routing.requests.lock().unwrap();
        assert_eq!(requests.len(), 1, "{declared:?}");
        let mut expected = head_turn_params(sent);
        if !sent {
            expected.as_object_mut().unwrap().remove("head_turn");
        }
        assert_eq!(requests[0]["params"], expected, "{declared:?}");
    }
}

/// A head's turn that hits a wall says so when it asks for another account, to a router that
/// declares `account_head_turn`, and asks as any other run otherwise.
#[tokio::test]
async fn a_heads_continue_is_marked_only_for_a_router_that_declares_it() {
    use cortexkit_role_routing::capabilities::{ACCOUNT_CONTINUE, ACCOUNT_HEAD_TURN};
    let selection = continue_selection();
    let config = continue_config();
    let refused = vec![broca_session_loop::account_move::Refusal::usage_limit(
        "acct-a",
    )];
    let mut wall = continue_wall(&selection, &config, &refused, false);
    wall.head_turn = true;
    let request = continue_request(&wall).unwrap();
    assert!(request.head_turn);
    let unmarked = {
        let mut plain = continue_wall(&selection, &config, &refused, false);
        plain.head_turn = false;
        serde_json::to_value(continue_request(&plain).unwrap()).unwrap()
    };
    assert!(unmarked.get("head_turn").is_none(), "{unmarked}");
    let mut marked = unmarked.clone();
    marked["head_turn"] = json!(true);
    assert_eq!(serde_json::to_value(&request).unwrap(), marked);
    // Routing's own parser reads the marked question back when it declares the mark.
    let describe = cortexkit_role_routing::describe::RoleDescribe::new(Vec::new(), false)
        .with_capability(ACCOUNT_CONTINUE)
        .with_capability(ACCOUNT_HEAD_TURN);
    let parsed =
        cortexkit_role_routing::account_continue::parse_continue_request(&marked, &describe)
            .unwrap();
    assert!(parsed.same_question(&request));
    for (head_turn_declared, expected) in [(true, &marked), (false, &unmarked)] {
        let mut declared = vec![
            ACCOUNT_CONTINUE,
            crate::routing_capabilities::ACCOUNT_CONTINUE_RESUME,
        ];
        if head_turn_declared {
            declared.push(ACCOUNT_HEAD_TURN);
        }
        let routing = Arc::new(FakeRouting {
            declared: Some(declared),
            ..FakeRouting::default()
        });
        client(&routing)
            .account_continue(
                true,
                &request,
                tokio::time::Instant::now() + ADMISSION_BUDGET,
            )
            .await;
        head_turn_sample(
            if head_turn_declared {
                "head-run.continue.account_for.json"
            } else {
                "head-run.continue.undeclared-router.account_for.json"
            },
            &routing.request_bytes.lock().unwrap()[0],
        );
        let requests = routing.requests.lock().unwrap();
        assert_eq!(requests.len(), 1, "{head_turn_declared}");
        assert_eq!(&requests[0]["params"], expected, "{head_turn_declared}");
    }
}

/// Writes a `route.account_for` request a moved session's first run sent, for routing's
/// readers, when `BROCA_WARM_CREDENTIAL_SAMPLE_DIR` names a folder.
fn warm_credential_sample(name: &str, bytes: &[u8]) {
    if let Some(directory) = std::env::var_os("BROCA_WARM_CREDENTIAL_SAMPLE_DIR") {
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(std::path::PathBuf::from(directory).join(name), bytes).unwrap();
    }
}

/// The params a run sends to a router declaring `declared`, given the moved session's last
/// credential `warm` and, when `pinned`, an account the caller named.
async fn warm_credential_request(
    declared: Option<Vec<&'static str>>,
    warm: Option<&str>,
    pinned: bool,
    sample: Option<&str>,
) -> Value {
    let chosen = FakeRouting::choosing("acct-b", "oauth:anthropic:acct-b");
    let routing = Arc::new(FakeRouting {
        reply: Mutex::new(chosen.reply.lock().unwrap().clone()),
        declared,
        ..FakeRouting::default()
    });
    let static_credential = CredentialId::parse(if pinned {
        "oauth:anthropic:acct-b"
    } else {
        "oauth:anthropic"
    })
    .unwrap();
    choose_account(
        &client(&routing),
        ChoiceInputs {
            catalog_serves: &|_: &str| true,
            account_route: None,
            pool: None,
            credential_id: None,
            service_tier: None,
            decision_id: None,
            hold_cap: Default::default(),
            conversation_key: None,
            inherited_conversation_key: None,
            static_credential: &static_credential,
            caller_named_account: pinned,
            model: "claude-opus-5-5",
            session: &session(),
            send_id: None,
            run_id: "run-1",
            initial_input_bytes: 42,
            head_turn: false,
            warm_credential: warm,
        },
        async { Some(two_accounts()) },
        tokio::time::Instant::now() + ADMISSION_BUDGET,
    )
    .await
    .unwrap();
    if let Some(name) = sample {
        warm_credential_sample(name, &routing.request_bytes.lock().unwrap()[0]);
    }
    let requests = routing.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    requests[0]["params"].clone()
}

/// A moved session's first run here names the credential it last ran on, and routing's own
/// parser reads it back from a router that declares `account_warm_credential`. Nothing else in
/// the request changes.
#[tokio::test]
async fn a_moved_sessions_first_run_names_its_last_credential() {
    use cortexkit_role_routing::account::parse_account_for_request_serving;
    use cortexkit_role_routing::capabilities::ACCOUNT_WARM_CREDENTIAL;
    let declared = Some(vec![ACCOUNT_WARM_CREDENTIAL]);
    let warm = warm_credential_request(
        declared.clone(),
        Some("oauth:anthropic:acct-b"),
        false,
        Some("moved-session-first-run.account_for.json"),
    )
    .await;
    assert_eq!(warm["warm_credential"], json!("oauth:anthropic:acct-b"));
    let parsed = parse_account_for_request_serving(&warm, &[ACCOUNT_WARM_CREDENTIAL]).unwrap();
    assert_eq!(
        parsed.warm_credential.as_deref(),
        Some("oauth:anthropic:acct-b")
    );
    let mut plain =
        warm_credential_request(declared, None, false, Some("session-run.account_for.json")).await;
    assert!(plain.get("warm_credential").is_none(), "{plain}");
    plain["warm_credential"] = json!("oauth:anthropic:acct-b");
    assert_eq!(plain, warm, "the credential is the only difference");
}

/// A router that doesn't declare `account_warm_credential`, or whose description can't be
/// read, refuses the member, so it is asked as for any other run.
#[tokio::test]
async fn the_last_credential_goes_only_to_a_router_that_declares_it() {
    for declared in [Some(vec![]), None] {
        let params = warm_credential_request(
            declared.clone(),
            Some("oauth:anthropic:acct-b"),
            false,
            None,
        )
        .await;
        assert!(
            params.get("warm_credential").is_none(),
            "{declared:?}: {params}"
        );
    }
}

/// The last credential isn't sent when routing could never pick it, because this computer
/// doesn't offer it, or when the caller named the account, which routing follows instead.
#[tokio::test]
async fn the_last_credential_is_sent_only_when_routing_could_pick_it() {
    use cortexkit_role_routing::capabilities::ACCOUNT_WARM_CREDENTIAL;
    let declared = Some(vec![ACCOUNT_WARM_CREDENTIAL]);
    let not_offered = warm_credential_request(
        declared.clone(),
        Some("oauth:anthropic:acct-gone"),
        false,
        None,
    )
    .await;
    assert!(
        not_offered.get("warm_credential").is_none(),
        "{not_offered}"
    );
    let pinned =
        warm_credential_request(declared, Some("oauth:anthropic:acct-b"), true, None).await;
    assert!(pinned.get("warm_credential").is_none(), "{pinned}");
}

/// The routing calls of a fast run on a route that serves fast as a model of its own (Kimi's
/// `k3.1-pro-highspeed` twin of `k3.1-pro`), written under `BROCA_SPEED_TWIN_ROUTING_SAMPLES`
/// when set, for routing to check against its handlers. Routing is asked for the BASE model at
/// `service_tier: fast`: broca picks the twin id after routing answers, when it builds the
/// run's render config, and sends it only to the provider. The reports name no model, tier or speed, so they read as for any run.
#[tokio::test]
async fn speed_twin_routing_samples() {
    let Some(dir) = std::env::var_os("BROCA_SPEED_TWIN_ROUTING_SAMPLES") else {
        return;
    };
    let dir = std::path::PathBuf::from(dir);
    std::fs::create_dir_all(&dir).unwrap();
    let write = |name: &str, bytes: &[u8]| std::fs::write(dir.join(name), bytes).unwrap();
    let provider = "kimi-code-plan-global";
    let listing = listing(vec![row(
        "apikey:kimi-code-plan-global",
        None,
        provider,
        "apikey",
    )]);
    let candidates = Candidates::api_keys(&listing, provider, &|_| true);
    let params = account_for_params(&AccountForRequest {
        account_route: None,
        pool: None,
        credential_id: None,
        service_tier: Some("fast"),
        decision_id: None,
        provider,
        model: "k3.1-pro",
        conversation_key: "broca-session:abc",
        admission_id: "run-1",
        initial_input_bytes: 42,
        candidates: &candidates,
        hold_cap: AccountHoldCap::default(),
        head_turn: false,
        warm_credential: None,
    });
    assert_eq!(params["model"], "k3.1-pro");
    assert_eq!(params["service_tier"], "fast");
    // Through the client, so the sample is the request's bytes as broca sends them, to a
    // router that serves service tiers.
    // Routing admits an API key as the account whose id is the credential id, and broca
    // names that account on the served attempt.
    let key = "apikey:kimi-code-plan-global";
    let chosen = FakeRouting::choosing(key, key);
    let routing = Arc::new(FakeRouting {
        reply: Mutex::new(chosen.reply.lock().unwrap().clone()),
        tiers: true,
        ..FakeRouting::default()
    });
    client(&routing)
        .account_for(params, tokio::time::Instant::now() + ADMISSION_BUDGET)
        .await;
    let sent = routing.request_bytes.lock().unwrap()[0].clone();
    let sent_params: Value = serde_json::from_slice::<Value>(&sent).unwrap()["params"].clone();
    assert_eq!(
        sent_params["service_tier"], "fast",
        "the router is asked for the tier"
    );
    write("account_for.json", &sent);
    let pretty = |value: Value| serde_json::to_vec_pretty(&value).unwrap();
    write(
        "admission_started.json",
        &pretty(admission_started_body(
            "run-1:admission_started",
            "run-1",
            "run-1",
        )),
    );
    write(
        "attempt.json",
        &pretty(served_attempt_body(
            "run-1:attempt:1",
            "run-1",
            &attempt(Some(200), AttemptAccountObservation::default()),
            None,
            key,
            key,
        )),
    );
    write(
        "run_finished.json",
        &pretty(run_finished_body(
            "run-1:run_finished",
            "run-1",
            "run-1",
            broca_protocol::RunFinishReason::Completed,
            None,
        )),
    );
}
