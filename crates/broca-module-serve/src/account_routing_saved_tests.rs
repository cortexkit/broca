//! A saved admission is sent exactly as recorded, whatever the router declares now.

use super::*;
use broca_session_store::record::{
    Pause, RoutingAdmission, SpendLimitPause, SpendLimitQuestion, ValidatedRoutingAdmission,
};
use std::sync::atomic::AtomicUsize;

/// A router whose declarations a test chooses, counting every discovery call it receives and
/// keeping the params of every `route.account_for`. It answers with the same body each time.
struct Router {
    declares: bool,
    discovery: AtomicUsize,
    sent: Mutex<Vec<Value>>,
    reply: Option<Result<Vec<u8>, Vec<u8>>>,
}

impl Router {
    fn new(declares: bool, reply: Value) -> Arc<Self> {
        Self::answering(declares, serde_json::to_vec(&reply).unwrap())
    }

    /// Answers with exactly these bytes.
    fn answering(declares: bool, reply: Vec<u8>) -> Arc<Self> {
        Self::with_reply(declares, Some(Ok(reply)))
    }

    fn with_reply(declares: bool, reply: Option<Result<Vec<u8>, Vec<u8>>>) -> Arc<Self> {
        Arc::new(Self {
            declares,
            discovery: AtomicUsize::new(0),
            sent: Mutex::default(),
            reply,
        })
    }
}

#[async_trait::async_trait]
impl RoutingTransport for Router {
    async fn capability(&self, _: &str) -> crate::routing_capabilities::CapabilitySupport {
        self.discovery.fetch_add(1, Ordering::SeqCst);
        if self.declares {
            crate::routing_capabilities::CapabilitySupport::Declared
        } else {
            crate::routing_capabilities::CapabilitySupport::Unknown
        }
    }

    async fn service_tier_supported(&self) -> Result<bool, String> {
        self.discovery.fetch_add(1, Ordering::SeqCst);
        Ok(self.declares)
    }

    async fn request(&self, body: Vec<u8>) -> RoutingReply {
        let request: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(request["method"], ACCOUNT_FOR_OP);
        self.sent.lock().unwrap().push(request["params"].clone());
        match &self.reply {
            Some(reply) => Ok(reply.clone()),
            None => std::future::pending().await,
        }
    }
}

/// A contract-shaped approval of the saved request on `credential`.
fn chosen(credential: &str, tier: Option<&str>) -> Value {
    let mut result = json!({
        "admission": {"id": "example-run", "state": "admitted"},
        "account": {"provider": "example-provider", "account_id": credential,
            "credential_id": credential, "method": "apikey"},
        "pin": {"id": "example-pin", "generation": 1, "affinity_expires_at_ms": 10,
            "admission_valid_until_ms": 10, "lease_valid_until_ms": 10, "mode": "admit"},
        "reason": {"code": "headroom", "decision_id": "example-decision",
            "policy_version": "example-policy", "quota_age_band": "fresh"},
    });
    if let Some(tier) = tier {
        result["service_tier_chosen"] = json!(tier);
    }
    json!({ "result": result })
}

/// A listed API key of `provider`, naming `account` as its provider account.
fn key(provider: &str, account: &str, id: &str) -> Value {
    json!({"id": id, "type": "apikey", "categories": ["llm-provider"], "state": "active",
        "record_version": 1, "operations": ["read"], "auth_method": "apikey",
        "account_id": account, "provider_ids": [provider], "serves": ["example-vendor"]})
}

/// The vault's current listing: `(account, credential)` keys of `provider`.
fn listing_of(provider: &str, keys: &[(&str, &str)]) -> ScopedList {
    serde_json::from_value(json!({
        "credentials": keys.iter().map(|(account, id)| key(provider, account, id))
            .collect::<Vec<_>>(),
        "grants": 1, "grant_tuples": [], "view": "example-view-now",
    }))
    .unwrap()
}

fn listing(ids: &[&str]) -> ScopedList {
    let keys: Vec<_> = ids.iter().map(|id| (*id, *id)).collect();
    listing_of("example-provider", &keys)
}

/// The request a refused admission sent, with `extra` members, as a spending pause keeps it.
fn saved(extra: Value) -> (Value, ValidatedRoutingAdmission) {
    saved_request(
        "example-provider",
        "example-run",
        &[("apikey:a", "apikey:a"), ("apikey:b", "apikey:b")],
        extra,
    )
}

/// A saved request of `admission_id` to `provider`, offering `(account, credential)` keys.
fn saved_request(
    provider: &str,
    admission_id: &str,
    offered: &[(&str, &str)],
    extra: Value,
) -> (Value, ValidatedRoutingAdmission) {
    let accounts: Vec<Value> = offered
        .iter()
        .map(|(account, credential)| json!({"account_id": account, "credential_id": credential}))
        .collect();
    let mut params = json!({
        "provider": provider, "model": "example-model",
        "affinity_model": "example-model", "conversation_key": "example-key",
        "admission_id": admission_id, "mode": "admit", "caller": {"runner": "broca"},
        "initial_input_bytes": 10, "initial_input_estimated": true, "hold_wait_max_s": 0,
        "candidates": {"view_digest": "example-view", "accounts": accounts},
    });
    params
        .as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    let envelope = json!({"params": params, "auth_method": "apikey",
        "conversation_key_source": "caller"});
    let pause = Pause {
        run_id: admission_id.into(),
        reason: PauseReason::SpendLimit,
        ts_ms: None,
        error: None,
        account_limit: None,
        spend_limit: Some(Box::new(SpendLimitPause {
            detail: serde_json::from_value(json!({"limit": {"scope": "overall",
                "period": "day", "limit_nanos": 20, "spent_nanos": 20, "resets_at_ms": 30}}))
            .unwrap(),
            request_id: admission_id.into(),
            question: SpendLimitQuestion::RoutingAdmission,
        })),
        unsettled: None,
        routing_admission: Some(Box::new(
            RoutingAdmission::from_json(envelope, admission_id, false).unwrap(),
        )),
    };
    let validated = pause.validated_routing_admission(false).unwrap().unwrap();
    (params, validated)
}

async fn replay(
    router: &Arc<Router>,
    saved: &ValidatedRoutingAdmission,
    now: &[&str],
) -> Result<AccountChoice, ChoiceRefusal> {
    replay_listed(router, saved, &listing(now)).await
}

async fn replay_listed(
    router: &Arc<Router>,
    saved: &ValidatedRoutingAdmission,
    listing: &ScopedList,
) -> Result<AccountChoice, ChoiceRefusal> {
    let client = RoutingClient::new(router.clone(), AccountSelectionConfig::default());
    let cache = ListingCache::default();
    cache.store(listing.clone());
    replay_saved_admission(&client, saved, &cache, &|_| false, None).await
}

#[tokio::test]
async fn waiting_repeat_sends_exact_routing_params_and_keeps_same_card_quiet() {
    let stop = tokio_util::sync::CancellationToken::new();
    for (prior, returned, same) in [
        (Some("original"), Some("original"), true),
        (Some("original"), Some("replacement"), false),
        (Some("original"), None, false),
        (None, None, true),
    ] {
        let (params, saved) = saved(json!({"service_tier":"ultrafast"}));
        let detail =
            broca_protocol::SpendLimitReached::new(broca_protocol::spend_budget::SpendLimit::new(
                broca_protocol::spend_budget::Scope::Overall,
                broca_protocol::spend_budget::Period::Day,
                20,
                21,
                100,
            ));
        let mut baseline = detail.clone();
        baseline.card_id = prior.map(str::to_owned);
        let mut detail = serde_json::to_value(detail).unwrap();
        if let Some(id) = returned {
            detail["card_id"] = json!(id);
        }
        let error = json!({"code":SPEND_LIMIT_REACHED, "detail": detail});
        let router = Router::with_reply(false, Some(Err(serde_json::to_vec(&error).unwrap())));
        let client = RoutingClient::new(router.clone(), AccountSelectionConfig::default());
        let question = WaitingAdmission {
            saved,
            started_scope: None,
            scope: None,
            baseline,
        };
        let logs = broca_test_support::LogCapture::new();
        let answer = logs
            .scope_future(client.repeat_waiting_admission(&question, &stop))
            .await;
        assert!(if same {
            matches!(answer, AdmissionRepeat::SameLimit)
        } else {
            matches!(answer, AdmissionRepeat::Changed)
        });
        assert!(
            logs.events().is_empty(),
            "the probe does not log the refusal"
        );
        assert_eq!(*router.sent.lock().unwrap(), vec![params.clone()]);
        assert_eq!(router.discovery.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn waiting_repeat_recognizes_only_the_matching_routing_decline() {
    let stop = tokio_util::sync::CancellationToken::new();
    for (returned, matches) in [(Some("old"), true), (Some("other"), false), (None, false)] {
        let (params, saved) = saved(json!({}));
        let baseline = serde_json::from_value(json!({"limit": {
            "scope": "overall", "period": "day", "limit_nanos": 20, "spent_nanos": 21, "resets_at_ms": 100
        }, "card_id": "old"})).unwrap();
        let mut detail = json!({"limit": {
            "scope": "overall", "period": "day", "limit_nanos": 20, "spent_nanos": 21, "resets_at_ms": 100,
            "reason": "declined"
        }});
        if let Some(card) = returned {
            detail["card_id"] = json!(card);
        }
        let reply =
            serde_json::to_vec(&json!({"code": SPEND_LIMIT_REACHED, "detail": detail})).unwrap();
        let router = Router::with_reply(false, Some(Err(reply.clone())));
        let client = RoutingClient::new(router.clone(), AccountSelectionConfig::default());
        let question = WaitingAdmission {
            saved,
            started_scope: None,
            scope: None,
            baseline,
        };
        match client.repeat_waiting_admission(&question, &stop).await {
            AdmissionRepeat::Declined(raw) if matches => assert_eq!(raw, reply),
            AdmissionRepeat::Changed if !matches => {}
            _ => panic!("the reply must match the waiting card to hand off a decline"),
        }
        assert_eq!(*router.sent.lock().unwrap(), vec![params]);
    }
}

#[tokio::test]
async fn waiting_repeat_recognizes_routing_grants_and_leaves_the_account_for_replay() {
    let (params, saved) = saved(json!({}));
    let question = WaitingAdmission {
        saved,
        started_scope: None,
        scope: None,
        baseline: serde_json::from_value(json!({"limit": {"scope": "overall", "period": "day", "limit_nanos": 20, "spent_nanos": 21, "resets_at_ms": 100}, "card_id": "original"})).unwrap(),
    };
    let stop = tokio_util::sync::CancellationToken::new();
    let mut reply = chosen("apikey:a", None);
    reply["result"]["budget_hold"] = json!({"hold_id":"example-hold", "expires_at_ms":30});
    let router = Router::new(false, reply);
    let client = RoutingClient::new(router.clone(), AccountSelectionConfig::default());
    assert!(matches!(
        client.repeat_waiting_admission(&question, &stop).await,
        AdmissionRepeat::Granted
    ));
    assert_eq!(client.counters.get("routed"), 0);
    let choice = replay(&router, &question.saved, &["apikey:a"])
        .await
        .unwrap();
    assert!(
        matches!(choice, AccountChoice::Routed { budget_hold: Some(hold), .. } if hold.hold_id == "example-hold")
    );
    assert_eq!(*router.sent.lock().unwrap(), vec![params; 2]);
}

/// What a repeated question makes of an answer that isn't a limit: only a whole yes to this
/// admission is a grant, and a question that never reached Routing leaves the turn asleep.
#[tokio::test]
async fn waiting_repeat_sorts_every_other_routing_answer() {
    let stop = tokio_util::sync::CancellationToken::new();
    let granted = chosen("apikey:a", None);
    let mut another = granted.clone();
    another["result"]["admission"]["id"] = json!("another-run");
    let mut no_account = granted.clone();
    no_account["result"]
        .as_object_mut()
        .unwrap()
        .remove("account");
    let code = |code: &str| Err(serde_json::to_vec(&json!({"code": code})).unwrap());
    let ok = |body: Value| Ok(serde_json::to_vec(&body).unwrap());
    for (name, reply, expected) in [
        ("granted", ok(granted), "granted"),
        ("another admission", ok(another), "changed"),
        ("no account", ok(no_account), "changed"),
        ("unreadable", Err(b"[".to_vec()), "changed"),
        ("routing's own refusal", code("no_account"), "changed"),
        ("restarting", code("module_reloading"), "unanswered"),
        ("not installed", code("unknown_module"), "unanswered"),
    ] {
        let (_, saved) = saved(json!({}));
        let question = WaitingAdmission {
            saved,
            started_scope: None,
            scope: None,
            baseline: example_baseline(),
        };
        let router = Router::with_reply(false, Some(reply));
        let client = RoutingClient::new(router.clone(), AccountSelectionConfig::default());
        let answer = match client.repeat_waiting_admission(&question, &stop).await {
            AdmissionRepeat::Unanswered => "unanswered",
            AdmissionRepeat::SameLimit => "same limit",
            AdmissionRepeat::Changed => "changed",
            AdmissionRepeat::Granted => "granted",
            AdmissionRepeat::Declined(_) => "declined",
        };
        assert_eq!(answer, expected, "{name}");
    }
}

fn example_baseline() -> broca_protocol::SpendLimitReached {
    serde_json::from_value(json!({"limit": {"scope": "overall", "period": "day",
        "limit_nanos": 20, "spent_nanos": 21, "resets_at_ms": 100}, "card_id": "original"}))
    .unwrap()
}

/// Routing is asked again only for the owner whose turn waits, also after its epoch rose.
#[tokio::test]
async fn waiting_repeat_asks_routing_only_under_the_scope_that_started_the_turn() {
    let stop = tokio_util::sync::CancellationToken::new();
    let scope = |scope_ref: &str, scope_epoch: u64| -> broca_protocol::SessionScope {
        serde_json::from_value(json!({
            "owner": broca_protocol::BindPrincipal::Reserved { module_id: "prefrontal".into() },
            "ref": scope_ref,
            "scope_epoch": scope_epoch,
        }))
        .unwrap()
    };
    for (name, started, now, asked) in [
        ("none", None, None, true),
        ("the same", Some(("head", 3)), Some(("head", 3)), true),
        ("a later epoch", Some(("head", 3)), Some(("head", 4)), true),
        (
            "an earlier epoch",
            Some(("head", 3)),
            Some(("head", 2)),
            false,
        ),
        ("another chat", Some(("head", 3)), Some(("other", 3)), false),
        ("gone", Some(("head", 3)), None, false),
        ("new", None, Some(("head", 3)), false),
    ] {
        let (_, saved) = saved(json!({}));
        let question = WaitingAdmission {
            saved,
            started_scope: started.map(|(name, epoch)| scope(name, epoch)),
            scope: now.map(|(name, epoch)| scope(name, epoch)),
            baseline: example_baseline(),
        };
        let router = Router::new(false, chosen("apikey:a", None));
        let client = RoutingClient::new(router.clone(), AccountSelectionConfig::default());
        let answer = client.repeat_waiting_admission(&question, &stop).await;
        assert_eq!(matches!(answer, AdmissionRepeat::Granted), asked, "{name}");
        assert_eq!(
            router.sent.lock().unwrap().len(),
            usize::from(asked),
            "{name}"
        );
    }
}

#[tokio::test]
async fn checked_dispatch_exposes_the_admission_and_hold_ends_without_treating_them_as_a_clock() {
    let (params, saved) = saved(json!({}));
    let mut reply = chosen("apikey:a", None);
    reply["result"]["pin"]["admission_valid_until_ms"] = json!(20);
    reply["result"]["budget_hold"] = json!({"hold_id": "example-hold", "expires_at_ms": 30});

    let router = Router::new(false, reply.clone());
    let client = RoutingClient::new(router.clone(), AccountSelectionConfig::default());
    let deadline = tokio::time::Instant::now() + ADMISSION_BUDGET;
    let (outcome, admission_end) = client.account_for_saved(&saved, deadline).await;
    assert!(
        matches!(outcome, AccountForOutcome::Chosen { budget_hold: Some(hold), .. }
        if hold.expires_at_ms == 30)
    );
    assert_eq!(admission_end, Some(20));
    assert_eq!(
        router.sent.lock().unwrap().as_slice(),
        std::slice::from_ref(&params)
    );
    assert_eq!(client.counters.get("routed"), 0);

    for (object, field) in [
        ("pin", "admission_valid_until_ms"),
        ("budget_hold", "expires_at_ms"),
        ("account", "method"),
    ] {
        let mut malformed = reply.clone();
        malformed["result"][object]
            .as_object_mut()
            .unwrap()
            .remove(field);
        let router = Router::new(false, malformed);
        let client = RoutingClient::new(router.clone(), AccountSelectionConfig::default());
        let deadline = tokio::time::Instant::now() + ADMISSION_BUDGET;
        let (outcome, admission_end) = client.account_for_saved(&saved, deadline).await;
        assert!(
            matches!(outcome, AccountForOutcome::Unreachable(_)),
            "missing {field}"
        );
        assert_eq!(admission_end, None, "missing {field}");
        assert_eq!(
            router.sent.lock().unwrap().as_slice(),
            std::slice::from_ref(&params)
        );
    }
}

#[tokio::test(start_paused = true)]
async fn checked_dispatch_uses_the_absolute_deadline_but_spending_replay_keeps_its_budget() {
    let (params, saved) = saved(json!({}));
    let router = Router::with_reply(false, None);
    let client = RoutingClient::new(router.clone(), AccountSelectionConfig::default());
    let start = tokio::time::Instant::now();
    let deadline = start + Duration::from_millis(100);
    tokio::time::advance(Duration::from_millis(40)).await;
    let (outcome, admission_end) = client.account_for_saved(&saved, deadline).await;
    assert!(matches!(outcome, AccountForOutcome::NoDecisionWithinBudget));
    assert_eq!(admission_end, None);
    assert!((deadline..=deadline + Duration::from_millis(1)).contains(&tokio::time::Instant::now()));

    let start = tokio::time::Instant::now();
    let choice = replay(&router, &saved, &["apikey:a"]).await;
    assert!(
        matches!(choice, Err(ChoiceRefusal::Unavailable(unavailable))
        if unavailable == RoutingUnavailable::no_decision_within_budget(1500))
    );
    assert!((Duration::from_millis(1500)..=Duration::from_millis(1501))
        .contains(&(tokio::time::Instant::now() - start)));
    assert_eq!(*router.sent.lock().unwrap(), [params.clone(), params]);
    assert_eq!(router.discovery.load(Ordering::SeqCst), 0);
}

type LogFields = BTreeMap<String, String>;
type LogEvent = (tracing::Level, LogFields);

struct AccountLogs(Arc<Mutex<Vec<LogEvent>>>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for AccountLogs {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        struct Fields(LogFields);
        impl tracing::field::Visit for Fields {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.0.insert(field.name().into(), format!("{value:?}"));
            }

            fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                self.0.insert(field.name().into(), value.into());
            }
        }

        if event.metadata().target() == "accounts" {
            let mut fields = Fields(BTreeMap::new());
            event.record(&mut fields);
            self.0
                .lock()
                .unwrap()
                .push((*event.metadata().level(), fields.0));
        }
    }
}

#[tokio::test]
async fn spending_replay_keeps_its_mapping_counters_and_log_sentences() {
    use tracing::instrument::WithSubscriber;
    use tracing_subscriber::prelude::*;

    let (_, saved) = saved(json!({}));
    let reply = |value| Ok(serde_json::to_vec(&value).unwrap());
    let refusal = |code| {
        Err(serde_json::to_vec(&json!({"code": code,
        "message": "private-router-message", "detail": {"private": "private-router-detail"}}))
        .unwrap())
    };
    for (expected, answer, counter, warning) in [
        (
            "routed",
            reply(chosen("apikey:a", None)),
            Some("routed"),
            None,
        ),
        (
            "invalid_pick",
            reply(chosen("apikey:b", None)),
            Some("invalid_pick"),
            Some(
                "routing approved an account the saved admission did not offer, or broca no \
                  longer offers; the run keeps waiting on its spending pause",
            ),
        ),
        (
            "tier_refused",
            reply(chosen("apikey:a", Some("fast"))),
            Some("tier_refused"),
            Some("the run keeps waiting on its spending pause"),
        ),
        (
            "admission_conflict",
            refusal("admission_conflict"),
            Some("refused"),
            None,
        ),
        (
            "unreachable",
            refusal("auth_required"),
            None,
            Some(
                "routing gave the saved admission no account; the run keeps waiting on its \
                  spending pause",
            ),
        ),
    ] {
        let router = Router::with_reply(false, Some(answer));
        let client = RoutingClient::new(router.clone(), AccountSelectionConfig::default());
        let cache = ListingCache::default();
        cache.store(listing(&["apikey:a"]));
        let events = Arc::new(Mutex::new(Vec::new()));
        broca_test_support::keep_log_interest();
        let subscriber = tracing_subscriber::registry().with(AccountLogs(events.clone()));
        let choice = replay_saved_admission(&client, &saved, &cache, &|_| false, None)
            .with_subscriber(subscriber)
            .await;
        let kind = match &choice {
            Ok(AccountChoice::Routed { .. }) => "routed",
            Err(ChoiceRefusal::Unavailable(unavailable)) => unavailable.reason.as_str(),
            Err(ChoiceRefusal::ServiceTier(_)) => "tier_refused",
            Err(ChoiceRefusal::Refused(refusal)) => {
                assert_eq!(
                    refusal.routing_detail.as_deref(),
                    Some(&json!({"private": "private-router-detail"}))
                );
                refusal.routing_code.as_str()
            }
            _ => panic!("unexpected spending replay result: {choice:?}"),
        };
        assert_eq!(kind, expected);
        let incremented: Vec<_> = client
            .counters
            .snapshot()
            .as_object()
            .unwrap()
            .iter()
            .filter(|(_, count)| count.as_u64().unwrap() != 0)
            .map(|(name, count)| (name.clone(), count.as_u64().unwrap()))
            .collect();
        assert_eq!(
            incremented,
            counter
                .map(|name| (name.to_owned(), 1))
                .into_iter()
                .collect::<Vec<_>>(),
            "{expected}"
        );
        let events = events.lock().unwrap();
        let warnings: Vec<_> = events
            .iter()
            .filter(|(level, _)| *level == tracing::Level::WARN)
            .map(|(_, fields)| fields["message"].as_str())
            .collect();
        assert_eq!(
            warnings,
            warning.into_iter().collect::<Vec<_>>(),
            "{expected}"
        );
        if matches!(expected, "admission_conflict" | "unreachable") {
            let refusal = events
                .iter()
                .find(|(_, fields)| fields["message"] == "route.account_for refusal")
                .unwrap();
            assert_eq!(refusal.1["error_message"], "<none>");
            assert!(!format!("{events:?}").contains("private-router-"));
        }
        assert_eq!(router.sent.lock().unwrap().len(), 1);
    }
}

#[tokio::test]
async fn a_stale_login_list_cannot_authorize_a_saved_admission() {
    let (_, saved) = saved(json!({}));
    let router = Router::new(false, chosen("apikey:a", None));
    let client = RoutingClient::new(router, AccountSelectionConfig::default());
    let cache = ListingCache::default();
    cache.store(listing(&["apikey:a"]));
    tokio::time::pause();
    tokio::time::advance(LISTING_MAX_AGE).await;
    tokio::time::resume();
    assert!(
        replay_saved_admission(&client, &saved, &cache, &|_| false, None)
            .await
            .is_err()
    );
    cache.store(listing(&["apikey:a"]));
    assert!(
        replay_saved_admission(&client, &saved, &cache, &|_| false, None)
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn a_saved_admission_keeps_members_a_router_now_lacks_without_asking_it() {
    let (params, saved) = saved(json!({"service_tier": "fast", "head_turn": true,
        "warm_credential": "apikey:a"}));
    let router = Router::new(false, chosen("apikey:a", Some("fast")));
    let choice = replay(&router, &saved, &["apikey:a", "apikey:b"]).await;
    assert!(
        matches!(&choice, Ok(AccountChoice::Routed { service_tier_chosen: Some(tier), .. })
            if tier == "fast"),
        "{choice:?}"
    );
    assert_eq!(
        *router.sent.lock().unwrap(),
        [params],
        "the exact saved params"
    );
    assert_eq!(
        router.discovery.load(Ordering::SeqCst),
        0,
        "nothing is negotiated again"
    );
}

#[tokio::test]
async fn a_saved_admission_without_optional_members_gains_none_from_a_router_that_declares_them() {
    let (params, saved) = saved(json!({}));
    let router = Router::new(true, chosen("apikey:b", None));
    let choice = replay(&router, &saved, &["apikey:a", "apikey:b"]).await;
    assert!(
        matches!(&choice, Ok(AccountChoice::Routed { credential_id, service_tier_chosen: Some(level), .. })
            if credential_id == "apikey:b" && level == "standard"),
        "a tierless request is approved at Standard: {choice:?}"
    );
    assert_eq!(*router.sent.lock().unwrap(), [params]);
    assert_eq!(router.discovery.load(Ordering::SeqCst), 0);
}

/// A saved request that named no tier, because the router of the time took none, is approved
/// at Standard whether the answer omits its level or names Standard. Without a decision id a
/// faster level is refused; with one, the answer names the level the decision fixed.
#[tokio::test]
async fn a_tierless_saved_admission_is_standard_unless_its_decision_fixed_a_level() {
    for (decision, answered, expected) in [
        (false, None, Some("standard")),
        (false, Some("standard"), Some("standard")),
        (false, Some("fast"), None),
        (false, Some("ultrafast"), None),
        (false, Some("flex"), None),
        (false, Some("turbo"), None),
        (true, None, Some("standard")),
        (true, Some("standard"), Some("standard")),
        (true, Some("fast"), Some("fast")),
        (true, Some("ultrafast"), Some("ultrafast")),
        (true, Some("flex"), Some("flex")),
        (true, Some("turbo"), None),
    ] {
        let extra = if decision {
            json!({"decision_id": "example-decision"})
        } else {
            json!({})
        };
        let (params, saved) = saved(extra);
        let router = Router::new(false, chosen("apikey:a", answered));
        let choice = replay(&router, &saved, &["apikey:a", "apikey:b"]).await;
        let label = format!("decision {decision}, answered {answered:?}");
        match expected {
            Some(expected) => assert!(
                matches!(&choice, Ok(AccountChoice::Routed { service_tier_chosen: Some(level), .. })
                    if level == expected),
                "{label}: {choice:?}"
            ),
            None => assert!(
                matches!(choice, Err(ChoiceRefusal::ServiceTier(_))),
                "{label}: {choice:?}"
            ),
        }
        assert_eq!(*router.sent.lock().unwrap(), [params], "{label}");
        assert_eq!(router.discovery.load(Ordering::SeqCst), 0, "{label}");
    }
}

#[tokio::test]
async fn a_saved_decision_tier_is_checked_even_on_a_router_that_no_longer_declares_tiers() {
    let (params, saved) = saved(json!({"service_tier": "fast", "decision_id": "example-decision"}));
    let router = Router::new(false, chosen("apikey:a", Some("standard")));
    let choice = replay(&router, &saved, &["apikey:a", "apikey:b"]).await;
    assert!(
        matches!(choice, Err(ChoiceRefusal::ServiceTier(_))),
        "{choice:?}"
    );
    assert_eq!(*router.sent.lock().unwrap(), [params]);
    assert_eq!(router.discovery.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn an_offered_account_no_longer_listed_is_never_admitted() {
    let (_, saved) = saved(json!({}));
    let router = Router::new(true, chosen("apikey:b", None));
    let choice = replay(&router, &saved, &["apikey:a"]).await;
    assert!(
        matches!(choice, Err(ChoiceRefusal::Unavailable(_))),
        "{choice:?}"
    );
    let choice = replay(&router, &saved, &["apikey:a", "apikey:b"]).await;
    assert!(
        matches!(choice, Ok(AccountChoice::Routed { .. })),
        "{choice:?}"
    );
}

/// Only an approval of exactly the saved request is admitted. A malformed optional member is
/// never read as absent, and an answer for another admission, provider, sign-in method or
/// decision is refused. Absent optional members and open-ended strings are accepted.
#[tokio::test]
async fn only_an_approval_of_the_saved_request_is_admitted() {
    let (_, saved) = saved(json!({"decision_id": "example-decision"}));
    let valid = || chosen("apikey:a", None);
    let mut refused = Vec::new();
    for (label, edit) in [
        (
            "limits of the wrong type",
            json!({"limits": {"output_tokens": "many"}}),
        ),
        (
            "a limit without its source",
            json!({"limits": {"output_tokens": 64,
            "source": {}}}),
        ),
        ("null limits", json!({"limits": null})),
        (
            "a hold of the wrong type",
            json!({"budget_hold": {"hold_id": 5}}),
        ),
        ("null hold", json!({"budget_hold": null})),
        (
            "another admission",
            json!({"admission": {"id": "other-run", "state": "admitted"}}),
        ),
        ("no admission", json!({"admission": null})),
        (
            "another decision",
            json!({"reason": {"code": "decision", "decision_id": "other",
            "policy_version": "p", "quota_age_band": "fresh"}}),
        ),
        ("limits as an array", json!({"limits": [1000, 64, {}]})),
        (
            "limit sources as an array",
            json!({"limits": {"output_tokens": 64, "source": [null, {"from": "rule"}]}}),
        ),
        (
            "a limit source as an array",
            json!({"limits": {"output_tokens": 64, "source": {"output_tokens": ["rule"]}}}),
        ),
        (
            "a null limit in place of an omitted one",
            json!({"limits": {"output_tokens": 64, "context_tokens": null,
                "source": {"output_tokens": {"from": "rule"}}}}),
        ),
        (
            "a null limit source in place of an omitted one",
            json!({"limits": {"output_tokens": 64, "source": {"output_tokens":
                {"from": "rule"}, "context_tokens": null}}}),
        ),
        (
            "a hold as an array",
            json!({"budget_hold": ["example-hold", 10]}),
        ),
        (
            "a hold with an empty id",
            json!({"budget_hold": {"hold_id": "", "expires_at_ms": 10}}),
        ),
        (
            "a hold with a blank id",
            json!({"budget_hold": {"hold_id": " \t", "expires_at_ms": 10}}),
        ),
        (
            "an admission as an array",
            json!({"admission": ["example-run", "admitted"]}),
        ),
        (
            "an account as an array",
            json!({"account": ["example-provider", "apikey:a", "apikey:a", "apikey"]}),
        ),
        (
            "a pin as an array",
            json!({"pin": ["example-pin", 1, 10, 10, 10, "admit"]}),
        ),
        (
            "a reason as an array",
            json!({"reason": ["headroom", "example-decision", "example-policy", null, "fresh"]}),
        ),
        (
            "a level that is not a string",
            json!({"service_tier_chosen": 1}),
        ),
        ("a null level", json!({"service_tier_chosen": null})),
    ] {
        let mut reply = valid();
        for (member, value) in edit.as_object().unwrap() {
            reply["result"][member] = value.clone();
        }
        refused.push((label, reply));
    }
    for (label, account) in [
        ("another provider", ("provider", "other-provider")),
        ("another method", ("method", "oauth")),
    ] {
        let mut reply = valid();
        reply["result"]["account"][account.0] = json!(account.1);
        refused.push((label, reply));
    }
    let mut admitted = Vec::new();
    for (label, reply) in refused {
        let router = Router::new(true, reply);
        let choice = replay(&router, &saved, &["apikey:a", "apikey:b"]).await;
        if !matches!(choice, Err(ChoiceRefusal::Unavailable(_))) {
            admitted.push(label);
        }
    }
    assert!(admitted.is_empty(), "admitted: {admitted:?}");

    // Controls: open-ended strings, valid limits and a hold, and both left out.
    let mut reply = valid();
    reply["result"]["admission"]["state"] = json!("some-future-state");
    reply["result"]["reason"]["code"] = json!("some-future-reason");
    reply["result"]["pin"]["mode"] = json!("some-future-mode");
    reply["result"]["limits"] = json!({"output_tokens": 64, "context_tokens": 1000,
        "source": {"output_tokens": {"from": "rule"}, "context_tokens": {"from": "rule"}}});
    reply["result"]["budget_hold"] = json!({"hold_id": "example-hold", "expires_at_ms": 10});
    let router = Router::new(true, reply);
    let choice = replay(&router, &saved, &["apikey:a", "apikey:b"]).await;
    assert!(
        matches!(&choice, Ok(AccountChoice::Routed { limits: Some(limits), budget_hold: Some(_), .. })
            if limits.output_tokens == Some(64)),
        "{choice:?}"
    );
    let router = Router::new(true, valid());
    let choice = replay(&router, &saved, &["apikey:a", "apikey:b"]).await;
    assert!(
        matches!(
            &choice,
            Ok(AccountChoice::Routed {
                limits: None,
                budget_hold: None,
                ..
            })
        ),
        "{choice:?}"
    );
}

/// Older replies for requests with a caller used RFC 3339 timestamps and a numeric policy
/// version. For the same decision, accept only the corrected reply with millisecond
/// timestamps and a string policy version.
#[tokio::test]
async fn replay_requires_the_contract_reply_and_the_saved_decision() {
    const CALLER_APPROVED: &str = include_str!(
        "../tests/fixtures/route-spend-limit-v1.1/caller-bearing-with-decision-pause-then-approve.approved.reply.json"
    );
    const V1_PLAIN: &str = r#"{"result":{"account":{"account_id":"fixture-account-a","credential_id":"fixture-login-a","method":"apikey","provider":"fixture-provider"},"admission":{"id":"fixture-run-a","state":"reserved"},"budget_hold":{"expires_at_ms":1800000300000,"hold_id":"fixture-budget-hold"},"pin":{"admission_valid_until_ms":1800000060000,"affinity_expires_at_ms":1800604800000,"generation":1,"id":"fixture-pin","lease_valid_until_ms":1800000120000,"mode":"admit"},"reason":{"code":"cold_scored","decision_id":"fixture-decision-a","policy_version":"2","quota_age_band":"unknown"}}}"#;
    const V1_CALLER: &str = r#"{"result":{"account":{"account_id":"fixture-account-a","credential_id":"fixture-login-a","method":"apikey","provider":"fixture-provider","refresh_adapter":""},"admission":{"id":"fixture-run-a","state":"reserved"},"budget_hold":{"expires_at_ms":1800000300000,"hold_id":"fixture-budget-hold"},"pin":{"admission_valid_until":"2027-01-15T08:01:00Z","affinity_expires_at":"2027-01-22T08:00:00Z","generation":1,"id":"fixture-pin","lease_valid_until":"2027-01-15T08:02:00Z","mode":"conversation_lease"},"reason":{"code":"cold_scored","decision_id":"fixture-decision-a","policy_version":2,"quota_age_band":null,"quota_fetched_at":null}}}"#;
    const V1_1_PLAIN_APPROVED: &str = r#"{"result":{"account":{"account_id":"account-1","credential_id":"credential-1","method":"apikey","provider":"example-subscription"},"admission":{"id":"sample-with-decision-pause-then-approve","state":"reserved"},"budget_hold":{"expires_at_ms":1900000000000,"hold_id":"sample-hold-allow"},"limits":{"context_tokens":200000,"output_tokens":64000,"source":{"context_tokens":{"from":"catalog"},"output_tokens":{"from":"catalog"}}},"pin":{"admission_valid_until_ms":1800000060000,"affinity_expires_at_ms":1800604800000,"generation":1,"id":"pin_66acbac9a68ff98e9b7be53d","lease_valid_until_ms":1800000120000,"mode":"admit"},"reason":{"code":"cold_scored","decision_id":"dec_000000000000","policy_version":"2","quota_age_band":"full","quota_fetched_at_ms":1799999970000}}}"#;
    const V1_1_CALLER_APPROVED: &str = r#"{"result":{"account":{"account_id":"account-1","credential_id":"credential-1","method":"apikey","provider":"example-subscription","refresh_adapter":""},"admission":{"id":"sample-caller-bearing-with-decision-pause-then-approve","state":"reserved"},"budget_hold":{"expires_at_ms":1900000000000,"hold_id":"sample-hold-allow"},"pin":{"admission_valid_until":"2027-01-15T08:01:00Z","affinity_expires_at":"2027-01-22T08:00:00Z","generation":1,"id":"pin_66acbac9a68ff98e9b7be53d","lease_valid_until":"2027-01-15T08:02:00Z","mode":"conversation_lease"},"reason":{"code":"cold_scored","decision_id":"dec_000000000000","policy_version":2,"quota_age_band":"full","quota_fetched_at":"2027-01-15T07:59:30Z"}}}"#;

    let v1 = (
        "fixture-provider",
        "fixture-run-a",
        ("fixture-account-a", "fixture-login-a"),
    );
    let v1_1_plain = (
        "example-subscription",
        "sample-with-decision-pause-then-approve",
        ("account-1", "credential-1"),
    );
    let v1_1_caller = (
        "example-subscription",
        "sample-caller-bearing-with-decision-pause-then-approve",
        ("account-1", "credential-1"),
    );
    for (label, body, (provider, admission, key), decision, admitted) in [
        ("v1 plain, no decision", V1_PLAIN, v1, None, true),
        (
            "v1.1 plain approved, its decision",
            V1_1_PLAIN_APPROVED,
            v1_1_plain,
            Some("dec_000000000000"),
            true,
        ),
        (
            "v1.1 plain approved, another decision",
            V1_1_PLAIN_APPROVED,
            v1_1_plain,
            Some("dec_000000000001"),
            false,
        ),
        ("v1 caller-bearing", V1_CALLER, v1, None, false),
        (
            "pre-release caller-bearing reply with text timestamps",
            V1_1_CALLER_APPROVED,
            v1_1_caller,
            Some("dec_000000000000"),
            false,
        ),
        (
            "v1.1 caller-bearing approved, its decision",
            CALLER_APPROVED,
            v1_1_caller,
            Some("dec_000000000000"),
            true,
        ),
        (
            "v1.1 caller-bearing approved, another decision",
            CALLER_APPROVED,
            v1_1_caller,
            Some("dec_000000000001"),
            false,
        ),
    ] {
        let extra = decision.map_or_else(|| json!({}), |id| json!({ "decision_id": id }));
        let (_, saved) = saved_request(provider, admission, &[key], extra);
        let router = Router::answering(true, body.as_bytes().to_vec());
        let choice = replay_listed(&router, &saved, &listing_of(provider, &[key])).await;
        if admitted {
            if decision.is_some() {
                assert!(
                    matches!(&choice, Ok(AccountChoice::Routed { limits: Some(limits), .. })
                    if limits.context_tokens == Some(200_000) && limits.output_tokens == Some(64_000)),
                    "{label}: {choice:?}"
                );
            }
            assert!(
                matches!(&choice, Ok(AccountChoice::Routed { account_id, credential_id, budget_hold: Some(hold), .. })
                    if (account_id.as_str(), credential_id.as_str()) == key && !hold.hold_id.is_empty()),
                "{label}: {choice:?}"
            );
        } else {
            assert!(
                matches!(choice, Err(ChoiceRefusal::Unavailable(_))),
                "{label}: {choice:?}"
            );
        }
        assert_eq!(router.sent.lock().unwrap().len(), 1, "{label}");
    }
}
