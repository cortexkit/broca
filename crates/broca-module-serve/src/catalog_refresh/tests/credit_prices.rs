use broca_catalog::credit::{CreditQuote, CreditQuoteInput, CreditTokenCount};
use fusiform_protocol::TOOL_PLAN_PRICES as PLAN_TOOL;

use super::*;

const ANTHROPIC: &str = "anthropic";
const CLAUDE: &str = "claude-sonnet-4-5";
const OPENAI: &str = "openai";
const GPT: &str = "gpt-4o";

fn priced_response(
    record: &CatalogTrust,
    version: i64,
    resolved_at: i64,
) -> FusiformCatalogResponse {
    let mut page = marked_response(version, resolved_at, record);
    for (model, input, reasoning) in [
        ("anthropic/claude-sonnet-4-5", 2, 4),
        ("openai/gpt-4o", 3, 5),
    ] {
        let facts = page.models.get_mut(model).unwrap();
        facts.insert("rate.input".into(), rate(input));
        facts.insert("rate.reasoning".into(), rate(reasoning));
    }
    page
}

fn rate(units: u64) -> Value {
    json!({
        "state": "priced", "units": units, "exponent": 3, "currency": "USD",
        "unit_provenance": { "kind": "stated" }
    })
}

fn plan(id: &str, start: i64) -> Value {
    let rule = |provider, auth_method| {
        json!({
            "provider_id": provider,
            "auth_method": auth_method,
            "basis": "list_price",
            "established_at_ms": start,
            "source": {"ref": "synthetic", "quote": "Credit is billed at list prices."}
        })
    };
    json!({
        "trust_id": id,
        "credit_billing": [rule(ANTHROPIC, "oauth"), rule(OPENAI, "chatgpt")],
        "resolved_at_ms": 10,
        "prices": [],
        "tier_vocabulary": "synthetic",
        "unit_policy": "synthetic"
    })
}

fn quote(
    snapshot: &CatalogSnapshot,
    provider: &str,
    model: &str,
    at_ms: i64,
) -> Option<CreditQuote> {
    snapshot.credit_quote(
        model,
        CreditQuoteInput {
            provider_id: provider,
            auth_method: if provider == ANTHROPIC {
                "oauth"
            } else {
                "chatgpt"
            },
            at_ms,
            prompt_tokens: 2,
            level: None,
        },
        &[
            CreditTokenCount {
                class: "rate.input",
                lifetime: None,
                count: 2,
            },
            CreditTokenCount {
                class: "rate.reasoning",
                lifetime: None,
                count: 1,
            },
        ],
    )
}

fn exact(total_nanos: u64) -> Option<CreditQuote> {
    Some(CreditQuote {
        total_nanos,
        is_estimate: false,
    })
}

fn credit_poller(
    dir: &std::path::Path,
    route: Arc<FakeRoute>,
    cache: Arc<CatalogCache>,
    record: CatalogTrust,
) -> Arc<CatalogPoller> {
    let trust =
        CatalogTrustReader::with_test_source(dir, move || TrustObservation::Record(record.clone()));
    Arc::new(CatalogPoller::from_route(route, identity(), cache, Some(trust)).with_credit_prices())
}

fn no_context(id: &str) -> Value {
    tool_reply(json!({"trust_id": id, "code": "no_coverage"}), true)
}

fn large_tool_reply(mut body: Value, is_error: bool) -> Value {
    body["padding"] = json!("x".repeat(100 * 1024));
    let reply = tool_reply(body, is_error);
    assert!(serde_json::to_vec(&reply).unwrap().len() > SMALL_REPLY_BYTES);
    reply
}

#[tokio::test]
async fn credit_prices_publish_all_dated_rules_and_leave_the_saved_list_unpriced() {
    let dir = test_dir();
    let cache = test_pass_cache(&dir);
    let record = verified(5);
    let ordinary = priced_response(&record, 7, 10);
    let [first, last] = split_pages(&ordinary);
    let next_page_token = first["next_page_token"].clone();
    let overlay = json!({
        "trust_id": record.id,
        "catalog_version": 7,
        "resolved_at_ms": 10,
        "source": ordinary.source,
        "plane": {"auth_method": "chatgpt", "provider_id": "openai"},
        "models": {"openai/gpt-4o": {"limit.context": 750_000, "rate.input": rate(999)}}
    });
    let route = scripted_route(vec![
        Ok(first),
        Ok(last),
        Ok(overlay),
        Ok(large_tool_reply(plan(&record.id, 100), false)),
    ]);
    let poller = credit_poller(&dir, route.clone(), cache.clone(), record);

    poller.poll().await.unwrap();
    let snapshot = cache.snapshot().unwrap();
    assert_eq!(snapshot.resolved_at_ms(), 10);
    for (provider, model, total) in [(ANTHROPIC, CLAUDE, 8), (OPENAI, GPT, 11)] {
        assert_eq!(quote(&snapshot, provider, model, 99), None);
        assert_eq!(quote(&snapshot, provider, model, 100), exact(total));
    }
    assert_eq!(quote(&snapshot, OPENAI, CLAUDE, 100), None);
    assert_eq!(
        snapshot.context_limit_for_auth_method("chatgpt", OPENAI, GPT),
        Some(750_000)
    );

    let path = dir.join("lkg.json");
    let saved: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert!(saved.get("credit_billing").is_none());
    assert!(saved.get("credit_prices").is_none());
    let cold = CatalogCache::open(&path).snapshot().unwrap();
    assert_eq!(cold.source(), CatalogSource::LastKnownGood);
    assert_eq!(quote(&cold, ANTHROPIC, CLAUDE, 100), None);
    assert_eq!(quote(&cold, OPENAI, GPT, 100), None);
    assert_eq!(
        cold.model_batch_row("openai/gpt-4o")
            .unwrap()
            .input_rate_nanos,
        Some(3_000_000)
    );

    assert_eq!(
        *route.operations.lock().unwrap(),
        [
            FUSIFORM_CATALOG_TOOL,
            FUSIFORM_CATALOG_TOOL,
            FUSIFORM_CATALOG_TOOL,
            PLAN_TOOL
        ]
    );
    assert_eq!(route.opens.load(Ordering::Relaxed), 1);
    let mut page_one = args_at_page_one();
    page_one["fact_prefixes"]
        .as_array_mut()
        .unwrap()
        .push(json!("rate.reasoning"));
    let mut page_two = page_one.clone();
    page_two["page_token"] = next_page_token;
    assert_eq!(
        *route.arguments.lock().unwrap(),
        [
            page_one,
            page_two,
            json!({"provider_id": "openai", "auth_method": "chatgpt", "fact_prefixes": ["limit.context"]}),
            json!({"provider_id": "anthropic"}),
        ]
    );
}

#[tokio::test]
async fn credit_prices_unavailable_pass_clears_the_quote_but_keeps_ordinary_rates() {
    let dir = test_dir();
    let cache = test_pass_cache(&dir);
    let record = verified(5);
    let current = plan(&record.id, 100);
    let mut missing_trust = current.clone();
    missing_trust.as_object_mut().unwrap().remove("trust_id");
    let mut empty_trust = current.clone();
    empty_trust["trust_id"] = json!("");
    let mut malformed = current.clone();
    malformed["credit_billing"][1]["established_at_ms"] = json!("not a timestamp");
    let mut direct_refusal = current.clone();
    direct_refusal["code"] = json!("refused");
    let ordinary = serde_json::to_value(priced_response(&record, 7, 10)).unwrap();
    for (case, unavailable) in [
        ("direct refusal", Ok(direct_refusal)),
        ("wrapped error bit", Ok(tool_reply(current.clone(), true))),
        ("missing trust", Ok(missing_trust)),
        ("empty trust", Ok(empty_trust)),
        ("missing timeline", Ok(json!({"trust_id": record.id}))),
        (
            "empty timeline",
            Ok(json!({"trust_id": record.id, "credit_billing": []})),
        ),
        ("malformed rule", Ok(malformed)),
        (
            "transport",
            Err(ConnError::Transport("disconnected".into())),
        ),
    ] {
        let route = scripted_route(vec![
            Ok(ordinary.clone()),
            Ok(no_context(&record.id)),
            Ok(current.clone()),
            Ok(ordinary.clone()),
            Ok(no_context(&record.id)),
            unavailable,
        ]);
        let poller = credit_poller(&dir, route.clone(), cache.clone(), record.clone());

        poller.poll().await.unwrap();
        let prior = cache.snapshot().unwrap();
        assert_eq!(quote(&prior, ANTHROPIC, CLAUDE, 100), exact(8), "{case}");
        poller.poll().await.unwrap();
        let fresh = cache.snapshot().unwrap();
        assert_eq!(quote(&fresh, ANTHROPIC, CLAUDE, 100), None, "{case}");
        assert_eq!(quote(&fresh, OPENAI, GPT, 100), None, "{case}");
        assert_eq!(quote(&prior, ANTHROPIC, CLAUDE, 100), exact(8), "{case}");
        assert_eq!(
            fresh
                .model_batch_row("anthropic/claude-sonnet-4-5")
                .unwrap()
                .input_rate_nanos,
            Some(2_000_000),
            "{case}"
        );
        assert_eq!(
            *route.operations.lock().unwrap(),
            [FUSIFORM_CATALOG_TOOL, FUSIFORM_CATALOG_TOOL, PLAN_TOOL].repeat(2),
            "{case}"
        );
        assert_eq!(cache.total_refusals(), 0, "{case}");
    }
}

#[tokio::test(start_paused = true)]
async fn credit_prices_stalled_read_times_out_without_refusing_the_ordinary_list() {
    let dir = test_dir();
    let cache = test_pass_cache(&dir);
    let record = verified(5);
    let ordinary = serde_json::to_value(priced_response(&record, 7, 10)).unwrap();
    let route = scripted_route(vec![
        Ok(ordinary.clone()),
        Ok(no_context(&record.id)),
        Ok(plan(&record.id, 100)),
        Ok(ordinary),
        Ok(no_context(&record.id)),
    ]);
    let poller = credit_poller(&dir, route.clone(), cache.clone(), record);
    poller.poll().await.unwrap();
    assert_eq!(
        quote(&cache.snapshot().unwrap(), ANTHROPIC, CLAUDE, 100),
        exact(8)
    );

    route.stall_plan_prices.store(true, Ordering::Relaxed);
    let started = Instant::now();
    poller.poll().await.unwrap();
    assert_eq!(started.elapsed(), Duration::from_secs(1));
    let fresh = cache.snapshot().unwrap();
    assert_eq!(quote(&fresh, ANTHROPIC, CLAUDE, 100), None);
    assert_eq!(
        fresh
            .model_batch_row("anthropic/claude-sonnet-4-5")
            .unwrap()
            .input_rate_nanos,
        Some(2_000_000)
    );
    assert_eq!(
        *route.operations.lock().unwrap(),
        [FUSIFORM_CATALOG_TOOL, FUSIFORM_CATALOG_TOOL, PLAN_TOOL].repeat(2)
    );
    assert_eq!(cache.total_refusals(), 0);
}

#[tokio::test(start_paused = true)]
async fn credit_prices_late_decode_loses_the_quote_but_not_a_withdrawal_or_change() {
    let dir = test_dir();
    let record = verified(5);
    let route = scripted_route(vec![
        Ok(large_tool_reply(plan(&record.id, 100), false)),
        Ok(large_tool_reply(plan(&replacement_trust().id, 100), false)),
        Ok(large_tool_reply(
            json!({"code": CODE_CATALOG_WITHDRAWN}),
            true,
        )),
    ]);
    let poller = credit_poller(&dir, route.clone(), test_pass_cache(&dir), record.clone());

    // Keep the list thread busy until all three replies have arrived and only the
    // price deadline has passed. A changed or withdrawn list still cannot be used.
    let (started, waiting) = tokio::sync::oneshot::channel();
    let (release, blocked) = std::sync::mpsc::channel();
    let occupying = tokio::spawn({
        let poller = poller.clone();
        async move {
            poller
                .on_list_thread(broca_diagnostics::JobKind::Projection, move || {
                    started.send(()).unwrap();
                    let _ = blocked.recv();
                })
                .await
                .unwrap();
        }
    });
    waiting.await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    let handle = PollRouteHandle::Fake;
    let read = || poller.read_plan_credit_prices(&handle, &record.id, deadline);
    let mut results = std::pin::pin!(futures::future::join3(read(), read(), read()));
    assert!(futures::poll!(results.as_mut()).is_pending());
    assert!(route.responses.lock().unwrap().is_empty());
    tokio::time::advance(Duration::from_secs(1)).await;
    release.send(()).unwrap();
    occupying.await.unwrap();
    let (valid, changed, withdrawn) = results.await;
    assert!(valid.unwrap().is_none());
    assert!(matches!(changed, Err(ReadError::Changed(_))));
    assert!(matches!(
        withdrawn,
        Err(ReadError::Failed(PollError::Withdrawn))
    ));
}

#[tokio::test]
async fn credit_prices_skip_the_read_when_only_the_install_reserve_remains() {
    let dir = test_dir();
    let cache = test_pass_cache(&dir);
    let record = verified(5);
    let ordinary = serde_json::to_value(priced_response(&record, 7, 10)).unwrap();
    let route = scripted_route(vec![
        Ok(ordinary),
        Ok(no_context(&record.id)),
        Ok(plan(&record.id, 100)),
    ]);
    let poller = credit_poller(&dir, route.clone(), cache.clone(), record);
    let key = poller.refresh_key().await.unwrap();
    let started = Instant::now();
    let mut budget = ReadBudget {
        deadline: started + Duration::from_secs(2),
        passes_left: MAX_CATALOG_PASSES,
        pages_left: MAX_CATALOG_PAGES,
        bytes_left: MAX_CATALOG_BYTES,
        transport_retried: false,
    };
    poller.run_poll(key, &mut budget, started).await.unwrap();
    let snapshot = cache.snapshot().unwrap();
    assert_eq!(quote(&snapshot, ANTHROPIC, CLAUDE, 100), None);
    assert_eq!(
        snapshot
            .model_batch_row("anthropic/claude-sonnet-4-5")
            .unwrap()
            .input_rate_nanos,
        Some(2_000_000)
    );
    assert_eq!(
        *route.operations.lock().unwrap(),
        [FUSIFORM_CATALOG_TOOL; 2]
    );
}

#[tokio::test]
async fn credit_prices_other_trust_id_restarts_from_the_ordinary_list() {
    let dir = test_dir();
    let cache = test_pass_cache(&dir);
    let record = verified(5);
    let discarded = priced_response(&record, 32, 10);
    let retried = priced_response(&record, 7, 11);
    let route = scripted_route(vec![
        Ok(serde_json::to_value(discarded).unwrap()),
        Ok(no_context(&record.id)),
        Ok(large_tool_reply(plan(&replacement_trust().id, 100), false)),
        Ok(serde_json::to_value(retried).unwrap()),
        Ok(no_context(&record.id)),
        Ok(plan(&record.id, 100)),
    ]);
    let poller = credit_poller(&dir, route.clone(), cache.clone(), record);

    poller.poll().await.unwrap();
    let snapshot = cache.snapshot().unwrap();
    assert_eq!(snapshot.catalog_version(), 7);
    assert_eq!(snapshot.resolved_at_ms(), 11);
    assert_eq!(quote(&snapshot, ANTHROPIC, CLAUDE, 100), exact(8));
    assert_eq!(
        *route.operations.lock().unwrap(),
        [FUSIFORM_CATALOG_TOOL, FUSIFORM_CATALOG_TOOL, PLAN_TOOL].repeat(2)
    );
    assert_eq!(route.opens.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn credit_prices_withdrawal_uses_the_catalog_refusal_path() {
    let record = verified(5);
    let refusal = json!({"code": CODE_CATALOG_WITHDRAWN, "message": "list withdrawn"});
    let rejected = ConnError::Rejected(
        broca_subc::connection::RejectedMessage::from_error_frame_body_for_test(
            &serde_json::to_vec(&refusal).unwrap(),
        ),
    );
    for withdrawal in [Ok(large_tool_reply(refusal, true)), Err(rejected)] {
        let dir = test_dir();
        let cache = test_pass_cache(&dir);
        let ordinary = serde_json::to_value(priced_response(&record, 7, 10)).unwrap();
        let route = scripted_route(vec![Ok(ordinary), Ok(no_context(&record.id)), withdrawal]);
        let poller = credit_poller(&dir, route.clone(), cache.clone(), record.clone());

        assert_eq!(poller.poll().await, Err(PollError::Withdrawn));
        assert_eq!(
            *route.operations.lock().unwrap(),
            [FUSIFORM_CATALOG_TOOL, FUSIFORM_CATALOG_TOOL, PLAN_TOOL]
        );
        assert!(cache.snapshot().is_err());
        assert!(!dir.join("lkg.json").exists());

        let restarted_route = scripted_route(vec![]);
        let restarted = trusted_poller(&dir, restarted_route.clone(), cache, || {
            TrustObservation::Legacy
        });
        assert_eq!(restarted.poll().await, Err(PollError::Withdrawn));
        assert!(restarted_route.operations.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn credit_prices_do_not_add_a_read_to_ordinary_or_unverified_polls() {
    for opt_in in [false, true] {
        let dir = test_dir();
        let cache = test_pass_cache(&dir);
        let record = verified(5);
        let mut ordinary = priced_response(&record, 7, 10);
        let mut first_call = args_at_page_one();
        if opt_in {
            ordinary.trust_id = None;
            first_call["fact_prefixes"]
                .as_array_mut()
                .unwrap()
                .push(json!("rate.reasoning"));
        }
        let route = scripted_route(vec![
            Ok(serde_json::to_value(ordinary).unwrap()),
            Ok(no_context(&record.id)),
        ]);
        let trust = CatalogTrustReader::with_test_source(&dir, move || {
            if opt_in {
                TrustObservation::Legacy
            } else {
                TrustObservation::Record(record.clone())
            }
        });
        let poller =
            CatalogPoller::from_route(route.clone(), identity(), cache.clone(), Some(trust));
        let poller = Arc::new(if opt_in {
            poller.with_credit_prices()
        } else {
            poller
        });

        poller.poll().await.unwrap();
        assert_eq!(
            quote(&cache.snapshot().unwrap(), ANTHROPIC, CLAUDE, 100),
            None
        );
        assert_eq!(
            *route.operations.lock().unwrap(),
            [FUSIFORM_CATALOG_TOOL; 2]
        );
        let args = route.arguments.lock().unwrap();
        assert_eq!(args[0], first_call);
        assert_eq!(
            args[1],
            json!({"provider_id": "openai", "auth_method": "chatgpt", "fact_prefixes": ["limit.context"]})
        );
    }
}
