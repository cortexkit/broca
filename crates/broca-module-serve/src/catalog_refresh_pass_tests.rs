use crate::catalog_trust::{CatalogData, DataUse, TrustObservation};
use broca_catalog::CatalogRefreshError;
use broca_test_support::{wait_for, wait_until_sync, EVENT_HANG_GUARD};
use fusiform_protocol::{CatalogTrust, CatalogUse};
use serde_json::{json, Value};

fn verified(since_ms: i64) -> CatalogTrust {
    let mut record: CatalogTrust = serde_json::from_str(include_str!(
        "../tests/fixtures/catalog-trust/verified-file.json"
    ))
    .unwrap();
    record.since_ms = since_ms;
    record
}

fn replacement_trust() -> CatalogTrust {
    serde_json::from_str(include_str!(
        "../tests/fixtures/catalog-trust/recovered-file.json"
    ))
    .unwrap()
}

fn withdrawn() -> CatalogTrust {
    serde_json::from_str(include_str!(
        "../tests/fixtures/catalog-trust/withdrawn-file.json"
    ))
    .unwrap()
}

fn marked_response(version: i64, instant: i64, trust: &CatalogTrust) -> FusiformCatalogResponse {
    let mut response = full_response(version, instant);
    response.trust_id = Some(trust.id.clone());
    response
}

fn test_pass_cache(dir: &std::path::Path) -> Arc<CatalogCache> {
    Arc::new(
        CatalogCache::open(dir.join("lkg.json"))
            .with_feature_floor(dir.join(broca_records::FEATURE_FLOOR_FILENAME)),
    )
}

fn trusted_poller(
    dir: &std::path::Path,
    route: Arc<FakeRoute>,
    cache: Arc<CatalogCache>,
    observe: impl Fn() -> TrustObservation + Send + Sync + 'static,
) -> Arc<CatalogPoller> {
    Arc::new(CatalogPoller::from_route(
        route,
        identity(),
        cache,
        Some(CatalogTrustReader::with_test_source(dir, observe)),
    ))
}

/// On a new computer the first refreshes often come before Model Catalog answers, or before it has
/// a checked release. Health says that the start isn't finished yet then, and names no fault. A
/// trust answer that can't be read is a fault from the first refresh on.
#[tokio::test(start_paused = true)]
async fn a_start_without_a_trust_answer_reads_as_warm_up() {
    let pending: CatalogTrust = serde_json::from_str(include_str!(
        "../tests/fixtures/catalog-trust/first-release-pending-file.json"
    ))
    .unwrap();
    for (observation, waiting, counted) in [
        (TrustObservation::NoAnswer, Some("didn't answer"), true),
        (TrustObservation::Record(pending), Some("no checked release"), false),
        (TrustObservation::InvalidStatus, None, true),
    ] {
        let case = format!("{observation:?}");
        let dir = test_dir();
        let cache = Arc::new(CatalogCache::empty());
        let route = Arc::new(FakeRoute::default());
        let observe = move || observation.clone();
        let task = spawn_catalog_poll(trusted_poller(&dir, route.clone(), cache.clone(), observe));
        tokio::time::sleep(Duration::from_secs(6)).await;
        match waiting {
            Some(outcome) => assert_waiting(startup_health(&cache), outcome),
            None => assert_eq!(startup_health(&cache).0, HealthStatus::Degraded, "{case}"),
        }
        assert_eq!(cache.consecutive_refusals().0 > 0, counted, "{case}");
        assert!(route.arguments.lock().unwrap().is_empty(), "{case}");
        task.abort();
    }
}

#[tokio::test]
async fn refresh_rejects_unmarked_pages_even_at_since_zero() {
    for since_ms in [0, 5] {
        let dir = test_dir();
        let cache = test_pass_cache(&dir);
        let record = verified(since_ms);
        let unmarked = serde_json::to_value(full_response(7, 10)).unwrap();
        let route = scripted_route((0..3).map(|_| Ok(unmarked.clone())).collect());
        let poller = trusted_poller(&dir, route.clone(), cache.clone(), move || {
            TrustObservation::Record(record.clone())
        });
        assert!(
            matches!(poller.poll().await, Err(PollError::Refused { reason, .. })
            if reason.contains("restart limit") && reason.contains("trust id"))
        );
        let args = route.arguments.lock().unwrap();
        assert_eq!(args.len(), 3);
        assert!(args.iter().all(|args| args == &args_at_page_one()));
        assert!(cache.snapshot().is_err());
        assert!(!dir.join("lkg.json").exists());
    }
}

fn args_at_page_one() -> Value {
    json!({"fact_prefixes": FUSIFORM_FACT_PREFIXES, "paged": true, "include_retired": true})
}

#[tokio::test]
async fn a_superseded_check_cannot_start_a_catalog_refresh() {
    let dir = test_dir();
    let cache = test_pass_cache(&dir);
    let record = verified(5);
    let page = serde_json::to_value(marked_response(7, 10, &record)).unwrap();
    let route = scripted_route(vec![Ok(page), Ok(wrapped_refusal("no_coverage"))]);
    let poller = trusted_poller(&dir, route.clone(), cache.clone(), move || {
        TrustObservation::Record(record.clone())
    });
    *poller.before_refresh_key.lock().unwrap() =
        Some(Box::new(CatalogTrustReader::note_withdrawal));

    let result = poller.poll().await;
    assert_eq!(
        route.opens.load(Ordering::Relaxed),
        0,
        "an overtaken check opened a catalog route"
    );
    assert!(route.arguments.lock().unwrap().is_empty());
    assert!(
        matches!(result, Err(PollError::Refused { code: None, .. })),
        "{result:?}"
    );
    assert!(cache.snapshot().is_err());
    assert!(!dir.join("lkg.json").exists());
}

#[tokio::test]
async fn withdrawn_trust_refuses_the_poll_without_a_catalog_call() {
    let dir = test_dir();
    let cache = test_pass_cache(&dir);
    let record = withdrawn();
    let route = scripted_route(vec![]);
    let poller = trusted_poller(&dir, route.clone(), cache.clone(), move || {
        TrustObservation::Record(record.clone())
    });

    assert_eq!(poller.poll().await, Err(PollError::Withdrawn));
    assert_eq!(route.opens.load(Ordering::Relaxed), 0);
    assert!(route.arguments.lock().unwrap().is_empty());
    assert!(cache.snapshot().is_err());
    assert!(!dir.join("lkg.json").exists());
}

#[tokio::test]
async fn live_legacy_cannot_install_a_marked_pass() {
    let dir = test_dir();
    let cache = test_pass_cache(&dir);
    let reply = serde_json::to_value(marked_response(7, 10, &verified(5))).unwrap();
    let route = scripted_route((0..3).map(|_| Ok(reply.clone())).collect());
    let poller = trusted_poller(&dir, route.clone(), cache.clone(), || {
        TrustObservation::Legacy
    });
    assert!(
        matches!(poller.poll().await, Err(PollError::Refused { reason, .. })
        if reason.contains("restart limit") && reason.contains("trust id"))
    );
    assert_eq!(route.arguments.lock().unwrap().len(), 3);
    assert!(cache.snapshot().is_err());
    assert!(!dir.join("lkg.json").exists());
}

#[tokio::test]
async fn version_instant_and_page_refusals_share_the_same_three_pass_limit() {
    let dir = test_dir();
    let cache = test_pass_cache(&dir);
    let record = verified(5);
    let [first, last] = split_pages(&marked_response(7, 10, &record));
    let mut other_version = last.clone();
    other_version["catalog_version"] = json!(8);
    let mut other_instant = last;
    other_instant["resolved_at_ms"] = json!(11);
    let route = scripted_route(vec![
        Ok(first.clone()),
        Ok(other_version),
        Ok(first.clone()),
        Ok(other_instant),
        Ok(first),
        Ok(wrapped_refusal("catalog_changed")),
    ]);
    let poller = trusted_poller(&dir, route.clone(), cache.clone(), move || {
        TrustObservation::Record(record.clone())
    });
    assert!(
        matches!(poller.poll().await, Err(PollError::Refused { reason, .. })
        if reason.contains("restart limit") && reason.contains("try again later"))
    );
    let args = route.arguments.lock().unwrap();
    assert_eq!(args.len(), 6);
    for [initial, continuation] in args.as_chunks::<2>().0 {
        assert_eq!(initial, &args_at_page_one());
        assert_eq!(continuation["page_token"], "opaque +/?= cursor ☃");
    }
    assert!(cache.snapshot().is_err());
    assert!(!dir.join("lkg.json").exists());
}

#[tokio::test(start_paused = true)]
async fn overlay_trust_mismatch_restarts_from_page_one_and_installs_only_the_second_pass() {
    let dir = test_dir();
    let cache = test_pass_cache(&dir);
    let record = verified(5);
    let abandoned = marked_response(7, 10, &record);
    let [first, last] = split_pages(&abandoned);
    let mut other_overlay = chatgpt_context_fixture()["chatgpt"].clone();
    other_overlay["catalog_version"] = json!(abandoned.catalog_version);
    other_overlay["source"] = json!(abandoned.source);
    other_overlay["trust_id"] = json!(replacement_trust().id);
    let mut overlay = other_overlay.clone();
    overlay["trust_id"] = json!(record.id);
    let accepted = marked_response(8, 20, &record);
    overlay["catalog_version"] = json!(8);
    overlay["source"] = json!(accepted.source);
    let [next_first, next_last] = split_pages(&accepted);
    let route = scripted_route(vec![
        Ok(first),
        Ok(last),
        Ok(other_overlay),
        Ok(next_first),
        Ok(next_last),
        Ok(overlay),
    ]);
    let poller = trusted_poller(&dir, route.clone(), cache.clone(), move || {
        TrustObservation::Record(record.clone())
    });
    let started = Instant::now();
    poller.poll().await.unwrap();
    assert!(started.elapsed() < REQUESTED_REFRESH_BUDGET);
    assert_eq!(route.arguments.lock().unwrap().len(), 6);
    let args = route.arguments.lock().unwrap();
    assert_eq!(args[0], args_at_page_one());
    assert_eq!(args[3], args[0]);
    assert_eq!(args[5], args[2]);
    for snapshot in [
        cache.snapshot().unwrap(),
        test_pass_cache(&dir).snapshot().unwrap(),
    ] {
        assert_eq!(snapshot.catalog_version(), 8);
        assert_eq!(snapshot.resolved_at_ms(), 20);
    }
    let saved: Value =
        serde_json::from_slice(&std::fs::read(dir.join("lkg.json")).unwrap()).unwrap();
    assert_eq!(
        saved["auth_method_context_limits"]["chatgpt"]["openai"]["gpt-6.2-sol"],
        500_000
    );
}

#[tokio::test]
async fn trust_id_restarts_charge_the_page_and_byte_budgets_without_touching_a_current_copy() {
    let record = verified(5);
    let before = marked_response(6, 9, &record);
    let read = marked_response(7, 10, &record);
    let [first, last] = split_pages(&read);
    let mut mismatched = last.clone();
    mismatched["trust_id"] = json!(replacement_trust().id);
    let len = |page: &Value| serde_json::to_vec(page).unwrap().len();
    let one_pass_bytes = len(&first) + len(&last).max(len(&mismatched));
    for (pages, bytes, reason, calls) in [
        (3, MAX_CATALOG_BYTES, "page limit", 3),
        (MAX_CATALOG_PAGES, one_pass_bytes, "byte limit", 3),
    ] {
        let dir = test_dir();
        let cache = test_pass_cache(&dir);
        cache.refresh(before.clone()).unwrap();
        let disk_before = std::fs::read(dir.join("lkg.json")).unwrap();
        let route = scripted_route(vec![
            Ok(first.clone()),
            Ok(mismatched.clone()),
            Ok(first.clone()),
            Ok(last.clone()),
        ]);
        let observed = record.clone();
        let poller = trusted_poller(&dir, route.clone(), cache.clone(), move || {
            TrustObservation::Record(observed.clone())
        });
        let result = poller
            .poll_with_limits(pages, bytes, RefreshKind::Requested)
            .await;
        assert!(
            matches!(result, Err(PollError::Refused { reason: ref message, .. }) if message.contains(reason)),
            "{result:?}"
        );
        let args = route.arguments.lock().unwrap();
        assert_eq!(args.len(), calls);
        assert_eq!(args[2], args_at_page_one());
        assert_eq!(std::fs::read(dir.join("lkg.json")).unwrap(), disk_before);
        for snapshot in [
            cache.snapshot().unwrap(),
            test_pass_cache(&dir).snapshot().unwrap(),
        ] {
            assert_eq!(snapshot.catalog_version(), 6);
            assert_eq!(record.permits(snapshot.trust_id()), CatalogUse::Current);
            assert!(snapshot.model_for_serving("openai", "gpt-4o").is_some());
        }
    }
}

#[tokio::test(start_paused = true)]
async fn refresh_times_out_at_ten_seconds_including_time_on_abandoned_passes() {
    let dir = test_dir();
    let cache = test_pass_cache(&dir);
    let stale = marked_response(7, 10, &replacement_trust());
    let stale = serde_json::to_value(stale).unwrap();
    let route = scripted_route((0..3).map(|_| Ok(stale.clone())).collect());
    *route.delay.lock().unwrap() = Some(Duration::from_secs(4));
    let record = verified(5);
    let poller = trusted_poller(&dir, route.clone(), cache.clone(), move || {
        TrustObservation::Record(record.clone())
    });
    let started = Instant::now();
    assert_eq!(poller.poll().await, Err(PollError::WaitTimedOut));
    assert_eq!(started.elapsed(), Duration::from_secs(10));
    assert_eq!(route.arguments.lock().unwrap().len(), 3);
    assert!(cache.snapshot().is_err());
    assert!(!dir.join("lkg.json").exists());
}

#[tokio::test(start_paused = true)]
async fn background_refresh_times_out_at_sixty_seconds_across_passes() {
    let dir = test_dir();
    let cache = test_pass_cache(&dir);
    let stale = serde_json::to_value(marked_response(7, 10, &replacement_trust())).unwrap();
    let route = scripted_route((0..3).map(|_| Ok(stale.clone())).collect());
    *route.delay.lock().unwrap() = Some(Duration::from_secs(25));
    let record = verified(5);
    let poller = trusted_poller(&dir, route.clone(), cache.clone(), move || {
        TrustObservation::Record(record.clone())
    });
    let started = Instant::now();
    assert_eq!(poller.poll_background().await, Err(PollError::TimedOut));
    assert_eq!(started.elapsed(), Duration::from_secs(60));
    assert_eq!(route.arguments.lock().unwrap().len(), 3);
    assert!(cache.snapshot().is_err());
    assert!(!dir.join("lkg.json").exists());
}

#[tokio::test]
async fn a_withdrawal_reply_is_saved_reported_to_every_caller_and_outlives_a_restart() {
    let record = verified(5);
    let page = marked_response(7, 10, &record);
    let whole = serde_json::to_value(&page).unwrap();
    let [first, _] = split_pages(&page);
    let refusal: Value = serde_json::from_str(include_str!(
        "../tests/fixtures/catalog-trust/withdrawn-catalog-get.json"
    ))
    .unwrap();
    let first_page_bytes = serde_json::to_vec(&first).unwrap().len();
    let refused_call = || {
        Err(ConnError::Rejected(
            broca_subc::connection::RejectedMessage::from_error_frame_body_for_test(
                &serde_json::to_vec(&refusal).unwrap(),
            ),
        ))
    };
    let enveloped = tool_reply(refusal.clone(), true);
    // A refused page always goes past the byte limit. The overlay has no byte limit.
    for (case, replies, bytes) in [
        ("page", vec![Ok(refusal.clone())], 1),
        ("enveloped page", vec![Ok(enveloped.clone())], 1),
        (
            "second page",
            vec![Ok(first.clone()), Ok(refusal.clone())],
            first_page_bytes,
        ),
        (
            "enveloped second page",
            vec![Ok(first), Ok(enveloped.clone())],
            first_page_bytes,
        ),
        ("page call", vec![refused_call()], 1),
        (
            "overlay",
            vec![Ok(whole.clone()), Ok(refusal.clone())],
            MAX_CATALOG_BYTES,
        ),
        (
            "enveloped overlay",
            vec![Ok(whole.clone()), Ok(enveloped)],
            MAX_CATALOG_BYTES,
        ),
        (
            "overlay call",
            vec![Ok(whole), refused_call()],
            MAX_CATALOG_BYTES,
        ),
    ] {
        let calls = replies.len();
        let dir = test_dir();
        let cache = test_pass_cache(&dir);
        let route = scripted_route(replies);
        let gate = hold_next_call(&route);
        let observed = record.clone();
        let poller = trusted_poller(&dir, route.clone(), cache.clone(), move || {
            TrustObservation::Record(observed.clone())
        });
        let first = tokio::spawn({
            let poller = poller.clone();
            async move {
                poller
                    .poll_with_limits(MAX_CATALOG_PAGES, bytes, RefreshKind::Requested)
                    .await
            }
        });
        wait_for("catalog page", gate.entered.notified(), String::new).await;
        let mut joined = Box::pin(poller.poll());
        assert!(futures::poll!(&mut joined).is_pending());
        gate.release.add_permits(1);
        assert_eq!(joined.await, Err(PollError::Withdrawn), "{case}");
        // A caller hears of the withdrawal only once it is on disk. Opening the saved state again
        // stands for a restart, after which the trust file is gone and status serves no trust.
        let route_after = scripted_route(vec![]);
        let restarted = trusted_poller(&dir, route_after.clone(), cache.clone(), || {
            TrustObservation::Legacy
        });
        assert_eq!(first.await.unwrap(), Err(PollError::Withdrawn), "{case}");
        assert_eq!(restarted.poll().await, Err(PollError::Withdrawn), "{case}");
        assert_eq!(route_after.opens.load(Ordering::Relaxed), 0, "{case}");
        assert_eq!(route.arguments.lock().unwrap().len(), calls, "{case}");
        assert!(cache.snapshot().is_err(), "{case}");
        assert!(!dir.join("lkg.json").exists(), "{case}");
    }
}

#[tokio::test]
async fn after_a_crash_only_an_installed_verified_list_restores_legacy_use() {
    let dir = test_dir();
    let cache = test_pass_cache(&dir);
    cache.refresh(full_response(6, 9)).unwrap();
    let b = verified(5);
    let start = |observation: TrustObservation, replies| {
        let route = scripted_route(replies);
        let cache = test_pass_cache(&dir);
        trusted_poller(&dir, route, cache, move || observation.clone())
    };
    let trust = |poller: &Arc<CatalogPoller>| poller.trust.clone().unwrap();

    let crashed = start(TrustObservation::Legacy, vec![]);
    let decision = trust(&crashed).check().await.decision;
    assert_eq!(
        decision.data_use(CatalogData::SavedCopy(None)),
        DataUse::Current
    );
    drop(crashed);

    // Verified B is read, but its list can't be fetched.
    let refused = tool_reply(json!({"code": "unavailable", "message": "no list"}), true);
    let unfetched = start(TrustObservation::Record(b.clone()), vec![Ok(refused)]);
    unfetched.poll().await.unwrap_err();
    assert!(trust(&unfetched).close().await);

    let blocked = start(TrustObservation::Legacy, vec![]);
    let decision = trust(&blocked).check().await.decision;
    let saved = blocked.cache.snapshot().unwrap();
    assert_eq!(saved.trust_id(), None);
    assert_eq!(
        decision.data_use(CatalogData::SavedCopy(saved.trust_id())),
        DataUse::Blocked(Some(
            cortexkit_role_llm_runner::errors::causes::TRUST_RECORD_UNREADABLE
        ))
    );
    assert!(trust(&blocked).close().await);

    let list = serde_json::to_value(marked_response(7, 10, &b)).unwrap();
    let fetched = start(
        TrustObservation::Record(b.clone()),
        vec![Ok(list), Ok(wrapped_refusal("no_coverage"))],
    );
    fetched.poll().await.unwrap();
    assert_eq!(
        fetched.cache.snapshot().unwrap().trust_id(),
        Some(b.id.as_str())
    );
    assert!(trust(&fetched).close().await);

    let restored = start(TrustObservation::Legacy, vec![]);
    assert_eq!(
        trust(&restored).check().await.decision,
        TrustDecision::Legacy
    );
}

#[tokio::test]
async fn a_shutdown_stops_a_refresh_before_it_clears_the_marker() {
    let dir = test_dir();
    let cache = test_pass_cache(&dir);
    let record = verified(5);
    let list = serde_json::to_value(marked_response(7, 10, &record)).unwrap();
    let route = scripted_route(vec![Ok(list)]);
    let gate = hold_next_call(&route);
    let poller = trusted_poller(&dir, route, cache.clone(), move || {
        TrustObservation::Record(record.clone())
    });
    let refresh = tokio::spawn({
        let poller = poller.clone();
        async move { poller.poll().await }
    });
    wait_for("catalog page", gate.entered.notified(), String::new).await;
    assert!(poller.trust.as_ref().unwrap().close().await);
    // The held reply could have been a withdrawal, so nothing may still be waiting for it.
    assert_eq!(refresh.await.unwrap(), Err(no_current_trust()));
    assert!(cache.snapshot().is_err());
}

#[tokio::test]
async fn overlay_no_coverage_only_clears_same_id_limits_if_the_refusal_is_bound_to_the_list() {
    let fixture = chatgpt_context_fixture();
    let a = verified(5);
    let b = replacement_trust();
    for (installed, fetched, refusal_id, expected) in [
        (Some(&a), Some(&a), Some(&a), 1_050_000),
        (Some(&a), Some(&a), None, 500_000),
        (Some(&a), Some(&a), Some(&b), 500_000),
        (Some(&a), Some(&b), None, 1_050_000),
        (None, None, None, 1_050_000),
    ] {
        let reply = |name: &str, record: Option<&CatalogTrust>| {
            let mut value = fixture[name].clone();
            if let Some(record) = record {
                value["trust_id"] = json!(record.id);
            }
            value
        };
        let dir = test_dir();
        let cache = test_pass_cache(&dir);
        let route = scripted_route(vec![
            Ok(reply("ordinary", installed)),
            Ok(reply("chatgpt", installed)),
        ]);
        CatalogPoller::with_route(route, identity(), cache.clone())
            .poll()
            .await
            .unwrap();
        let mut no_coverage = json!({"code": "no_coverage"});
        if let Some(record) = refusal_id {
            no_coverage["trust_id"] = json!(record.id);
        }
        let route = scripted_route(vec![
            Ok(reply("ordinary", fetched)),
            Ok(tool_reply(no_coverage, true)),
        ]);
        let observation = fetched
            .cloned()
            .map_or(TrustObservation::Legacy, TrustObservation::Record);
        trusted_poller(&dir, route.clone(), cache.clone(), move || {
            observation.clone()
        })
        .poll()
        .await
        .unwrap();
        assert_eq!(route.arguments.lock().unwrap().len(), 2);
        for snapshot in [
            cache.snapshot().unwrap(),
            test_pass_cache(&dir).snapshot().unwrap(),
        ] {
            assert_eq!(
                snapshot.trust_id(),
                fetched.map(|record| record.id.as_str())
            );
            assert_eq!(
                snapshot.context_limit_for_auth_method("chatgpt", "openai", "gpt-6.2-sol"),
                Some(expected)
            );
        }
    }
}

fn hold_next_call(route: &FakeRoute) -> Arc<CallGate> {
    let gate = Arc::new(CallGate {
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Semaphore::new(0),
    });
    *route.next_call_gate.lock().unwrap() = Some(gate.clone());
    gate
}

fn first_install(poller: &CatalogPoller) -> tokio::sync::oneshot::Receiver<()> {
    let (installed, done) = tokio::sync::oneshot::channel();
    *poller.first_refresh.lock().unwrap() = Some(Box::new(move |_| {
        let _ = installed.send(());
    }));
    done
}

#[tokio::test(start_paused = true)]
async fn a_request_joins_a_background_refresh_but_only_waits_ten_seconds() {
    let dir = test_dir();
    let cache = test_pass_cache(&dir);
    let record = verified(5);
    let page = serde_json::to_value(marked_response(7, 10, &record)).unwrap();
    let route = scripted_route(vec![Ok(page), Ok(wrapped_refusal("no_coverage"))]);
    *route.delay.lock().unwrap() = Some(Duration::from_millis(7500));
    let gate = hold_next_call(&route);
    let poller = trusted_poller(&dir, route.clone(), cache.clone(), move || {
        TrustObservation::Record(record.clone())
    });
    let background = tokio::spawn({
        let poller = poller.clone();
        async move { poller.poll_background().await }
    });
    wait_for(
        "background catalog page",
        gate.entered.notified(),
        String::new,
    )
    .await;

    let started = Instant::now();
    let mut request = Box::pin(poller.poll());
    assert!(futures::poll!(&mut request).is_pending());
    gate.release.add_permits(1);
    assert_eq!(request.await, Err(PollError::WaitTimedOut));
    assert_eq!(started.elapsed(), Duration::from_secs(10));
    assert!(!background.is_finished());
    assert!(!dir.join("lkg.json").exists());

    background.await.unwrap().unwrap();
    assert_eq!(route.arguments.lock().unwrap().len(), 2);
    assert_eq!(cache.snapshot().unwrap().catalog_version(), 7);
    assert_eq!(
        test_pass_cache(&dir).snapshot().unwrap().catalog_version(),
        7
    );
}

#[tokio::test(start_paused = true)]
async fn the_startup_poll_joins_a_requested_refresh_and_retries_after_its_deadline() {
    let dir = test_dir();
    let cache = test_pass_cache(&dir);
    let record = verified(5);
    let page = serde_json::to_value(marked_response(7, 10, &record)).unwrap();
    let route = scripted_route(vec![
        Ok(page.clone()),
        Ok(page),
        Ok(wrapped_refusal("no_coverage")),
    ]);
    let gate = hold_next_call(&route);
    let poller = trusted_poller(&dir, route.clone(), cache.clone(), move || {
        TrustObservation::Record(record.clone())
    });
    let installed = first_install(&poller);
    let started = Instant::now();
    let requested = tokio::spawn({
        let poller = poller.clone();
        async move { poller.poll().await }
    });
    wait_for(
        "requested catalog page",
        gate.entered.notified(),
        String::new,
    )
    .await;
    let background = spawn_catalog_poll(poller);

    assert_eq!(requested.await.unwrap(), Err(PollError::WaitTimedOut));
    assert_eq!(started.elapsed(), Duration::from_secs(10));
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert_eq!(
        route.arguments.lock().unwrap().len(),
        1,
        "the poll joined the request and is in backoff"
    );
    assert_eq!(cache.total_refusals(), 1, "the shared flight expired");
    assert!(!dir.join("lkg.json").exists());

    wait_for("successful startup retry", installed, String::new)
        .await
        .unwrap();
    assert!(
        started.elapsed() < Duration::from_secs(16),
        "the first retry follows the five-second failure backoff"
    );
    assert_eq!(route.arguments.lock().unwrap().len(), 3);
    assert_eq!(cache.snapshot().unwrap().catalog_version(), 7);
    background.abort();
    assert!(background.await.unwrap_err().is_cancelled());
}

#[tokio::test(start_paused = true)]
async fn a_first_start_installs_after_fifteen_seconds_of_catalog_replies() {
    let dir = test_dir();
    let cache = test_pass_cache(&dir);
    let record = verified(5);
    let page = serde_json::to_value(marked_response(7, 10, &record)).unwrap();
    let route = scripted_route(vec![Ok(page), Ok(wrapped_refusal("no_coverage"))]);
    *route.delay.lock().unwrap() = Some(Duration::from_millis(7500));
    let poller = trusted_poller(&dir, route.clone(), cache.clone(), move || {
        TrustObservation::Record(record.clone())
    });
    let installed = first_install(&poller);
    let started = Instant::now();
    let task = spawn_catalog_poll(poller);

    wait_for("first catalog install", installed, String::new)
        .await
        .unwrap();
    assert!(started.elapsed() >= Duration::from_secs(15));
    assert!(started.elapsed() < Duration::from_secs(16));
    assert_eq!(route.arguments.lock().unwrap().len(), 2);
    assert_eq!(cache.total_refusals(), 0);
    assert_eq!(cache.snapshot().unwrap().catalog_version(), 7);
    assert_eq!(
        test_pass_cache(&dir).snapshot().unwrap().catalog_version(),
        7
    );
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
}

#[tokio::test]
async fn callers_with_the_same_key_share_a_refresh_even_if_the_first_stops_waiting() {
    let dir = test_dir();
    let cache = test_pass_cache(&dir);
    let record = verified(5);
    let reply = serde_json::to_value(marked_response(7, 10, &record)).unwrap();
    let route = scripted_route(vec![Ok(reply), Ok(wrapped_refusal("no_coverage"))]);
    let gate = hold_next_call(&route);
    let poller = trusted_poller(&dir, route.clone(), cache.clone(), move || {
        TrustObservation::Record(record.clone())
    });
    let first = tokio::spawn({
        let poller = poller.clone();
        async move { poller.poll().await }
    });
    wait_for("first catalog page", gate.entered.notified(), String::new).await;
    let mut second = Box::pin(poller.poll());
    assert!(futures::poll!(&mut second).is_pending());
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());
    gate.release.add_permits(1);
    second.await.unwrap();
    assert_eq!(route.arguments.lock().unwrap().len(), 2);
    assert_eq!(cache.snapshot().unwrap().catalog_version(), 7);
}

#[tokio::test(start_paused = true)]
async fn a_caller_needing_another_id_does_not_join_the_old_refresh() {
    let dir = test_dir();
    let cache = test_pass_cache(&dir);
    let a = verified(5);
    let b = replacement_trust();
    let reply = serde_json::to_value(marked_response(8, 20, &b)).unwrap();
    let route = scripted_route(vec![
        Ok(wrapped_refusal("unavailable")),
        Ok(reply),
        Ok(wrapped_refusal("no_coverage")),
    ]);
    let gate = hold_next_call(&route);
    let trust = Arc::new(Mutex::new(a));
    let poller = trusted_poller(&dir, route.clone(), cache.clone(), {
        let trust = trust.clone();
        move || TrustObservation::Record(trust.lock().unwrap().clone())
    });
    let first = tokio::spawn({
        let poller = poller.clone();
        async move { poller.poll().await }
    });
    wait_for("first catalog page", gate.entered.notified(), String::new).await;
    *trust.lock().unwrap() = b.clone();
    tokio::time::advance(Duration::from_secs(1)).await;
    let second = poller.poll().await;
    gate.release.add_permits(1);
    assert!(
        matches!(first.await.unwrap(), Err(PollError::Refused { code: Some(code), .. }) if code == "unavailable")
    );
    second.unwrap();
    assert_eq!(route.arguments.lock().unwrap().len(), 3);
    assert_eq!(cache.snapshot().unwrap().trust_id(), Some(b.id.as_str()));
}

#[tokio::test(start_paused = true)]
async fn a_restart_can_choose_a_new_trust_key_within_the_original_refresh() {
    let dir = test_dir();
    let cache = test_pass_cache(&dir);
    let a = verified(5);
    let b = replacement_trust();
    let [first, mut last] = split_pages(&marked_response(7, 10, &a));
    last["trust_id"] = json!(b.id);
    let reply = serde_json::to_value(marked_response(8, 20, &b)).unwrap();
    let route = scripted_route(vec![
        Ok(first),
        Ok(last),
        Ok(reply),
        Ok(wrapped_refusal("no_coverage")),
    ]);
    let gate = hold_next_call(&route);
    let trust = Arc::new(Mutex::new(a));
    let poller = trusted_poller(&dir, route.clone(), cache.clone(), {
        let trust = trust.clone();
        move || TrustObservation::Record(trust.lock().unwrap().clone())
    });
    let first = tokio::spawn(async move { poller.poll().await });
    wait_for("first catalog page", gate.entered.notified(), String::new).await;
    *trust.lock().unwrap() = b.clone();
    tokio::time::advance(Duration::from_secs(1)).await;
    gate.release.add_permits(1);
    first.await.unwrap().unwrap();
    assert_eq!(route.arguments.lock().unwrap().len(), 4);
    assert_eq!(cache.snapshot().unwrap().trust_id(), Some(b.id.as_str()));
}

/// With an older catalog answering, a saved copy that has an id can't be used, live or after a
/// restart, until a refresh from that catalog succeeds. The refresh replaces the copy with one
/// without an id. Settings a run froze under the old id keep that id, so they stay unusable.
#[tokio::test]
async fn an_older_catalog_must_be_read_before_a_saved_copy_with_an_id_is_used() {
    let dir = test_dir();
    let cache = test_pass_cache(&dir);
    let record = verified(5);
    let marked = serde_json::to_value(marked_response(7, 10, &record)).unwrap();
    let route = scripted_route(vec![Ok(marked), Ok(wrapped_refusal("no_coverage"))]);
    let answer = record.clone();
    let newer = trusted_poller(&dir, route, cache.clone(), move || {
        TrustObservation::Record(answer.clone())
    });
    newer.poll().await.unwrap();
    assert!(newer.trust.as_ref().unwrap().close().await);

    let older = serde_json::to_value(full_response(6, 9)).unwrap();
    let route = scripted_route(vec![
        Ok(wrapped_refusal("unavailable")),
        Ok(older),
        Ok(wrapped_refusal("no_coverage")),
    ]);
    let poller = trusted_poller(&dir, route, cache.clone(), || TrustObservation::Legacy);
    let decision = poller.trust.as_ref().unwrap().check().await.decision;
    assert_eq!(decision, TrustDecision::Legacy);
    let saved_copies = || {
        [&cache, &test_pass_cache(&dir)].map(|cache| {
            let copy = cache.snapshot().unwrap();
            let id = copy.trust_id().map(str::to_owned);
            (decision.data_use(CatalogData::SavedCopy(id.as_deref())), id)
        })
    };
    let marked = (DataUse::Refresh, Some(record.id.clone()));
    assert_eq!(saved_copies(), [marked.clone(), marked.clone()]);
    assert!(poller.poll().await.is_err());
    assert_eq!(saved_copies(), [marked.clone(), marked]);
    poller.poll().await.unwrap();
    assert_eq!(saved_copies(), [(DataUse::Current, None), (DataUse::Current, None)]);
    assert_eq!(
        decision.data_use(CatalogData::Frozen(Some(&record.id))),
        DataUse::Blocked(Some(
            cortexkit_role_llm_runner::errors::causes::MODEL_LIST_REPLACED
        ))
    );
}

/// An installed copy without an id, so that any write for a list with an id would show: in the
/// copy itself, and in the feature floor that has to be raised before such a list is saved.
struct OldCopy {
    dir: std::path::PathBuf,
    cache: Arc<CatalogCache>,
    saved: Vec<u8>,
}

impl OldCopy {
    fn install() -> Self {
        let dir = test_dir();
        let cache = test_pass_cache(&dir);
        cache.refresh(full_response(6, 9)).unwrap();
        let saved = std::fs::read(dir.join("lkg.json")).unwrap();
        Self { dir, cache, saved }
    }

    fn assert_untouched(&self, case: &str) {
        assert_eq!(
            std::fs::read(self.dir.join("lkg.json")).unwrap(),
            self.saved,
            "{case}"
        );
        for snapshot in self.live_and_reopened() {
            assert_eq!(snapshot.catalog_version(), 6, "{case}");
            assert_eq!(snapshot.trust_id(), None, "{case}");
        }
    }

    fn live_and_reopened(&self) -> [CatalogSnapshot; 2] {
        [
            self.cache.snapshot().unwrap(),
            test_pass_cache(&self.dir).snapshot().unwrap(),
        ]
    }

    fn floor_is_raised(&self) -> bool {
        self.dir
            .join(broca_records::FEATURE_FLOOR_FILENAME)
            .exists()
    }

    fn new_copy_is_staged(&self) -> bool {
        std::fs::read_dir(&self.dir).unwrap().any(|entry| {
            let name = entry.unwrap().file_name();
            let name = name.to_string_lossy();
            name.contains("lkg") && name.ends_with(".tmp")
        })
    }
}

/// Another refresh that holds the writer lock until [`Self::release`] and then installs nothing.
struct WriterLock {
    release: std::sync::mpsc::Sender<()>,
    holder: std::thread::JoinHandle<()>,
}

impl WriterLock {
    fn hold(cache: &Arc<CatalogCache>) -> Self {
        let cache = cache.clone();
        let (release, released) = std::sync::mpsc::channel();
        let (locked, held) = std::sync::mpsc::channel();
        let holder = std::thread::spawn(move || {
            let result = cache.refresh_polled(
                response(1),
                Default::default(),
                1,
                std::time::Instant::now(),
                |_| {
                    locked.send(()).unwrap();
                    released.recv_timeout(EVENT_HANG_GUARD).unwrap();
                    false
                },
            );
            assert!(matches!(result, Err(CatalogRefreshError::Discarded)));
        });
        held.recv_timeout(EVENT_HANG_GUARD).unwrap();
        Self { release, holder }
    }

    fn release(self) {
        self.release.send(()).unwrap();
        self.holder.join().unwrap();
    }
}

/// Wait until both scripted replies of the first pass are read. The replies are ready at once and
/// the test runtime has one thread, so by then the pass has also gone to a blocking thread to be
/// installed. Paused time stands still while that thread runs, so a timer can't guard this wait.
async fn first_pass_read(route: &FakeRoute) {
    while route.arguments.lock().unwrap().len() < 2 {
        tokio::task::yield_now().await;
    }
}

/// Hold the next pass that is about to replace the old copy, with its new copy already on disk.
fn hold_replace(poller: &CatalogPoller) -> Arc<CallGate> {
    let gate = Arc::new(CallGate {
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Semaphore::new(0),
    });
    let held = gate.clone();
    *poller.before_replace.lock().unwrap() = Some(Box::pin(async move {
        held.entered.notify_one();
        held.release.acquire().await.unwrap().forget();
    }));
    gate
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum HeldAt {
    LastOverlay,
    WriterLock,
    DiskWork,
}

#[tokio::test(start_paused = true)]
async fn a_whole_pass_is_discarded_once_another_list_or_a_withdrawal_is_known() {
    let a = verified(5);
    for held_at in [HeldAt::LastOverlay, HeldAt::WriterLock, HeldAt::DiskWork] {
        for newer in [replacement_trust(), withdrawn()] {
            let case = format!("{held_at:?}, {:?}", newer.state);
            let is_withdrawn = newer.state == withdrawn().state;
            let old = OldCopy::install();
            let route = scripted_route(vec![
                Ok(serde_json::to_value(marked_response(7, 10, &a)).unwrap()),
                Ok(wrapped_refusal("no_coverage")),
                Ok(wrapped_refusal("unavailable")),
            ]);
            let trust = Arc::new(Mutex::new(a.clone()));
            let poller = trusted_poller(&old.dir, route.clone(), old.cache.clone(), {
                let trust = trust.clone();
                move || TrustObservation::Record(trust.lock().unwrap().clone())
            });
            let page = hold_next_call(&route);
            let poll = tokio::spawn({
                let poller = poller.clone();
                async move { poller.poll().await }
            });
            wait_for("catalog page", page.entered.notified(), String::new).await;
            let (mut gate, mut lock) = (None, None);
            match held_at {
                HeldAt::LastOverlay => {
                    let overlay = gate.insert(hold_next_call(&route));
                    page.release.add_permits(1);
                    wait_for("overlay", overlay.entered.notified(), String::new).await;
                }
                HeldAt::WriterLock => {
                    lock = Some(WriterLock::hold(&old.cache));
                    page.release.add_permits(1);
                    first_pass_read(&route).await;
                }
                HeldAt::DiskWork => {
                    let replace = gate.insert(hold_replace(&poller));
                    page.release.add_permits(1);
                    replace.entered.notified().await;
                    assert!(old.new_copy_is_staged(), "{case}");
                }
            }

            *trust.lock().unwrap() = newer;
            tokio::time::advance(Duration::from_secs(1)).await;
            if let Some(gate) = gate {
                gate.release.add_permits(1);
            }
            if let Some(lock) = lock {
                lock.release();
            }
            let result = poll.await.unwrap();
            let calls = route.arguments.lock().unwrap().len();
            if is_withdrawn {
                assert_eq!(result, Err(PollError::Withdrawn), "{case}");
                assert_eq!(calls, 2, "{case}");
            } else {
                // The next pass is read under the new id. The catalog refuses it here, so the
                // old copy is still the one to compare with.
                assert!(
                    matches!(&result, Err(PollError::Refused { code: Some(code), .. }) if code == "unavailable"),
                    "{case}: {result:?}"
                );
                assert_eq!(calls, 3, "{case}");
            }
            old.assert_untouched(&case);
            assert_eq!(
                old.floor_is_raised(),
                held_at == HeldAt::DiskWork,
                "{case}: only a pass still current at the writer lock may start disk work"
            );
            assert_eq!(
                old.cache.total_refusals(),
                0,
                "{case}: a discarded pass is not a refused document"
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_pass_is_discarded_when_trust_is_pending_unreadable_or_no_longer_served() {
    let mut pending = verified(5);
    pending.state = fusiform_protocol::CatalogTrustState::FirstReleasePending;
    for (newer, calls) in [
        (TrustObservation::Record(pending), 2),
        (TrustObservation::InvalidStatus, 2),
        (TrustObservation::NoAnswer, 2),
        // A catalog that no longer serves trust can still be read, but not under the old id.
        (TrustObservation::Legacy, 3),
    ] {
        let case = format!("{newer:?}");
        let unanswered = newer == TrustObservation::NoAnswer;
        let old = OldCopy::install();
        let a = verified(5);
        let route = scripted_route(vec![
            Ok(serde_json::to_value(marked_response(7, 10, &a)).unwrap()),
            Ok(wrapped_refusal("no_coverage")),
            Ok(wrapped_refusal("unavailable")),
        ]);
        let trust = Arc::new(Mutex::new(TrustObservation::Record(a)));
        let poller = trusted_poller(&old.dir, route.clone(), old.cache.clone(), {
            let trust = trust.clone();
            move || trust.lock().unwrap().clone()
        });
        let replace = hold_replace(&poller);
        let poll = tokio::spawn(async move { poller.poll().await });
        replace.entered.notified().await;
        *trust.lock().unwrap() = newer;
        tokio::time::advance(Duration::from_secs(1)).await;
        replace.release.add_permits(1);
        let result = poll.await.unwrap();
        // Nothing refused the pass when nobody answered.
        assert!(
            match &result {
                Err(PollError::Transport(_)) => unanswered,
                Err(PollError::Refused { .. }) => !unanswered,
                _ => false,
            },
            "{case}: {result:?}"
        );
        assert_eq!(route.arguments.lock().unwrap().len(), calls, "{case}");
        old.assert_untouched(&case);
    }
}

#[tokio::test(start_paused = true)]
async fn a_pass_discarded_at_the_install_counts_toward_the_three_pass_limit() {
    let a = verified(5);
    let b = replacement_trust();
    for changed_before in [1, 2] {
        let old = OldCopy::install();
        let mut replies: Vec<_> = (0..changed_before)
            .map(|_| Ok(wrapped_refusal("catalog_changed")))
            .collect();
        for reply in [marked_response(7, 10, &a), marked_response(8, 20, &b)] {
            replies.push(Ok(serde_json::to_value(reply).unwrap()));
            replies.push(Ok(wrapped_refusal("no_coverage")));
        }
        let route = scripted_route(replies);
        let trust = Arc::new(Mutex::new(a.clone()));
        let poller = trusted_poller(&old.dir, route.clone(), old.cache.clone(), {
            let trust = trust.clone();
            move || TrustObservation::Record(trust.lock().unwrap().clone())
        });
        let replace = hold_replace(&poller);
        let poll = tokio::spawn(async move { poller.poll().await });
        replace.entered.notified().await;
        *trust.lock().unwrap() = b.clone();
        tokio::time::advance(Duration::from_secs(1)).await;
        replace.release.add_permits(1);
        let result = poll.await.unwrap();
        let calls = route.arguments.lock().unwrap().len();
        if changed_before == 1 {
            result.unwrap();
            assert_eq!(calls, 5);
            for snapshot in old.live_and_reopened() {
                assert_eq!(snapshot.catalog_version(), 8);
                assert_eq!(snapshot.trust_id(), Some(b.id.as_str()));
            }
        } else {
            assert!(
                matches!(&result, Err(PollError::Refused { reason, .. }) if reason.contains("restart limit")),
                "{result:?}"
            );
            assert_eq!(calls, 4);
            old.assert_untouched("three passes discarded");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_pass_that_outwaits_its_trust_result_is_checked_again_and_installs() {
    for observation in [
        TrustObservation::Record(verified(5)),
        TrustObservation::Legacy,
    ] {
        let old = OldCopy::install();
        let mut page = full_response(7, 10);
        if let TrustObservation::Record(record) = &observation {
            page.trust_id = Some(record.id.clone());
        }
        let trust_id = page.trust_id.clone();
        let route = scripted_route(vec![
            Ok(serde_json::to_value(page).unwrap()),
            Ok(wrapped_refusal("no_coverage")),
        ]);
        let checks = Arc::new(AtomicUsize::new(0));
        let poller = trusted_poller(&old.dir, route.clone(), old.cache.clone(), {
            let checks = checks.clone();
            move || {
                checks.fetch_add(1, Ordering::Relaxed);
                observation.clone()
            }
        });
        let lock = WriterLock::hold(&old.cache);
        let replace = hold_replace(&poller);
        let poll = tokio::spawn(async move { poller.poll().await });
        first_pass_read(&route).await;
        assert_eq!(checks.load(Ordering::Relaxed), 1);
        tokio::time::advance(Duration::from_millis(1500)).await;
        lock.release();
        replace.entered.notified().await;
        assert_eq!(checks.load(Ordering::Relaxed), 2);
        old.assert_untouched("waiting to replace the old copy");
        tokio::time::advance(Duration::from_millis(1500)).await;
        replace.release.add_permits(1);

        poll.await.unwrap().unwrap();
        assert_eq!(checks.load(Ordering::Relaxed), 3);
        assert_eq!(route.arguments.lock().unwrap().len(), 2, "one pass");
        for snapshot in old.live_and_reopened() {
            assert_eq!(snapshot.catalog_version(), 7);
            assert_eq!(snapshot.trust_id(), trust_id.as_deref());
        }
    }
}

/// A question that the refresh never took out of the channel keeps its answer unsent. The answer's
/// sender, which this test keeps, stands for that question.
#[test]
fn an_install_stops_waiting_when_its_question_was_lost() {
    let (ask, asked) = mpsc::channel::<()>(1);
    let (unsent, answered) = oneshot::channel::<()>();
    let (done, waited) = std::sync::mpsc::channel();
    std::thread::spawn(move || done.send(wait_for_answer(&ask, answered)));
    drop(asked);
    assert_eq!(waited.recv_timeout(EVENT_HANG_GUARD), Ok(None));
    drop(unsent);

    let (ask, _asked) = mpsc::channel::<()>(1);
    let (answer, answered) = oneshot::channel();
    answer.send(7).unwrap();
    assert_eq!(wait_for_answer(&ask, answered), Some(7));
}

#[tokio::test(start_paused = true)]
async fn an_install_that_outlives_its_refresh_writes_nothing() {
    for at_writer_lock in [true, false] {
        let case = format!("at the writer lock: {at_writer_lock}");
        let old = OldCopy::install();
        let a = verified(5);
        let route = scripted_route(vec![
            Ok(serde_json::to_value(marked_response(7, 10, &a)).unwrap()),
            Ok(wrapped_refusal("no_coverage")),
        ]);
        let poller = trusted_poller(&old.dir, route.clone(), old.cache.clone(), move || {
            TrustObservation::Record(a.clone())
        });
        let cache_users = Arc::strong_count(&old.cache);
        let writer = at_writer_lock.then(|| WriterLock::hold(&old.cache));
        // Without the writer lock, the pass waits in its disk work, for the lock on the floor.
        let floor = (!at_writer_lock).then(|| {
            let floor = old.dir.join(broca_records::FEATURE_FLOOR_FILENAME);
            let lock = broca_owner_only::OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(false)
                .open(floor.with_extension("lock"))
                .unwrap();
            lock.lock().unwrap();
            lock
        });
        let poll = tokio::spawn({
            let poller = poller.clone();
            async move { poller.poll_background().await }
        });
        first_pass_read(&route).await;
        tokio::time::advance(BACKGROUND_REFRESH_BUDGET).await;
        assert_eq!(poll.await.unwrap(), Err(PollError::TimedOut), "{case}");

        drop(floor);
        if let Some(writer) = writer {
            writer.release();
        }
        wait_until_sync("the abandoned install to end", || {
            let users = Arc::strong_count(&old.cache);
            if users == cache_users {
                Ok(())
            } else {
                Err(format!("{users} users of the cache, not {cache_users}"))
            }
        });
        old.assert_untouched(&case);
        assert!(!old.new_copy_is_staged(), "{case}");
        if at_writer_lock {
            assert!(!old.floor_is_raised(), "{case}");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_refresh_whose_time_runs_out_while_it_replaces_the_old_list_reports_success() {
    let old = OldCopy::install();
    let a = verified(5);
    let trust_id = a.id.clone();
    let route = scripted_route(vec![
        Ok(serde_json::to_value(marked_response(7, 10, &a)).unwrap()),
        Ok(wrapped_refusal("no_coverage")),
    ]);
    let poller = trusted_poller(&old.dir, route, old.cache.clone(), move || {
        TrustObservation::Record(a.clone())
    });
    let (allowed, last_step_allowed) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    *poller.while_replacing.lock().unwrap() = Some(Box::new(move || {
        allowed.send(()).unwrap();
        released.recv_timeout(EVENT_HANG_GUARD).unwrap();
    }));
    let started = Instant::now();
    let poll = tokio::spawn(async move { poller.poll_background().await });
    last_step_allowed.await.unwrap();
    tokio::time::advance(BACKGROUND_REFRESH_BUDGET).await;
    // The held thread stops paused time, so let the refresh notice its deadline by yielding.
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert!(
        !poll.is_finished(),
        "the refresh ended while the old list was being replaced"
    );
    old.assert_untouched("the old list is not replaced yet");
    release.send(()).unwrap();

    poll.await.unwrap().unwrap();
    assert!(started.elapsed() >= BACKGROUND_REFRESH_BUDGET);
    for snapshot in old.live_and_reopened() {
        assert_eq!(snapshot.catalog_version(), 7);
        assert_eq!(snapshot.trust_id(), Some(trust_id.as_str()));
    }
}

#[tokio::test(start_paused = true)]
async fn a_withdrawal_whose_save_uses_up_the_refresh_time_is_still_reported_as_withdrawn() {
    let old = OldCopy::install();
    let a = verified(5);
    let route = scripted_route(vec![Ok(wrapped_refusal(CODE_CATALOG_WITHDRAWN))]);
    // The refusal arrives two seconds before the deadline, and a caller waits three for the save.
    *route.delay.lock().unwrap() = Some(BACKGROUND_REFRESH_BUDGET - Duration::from_secs(2));
    let poller = trusted_poller(&old.dir, route.clone(), old.cache.clone(), move || {
        TrustObservation::Record(a.clone())
    });
    // A folder in place of the trust-state file makes every save fail.
    let trust_state = old.dir.join("catalog-trust-state.json");
    std::fs::remove_file(&trust_state).unwrap();
    std::fs::create_dir(trust_state).unwrap();
    let started = Instant::now();

    assert_eq!(poller.poll_background().await, Err(PollError::Withdrawn));
    assert_eq!(started.elapsed(), BACKGROUND_REFRESH_BUDGET);
    assert_eq!(route.arguments.lock().unwrap().len(), 1);
    old.assert_untouched("withdrawn");
}
