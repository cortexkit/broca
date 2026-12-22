use crate::catalog_trust::TrustObservation;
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
    let record: CatalogTrust = serde_json::from_str(include_str!(
        "../tests/fixtures/catalog-trust/withdrawn-file.json"
    ))
    .unwrap();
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
async fn withdrawal_is_terminal_even_outside_the_remaining_byte_budget() {
    let record = verified(5);
    let ordinary = serde_json::to_value(marked_response(7, 10, &record)).unwrap();
    let refusal = json!({"code": CODE_CATALOG_WITHDRAWN, "message": "list withdrawn"});
    for (replies, bytes) in [
        (vec![Ok(refusal.clone())], 1),
        (vec![Ok(tool_reply(refusal.clone(), true))], 1),
        (
            vec![Ok(ordinary.clone()), Ok(tool_reply(refusal, true))],
            serde_json::to_vec(&ordinary).unwrap().len(),
        ),
    ] {
        let calls = replies.len();
        let dir = test_dir();
        let cache = test_pass_cache(&dir);
        let route = scripted_route(replies);
        let record = record.clone();
        let poller = trusted_poller(&dir, route.clone(), cache.clone(), move || {
            TrustObservation::Record(record.clone())
        });
        assert_eq!(
            poller
                .poll_with_limits(MAX_CATALOG_PAGES, bytes, RefreshKind::Requested)
                .await,
            Err(PollError::Withdrawn)
        );
        assert_eq!(route.arguments.lock().unwrap().len(), calls);
        assert!(cache.snapshot().is_err());
        assert!(!dir.join("lkg.json").exists());
    }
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

fn hold_first_call(route: &FakeRoute) -> Arc<FirstCallGate> {
    let gate = Arc::new(FirstCallGate {
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Semaphore::new(0),
    });
    *route.first_call_gate.lock().unwrap() = Some(gate.clone());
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
    let gate = hold_first_call(&route);
    let poller = trusted_poller(&dir, route.clone(), cache.clone(), move || {
        TrustObservation::Record(record.clone())
    });
    let background = tokio::spawn({
        let poller = poller.clone();
        async move { poller.poll_background().await }
    });
    broca_test_support::wait_for(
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
    let gate = hold_first_call(&route);
    let poller = trusted_poller(&dir, route.clone(), cache.clone(), move || {
        TrustObservation::Record(record.clone())
    });
    let installed = first_install(&poller);
    let started = Instant::now();
    let requested = tokio::spawn({
        let poller = poller.clone();
        async move { poller.poll().await }
    });
    broca_test_support::wait_for(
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

    broca_test_support::wait_for("successful startup retry", installed, String::new)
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

    broca_test_support::wait_for("first catalog install", installed, String::new)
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
    let gate = hold_first_call(&route);
    let poller = trusted_poller(&dir, route.clone(), cache.clone(), move || {
        TrustObservation::Record(record.clone())
    });
    let first = tokio::spawn({
        let poller = poller.clone();
        async move { poller.poll().await }
    });
    broca_test_support::wait_for("first catalog page", gate.entered.notified(), String::new).await;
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
    let gate = hold_first_call(&route);
    let trust = Arc::new(Mutex::new(a));
    let poller = trusted_poller(&dir, route.clone(), cache.clone(), {
        let trust = trust.clone();
        move || TrustObservation::Record(trust.lock().unwrap().clone())
    });
    let first = tokio::spawn({
        let poller = poller.clone();
        async move { poller.poll().await }
    });
    broca_test_support::wait_for("first catalog page", gate.entered.notified(), String::new).await;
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
    let gate = hold_first_call(&route);
    let trust = Arc::new(Mutex::new(a));
    let poller = trusted_poller(&dir, route.clone(), cache.clone(), {
        let trust = trust.clone();
        move || TrustObservation::Record(trust.lock().unwrap().clone())
    });
    let first = tokio::spawn(async move { poller.poll().await });
    broca_test_support::wait_for("first catalog page", gate.entered.notified(), String::new).await;
    *trust.lock().unwrap() = b.clone();
    tokio::time::advance(Duration::from_secs(1)).await;
    gate.release.add_permits(1);
    first.await.unwrap().unwrap();
    assert_eq!(route.arguments.lock().unwrap().len(), 4);
    assert_eq!(cache.snapshot().unwrap().trust_id(), Some(b.id.as_str()));
}
