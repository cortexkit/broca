fn chatgpt_context_fixture() -> serde_json::Value {
    serde_json::from_str(include_str!(
        "../../broca-catalog/tests/fixtures/fusiform-chatgpt-context.json"
    ))
    .unwrap()
}

#[tokio::test]
async fn chatgpt_poll_persists_plane_context_separately_from_ordinary_rows() {
    use serde_json::json;

    let fixture = chatgpt_context_fixture();
    let route = scripted_route(vec![
        Ok(fixture["ordinary"].clone()),
        Ok(tool_reply(fixture["chatgpt"].clone(), false)),
    ]);
    let dir = test_dir();
    let path = dir.join("lkg.json");
    let cache = Arc::new(CatalogCache::open(&path));
    let poller = CatalogPoller::with_route(route.clone(), identity(), cache.clone());

    poller.poll().await.unwrap();
    let saved: serde_json::Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(saved["models"], fixture["ordinary"]["models"]);
    assert_eq!(
        saved["auth_method_context_limits"]["chatgpt"]["openai"],
        json!({"gpt-6.2-sol": 500000, "gpt-6.3-astra": 872000})
    );
    let reloaded = CatalogCache::open(&path).snapshot().unwrap();
    for snapshot in [cache.snapshot().unwrap(), reloaded] {
        assert_eq!(
            snapshot.context_limit_for_auth_method("chatgpt", "openai", "gpt-6.2-sol"),
            Some(500_000)
        );
        assert_eq!(
            snapshot.context_limit_for_auth_method("chatgpt", "openai", "gpt-6.3-astra"),
            Some(872_000)
        );
        assert_eq!(
            snapshot.context_limit_for_auth_method("apikey", "openai", "gpt-6.2-sol"),
            Some(1_050_000)
        );
    }
    let calls = route.arguments.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(route.opens.load(Ordering::Relaxed), 1);
    assert_eq!(
        calls[1],
        json!({"provider_id": "openai", "auth_method": "chatgpt", "fact_prefixes": ["limit.context"]})
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn chatgpt_poll_on_first_boot_with_a_missing_plane_uses_the_ordinary_catalog() {
    let fixture = chatgpt_context_fixture();
    let route = scripted_route(vec![
        Ok(fixture["ordinary"].clone()),
        Ok(wrapped_refusal("no_coverage")),
    ]);
    let cache = Arc::new(CatalogCache::empty());
    let poller = CatalogPoller::with_route(route.clone(), identity(), cache.clone());

    poller.poll().await.unwrap();
    assert_eq!(route.arguments.lock().unwrap().len(), 2);
    assert_eq!(
        cache
            .snapshot()
            .unwrap()
            .context_limit_for_auth_method("chatgpt", "openai", "gpt-6.2-sol"),
        Some(1_050_000)
    );
    assert_eq!(cache.total_refusals(), 0);
}

#[tokio::test]
async fn chatgpt_poll_retains_its_overlay_on_failure_and_replaces_it_on_recovery() {
    use serde_json::json;

    let fixture = chatgpt_context_fixture();
    let mut ordinary = fixture["ordinary"].clone();
    ordinary["catalog_version"] = json!(8);
    let mut recovered = fixture["chatgpt"].clone();
    recovered["catalog_version"] = json!(8);
    recovered["models"] = json!({"openai/gpt-6.3-astra": {"limit.context": 750000}});
    let route = scripted_route(vec![
        Ok(fixture["ordinary"].clone()),
        Ok(fixture["chatgpt"].clone()),
        Ok(ordinary.clone()),
        Err(ConnError::Transport("plane read disconnected".into())),
        Ok(ordinary.clone()),
        Ok(fixture["chatgpt"].clone()),
        Ok(ordinary.clone()),
        Ok(recovered.clone()),
        Ok(ordinary),
        Ok(wrapped_refusal("no_coverage")),
    ]);
    let dir = test_dir();
    let path = dir.join("lkg.json");
    let cache = Arc::new(CatalogCache::open(&path));
    let poller = CatalogPoller::with_route(route, identity(), cache.clone());

    let saved =
        || -> serde_json::Value { serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap() };
    poller.poll().await.unwrap();
    let original = saved()["auth_method_context_limits"]["chatgpt"]["openai"].clone();
    assert_eq!(
        original,
        json!({"gpt-6.2-sol": 500000, "gpt-6.3-astra": 872000})
    );

    let (_, events) = broca_test_support::capture_logs(async {
        for _ in 0..2 {
            poller.poll().await.unwrap();
            assert_eq!(saved()["catalog_version"], 8);
            assert_eq!(
                saved()["auth_method_context_limits"]["chatgpt"]["openai"],
                original
            );
        }
    })
    .await;
    let warnings = events
        .iter()
        .filter(|event| event.target == "catalog" && event.level == tracing::Level::WARN)
        .count();
    assert_eq!(warnings, 1, "warn once for the failed plane reads");

    poller.poll().await.unwrap();
    assert_eq!(
        saved()["auth_method_context_limits"]["chatgpt"]["openai"],
        json!({"gpt-6.3-astra": 750000})
    );
    let recovered = cache.snapshot().unwrap();
    assert_eq!(
        recovered.context_limit_for_auth_method("chatgpt", "openai", "gpt-6.2-sol"),
        Some(1_050_000)
    );
    assert_eq!(
        recovered.context_limit_for_auth_method("chatgpt", "openai", "gpt-6.3-astra"),
        Some(750_000)
    );
    poller.poll().await.unwrap();
    assert!(saved().get("auth_method_context_limits").is_none());
    assert_eq!(
        cache.total_refusals(),
        0,
        "ordinary refresh is still healthy"
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn a_failed_overlay_read_keeps_the_old_overlay_only_under_the_same_trust_id() {
    use serde_json::json;

    const FIRST: &str = "b5c5d3e41310b47d2bf2e7e3663c8c4f";
    const SECOND: &str = "598f601da6e7505aaeba4f0d3e481e32";
    let fixture = chatgpt_context_fixture();
    let read = |name: &str, trust_id: &str| {
        let mut reply = fixture[name].clone();
        reply["trust_id"] = json!(trust_id);
        reply
    };
    let failed = || Err(ConnError::Transport("plane read disconnected".into()));
    let dir = test_dir();
    let path = dir.join("lkg.json");
    let cache = Arc::new(
        CatalogCache::open(&path)
            .with_feature_floor(dir.join(broca_records::FEATURE_FLOOR_FILENAME)),
    );
    for (trust_id, overlay, limit) in [
        (FIRST, Ok(read("chatgpt", FIRST)), 500_000),
        (FIRST, failed(), 500_000),
        // The ordinary row's own limit: the first list's overlay is gone.
        (SECOND, failed(), 1_050_000),
        (SECOND, Ok(read("chatgpt", SECOND)), 500_000),
    ] {
        let route = scripted_route(vec![Ok(read("ordinary", trust_id)), overlay]);
        CatalogPoller::with_route(route, identity(), cache.clone())
            .poll()
            .await
            .unwrap();
        for snapshot in [
            cache.snapshot().unwrap(),
            CatalogCache::open(&path).snapshot().unwrap(),
        ] {
            assert_eq!(snapshot.trust_id(), Some(trust_id));
            assert_eq!(
                snapshot.context_limit_for_auth_method("chatgpt", "openai", "gpt-6.2-sol"),
                Some(limit)
            );
        }
    }

    // An overlay from another trust period than its pages installs neither.
    let saved = std::fs::read(&path).unwrap();
    let route = scripted_route(
        (0..MAX_CATALOG_PASSES)
            .flat_map(|_| [Ok(read("ordinary", FIRST)), Ok(read("chatgpt", SECOND))])
            .collect(),
    );
    let error = CatalogPoller::with_route(route, identity(), cache.clone())
        .poll()
        .await
        .unwrap_err();
    assert!(
        matches!(error, PollError::Refused { ref reason, .. } if reason.contains("trust id")),
        "{error}"
    );
    assert_eq!(cache.snapshot().unwrap().trust_id(), Some(SECOND));
    assert_eq!(std::fs::read(&path).unwrap(), saved);
    std::fs::remove_dir_all(dir).unwrap();
}
