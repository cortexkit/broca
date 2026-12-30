use super::*;
use broca_records::{
    record::FetchOutcome, record::OpaqueJson, record::PlanManifest, record::ProviderFetch,
};
use serde_json::json;

pub(in crate::subc_plane) fn catalog(tagged: bool, pinned: bool) -> serde_json::Value {
    let mut tools = Vec::new();
    for name in ["bash", "bash_watch"] {
        let mut tool = json!({"name":name,"description":"Run work", "input_schema":{"type":"object"},
            "capabilities":if tagged { vec!["call.yield/v1"] } else { vec![] }, "result_format":"tool-result/v1"});
        if pinned {
            tool["schema_digest"] = json!("a".repeat(64));
            tool["semantics"] = json!(2);
        }
        tools.push(tool);
    }
    json!({"generation":"one","catalog_digest":"one","tools":tools,"capabilities":{"late_results":true}})
}

pub(in crate::subc_plane) fn plan(provider: &str, pinned: bool) -> PlanManifest {
    plan_from_catalog(provider, catalog(false, pinned))
}

pub(in crate::subc_plane) fn plan_from_catalog(
    provider: &str,
    answer: serde_json::Value,
) -> PlanManifest {
    let (catalog, declarations) =
        broca_fetch_plan::admit::decode_transport_catalog(provider, answer, true, true).unwrap();
    PlanManifest {
        route_providers: Vec::new(),
        rich_ui: None,
        plan: OpaqueJson::from_json_text(
            json!({"tool_items":[{"provider":provider,"preset":"worker"}]}).to_string(),
        )
        .unwrap(),
        plan_identity: "identity".into(),
        composition_digest: "composition".into(),
        fetches: vec![ProviderFetch {
            provider: provider.into(),
            outcome: FetchOutcome::Answered {
                catalog_digest: "original".into(),
                tools: catalog.tools.clone().into(),
                text: None,
                result_ops: None,
                reply: None,
                declarations_frozen: Some(Box::new(declarations)),
                reference_slots: None,
            },
        }],
        tools: catalog.tools.into(),
        system_text: "Frozen system".into(),
        system_digest: "system".into(),
        join_version: 1,
        role_versions: Default::default(),
        declarations: Vec::new(),
    }
}

pub(in crate::subc_plane) fn inventory(provider: &str) -> Vec<CatalogEntry> {
    let mut entry = CatalogEntry::new(provider, Vec::new(), Vec::new()).with_ready(true);
    entry.capabilities = Some(
        serde_json::from_value(
            json!({"provides":["tool-provider/v1","call-keepalive/v1","call-yield/v1"]}),
        )
        .unwrap(),
    );
    vec![entry]
}

/// A provider's new tool definitions reach the first runs after a night: the read from the evening
/// is old, although the runtime's clock says that it is a second old.
#[tokio::test(start_paused = true)]
async fn a_read_from_before_a_sleep_is_read_again() {
    let provider = "transport-slept";
    let plan = plan(provider, true);
    let conn = ScriptedToolPlaneConnection::new(
        vec![inventory(provider); 2],
        vec![Ok(catalog(false, true)), Ok(catalog(true, true))],
    );
    let plane = SubcToolPlane::with_connection(conn.clone(), provider);
    let bind = BindIdentity::new("/project", "test", "slept");
    let evening = plane.run_transport(&bind, None, &plan, None).await;
    assert!(evening.is_empty());
    tokio::time::advance(Duration::from_secs(1)).await;
    broca_core::clock::pretend_sleep(Duration::from_secs(8 * 60 * 60));
    let morning = plane.run_transport(&bind, None, &plan, None).await;
    assert!(morning[provider].yield_tools.is_some());
    assert_eq!(conn.tool_calls.load(Ordering::SeqCst), 2);
    plane.run_transport(&bind, None, &plan, None).await;
    assert_eq!(conn.tool_calls.load(Ordering::SeqCst), 2, "read once");
}

#[tokio::test(start_paused = true)]
async fn run_transport_cache_expires_after_a_minute_and_route_invalidation_forces_a_read() {
    let provider = "transport-ttl";
    let plan = plan(provider, true);
    let conn = ScriptedToolPlaneConnection::new(
        vec![inventory(provider); 3],
        vec![
            Ok(catalog(false, true)),
            Ok(catalog(true, true)),
            Ok(catalog(false, true)),
        ],
    );
    let plane = SubcToolPlane::with_connection(conn.clone(), provider);
    let bind = BindIdentity::new("/project", "test", "ttl");
    assert!(plane
        .run_transport(&bind, None, &plan, None)
        .await
        .is_empty());
    tokio::time::advance(Duration::from_secs(59)).await;
    let another_plane = SubcToolPlane::with_connection(conn.clone(), provider);
    assert!(another_plane
        .run_transport(&bind, None, &plan, None)
        .await
        .is_empty());
    assert_eq!(conn.tool_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        conn.dispatched_presets.lock().unwrap()[0].as_deref(),
        Some("worker")
    );
    tokio::time::advance(Duration::from_secs(1)).await;
    let changed = plane.run_transport(&bind, None, &plan, None).await;
    assert_eq!(
        changed[provider].yield_tools.as_ref().unwrap(),
        &BTreeSet::from(["bash".into(), "bash_watch".into()])
    );
    assert!(changed[provider].schema_pins.is_none());
    assert_eq!(conn.tool_calls.load(Ordering::SeqCst), 2);
    plane.invalidate_route(&bind);
    assert!(plane
        .run_transport(&bind, None, &plan, None)
        .await
        .is_empty());
    assert_eq!(conn.tool_calls.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn run_transport_malformed_catalog_keeps_the_manifest_and_warns_once() {
    let provider = "transport-malformed";
    let plan = plan(provider, true);
    let conn = ScriptedToolPlaneConnection::new(vec![inventory(provider)], vec![Ok(json!(7))]);
    let plane = SubcToolPlane::with_connection(conn.clone(), provider);
    let bind = BindIdentity::new("/project", "test", provider);
    let capture = broca_test_support::LogCapture::new();
    for _ in 0..2 {
        assert!(capture
            .scope_future(plane.run_transport(&bind, None, &plan, None))
            .await
            .is_empty());
    }
    assert_eq!(conn.tool_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        capture
            .events()
            .iter()
            .filter(|event| event.target == "tool_transport")
            .count(),
        1
    );
}

#[tokio::test]
async fn run_transport_successfully_withdrawn_promises_override_but_never_replace_pins() {
    let provider = "transport-withdrawn";
    let plan = plan(provider, true);
    let mut answer = catalog(false, true);
    answer["capabilities"] = json!({"late_results":false});
    for tool in answer["tools"].as_array_mut().unwrap() {
        tool.as_object_mut().unwrap().remove("result_format");
    }
    let conn = ScriptedToolPlaneConnection::new(
        vec![vec![
            CatalogEntry::new(provider, Vec::new(), Vec::new()).with_ready(true)
        ]],
        vec![Ok(answer)],
    );
    let plane = SubcToolPlane::with_connection(conn, provider);
    let bind = BindIdentity::new("/project", "test", provider);
    let facts = plane.run_transport(&bind, None, &plan, None).await;
    assert_eq!(
        facts[provider],
        broca_records::record::FrozenProviderDeclarations::default()
    );
    let dispatch = ToolManifest::from_shared_tools(Arc::clone(&plan.tools))
        .with_plan_manifest(&plan)
        .unwrap();
    let pins = dispatch
        .provider_declarations(provider)
        .unwrap()
        .schema_pins
        .clone();
    let updated = dispatch.with_run_transport(&facts);
    let effective = updated.provider_declarations(provider).unwrap();
    assert!(effective.call_keepalive.is_none());
    assert!(effective.late_results.is_none());
    assert!(effective.result_formats.is_none());
    assert!(effective.yield_tools.is_none());
    assert_eq!(effective.schema_pins, pins);
}

#[tokio::test(start_paused = true)]
async fn run_transport_failed_or_slow_reads_keep_stale_facts_and_warn_once_per_cause() {
    for stale in [false, true] {
        let provider = if stale {
            "transport-stale"
        } else {
            "transport-empty"
        };
        let plan = plan(provider, true);
        let conn = ScriptedToolPlaneConnection::new(
            vec![inventory(provider); 5],
            if stale {
                vec![
                    Ok(catalog(true, true)),
                    Err(ConnError::Protocol("private failure".into())),
                    Err(ConnError::Protocol("private failure".into())),
                ]
            } else {
                vec![
                    Err(ConnError::Protocol("private failure".into())),
                    Err(ConnError::Protocol("private failure".into())),
                ]
            },
        );
        let plane = SubcToolPlane::with_connection(conn.clone(), provider);
        let bind = BindIdentity::new("/project", "test", provider);
        if stale {
            assert!(!plane
                .run_transport(&bind, None, &plan, None)
                .await
                .is_empty());
        }
        tokio::time::advance(Duration::from_secs(60)).await;
        let capture = broca_test_support::LogCapture::new();
        for _ in 0..2 {
            let facts = capture
                .scope_future(plane.run_transport(&bind, None, &plan, None))
                .await;
            assert_eq!(!facts.is_empty(), stale);
        }
        for _ in 0..2 {
            tokio::time::advance(Duration::from_secs(60)).await;
            conn.script_route_open(provider, Duration::from_secs(10), None);
            let facts = capture
                .scope_future(plane.run_transport(&bind, None, &plan, None))
                .await;
            assert_eq!(!facts.is_empty(), stale);
        }
        let events = capture.events();
        let warnings: Vec<_> = events
            .iter()
            .filter(|event| event.target == "tool_transport")
            .collect();
        assert_eq!(
            warnings.len(),
            2,
            "one failure and one timeout warning: {warnings:?}"
        );
        assert!(warnings
            .iter()
            .all(|event| !format!("{event:?}").contains("private failure")));
    }
}

#[tokio::test(start_paused = true)]
async fn run_transport_failed_and_slow_attempts_are_throttled_until_invalidation_or_a_minute() {
    for slow in [false, true] {
        let provider = if slow {
            "transport-throttle-slow"
        } else {
            "transport-throttle-failed"
        };
        let plan = plan(provider, true);
        let replies = if slow {
            vec![Ok(catalog(true, true)), Ok(catalog(false, true))]
        } else {
            vec![
                Err(ConnError::Protocol("unavailable".into())),
                Ok(catalog(true, true)),
                Ok(catalog(false, true)),
            ]
        };
        let conn = ScriptedToolPlaneConnection::new(vec![inventory(provider); 3], replies);
        if slow {
            conn.script_route_open(provider, Duration::from_secs(10), None);
        }
        let plane = SubcToolPlane::with_connection(conn.clone(), provider);
        let bind = BindIdentity::new("/project", "test", provider);
        let began = Instant::now();
        assert!(plane
            .run_transport(&bind, None, &plan, None)
            .await
            .is_empty());
        assert!(plane
            .run_transport(&bind, None, &plan, None)
            .await
            .is_empty());
        tokio::time::advance(Duration::from_secs(59).saturating_sub(began.elapsed())).await;
        assert!(plane
            .run_transport(&bind, None, &plan, None)
            .await
            .is_empty());
        assert_eq!(
            conn.catalog_calls.load(Ordering::SeqCst),
            1,
            "failed reads are not retried by intervening runs"
        );
        conn.script_route_open(provider, Duration::ZERO, None);
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(!plane
            .run_transport(&bind, None, &plan, None)
            .await
            .is_empty());
        assert_eq!(conn.catalog_calls.load(Ordering::SeqCst), 2);
        plane.invalidate_route(&bind);
        assert!(plane
            .run_transport(&bind, None, &plan, None)
            .await
            .is_empty());
        assert_eq!(
            conn.catalog_calls.load(Ordering::SeqCst),
            3,
            "invalidation clears the attempt throttle too"
        );
    }
}

#[tokio::test]
async fn run_transport_schema_drift_freezes_the_whole_provider_with_definition_fallback() {
    for (suffix, pinned, drift) in [
        ("pins", true, true),
        ("definition", false, true),
        ("unchanged", false, false),
        ("missing", true, true),
    ] {
        let provider = format!("transport-schema-{suffix}");
        let plan = plan(&provider, pinned);
        let original = serde_json::to_vec(&plan).unwrap();
        let mut answer = catalog(true, pinned);
        if suffix == "pins" {
            answer["tools"][0]["schema_digest"] = json!("b".repeat(64));
        }
        if suffix == "definition" {
            answer["tools"][0]["description"] = json!("Changed");
        }
        if suffix == "missing" {
            answer["tools"].as_array_mut().unwrap().remove(0);
        }
        let conn = ScriptedToolPlaneConnection::new(vec![inventory(&provider)], vec![Ok(answer)]);
        let plane = SubcToolPlane::with_connection(conn, &provider);
        let bind = BindIdentity::new("/project", "test", &provider);
        let (facts, logs) =
            broca_test_support::capture_logs(plane.run_transport(&bind, None, &plan, None)).await;
        assert_eq!(facts.is_empty(), drift);
        assert_eq!(
            logs.iter()
                .filter(|event| event.target == "tool_transport")
                .count(),
            usize::from(drift)
        );
        assert_eq!(
            serde_json::to_vec(&plan).unwrap(),
            original,
            "manifest bytes never change"
        );
    }
}

/// A versioned catalog of one `bash` tool at `version`, with `description`.
fn versioned_catalog(version: &str, description: &str, digest: char) -> serde_json::Value {
    json!({"generation":"one","catalog_digest":version,"tools":[{
        "name":"bash","description":description,"input_schema":{"type":"object"},
        "schema_digest":digest.to_string().repeat(64),"semantics":1,"version":version,
        "capabilities":[]
    }]})
}

/// A frozen plan whose provider answered `versioned_catalog(version, ...)`.
fn versioned_plan(provider: &str, version: &str) -> PlanManifest {
    let mut plan = plan(provider, true);
    let (catalog, declarations) = broca_fetch_plan::admit::decode_transport_catalog(
        provider,
        versioned_catalog(version, "Run work", 'a'),
        true,
        true,
    )
    .unwrap();
    let mut tools = catalog.tools;
    for tool in &mut tools {
        tool.module.get_or_insert_with(|| provider.to_owned());
    }
    plan.tools = tools.clone().into();
    plan.fetches[0].outcome = FetchOutcome::Answered {
        catalog_digest: version.into(),
        tools: tools.into(),
        text: None,
        result_ops: None,
        reply: None,
        declarations_frozen: Some(Box::new(declarations)),
        reference_slots: None,
    };
    plan
}

#[tokio::test(start_paused = true)]
async fn tool_routes_unchanged_provider_schema_is_neither_drift_nor_compatible_change() {
    let provider = "transport-routed-unchanged";
    let mut plan = versioned_plan(provider, "2.1.0");
    plan.route_providers.push(provider.into());
    let FetchOutcome::Answered {
        declarations_frozen: Some(declarations),
        ..
    } = &mut plan.fetches[0].outcome
    else {
        panic!("no declarations")
    };
    declarations.routed_tools = Some(["bash".into()].into());
    Arc::make_mut(&mut plan.tools)[0].input_schema =
        json!({"type":"object","properties":{"machine":{"type":"string"}}}).into();
    let conn = ScriptedToolPlaneConnection::new(
        vec![inventory(provider)],
        vec![Ok(versioned_catalog("2.1.0", "Run work", 'a'))],
    );
    let plane = SubcToolPlane::with_connection(conn, provider);
    let bind = BindIdentity::new("/project", "test", "routed-versions");
    plane.run_transport(&bind, None, &plan, None).await;
    assert!(plane.compatible_tools(&bind, None, &plan).await.is_empty());
}

/// The newest catalog read for a run names the versioned tools a run at a prefix rebuild may
/// take: a new minor or patch with another definition is listed with its current pin; the
/// same definition, or a new major, is not.
#[tokio::test(start_paused = true)]
async fn compatible_tools_are_same_major_tools_the_newest_read_defines_differently() {
    for (current, listed) in [
        (
            versioned_catalog("2.2.0", "Run work, with a timeout", 'b'),
            true,
        ),
        (versioned_catalog("2.1.1", "Run work", 'a'), false),
        (versioned_catalog("3.0.0", "Run other work", 'c'), false),
    ] {
        let provider = format!("transport-versions-{}", current["catalog_digest"]);
        let plan = versioned_plan(&provider, "2.1.0");
        let conn =
            ScriptedToolPlaneConnection::new(vec![inventory(&provider)], vec![Ok(current.clone())]);
        let plane = SubcToolPlane::with_connection(conn.clone(), &provider);
        let bind = BindIdentity::new("/project", "test", "versions");
        assert!(
            plane.compatible_tools(&bind, None, &plan).await.is_empty(),
            "nothing read yet"
        );
        plane.run_transport(&bind, None, &plan, None).await;
        let compatible = plane.compatible_tools(&bind, None, &plan).await;
        assert_eq!(compatible.len(), usize::from(listed), "{current}");
        if listed {
            assert_eq!(compatible[0].provider, provider);
            assert_eq!(compatible[0].tool.description, "Run work, with a timeout");
            assert_eq!(compatible[0].pin.major, Some(2));
            assert_eq!(compatible[0].pin.schema_digest, "b".repeat(64));
        }
    }
}

/// A catalog answer serves only runs that would send the same request on the same route.
/// Another session, or the same session with other plan params, reads its own catalog, and a
/// run that rewrites its prompt prefix takes only the definitions its own read returned.
#[tokio::test(start_paused = true)]
async fn run_transport_answers_serve_only_the_session_and_request_that_read_them() {
    let provider = "transport-isolated";
    let plan = versioned_plan(provider, "2.1.0");
    let conn = ScriptedToolPlaneConnection::new(
        vec![inventory(provider); 3],
        vec![
            Ok(versioned_catalog(
                "2.2.0",
                "Run work for the first session",
                'b',
            )),
            Ok(versioned_catalog("2.1.0", "Run work", 'a')),
            Ok(versioned_catalog("2.1.0", "Run work", 'a')),
        ],
    );
    let plane = SubcToolPlane::with_connection(conn.clone(), provider);
    let first = BindIdentity::new("/project", "test", "first");
    let second = BindIdentity::new("/project", "test", "second");
    plane.run_transport(&first, None, &plan, None).await;
    plane.run_transport(&second, None, &plan, None).await;
    assert_eq!(
        conn.tool_calls.load(Ordering::SeqCst),
        2,
        "the second session reads its own catalog"
    );
    assert!(
        plane
            .compatible_tools(&second, None, &plan)
            .await
            .is_empty(),
        "the second session takes nothing the first session's read returned"
    );
    assert_eq!(
        plane.compatible_tools(&first, None, &plan).await[0]
            .tool
            .description,
        "Run work for the first session"
    );

    let mut other_params = plan.clone();
    other_params.plan = OpaqueJson::from_json_text(
        json!({"tool_items":[{"provider":provider,"preset":"worker",
            "params":{"root":"/elsewhere"}}]})
        .to_string(),
    )
    .unwrap();
    plane.run_transport(&first, None, &other_params, None).await;
    assert_eq!(
        conn.tool_calls.load(Ordering::SeqCst),
        3,
        "other params are another request"
    );
    assert!(conn.dispatched_arguments.lock().unwrap()[2]
        .to_string()
        .contains("/elsewhere"));
    assert!(plane
        .compatible_tools(&first, None, &other_params)
        .await
        .is_empty());
}

/// A scoped session's run reads its providers' catalogs only on a daemon that admits scoped
/// routes. A daemon without `scopes/v1` would drop the scope and answer as if unscoped, so
/// nothing is opened or asked and the run keeps the plan's frozen declarations.
#[tokio::test]
async fn a_scoped_run_reads_no_catalog_on_a_daemon_without_scopes_v1() {
    let provider = "transport-scoped-downgrade";
    let plan = plan(provider, true);
    let conn = ScriptedToolPlaneConnection::new(
        vec![inventory(provider); 2],
        vec![Ok(catalog(true, true))],
    );
    conn.capabilities.lock().unwrap().clear();
    let plane = SubcToolPlane::with_connection(conn.clone(), provider);
    let bind = BindIdentity::new("/project", "test", provider);
    let scope = broca_protocol::SessionScope {
        owner: broca_protocol::BindPrincipal::Reserved {
            module_id: "prefrontal".into(),
        },
        agent_id_frozen: false,
        scope_ref: "head".into(),
        scope_epoch: 1,
        flow_id: None,
        sender: None,
        agent_id: None,
        run_id: None,
    };
    assert!(plane
        .run_transport(&bind, Some(&scope), &plan, None)
        .await
        .is_empty());
    assert_eq!(
        conn.route_open_calls.load(Ordering::SeqCst),
        0,
        "no route opens without scopes/v1"
    );
    assert_eq!(conn.tool_calls.load(Ordering::SeqCst), 0);
}

/// A frozen plan of the tools of both `first` and `second`.
fn plan_of_two(first: &str, second: &str) -> PlanManifest {
    let mut both = plan(first, true);
    let other = plan(second, true);
    both.plan = OpaqueJson::from_json_text(
        json!({"tool_items":[
            {"provider":first,"preset":"worker"},{"provider":second,"preset":"worker"}
        ]})
        .to_string(),
    )
    .unwrap();
    both.fetches.extend(other.fetches);
    let mut tools = both.tools.to_vec();
    tools.extend(other.tools.iter().map(|tool| {
        let mut tool = tool.clone();
        tool.name = format!("other_{}", tool.name);
        tool
    }));
    both.tools = tools.into();
    both
}

fn both_listed(first: &str, second: &str) -> Vec<CatalogEntry> {
    let mut listed = inventory(first);
    listed.extend(inventory(second));
    listed
}

/// The run a message starts takes the catalogs the message's own admission read: it asks no
/// provider again, and freezes nothing over the plan. The read counts from when the admission
/// began, so a run a minute later reads the catalogs again, as after any other read.
#[tokio::test(start_paused = true)]
async fn a_run_takes_the_catalogs_its_own_message_read_and_a_run_a_minute_later_reads_again() {
    let (first, second) = ("transport-admitted-a", "transport-admitted-b");
    let plan = plan_of_two(first, second);
    let mut newer = catalog(true, true);
    for tool in catalog(true, true)["tools"].as_array().unwrap() {
        let mut tool = tool.clone();
        tool["name"] = json!(format!("other_{}", tool["name"].as_str().unwrap()));
        newer["tools"].as_array_mut().unwrap().push(tool);
    }
    let conn = ScriptedToolPlaneConnection::new(
        vec![both_listed(first, second)],
        vec![Ok(newer.clone()), Ok(newer)],
    );
    let plane = SubcToolPlane::with_connection(conn.clone(), first);
    let bind = BindIdentity::new("/project", "test", "admitted");
    let read_at = broca_core::clock::SleepAwareInstant::now();
    tokio::time::advance(Duration::from_secs(4)).await;
    keep_admitted_transport(&bind, None, &plan, None, read_at);

    assert!(plane
        .run_transport(&bind, None, &plan, None)
        .await
        .is_empty());
    assert!(plane.compatible_tools(&bind, None, &plan).await.is_empty());
    tokio::time::advance(Duration::from_secs(55)).await;
    assert!(plane
        .run_transport(&bind, None, &plan, None)
        .await
        .is_empty());
    assert_eq!(conn.catalog_calls.load(Ordering::SeqCst), 0);
    assert_eq!(conn.route_open_calls.load(Ordering::SeqCst), 0);
    assert_eq!(conn.tool_calls.load(Ordering::SeqCst), 0);

    tokio::time::advance(Duration::from_secs(1)).await;
    let changed = plane.run_transport(&bind, None, &plan, None).await;
    assert_eq!(changed.keys().collect::<Vec<_>>(), [first, second]);
    assert_eq!(conn.tool_calls.load(Ordering::SeqCst), 2);
}

/// What an admission read never takes the place of a newer read, and never serves another
/// session.
#[tokio::test(start_paused = true)]
async fn an_admission_is_kept_for_its_own_session_and_never_over_a_newer_read() {
    let provider = "transport-admitted-late";
    let plan = plan(provider, true);
    let conn = ScriptedToolPlaneConnection::new(
        vec![inventory(provider); 2],
        vec![Ok(catalog(true, true)), Ok(catalog(true, true))],
    );
    let plane = SubcToolPlane::with_connection(conn.clone(), provider);
    let bind = BindIdentity::new("/project", "test", "admitted-late");
    let read_at = broca_core::clock::SleepAwareInstant::now();
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(!plane
        .run_transport(&bind, None, &plan, None)
        .await
        .is_empty());
    keep_admitted_transport(&bind, None, &plan, None, read_at);
    assert!(
        !plane
            .run_transport(&bind, None, &plan, None)
            .await
            .is_empty(),
        "the newer read still stands"
    );
    assert_eq!(conn.tool_calls.load(Ordering::SeqCst), 1);
    let other = BindIdentity::new("/project", "test", "admitted-other");
    assert!(!plane
        .run_transport(&other, None, &plan, None)
        .await
        .is_empty());
    assert_eq!(conn.tool_calls.load(Ordering::SeqCst), 2);
}

/// A run asks its providers at the same time: it waits for the slowest, not for all in turn, and
/// a provider that doesn't answer in time costs the others nothing. The daemon's module list is
/// read once for all of them.
#[tokio::test(start_paused = true)]
async fn a_run_asks_its_providers_together_and_a_silent_one_keeps_only_its_own_frozen_facts() {
    // The silent provider sorts first: asked in turn, it used up the whole budget.
    let (silent, answering) = ("transport-together-a", "transport-together-b");
    let plan = plan_of_two(silent, answering);
    let mut newer = catalog(true, true);
    for tool in newer["tools"].as_array_mut().unwrap() {
        tool["name"] = json!(format!("other_{}", tool["name"].as_str().unwrap()));
    }
    let conn =
        ScriptedToolPlaneConnection::new(vec![both_listed(silent, answering)], vec![Ok(newer)]);
    conn.script_route_open(silent, Duration::from_secs(60), None);
    conn.script_route_open(answering, Duration::from_secs(3), None);
    let plane = SubcToolPlane::with_connection(conn.clone(), silent);
    let bind = BindIdentity::new("/project", "test", "together");
    let asked = Instant::now();
    let capture = broca_test_support::LogCapture::new();
    let changed = capture
        .scope_future(plane.run_transport(&bind, None, &plan, None))
        .await;
    assert_eq!(asked.elapsed(), Duration::from_secs(5));
    assert_eq!(changed.keys().collect::<Vec<_>>(), [answering]);
    assert_eq!(conn.catalog_calls.load(Ordering::SeqCst), 1);

    // Both waits are reported, each with its provider and how it ended.
    let waits: BTreeSet<_> = capture
        .events()
        .iter()
        .filter(|event| event.target == "provider_wait")
        .map(|event| {
            ["provider", "during", "outcome", "elapsed_ms"].map(|field| event.fields[field].clone())
        })
        .collect();
    assert_eq!(
        waits,
        BTreeSet::from([
            [silent, "run_start", "unfinished", "5000"].map(str::to_owned),
            [answering, "run_start", "answered", "3000"].map(str::to_owned),
        ])
    );
}

/// `provider` as the daemon lists it while its program runs as launch `spawn`.
fn started(provider: &str, spawn: u64) -> Vec<CatalogEntry> {
    let mut listed = inventory(provider);
    listed[0].incarnation = Some("daemon".into());
    listed[0].spawn = Some(spawn);
    listed
}

/// Lets the tasks that are due run.
async fn settle() {
    for _ in 0..20 {
        tokio::task::yield_now().await;
    }
}

/// A provider whose program is still the one that was read last is not waited for: the run takes
/// the newest read, and the provider is read beside it, once however many runs start meanwhile.
/// That read reaches the session's next run, and nothing of the run under way.
#[tokio::test(start_paused = true)]
async fn a_run_starts_with_the_newest_read_of_a_provider_still_running() {
    let provider = "transport-beside";
    let plan = versioned_plan(provider, "2.1.0");
    let conn = ScriptedToolPlaneConnection::new(
        vec![started(provider, 1); 3],
        vec![
            Ok(versioned_catalog("2.1.0", "Run work", 'a')),
            Ok(versioned_catalog("2.2.0", "Run work, with a timeout", 'b')),
        ],
    );
    let plane = SubcToolPlane::with_connection(conn.clone(), provider);
    let bind = BindIdentity::new("/project", "test", "beside");
    conn.script_route_open(provider, Duration::from_secs(3), None);
    let asked = Instant::now();
    assert!(plane
        .run_transport(&bind, None, &plan, None)
        .await
        .is_empty());
    assert_eq!(asked.elapsed(), Duration::from_secs(3), "never read before");

    tokio::time::advance(Duration::from_secs(60)).await;
    for _ in 0..2 {
        let asked = Instant::now();
        assert!(plane
            .run_transport(&bind, None, &plan, None)
            .await
            .is_empty());
        assert_eq!(asked.elapsed(), Duration::ZERO);
    }
    settle().await;
    assert_eq!(conn.route_open_calls.load(Ordering::SeqCst), 2);
    tokio::time::advance(Duration::from_secs(3)).await;
    settle().await;
    assert_eq!(conn.tool_calls.load(Ordering::SeqCst), 2);
    assert!(
        plane.compatible_tools(&bind, None, &plan).await.is_empty(),
        "the run that started before the read finished takes nothing from it"
    );

    plane.run_transport(&bind, None, &plan, None).await;
    assert_eq!(
        plane.compatible_tools(&bind, None, &plan).await[0]
            .tool
            .description,
        "Run work, with a timeout"
    );
    assert_eq!(conn.tool_calls.load(Ordering::SeqCst), 2);
}

/// A provider that stopped answering holds up no run while its program is the one read last.
#[tokio::test(start_paused = true)]
async fn a_silent_provider_still_running_holds_up_no_run() {
    let provider = "transport-beside-silent";
    let plan = plan(provider, true);
    let conn = ScriptedToolPlaneConnection::new(
        vec![started(provider, 1); 4],
        vec![Ok(catalog(true, true))],
    );
    let plane = SubcToolPlane::with_connection(conn.clone(), provider);
    let bind = BindIdentity::new("/project", "test", "beside-silent");
    assert!(!plane
        .run_transport(&bind, None, &plan, None)
        .await
        .is_empty());
    conn.script_route_open(provider, Duration::from_secs(600), None);
    for _ in 0..3 {
        tokio::time::advance(Duration::from_secs(60)).await;
        settle().await;
        let asked = Instant::now();
        assert!(!plane
            .run_transport(&bind, None, &plan, None)
            .await
            .is_empty());
        assert_eq!(asked.elapsed(), Duration::ZERO);
        settle().await;
    }
    assert_eq!(conn.route_open_calls.load(Ordering::SeqCst), 4);
    assert_eq!(
        conn.max_concurrent_route_opens.load(Ordering::SeqCst),
        1,
        "each read beside a run ended before the next began"
    );
}

/// A provider started again since its last read is waited for, since its new program may have
/// withdrawn what the old one promised. A connection that follows the daemon's list notices at the
/// next run, however recent the last read is; a failed attempt on the new program is not repeated
/// within the minute.
#[tokio::test(start_paused = true)]
async fn a_run_waits_for_a_provider_started_again_since_its_last_read() {
    let provider = "transport-restarted";
    let plan = plan(provider, true);
    let conn = ScriptedToolPlaneConnection::new(
        vec![
            started(provider, 1),
            started(provider, 2),
            started(provider, 3),
        ],
        vec![
            Ok(catalog(true, true)),
            Ok(catalog(false, true)),
            Err(ConnError::Protocol("unavailable".into())),
        ],
    );
    let generation = |generation| {
        *conn.catalog_generation.lock().unwrap() =
            Some(crate::connection::CatalogGeneration::for_test(generation));
    };
    let plane = SubcToolPlane::with_connection(conn.clone(), provider);
    let bind = BindIdentity::new("/project", "test", "restarted");
    generation(1);
    assert!(!plane
        .run_transport(&bind, None, &plan, None)
        .await
        .is_empty());
    tokio::time::advance(Duration::from_secs(1)).await;
    generation(2);
    conn.script_route_open(provider, Duration::from_secs(3), None);
    let asked = Instant::now();
    assert!(
        plane
            .run_transport(&bind, None, &plan, None)
            .await
            .is_empty(),
        "what the new program answered"
    );
    assert_eq!(asked.elapsed(), Duration::from_secs(3));

    generation(3);
    for _ in 0..2 {
        assert!(plane
            .run_transport(&bind, None, &plan, None)
            .await
            .is_empty());
    }
    assert_eq!(conn.tool_calls.load(Ordering::SeqCst), 3, "one failed try");
}

/// The module whose message a run answers is never waited for, whether its program is new or it
/// was never read: it may answer nothing until its message is answered. It is read beside the run.
#[tokio::test(start_paused = true)]
async fn a_run_never_waits_for_the_module_whose_message_it_answers() {
    let provider = "transport-sender";
    let plan = plan(provider, true);
    let conn = ScriptedToolPlaneConnection::new(
        vec![started(provider, 1), started(provider, 2)],
        vec![Ok(catalog(true, true)), Ok(catalog(false, true))],
    );
    conn.script_route_open(provider, Duration::from_secs(3), None);
    let plane = SubcToolPlane::with_connection(conn.clone(), provider);
    let bind = BindIdentity::new("/project", "test", "sender");
    let run = |plane: &SubcToolPlane| {
        let asked = Instant::now();
        let facts = futures::FutureExt::now_or_never(plane.run_transport(
            &bind,
            None,
            &plan,
            Some(provider),
        ))
        .expect("nothing is waited for");
        assert_eq!(asked.elapsed(), Duration::ZERO);
        !facts.is_empty()
    };
    let capture = broca_test_support::LogCapture::new();
    capture.in_scope(|| assert!(!run(&plane), "never read: the plan's own facts"));
    assert!(capture.events().iter().any(|event| {
        event.target == "tool_transport" && event.fields["cause"] == "sender_never_read"
    }));
    settle().await;
    tokio::time::advance(Duration::from_secs(3)).await;
    settle().await;
    assert!(run(&plane), "what was read beside the first run");
    tokio::time::advance(Duration::from_secs(60)).await;
    assert!(run(&plane), "a new program, still the newest known read");
    settle().await;
    tokio::time::advance(Duration::from_secs(3)).await;
    settle().await;
    assert!(!run(&plane), "what was read beside the last run");
}
