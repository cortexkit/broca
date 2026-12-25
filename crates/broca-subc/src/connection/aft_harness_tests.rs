use super::*;
use crate::provider_catalog::ProviderCatalog;
use subc_control::CatalogEntry;

pub(super) fn catalog(accepts_broca: bool) -> ProviderCatalog {
    let mut entry = CatalogEntry::new("aft", vec![], vec![]);
    let mut provides = vec!["tool-provider/v1"];
    if accepts_broca {
        provides.push("scope-background-tasks/v1");
    }
    entry.capabilities =
        Some(serde_json::from_value(serde_json::json!({"provides": provides})).unwrap());
    vec![entry].into()
}

async fn open(conn: &SubcConnection, snapshot: &ProviderCatalog) -> ConnResult<RouteHandle> {
    let scope = subc_protocol::scope::ScopeSelector::new(
        subc_protocol::Principal::Reserved {
            module_id: "owner".into(),
        },
        "scope",
        Some(3),
    );
    conn.route_open_dispatch_single_attempt(
        "aft",
        &BindIdentity::new("/project", "broca", "worker"),
        Some(&scope),
        RouteShape {
            tool_provider_v1: true,
            ..Default::default()
        },
        false,
        Some(Arc::clone(&snapshot.aft_harness)),
    )
    .await
}

async fn request_harness(daemon: &mut InProcessModuleEnd, expected: &str) -> Frame {
    let request = daemon.next_request().await;
    let value: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
    assert!(
        matches!(
            serde_json::from_slice::<ClientControlRequest>(&request.body).unwrap(),
            ClientControlRequest::RouteOpen { .. }
        ),
        "no catalog RPC at route open"
    );
    assert_eq!(
        value["identity"],
        serde_json::json!({"harness": expected, "session": "worker"})
    );
    request
}

fn accept(daemon: &InProcessModuleEnd, request: &Frame, channel: u16) {
    assert!(daemon.reply(
        request,
        serde_json::to_vec(&ClientControlResponse::RouteOpen {
            route_channel: channel,
            route_epoch: 1,
            request_window: None,
            watch_window: None,
        })
        .unwrap()
    ));
}

#[tokio::test]
async fn aft_tool_routes_require_the_catalog_capability() {
    for (snapshot, expected) in [
        (catalog(true), "broca"),
        (catalog(false), "runner"),
        (Vec::new().into(), "runner"),
    ] {
        let (conn, _, mut daemon) = SubcConnection::in_process_for_test(1, 1);
        let (result, ()) = tokio::join!(open(&conn, &snapshot), async {
            let request = request_harness(&mut daemon, expected).await;
            accept(&daemon, &request, 7);
        });
        result.unwrap();
        assert!(daemon.take_written_for_test().is_empty());
    }
}

#[tokio::test]
async fn aft_declarations_learned_during_plan_fetch_are_available_to_dispatch() {
    use broca_fetch_plan::admit::{tool_catalog_request, Fetcher};

    async fn request_before<T: std::fmt::Debug>(
        daemon: &mut InProcessModuleEnd,
        operation: impl std::future::Future<Output = T>,
        expected: &str,
    ) -> Frame {
        tokio::select! {
            result = operation => panic!("operation finished before {expected}: {result:?}"),
            request = daemon.next_request() => request,
            () = tokio::time::sleep(broca_test_support::EVENT_HANG_GUARD) => panic!("no {expected} request"),
        }
    }

    let (fetch, _, mut fetch_daemon) = SubcConnection::in_process_for_test(7, 1);
    let (mut dispatch, _, mut dispatch_daemon) = SubcConnection::in_process_for_test(8, 1);
    Arc::get_mut(&mut dispatch.shared)
        .unwrap()
        .route_declarations = Arc::clone(&fetch.shared.route_declarations);
    let bind = BindIdentity::new("/project", "broca", "worker");
    let fetcher = crate::SubcPlanFetcher::new(Arc::new(fetch), bind.clone(), None);
    let plane = crate::SubcToolPlane::new(dispatch, "aft");
    let expected_role = serde_json::json!({"tool-provider": "v1"});

    let request = tool_catalog_request(None);
    let fetch = fetcher.catalog("aft", &request);
    tokio::pin!(fetch);
    let list = request_before(&mut fetch_daemon, &mut fetch, "plan catalog list").await;
    assert!(matches!(
        serde_json::from_slice::<ClientControlRequest>(&list.body).unwrap(),
        ClientControlRequest::CatalogList { .. }
    ));
    assert!(fetch_daemon.reply(
        &list,
        serde_json::to_vec(&ClientControlResponse::CatalogList {
            generation: 1,
            modules: catalog(true).entries().as_ref().clone(),
            subc_ops: vec![],
        })
        .unwrap()
    ));
    let open = request_before(&mut fetch_daemon, &mut fetch, "plan route open").await;
    let body: serde_json::Value = serde_json::from_slice(&open.body).unwrap();
    assert_eq!(body["role_versions"], expected_role);
    assert_eq!(body["identity"]["harness"], "broca");
    accept(&fetch_daemon, &open, 7);
    let call = request_before(&mut fetch_daemon, &mut fetch, "plan tool.catalog call").await;
    assert!(fetch_daemon.reply(&call, br#"{"tools":[]}"#.to_vec()));
    assert_eq!(fetch.await.unwrap(), serde_json::json!({"tools": []}));

    let warm = plane.warm_bind(&bind, Duration::from_secs(3));
    tokio::pin!(warm);
    let list = request_before(&mut dispatch_daemon, &mut warm, "dispatch catalog list").await;
    assert!(matches!(
        serde_json::from_slice::<ClientControlRequest>(&list.body).unwrap(),
        ClientControlRequest::CatalogList { .. }
    ));
    assert!(dispatch_daemon.reply(
        &list,
        serde_json::to_vec(&ClientControlResponse::CatalogList {
            generation: 2,
            modules: vec![],
            subc_ops: vec![],
        })
        .unwrap()
    ));
    let open = request_before(&mut dispatch_daemon, &mut warm, "dispatch route open").await;
    let body: serde_json::Value = serde_json::from_slice(&open.body).unwrap();
    assert_eq!(body["role_versions"], expected_role);
    assert_eq!(body["identity"]["harness"], "broca");
    accept(&dispatch_daemon, &open, 8);
    warm.await.unwrap();
}

#[tokio::test]
async fn aft_harness_fallback_is_remembered_until_snapshot_replaced() {
    let (mut conn, _, mut daemon) = SubcConnection::in_process_for_test(1, 1);
    Arc::get_mut(&mut conn.shared).unwrap().consumer_identity =
        Some(subc_control::ConsumerIdentity {
            module_id: "broca".into(),
            launch_nonce: "test".into(),
        });
    let snapshot = catalog(true);
    let (_, events) = broca_test_support::capture_logs(async {
        let (result, ()) = tokio::join!(open(&conn, &snapshot), async {
            let first = request_harness(&mut daemon, "broca").await;
            assert!(daemon.refuse(&first, "bind_blocked_by_reader"));
            let fallback = request_harness(&mut daemon, "runner").await;
            let mut expected: serde_json::Value = serde_json::from_slice(&first.body).unwrap();
            expected["identity"]["harness"] = serde_json::json!("runner");
            assert_eq!(serde_json::from_slice::<serde_json::Value>(&fallback.body).unwrap(), expected,
                "fallback preserves the consumer identity, scope, session and role/capability declarations");
            accept(&daemon, &fallback, 7);
        });
        result.unwrap();
        let (result, ()) = tokio::join!(open(&conn, &snapshot), async {
            let next = request_harness(&mut daemon, "runner").await;
            accept(&daemon, &next, 8);
        });
        result.unwrap();
        assert!(!snapshot.aft_harness.accepts_broca());
        let refreshed = catalog(true);
        let (result, ()) = tokio::join!(open(&conn, &refreshed), async {
            let next = request_harness(&mut daemon, "broca").await;
            accept(&daemon, &next, 9);
        });
        result.unwrap();
    }).await;
    let warnings = events
        .iter()
        .filter(|event| event.message().contains("until the catalog refreshes"))
        .collect::<Vec<_>>();
    assert_eq!(warnings.len(), 1);
    assert_eq!(
        events
            .iter()
            .filter(|event| event.message() == "AFT tool-route harness decision changed")
            .count(),
        2,
        "the remembered runner decision does not log again for each route"
    );
    assert_eq!(
        warnings[0].fields.get("module_id").map(String::as_str),
        Some("aft")
    );
    assert_eq!(
        warnings[0].fields.get("code").map(String::as_str),
        Some("bind_blocked_by_reader")
    );
    assert!(daemon.take_written_for_test().is_empty());
}

#[tokio::test]
async fn aft_unknown_bind_refusal_returns_the_original_when_runner_is_refused() {
    let (conn, _, mut daemon) = SubcConnection::in_process_for_test(1, 1);
    let snapshot = catalog(true);
    let first_body = serde_json::to_vec(&serde_json::json!({
        "code": "future_target_policy", "message": "first refusal with exact spelling: ß",
        "detail": {"raw": "\\u1234\n", "n": 12}
    }))
    .unwrap();
    let (result, ()) = tokio::join!(open(&conn, &snapshot), async {
        let first = request_harness(&mut daemon, "broca").await;
        assert!(daemon.terminal(&first, FrameType::Error, first_body.clone()));
        let fallback = request_harness(&mut daemon, "runner").await;
        assert!(daemon.refuse(&fallback, "different_runner_refusal"));
    });
    let Err(ConnError::Rejected(actual)) = result else {
        panic!("expected first refusal: {result:?}");
    };
    assert_eq!(actual, decode_error_body(&first_body));
    assert!(
        snapshot.aft_harness.accepts_broca(),
        "a refused runner open proves no compatibility"
    );
    assert!(daemon.take_written_for_test().is_empty());
}

#[tokio::test]
async fn aft_daemon_permanent_refusals_do_not_fallback() {
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        // Name the wire codes independently of the fallback classifier so a missing entry fails.
        for code in [
            "unknown_module",
            "module_removed",
            "permission_denied",
            "scope_not_live",
            "scope_ended",
            "scope_epoch_required",
            "scope_not_carrier",
            "scope_unsupported",
            "scope_bind_proof_required",
            "scope_bind_proof_invalid",
            "scope_bind_proof_mismatch",
            "target_flow_unsupported",
            "target_agent_run_unsupported",
            "target_federated_unsupported",
            "federated_stamp_required",
            "session_address_ambiguous",
        ] {
            let (conn, _, mut daemon) = SubcConnection::in_process_for_test(1, 1);
            let snapshot = catalog(true);
            let opening = open(&conn, &snapshot);
            tokio::pin!(opening);
            tokio::select! {
                result = &mut opening => panic!("open ended before the refusal: {result:?}"),
                () = async {
                    let request = request_harness(&mut daemon, "broca").await;
                    assert!(daemon.refuse(&request, code));
                } => {}
            }
            let result = tokio::select! {
                result = &mut opening => result,
                _ = daemon.next_request() => panic!("{code} must not fall back to runner"),
            };
            assert_eq!(result.unwrap_err().code(), Some(code));
            assert!(snapshot.aft_harness.accepts_broca());
            assert!(daemon.take_written_for_test().is_empty());
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn aft_temporary_refusals_stay_with_existing_retry() {
    let (conn, _, mut daemon) = SubcConnection::in_process_for_test(1, 1);
    let snapshot = catalog(true);
    let retry = retry_route_open(
        RouteOpenRetry::within(Duration::from_secs(1), Duration::from_millis(1)),
        None,
        no_gate,
        || open(&conn, &snapshot),
    );
    let (result, ()) = tokio::join!(retry, async {
        for code in ["module_warming", "scope_not_synced", "scope_changed"] {
            let request = request_harness(&mut daemon, "broca").await;
            assert!(daemon.refuse(&request, code));
        }
        let retried = request_harness(&mut daemon, "broca").await;
        accept(&daemon, &retried, 7);
    });
    result.unwrap();
    assert!(snapshot.aft_harness.accepts_broca());
    assert!(daemon.take_written_for_test().is_empty());
}

#[tokio::test]
async fn aft_transport_and_decode_failures_do_not_fallback() {
    for malformed in [false, true] {
        let (conn, _, mut daemon) = SubcConnection::in_process_for_test(1, 1);
        let snapshot = catalog(true);
        let (result, ()) = tokio::join!(open(&conn, &snapshot), async {
            let request = request_harness(&mut daemon, "broca").await;
            if malformed {
                assert!(daemon.reply(&request, b"not JSON".to_vec()));
            } else {
                conn.deactivate_for_test();
            }
        });
        assert!(matches!(
            result,
            Err(ConnError::Transport(_) | ConnError::Protocol(_))
        ));
        assert!(snapshot.aft_harness.accepts_broca());
        assert!(daemon.take_written_for_test().is_empty());
    }
}
