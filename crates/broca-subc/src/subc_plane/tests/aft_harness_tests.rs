use super::*;

#[tokio::test]
async fn aft_routes_retain_the_last_declarations_when_the_catalog_cannot_answer() {
    let (conn, _, mut daemon) = SubcConnection::in_process_for_test(1, 1);
    let plane = SubcToolPlane::new(conn, "aft");
    let bind = BindIdentity::new("/project", "broca", "worker");
    let guard = ToolOpenGuard::default();
    let mut previous = None;

    let (_, events) = broca_test_support::capture_logs(async {
        for (generation, provides, v1, harness) in [
            (
                1,
                Some(Some(vec!["tool-provider/v1", "scope-background-tasks/v1"])),
                true,
                "broca",
            ),
            (2, None, true, "broca"),
            (3, Some(None), true, "broca"),
            (4, Some(Some(vec!["tool-provider/v1"])), true, "runner"),
            (5, Some(None), true, "runner"),
            (6, Some(Some(vec![])), false, "runner"),
        ] {
            if let Some(route) = previous.take() {
                assert!(plane
                    .invalidate_route_for_module(&bind, None, "aft", route)
                    .is_some());
            }
            let entries = provides
                .into_iter()
                .map(|provides| {
                    let mut entry = CatalogEntry::new("aft", vec![], vec![]);
                    entry.capabilities = provides.map(|provides| {
                        serde_json::from_value(serde_json::json!({"provides": provides})).unwrap()
                    });
                    entry
                })
                .collect();
            let (opened, ()) =
                tokio::join!(plane.ensure_route(&bind, None, "aft", &guard), async {
                    let request = daemon.next_request().await;
                    assert!(matches!(
                        serde_json::from_slice::<subc_control::ClientControlRequest>(&request.body)
                            .unwrap(),
                        subc_control::ClientControlRequest::CatalogList { .. }
                    ));
                    assert!(daemon.reply(
                        &request,
                        serde_json::to_vec(&subc_control::ClientControlResponse::CatalogList {
                            generation,
                            modules: entries,
                            subc_ops: vec![],
                        })
                        .unwrap()
                    ));

                    let request = daemon.next_request().await;
                    let value: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
                    assert_eq!(
                        value.get("role_versions").cloned(),
                        v1.then(|| serde_json::json!({"tool-provider": "v1"})),
                        "catalog generation {generation}"
                    );
                    assert_eq!(
                        value["identity"]["harness"], harness,
                        "catalog generation {generation}"
                    );
                    assert!(daemon.reply(
                        &request,
                        serde_json::to_vec(&subc_control::ClientControlResponse::RouteOpen {
                            route_channel: generation as u16 + 6,
                            route_epoch: 1,
                            request_window: None,
                            watch_window: None,
                        })
                        .unwrap()
                    ));
                });
            previous = Some(opened.unwrap().0);
        }
    })
    .await;
    let retained = events
        .iter()
        .filter(|event| event.message() == "tool route retained its last known declarations")
        .collect::<Vec<_>>();
    assert_eq!(retained.len(), 2);
    for (event, cause) in retained
        .into_iter()
        .zip(["module_absent", "capabilities_missing"])
    {
        assert_eq!(
            event.fields.get("module_id").map(String::as_str),
            Some("aft")
        );
        assert_eq!(event.fields.get("cause").map(String::as_str), Some(cause));
    }
}

#[tokio::test]
async fn aft_snapshot_refresh_reenables_the_session_harness_without_per_open_catalog_calls() {
    let (conn, _, mut daemon) = SubcConnection::in_process_for_test(1, 1);
    let plane = SubcToolPlane::new(conn, "aft");
    let mut entry = CatalogEntry::new("aft", vec![], vec![]);
    entry.capabilities = Some(
        serde_json::from_value(serde_json::json!({
            "provides": ["tool-provider/v1", "scope-background-tasks/v1"]
        }))
        .unwrap(),
    );
    let catalog_reply = serde_json::to_vec(&subc_control::ClientControlResponse::CatalogList {
        generation: 1,
        modules: vec![entry],
        subc_ops: vec![],
    })
    .unwrap();
    let bind = BindIdentity::new("/project", "broca", "worker");
    let lifecycle = CancellationToken::new();
    let guard = ToolOpenGuard::default();
    let open = || async {
        let catalog = plane.catalog_snapshot().await.unwrap();
        let policy =
            crate::connection::ToolProviderRoutePolicy::for_provider(&catalog, "aft", false);
        plane
            .route_open_for_lifecycle(
                &bind,
                None,
                "aft",
                &lifecycle,
                None,
                &guard,
                DEFAULT_ROUTE_OPEN_PATIENCE,
                RouteShape {
                    tool_provider_v1: true,
                    ..Default::default()
                },
                &policy,
            )
            .await
    };
    for refresh in [false, true] {
        let (result, ()) = tokio::join!(plane.refresh_catalog_snapshot(), async {
            let request = daemon.next_request().await;
            assert!(matches!(
                serde_json::from_slice::<subc_control::ClientControlRequest>(&request.body)
                    .unwrap(),
                subc_control::ClientControlRequest::CatalogList { .. }
            ));
            assert!(daemon.reply(&request, catalog_reply.clone()));
        });
        result.unwrap();
        let (result, ()) = tokio::join!(open(), async {
            let request = daemon.next_request().await;
            let value: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
            assert_eq!(value["identity"]["harness"], "broca");
            let request = if !refresh {
                assert!(daemon.refuse(&request, "old_harness_parser"));
                let request = daemon.next_request().await;
                let value: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
                assert_eq!(value["identity"]["harness"], "runner");
                request
            } else {
                request
            };
            assert!(daemon.reply(
                &request,
                serde_json::to_vec(&subc_control::ClientControlResponse::RouteOpen {
                    route_channel: 7,
                    route_epoch: 1,
                    request_window: None,
                    watch_window: None,
                })
                .unwrap()
            ));
        });
        assert!(result.is_ok(), "route open should succeed");
        if !refresh {
            let (result, ()) = tokio::join!(open(), async {
                let request = daemon.next_request().await;
                let value: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
                assert_eq!(value["identity"]["harness"], "runner");
                assert!(daemon.reply(
                    &request,
                    serde_json::to_vec(&subc_control::ClientControlResponse::RouteOpen {
                        route_channel: 8,
                        route_epoch: 1,
                        request_window: None,
                        watch_window: None,
                    })
                    .unwrap()
                ));
            });
            assert!(result.is_ok(), "remembered runner route should succeed");
        }
        assert!(daemon.take_written_for_test().is_empty());
    }
}
