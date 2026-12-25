use super::*;
use crate::subc_plane::release_held_call;
use crate::ModuleScopeDescriber;
use broca_core::tool_plane::{
    HeldRelease, HeldReleaseDelivery, HeldReleaseGuard, LateResultRegistration, SteerYield,
};
use serde_json::{json, Value};
use subc_control::CatalogEntry;

const FED: &str = "fed:0123456789abcdef0123456789abcdef:aft";

#[path = "held_release_scope_tests.rs"]
mod scope_tests;
#[path = "held_withdrawal_scope_tests.rs"]
mod withdrawal_scope_tests;

fn rig(carrier: bool) -> (SubcConnection, InProcessModuleEnd) {
    let (mut conn, _, daemon) = SubcConnection::in_process_for_test(1, 1);
    if carrier {
        Arc::get_mut(&mut conn.shared).unwrap().consumer_identity =
            Some(subc_control::ConsumerIdentity {
                module_id: "broca".into(),
                launch_nonce: "test".into(),
            });
    }
    (conn, daemon)
}

fn release(module: &str, scoped: bool, session_identity: bool) -> HeldRelease {
    HeldRelease {
        run_id: broca_protocol::RunId("run".into()),
        call: LateResultRegistration {
            lineage: "lineage".into(),
            call_key: "lineage:1".into(),
            module: module.into(),
            bind: BindIdentity::new("/project", "broca", "worker"),
            scope: scoped.then(|| {
                serde_json::from_value(json!({
                    "owner":{"kind":"reserved","module_id":"owner"}, "ref":"scope", "scope_epoch":3,
                }))
                .unwrap()
            }),
            routed: module.starts_with("fed:"),
        },
        tool_call_id: broca_protocol::ToolCallId("count".into()),
        session_identity,
        reason: SteerYield::UrgentNotice,
    }
}

async fn ask(conn: &SubcConnection, call: &HeldRelease) -> HeldReleaseDelivery {
    release_held_call(
        conn,
        &ModuleScopeDescriber::new(),
        call,
        &HeldReleaseGuard::default(),
    )
    .await
}

fn parsed(request: &Frame) -> Value {
    serde_json::from_slice(&request.body).unwrap()
}

async fn catalog(daemon: &mut InProcessModuleEnd, module: &str, enabled: bool) {
    let request = daemon.next_request().await;
    assert_eq!(parsed(&request)["op"], "catalog.list");
    let mut entry = CatalogEntry::new(module, vec![], vec![]);
    let mut provides = vec!["tool-provider/v1", "call-yield/v1"];
    if enabled {
        provides.push("held-release/v1");
    }
    if module == "aft" || module.ends_with(":aft") {
        provides.push("scope-background-tasks/v1");
    }
    entry.capabilities = Some(serde_json::from_value(json!({"provides":provides})).unwrap());
    assert!(daemon.reply(
        &request,
        serde_json::to_vec(&ClientControlResponse::CatalogList {
            generation: 1,
            modules: vec![entry],
            subc_ops: vec![],
        })
        .unwrap()
    ));
}

fn open(conn: &SubcConnection, daemon: &InProcessModuleEnd, request: &Frame, channel: u16) {
    // On a socket the connection reader installs the new route before waking the open.
    conn.allow_test_route(channel, 1);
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
async fn held_release_declares_dispatch_capabilities_on_the_recorded_route_and_waits_out_refusals()
{
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        let (conn, mut daemon) = rig(true);
        let call = release(FED, true, true);
        let (delivery, ()) = tokio::join!(ask(&conn, &call), async {
            catalog(&mut daemon, FED, true).await;
            let describe = daemon.next_request().await;
            assert_eq!(parsed(&describe)["op"], "server.describe");
            assert!(daemon.reply(&describe, serde_json::to_vec(&ClientControlResponse::ServerDescribe {
                protocol_ver: 1, subc_ops: vec![], capabilities: vec!["scopes/v1".into()],
                connected_clients: 1, counters: None, build_git_sha: None, build_lock_digest: None,
                capability_requirements: vec![], machine_id: None, config_path: None,
                pid: None, uptime_ms: None, disk: None,
            }).unwrap()));
            let first = daemon.next_request().await;
            let body = parsed(&first);
            assert_eq!(body["target"]["module_id"], FED);
            assert_eq!(body["identity"], json!({"harness":"broca","session":"worker"}));
            assert_eq!(body["scope"]["owner"]["module_id"], "owner");
            assert_eq!(body["scope"]["ref"], "scope");
            assert_eq!(body["scope"]["scope_epoch"], 3);
            let caps: Vec<String> = serde_json::from_value(body["consumer_capabilities"].clone()).unwrap();
            assert!(cortexkit_role_tool_provider::consumer_reads_held_release_v1(Some(&caps)), "{body}");
            assert!(daemon.refuse(&first, "scope_not_synced"));
            let second = daemon.next_request().await;
            assert_eq!(parsed(&second), body);
            assert!(daemon.refuse(&second, "module_reloading"));
            let third = daemon.next_request().await;
            assert_eq!(parsed(&third), body);
                open(&conn, &daemon, &third, 7);
                let request = daemon.next_request().await;
                assert_eq!(request.header.channel, 7);
                let expected = json!({"name":"tool.yield","arguments":{"call_key":"lineage:1","reason":"urgent_notice"}});
                assert_eq!(parsed(&request), expected);
                // This was refused by the router, not delivered to the held call's provider.
                assert!(daemon.refuse(&request, "unknown_channel"));
                let fourth = daemon.next_request().await;
                assert_eq!(parsed(&fourth), body);
                open(&conn, &daemon, &fourth, 8);
                let request = daemon.next_request().await;
                assert_eq!(request.header.channel, 8);
                assert_eq!(parsed(&request), expected);
            assert!(daemon.reply(&request, br#"{"answer":"accepted"}"#.to_vec()));
        });
        assert_eq!(delivery, HeldReleaseDelivery::Accepted);
    }).await.unwrap();
}

#[tokio::test]
async fn held_release_requires_a_carrier_and_the_providers_opt_in() {
    let (conn, mut daemon) = rig(false);
    let call = release("tools", false, false);
    assert_eq!(ask(&conn, &call).await, HeldReleaseDelivery::Undelivered);
    assert!(daemon.take_written_for_test().is_empty());
    let (conn, mut daemon) = rig(true);
    let (result, events) = broca_test_support::capture_logs(tokio::time::timeout(
        broca_test_support::EVENT_HANG_GUARD,
        async { tokio::join!(ask(&conn, &call), catalog(&mut daemon, "tools", false)) },
    ))
    .await;
    assert_eq!(result.unwrap().0, HeldReleaseDelivery::Undelivered);
    assert!(daemon.take_written_for_test().is_empty());
    let events = events
        .iter()
        .filter(|event| event.target == "tool_yield")
        .collect::<Vec<_>>();
    let [event] = events.as_slice() else {
        panic!("expected one skipped release, got {events:?}");
    };
    assert_eq!(event.level, tracing::Level::INFO);
    assert_eq!(event.message(), "tool yield skipped");
    assert_eq!(event.fields["cause"], "provider_lacks_held_release");
}

#[tokio::test(start_paused = true)]
async fn held_release_provider_refusals_and_silence_are_not_retried() {
    for answer in [Some("not_yieldable"), Some("unknown_call"), None] {
        let (conn, mut daemon) = rig(true);
        let call = release("aft", false, false);
        let (result, events) = broca_test_support::capture_logs(tokio::time::timeout(
            broca_test_support::EVENT_HANG_GUARD,
            async {
                tokio::join!(ask(&conn, &call), async {
                    catalog(&mut daemon, "aft", true).await;
                    let route = daemon.next_request().await;
                    assert_eq!(
                        parsed(&route)["identity"]["harness"],
                        "broca",
                        "AFT keeps the original harness"
                    );
                    open(&conn, &daemon, &route, 7);
                    let request = daemon.next_request().await;
                    assert_eq!(parsed(&request)["name"], "tool.yield");
                    if let Some(answer) = answer {
                        assert!(daemon
                            .reply(&request, json!({"answer":answer}).to_string().into_bytes()));
                    }
                })
            },
        ))
        .await;
        let (result, ()) = result.unwrap();
        assert_eq!(result, HeldReleaseDelivery::Sent);
        let events = events
            .iter()
            .filter(|event| event.target == "tool_yield")
            .collect::<Vec<_>>();
        let [event] = events.as_slice() else {
            panic!("expected one release answer, got {events:?}");
        };
        assert_eq!(event.level, tracing::Level::INFO);
        assert_eq!(event.message(), "tool yield answered");
        assert_eq!(
            event.fields["session_address"],
            broca_core::session_addr(&call.call.bind)
        );
        assert_eq!(event.fields["run_id"], "run");
        assert_eq!(event.fields["call_id"], "count");
        assert_eq!(event.fields["provider"], "aft");
        assert_eq!(event.fields["mechanism"], "held_release");
        assert_eq!(event.fields["reason"], "urgent_notice");
        assert_eq!(event.fields["answer"], answer.unwrap_or("timeout"));
        assert!(event.fields["elapsed_ms"].parse::<u64>().is_ok());
        assert!(daemon
            .take_written_for_test()
            .iter()
            .all(|frame| frame.header.ty != FrameType::Request));
    }
}

/// The release binds each provider exactly as the call's dispatch did: the same route policy,
/// fed the same frozen session-identity answer. A federated AFT is not the local `aft`, so it
/// keeps the `runner` harness its dispatch bound, even when its entry declares background tasks.
#[tokio::test]
async fn held_release_binds_the_identity_the_calls_dispatch_bound() {
    for (module, session_identity, harness) in [
        ("aft", false, "broca"),
        (FED, false, "runner"),
        ("tools", false, "runner"),
        (FED, true, "broca"),
        ("tools", true, "broca"),
    ] {
        let (conn, mut daemon) = rig(true);
        let call = release(module, false, session_identity);
        let (result, ()) = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
            tokio::join!(ask(&conn, &call), async {
                catalog(&mut daemon, module, true).await;
                let route = daemon.next_request().await;
                let mut entry = CatalogEntry::new(module, vec![], vec![]);
                let mut provides = vec!["tool-provider/v1", "call-yield/v1", "held-release/v1"];
                if module.ends_with("aft") {
                    provides.push("scope-background-tasks/v1");
                }
                entry.capabilities =
                    Some(serde_json::from_value(json!({"provides": provides})).unwrap());
                let dispatch = ToolProviderRoutePolicy::for_provider(
                    &crate::provider_catalog::ProviderCatalog::from(vec![entry]),
                    module,
                    session_identity,
                )
                .bind(module, &call.call.bind);
                let identity = &parsed(&route)["identity"];
                assert_eq!(
                    identity,
                    &serde_json::to_value(&dispatch).unwrap(),
                    "{module}"
                );
                assert_eq!(identity["harness"], harness, "{module} {session_identity}");
                open(&conn, &daemon, &route, 7);
                let request = daemon.next_request().await;
                assert!(daemon.reply(&request, br#"{"answer":"not_yieldable"}"#.to_vec()));
            })
        })
        .await
        .unwrap();
        assert_eq!(result, HeldReleaseDelivery::Sent);
    }
}

/// A provider's `route_not_bound` and `route_reclaimed` come before dispatch, as the daemon's
/// `stale_route_epoch` does, so the release is reopened instead of counted as delivered.
#[tokio::test]
async fn held_release_reopens_after_a_provider_refusal_before_dispatch() {
    for code in ["route_not_bound", "route_reclaimed"] {
        let (conn, mut daemon) = rig(true);
        let call = release("tools", false, false);
        let (result, ()) = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
            tokio::join!(ask(&conn, &call), async {
                catalog(&mut daemon, "tools", true).await;
                let first = daemon.next_request().await;
                open(&conn, &daemon, &first, 7);
                let request = daemon.next_request().await;
                assert_eq!(parsed(&request)["name"], "tool.yield");
                assert!(daemon.refuse(&request, code));
                let second = daemon.next_request().await;
                assert_eq!(parsed(&second), parsed(&first), "{code} reopens the route");
                open(&conn, &daemon, &second, 8);
                let request = daemon.next_request().await;
                assert_eq!(request.header.channel, 8);
                assert!(daemon.reply(&request, br#"{"answer":"accepted"}"#.to_vec()));
            })
        })
        .await
        .unwrap();
        assert_eq!(result, HeldReleaseDelivery::Accepted, "{code}");
    }
}

/// Only a catalog entry without the capability is a lasting no. A provider missing from the
/// catalog, for example while it restarts, leaves the release to be tried again.
#[tokio::test]
async fn held_release_for_a_provider_missing_from_the_catalog_is_retried() {
    let (conn, mut daemon) = rig(true);
    let call = release("tools", false, false);
    let (result, ()) = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        tokio::join!(ask(&conn, &call), catalog(&mut daemon, "other", true))
    })
    .await
    .unwrap();
    assert_eq!(result, HeldReleaseDelivery::Retryable);
    assert!(daemon.take_written_for_test().is_empty());
}

#[tokio::test]
async fn held_release_stopped_while_waiting_out_a_reload_sends_nothing() {
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        let (conn, mut daemon) = rig(true);
        let call = release("tools", false, false);
        let guard = HeldReleaseGuard::default();
        let describer = ModuleScopeDescriber::new();
        let (delivery, ()) =
            tokio::join!(release_held_call(&conn, &describer, &call, &guard), async {
                catalog(&mut daemon, "tools", true).await;
                let open = daemon.next_request().await;
                assert!(daemon.refuse(&open, "module_reloading"));
                // Stop arrives while the release waits for the provider to come back.
                guard.cancel.cancel();
            });
        assert_eq!(delivery, HeldReleaseDelivery::Undelivered);
        assert!(daemon
            .take_written_for_test()
            .iter()
            .all(|frame| frame.header.ty != FrameType::Request));
    })
    .await
    .unwrap();
}

/// A route open refused with a code the protocol never lets a route open retry fails the same
/// way every time: the release gives up instead of asking again for the whole hold.
#[tokio::test]
async fn held_release_permanent_route_open_refusals_are_not_retried() {
    for code in ["permission_denied", "scope_not_live", "unknown_module"] {
        let (conn, mut daemon) = rig(true);
        let call = release("tools", false, false);
        let (result, ()) = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
            tokio::join!(ask(&conn, &call), async {
                catalog(&mut daemon, "tools", true).await;
                let open = daemon.next_request().await;
                assert!(daemon.refuse(&open, code));
            })
        })
        .await
        .unwrap();
        assert_eq!(result, HeldReleaseDelivery::Undelivered, "{code}");
        assert!(daemon
            .take_written_for_test()
            .iter()
            .all(|frame| frame.header.ty != FrameType::Request));
    }
}

/// A daemon that answers without scoped routes won't gain them while the call is held, so a
/// scoped call's release is given up rather than asked for again.
#[tokio::test]
async fn held_release_on_a_daemon_without_scoped_routes_is_not_retried() {
    let (conn, mut daemon) = rig(true);
    let call = release("tools", true, false);
    let (result, ()) = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        tokio::join!(ask(&conn, &call), async {
            catalog(&mut daemon, "tools", true).await;
            let describe = daemon.next_request().await;
            assert_eq!(parsed(&describe)["op"], "server.describe");
            assert!(daemon.reply(
                &describe,
                serde_json::to_vec(&ClientControlResponse::ServerDescribe {
                    protocol_ver: 1,
                    subc_ops: vec![],
                    capabilities: vec![],
                    connected_clients: 1,
                    counters: None,
                    build_git_sha: None,
                    build_lock_digest: None,
                    capability_requirements: vec![],
                    machine_id: None,
                    config_path: None,
                    pid: None,
                    uptime_ms: None,
                    disk: None,
                })
                .unwrap()
            ));
        })
    })
    .await
    .unwrap();
    assert_eq!(result, HeldReleaseDelivery::Undelivered);
    assert!(daemon.take_written_for_test().is_empty());
}
