//! Opt-in wire-contract check against a real, daemon-supervised Cerebellum.
#![cfg(all(unix, debug_assertions))]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use broca_protocol::BindIdentity;
use broca_subc::{
    ImageResolveError, PrivateContent, PrivateContentClient, PrivateContentError, SourceKind,
    SubcConnection,
};
use serde_json::{json, Value};
use subc_protocol::{scope::ScopeParent, Principal};

const HEAD: &str = "0123456789abcdef0123456789abcdef";
const CHILD: &str = "fedcba9876543210fedcba9876543210";
const SECOND_HEAD: &str = "0123456789abcdef0123456789abcdee";
const CROSS_CHILD: &str = "fedcba9876543210fedcba9876543211";
const FONSO: &str = "agent_0000000000000042";
const SECOND_FONSO: &str = "agent_0000000000000099";

fn scope(module: &str, reference: &str, epoch: u64) -> ScopeParent {
    ScopeParent::new(
        Principal::Reserved {
            module_id: module.into(),
        },
        reference,
        epoch,
    )
}

// An unmarked answer requires both a live scope and its Fonso's current waiting state.
// Register the scope through the daemon; the stand-in supplies only the waiting state.
fn scope_modules(root: &Path, stub: &Path, modules: &mut Value) {
    let scopes = root.join("scopes.json");
    let records = json!([
        {"ref": HEAD, "scope_epoch": 1, "kind": "head", "attributes": {"agent_id": FONSO}},
        {"ref": CHILD, "scope_epoch": 7, "kind": "ephemeral",
         "attributes": {"agent_id": FONSO, "run_id": "program-run"},
         "parent": scope("prefrontal", HEAD, 1)},
        {"ref": SECOND_HEAD, "scope_epoch": 1, "kind": "head", "attributes": {"agent_id": SECOND_FONSO}},
        {"ref": CROSS_CHILD, "scope_epoch": 7, "kind": "ephemeral",
         "attributes": {"agent_id": SECOND_FONSO, "run_id": "other-program"},
         "parent": scope("prefrontal", HEAD, 1)}
    ]);
    std::fs::write(&scopes, records.to_string()).unwrap();
    modules["prefrontal"] = json!({
        "program": stub, "args": [], "reserved": true, "enabled": true,
        "env": {"FAKE_AFT_MODULE_ID": "prefrontal", "FAKE_AFT_SCOPE_SYNC_PATH": scopes,
                "FAKE_AFT_LAUNCH_NONCE_PATH": root.join("owner.nonce"),
                "FAKE_AFT_EVENTS_PATH": root.join("owner.events")}
    });
    let flow = root.join("flows.json");
    std::fs::write(
        &flow,
        json!([{
            "ref": HEAD, "scope_epoch": 1, "kind": "head",
            "attributes": {"agent_id": FONSO, "flow_id": "flow-x", "flow_install_id": "install-1",
                           "flow_version": 1, "flow_code_hash": "a".repeat(64), "delegates":true}
        }])
        .to_string(),
    )
    .unwrap();
    modules["basal"] = json!({
        "program": stub, "args": [], "reserved": true, "enabled": true,
        "env": {"FAKE_AFT_MODULE_ID": "basal", "FAKE_AFT_SCOPE_SYNC_PATH": flow,
                "FAKE_AFT_LAUNCH_NONCE_PATH": root.join("flow.nonce"),
                "FAKE_AFT_EVENTS_PATH": root.join("flow.events")}
    });
    let surface = std::env::var_os("FAKE_SURFACE_BIN").expect("set FAKE_SURFACE_BIN");
    let fixtures = root.join("waiting.json");
    let replies = [FONSO, SECOND_FONSO].map(|id| {
        json!({
            "match": {"method":"agent.waiting_for", "params":{"agent_id":id}},
            "stdout": json!({"result":{"agent_id":id,"waiting":false}}).to_string()
        })
    });
    std::fs::write(&fixtures, serde_json::to_vec(&replies).unwrap()).unwrap();
    let encoded = |path: &Path| {
        path.to_str()
            .unwrap()
            .bytes()
            .map(|b| format!("{b:02x}"))
            .collect::<String>()
    };
    modules["entorhinal"] = json!({
        "program": broca_test_support::ckdev_binary(surface, broca_test_support::scratch_root()),
        "args": ["--module-id", "entorhinal", format!("--SURFACE_FIXTURES={}", encoded(&fixtures)),
                 format!("--SURFACE_REQUESTS={}", encoded(&root.join("waiting.requests")))],
        "enabled": true, "reserved": true, "env": {"SUBC_CONNECTION": root.join("runtime/subc-connection.json")}
    });
}

async fn await_scope(root: &Path) {
    broca_test_support::wait_until("live head and waiting-state reader", || async {
        let events = std::fs::read_to_string(root.join("owner.events")).unwrap_or_default();
        let reply = events
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .find(|e| e["kind"] == "scope_sync_response")
            .ok_or("no scope sync reply")?;
        let results = reply["body_json"]["results"].as_array().unwrap();
        assert_eq!(results.len(), 4);
        for (result, (reference, epoch)) in
            results
                .iter()
                .zip([(HEAD, 1), (CHILD, 7), (SECOND_HEAD, 1), (CROSS_CHILD, 7)])
        {
            assert_eq!(result["ref"], reference, "{result}");
            assert_eq!(result["scope_epoch"], epoch, "{result}");
            assert_eq!(result["outcome"], "created", "{result}");
        }
        assert_eq!(results[1]["parent_state"], "linked", "{}", results[1]);
        assert_eq!(results[3]["parent_state"], "linked", "{}", results[3]);
        let flows = std::fs::read_to_string(root.join("flow.events")).unwrap_or_default();
        let sync = flows
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .find(|e| e["kind"] == "scope_sync_response")
            .ok_or("no flow sync reply")?;
        let flow = &sync["body_json"]["results"][0];
        assert_eq!(flow["ref"], HEAD, "{flow}");
        assert_eq!(flow["scope_epoch"], 1);
        assert_eq!(flow["outcome"], "created", "{flow}");
        let requests = std::fs::read_to_string(root.join("waiting.requests")).unwrap_or_default();
        requests
            .lines()
            .any(|line| line.starts_with("hello-ack "))
            .then_some(())
            .ok_or_else(|| "waiting-state reader not registered".to_owned())
    })
    .await;
}

// The earlier request format named only a reference. An unmarked answer to that request
// would let an older client mistake an unknown session for a verified one during an upgrade.
async fn assert_incomplete_queries_refused(conn: &SubcConnection, identity: &BindIdentity) {
    for params in [
        json!({"scope_ref": HEAD}),
        json!({"scope":{"ref": HEAD, "scope_epoch":1}}),
    ] {
        let route = conn
            .route_open_management("cerebellum", identity)
            .await
            .unwrap();
        let body = json!({"method":"private_content.query", "params":params});
        let answer = conn
            .route_unary_reply(
                &route,
                serde_json::to_vec(&body).unwrap(),
                broca_test_support::EVENT_HANG_GUARD,
            )
            .await
            .unwrap()
            .unwrap();
        conn.route_close(&route).await.unwrap();
        let reply: Value = serde_json::from_slice(&answer).unwrap();
        assert_eq!(reply["outcome"], "invalid_request", "{reply}");
        assert!(reply.get("private_content").is_none());
        if params.get("scope").is_some() {
            assert_eq!(reply["detail"]["field"], "scope.owner");
            assert_eq!(reply["detail"]["reason_code"], "missing_field");
        }
    }
}

fn cerebellum_binary() -> Option<PathBuf> {
    let path = std::env::var_os("CEREBELLUM_BIN")
        .map(PathBuf::from)
        .filter(|path| path.is_file());
    if path.is_none() {
        assert!(
            std::env::var_os("BROCA_REQUIRE_CEREBELLUM").is_none(),
            "required real-Cerebellum fixture missing: set CEREBELLUM_BIN"
        );
        eprintln!("SKIP real Cerebellum query: set CEREBELLUM_BIN; no real-module claim is made");
    }
    path
}

/// CEREBELLUM_ARGS_JSON and CEREBELLUM_ENV_JSON accept target-only configuration, as in
/// the real-Cingulate lane. The daemon's XDG paths point into its scratch root; target-only
/// environment overrides can replace them.
#[tokio::test]
async fn real_cerebellum_answers_unmarked_scope() {
    let Some(cerebellum) = cerebellum_binary() else {
        return;
    };
    let subc = broca_test_support::subc_bin("ck-subc", "SUBC_CORE_BIN");
    let stub = broca_test_support::subc_bin("fake-aft-stub", "FAKE_AFT_STUB_BIN");
    assert!(
        subc.is_file(),
        "set SUBC_CORE_BIN to the real ck-subc binary"
    );
    assert!(
        stub.is_file(),
        "set FAKE_AFT_STUB_BIN to the module identity fixture"
    );
    let root = broca_test_support::scratch_root()
        .join(format!("real-cerebellum-query-{}", std::process::id()));
    broca_test_support::remove_rig_dir(&root);
    for dir in ["config/cortexkit", "runtime", "data", "home", "project"] {
        std::fs::create_dir_all(root.join(dir)).unwrap();
    }
    let args: Vec<String> = serde_json::from_str(
        &std::env::var("CEREBELLUM_ARGS_JSON").unwrap_or_else(|_| "[]".into()),
    )
    .expect("CEREBELLUM_ARGS_JSON is a JSON argv array");
    let extra_env: BTreeMap<String, String> =
        serde_json::from_str(&std::env::var("CEREBELLUM_ENV_JSON").unwrap_or_else(|_| "{}".into()))
            .expect("CEREBELLUM_ENV_JSON is a JSON string map");
    // The stub registers broca's reserved identity; the client connects with its daemon-issued
    // nonce. Cerebellum still serves the real management route and decodes the real request.
    let stub = broca_test_support::ckdev_binary(&stub, broca_test_support::scratch_root());
    let mut modules = json!({
        "broca": {
            "program": stub,
            "args": [], "reserved": true, "enabled": true,
            "env": {"FAKE_AFT_MODULE_ID": "broca", "FAKE_AFT_LAUNCH_NONCE_PATH": root.join("broca.nonce"), "FAKE_AFT_EVENTS_PATH": root.join("broca.events")}
        },
        "cerebellum": {
            "program": broca_test_support::ckdev_binary(&cerebellum, broca_test_support::scratch_root()),
            "args": args, "env": extra_env, "reserved": true, "enabled": true
        }
    });
    scope_modules(&root, &stub, &mut modules);
    std::fs::write(
        root.join("config/cortexkit/subc.jsonc"),
        json!({"version": 1, "scope_authority_owners": ["prefrontal", "basal"], "modules": modules})
            .to_string(),
    )
    .unwrap();
    let child = broca_test_support::tokio_rig_command(
        broca_test_support::ckdev_binary(subc, broca_test_support::scratch_root()),
        &root,
        "daemon",
    )
    .unwrap()
    .arg("--config-store-root")
    .arg(root.join("config-store"))
    .env("XDG_CONFIG_HOME", root.join("config"))
    .env("XDG_DATA_HOME", root.join("data"))
    .env("XDG_RUNTIME_DIR", root.join("runtime"))
    .env("HOME", root.join("home"))
    .env("SUBC_PORT", "0")
    // Cerebellum takes its settings only from the daemon's view and refuses binds `not_ready`
    // until one arrives. A test-support daemon delivers views only with its config gate on, which
    // keeps its config store (and the key that signs views) in this scratch root instead of the
    // operator's.
    .env("SUBC_TEST_CONFIG_GATE", "1")
    .env_remove("SUBC_MODULE_ID")
    .env_remove("SUBC_LAUNCH_NONCE")
    .env_remove("SUBC_LAUNCH_NONCE_FD")
    .env_remove("BROCA_STATE_ROOT")
    .kill_on_drop(true)
    .spawn()
    .unwrap();
    let mut daemon = broca_test_support::RigChild::new(child, &root, "daemon");
    await_scope(&root).await;
    let nonce = broca_test_support::wait_until("broca identity registered", || async {
        std::fs::read_to_string(root.join("broca.nonce")).map_err(|error| error.to_string())
    })
    .await;
    let conn = Arc::new(
        SubcConnection::connect_with_consumer_identity(
            &root.join("runtime/subc-connection.json"),
            Some(subc_control::ConsumerIdentity {
                module_id: "broca".into(),
                launch_nonce: nonce.trim().into(),
            }),
        )
        .await
        .unwrap(),
    );
    let identity = BindIdentity::new(root.join("project"), "test", "real-cerebellum-query");
    let client = PrivateContentClient::new(conn.clone(), identity.clone());
    let head = scope("prefrontal", HEAD, 1);
    let child = scope("prefrontal", CHILD, 7);
    let answer = broca_test_support::wait_until("real Cerebellum management route", || async {
        match client.query(&head, None).await {
            Ok(answer) => Ok(answer),
            // The daemon can register broca before Cerebellum. Retry only route startup;
            // a refused, malformed or unanswered query is not contract evidence.
            Err(PrivateContentError::Route(error)) => Err(error),
            Err(error) => panic!("real Cerebellum did not answer the query: {error}"),
        }
    })
    .await;
    assert_eq!(answer, PrivateContent::unmarked());
    let lookups = std::fs::read_to_string(root.join("waiting.requests")).unwrap();
    let requested = lookups
        .lines()
        .find_map(|line| line.strip_prefix("agent.waiting_for "))
        .expect("the real handler checked the registered Fonso's waiting state");
    assert_eq!(
        serde_json::from_str::<Value>(requested).unwrap(),
        json!({"agent_id": FONSO})
    );
    assert_eq!(
        client.query(&child, Some(&head)).await.unwrap(),
        PrivateContent::unmarked()
    );
    let second_head = scope("prefrontal", SECOND_HEAD, 1);
    assert_eq!(
        client.query(&second_head, None).await.unwrap(),
        PrivateContent::unmarked()
    );
    // Both Fonsos are available in isolation. Only the cross-Fonso relationship is invalid.
    let cross_child = scope("prefrontal", CROSS_CHILD, 7);
    let flow = scope("basal", HEAD, 1);
    assert_eq!(
        client.query(&flow, None).await.unwrap(),
        PrivateContent::unmarked()
    );
    let other = scope("basal", SECOND_HEAD, 1);
    let stale = scope("prefrontal", HEAD, 0);
    for (current, parent) in [
        (&other, None),
        (&stale, None),
        (&child, None),
        (&child, Some(&stale)),
        (&child, Some(&other)),
        (&child, Some(&flow)),
        (&child, Some(&second_head)),
        (&cross_child, Some(&head)),
    ] {
        let unknown = client.query(current, parent).await.unwrap();
        assert!(
            unknown.marked,
            "expected conservative answer for {current:?} and {parent:?}"
        );
        assert_eq!(
            unknown.sources,
            [
                SourceKind::PersonBrowser,
                SourceKind::DesktopApp,
                SourceKind::SignedInSite
            ]
        );
        assert!(matches!(
            client
                .resolve_image("ih0123456789abcdef0123456789abcdef", current, parent)
                .await,
            Err(ImageResolveError::Unavailable)
        ));
    }
    assert_incomplete_queries_refused(&conn, &identity).await;
    assert_eq!(
        client.query(&head, None).await.unwrap(),
        PrivateContent::unmarked()
    );
    broca_test_support::kill_and_reap_tree(&mut daemon);
}
