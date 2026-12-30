//! How many calls a provider takes at once is what it declares now, not what broca could tell when it
//! first asked.

use super::*;
use crate::connection::InProcessModuleEnd;

fn declaring(concurrency: Concurrency) -> Vec<CatalogEntry> {
    let mut entry = catalog_entry("aft", &["read"]);
    let ProviderRole::ToolProvider {
        concurrency: declared,
        ..
    } = &mut entry.roles[0]
    else {
        unreachable!("the fixture is a tool provider");
    };
    *declared = concurrency;
    vec![entry]
}

fn listed(modules: Vec<CatalogEntry>) -> Vec<u8> {
    let list = subc_control::ClientControlResponse::CatalogList {
        generation: 1,
        modules,
        subc_ops: vec![],
    };
    serde_json::to_vec(&list).unwrap()
}

async fn next_op(daemon: &mut InProcessModuleEnd) -> (subc_protocol::Frame, serde_json::Value) {
    let request = daemon.next_request().await;
    let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
    let op = body.get("op").or_else(|| body.get("name")).cloned();
    (request, op.unwrap_or_default())
}

/// The provider and Model Runner start together: the daemon's list doesn't name the provider yet
/// when a chat's first two calls need it, and it registers while their route waits for it. Both
/// calls then run at once, so that a long command doesn't hold up the other one.
#[tokio::test(start_paused = true)]
async fn a_provider_that_registers_after_the_first_question_takes_its_calls_at_once() {
    let (conn, _, mut daemon) = SubcConnection::in_process_for_test(7, 1);
    let conn = Arc::new(conn);
    let plane = SubcToolPlane::new(conn.clone(), "aft");
    let ctx = batch_ctx("late-window");
    let mut calls = [call("read"), call("read")];
    calls[1].tool_call_id = ToolCallId("another".into());
    let manifest = ToolManifest::from_tools(vec![request_tool("read", Some("aft"))]);
    let run = async {
        plane.batch_started(&ctx, &calls, &manifest).await.unwrap();
        tokio::join!(
            plane.dispatch(&ctx, &calls[0]),
            plane.dispatch(&ctx, &calls[1])
        )
    };
    let serve = async {
        let (request, op) = next_op(&mut daemon).await;
        assert_eq!(op, "catalog.list");
        assert!(daemon.reply(&request, listed(vec![])));
        let (request, op) = next_op(&mut daemon).await;
        assert_eq!(op, "route.open");
        assert!(daemon.refuse(&request, "module_warming"));
        let (request, op) = next_op(&mut daemon).await;
        assert_eq!(op, "route.open");
        conn.allow_test_route(9, 1);
        let opened = subc_control::ClientControlResponse::RouteOpen {
            route_channel: 9,
            route_epoch: 1,
            request_window: None,
            watch_window: None,
        };
        assert!(daemon.reply(&request, serde_json::to_vec(&opened).unwrap()));
        let mut running = Vec::new();
        while running.len() < 2 {
            let (request, op) = next_op(&mut daemon).await;
            if op == "catalog.list" {
                let parallel = declaring(Concurrency::StatelessParallel);
                assert!(daemon.reply(&request, listed(parallel)));
            } else {
                assert_eq!(op, "read");
                running.push(request);
            }
        }
        for request in running {
            assert!(daemon.reply(&request, br#"{"content":[],"isError":false}"#.to_vec()));
        }
    };
    let both = tokio::time::timeout(Duration::from_secs(60), async { tokio::join!(run, serve) });
    let ((first, second), ()) = both
        .await
        .expect("the second call was held back until the first one ended");
    assert_completed_success(first);
    assert_completed_success(second);
}

/// A provider declares another limit with an update. The route takes it over with the next call,
/// for the calls that already wait on it too, and the list is read once for each change.
#[tokio::test]
async fn a_changed_window_reaches_the_calls_that_wait_on_the_old_one() {
    let conn = ScriptedToolPlaneConnection::new(
        vec![
            declaring(Concurrency::Serial),
            declaring(Concurrency::StatelessParallel),
            declaring(Concurrency::ModuleManaged),
        ],
        vec![],
    );
    let generation = |at| {
        *conn.catalog_generation.lock().unwrap() =
            Some(crate::connection::CatalogGeneration::for_test(at));
    };
    let plane = SubcToolPlane::with_connection(conn.clone(), "aft");
    let bind = BindIdentity::new("/project", "test", "changed-window");
    let guard = ToolOpenGuard::default();
    let window = async || {
        let (_, sem) = plane
            .ensure_route(&bind, None, "aft", &guard)
            .await
            .unwrap();
        sem
    };

    generation(1);
    let sem = window().await;
    let running = sem.clone().acquire_owned().await.unwrap();
    let waiting = sem.clone().acquire_owned();
    tokio::pin!(waiting);
    assert!(futures::poll!(&mut waiting).is_pending(), "one at a time");

    generation(2);
    assert!(Arc::ptr_eq(&window().await, &sem));
    let waited = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, waiting)
        .await
        .expect("the waiting call hangs on the old window")
        .unwrap();
    assert_eq!(sem.available_permits(), 1_024 - 2);

    generation(3);
    window().await;
    window().await;
    drop((running, waited));
    assert_eq!(sem.available_permits(), 32);
    assert_eq!(conn.catalog_calls.load(Ordering::SeqCst), 3);
    assert_eq!(conn.route_open_calls.load(Ordering::SeqCst), 1);
}
