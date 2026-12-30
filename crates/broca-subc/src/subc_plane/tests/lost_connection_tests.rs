//! The daemon ends without announcing it, and a model step with tool calls ends before the next
//! connection is made. What a batch asks the daemon before it sends anything waits for that
//! connection.

use super::*;
use crate::connection::InProcessModuleEnd;
use crate::scope_follow_test_support::{live, scope, server_describe, ScriptedDescriber};

/// Answers the daemon's next request, which must be `op`.
async fn answer(
    conn: &SubcConnection,
    daemon: &mut InProcessModuleEnd,
    op: &str,
) -> subc_protocol::Frame {
    let request = daemon.next_request().await;
    let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
    assert_eq!(body["op"], op);
    let reply = match op {
        "server.describe" => server_describe(),
        "catalog.list" => serde_json::to_vec(&subc_control::ClientControlResponse::CatalogList {
            generation: 1,
            modules: vec![catalog_entry("aft", &["read"])],
            subc_ops: vec![],
        })
        .unwrap(),
        _ => {
            conn.allow_test_route(9, 1);
            serde_json::to_vec(&subc_control::ClientControlResponse::RouteOpen {
                route_channel: 9,
                route_epoch: 1,
                request_window: None,
                watch_window: None,
            })
            .unwrap()
        }
    };
    assert!(daemon.reply(&request, reply));
    request
}

fn manifest() -> ToolManifest {
    ToolManifest::from_tools(vec![request_tool("read", Some("aft"))])
}

#[tokio::test(start_paused = true)]
async fn a_batch_waits_for_the_next_connection_before_its_first_question() {
    let (conn, _, _lost) = SubcConnection::in_process_for_test(7, 1);
    let (next, _, mut daemon) = SubcConnection::in_process_for_test(8, 1);
    let conn = Arc::new(conn);
    let plane = SubcToolPlane::new(conn.clone(), "aft");
    conn.deactivate_for_test();
    let (ctx, calls, manifest) = (batch_ctx("lost"), [call("read")], manifest());
    let (batch, ()) = tokio::join!(plane.batch_started(&ctx, &calls, &manifest), async {
        sleep(Duration::from_secs(20)).await;
        conn.replace_generation_for_test(&next);
        answer(&conn, &mut daemon, "catalog.list").await;
        answer(&conn, &mut daemon, "route.open").await;
    });
    batch.unwrap();
}

/// A chat with a scope also asks whether the daemon admits scoped routes. That question is lost
/// with its connection and asked again on the next one.
#[tokio::test(start_paused = true)]
async fn a_scoped_open_asks_the_next_connection_what_the_daemon_admits() {
    let (conn, _, mut lost) = SubcConnection::in_process_for_test(7, 1);
    let (next, _, mut daemon) = SubcConnection::in_process_for_test(8, 1);
    let conn = Arc::new(conn);
    let plane = SubcToolPlane::new(conn.clone(), "aft");
    plane.set_scope_describer(ScriptedDescriber::new(vec![live(1, "none")]));
    let (mut ctx, calls, manifest) = (batch_ctx("lost-scoped"), [call("read")], manifest());
    ctx.scope = Some(scope(1));
    let (batch, ()) = tokio::join!(plane.batch_started(&ctx, &calls, &manifest), async {
        answer(&conn, &mut lost, "catalog.list").await;
        lost.next_request().await;
        conn.deactivate_for_test();
        sleep(Duration::from_secs(5)).await;
        conn.replace_generation_for_test(&next);
        answer(&conn, &mut daemon, "server.describe").await;
        answer(&conn, &mut daemon, "route.open").await;
    });
    batch.unwrap();
}

/// The connection ends when the reads are answered and the route is being opened. The open goes out
/// again on the next connection, and the call then reaches the tool once.
#[tokio::test(start_paused = true)]
async fn an_open_that_is_lost_with_its_connection_goes_out_on_the_next_one() {
    for scoped in [false, true] {
        let (conn, _, mut lost) = SubcConnection::in_process_for_test(7, 1);
        let (next, _, mut daemon) = SubcConnection::in_process_for_test(8, 1);
        let conn = Arc::new(conn);
        let plane = SubcToolPlane::new(conn.clone(), "aft");
        let (mut ctx, calls, manifest) = (batch_ctx("lost-open"), [call("read")], manifest());
        if scoped {
            plane.set_scope_describer(ScriptedDescriber::new(vec![live(1, "none")]));
            ctx.scope = Some(scope(1));
        }
        let run = async {
            plane.batch_started(&ctx, &calls, &manifest).await.unwrap();
            plane.dispatch(&ctx, &calls[0]).await
        };
        let serve = async {
            answer(&conn, &mut lost, "catalog.list").await;
            if scoped {
                answer(&conn, &mut lost, "server.describe").await;
            }
            let open = lost.next_request().await;
            let open: serde_json::Value = serde_json::from_slice(&open.body).unwrap();
            assert_eq!(open["op"], "route.open");
            conn.deactivate_for_test();
            sleep(Duration::from_secs(5)).await;
            conn.replace_generation_for_test(&next);
            if scoped {
                answer(&conn, &mut daemon, "server.describe").await;
            }
            answer(&conn, &mut daemon, "route.open").await;
            let sent = daemon.next_request().await;
            assert_eq!(sent.header.channel, 9);
            assert!(daemon.reply(&sent, br#"{"content":[],"isError":false}"#.to_vec()));
        };
        let (result, ()) =
            tokio::time::timeout(Duration::from_secs(60), async { tokio::join!(run, serve) })
                .await
                .expect("the call doesn't reach the tool");
        assert_completed_success(result);
        assert!(daemon
            .take_written_for_test()
            .iter()
            .all(|frame| frame.header.ty != subc_protocol::FrameType::Request));
    }
}

/// The reads and the open that follows them wait 90 seconds together, not each of them.
#[tokio::test(start_paused = true)]
async fn a_lost_open_waits_only_for_the_rest_of_what_the_reads_share() {
    let (conn, _, _lost) = SubcConnection::in_process_for_test(7, 1);
    let (next, _, mut daemon) = SubcConnection::in_process_for_test(8, 1);
    let conn = Arc::new(conn);
    let plane = SubcToolPlane::new(conn.clone(), "aft");
    conn.deactivate_for_test();
    let (ctx, calls, manifest) = (batch_ctx("lost-twice"), [call("read")], manifest());
    let started = Instant::now();
    let ((batch, waited), ()) = tokio::join!(
        async {
            let batch = plane.batch_started(&ctx, &calls, &manifest).await;
            (batch, started.elapsed())
        },
        async {
            sleep(Duration::from_secs(60)).await;
            conn.replace_generation_for_test(&next);
            answer(&conn, &mut daemon, "catalog.list").await;
            daemon.next_request().await;
            conn.deactivate_for_test();
        }
    );
    assert!(
        matches!(&batch, Err(ToolPlaneError::Unavailable(_))),
        "{batch:?}"
    );
    assert_eq!(waited, Duration::from_secs(90));
}

/// Without a next connection the batch ends after the same 90 seconds that a restarting provider
/// gets, and at once when the run is stopped.
#[tokio::test(start_paused = true)]
async fn the_wait_for_a_connection_ends_with_the_patience_or_the_run() {
    for stopped_after in [None, Some(Duration::from_secs(5))] {
        let (conn, _, _lost) = SubcConnection::in_process_for_test(7, 1);
        conn.deactivate_for_test();
        let plane = SubcToolPlane::new(conn, "aft");
        let stop = CancellationToken::new();
        let guard = ToolOpenGuard::new(None, Some(&stop));
        let started = Instant::now();
        let (ctx, calls, manifest) = (batch_ctx("lost-for-good"), [call("read")], manifest());
        let (batch, ()) = tokio::join!(
            async {
                let batch = plane.batch_started_guarded(&ctx, &calls, &manifest, &guard);
                (batch.await, started.elapsed())
            },
            async {
                if let Some(after) = stopped_after {
                    sleep(after).await;
                    stop.cancel();
                }
            }
        );
        let (batch, waited) = batch;
        assert!(
            matches!(&batch, Err(ToolPlaneError::Unavailable(_))),
            "{batch:?}"
        );
        assert_eq!(waited, stopped_after.unwrap_or(Duration::from_secs(90)));
    }
}
