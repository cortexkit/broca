//! Stream-level tests of `auth.watch_scoped` over an in-process connection: the frames the vault
//! would send arrive on the real subscription path, and what the watch writes back (its request
//! and its route's GOODBYE) is read from the connection's writer.

use super::*;
use crate::connection::InProcessModuleEnd;
use subc_protocol::{Frame, FrameType};

const CHANNEL: u16 = 7;
const EPOCH: u32 = 3;

/// The vault's own charge-basis sample replies, copied unchanged from claustrum.
const SAMPLE: &str = include_str!("../../tests/fixtures/claustrum_charge_basis_v1_scoped.json");

const REFUSAL: &str = r#"{"result":{"error":{"class":"permanent","code":"not_found"}}}"#;

fn sample_notice(name: &str) -> Vec<u8> {
    let sample: serde_json::Value = serde_json::from_str(SAMPLE).unwrap();
    serde_json::to_vec(&sample[name]).unwrap()
}

/// A watch opened on the in-process route, and the request frame the vault would answer.
async fn open_watch() -> (Arc<SubcConnection>, ScopedWatch, InProcessModuleEnd, Frame) {
    let (conn, route, mut module) = SubcConnection::in_process_for_test(CHANNEL, EPOCH);
    let conn = Arc::new(conn);
    let (watch, request) = subscribe(&conn, route, &mut module).await;
    (conn, watch, module, request)
}

async fn subscribe(
    conn: &Arc<SubcConnection>,
    route: RouteHandle,
    module: &mut InProcessModuleEnd,
) -> (ScopedWatch, Frame) {
    let body =
        serde_json::to_vec(&serde_json::json!({"method": WATCH_SCOPED_OP, "params": {}})).unwrap();
    let stream = conn.subscribe(&route, body).await.unwrap();
    let request = module.next_request().await;
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&request.body).unwrap(),
        serde_json::json!({"method": "auth.watch_scoped", "params": {}}),
        "an ordinary request with the list_scoped params"
    );
    let dyn_conn: Arc<dyn VaultConnection> = conn.clone();
    (ScopedWatch::new(dyn_conn, route, stream), request)
}

/// Wait, by yielding only, for the route's GOODBYE to be written.
async fn goodbye_written(module: &mut InProcessModuleEnd, channel: u16, epoch: u32) -> bool {
    for _ in 0..200 {
        if module.take_written_for_test().iter().any(|frame| {
            frame.header.ty == FrameType::Goodbye
                && frame.header.channel == channel
                && frame.header.epoch == epoch
        }) {
            return true;
        }
        tokio::task::yield_now().await;
    }
    false
}

#[tokio::test]
async fn producer_notices_decode_and_a_refusal_response_ends_the_watch_and_closes_its_route() {
    let (_conn, mut watch, mut module, request) = open_watch().await;
    for name in ["watch_before_copy", "watch_after_copy"] {
        assert!(module.stream_data(&request, sample_notice(name)));
        match watch.next().await {
            ScopedWatchEvent::Notice(notice) => {
                assert_eq!(notice, WatchNotice::decode(&sample_notice(name)).unwrap())
            }
            other => panic!("{name}: expected a notice, got {other:?}"),
        }
    }
    assert!(module.reply(&request, REFUSAL.as_bytes().to_vec()));
    assert!(matches!(
        watch.next().await,
        ScopedWatchEvent::Refused(VaultError::NotFound)
    ));
    assert!(
        matches!(watch.next().await, ScopedWatchEvent::Lost(_)),
        "an ended watch never reads again"
    );
    drop(watch);
    assert!(
        goodbye_written(&mut module, CHANNEL, EPOCH).await,
        "the watch's dedicated route is closed after the vault refused it"
    );
}

#[tokio::test]
async fn unknown_method_is_the_old_vault_fallback_signal() {
    let (_conn, mut watch, mut module, request) = open_watch().await;
    assert!(module.refuse(&request, "unknown_method"));
    assert!(matches!(watch.next().await, ScopedWatchEvent::Unsupported));
    drop(watch);
    assert!(goodbye_written(&mut module, CHANNEL, EPOCH).await);
}

#[tokio::test]
async fn another_error_a_route_goodbye_or_a_closed_connection_is_a_lost_watch() {
    let (_conn, mut watch, module, request) = open_watch().await;
    assert!(module.refuse(&request, "route_closed"));
    assert!(matches!(watch.next().await, ScopedWatchEvent::Lost(_)));

    let (_conn, mut watch, module, request) = open_watch().await;
    assert!(module.goodbye(&request));
    assert!(matches!(watch.next().await, ScopedWatchEvent::Lost(_)));

    let (_conn, mut watch, mut module, _request) = open_watch().await;
    module.disconnect();
    assert!(matches!(watch.next().await, ScopedWatchEvent::Lost(_)));
}

#[tokio::test]
async fn stream_end_ends_the_watch_and_a_new_watch_reads_a_fresh_first_notice() {
    let (conn, mut watch, mut module, request) = open_watch().await;
    assert!(module.stream_data(&request, sample_notice("watch_after_copy")));
    assert!(matches!(watch.next().await, ScopedWatchEvent::Notice(_)));
    assert!(module.stream_end(&request));
    assert!(matches!(watch.next().await, ScopedWatchEvent::Ended));
    drop(watch);
    assert!(goodbye_written(&mut module, CHANNEL, EPOCH).await);

    // Resubscribe on a new route: the vault opens every watch with a seq-1 snapshot.
    let route = conn.test_route(CHANNEL + 1, 1);
    let (mut watch, request) = subscribe(&conn, route, &mut module).await;
    assert!(module.stream_data(&request, sample_notice("watch_before_copy")));
    match watch.next().await {
        ScopedWatchEvent::Notice(notice) => assert_eq!(notice.seq, 1),
        other => panic!("expected the first notice, got {other:?}"),
    }
}

#[tokio::test]
async fn a_malformed_notice_or_an_unexpected_reply_is_a_lost_watch() {
    for body in [
        br#"{"kind":"changed","epoch":"e","seq":0,"view":"v","keys":"k"}"#.to_vec(),
        br#"{"kind":"changed","epoch":"e","seq":1,"view":"v","keys":"k","extra":1}"#.to_vec(),
        b"not json".to_vec(),
    ] {
        let (_conn, mut watch, mut module, request) = open_watch().await;
        assert!(module.stream_data(&request, body));
        assert!(matches!(watch.next().await, ScopedWatchEvent::Lost(_)));
        drop(watch);
        assert!(goodbye_written(&mut module, CHANNEL, EPOCH).await);
    }
    let sample: serde_json::Value = serde_json::from_str(SAMPLE).unwrap();
    let listing = serde_json::to_vec(&sample["no_copy"]).unwrap();
    let (_conn, mut watch, module, request) = open_watch().await;
    assert!(module.reply(&request, listing));
    assert!(
        matches!(watch.next().await, ScopedWatchEvent::Lost(_)),
        "a listing is not a refusal: the watch is answered with contract drift"
    );
}

#[tokio::test]
async fn dropping_a_held_watch_cancels_it_with_the_route_goodbye() {
    let (_conn, watch, mut module, _request) = open_watch().await;
    assert_eq!(module.pending_count_for_test(), 1);
    drop(watch);
    assert!(goodbye_written(&mut module, CHANNEL, EPOCH).await);
    assert_eq!(module.pending_count_for_test(), 0);
}

#[tokio::test]
async fn a_consumer_that_falls_behind_loses_the_watch() {
    let (_conn, mut watch, module, request) = open_watch().await;
    let notice = sample_notice("watch_before_copy");
    while module.stream_data(&request, notice.clone()) {}
    assert!(matches!(watch.next().await, ScopedWatchEvent::Lost(_)));
}

#[tokio::test]
async fn the_ordinary_subscribe_read_still_refuses_a_response() {
    let (conn, route, mut module) = SubcConnection::in_process_for_test(CHANNEL, EPOCH);
    let mut stream = conn.subscribe(&route, b"{}".to_vec()).await.unwrap();
    let request = module.next_request().await;
    assert!(module.reply(&request, REFUSAL.as_bytes().to_vec()));
    assert!(matches!(stream.next().await, Err(ConnError::Protocol(_))));
}

#[tokio::test]
async fn a_process_without_a_consumer_identity_never_opens_a_watch() {
    let (conn, _route, mut module) = SubcConnection::in_process_for_test(CHANNEL, EPOCH);
    let client = VaultClient {
        conn: Arc::new(conn),
        module_id: "credentials".into(),
        identity: broca_protocol::BindIdentity::new("/state", "broca", "vault"),
        ready_timeout: std::time::Duration::from_secs(1),
        route: std::sync::Mutex::new(RouteState::Empty),
        consumer_module_id: None,
    };
    assert!(matches!(
        client.watch_scoped().await,
        Err(VaultError::NoConsumerIdentity { .. })
    ));
    assert!(
        module.take_written_for_test().is_empty(),
        "nothing was sent"
    );
}
