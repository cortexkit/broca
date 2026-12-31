//! What is kept of the requests to stop everything goes with the chat, while its lease is held.

use super::*;
use crate::serve::ServeHandler;
use broca_store::SqliteStore;

const HOUR_MS: u64 = 60 * 60 * 1000;

/// A finished chat with one request, dated an hour ahead as after the clock was set back, and the
/// connection of somebody else who is writing to the database of the requests.
async fn chat_with_a_request(rig: &Rig) -> (BindIdentity, Arc<SqliteStore>, rusqlite::Connection) {
    let path = rig.root.join("requests.db");
    let requests = Arc::new(SqliteStore::open(&path).unwrap());
    rig.registry.stop_alls().set_replies(requests.clone());
    let key = rig.key("stopped");
    let now = crate::store_awaits::now_ms();
    let records = [
        store_start("r1", None, now),
        store_end("r1", now),
        store_billed("r1"),
    ];
    rig.seed_in(StorageClass::Ordinary, &key, &records, false)
        .await;
    requests
        .begin_stop_all(&addr(&key).0, "stop", "turn", now + HOUR_MS)
        .unwrap();
    let other = broca_store::open_sqlite_writer(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE)
        .unwrap();
    (key, requests, other)
}

/// Starts the deletion and waits until the chat itself is gone.
async fn deleting(rig: &Rig, key: &BindIdentity) -> tokio::task::JoinHandle<Result<bool, String>> {
    let (registry, session) = (rig.registry.clone(), key.clone());
    let deletion = tokio::spawn(async move {
        let deleted = registry.delete_session(&session, false).await;
        deleted
            .map(|answer| answer.unwrap().deleted)
            .map_err(|error| error.to_string())
    });
    broca_test_support::wait_until("the chat is gone", || async {
        match rig.runtime.class_of(key) {
            Ok(None) => Ok(()),
            other => Err(format!("{other:?}")),
        }
    })
    .await;
    deletion
}

/// Nobody can create a chat of that name before the requests of the deleted one are gone, whatever
/// time they are dated.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_deletion_holds_the_lease_until_the_requests_are_gone() {
    let rig = Rig::new("stop-requests", Duration::from_secs(600)).await;
    let (key, requests, other) = chat_with_a_request(&rig).await;
    other.execute_batch("BEGIN IMMEDIATE").unwrap();
    let deletion = deleting(&rig, &key).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(rig.service.store_deletion_in_flight(&key));
    assert!(rig.service.lease(&key).is_err());
    other.execute_batch("COMMIT").unwrap();
    assert_eq!(deletion.await.unwrap(), Ok(true));
    assert_eq!(
        requests.stop_all_request(&addr(&key).0, "stop").unwrap(),
        None
    );
    assert!(rig.service.lease(&key).is_ok());
}

/// The connection that asked for the deletion can break off while the requests are being deleted.
/// Nothing is deleted any more once the lease is free.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_deletion_that_is_broken_off_deletes_nothing_later() {
    let rig = Rig::new("stop-requests-cut", Duration::from_secs(600)).await;
    let (key, requests, other) = chat_with_a_request(&rig).await;
    other.execute_batch("BEGIN IMMEDIATE").unwrap();
    let deletion = deleting(&rig, &key).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    deletion.abort();
    other.execute_batch("COMMIT").unwrap();
    assert!(deletion.await.unwrap_err().is_cancelled());
    let lease = rig.service.lease(&key).expect("the lease is free");
    let address = addr(&key).0;
    requests
        .begin_stop_all(&address, "later", "turn", 1)
        .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        requests
            .stop_all_request(&address, "later")
            .unwrap()
            .map(|request| request.reply),
        Some(None)
    );
    assert_eq!(requests.stop_all_request(&address, "stop").unwrap(), None);
    drop(lease);
}
