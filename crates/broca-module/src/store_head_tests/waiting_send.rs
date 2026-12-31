use super::*;
use crate::serve::ServeHandler;
use crate::store_open::{tests::paused_closed_read_fixture, triple};
use broca_records::session_storage::StorageClass;
use broca_session_loop::queue;
use broca_session_store::backend::SessionAddr;
use broca_session_store::fold::operations::AccountWaitState;
use broca_session_store::record::{AccountWait, AccountWaitReason, QueuedSend, Retraction};
use std::sync::atomic::Ordering;

const CLASS: StorageClass = StorageClass::Ordinary;
const NEXT_MS: u64 = 1_900_000_300_000;

fn queued(id: &str, key: Option<&str>, parts: &mut dyn Parts) -> QueuedSend {
    let request = serde_json::from_value(json!({
        "model": {"provider_module_id": "stub", "model_id": "m"},
        "input": [{"role": "user", "content": [{"type": "text", "text": "synthetic queue"}]}],
    }))
    .unwrap();
    let mut queued = queue::queued_send(
        id,
        key,
        &request,
        &queue::Receipt::default(),
        Default::default(),
        None,
        parts,
    )
    .unwrap();
    queued.wait_for_account = key.map(|_| true);
    queued
}

fn account(id: &str, since_ms: u64, reason: AccountWaitReason, next_ms: Option<u64>) -> Record {
    Record::AccountWait(AccountWait {
        submission_id: id.into(),
        since_ms,
        cause_since_ms: since_ms,
        reason,
        next_ms,
        pool_reset: None,
    })
}

#[tokio::test]
async fn waiting_send_head_keeps_queue_order_across_seal_clock_and_removal() {
    use AccountWaitReason::*;
    let (root, runtime, registry, key) = paused_closed_read_fixture("waiting-send-head").await;
    let addr = SessionAddr(broca_core::session_addr(&key));
    let load = || async {
        Session::load(
            runtime.backend(CLASS),
            addr.clone(),
            &triple(&key),
            runtime.deployment(),
        )
        .await
        .unwrap()
    };
    let mut writer = load().await;
    let mut parts = runtime.parts_for(CLASS, writer.head().cipher()).clone();
    let first = "sub-key-equals-id";
    let second = "sub-another-id";
    let second_key = "another-key";
    let snapshot = json!({"accounts":3,"resets_at_ms":NEXT_MS-5000,"limit_window":"five_hour"});
    let mut limited = account(first, 30, AccountLimit, Some(NEXT_MS));
    let Record::AccountWait(wait) = &mut limited else {
        unreachable!()
    };
    wait.pool_reset = Some(snapshot.clone().into());
    writer
        .append(
            &[
                Record::QueuedSend(queued(first, Some(first), &mut parts)),
                account(first, 20, AccountFree, None),
                limited,
                Record::QueuedSend(queued(second, Some(second_key), &mut parts)),
                account(second, 10, AuthRequired, None),
            ],
            true,
        )
        .await
        .unwrap();
    writer.close().await.unwrap();

    let status = |key_id| registry.send_status(&key, key_id, None);
    let mut before_seal = None;
    for sealed in [false, true] {
        if sealed {
            let mut writer = load().await;
            writer.seal(None, 1_790_000_000_000).await.unwrap();
            writer.close().await.unwrap();
        }
        let at = Session::stored_position(&runtime.backend(CLASS), &addr, runtime.deployment())
            .await
            .unwrap()
            .unwrap();
        let fresh = registry.head(&key).await.unwrap().waiting_send.unwrap();
        let send_status = serde_json::to_value(status(first).await.unwrap()).unwrap();
        assert_eq!(send_status["submission_id"], first);
        assert_eq!(send_status["send_awaits"]["pool_reset"], snapshot);
        assert_eq!(
            serde_json::to_value(&fresh.awaits).unwrap(),
            send_status["send_awaits"]
        );
        assert_eq!(fresh.send_id, first);
        assert_eq!(fresh.since_ms, 20);
        assert_eq!(fresh.awaits.since_ms, 30);
        assert_eq!(fresh.awaits.next_ms, Some(NEXT_MS));
        if let Some(before) = &before_seal {
            assert_eq!(before, &fresh);
        }
        let loads = runtime.views().memory(|_| 0).loads;
        let reads = runtime.log_reads.load(Ordering::Relaxed);
        let hits = runtime.heads().counts().hits;
        let mut due = fresh.clone();
        due.awaits.next_ms = None;
        for (now, expected) in [(NEXT_MS - 1, &fresh), (NEXT_MS, &due), (NEXT_MS + 1, &due)] {
            let kept = kept_head_at(&runtime, &addr.0, at, now).unwrap();
            assert_eq!(kept.reply.waiting_send.as_ref(), Some(expected));
        }
        assert_eq!(runtime.heads().counts().hits, hits + 3);
        assert_eq!(runtime.views().memory(|_| 0).loads, loads);
        assert_eq!(runtime.log_reads.load(Ordering::Relaxed), reads);
        assert!(registry.slot_state(&key).is_none());
        let memory_for = |head: &StoreHead| {
            let heads = KeptHeads::default();
            heads.keep(addr.0.clone(), at, head, "read");
            heads.memory().estimated_by_part.unwrap()["reply"]
        };
        let mut kept = runtime.heads().get(&addr.0, at).unwrap();
        let with_wait = memory_for(&kept);
        let waiting = kept.reply.waiting_send.take().unwrap();
        let allocation = std::mem::size_of_val(waiting.as_ref())
            + broca_session_store::held::serde_heap_bytes(waiting.as_ref());
        assert_eq!(with_wait - memory_for(&kept), allocation as u64);
        before_seal = Some(fresh);
    }

    let mut writer = load().await;
    writer
        .append(
            &[Record::Retraction(Retraction {
                submission_id: first.into(),
                failure: None,
                ended: None,
            })],
            true,
        )
        .await
        .unwrap();
    writer.close().await.unwrap();
    let after = registry.head(&key).await.unwrap().waiting_send.unwrap();
    assert_eq!(after.send_id, second_key);
    assert!(after.awaits.pool_reset.is_none());
    assert_eq!(after.since_ms, 10);
    assert_eq!(
        serde_json::to_value(&after.awaits).unwrap(),
        serde_json::to_value(status(second_key).await.unwrap()).unwrap()["send_awaits"],
    );
    assert!(registry.slot_state(&key).is_none());
    drop(registry);
    drop(runtime);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn waiting_send_head_omits_a_fallback_key_from_an_unkeyed_record() {
    let (root, runtime, registry, key) = paused_closed_read_fixture("waiting-send-fallback").await;
    let mut writer = Session::load(
        runtime.backend(CLASS),
        SessionAddr(broca_core::session_addr(&key)),
        &triple(&key),
        runtime.deployment(),
    )
    .await
    .unwrap();
    let mut parts = runtime.parts_for(CLASS, writer.head().cipher()).clone();
    let id = "sub-unkeyed";
    writer
        .append(&[Record::QueuedSend(queued(id, None, &mut parts))], true)
        .await
        .unwrap();
    assert_eq!(writer.operations.queue[0].send_id.as_deref(), Some(id));

    // Current writers cannot append an account wait for an unkeyed send. Change only the
    // in-memory queue so the head still has the original unkeyed record to check.
    writer.operations.queue[0].wait_for_account = Some(true);
    writer.operations.queue[0].account_wait = Some(Box::new(AccountWaitState {
        since_ms: 20,
        cause_since_ms: 30,
        reason: AccountWaitReason::AccountLimit,
        next_ms: None,
        pool_reset: None,
    }));
    for key in [Some(id.into()), Some(String::new()), None] {
        writer.operations.queue[0].send_id = key;
        let head = build(&writer, &parts, false).await.unwrap();
        assert!(head.reply.waiting_send.is_none());
    }
    writer.close().await.unwrap();
    drop(registry);
    drop(runtime);
    std::fs::remove_dir_all(root).unwrap();
}
