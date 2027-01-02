use super::*;
use broca_protocol::{caller::ControlUnit, PauseReason};
use broca_records::floor::REPLACED_HISTORY_FEATURE;
use broca_session_store::backend::SessionBackend;
use broca_session_store::keys::Cipher;
use broca_session_store::record::{Pause, RoutingAdmission, SpendLimitPause, SpendLimitQuestion};
use serde_json::json;

use crate::{
    fanout::Delivery,
    opener::DefaultOpener,
    serve::{ServeHandler, SubscribeFrom},
    store_open::{StoreRuntime, StoreSlot},
    LineageRegistry,
};
use broca_wire::CursorWire;

async fn publish_head(chat: &Chat, change: impl FnOnce(&mut Head)) {
    let backend = chat.backend();
    let (bytes, version) = backend.read_stored_head(&chat.addr).unwrap().unwrap();
    let (mut head, key) = head::open(&bytes, &plain()).unwrap();
    backend
        .require_features(&[REPLACED_HISTORY_FEATURE])
        .unwrap();
    head.features.push(REPLACED_HISTORY_FEATURE.into());
    head.features.sort_unstable();
    head.features.dedup();
    change(&mut head);
    backend
        .write_head(
            &chat.addr,
            &head::seal(&head, &key),
            Some(version),
            version + 1,
        )
        .await
        .unwrap();
}

fn mark(head: &mut Head, byte: u8) {
    head.history_identity = [Id128([byte; 16]), Id128([byte + 1; 16])]
        .into_iter()
        .find(|id| *id != head.incarnation);
}

async fn runtime(rig: &Rig) -> LineageRegistry {
    struct NoRuns;
    impl crate::executor::RunExecutor for NoRuns {}

    let executor = Arc::new(NoRuns);
    let store = StoreRuntime::open_without_key(
        &rig.root,
        None,
        Cipher::None,
        executor.clone(),
        std::time::Duration::from_secs(60),
    )
    .await
    .unwrap();
    LineageRegistry::new(Arc::new(DefaultOpener::new(
        Arc::new(broca_core::FileLeaseStore::new(rig.root.join("leases"))),
        executor,
        Arc::new(StoreSlot::loaded(Arc::new(store))),
    )))
}

async fn cursor_on_kept_record(registry: &LineageRegistry, bind: &BindIdentity) -> CursorWire {
    let (sink, mut deliveries) = tokio::sync::mpsc::channel(64);
    registry
        .subscribe(bind, SubscribeFrom::Start, sink)
        .await
        .unwrap();
    broca_test_support::wait_for(
        "subscription cursor from the run the repair will keep",
        async {
            while let Some(delivery) = deliveries.recv().await {
                match delivery {
                    Delivery::Control(event)
                        if matches!(&event.1,
                        Some(ControlUnit::RunFinished { run_id: Some(id), .. }) if id.0 == "a") =>
                    {
                        return CursorWire::from(event.0);
                    }
                    Delivery::Control(_) | Delivery::Display(_) => {}
                    other => panic!("expected a subscription unit, got {other:?}"),
                }
            }
            panic!("stream closed before the first run's end");
        },
        String::new,
    )
    .await
}

async fn saved_cursor_on_kept_record(chat: &Chat) -> CursorWire {
    // Opening a writer can sync its log and collect old files. Serve the cursor from a copy
    // so the repair starts from the original backup bytes.
    let serving_copy = super::super::original::copy(&chat.rig);
    let registry = runtime(&serving_copy).await;
    let cursor = cursor_on_kept_record(&registry, &chat.bind).await;
    assert!(registry.stop_and_seal().await);
    cursor
}

async fn refuses_earlier_cursor(chat: &Chat, cursor: CursorWire) {
    let registry = runtime(&chat.rig).await;
    let newer = cursor_on_kept_record(&registry, &chat.bind).await;
    assert_eq!(
        (newer.wal_seq, newer.sub_index, newer.digest),
        (cursor.wal_seq, cursor.sub_index, cursor.digest.clone())
    );
    assert_ne!(newer.incarnation, cursor.incarnation);
    let (sink, mut deliveries) = tokio::sync::mpsc::channel(64);
    registry
        .subscribe(&chat.bind, SubscribeFrom::Resume { cursor }, sink)
        .await
        .unwrap();
    broca_test_support::wait_for(
        "repair expires the earlier served cursor before delivering any units",
        async {
            assert!(matches!(
                deliveries.recv().await,
                Some(Delivery::CursorExpired)
            ));
            assert!(deliveries.recv().await.is_none());
        },
        String::new,
    )
    .await;
    assert!(registry.stop_and_seal().await);
}

async fn rollback_from_older_head(marked_selection: bool) {
    let chat = Chat::new().await;
    if marked_selection {
        publish_head(&chat, |head| mark(head, 11)).await;
    }
    let mut writer = chat.load().await;
    write_message(&mut writer, "a", "message in the kept version").await;
    let entries = writer.entries(1, 16).await.unwrap();
    let (selected, to) = chat.current();
    assert_eq!(selected.history_identity.is_some(), marked_selection);
    assert_eq!(
        selected
            .features
            .iter()
            .any(|name| name == REPLACED_HISTORY_FEATURE),
        marked_selection
    );
    let current_log = writer.seal(None, 5).await.unwrap().change;
    write_message(&mut writer, "b", "message after the seal").await;
    writer.close().await.unwrap();
    publish_head(&chat, |head| mark(head, 21)).await;
    let saved = saved_cursor_on_kept_record(&chat).await;
    let (original, from) = chat.current();
    assert!(original.history_identity.is_some());
    assert_eq!(
        saved.incarnation.as_deref(),
        Some(hex(&original.served_incarnation().0).as_str())
    );
    assert_eq!(original.incarnation, selected.incarnation);
    assert_ne!(original.served_incarnation(), selected.served_incarnation());
    remove_sealed_ledger(&chat, current_log);

    let Outcome::Repaired(report) = chat.check_repair().await.unwrap() else {
        panic!("the missing segment requires the older version");
    };
    assert_eq!(
        (report.from, report.to, report.written, report.cut),
        (from, to, Some(from + 1), None)
    );
    let (reopened, version) = chat.current();
    assert_eq!(version, from + 1);
    assert_eq!(reopened.history_identity, None);
    assert_eq!(reopened.features, selected.features);
    assert_eq!(reopened.served_incarnation(), reopened.incarnation);
    assert_ne!(reopened.incarnation, original.incarnation);
    assert_ne!(reopened.served_incarnation(), original.served_incarnation());
    assert_ne!(reopened.served_incarnation(), selected.served_incarnation());
    assert_eq!(chat.view().await.entries(1, 16).await.unwrap(), entries);
    refuses_earlier_cursor(&chat, saved).await;
}

#[tokio::test]
async fn rollback_from_an_older_marked_head_clears_the_served_identity() {
    rollback_from_older_head(true).await;
}

#[tokio::test]
async fn rollback_from_before_v33_does_not_add_the_feature() {
    rollback_from_older_head(false).await;
}

#[tokio::test]
async fn version_only_publish_preserves_the_served_identity() {
    let chat = Chat::new().await;
    publish_head(&chat, |head| mark(head, 11)).await;
    let (original, from) = chat.current();
    assert!(original.history_identity.is_some());
    fs::write(
        chat.kept(from + 2),
        b"newer kept version not needed for repair",
    )
    .unwrap();

    let Outcome::Kept {
        repair: Some(report),
    } = chat.check_repair().await.unwrap()
    else {
        panic!("a healthy history only needs to advance the published head version");
    };
    assert_eq!(
        (report.from, report.to, report.written, report.cut),
        (from, from, Some(from + 3), None)
    );
    assert_eq!(report.before, report.after);
    assert_eq!(chat.current(), (original, from + 3));
}

pub(in crate::store_open::replacement::tests) fn saved_admission_pause(run: &str) -> Record {
    let admission = json!({
        "params": {
            "provider": "openai", "model": "example-model", "affinity_model": "example-model",
            "conversation_key": "example-key", "admission_id": run, "mode": "admit",
            "caller": {"runner": "broca"}, "initial_input_bytes": 10,
            "initial_input_estimated": true, "hold_wait_max_s": 0,
            "candidates": {"view_digest": "example-view",
                "accounts": [{"account_id": "apikey:a", "credential_id": "apikey:a"}]},
        },
        "auth_method": "apikey", "conversation_key_source": "caller",
    });
    Record::Pause(Pause {
        run_id: run.into(),
        reason: PauseReason::SpendLimit,
        ts_ms: None,
        error: None,
        account_limit: None,
        spend_limit: Some(Box::new(SpendLimitPause {
            detail: serde_json::from_value(json!({"limit": {
                "scope": "overall", "period": "day", "limit_nanos": 20,
                "spent_nanos": 20, "resets_at_ms": 30,
            }}))
            .unwrap(),
            request_id: run.into(),
            question: SpendLimitQuestion::RoutingAdmission,
        })),
        unsettled: None,
        routing_admission: Some(Box::new(
            RoutingAdmission::from_json(admission, run, false).unwrap(),
        )),
    })
}

#[tokio::test]
async fn feature_reseal_preserves_the_served_identity() {
    let chat = Chat::new().await;
    let mut writer = chat.load().await;
    writer
        .append(&[start("a", vec![]), saved_admission_pause("a")], true)
        .await
        .unwrap();
    writer.close().await.unwrap();
    assert!(chat
        .current()
        .0
        .features
        .iter()
        .any(|name| name == ROUTING_ADMISSION_FEATURE));
    // The log retains the admission, but the copied head lacks its format marker.
    publish_head(&chat, |head| {
        mark(head, 11);
        head.features
            .retain(|name| name != ROUTING_ADMISSION_FEATURE);
    })
    .await;
    let (mut original, from) = chat.current();
    assert!(original.history_identity.is_some());

    let Outcome::Kept {
        repair: Some(report),
    } = chat.check_repair().await.unwrap()
    else {
        panic!("the retained admission needs a feature reseal, not a cut");
    };
    assert_eq!(
        (report.from, report.to, report.written, report.cut),
        (from, from, Some(from + 1), None)
    );
    assert_eq!(report.before, report.after);
    original.features.push(ROUTING_ADMISSION_FEATURE.into());
    original.features.sort_unstable();
    assert_eq!(chat.current(), (original, from + 1));
}
