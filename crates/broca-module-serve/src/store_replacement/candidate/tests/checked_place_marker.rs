use cortexkit_restore::folder::RESTORED_NAME;

use super::*;

#[tokio::test]
async fn changed_same_run_handoff_is_refused_before_callbacks() {
    let rig = Rig::new();
    let lock = rig.lock();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    let journal = rig.placed(&evidence, Vec::new());
    let path = evidence.root().join(RESTORED_NAME);
    let mut marker: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    marker["fixture_extra"] = serde_json::json!({"changed": true});
    write(&path, &serde_json::to_vec(&marker).unwrap());
    let restored = Restored::take(evidence.root()).unwrap().unwrap();
    assert_eq!(restored.handoff.restore_run.as_deref(), Some(RUN));
    assert_eq!(restored.handoff.extra["fixture_extra"]["changed"], true);

    let callbacks = Cell::new(0);
    let result = prepare_checked_place(
        &lock,
        &evidence,
        &journal,
        1200,
        |_| {
            callbacks.set(callbacks.get() + 1);
            ready(settled(plain()))
        },
        |_| {
            callbacks.set(callbacks.get() + 1);
            Ok(())
        },
    )
    .await;
    assert_eq!(result.err(), Some(DAMAGED));
    assert_eq!(callbacks.get(), 0);
}

#[tokio::test]
async fn malformed_handoff_is_refused_after_key_callback() {
    let rig = Rig::new();
    let lock = rig.lock();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    let journal = rig.placed(&evidence, Vec::new());
    let key_requested = Cell::new(false);
    let progress_after_keys = Cell::new(0);
    let result = prepare_checked_place(
        &lock,
        &evidence,
        &journal,
        1200,
        |_| {
            key_requested.set(true);
            write(&evidence.root().join(RESTORED_NAME), b"{");
            ready(settled(plain()))
        },
        |_| {
            if key_requested.get() {
                progress_after_keys.set(progress_after_keys.get() + 1);
            }
            Ok(())
        },
    )
    .await;
    assert!(key_requested.get());
    assert_eq!(result.err(), Some(DAMAGED));
    assert_eq!(progress_after_keys.get(), 0);
}

#[tokio::test]
async fn matching_handoff_allows_reformatting_and_ignores_marker_timestamp() {
    let rig = Rig::new();
    let lock = rig.lock();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    let journal = rig.placed(&evidence, Vec::new());
    let path = evidence.root().join(RESTORED_NAME);
    let original = fs::read(&path).unwrap();
    let mut marker: serde_json::Value = serde_json::from_slice(&original).unwrap();
    marker["restored_at_ms"] = serde_json::json!(1100);
    let reformatted = format!("\n  {}\n", serde_json::to_string(&marker).unwrap());
    assert_ne!(original, reformatted.as_bytes());
    write(&path, reformatted.as_bytes());

    let prepared = prepare_checked_place(
        &lock,
        &evidence,
        &journal,
        1200,
        |_| ready(settled(plain())),
        |_| Ok(()),
    )
    .await
    .unwrap();
    write(&path, &serde_json::to_vec_pretty(&marker).unwrap());
    assert_eq!(prepared.recheck(), Ok(()));
    fs::remove_file(path).unwrap();
    assert_eq!(prepared.recheck(), Err(DAMAGED));
}
