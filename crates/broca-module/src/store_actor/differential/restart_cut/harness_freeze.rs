use super::*;
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::record::HarnessFrozen;

#[tokio::test]
async fn harness_freeze_crash_orphan_seals_but_never_continues_the_restart_pause() {
    let original = Rig::new(Cutting::new(1, partial_reply(), Vec::new())).await;
    original.send_and_hang(request("hello")).await;
    let boot = || Cutting::new(0, Vec::new(), whole_answer());
    let frozen = original.restarted_unready(boot()).await;
    let runtime = frozen.registry.store_runtime().unwrap();
    let class = runtime.class_of(&frozen.key).unwrap().unwrap();
    let mut writer = Session::load(
        LocalBackend::new(class.store_root(&frozen.dir)),
        SessionAddr(broca_core::session_addr(&frozen.key)),
        &crate::store_open::triple(&frozen.key),
        runtime.deployment(),
    )
    .await
    .unwrap();
    assert!(writer.operations.run.as_ref().unwrap().paused.is_none());
    writer
        .append(
            &[Record::HarnessFrozen(HarnessFrozen {
                move_id: "move-one".into(),
                request_key: "freeze-one".into(),
            })],
            true,
        )
        .await
        .unwrap();
    writer.close().await.unwrap();

    frozen.recover().await;
    let story = frozen.story().await;
    assert_eq!(story.last().unwrap(), "pause Restart", "{story:?}");
    assert_eq!(frozen.status().await["state"], "paused");
    assert!(frozen.provider.sent().is_empty());
    frozen.stop().await;

    let reopened = frozen.restarted(boot()).await;
    assert_eq!(reopened.story().await, story);
    assert_eq!(reopened.status().await["state"], "paused");
    assert!(reopened.provider.sent().is_empty());
    reopened.stop().await;
    original.stop().await;
}
