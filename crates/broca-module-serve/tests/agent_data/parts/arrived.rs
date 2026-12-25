//! What a computer does with the parts of a chat that came to it.
use super::source::deletes;
use super::*;
use broca_session_store::record::{Retention, RetentionEvent};
use cortexkit_role_llm_runner::session_retention::{Keep, RetentionPolicy};

/// An older copy of a session, from before its chat went on in another one, doesn't start it
/// again where it was left.
#[tokio::test]
async fn an_older_copy_does_not_start_a_session_that_was_left_here() {
    let chat = switched("part-older-copy").await;
    let named = session_ref(&chat.lived);
    let older = chat.door.sealed_at(CUT, &named.r#ref);
    chat.door.plant(BACK, &named.r#ref, older);
    let kept = || {
        let mark = left::read_left(&chat.away.root, &addr(&chat.lived).0).unwrap();
        (chat.away.stored(&chat.lived), mark)
    };
    let before = kept();
    assert!(before.1.is_some());
    let mut to = Wire::new(&chat.away, entorhinal(), true).await;
    let params = json!({"cutId": BACK, "refs": [named]});
    let refusal = assert_code(to.call("import", params).await, "participant_failed");
    assert_eq!(refusal["detail"]["reason"], "sealed_history_not_carried");
    assert_eq!(kept(), before);
    assert!(!chat.away.staged(BACK, &chat.lived).exists());
}

/// A part never runs and never comes due, whatever its own records say of recovery, routing or
/// how long it is kept.
#[tokio::test]
async fn a_part_that_arrived_waits_for_nothing() {
    let chat = switched("part-waits-for-nothing").await;
    // Its first send asked for it to be kept for a day.
    let policy = RetentionPolicy::new(Keep::days(1), 0, true, false);
    let policy = Record::Retention(Retention {
        event: RetentionEvent::Set,
        at_ms: 1,
        policy: Some(serde_json::to_value(policy).unwrap()),
    });
    for session in [&chat.lived, &chat.between, &chat.now] {
        let mut writer = open(&chat.away, session).await;
        writer
            .append(std::slice::from_ref(&policy), true)
            .await
            .unwrap();
        writer.close().await.unwrap();
    }
    let params = chat.seal().await;
    let home = &chat.home;
    let mut to = Wire::new(home, entorhinal(), true).await;
    to.call("import", params.clone()).await.unwrap();
    to.call("activate", params).await.unwrap();
    let marks = |session: &BindIdentity| -> Vec<&str> {
        let root = StorageClass::Durable.store_root(&home.root);
        let named = |kind: &&str| root.join(kind).join(addr(session).0).exists();
        ["recovery-candidates", "moved-here", "retained"]
            .into_iter()
            .filter(named)
            .collect()
    };
    assert_eq!(
        marks(&chat.now),
        ["recovery-candidates", "moved-here", "retained"]
    );
    deletes(home);
    for session in [&chat.lived, &chat.between] {
        assert_eq!(marks(session), Vec::<&str>::new());
    }
    let before = [&chat.lived, &chat.between].map(|session| home.stored(session));
    // The chat itself comes due by that policy, and is all that does.
    assert_eq!(home.registry.sweep_once(u64::MAX / 2).await.unwrap(), 1);
    assert!(!holds(home, &chat.now));
    let after = [&chat.lived, &chat.between].map(|session| home.stored(session));
    assert_eq!(after, before);
}

/// A session stays in the storage root it was created in, on every computer. So one that is here
/// in another root is another session or damage, and taking the part in would leave two heads.
#[tokio::test]
async fn a_part_in_another_storage_root_is_refused() {
    let chat = switched("part-other-root").await;
    let params = chat.seal().await;
    let only = json!({"cutId": BACK, "refs": [params["refs"][1]]});
    let [durable, ordinary] = [StorageClass::Durable, StorageClass::Ordinary]
        .map(|class| class.store_root(&chat.home.root));
    copy_tree(&durable, &ordinary);
    for file in chat.home.stored(&chat.lived).into_keys() {
        if file.starts_with(&durable) {
            std::fs::remove_file(file).unwrap();
        }
    }
    let runtime = chat.home.registry.store_runtime().unwrap();
    let class = runtime.class_of(&chat.lived).unwrap();
    assert_eq!(class, Some(StorageClass::Ordinary));
    assert_differs(&refused(&chat, &only, "participant_failed").await);
}
