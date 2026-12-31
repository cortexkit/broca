//! A message that could not be written, for a reason that passes.

use super::*;

/// While the disk takes no write, a sender hears that it can try again, and its message is
/// nowhere. The same message goes through once the disk takes it.
#[tokio::test]
async fn a_message_the_disk_refused_can_be_sent_again() {
    let store = module(vec![text_step("a1", "one"), text_step("a2", "two")]).await;
    let sent = store.send("r1", "first", None).await;
    assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
    store.closed().await;

    let send = || async {
        let key = SendKey::SendId("s2".into());
        store
            .registry
            .route_submission(
                &store.key,
                crate::session_cmd::ActorSend {
                    opening_agent_id: None,
                    list_wait: Default::default(),
                    session_class: None,
                    retention: None,
                    stop_sequences_named: false,
                    conversation_key: None,
                    title: None,
                    run_id: Some(RunId("r2".into())),
                    request: Box::new(store.caller.shape("r2", &key, request("second"))),
                    kind: RunKind::FreshOrResume,
                    key,
                    skip_materialization: false,
                    delivery: broca_protocol::Delivery::Queue,
                    plan: None,
                    order: Some(Box::new(
                        serde_json::from_value(serde_json::json!({"modes": ["idle_start"]}))
                            .unwrap(),
                    )),
                },
            )
            .await
            .expect("the session opens")
    };
    // Queueing a message first marks its session for recovery. A folder in the mark's place
    // makes that write fail as a full disk would.
    let mark = store
        .dir
        .join(broca_records::SESSION_STORAGE_DIR)
        .join("recovery-candidates")
        .join(broca_core::session_addr(&store.key));
    std::fs::create_dir_all(&mark).unwrap();
    let refused = send().await;
    assert!(
        matches!(&refused, SendOutcome::Transient(message) if message.contains("Try again")),
        "{refused:?}"
    );
    store.closed().await;
    assert_eq!(store.store_texts().await, ["first", "one"]);

    std::fs::remove_dir(&mark).unwrap();
    let sent = send().await;
    assert!(
        matches!(
            sent,
            SendOutcome::Active { .. } | SendOutcome::Pending { .. }
        ),
        "{sent:?}"
    );
    store.closed().await;
    assert_eq!(store.store_texts().await, ["first", "one", "second", "two"]);
}
