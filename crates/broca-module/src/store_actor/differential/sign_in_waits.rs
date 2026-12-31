//! Chats that closed while their turn waits for a sign-in, and what a change of the person's
//! sign-ins does for them.

use super::*;
use broca_records::session_storage::StorageClass;
use broca_session_loop::Writer as _;

/// A chat whose turn waits for a sign-in closes like any idle one. When the person's sign-ins
/// change it is opened, and the turn goes on, though nobody writes a word. A session of any other
/// class stays closed: its caller sends the turn's message again itself.
#[tokio::test]
async fn a_closed_chat_goes_on_when_the_sign_ins_change() {
    for (class, stored) in [
        (Some("head"), StorageClass::Durable),
        (None, StorageClass::Ordinary),
    ] {
        let store = module(vec![auth_failure(), text_step("a1", "hello")]).await;
        store.registry.enable_restart_resumes();
        let sent = store
            .registry
            .route_submission(
                &store.key,
                crate::session_cmd::ActorSend {
                    opening_agent_id: None,
                    list_wait: Default::default(),
                    session_class: class.map(str::to_owned),
                    retention: None,
                    stop_sequences_named: false,
                    conversation_key: None,
                    title: None,
                    run_id: Some(RunId("r1".into())),
                    request: Box::new(store.caller.shape("r1", &SendKey::Minted, request("first"))),
                    kind: RunKind::FreshOrResume,
                    key: SendKey::Minted,
                    skip_materialization: false,
                    delivery: broca_protocol::Delivery::Queue,
                    plan: None,
                    order: None,
                },
            )
            .await
            .unwrap();
        assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
        store.closed().await;
        let run = || async {
            let backend = broca_session_store::backend::LocalBackend::for_state_root(
                stored.store_root(&store.dir),
                &store.dir,
            );
            let triple = broca_session_store::head::SessionTriple {
                project_root: store.key.project_root.display().to_string(),
                harness: store.key.harness.clone(),
                session: store.key.session.clone(),
            };
            let session = Session::load(
                backend,
                broca_session_store::backend::SessionAddr(broca_core::session_addr(&store.key)),
                &triple,
                &broca_session_store::keys::DeploymentKey::new(1, &[7; 32]),
            )
            .await
            .unwrap();
            let run = session.operations().run.as_ref().unwrap();
            (run.paused, run.finished)
        };
        let waits = (Some(broca_protocol::PauseReason::AuthRequired), None);
        assert_eq!(run().await, waits, "{class:?}");

        store.registry.sign_ins_changed().await;
        store.closed().await;
        let after = if class.is_some() {
            (None, Some(broca_protocol::RunFinishReason::Completed))
        } else {
            waits
        };
        assert_eq!(run().await, after, "{class:?}");
    }
}
