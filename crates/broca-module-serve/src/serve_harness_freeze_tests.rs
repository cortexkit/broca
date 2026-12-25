use super::*;
use broca_module::store_open::{StoreRuntimeSetup, StoreSlot};
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::{Cipher, DeploymentKey};
use broca_session_store::record::{HarnessFrozen, Record};
use broca_session_store::session::Session;
use serde_json::json;
use std::time::Duration;

struct NoModel;

#[async_trait::async_trait]
impl broca_module::executor::RunExecutor for NoModel {}

#[test]
fn harness_freeze_on_closed_chat_returns_retryable_wire_code_without_detail() {
    // Opening a chat behind the whole serve loop takes more stack in a debug build than a test
    // thread has.
    let chat = std::thread::Builder::new().stack_size(8 * 1024 * 1024);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let ran = chat.spawn(move || runtime.block_on(closed_chat_refuses_a_send()));
    ran.unwrap().join().unwrap();
}

async fn closed_chat_refuses_a_send() {
    let root = broca_test_support::scratch_root()
        .join(format!("harness-freeze-wire-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    let key = to_broca_identity(&SubcBindIdentity::new("runner", "frozen"));
    let triple = SessionTriple {
        project_root: key.project_root.display().to_string(),
        harness: key.harness.clone(),
        session: key.session.clone(),
    };
    let deployment = DeploymentKey::new(1, &[7; 32]).creating(Cipher::None);
    let backend = LocalBackend::for_state_root(
        broca_records::session_storage::StorageClass::Ordinary.store_root(&root),
        &root,
    );
    let addr = SessionAddr(broca_core::session_addr(&key));
    let mut session = Session::create(backend, addr, triple, &deployment, false)
        .await
        .unwrap();
    session
        .append(
            &[Record::HarnessFrozen(HarnessFrozen {
                move_id: "do-not-disclose".into(),
                request_key: "freeze-one".into(),
            })],
            true,
        )
        .await
        .unwrap();
    drop(session);

    let executor = Arc::new(NoModel);
    let slot = Arc::new(StoreSlot::awaiting_key(&root, None).creating(Cipher::None));
    slot.open_without_key(&StoreRuntimeSetup {
        state_root: root.clone(),
        executor: executor.clone(),
        idle_ttl: Duration::from_secs(600),
        import_roots: None,
        omp_agent_folders: Default::default(),
        billing: None,
        run_events: None,
        send_states: None,
        part_folders: Vec::new(),
    })
    .await
    .unwrap();
    let leases = Arc::new(broca_core::FileLeaseStore::new(root.join("leases")));
    let registry = Arc::new(LineageRegistry::new(Arc::new(
        broca_module::DefaultOpener::new(leases.clone(), executor, slot.clone()),
    )));
    let (mut daemon, mut written, serve) = bound_frame_loop(registry.clone(), "frozen").await;
    write_frame(&mut daemon, &Frame::build(FrameType::Request, control_flags(), 7, 1, 3,
        serde_json::to_vec(&RouteRequest { method: OP_SEND.into(), params: json!({
            "prompt":"blocked", "send_id":"send-one", "model":{"provider":"stub", "model":"model"},
        }) }).unwrap(),
    ).unwrap()).await.unwrap();
    let reply = next_written(&mut written).await;
    assert_eq!((reply.header.ty, reply.header.corr), (FrameType::Error, 3));
    let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(
        body,
        json!({"code":"session_moving", "message":"the session is frozen for a harness move"})
    );
    assert_eq!(refused_send_class(&ServeError::HarnessFrozen), "transient");
    assert!(registry
        .read(SessionReadRequest::new(key.clone(), None, None))
        .await
        .is_ok());
    assert!(registry
        .tag_map(&key, &Default::default())
        .await
        .unwrap()
        .is_some());

    // Once the session is left, the same send is refused for good, and so is a read of its
    // messages. What became of a run is still answered.
    let (stored, _) =
        LocalBackend::new(broca_records::session_storage::StorageClass::Ordinary.store_root(&root))
            .read_stored_head(&SessionAddr(broca_core::session_addr(&key)))
            .unwrap()
            .unwrap();
    let incarnation = broca_session_store::head::stored_incarnation(&stored).unwrap();
    broca_records::move_fence::left::write_left(
        &root,
        &broca_core::session_addr(&key),
        &broca_records::move_fence::left::Left::new(
            broca_records::move_fence::left::LeftSession {
                project_root: key.project_root.display().to_string(),
                harness: key.harness.clone(),
                session: key.session.clone(),
            },
            "do-not-disclose",
            "leave-one",
            1,
            broca_session_store::codec::hex(&incarnation.0),
            true,
        ),
    )
    .unwrap();
    for (corr, method, params, code) in [
        (
            4,
            OP_SEND,
            json!({"prompt":"blocked", "send_id":"send-two", "model":{"provider":"stub", "model":"model"}}),
            "session_left",
        ),
        (5, OP_READ, json!({}), "session_left"),
        (
            6,
            OP_RUN_RESULT,
            json!({"run_id": "no-such-run"}),
            "unknown_run",
        ),
        // This module doesn't offer to move chats. It still answers what ends the move that the
        // chat was left by, for its owner, and this request names another one.
        (
            7,
            cortexkit_role_llm_runner::ops::SEALED_HISTORY_LEAVE,
            json!({"move_id":"m", "request_key":"k"}),
            "session_not_frozen",
        ),
        (
            8,
            cortexkit_role_llm_runner::ops::HARNESS_MOVE_ABORT,
            json!({"move_id":"m", "request_key":"k"}),
            "session_left",
        ),
        (
            9,
            cortexkit_role_llm_runner::ops::SEALED_HISTORY_RELEASE_PART,
            json!({}),
            "unknown_method",
        ),
        (
            10,
            cortexkit_role_llm_runner::ops::HARNESS_MOVE_FREEZE,
            json!({"move_id":"m", "request_key":"k"}),
            "unknown_method",
        ),
    ] {
        write_frame(
            &mut daemon,
            &Frame::build(
                FrameType::Request,
                control_flags(),
                7,
                1,
                corr,
                serde_json::to_vec(&RouteRequest {
                    method: method.into(),
                    params,
                })
                .unwrap(),
            )
            .unwrap(),
        )
        .await
        .unwrap();
        let reply = next_written(&mut written).await;
        let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(
            (reply.header.ty, reply.header.corr),
            (FrameType::Error, corr),
            "{method}: {body}"
        );
        assert_eq!(body["code"], code, "{method}: {body}");
        assert!(!body.to_string().contains("do-not-disclose"), "{body}");
    }
    assert_eq!(refused_send_class(&ServeError::SessionLeft), "permanent");
    // Its bytes belong to a chat that goes on elsewhere. They are whole, so an operator's restore
    // leaves them as they are.
    let restore = crate::store_restore::StoreRestore::new((*registry).clone(), &root, slot, leases);
    let report = broca_module::registry::store_restore::StoreRestorer::restore_from_backup(
        &restore, &key, false,
    )
    .await
    .unwrap();
    assert_eq!(report["sessions"][0]["outcome"], "kept", "{report}");
    serve.abort();
    let _ = serve.await;
    assert!(registry.stop_and_seal().await);
    drop(registry);
    std::fs::remove_dir_all(&root).unwrap();
}
