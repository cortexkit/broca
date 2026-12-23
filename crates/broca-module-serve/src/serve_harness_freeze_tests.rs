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
    let backend =
        LocalBackend::new(broca_records::session_storage::StorageClass::Ordinary.store_root(&root));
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
    })
    .await
    .unwrap();
    let registry = Arc::new(LineageRegistry::new(Arc::new(
        broca_module::DefaultOpener::new(
            Arc::new(broca_core::FileLeaseStore::new(root.join("leases"))),
            executor,
            slot,
        ),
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
    serve.abort();
    let _ = serve.await;
    assert!(registry.stop_and_seal().await);
    drop(registry);
    std::fs::remove_dir_all(&root).unwrap();
}
