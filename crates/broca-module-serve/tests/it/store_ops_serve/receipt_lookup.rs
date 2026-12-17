use super::app_readers::RunGate;
use super::*;
use broca_module::{SendResponse, ServeHandler};
use broca_module_serve::wire::{SendParams, SendParamsExt};
use broca_protocol::render_hash::{base62, fnv1a128};
use broca_session_store::backend::{LocalBackend, SessionAddr, SessionBackend};

fn params(send_id: &str) -> Value {
    json!({"send_id":send_id,"prompt":"synthetic prompt","model":{"provider":"stub","model":"m"}})
}

async fn later_writer_id(rig: &Rig, send_id: &str) -> RunId {
    let address = broca_core::session_addr(&rig.key);
    let class = broca_records::session_storage::session_storage_class(&rig.dir, &address)
        .unwrap()
        .unwrap();
    let backend = LocalBackend::new(class.store_root(&rig.dir));
    let (bytes, _) = backend
        .read_head(&SessionAddr(address))
        .await
        .unwrap()
        .unwrap();
    let deployment = broca_session_store::keys::DeploymentKey::new(1, &[7; 32]);
    let (head, _) = broca_session_store::head::open(&bytes, &deployment).unwrap();
    let root = head.triple.project_root;
    let harness = head.triple.harness;
    let session = head.triple.session;
    let lineage = broca_session_store::codec::hex(&head.session_id.0);
    let seed = format!(
        "keyed-send/v1:{}:{root}{}:{harness}{}:{session}{lineage}{send_id}",
        root.len(),
        harness.len(),
        session.len()
    );
    RunId(format!("run-sid-{}", base62(fnv1a128(&seed))))
}

/// A later writer queued the send before the process was rolled back. The reader must find its
/// durable submission before a run start exists, and must still use that run after it drains.
async fn retry_a_later_writers_queued_send(tag: &str, send_id: &str) {
    let gate = RunGate::new();
    let mut rig = Rig::start_gated(
        tag,
        vec![text_step("a", "blocker"), text_step("b", "queued")],
        ReadyProvider::default(),
        None,
        Some(gate.clone()),
        false,
    )
    .await;
    rig.bind_session(1, Principal::Direct).await;
    let first = rig.result(1, "session.send", params("first")).await;
    assert_eq!(first["state"], "active");
    broca_test_support::wait_for(
        "the first run is waiting on the provider",
        gate.entered.acquire(),
        || "the model was not called".into(),
    )
    .await
    .unwrap()
    .forget();

    let run_id = later_writer_id(&rig, send_id).await;
    let submission = format!("sub-{}", run_id.0);
    let wire: SendParams = serde_json::from_value(params(send_id)).unwrap();
    let mut send = wire
        .into_send_request(rig.key.clone(), run_id.clone())
        .unwrap();
    send.request.principal = Some(broca_protocol::BindPrincipal::Direct);
    send.request.scope = broca_protocol::SendScope::DaemonWithoutScopes;
    let queued = rig.registry.send(send).await.unwrap();
    assert!(
        matches!(queued, SendResponse::Pending { submission_id, .. } if submission_id == submission)
    );

    let pending = rig
        .result(1, "session.send_status", json!({"send_id": send_id}))
        .await;
    assert_eq!(pending["state"], "pending");
    assert_eq!(pending["submission_id"], submission);
    assert_eq!(
        rig.result(1, "session.send", params(send_id)).await,
        pending
    );

    gate.release.add_permits(1);
    rig.settled(&run_id.0).await;
    let status = rig
        .result(1, "session.send_status", json!({"send_id": send_id}))
        .await;
    assert_eq!(status["run_id"], run_id.0);
    assert_eq!(status["reason"], "completed");
    assert_eq!(rig.result(1, "session.send", params(send_id)).await, status);
    assert_eq!(rig.requests.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn a_send_keeps_the_receipt_of_a_later_writers_queued_run() {
    retry_a_later_writers_queued_send("reader-first-queue", "queued").await;
}

#[tokio::test]
async fn an_empty_send_id_keeps_the_receipt_of_a_later_writers_queued_run() {
    retry_a_later_writers_queued_send("reader-first-empty", "").await;
}

#[tokio::test]
async fn an_import_id_is_not_a_send_receipt() {
    let mut rig = Rig::start("import-id-is-not-send", Vec::new()).await;
    rig.import_with_image(&bytes_of(PNG)).await;
    rig.bind_session(1, core()).await;
    assert_eq!(
        rig.refused(1, "session.send_status", json!({"send_id": "imp-1"}))
            .await,
        "unknown_send"
    );
}
