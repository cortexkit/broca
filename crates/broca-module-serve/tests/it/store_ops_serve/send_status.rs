//! What `session.send` and `session.send_status` answer a head's sender while its sends queue
//! behind a running run, through the real serve path.

use super::app_readers::{principal, response, send_wire, RunGate};
use super::*;

/// `session.send_status` for `send_id` once it reads `state`.
async fn status_once(rig: &mut Rig, send_id: &str, state: &str) -> Value {
    for _ in 0..2000 {
        let status = rig
            .result(1, "session.send_status", json!({"send_id": send_id}))
            .await;
        if status["state"] == state {
            return status;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("send {send_id} never read {state}");
}

/// A head's second send queues behind its running first. `session.send` answers `active` for
/// the first and `pending` for the second, and `session.send_status` follows each send from
/// `pending` through `active` to `finished`, under its own run id.
#[tokio::test]
async fn a_heads_queued_send_reads_pending_then_active_then_finished() {
    let gate = RunGate::new();
    let mut rig = Rig::start_gated(
        "head-send-status",
        vec![
            text_step("a", "first answer"),
            text_step("b", "second answer"),
        ],
        ReadyProvider::default(),
        None,
        Some(gate.clone()),
        false,
    )
    .await;
    rig.bind_session(1, principal("prefrontal-core")).await;
    let first = response(&send_wire(&mut rig, 1, "inbox-a", None, Some(json!("queue"))).await);
    assert_eq!(first["state"], "active", "{first}");
    let run_a = first["run_id"].as_str().unwrap().to_owned();
    broca_test_support::wait_for(
        "the first run's model request is held",
        gate.entered.acquire(),
        || "the model was never asked".into(),
    )
    .await
    .unwrap()
    .forget();
    // The second run's model request is held too, so its `active` state can be read.
    gate.hold_next();
    let active_a = status_once(&mut rig, "inbox-a", "active").await;
    assert_eq!(active_a["run_id"], run_a.as_str(), "{active_a}");

    let second = response(&send_wire(&mut rig, 1, "inbox-b", None, Some(json!("queue"))).await);
    assert_eq!(second["state"], "pending", "{second}");
    let submission = second["submission_id"].as_str().unwrap().to_owned();
    assert!(!submission.is_empty());
    let pending_b = status_once(&mut rig, "inbox-b", "pending").await;
    assert_eq!(
        pending_b["submission_id"],
        submission.as_str(),
        "{pending_b}"
    );

    gate.release.add_permits(1);
    let finished_a = status_once(&mut rig, "inbox-a", "finished").await;
    assert_eq!(finished_a["reason"], "completed", "{finished_a}");
    assert_eq!(finished_a["run_id"], run_a.as_str(), "{finished_a}");

    broca_test_support::wait_for(
        "the second run's model request is held",
        gate.entered.acquire(),
        || "the queued send never started its run".into(),
    )
    .await
    .unwrap()
    .forget();
    let active_b = status_once(&mut rig, "inbox-b", "active").await;
    let run_b = active_b["run_id"].as_str().unwrap().to_owned();
    assert_ne!(run_b, run_a);
    gate.release.add_permits(1);
    let finished_b = status_once(&mut rig, "inbox-b", "finished").await;
    assert_eq!(finished_b["reason"], "completed", "{finished_b}");
    assert_eq!(finished_b["run_id"], run_b.as_str(), "{finished_b}");
}

fn keyed_params(send_id: &str) -> Value {
    json!({"send_id":send_id,"prompt":"synthetic prompt","model":{"provider":"stub","model":"m"}})
}

fn legacy_id(key: &BindIdentity, send_id: &str) -> String {
    use broca_protocol::render_hash::{base62, fnv1a128};
    let seed = format!(
        "{}\u{1f}{}\u{1f}{}\u{1f}{send_id}",
        key.project_root.display(),
        key.harness,
        key.session
    );
    format!("run-sid-{}", base62(fnv1a128(&seed)))
}

/// Supplies a precomputed run ID so the test can write a receipt in a specific encoding.
/// The store actor writes the receipt; the retry goes through the wire route without the run ID.
async fn send_under_id(rig: &Rig, send_id: &str, id: &str) -> broca_module::SendResponse {
    use broca_module::ServeHandler;
    use broca_module_serve::wire::{SendParams, SendParamsExt};
    let params: SendParams = serde_json::from_value(keyed_params(send_id)).unwrap();
    let mut send = params
        .into_send_request(rig.key.clone(), RunId(id.to_owned()))
        .unwrap();
    send.request.principal = Some(broca_protocol::BindPrincipal::Direct);
    send.request.scope = broca_protocol::SendScope::DaemonWithoutScopes;
    rig.registry.send(send).await.unwrap()
}

async fn send_under_old_id(rig: &Rig, send_id: &str) -> (String, broca_module::SendResponse) {
    let id = legacy_id(&rig.key, send_id);
    let response = send_under_id(rig, send_id, &id).await;
    (id, response)
}

#[tokio::test]
async fn a_legacy_queued_send_keeps_its_run_id_on_retry_before_run_start() {
    let gate = RunGate::new();
    let mut rig = Rig::start_gated(
        "legacy-keyed-queue",
        vec![text_step("a", "blocker"), text_step("b", "queued")],
        ReadyProvider::default(),
        None,
        Some(gate.clone()),
        false,
    )
    .await;
    rig.bind_session(1, Principal::Direct).await;
    let first = rig.result(1, "session.send", keyed_params("first")).await;
    assert_eq!(first["state"], "active");
    broca_test_support::wait_for(
        "the first run is waiting on the provider",
        gate.entered.acquire(),
        || "the model was not called".into(),
    )
    .await
    .unwrap()
    .forget();

    let (run_id, response) = send_under_old_id(&rig, "queued").await;
    let submission = format!("sub-{run_id}");
    assert!(
        matches!(response, broca_module::SendResponse::Pending { submission_id, .. } if submission_id == submission)
    );
    let pending = status_once(&mut rig, "queued", "pending").await;
    assert_eq!(pending["submission_id"], submission);
    let retry = rig.result(1, "session.send", keyed_params("queued")).await;
    assert_eq!(retry, pending);

    gate.release.add_permits(1);
    let finished = status_once(&mut rig, "queued", "finished").await;
    assert_eq!(finished["run_id"], run_id);
    assert_eq!(finished["reason"], "completed");
    assert_eq!(
        rig.result(1, "session.send", keyed_params("queued")).await,
        finished
    );
    assert_eq!(rig.requests.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn a_legacy_empty_send_id_retries_the_recorded_run() {
    let mut rig = Rig::start("legacy-empty-key", vec![text_step("a", "answer")]).await;
    rig.bind_session(1, Principal::Direct).await;
    let (run_id, response) = send_under_old_id(&rig, "").await;
    assert!(
        matches!(response, broca_module::SendResponse::Active { run_id: id, .. } if id == run_id)
    );
    rig.settled(&run_id).await;
    let status = status_once(&mut rig, "", "finished").await;
    assert_eq!(status["run_id"], run_id);
    assert_eq!(status["reason"], "completed");
    let retry = rig.result(1, "session.send", keyed_params("")).await;
    assert_eq!(retry["state"], "finished", "{retry}");
    assert_eq!(retry["reason"], "completed", "{retry}");
    assert_eq!(retry["run_id"], run_id, "{retry}");
    assert!(retry["baseline"].is_object(), "{retry}");
    assert_eq!(rig.requests.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn an_empty_send_id_reads_and_retries_a_generation_receipt() {
    use broca_protocol::render_hash::{base62, fnv1a128};
    let mut rig = Rig::start_with_billing(
        "generation-empty-key",
        vec![text_step("a", "original"), text_step("b", "recreated")],
        ReadyProvider::default(),
        None,
        None,
        false,
        true,
    )
    .await;
    rig.install_retention();
    rig.bind_session(1, Principal::Direct).await;
    let first = rig.result(1, "session.send", keyed_params("first")).await;
    rig.settled(first["run_id"].as_str().unwrap()).await;
    rig.delete_settled_session(1).await;

    let root = rig.key.project_root.to_str().unwrap();
    let (harness, session) = (&rig.key.harness, &rig.key.session);
    let seed = format!(
        "keyed-send/v2:1:{}:{root}{}:{harness}{}:{session}0:",
        root.len(),
        harness.len(),
        session.len(),
    );
    let run_id = format!("run-sid-{}", base62(fnv1a128(&seed)));
    let reply = send_under_id(&rig, "", &run_id).await;
    assert!(matches!(reply, broca_module::SendResponse::Active { run_id: id, .. } if id == run_id));
    rig.settled(&run_id).await;
    broca_test_support::wait_until("the recreated session closes", || async {
        match rig.registry.slot_state(&rig.key) {
            None => Ok(()),
            Some(slot) => Err(format!("slot: {slot}")),
        }
    })
    .await;

    let status = rig
        .result(1, "session.send_status", json!({"send_id": ""}))
        .await;
    assert_eq!(status["run_id"], run_id);
    assert_eq!(status["reason"], "completed");
    assert!(rig.registry.slot_state(&rig.key).is_none());

    let retry = rig.result(1, "session.send", keyed_params("")).await;
    assert_eq!(retry["run_id"], run_id);
    assert_eq!(retry["reason"], "completed");
    assert_eq!(rig.requests.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn a_never_deleted_address_uses_the_exact_legacy_run_id() {
    let mut rig = Rig::start("never-deleted-key", vec![text_step("a", "answer")]).await;
    rig.bind_session(1, Principal::Direct).await;
    let send_id = "first-key";
    let expected = legacy_id(&rig.key, send_id);
    let reply = rig.result(1, "session.send", keyed_params(send_id)).await;
    assert_eq!(reply["run_id"], expected);
    rig.settled(&expected).await;
}

#[tokio::test]
async fn a_refused_first_send_after_deletion_retries_the_same_admission() {
    use broca_records::session_storage::{session_storage_class, StorageClass};
    use broca_session_store::{
        backend::{LocalBackend, SessionAddr},
        head::SessionTriple,
        keys::DeploymentKey,
        session::Session,
    };

    let mut rig = Rig::start_with_billing(
        "refused-recreated-send",
        vec![text_step("a", "original"), text_step("b", "recreated")],
        ReadyProvider::default(),
        None,
        None,
        false,
        true,
    )
    .await;
    rig.install_retention();
    rig.bind_session(1, Principal::Direct).await;
    let send_id = "reused-key";
    let first = rig.result(1, "session.send", keyed_params(send_id)).await;
    let first_id = first["run_id"].as_str().unwrap();
    rig.settled(first_id).await;
    rig.delete_settled_session(1).await;

    *rig.admission_ids.lock().unwrap() = Some(Vec::new());
    let refusal = rig.refused(1, "session.send", keyed_params(send_id)).await;
    assert_eq!(refusal, "account_selection_final");
    assert_eq!(
        rig.requests.lock().unwrap().len(),
        1,
        "refused before the model"
    );
    let addr = broca_core::session_addr(&rig.key);
    broca_test_support::wait_until("the refused send's provisional head is gone", || async {
        let slot = rig.registry.slot_state(&rig.key);
        let stored = session_storage_class(&rig.dir, &addr).unwrap();
        if slot.is_none() && stored.is_none() {
            Ok(())
        } else {
            Err(format!("slot: {slot:?}; storage: {stored:?}"))
        }
    })
    .await;

    let retried = rig.result(1, "session.send", keyed_params(send_id)).await;
    let run_id = retried["run_id"].as_str().unwrap();
    assert_ne!(run_id, first_id, "real deletion changed the ID");
    rig.settled(run_id).await;
    let admitted = rig.admission_ids.lock().unwrap().clone().unwrap();
    assert_eq!(
        admitted,
        [run_id, run_id],
        "refusal did not change admission"
    );
    assert_eq!(rig.requests.lock().unwrap().len(), 2);

    let view = Session::view(
        LocalBackend::new(StorageClass::Ordinary.store_root(&rig.dir)),
        SessionAddr(addr),
        &SessionTriple {
            project_root: rig.key.project_root.display().to_string(),
            harness: rig.key.harness.clone(),
            session: rig.key.session.clone(),
        },
        &DeploymentKey::new(1, &[7; 32]),
    )
    .await
    .unwrap();
    let started = view.find_run_start(run_id).await.unwrap().unwrap();
    let decision = started.auth_selection.unwrap();
    assert_eq!(decision["account_decision"]["admission_id"], admitted[0]);
}

#[tokio::test]
async fn a_retry_of_the_creating_send_gets_the_same_run_id_before_start_is_durable() {
    let mut rig = Rig::start("first-key-retry", vec![text_step("a", "answer")]).await;
    rig.bind_session(1, Principal::Direct).await;
    let gate = rig.admission_gate.clone();
    gate.hold_next();
    let send = json!({"method":"session.send","params":keyed_params("creating")});
    let first = rig.send_frame(1, send.clone()).await;
    broca_test_support::wait_for(
        "the first admission reached the executor without writing a run start",
        gate.entered.acquire(),
        || "the first send never reached the executor".into(),
    )
    .await
    .unwrap()
    .forget();
    let retry = rig.send_frame(1, send).await;
    // The Pong proves the server read the retry before either request could write a RunStart.
    let ping = Frame::build(
        FrameType::Ping,
        Flags::new(false, Priority::Interactive, false),
        0,
        0,
        retry + 1,
        Vec::new(),
    )
    .unwrap();
    write_frame(&mut rig.writer, &ping).await.unwrap();
    broca_test_support::wait_for(
        "the server processes the frame after the retry",
        async {
            loop {
                let frame = read_frame(&mut rig.reader).await.unwrap().unwrap();
                assert_ne!(
                    frame.header.corr, first,
                    "the first send answered before RunStart"
                );
                assert_ne!(
                    frame.header.corr, retry,
                    "the retry answered before RunStart"
                );
                if frame.header.ty == FrameType::Pong && frame.header.corr == retry + 1 {
                    break;
                }
            }
        },
        || "the server did not read the ping while admission waited".into(),
    )
    .await;
    gate.release.add_permits(1);
    let a = rig.read_response(&[first, retry]).await;
    let other = if a.header.corr == first { retry } else { first };
    let b = rig.read_response(&[other]).await;
    let first = response(&a);
    let second = response(&b);
    let run_id = first["run_id"]
        .as_str()
        .expect("the first reply names the run");
    assert_eq!(second["run_id"], run_id, "{second}");
    assert!(first["baseline"].is_object(), "{first}");
    assert!(second["baseline"].is_object(), "{second}");
    let settled = status_once(&mut rig, "creating", "finished").await;
    assert_eq!(settled["run_id"], run_id);
    assert_eq!(rig.requests.lock().unwrap().len(), 1);
}
