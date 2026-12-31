//! Named sends through the public `ServeHandler::send` on a `LineageRegistry` with the real store
//! actor over synthetic on-disk storage: what a keyed send writes while it waits behind an active
//! run and once it is delivered, how identical and changed-key retries are answered before and
//! after closing and reopening the storage, and how `stop_sequences_named` distinguishes an empty
//! stop list from an omitted one for a steer joining a running run.

use std::{
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};

use broca_core::FileLeaseStore;
use broca_protocol::{
    request::SubmissionRequest, BindIdentity, Delivery, NormalizedEvent, RunFinishReason, RunId,
};
use broca_session_loop::queue::receipt_field;
use broca_session_store::{
    backend::{LocalBackend, SessionAddr},
    head::SessionTriple,
    record::Record,
    session::{Session, SessionView},
};
use serde_json::{json, Value};
use tokio::sync::Notify;

use super::{deployment, executor, text_step, untooled, Hold, LoopExecutor};
use crate::{
    executor::{RunExecutor, RunKind},
    registry::LineageRegistry,
    serve::{
        admission_refusal::{admission_refusal, AdmissionRefusal},
        SendRequest, SendResponse, ServeError, ServeHandler as _, StatusResponse,
    },
    store_open::{StoreRuntime, StoreSlot},
};

const IDLE: Duration = Duration::from_secs(600);

const KEY_SEND_ID: &str = "key-7";
const KEY_TITLE: &str = "Title seven";
const KEY_CONVERSATION: &str = "conv-key-alpha";
const KEY_OTHER_CONVERSATION: &str = "conv-key-OTHER";
const KEY_TEXT: &str = "queued body words";

/// The request identity digest for `untooled(KEY_TEXT)` sent with `Delivery::Queue` and
/// `conversation_key: Some(KEY_CONVERSATION)`, pinned verbatim. It is a JSON-encoded per-field
/// digest string, so a field swap or an omission changes it.
const KEY_REQUEST_DIGEST: &str = r#"{"version":1,"model":"5c4857cc1835fb102ef91665304900a2ea8635c809227a7928042182c4b001e7","input":"c883f54384ecc2823b761adf7d6ae115213b9fb9fbdd086ade4c13bb22c882fd","tools":"74234e98afe7498fb5daf1f36ac2d78acc339464f950703b8c019892f982b90b","policy_allowed":"4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945","tool_choice":"d7522ccd58caaccd080ff42fc701046086ea73d690df7b1b597b620e0aa33284","generation":"44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a","cache":"74234e98afe7498fb5daf1f36ac2d78acc339464f950703b8c019892f982b90b","budget":"74234e98afe7498fb5daf1f36ac2d78acc339464f950703b8c019892f982b90b","stop_when":"af7cbe31c025fa06bef6e57aa2e36940d7290e9d0b55a2d4cdd9483ed9cb1e98","conversation_key":"7e3d36219556f870896bef30ff25b354a1c29d86405e9299d34554bc4da48cac"}"#;

/// The request identity digest for the omitted stop-sequences steer (`untooled(STEER_TEXT)` with
/// an empty `stop_sequences` vector, `Delivery::Steer`, no conversation key), pinned verbatim.
const STEER_REQUEST_DIGEST: &str = r#"{"version":1,"model":"5c4857cc1835fb102ef91665304900a2ea8635c809227a7928042182c4b001e7","input":"263e8e0c77f5256612f91299fec3d84e33d152d0b985f92b18b6a4a39f33756a","tools":"74234e98afe7498fb5daf1f36ac2d78acc339464f950703b8c019892f982b90b","policy_allowed":"4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945","tool_choice":"d7522ccd58caaccd080ff42fc701046086ea73d690df7b1b597b620e0aa33284","generation":"44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a","cache":"74234e98afe7498fb5daf1f36ac2d78acc339464f950703b8c019892f982b90b","budget":"74234e98afe7498fb5daf1f36ac2d78acc339464f950703b8c019892f982b90b","stop_when":"af7cbe31c025fa06bef6e57aa2e36940d7290e9d0b55a2d4cdd9483ed9cb1e98","delivery":"steer"}"#;

const STEER_TEXT: &str = "steer words";

/// A session in a state root of its own, served by a `LineageRegistry` over a `StoreRuntime` with
/// the gated loop executor. Its first model call holds at `gate` until the test notifies `gate`,
/// which keeps a run active while later sends arrive.
struct Rig {
    root: PathBuf,
    key: BindIdentity,
    executor: Arc<LoopExecutor>,
    gate: Arc<Notify>,
    hold: Arc<Hold>,
    registry: LineageRegistry,
}

async fn open_registry(root: &Path, executor: &Arc<LoopExecutor>) -> LineageRegistry {
    let rt_executor: Arc<dyn RunExecutor> = executor.clone();
    let runtime = StoreRuntime::open(root, deployment(), rt_executor.clone(), IDLE)
        .await
        .unwrap();
    let slot = Arc::new(StoreSlot::loaded(Arc::new(runtime)));
    let leases = Arc::new(FileLeaseStore::new(root.join("leases")));
    let opener = crate::opener::DefaultOpener::new(leases, rt_executor, slot).with_idle_ttl(IDLE);
    LineageRegistry::new(Arc::new(opener))
}

impl Rig {
    async fn new(name: &str, steps: Vec<Vec<NormalizedEvent>>) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let root = broca_test_support::scratch_root().join(format!(
            "named-send-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        ));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let gate = Arc::new(Notify::new());
        let hold = Arc::new(Hold::default());
        let mut loop_exec = executor(steps, Some(Arc::clone(&gate)));
        loop_exec.provider.hold = Some(Arc::clone(&hold));
        let executor = Arc::new(loop_exec);
        let registry = open_registry(&root, &executor).await;
        let key = BindIdentity::new(root.join("project"), "store-actor", "named-send");
        Self {
            root,
            key,
            executor,
            gate,
            hold,
            registry,
        }
    }

    fn backend(&self) -> LocalBackend {
        LocalBackend::for_state_root(
            self.root.join(broca_records::SESSION_STORAGE_DIR),
            &self.root,
        )
    }

    fn addr(&self) -> SessionAddr {
        SessionAddr(broca_core::session_addr(&self.key))
    }

    fn triple(&self) -> SessionTriple {
        SessionTriple {
            project_root: self.key.project_root.display().to_string(),
            harness: self.key.harness.clone(),
            session: self.key.session.clone(),
        }
    }

    /// A read-only view of the stored session while its actor may still hold it open.
    async fn view(&self) -> SessionView<LocalBackend> {
        Session::view(self.backend(), self.addr(), &self.triple(), &deployment())
            .await
            .unwrap()
    }

    async fn records(&self) -> Vec<(u64, Record)> {
        self.view().await.open_log_records().await.unwrap()
    }

    async fn hold_reached(&self) {
        tokio::time::timeout(Duration::from_secs(30), self.hold.reached.notified())
            .await
            .expect("a model call reaches the provider gate");
    }

    async fn release_and_wait_idle(&self) {
        // Both scripted runs (or both steps of the steered run) make one gated model call each;
        // Notify keeps the second permit until that call starts waiting.
        self.gate.notify_one();
        self.gate.notify_one();
        wait_idle(&self.registry, &self.key).await;
    }

    /// Closes every actor and drops the registry so nothing holds the storage before a load or a
    /// reopen on the same state root.
    async fn stop(self) {
        assert!(self.registry.stop_and_seal().await);
        drop(self);
    }
}

async fn wait_idle(registry: &LineageRegistry, key: &BindIdentity) {
    broca_test_support::wait_until("session idle", || async {
        match registry.status(key).await {
            Ok(StatusResponse::Idle) => Ok(()),
            other => Err(format!("{other:?}")),
        }
    })
    .await;
}

/// Loads the stored session for writing from the same state root once no actor holds it.
async fn load_stored(root: &Path, key: &BindIdentity) -> Session<LocalBackend> {
    let backend = LocalBackend::for_state_root(root.join(broca_records::SESSION_STORAGE_DIR), root);
    let triple = SessionTriple {
        project_root: key.project_root.display().to_string(),
        harness: key.harness.clone(),
        session: key.session.clone(),
    };
    Session::load(
        backend,
        SessionAddr(broca_core::session_addr(key)),
        &triple,
        &deployment(),
    )
    .await
    .unwrap()
}

/// Records other than `WriterOpened` markers, which opening a writer with `Session::load` appends
/// by design. Keeping `(seq, record)` pairs checks that no other record moved or changed.
fn without_writer_opened(records: &[(u64, Record)]) -> Vec<(u64, Record)> {
    records
        .iter()
        .filter(|(_, r)| !matches!(r, Record::WriterOpened(_)))
        .cloned()
        .collect()
}

fn base_request(session: &BindIdentity, request_body: SubmissionRequest) -> SendRequest {
    SendRequest {
        opening_agent_id: None,
        list_wait: Default::default(),
        session_class: None,
        retention: None,
        conversation_key: None,
        session: session.clone(),
        run_id: None,
        send_id: None,
        title: None,
        request: Box::new(request_body),
        skip_materialization: false,
        kind: RunKind::FreshOrResume,
        delivery: Delivery::Queue,
        stop_sequences_named: false,
        plan: None,
        order: None,
    }
}

fn keyed_request(session: &BindIdentity) -> SendRequest {
    SendRequest {
        send_id: Some(KEY_SEND_ID.to_owned()),
        title: Some(KEY_TITLE.to_owned()),
        conversation_key: Some(KEY_CONVERSATION.to_owned()),
        ..base_request(session, untooled(KEY_TEXT))
    }
}

fn user_input_json(text: &str) -> Value {
    json!([{"role": "user", "content": [{"type": "text", "text": text}]}])
}

fn expect_pending(
    res: &Result<SendResponse, ServeError>,
) -> (String, Option<cortexkit_role_llm_runner::awaits::RunAwaits>) {
    match res {
        Ok(SendResponse::Pending {
            submission_id,
            send_awaits,
        }) => (submission_id.clone(), send_awaits.clone()),
        other => panic!("expected a pending send, got {other:?}"),
    }
}

fn expect_reuse_error(res: &Result<SendResponse, ServeError>) {
    match res {
        Err(err @ ServeError::SendIdReuse { differing }) => {
            assert_eq!(differing, "conversation_key");
            let message =
                "send_id was already used with different conversation_key; retries must be byte-identical";
            assert_eq!(err.to_string(), message);
            match admission_refusal(err) {
                Some(AdmissionRefusal::Other(body)) => {
                    assert_eq!(body.code, "send_id_reuse");
                    assert_eq!(body.message, message);
                    assert_eq!(body.detail, Some(json!({"field": "conversation_key"})));
                }
                other => panic!(
                    "unexpected refusal shape for send_id_reuse: {}",
                    serde_json::to_string(&other).unwrap()
                ),
            }
        }
        other => panic!("expected send_id_reuse naming conversation_key, got {other:?}"),
    }
}

/// Checks the durable footprint of the one queued key: exactly one `QueuedSend` and exactly one
/// delivery of it. A `Delivery::Queue` send that waits behind a running turn is delivered once
/// the session drains by starting its own run, so its single delivery is one `RunStart` (its turn
/// receipt) and it has no in-run `Delivery` or `Steer` record and no ending record. `total_starts`
/// pins the session's whole run count so a retry can never start a second run.
fn assert_one_queued_one_delivery(
    records: &[(u64, Record)],
    submission_id: &str,
    delivered_run_id: Option<&str>,
    total_starts: usize,
) {
    let queued_sub = records
        .iter()
        .filter(|(_, r)| matches!(r, Record::QueuedSend(q) if q.submission_id == submission_id))
        .count();
    let queued_key = records
        .iter()
        .filter(|(_, r)| matches!(r, Record::QueuedSend(q) if q.send_id.as_deref() == Some(KEY_SEND_ID)))
        .count();
    assert_eq!(queued_sub, 1, "one QueuedSend per submission id");
    assert_eq!(queued_key, 1, "one QueuedSend per send_id");

    let starts_for_key: Vec<_> = records
        .iter()
        .filter_map(|(_, r)| match r {
            Record::RunStart(s)
                if s.submission_id.as_deref() == Some(submission_id)
                    || s.send_id.as_deref() == Some(KEY_SEND_ID) =>
            {
                Some(s)
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        starts_for_key.len(),
        if delivered_run_id.is_some() { 1 } else { 0 }
    );
    let all_starts = records
        .iter()
        .filter(|(_, r)| matches!(r, Record::RunStart(_)))
        .count();
    assert_eq!(all_starts, total_starts, "no extra run started for the key");

    for (_, record) in records {
        match record {
            Record::Delivery(d) => assert_ne!(d.submission_id, submission_id, "no in-run delivery"),
            Record::Retraction(r) => assert_ne!(r.submission_id, submission_id, "not retracted"),
            Record::SendEnded(e) => {
                assert_ne!(e.submission_id, submission_id, "not ended undelivered")
            }
            Record::Steer(s) => {
                let receipt = s.receipt.as_ref().map(|r| r.parse()).unwrap_or(Value::Null);
                assert_ne!(
                    receipt.get("send_id").and_then(Value::as_str),
                    Some(KEY_SEND_ID)
                );
            }
            _ => {}
        }
    }
    if let Some(run_id) = delivered_run_id {
        let start = starts_for_key[0];
        assert_eq!(start.run_id, run_id);
        assert_eq!(start.submission_id.as_deref(), Some(submission_id));
        assert_eq!(submission_id, format!("sub-{run_id}"));
    }
}

fn assert_finished_for(
    res: &Result<SendResponse, ServeError>,
    run_id: &str,
    records: &[(u64, Record)],
) {
    match res {
        Ok(SendResponse::Finished {
            run_id: got_run,
            reason,
            delivered,
        }) => {
            assert_eq!(got_run, run_id, "retry names the recorded run");
            assert_eq!(*reason, RunFinishReason::Completed);
            let receipt = delivered.as_ref().expect("delivered receipt present");
            assert_eq!(
                serde_json::to_value(receipt).unwrap(),
                json!({"as": "turn", "ref": run_id}),
                "receipt names the turn it delivered"
            );
        }
        other => panic!("expected recorded Finished answer, got {other:?}"),
    }
    let ended = records
        .iter()
        .find_map(|(_, r)| match r {
            Record::RunEnd(end) if end.run_id == run_id => Some(end),
            _ => None,
        })
        .expect("recorded run has a RunEnd");
    assert_eq!(ended.reason, RunFinishReason::Completed);
}

#[tokio::test]
async fn keyed_named_send_pending_delivery_retries_and_reopen() {
    let rig = Rig::new(
        "keyed-lifecycle",
        vec![
            text_step("a1", "first answer"),
            text_step("a2", "second answer"),
        ],
    )
    .await;

    // Another run is active: its start is durable and its first model call holds at the gate.
    let active = rig
        .registry
        .send(SendRequest {
            run_id: Some(RunId("first-active-run".into())),
            send_id: Some("first-active-send".into()),
            title: Some("Active title".into()),
            ..base_request(&rig.key, untooled("first prompt words"))
        })
        .await;
    match &active {
        Ok(SendResponse::Active { run_id, delivered }) => {
            assert_eq!(run_id, "first-active-run");
            assert_eq!(
                serde_json::to_value(delivered.as_ref().unwrap()).unwrap(),
                json!({"as": "turn", "ref": "first-active-run"})
            );
        }
        other => panic!("first send must start a run, got {other:?}"),
    }
    rig.hold_reached().await;
    assert_eq!(
        rig.registry.status(&rig.key).await.unwrap(),
        StatusResponse::Active {
            run_id: "first-active-run".into(),
            step: 0,
        }
    );

    // Keyed send: send_id Some, run_id None, title and conversation key distinct.
    let keyed = keyed_request(&rig.key);
    let pending_res = rig.registry.send(keyed.clone()).await;
    let (submission_id, send_awaits) = expect_pending(&pending_res);
    assert!(!submission_id.is_empty());
    assert_eq!(
        send_awaits, None,
        "a plain queued send behind a run names no restart wait"
    );
    assert_eq!(
        serde_json::to_value(pending_res.as_ref().unwrap()).unwrap(),
        json!({"state": "pending", "submission_id": submission_id})
    );

    // Queued record checks, with exact title and exact conversation key checked independently.
    let pending_records = rig.records().await;
    let queued = pending_records
        .iter()
        .find_map(|(_, r)| match r {
            Record::QueuedSend(q) if q.submission_id == submission_id => Some(q),
            _ => None,
        })
        .expect("queued send record written");
    assert_eq!(queued.submission_id, submission_id);
    assert_eq!(queued.send_id.as_deref(), Some(KEY_SEND_ID));
    assert_eq!(
        queued.delivery, None,
        "Delivery::Queue writes no mode on the record"
    );
    assert_eq!(receipt_field(queued, "title"), Some(json!(KEY_TITLE)));
    assert_eq!(
        receipt_field(queued, "conversation_key"),
        Some(json!(KEY_CONVERSATION))
    );
    assert_eq!(
        receipt_field(queued, "request_identity_digest"),
        Some(json!(KEY_REQUEST_DIGEST))
    );
    assert_eq!(queued.input.len(), 1);
    assert_eq!(
        serde_json::to_value(&queued.input).unwrap(),
        user_input_json(KEY_TEXT)
    );
    {
        let view = rig.view().await;
        assert_eq!(view.operations.queue.len(), 1);
        assert_eq!(view.operations.queue[0].submission_id, submission_id);
    }
    assert_one_queued_one_delivery(&pending_records, &submission_id, None, 1);

    // Identical retry while pending: returns the original submission id and writes nothing new.
    let before_retry = rig.records().await;
    let retry_pending_res = rig.registry.send(keyed_request(&rig.key)).await;
    let (retry_sub, retry_awaits) = expect_pending(&retry_pending_res);
    assert_eq!(retry_sub, submission_id);
    assert_eq!(retry_awaits, send_awaits);
    assert_eq!(
        rig.records().await,
        before_retry,
        "pending retry writes nothing"
    );

    // Retry with a different conversation key while pending: refused, writes nothing.
    let other_key_pending = rig
        .registry
        .send(SendRequest {
            conversation_key: Some(KEY_OTHER_CONVERSATION.to_owned()),
            ..keyed_request(&rig.key)
        })
        .await;
    expect_reuse_error(&other_key_pending);
    assert_eq!(
        rig.records().await,
        before_retry,
        "changed conversation key while pending writes nothing"
    );
    assert_one_queued_one_delivery(&before_retry, &submission_id, None, 1);

    // Release: the active run finishes and the queued send drains into its own run.
    rig.release_and_wait_idle().await;
    let delivered_records = rig.records().await;
    let delivered_start = delivered_records
        .iter()
        .find_map(|(_, r)| match r {
            Record::RunStart(s) if s.submission_id.as_deref() == Some(submission_id.as_str()) => {
                Some(s)
            }
            _ => None,
        })
        .expect("queued send started its run");
    let delivered_run_id = delivered_start.run_id.clone();
    assert_ne!(delivered_run_id, "first-active-run");
    assert_eq!(
        delivered_start.submission_id.as_deref(),
        Some(submission_id.as_str())
    );
    assert_eq!(delivered_start.send_id.as_deref(), Some(KEY_SEND_ID));
    assert_eq!(delivered_start.title.as_deref(), Some(KEY_TITLE));
    assert_eq!(
        delivered_start.request_identity_digest.as_deref(),
        Some(KEY_REQUEST_DIGEST)
    );
    assert_eq!(
        serde_json::to_value(&delivered_start.model).unwrap(),
        json!({"provider_module_id": "stub", "model_id": "m"})
    );
    assert_eq!(delivered_start.model.model_id, "m");
    assert_eq!(delivered_start.model.provider_module_id, "stub");
    assert_eq!(
        rig.executor.provider.inner.calls().len(),
        2,
        "one model call for the first run and one for the delivered run"
    );
    assert_one_queued_one_delivery(
        &delivered_records,
        &submission_id,
        Some(&delivered_run_id),
        2,
    );
    {
        let view = rig.view().await;
        assert!(view.operations.queue.is_empty(), "queue drained");
    }

    // After delivery (actor still open): identical retry returns the recorded run and receipt,
    // and a changed conversation key is refused without writing.
    let live_retry = rig.registry.send(keyed_request(&rig.key)).await;
    assert_finished_for(&live_retry, &delivered_run_id, &delivered_records);
    let before_other_live = rig.records().await;
    let other_live = rig
        .registry
        .send(SendRequest {
            conversation_key: Some(KEY_OTHER_CONVERSATION.to_owned()),
            ..keyed_request(&rig.key)
        })
        .await;
    expect_reuse_error(&other_live);
    assert_eq!(rig.records().await, before_other_live);

    // Close all actors and load the stored session directly from the same root.
    let root = rig.root.clone();
    let key = rig.key.clone();
    rig.stop().await;

    let stored = load_stored(&root, &key).await;
    let stored_records = stored.open_log_records().await.unwrap();
    assert_eq!(
        without_writer_opened(&stored_records),
        without_writer_opened(&delivered_records),
        "close and reload keep every non-writer record at its seq"
    );
    assert_one_queued_one_delivery(&stored_records, &submission_id, Some(&delivered_run_id), 2);
    stored.close().await.unwrap();

    // Reopen on the same storage: a fresh runtime and registry over the same state root.
    let exec2 = Arc::new(executor(vec![text_step("unused", "must not run")], None));
    let registry2 = open_registry(&root, &exec2).await;

    let reopened_retry = registry2.send(keyed_request(&key)).await;
    assert_finished_for(&reopened_retry, &delivered_run_id, &stored_records);

    let view2 = Session::view(
        LocalBackend::for_state_root(root.join(broca_records::SESSION_STORAGE_DIR), &root),
        SessionAddr(broca_core::session_addr(&key)),
        &SessionTriple {
            project_root: key.project_root.display().to_string(),
            harness: key.harness.clone(),
            session: key.session.clone(),
        },
        &deployment(),
    )
    .await
    .unwrap();
    let before_other_reopen = view2.open_log_records().await.unwrap();
    let other_reopen = registry2
        .send(SendRequest {
            conversation_key: Some(KEY_OTHER_CONVERSATION.to_owned()),
            ..keyed_request(&key)
        })
        .await;
    expect_reuse_error(&other_reopen);
    // A fresh view opened after the refusal reads what is stored now, not view2's earlier snapshot.
    let view2_after = Session::view(
        LocalBackend::for_state_root(root.join(broca_records::SESSION_STORAGE_DIR), &root),
        SessionAddr(broca_core::session_addr(&key)),
        &SessionTriple {
            project_root: key.project_root.display().to_string(),
            harness: key.harness.clone(),
            session: key.session.clone(),
        },
        &deployment(),
    )
    .await
    .unwrap();
    assert_eq!(
        view2_after.open_log_records().await.unwrap(),
        before_other_reopen,
        "changed conversation key after reopen writes nothing"
    );

    // One more identical retry after reopen is answered from the same record.
    let reopened_retry_again = registry2.send(keyed_request(&key)).await;
    assert_finished_for(&reopened_retry_again, &delivered_run_id, &stored_records);
    assert_eq!(
        exec2.provider.inner.calls().len(),
        0,
        "retries of a finished keyed send run no model call"
    );
    assert!(registry2.stop_and_seal().await);
    drop(registry2);
    drop(view2);
    drop(view2_after);

    let final_session = load_stored(&root, &key).await;
    let final_records = final_session.open_log_records().await.unwrap();
    assert_eq!(
        without_writer_opened(&final_records),
        without_writer_opened(&stored_records),
        "all retries left non-writer records unchanged"
    );
    assert_one_queued_one_delivery(&final_records, &submission_id, Some(&delivered_run_id), 2);
    final_session.close().await.unwrap();
}

fn expect_stop_sequences_conflict(res: &Result<SendResponse, ServeError>) {
    match res {
        Err(err @ ServeError::InvalidParams { field, message }) => {
            assert_eq!(field, "generation.stop_sequences");
            assert_eq!(
                message,
                "joining steer cannot change the active run's frozen generation.stop_sequences"
            );
            match admission_refusal(err) {
                Some(AdmissionRefusal::Other(body)) => {
                    assert_eq!(body.code, "invalid_params");
                    assert_eq!(body.message, message.as_str());
                    assert_eq!(
                        body.detail,
                        Some(json!({"field": "generation.stop_sequences"}))
                    );
                }
                other => panic!(
                    "unexpected refusal body for steer settings conflict: {}",
                    serde_json::to_string(&other).unwrap()
                ),
            }
        }
        other => panic!("expected generation.stop_sequences conflict, got {other:?}"),
    }
}

#[tokio::test]
async fn steer_stop_sequences_empty_named_vs_omitted() {
    let rig = Rig::new(
        "stop-sequences",
        vec![text_step("s1", "answer one"), text_step("s2", "answer two")],
    )
    .await;

    // Active run started with non-empty stop sequences and the explicit flag set.
    let mut first_body = untooled("run with stops");
    first_body.generation.stop_sequences = vec!["<halt-stop>".to_owned()];
    let first = rig
        .registry
        .send(SendRequest {
            run_id: Some(RunId("stop-active-run".into())),
            send_id: Some("stop-active-send".into()),
            stop_sequences_named: true,
            ..base_request(&rig.key, first_body)
        })
        .await;
    let active_run_id = match &first {
        Ok(SendResponse::Active { run_id, .. }) => run_id.clone(),
        other => panic!("first send must start a run, got {other:?}"),
    };
    assert_eq!(active_run_id, "stop-active-run");
    rig.hold_reached().await;
    assert!(matches!(
        rig.registry.status(&rig.key).await,
        Ok(StatusResponse::Active { ref run_id, .. }) if run_id == &active_run_id
    ));

    // The running run's frozen generation really carries the non-empty stop list.
    let held_records = rig.records().await;
    let active_start = held_records
        .iter()
        .find_map(|(_, r)| match r {
            Record::RunStart(s) if s.run_id == active_run_id => Some(s),
            _ => None,
        })
        .expect("active RunStart present");
    assert_eq!(
        active_start.run_choices.as_ref().unwrap()["config"]["generation"]["stop_sequences"],
        json!(["<halt-stop>"])
    );

    // Two otherwise equal steers under separate send ids; both name an empty stop_sequences vector
    // in the request, and only the flag and send_id differ.
    let mut named_stop_body = untooled(STEER_TEXT);
    named_stop_body.generation.stop_sequences = Vec::new();
    let named_empty = SendRequest {
        run_id: None,
        send_id: Some("steer-named-empty".into()),
        delivery: Delivery::Steer,
        stop_sequences_named: true,
        ..base_request(&rig.key, named_stop_body)
    };
    let omitted = SendRequest {
        send_id: Some("steer-omitted".into()),
        stop_sequences_named: false,
        ..named_empty.clone()
    };
    assert_eq!(
        named_empty.request.generation.stop_sequences,
        omitted.request.generation.stop_sequences
    );
    assert!(named_empty.request.generation.stop_sequences.is_empty());

    // Explicit [] with the flag: refused as a settings conflict on generation.stop_sequences.
    let named_res = rig.registry.send(named_empty).await;
    expect_stop_sequences_conflict(&named_res);
    assert_eq!(
        rig.records().await,
        held_records,
        "refused steer writes nothing"
    );
    assert!(
        !serde_json::to_value(&held_records)
            .unwrap()
            .to_string()
            .contains("steer-named-empty"),
        "refused send id appears in no stored record"
    );

    // Omission with an otherwise equal steer under a separate send id: joins the active run.
    let omitted_res = rig.registry.send(omitted).await;
    match &omitted_res {
        Ok(SendResponse::Active { run_id, delivered }) => {
            assert_eq!(run_id, &active_run_id, "steer joined the active run");
            assert_eq!(run_id, "stop-active-run");
            assert_eq!(
                delivered, &None,
                "steer receipt waits until a step renders it"
            );
        }
        other => panic!("omitted stop sequences steer must join, got {other:?}"),
    }

    let after_steer_records = rig.records().await;
    let steers: Vec<_> = after_steer_records
        .iter()
        .filter_map(|(_, r)| match r {
            Record::Steer(s) => Some(s),
            _ => None,
        })
        .collect();
    assert_eq!(steers.len(), 1, "only the omitted steer was written");
    let steer = steers[0];
    assert_eq!(
        serde_json::to_value(&steer.input).unwrap(),
        user_input_json(STEER_TEXT)
    );
    let receipt = steer.receipt.as_ref().unwrap().parse();
    assert_eq!(receipt.get("send_id"), Some(&json!("steer-omitted")));
    assert_eq!(receipt.get("delivery"), Some(&json!("steer")));
    assert_eq!(
        receipt.get("request_identity_digest"),
        Some(&json!(STEER_REQUEST_DIGEST))
    );
    // No durable stop-sequences flag is written on the steer or in its identity digest.
    assert!(receipt.get("stop_sequences_named").is_none());
    assert!(!serde_json::to_value(steer)
        .unwrap()
        .to_string()
        .contains("stop_sequences_named"));

    // Let the run place the steer at its next step boundary and finish.
    rig.release_and_wait_idle().await;
    assert_eq!(
        rig.executor.provider.inner.calls().len(),
        2,
        "the steered run made its two model calls and started no new run"
    );
    let root = rig.root.clone();
    let key = rig.key.clone();
    rig.stop().await;

    let stored = load_stored(&root, &key).await;
    let stored_records = stored.open_log_records().await.unwrap();
    let starts: Vec<_> = stored_records
        .iter()
        .filter_map(|(_, r)| match r {
            Record::RunStart(s) => Some(s),
            _ => None,
        })
        .collect();
    assert_eq!(
        starts.len(),
        1,
        "steer joined the run instead of starting one"
    );
    assert_eq!(starts[0].run_id, active_run_id);
    let steers_after = stored_records
        .iter()
        .filter(|(_, r)| matches!(r, Record::Steer(_)))
        .count();
    assert_eq!(steers_after, 1);
    assert!(stored_records.iter().all(|(_, r)| {
        !serde_json::to_value(r)
            .unwrap()
            .to_string()
            .contains("steer-named-empty")
    }));
    let ended = stored_records
        .iter()
        .find_map(|(_, r)| match r {
            Record::RunEnd(end) if end.run_id == active_run_id => Some(end),
            _ => None,
        })
        .expect("run ended");
    assert_eq!(ended.reason, RunFinishReason::Completed);

    let placed = usize::try_from(stored.conversation.placed).unwrap();
    let entries = stored.entries(1, placed).await.unwrap();
    let steer_entries: Vec<_> = entries
        .iter()
        .filter(|entry| {
            entry.message.content.iter().any(|block| {
                matches!(
                    block,
                    broca_protocol::content::ContentBlock::Text { text } if text == STEER_TEXT
                )
            })
        })
        .collect();
    assert_eq!(steer_entries.len(), 1, "the joined steer was placed once");
    let facts = steer_entries[0]
        .state
        .facts
        .as_ref()
        .expect("placed entry carries facts");
    assert_eq!(facts.send_id.as_deref(), Some("steer-omitted"));
    stored.close().await.unwrap();
}
