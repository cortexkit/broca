use super::*;
use crate::executor::{RunKind, StoreRunEnd, StoreRunError, StoreRunJob};
use crate::serve::{SendRequest, ServeError, ServeHandler};
use crate::store_send_states::{SendStateChange, SendStateSink};
use broca_core::OutputEvent;
use broca_protocol::{BindPrincipal, Delivery, RunId};
use broca_session_loop::queue;
use broca_session_store::record::{AccountWait, AccountWaitReason, Record, SessionHold};
use broca_session_store::session::{AppendWait, Position};
use cortexkit_role_llm_runner::send::SendReply;
use serde_json::{json, Value};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

const CLASS: StorageClass = StorageClass::Ordinary;
const SEND: &str = "fixture-key";
const RUN: &str = "fixture-run";
const SUBMISSION: &str = "sub-fixture-run";

#[derive(Default)]
struct Counted {
    dispatches: AtomicUsize,
    notices: Mutex<Vec<SendStateChange>>,
}

#[async_trait::async_trait]
impl RunExecutor for Counted {
    async fn execute_on_store(
        &self,
        job: StoreRunJob,
        _: tokio::sync::mpsc::Sender<OutputEvent>,
    ) -> StoreRunEnd {
        self.dispatches.fetch_add(1, Ordering::Relaxed);
        StoreRunEnd {
            parts: job.parts,
            result: Err(StoreRunError::Admission(broca_core::RunError::Config(
                "the read fixture cannot dispatch a run".into(),
            ))),
        }
    }
}

impl SendStateSink for Counted {
    fn durable(&self, _: &BindIdentity, changes: Vec<SendStateChange>) -> Option<AppendWait> {
        self.notices.lock().unwrap().extend(changes);
        None
    }
}

async fn observe(root: &Path) -> (Arc<StoreRuntime>, LineageRegistry, Arc<Counted>) {
    let counted = Arc::new(Counted::default());
    let runtime = StoreRuntime::open(
        root,
        deployment(),
        counted.clone(),
        Duration::from_secs(600),
    )
    .await
    .unwrap()
    .with_view_bytes_for_test(1)
    .with_send_states(counted.clone());
    let runtime = Arc::new(runtime);
    let (_, registry) = module(root, runtime.clone());
    (runtime, registry, counted)
}

fn send(key: &BindIdentity, send_id: &str) -> SendRequest {
    let mut request: broca_protocol::SubmissionRequest = serde_json::from_value(json!({
        "model": {"provider_module_id": "stub", "model_id": "m"},
        "input": [{"role": "user", "content": [{"type": "text", "text": "synthetic queue"}]}],
    }))
    .unwrap();
    request.principal = Some(BindPrincipal::Reserved {
        module_id: "fixture-sender".into(),
    });
    SendRequest {
        opening_agent_id: None,
        list_wait: Default::default(),
        session_class: None,
        retention: None,
        conversation_key: None,
        session: key.clone(),
        run_id: Some(RunId(RUN.into())),
        send_id: Some(send_id.into()),
        title: None,
        request: Box::new(request),
        skip_materialization: false,
        kind: RunKind::FreshOrResume,
        delivery: Delivery::Queue,
        stop_sequences_named: false,
        plan: None,
        order: None,
    }
}

async fn position(runtime: &StoreRuntime, addr: &SessionAddr) -> Position {
    Session::stored_position(&runtime.backend(CLASS), addr, runtime.deployment())
        .await
        .unwrap()
        .unwrap()
}

fn contract(reply: impl serde::Serialize) -> Value {
    let value = serde_json::to_value(reply).unwrap();
    let decoded: SendReply = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(serde_json::to_value(decoded).unwrap(), value);
    value
}

async fn status(registry: &LineageRegistry, send: &SendRequest) -> Value {
    contract(
        registry
            .send_status(
                &send.session,
                send.send_id.as_deref().unwrap(),
                send.request.principal.as_ref(),
            )
            .await
            .unwrap(),
    )
}

fn notice_baseline(counted: &Counted) -> Vec<SendStateChange> {
    let notices = counted.notices.lock().unwrap().clone();
    assert_eq!(notices.len(), 1, "the queued append must reach the sink");
    assert_eq!(notices[0].sender, "fixture-sender");
    assert_eq!(notices[0].notice.send_id, SEND);
    assert_eq!(notices[0].notice.state, "pending");
    notices
}

#[tokio::test]
async fn closed_account_wait_reads_and_repeats_do_not_deliver_or_notify() {
    let (root, fixture_runtime, fixture_registry, key) =
        paused_closed_read_fixture("closed-queue-read-only").await;
    drop(fixture_registry);
    drop(fixture_runtime);
    let (runtime, registry, counted) = observe(&root).await;
    let addr = SessionAddr(broca_core::session_addr(&key));

    let before = position(&runtime, &addr).await;
    let head_before = serde_json::to_value(registry.head(&key).await.unwrap()).unwrap();
    let mut refused = send(&key, "refused-key");
    refused.request.budget = Some(serde_json::from_value(json!({"max_input_tokens": 1})).unwrap());
    assert!(matches!(registry.send(refused.clone()).await,
        Err(ServeError::InvalidParams { field, .. }) if field == "budget.max_input_tokens"));
    assert!(matches!(
        registry
            .send_status(&key, "refused-key", refused.request.principal.as_ref())
            .await,
        Err(ServeError::UnknownSend)
    ));
    let head = serde_json::to_value(registry.head(&key).await.unwrap()).unwrap();
    assert_eq!(head, head_before);
    assert!(head.get("waiting_send").is_none());
    assert_eq!(position(&runtime, &addr).await, before);
    assert!(registry.slot_state(&key).is_none());
    assert!(counted.notices.lock().unwrap().is_empty());

    let send = send(&key, SEND);
    let mut writer = Session::load(
        runtime.backend(CLASS),
        addr.clone(),
        &triple(&key),
        runtime.deployment(),
    )
    .await
    .unwrap();
    assert!(
        writer.operations.queue.is_empty(),
        "the refused key was queued"
    );
    let mut parts = runtime.parts_for(CLASS, writer.head().cipher()).clone();
    crate::store_send_states::observe(&mut writer, &key, counted.clone()).await;
    let mut queued = queue::queued_send(
        SUBMISSION,
        Some(SEND),
        &send.request,
        &queue::Receipt {
            sent_by: send.request.principal.clone(),
            request_identity_digest: Some(broca_core::send_identity_digest_with_conversation_key(
                &send.request,
                send.delivery,
                None,
            )),
            ..Default::default()
        },
        Default::default(),
        None,
        &mut parts,
    )
    .unwrap();
    queued.wait_for_account = Some(true);
    writer
        .append(&[Record::QueuedSend(queued)], true)
        .await
        .unwrap();
    notice_baseline(&counted);
    writer
        .append(
            &[Record::AccountWait(AccountWait {
                submission_id: SUBMISSION.into(),
                since_ms: 10,
                cause_since_ms: 20,
                reason: AccountWaitReason::AuthRequired,
                next_ms: None,
                pool_reset: None,
            })],
            true,
        )
        .await
        .unwrap();
    assert!(!writer.operations.queue[0].interrupt);
    let run = writer.operations.run.as_ref().unwrap();
    assert!(run.finished.is_none());
    assert_eq!(run.paused, Some(broca_protocol::PauseReason::AccountLimit));
    let reopen_seq = writer.next_seq();
    writer.close().await.unwrap();

    let before = position(&runtime, &addr).await;
    let notices = counted.notices.lock().unwrap().clone();
    let expected = json!({
        "state": "pending", "submission_id": SUBMISSION,
        "send_awaits": {"party": "person", "reason": "auth_required", "since_ms": 20,
                        "person": {"action": "sign_in"}},
    });
    let closed_head = serde_json::to_value(registry.head(&key).await.unwrap()).unwrap();
    assert_eq!(closed_head["last_run_state"]["run_id"], "paused");
    assert_eq!(
        closed_head["waiting_send"],
        json!({
            "send_id": SEND, "since_ms": 10, "awaits": expected["send_awaits"],
        })
    );
    assert_eq!(status(&registry, &send).await, expected);
    assert!(
        registry.slot_state(&key).is_none(),
        "a projected read opened an actor"
    );
    assert_eq!(position(&runtime, &addr).await, before);
    assert_eq!(*counted.notices.lock().unwrap(), notices);

    // Opening the actor records that a new writer has taken over. It must not also change a
    // send or run, and the commands that follow must not append at all.
    let actor = registry.actor_for(&key).await.unwrap();
    let opened = position(&runtime, &addr).await;
    assert_eq!(
        contract(registry.send(send.clone()).await.unwrap()),
        expected
    );
    assert_eq!(status(&registry, &send).await, expected);
    let open_head = serde_json::to_value(registry.head(&key).await.unwrap()).unwrap();
    assert_eq!(open_head["last_run_state"], closed_head["last_run_state"]);
    assert_eq!(open_head["waiting_send"], closed_head["waiting_send"]);
    assert_eq!(position(&runtime, &addr).await, opened);
    let view = Session::view(
        runtime.backend(CLASS),
        addr,
        &triple(&key),
        runtime.deployment(),
    )
    .await
    .unwrap();
    let appended: Vec<_> = view
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .filter(|(seq, _)| *seq >= reopen_seq)
        .collect();
    assert!(matches!(appended.as_slice(), [(seq, Record::WriterOpened(_))] if *seq == reopen_seq));
    assert_eq!(view.operations.queue.len(), 1);
    assert_eq!(view.operations.queue[0].submission_id, SUBMISSION);
    assert_eq!(*counted.notices.lock().unwrap(), notices);
    assert_eq!(counted.dispatches.load(Ordering::Relaxed), 0);

    drop(view);
    drop(actor);
    assert!(registry.stop_and_seal().await);
    drop(registry);
    drop(runtime);
    std::fs::remove_dir_all(root).unwrap();
}

const HELD_QUEUES: &str = "BROCA_TEST_HELD_QUEUES";

struct HeldQueue(Option<std::ffi::OsString>);

impl HeldQueue {
    fn new(root: &Path, key: &BindIdentity) -> Self {
        let held = root.join("held-queues");
        std::fs::create_dir(&held).unwrap();
        std::fs::write(held.join(&key.session), []).unwrap();
        let previous = std::env::var_os(HELD_QUEUES);
        std::env::set_var(HELD_QUEUES, held);
        Self(previous)
    }
}

impl Drop for HeldQueue {
    fn drop(&mut self) {
        match &self.0 {
            Some(previous) => std::env::set_var(HELD_QUEUES, previous),
            None => std::env::remove_var(HELD_QUEUES),
        }
    }
}

#[tokio::test]
async fn idle_held_queue_reads_and_repeats_do_not_deliver_or_notify() {
    let name = "held-idle-queue-read-only";
    let root = state_root(name);
    let key = key(&root, name);
    let held = HeldQueue::new(&root, &key);
    let (runtime, registry, counted) = observe(&root).await;
    let addr = SessionAddr(broca_core::session_addr(&key));
    let mut writer = Session::create(
        runtime.backend(CLASS),
        addr.clone(),
        triple(&key),
        runtime.deployment(),
        false,
    )
    .await
    .unwrap();
    writer
        .append(
            &[Record::SessionHold(SessionHold {
                on: true,
                rev: 1,
                reason: Some("auth_required".into()),
                at_ms: 20,
            })],
            true,
        )
        .await
        .unwrap();
    writer.close().await.unwrap();

    let send = send(&key, SEND);
    let expected = json!({
        "state": "pending", "submission_id": SUBMISSION,
        "send_awaits": {"party": "person", "reason": "auth_required", "since_ms": 20},
    });
    assert_eq!(
        contract(registry.send(send.clone()).await.unwrap()),
        expected
    );
    assert_eq!(registry.slot_state(&key), Some("open"));
    let before = position(&runtime, &addr).await;
    let notices = notice_baseline(&counted);
    for _ in 0..2 {
        assert_eq!(status(&registry, &send).await, expected);
        let head = serde_json::to_value(registry.head(&key).await.unwrap()).unwrap();
        assert!(head.get("waiting_send").is_none());
        assert!(head.get("last_run_state").is_none());
        assert_eq!(
            contract(registry.send(send.clone()).await.unwrap()),
            expected
        );
    }
    let view = Session::view(
        runtime.backend(CLASS),
        addr.clone(),
        &triple(&key),
        runtime.deployment(),
    )
    .await
    .unwrap();
    assert_eq!(view.operations.queue.len(), 1);
    assert_eq!(view.operations.queue[0].submission_id, SUBMISSION);
    assert!(view.operations.run.is_none());
    assert_eq!(position(&runtime, &addr).await, before);
    assert_eq!(*counted.notices.lock().unwrap(), notices);
    assert_eq!(counted.dispatches.load(Ordering::Relaxed), 0);

    drop(view);
    assert!(registry.stop_and_seal().await);
    drop(registry);
    drop(runtime);
    drop(held);
    std::fs::remove_dir_all(root).unwrap();
}
