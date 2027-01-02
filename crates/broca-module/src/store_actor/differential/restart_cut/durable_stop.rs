use super::*;
use crate::executor::StoreRunMode;
use crate::store_actor::{tests as actor_tests, StoreActor};
use broca_protocol::{RunFinishReason, Usage};
use broca_session_loop::parts::{MemoryParts, SharedParts};
use broca_session_loop::queue;
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::record::{CallOutcome, CancelPoint, CancelRequest};
use broca_session_store::session::Session;
use std::sync::atomic::AtomicBool;

type Stored = Session<&'static MemoryBackend>;
type Actor = StoreActor<&'static MemoryBackend>;

struct ShutdownExecutor {
    inner: CutExecutor,
    block_resume: AtomicBool,
}

#[async_trait]
impl RunExecutor for ShutdownExecutor {
    async fn execute_on_store(
        &self,
        job: StoreRunJob,
        out: mpsc::Sender<OutputEvent>,
    ) -> StoreRunEnd {
        if job.mode == StoreRunMode::Resume && self.block_resume.swap(false, Ordering::SeqCst) {
            return std::future::pending().await;
        }
        self.inner.execute_on_store(job, out).await
    }
}

async fn fresh() -> Stored {
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    Session::create(
        backend,
        SessionAddr(actor_tests::ADDR.into()),
        actor_tests::triple(),
        &actor_tests::deployment(),
        false,
    )
    .await
    .unwrap()
}

fn actor(session: Stored, executor: Arc<ShutdownExecutor>, parts: SharedParts) -> Actor {
    StoreActor::new(actor_tests::bind(), session, executor, Box::new(parts)).with_billing(
        crate::store_billing::StoreBilling {
            index: Arc::new(broca_store::SqliteStore::open_in_memory().unwrap()),
        },
    )
}

async fn start(inner: CutExecutor) -> (Actor, Arc<ShutdownExecutor>) {
    let executor = Arc::new(ShutdownExecutor {
        inner,
        block_resume: AtomicBool::new(false),
    });
    let mut parts = SharedParts::new(Box::new(MemoryParts::default()));
    let send = queue::queued_send(
        "sub-r1",
        Some("r1"),
        &request("read it"),
        &queue::Receipt::default(),
        queue::Queued::default(),
        None,
        &mut parts,
    )
    .unwrap();
    let mut session = fresh().await;
    session
        .append(&[Record::QueuedSend(send)], true)
        .await
        .unwrap();
    let mut actor = actor(session, executor.clone(), parts);
    actor.drain().await;
    (actor, executor)
}

fn executor(provider: Cutting) -> CutExecutor {
    let mut base = super::executor(Vec::new(), None);
    base.auth_selection = Some(
        serde_json::from_value(serde_json::json!({
            "credential_id": "metered", "auth_method": "apikey",
        }))
        .unwrap(),
    );
    CutExecutor {
        provider,
        live: None,
        base,
    }
}

async fn reach(actor: &mut Actor, ready: impl std::future::Future<Output = ()>) {
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        tokio::pin!(ready);
        loop {
            let active = actor.run.as_mut().expect("the run has started");
            tokio::select! {
                () = &mut ready => break,
                request = active.link.next() => actor.serve_request(request.expect("the run is waiting on the test cut")).await,
            }
        }
    }).await.expect("the live run reaches the cut");
}

async fn record_stop(actor: &mut Actor, at: CancelPoint) {
    let run_id = actor.unfinished_run().unwrap().run_id.clone();
    // Keep the worker at the cut just after the stop's log write, before it observes the signal.
    actor
        .session
        .append(
            &[Record::CancelRequest(CancelRequest {
                run_id,
                at,
                reason: None,
            })],
            true,
        )
        .await
        .unwrap();
}

async fn log(session: &Stored) -> Vec<Record> {
    session
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .map(|(_, record)| record)
        .collect()
}

fn end(records: &[Record]) -> RunFinishReason {
    let ends: Vec<_> = records
        .iter()
        .filter_map(|record| match record {
            Record::RunEnd(end) => Some(end.reason),
            _ => None,
        })
        .collect();
    let [end] = ends.as_slice() else {
        panic!("expected one ending: {ends:?}")
    };
    *end
}

fn assert_cut_attempt(records: &[Record]) -> usize {
    let attempts: Vec<_> = records
        .iter()
        .enumerate()
        .filter_map(|(index, record)| match record {
            Record::Attempt(attempt) => Some((index, attempt)),
            _ => None,
        })
        .collect();
    let [(index, attempt)] = attempts.as_slice() else {
        panic!("expected one cut attempt: {attempts:?}")
    };
    assert_eq!(attempt.outcome, "sealed_in_flight");
    let usage = attempt.stopped_usage.unwrap();
    assert_eq!(
        (usage.input_tokens, usage.output_tokens),
        (Some(23), Some(7))
    );
    assert!(records[*index + 1..]
        .iter()
        .any(|record| matches!(record, Record::RunEnd(_))));
    *index
}

async fn load_closed(session: Stored) -> Stored {
    let backend = *session.backend();
    session.close().await.unwrap();
    Session::load(
        backend,
        SessionAddr(actor_tests::ADDR.into()),
        &actor_tests::triple(),
        &actor_tests::deployment(),
    )
    .await
    .unwrap()
}

async fn model_cut(at: CancelPoint) -> (Vec<Record>, SharedParts) {
    let mut provider = Cutting::new(1, partial_reply(), Vec::new()).on_seal(OnSeal::HandsOver);
    provider.handed_over_usage = Some(Usage {
        input_tokens: Some(23),
        output_tokens: Some(7),
        ..Usage::default()
    });
    let (mut actor, _) = start(executor(provider.clone())).await;
    reach(&mut actor, provider.hung()).await;
    record_stop(&mut actor, at).await;
    actor.stop_for_shutdown().await;
    assert_eq!(provider.sent().len(), 1);
    let records = log(&actor.session).await;
    let parts = actor.parts.clone();
    actor.session.close().await.unwrap();
    (records, parts)
}

#[tokio::test]
async fn shutdown_honors_a_durable_stop_now_and_records_the_cut_attempt() {
    let (records, _) = model_cut(CancelPoint::Now).await;
    assert_eq!(end(&records), RunFinishReason::Cancelled);
    assert_cut_attempt(&records);
    assert!(!records
        .iter()
        .any(|record| matches!(record, Record::Resumed(_))));
}

#[tokio::test]
async fn shutdown_does_not_convert_a_boundary_stop_to_stop_now() {
    let (records, _) = model_cut(CancelPoint::StepBoundary).await;
    assert_eq!(end(&records), RunFinishReason::Interrupted);
    assert_cut_attempt(&records);
}

/// The turn wrote its pause and was stopped before its task had returned. The shutdown ends it then
/// and there; a turn that only pauses stays open for the restart.
#[tokio::test]
async fn shutdown_ends_a_turn_that_paused_and_was_then_stopped() {
    for stopped in [true, false] {
        let provider = Cutting::new(1, partial_reply(), Vec::new());
        let (mut actor, _) = start(executor(provider.clone())).await;
        reach(&mut actor, provider.hung()).await;
        let run_id = actor.unfinished_run().unwrap().run_id.clone();
        let pause = Record::Pause(broca_session_store::record::Pause {
            run_id,
            reason: broca_protocol::PauseReason::AuthRequired,
            ts_ms: Some(1),
            error: None,
            account_limit: None,
            spend_limit: None,
            routing_admission: None,
            unsettled: None,
        });
        actor.session.append(&[pause], true).await.unwrap();
        if stopped {
            record_stop(&mut actor, CancelPoint::Now).await;
        }
        actor.stop_for_shutdown().await;
        let records = log(&actor.session).await;
        if stopped {
            assert_eq!(end(&records), RunFinishReason::Cancelled);
        } else {
            assert!(!records
                .iter()
                .any(|record| matches!(record, Record::RunEnd(_))));
        }
        assert_eq!(provider.sent().len(), 1);
        actor.session.close().await.unwrap();
    }
}

#[tokio::test]
async fn shutdown_honors_stop_now_with_an_unanswered_tool_intent() {
    let provider = Cutting::new(
        0,
        Vec::new(),
        vec![tool_batches::tool_step(
            1,
            vec![tool_batches::read_call("c1")],
        )],
    );
    let mut executor = executor(provider.clone());
    let reached = Arc::new(Notify::new());
    let dispatches = Arc::new(std::sync::Mutex::new(Vec::new()));
    executor.base.tool_dispatches = Some(dispatches.clone());
    executor.base.planes.tool_gate = Some((reached.clone(), Arc::new(Notify::new())));
    let (mut actor, _) = start(executor).await;
    reach(&mut actor, reached.notified()).await;
    record_stop(&mut actor, CancelPoint::Now).await;
    actor.stop_for_shutdown().await;
    let records = log(&actor.session).await;
    assert_eq!(end(&records), RunFinishReason::Cancelled);
    assert_eq!(provider.sent().len(), 1);
    assert_eq!(*dispatches.lock().unwrap(), ["c1"]);
    let outcomes: Vec<_> = records
        .iter()
        .filter_map(|record| match record {
            Record::ToolOutcome(outcome) => {
                Some((outcome.tool_call_id.0.as_str(), outcome.outcome))
            }
            _ => None,
        })
        .collect();
    assert_eq!(outcomes, [("c1", CallOutcome::Unknown)]);
    assert!(records.iter().any(|record| matches!(record, Record::ToolReply(reply)
        if reply.result.tool_call_id.0 == "c1" && reply.result.output.model_text().starts_with("outcome_unknown:"))));
    actor.session.close().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn shutdown_timeout_leaves_the_durable_stop_for_the_next_open() {
    let provider = Cutting::new(1, partial_reply(), Vec::new());
    let (mut running, executor) = start(executor(provider.clone())).await;
    reach(&mut running, provider.hung()).await;
    record_stop(&mut running, CancelPoint::Now).await;
    executor.block_resume.store(true, Ordering::SeqCst);
    let before = tokio::time::Instant::now();
    running.stop_for_shutdown().await;
    assert!(before.elapsed() >= crate::actor::SHUTDOWN_SEAL_BOUND);
    assert!(!executor.block_resume.load(Ordering::SeqCst));
    assert!(running.unfinished_run().is_some());
    let active = running.run.take().unwrap();
    active.done.abort();
    let _ = active.done.await;
    let mut reopened = actor(load_closed(running.session).await, executor, running.parts);
    reopened.recover().await;
    reopened.run_to_end().await;
    assert_eq!(
        end(&log(&reopened.session).await),
        RunFinishReason::Cancelled
    );
    assert_eq!(provider.sent().len(), 1);
    reopened.session.close().await.unwrap();
}

#[tokio::test]
async fn shutdown_stop_before_any_model_request_records_no_attempt() {
    let provider = Cutting::new(0, Vec::new(), Vec::new());
    let (mut actor, _) = start(executor(provider.clone())).await;
    broca_test_support::wait_for(
        "the start before the first step",
        async {
            while actor.unfinished_run().is_none() {
                let request = actor.run.as_mut().unwrap().link.next().await.unwrap();
                actor.serve_request(request).await;
            }
        },
        || "the run never wrote its start".to_owned(),
    )
    .await;
    record_stop(&mut actor, CancelPoint::Now).await;
    actor.stop_for_shutdown().await;
    let records = log(&actor.session).await;
    assert_eq!(end(&records), RunFinishReason::Cancelled);
    assert!(records
        .iter()
        .all(|record| !matches!(record, Record::Attempt(_))));
    assert!(provider.sent().is_empty());
    actor.session.close().await.unwrap();
}

#[tokio::test]
async fn reopening_after_the_cut_attempt_bills_it_once_and_finishes_the_stop() {
    let (source, parts) = model_cut(CancelPoint::Now).await;
    let attempt = assert_cut_attempt(&source);
    let mut cut = fresh().await;
    // Keep only the prefix through the attempt, as if the process had died before RunEnd.
    for record in &source[..=attempt] {
        if !matches!(record, Record::WriterOpened(_)) {
            cut.append(std::slice::from_ref(record), true)
                .await
                .unwrap();
        }
    }
    let provider = Cutting::new(0, Vec::new(), Vec::new());
    let executor = Arc::new(ShutdownExecutor {
        inner: executor(provider.clone()),
        block_resume: AtomicBool::new(false),
    });
    let mut reopened = actor(load_closed(cut).await, executor, parts);
    reopened.recover().await;
    reopened.run_to_end().await;
    reopened.recover().await;
    let records = log(&reopened.session).await;
    assert_eq!(end(&records), RunFinishReason::Cancelled);
    assert_cut_attempt(&records);
    assert_eq!(
        records
            .iter()
            .filter(|record| matches!(record, Record::Billed(_)))
            .count(),
        1
    );
    assert!(provider.sent().is_empty());
    reopened.session.close().await.unwrap();
}
