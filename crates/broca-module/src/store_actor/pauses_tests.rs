//! The store actor's own tests for what has no comparison with today's actor: an interrupt that
//! a process queued behind a paused run before it could end that run, a send arriving behind a
//! queued send that can't be read back, and the retry of a run whose executor failed.

use std::sync::Arc;

use async_trait::async_trait;
use broca_core::{OutputEvent, RunError};
use broca_protocol::{Delivery, PauseReason, RunId};
use broca_session_loop::parts::{MemoryParts, SharedParts};
use broca_session_loop::queue;
use broca_session_loop::writer::Writer;
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::record::Record;
use broca_session_store::session::Session;
use tokio::sync::{mpsc, Notify};

use super::tests::{
    actor_with, auth_failure, bind, deployment, executor, idle, read_step, reopen, request,
    send_with, text_step, triple, Commands, LoopExecutor, ADDR,
};
use super::{turn_receipt, StoreActor};
use crate::actor::{SendKey, SendOutcome};
use crate::executor::{RunExecutor, StoreRunEnd, StoreRunError, StoreRunJob};

/// Runs each store job through `inner`. Notifying `stop` drops the loop and returns an
/// executor error without writing its end, so the actor must record the failure.
struct Cutting {
    inner: LoopExecutor,
    stop: Arc<Notify>,
}

/// A store run's end that wrote nothing more.
fn cut_off(why: &str) -> StoreRunEnd {
    StoreRunEnd {
        parts: Box::new(MemoryParts::default()),
        result: Err(StoreRunError::Admission(RunError::Config(why.into()))),
    }
}

#[async_trait]
impl RunExecutor for Cutting {
    async fn execute_on_store(
        &self,
        job: StoreRunJob,
        out: mpsc::Sender<OutputEvent>,
    ) -> StoreRunEnd {
        tokio::select! {
            end = self.inner.execute_on_store(job, out) => end,
            () = self.stop.notified() => cut_off("the run's task was dropped"),
        }
    }
}

/// A store actor over a new session in memory whose runs go through `executor`, with the
/// setup parts and backend a reopened actor shares.
async fn actor_over(
    executor: Cutting,
) -> (
    Commands,
    tokio::task::JoinHandle<Session<&'static MemoryBackend>>,
    &'static MemoryBackend,
    SharedParts,
) {
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let session = Session::create(
        backend,
        SessionAddr(ADDR.into()),
        triple(),
        &deployment(),
        false,
    )
    .await
    .unwrap();
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let actor = StoreActor::new(bind(), session, Arc::new(executor), Box::new(parts.clone()))
        .with_readers(Arc::new(move || backend));
    let (commands, receiver) = mpsc::unbounded_channel();
    (
        Commands::over(commands, backend),
        tokio::spawn(actor.serve(receiver)),
        backend,
        parts,
    )
}

/// Each run's start and end in the session's open log, in order.
async fn run_story(session: &Session<&'static MemoryBackend>) -> Vec<String> {
    session
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .filter_map(|(_, record)| match record {
            Record::RunStart(start) => Some(format!("start {}", start.run_id)),
            Record::RunEnd(end) => Some(format!("end {} {:?}", end.run_id, end.reason)),
            _ => None,
        })
        .collect()
}

/// An interrupt queued behind a run paused for sign-in, by a process that stopped before the
/// paused run ended: the session's next open ends the paused run `cancelled` and runs the
/// interrupt.
#[tokio::test]
async fn an_interrupt_left_behind_a_paused_run_ends_it_on_the_next_open() {
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let (commands, served, backend) =
        actor_with(executor(vec![auth_failure()], None), parts.clone()).await;
    let sent = send_with(&commands, "r1", request("first"), SendKey::Minted).await;
    assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
    idle(&commands).await;
    drop(commands);
    let mut session = served.await.unwrap();
    // Capture the crash after the interrupt's durable queue append, before any executor
    // can finalize the paused run. A returned executor error is not a process crash.
    let queued = queue::queued_send(
        "sub-i1",
        None,
        &request("stop and do this"),
        &queue::Receipt::default(),
        queue::Queued {
            delivery: Some(Delivery::Interrupt),
            ..Default::default()
        },
        None,
        &mut parts.clone(),
    )
    .unwrap();
    Writer::append(&mut session, &[Record::QueuedSend(queued)], true)
        .await
        .unwrap();
    let run = session.operations.run.as_ref().unwrap();
    assert_eq!(run.paused, Some(PauseReason::AuthRequired), "still paused");
    assert_eq!(session.operations.queue.len(), 1, "the interrupt waits");
    drop(session);

    let (commands, served) = reopen(
        backend,
        Arc::new(executor(vec![text_step("a1", "done")], None)),
        &parts,
    )
    .await;
    idle(&commands).await;
    drop(commands);
    let session = served.await.unwrap();
    assert!(session.operations.queue.is_empty());
    assert_eq!(
        run_story(&session).await,
        [
            "start r1",
            "end r1 Cancelled",
            "start i1",
            "end i1 Completed"
        ]
    );
}

/// A queued send that can't be read back to start its run, here because its recorded transforms
/// no build can read, no longer holds an idle session's queue: opening the session ends it with
/// its failure, and a send arriving afterwards runs at once instead of queuing behind it.
#[tokio::test]
async fn a_send_behind_an_unreadable_queued_send_runs_once_that_send_ends() {
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let (commands, served, backend) = actor_with(
        executor(vec![text_step("a1", "hello")], None),
        parts.clone(),
    )
    .await;
    let sent = send_with(&commands, "r1", request("first"), SendKey::Minted).await;
    assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
    idle(&commands).await;
    drop(commands);
    let mut session = served.await.unwrap();
    // A queued send whose recorded transforms no build can read, so no drain starts it.
    let mut stuck = request("stuck");
    stuck.tools = None;
    let mut part_store = parts.clone();
    let mut send = queue::queued_send(
        "sub-r2",
        None,
        &stuck,
        &queue::Receipt::default(),
        queue::Queued::default(),
        None,
        &mut part_store,
    )
    .unwrap();
    let mut receipt = send
        .receipt
        .take()
        .map_or_else(|| serde_json::json!({}), |receipt| receipt.parse());
    receipt["hooks"] = serde_json::json!("not transforms");
    send.receipt = Some(receipt.into());
    Writer::append(&mut session, &[Record::QueuedSend(send)], true)
        .await
        .unwrap();
    drop(session);

    let (commands, served) = reopen(
        backend,
        Arc::new(executor(vec![text_step("a3", "third")], None)),
        &parts,
    )
    .await;
    let sent = send_with(&commands, "r3", request("third"), SendKey::Minted).await;
    assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
    idle(&commands).await;
    drop(commands);
    let session = served.await.unwrap();
    assert!(session.operations.queue.is_empty());
    assert_eq!(
        run_story(&session).await,
        [
            "start r1",
            "end r1 Completed",
            "start r3",
            "end r3 Completed"
        ]
    );
    let records = session.open_log_records().await.unwrap();
    assert!(records.iter().any(|(_, record)| matches!(
        record,
        Record::Retraction(retraction)
            if retraction.submission_id == "sub-r2" && retraction.failure.is_some()
    )));
}

/// A queued send keeps the plan it was admitted with as stored parts that only its record names. A
/// backup can come back without them. The send then ends with a failure when its turn comes, no
/// run starts for it, and the send behind it runs.
#[tokio::test]
async fn a_queued_send_whose_plan_is_missing_ends_and_the_next_one_runs() {
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let (commands, served, backend) = actor_with(
        executor(vec![text_step("a1", "hello")], None),
        parts.clone(),
    )
    .await;
    let sent = send_with(&commands, "r1", request("first"), SendKey::Minted).await;
    assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
    idle(&commands).await;
    drop(commands);
    let mut session = served.await.unwrap();
    let missing = serde_json::json!({"kind": "Plan", "digest": "ab".repeat(32)});
    let plan = serde_json::json!({"parts": [missing], "rest": null});
    for (submission, text, manifest) in [
        ("sub-r2", "without its plan", Some(plan)),
        ("sub-r3", "third", None),
    ] {
        let queued = queue::queued_send(
            submission,
            None,
            &request(text),
            &queue::Receipt {
                manifest,
                ..Default::default()
            },
            queue::Queued::default(),
            None,
            &mut parts.clone(),
        )
        .unwrap();
        Writer::append(&mut session, &[Record::QueuedSend(queued)], true)
            .await
            .unwrap();
    }
    drop(session);

    let (commands, served) = reopen(
        backend,
        Arc::new(executor(vec![text_step("a3", "third")], None)),
        &parts,
    )
    .await;
    idle(&commands).await;
    drop(commands);
    let session = served.await.unwrap();
    assert!(session.operations.queue.is_empty());
    assert_eq!(
        run_story(&session).await,
        [
            "start r1",
            "end r1 Completed",
            "start r3",
            "end r3 Completed"
        ]
    );
    let records = session.open_log_records().await.unwrap();
    assert!(records.iter().any(|(_, record)| matches!(
        record,
        Record::Retraction(retraction)
            if retraction.submission_id == "sub-r2" && retraction.failure.is_some()
    )));
}

/// An executor error after the start is admitted records a terminal instead of leaving an
/// apparently active run that nothing serves. Retrying its send reads that recorded error.
#[tokio::test]
async fn a_retry_of_a_run_whose_executor_failed_reads_its_recorded_end() {
    let stop = Arc::new(Notify::new());
    let (commands, served, _, _) = actor_over(Cutting {
        inner: executor(
            vec![text_step("a1", "hello")],
            Some(Arc::new(Notify::new())),
        ),
        stop: Arc::clone(&stop),
    })
    .await;
    let key = || SendKey::SendId("k1".into());
    let sent = send_with(&commands, "r-k1", request("first"), key()).await;
    assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
    stop.notify_one();
    idle(&commands).await;
    let retry = send_with(&commands, "r-k1", request("first"), key()).await;
    assert_eq!(
        retry,
        SendOutcome::Finished {
            run_id: RunId("r-k1".into()),
            reason: broca_protocol::RunFinishReason::Error,
            delivered: Some(turn_receipt(&RunId("r-k1".into()))),
        }
    );
    drop(commands);
    let session = served.await.unwrap();
    let run = session.operations.run.as_ref().unwrap();
    assert_eq!(run.finished, Some(broca_protocol::RunFinishReason::Error));
    assert!(run.paused.is_none());
    assert_eq!(run_story(&session).await, ["start r-k1", "end r-k1 Error"]);
}

/// A chat whose run paused opens with as many reads for a long run as for a short one: what the
/// open needs of the pause is in the run's last record. A long run's earlier steps are sealed, so
/// each of them read again is fetched from storage, tool output included, while everything the
/// chat is asked waits.
#[tokio::test]
async fn a_paused_run_reopens_without_reading_its_earlier_steps() {
    let mut reads = Vec::new();
    for turns in [2, 12] {
        let parts = SharedParts::new(Box::new(MemoryParts::default()));
        let mut steps: Vec<_> = (0..turns).map(|n| read_step(&format!("a{n}"))).collect();
        steps.push(auth_failure());
        let (commands, served, _) = actor_with(executor(steps, None), parts.clone()).await;
        let mut long = request("read it all");
        long.stop_when =
            serde_json::from_value(serde_json::json!([{"type": "step_count", "n": 50}])).unwrap();
        let sent = send_with(&commands, "r1", long, SendKey::Minted).await;
        assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
        idle(&commands).await;
        drop(commands);
        let written = served.await.unwrap().records_from(1).await.unwrap();

        // The same run, its log sealed after every step.
        let backend: &'static MemoryBackend = Box::leak(Box::default());
        let addr = SessionAddr(ADDR.into());
        let mut session = Session::create(backend, addr, triple(), &deployment(), false)
            .await
            .unwrap();
        let written: Vec<Record> = written.into_iter().map(|(_, record)| record).collect();
        // Sealed now, so what the seals leave to delete isn't due when the chat opens.
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        let mut seals = 0;
        for step in written.split_inclusive(|record| matches!(record, Record::BatchEnd(_))) {
            session.append(step, true).await.unwrap();
            if matches!(step.last(), Some(Record::BatchEnd(_))) {
                session.seal(None, now_ms).await.unwrap();
                seals += 1;
            }
        }
        assert_eq!(seals, turns);
        let run = session.operations().run.as_ref().unwrap();
        assert_eq!(run.paused, Some(PauseReason::AuthRequired));
        session.close().await.unwrap();

        let before = backend.object_reads();
        let opened = Arc::new(executor(Vec::new(), None));
        let (commands, served) = reopen(backend, opened, &parts).await;
        idle(&commands).await;
        reads.push(backend.object_reads() - before);
        drop(commands);
        served.await.unwrap();
    }
    assert_eq!(reads[0], reads[1], "a longer run costs its open more");
}
