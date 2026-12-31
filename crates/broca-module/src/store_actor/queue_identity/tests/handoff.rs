use std::future::{poll_fn, Future};
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use broca_core::RunError;
use broca_session_store::keys::Cipher;
use broca_test_support::wait_for;
use cortexkit_role_llm_runner::promote::{PromoteReply, PromoteRequest};
use tokio::sync::{watch, Notify};

use super::super::super::{queued::DRAIN_REQUEST_LOADS, saved_reset_wait_tests::refused};
use super::*;

const FIRST: &str = "sub-first";
const FOLLOWER: &str = "sub-follower";
const FIRST_RESET: u64 = START + 10_000;
const NEXT_RESET: u64 = FIRST_RESET + 10_000;
const IDLE_TTL: Duration = Duration::from_secs(2);

#[derive(Debug)]
struct Attempt {
    submission: SubmissionId,
    at_ms: u64,
    answer: oneshot::Sender<Result<(), RunError>>,
}

struct Admission {
    runner: actor_tests::LoopExecutor,
    clock: broca_core::Clock,
    entered: mpsc::UnboundedSender<Attempt>,
}

struct ReadyList;

#[async_trait::async_trait]
impl crate::executor::SendListCheck for ReadyList {
    fn permitted_for(&self) -> Option<Duration> {
        Some(Duration::from_secs(60))
    }

    fn list_id(&self) -> Option<String> {
        None
    }

    async fn may_admit(&self, _: Duration) -> Result<(), RunError> {
        panic!("the synthetic model list is already usable")
    }
}

#[async_trait::async_trait]
impl RunExecutor for Admission {
    fn send_list_check(&self) -> Option<Arc<dyn crate::executor::SendListCheck>> {
        Some(Arc::new(ReadyList))
    }

    async fn execute_on_store(
        &self,
        job: StoreRunJob,
        out: mpsc::Sender<broca_core::OutputEvent>,
    ) -> StoreRunEnd {
        let (answer, decision) = oneshot::channel();
        self.entered
            .send(Attempt {
                submission: job.req.submission_id.clone().expect("queued submission"),
                at_ms: self.clock.now_ms(),
                answer,
            })
            .unwrap();
        match decision.await.unwrap() {
            Ok(()) => {
                let mut job = job;
                allow_scripted_choice(&mut job).await;
                self.runner.execute_on_store(job, out).await
            }
            Err(error) => StoreRunEnd {
                parts: job.parts,
                result: Err(StoreRunError::Admission(error)),
            },
        }
    }
}

async fn reached(entered: &mut mpsc::UnboundedReceiver<Attempt>, id: &str, at_ms: u64) -> Attempt {
    let attempt = wait_for("queued executor admission", entered.recv(), || {
        format!("expected {id} at {at_ms}")
    })
    .await
    .expect("executor still open");
    assert_eq!(attempt.submission.0, id);
    assert_eq!(attempt.at_ms, at_ms);
    attempt
}

#[derive(Clone, Copy)]
struct ActorProgress {
    polls: usize,
    in_flight: u64,
}

fn start_actor(
    mut actor: Actor,
    receiver: mpsc::UnboundedReceiver<LineageCmd>,
) -> (
    JoinHandle<Session<&'static MemoryBackend>>,
    watch::Receiver<ActorProgress>,
) {
    let (progress, running) = watch::channel(ActorProgress {
        polls: 0,
        in_flight: u64::MAX,
    });
    let served = tokio::spawn(async move {
        let mut commands = crate::store_actor::Commands::from(receiver);
        let gauge = Arc::new(AtomicU64::new(u64::MAX));
        let exit = {
            let mut serving = std::pin::pin!(actor.serve_until_exit(
                &mut commands,
                None,
                Some(IDLE_TTL),
                Some(&gauge),
                None,
            ));
            // Track the actor's polls and run gauge without sending it a command.
            poll_fn(|cx| {
                let result = serving.as_mut().poll(cx);
                progress.send_modify(|progress| {
                    progress.polls += 1;
                    progress.in_flight = gauge.load(Ordering::SeqCst);
                });
                result
            })
            .await
        };
        assert!(
            matches!(exit, Exit::Idle),
            "the actor should park on its own"
        );
        assert_no_wait(&mut actor);
        actor.session
    });
    (served, running)
}

async fn idle(running: &mut watch::Receiver<ActorProgress>) {
    drop(
        wait_for(
            "actor loop with no run in flight",
            running.wait_for(|progress| progress.in_flight == 0),
            || "the actor has not yet reached an idle loop".into(),
        )
        .await
        .expect("actor still open"),
    );
}

async fn tick(fixture: &Fixture, ms: u64, running: &mut watch::Receiver<ActorProgress>) {
    let before = running.borrow().polls;
    fixture.time(ms);
    drop(
        wait_for(
            "the actor to poll after the clock change",
            running.wait_for(|progress| progress.polls > before),
            || format!("clock at {ms} ms"),
        )
        .await
        .expect("actor still open"),
    );
}

async fn seed_wait(actor: &mut Actor, order: Option<Value>) {
    enqueue(actor, FIRST, true, order, false).await;
    actor.append_own(question(FIRST)).await.unwrap();
    let Record::AccountWait(mut wait) = account_wait(FIRST) else {
        unreachable!();
    };
    wait.next_ms = Some(FIRST_RESET);
    actor.append_own(Record::AccountWait(wait)).await.unwrap();
}

async fn stored_starts<B: SessionBackend>(session: &Session<B>) -> Vec<(String, Option<String>)> {
    session
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .filter_map(|(_, record)| match record {
            Record::RunStart(start) => Some((start.run_id, start.submission_id)),
            _ => None,
        })
        .collect()
}

fn staged_executor(
    fixture: &Fixture,
    steps: Vec<Vec<broca_protocol::NormalizedEvent>>,
) -> (
    Arc<Admission>,
    mpsc::UnboundedReceiver<Attempt>,
    Arc<Notify>,
    Arc<actor_tests::Hold>,
) {
    let gate = Arc::new(Notify::new());
    let model = Arc::new(actor_tests::Hold::default());
    let mut runner = actor_tests::executor(steps, Some(gate.clone()));
    runner.provider.hold = Some(model.clone());
    let (entered, attempts) = mpsc::unbounded_channel();
    let executor = Arc::new(Admission {
        runner,
        clock: fixture.clock.clone(),
        entered,
    });
    (executor, attempts, gate, model)
}

#[tokio::test(start_paused = true)]
async fn account_handoff_is_autonomous_in_plain_sessions() {
    autonomous_handoff(Cipher::None).await;
}

#[tokio::test(start_paused = true)]
async fn account_handoff_is_autonomous_in_encrypted_sessions() {
    autonomous_handoff(Cipher::XChaCha20Poly1305).await;
}

async fn autonomous_handoff(cipher: Cipher) {
    for reopen in [false, true] {
        let fixture = Fixture::new("account-handoff");
        let addr = SessionAddr(actor_tests::ADDR.into());
        let keys = actor_tests::deployment().creating(cipher);
        Session::create(
            fixture.backend,
            addr.clone(),
            actor_tests::triple(),
            &keys,
            false,
        )
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
        let (_, mut actor) = fixture.actor(vec![], &[], None, true).await;
        seed_wait(&mut actor, None).await;
        enqueue(&mut actor, FOLLOWER, false, None, false).await;
        if reopen {
            actor.session.close().await.unwrap();
            (_, actor) = fixture.actor(vec![], &[], None, true).await;
        }
        assert_eq!(actor.session.head().cipher(), cipher);

        let (executor, mut attempts, model_gate, model) = staged_executor(
            &fixture,
            vec![
                actor_tests::text_step("a1", "account"),
                actor_tests::text_step("a2", "ordinary"),
            ],
        );
        let replay = enable_replay(&mut actor, executor.clone());
        let (_unused_sender, receiver) = mpsc::unbounded_channel();
        DRAIN_REQUEST_LOADS.set(0);
        let (served, mut running) = start_actor(actor, receiver);
        idle(&mut running).await;
        // The idle timeout uses Tokio time; moving it does not make the wall-clock alarm due.
        tokio::time::advance(IDLE_TTL + Duration::from_secs(1)).await;
        tick(&fixture, FIRST_RESET - 1, &mut running).await;
        assert!(
            !served.is_finished(),
            "the wait must hold the idle actor open"
        );
        assert_eq!(replay.lists.load(Ordering::SeqCst), 0);
        assert_eq!(DRAIN_REQUEST_LOADS.get(), 0);
        assert!(attempts.try_recv().is_err());

        fixture.time(FIRST_RESET);
        let first = reached(&mut attempts, FIRST, FIRST_RESET).await;
        assert_eq!(DRAIN_REQUEST_LOADS.get(), 1);
        assert_eq!(replay.lists.load(Ordering::SeqCst), 1);
        first
            .answer
            .send(Err(refused(
                "no_route",
                json!({
                    "reason": "concurrency_full", "reset_at_ms": NEXT_RESET,
                }),
            )))
            .unwrap();
        idle(&mut running).await;
        tick(&fixture, NEXT_RESET - 1, &mut running).await;
        assert_eq!(DRAIN_REQUEST_LOADS.get(), 1);
        assert_eq!(replay.lists.load(Ordering::SeqCst), 1);
        assert!(attempts.try_recv().is_err());

        fixture.time(NEXT_RESET);
        let retry = reached(&mut attempts, FIRST, NEXT_RESET).await;
        assert_eq!(DRAIN_REQUEST_LOADS.get(), 2);
        assert_eq!(replay.lists.load(Ordering::SeqCst), 2);
        assert_eq!(model.body_len.load(Ordering::SeqCst), 0);
        assert!(executor.runner.provider.inner.calls().is_empty());
        retry.answer.send(Ok(())).unwrap();
        wait_for("first granted model call", model.reached.notified(), || {
            FIRST.into()
        })
        .await;

        // Inspect a copy of the synced bytes, without reading from or waking the actor.
        let synced = Session::load(
            fixture.backend.power_loss(),
            addr,
            &actor_tests::triple(),
            &keys,
        )
        .await
        .unwrap();
        assert_eq!(
            stored_starts(&synced).await,
            [("first".into(), Some(FIRST.into()))]
        );
        assert_eq!(synced.operations().queue.len(), 1);
        assert_eq!(synced.operations().queue[0].submission_id, FOLLOWER);
        let start = synced
            .open_log_records()
            .await
            .unwrap()
            .into_iter()
            .find_map(|(_, record)| {
                let Record::RunStart(start) = record else {
                    return None;
                };
                start.auth_selection
            })
            .expect("the grant reached durable storage before the model call");
        assert_eq!(
            start["account_decision"]["admission_id"],
            "first:0123456789abcdef"
        );
        let reset_history: Vec<_> = synced
            .open_log_records()
            .await
            .unwrap()
            .into_iter()
            .filter_map(|(_, record)| match record {
                Record::AccountWait(wait) if wait.submission_id == FIRST => Some(wait.next_ms),
                _ => None,
            })
            .collect();
        assert_eq!(reset_history, [Some(FIRST_RESET), Some(NEXT_RESET)]);
        model_gate.notify_one();

        reached(&mut attempts, FOLLOWER, NEXT_RESET)
            .await
            .answer
            .send(Ok(()))
            .unwrap();
        wait_for("ordinary model call", model.reached.notified(), || {
            FOLLOWER.into()
        })
        .await;
        model_gate.notify_one();
        let session = parked(served).await;
        assert_eq!(DRAIN_REQUEST_LOADS.get(), 3);
        assert_eq!(executor.runner.provider.inner.calls().len(), 2);
        assert_eq!(
            stored_starts(&session).await,
            [
                ("first".into(), Some(FIRST.into())),
                ("follower".into(), Some(FOLLOWER.into())),
            ]
        );
        assert!(session.operations().queue.is_empty());
        assert_eq!(
            actor_tests::texts(&session).await,
            [FIRST, "account", FOLLOWER, "ordinary"]
        );
    }
}

async fn parked(
    served: JoinHandle<Session<&'static MemoryBackend>>,
) -> Session<&'static MemoryBackend> {
    wait_for("the actor to park without an app wake", served, || {
        "no run or queued account wait should hold it open".into()
    })
    .await
    .unwrap()
}

#[tokio::test(start_paused = true)]
async fn account_handoff_leaves_ordered_and_promoted_boundary_delivery_unchanged() {
    for promote in [false, true] {
        let fixture = Fixture::new("account-handoff-boundary");
        let (_, mut actor) = fixture.actor(vec![], &[], None, false).await;
        // The tool call gives a send promoted during the first model call a later boundary.
        let (executor, mut attempts, model_gate, model) = staged_executor(
            &fixture,
            vec![
                actor_tests::read_step("a1"),
                actor_tests::text_step("a2", "after"),
            ],
        );
        let replay = enable_replay(&mut actor, executor);
        let order = (!promote).then(|| json!({"modes": ["steer", "idle_start"]}));
        seed_wait(&mut actor, order).await;
        actor.drain().await;
        assert_eq!(actor.queued_send_deadline(), Some(FIRST_RESET));
        assert!(actor.idle_holds().contains(&"queued_send_wait"));

        let interrupt = queue::queued_send(
            "sub-interrupt",
            None,
            &actor_tests::request("sub-interrupt"),
            &Default::default(),
            queue::Queued {
                delivery: Some(Delivery::Interrupt),
                ..Default::default()
            },
            None,
            &mut actor.parts,
        )
        .unwrap();
        actor
            .append_own(Record::QueuedSend(interrupt))
            .await
            .unwrap();
        let (sender, receiver) = mpsc::unbounded_channel();
        let (served, _) = start_actor(actor, receiver);
        reached(&mut attempts, "sub-interrupt", START)
            .await
            .answer
            .send(Ok(()))
            .unwrap();
        wait_for(
            "the interrupt's first model call",
            model.reached.notified(),
            || "the ordinary run did not reach its model".into(),
        )
        .await;
        if promote {
            let (reply, answer) = oneshot::channel();
            sender
                .send(LineageCmd::Promote {
                    ask: Box::new(crate::promote::Ask {
                        principal: None,
                        scope: Default::default(),
                        request: PromoteRequest::new("key-first", "promote-first"),
                    }),
                    reply,
                })
                .unwrap();
            let promoted = wait_for("promotion into the active run", answer, || FIRST.into()).await;
            assert_eq!(promoted.unwrap().unwrap(), PromoteReply::Promoted);
        }
        fixture.time(FIRST_RESET);
        model_gate.notify_one();
        wait_for(
            "the model call after delivery at the boundary",
            model.reached.notified(),
            || FIRST.into(),
        )
        .await;
        model_gate.notify_one();

        let session = parked(served).await;
        assert_eq!(
            *replay.submissions.lock().unwrap(),
            [SubmissionId("sub-interrupt".into())]
        );
        assert_eq!(
            stored_starts(&session).await,
            [("interrupt".into(), Some("sub-interrupt".into()))]
        );
        let records = session.open_log_records().await.unwrap();
        let run_start = records
            .iter()
            .find_map(|(seq, record)| matches!(record, Record::RunStart(_)).then_some(*seq))
            .unwrap();
        let first_step = records
            .iter()
            .find_map(|(seq, record)| matches!(record, Record::StepStart(_)).then_some(*seq))
            .unwrap();
        let delivered: Vec<_> = records
            .iter()
            .filter_map(|(seq, record)| match record {
                Record::Delivery(delivery) => {
                    assert!(*seq > run_start);
                    if promote {
                        assert!(*seq > first_step);
                    }
                    Some((
                        delivery.submission_id.as_str(),
                        delivery.run_id.as_str(),
                        delivery.mode.as_str(),
                    ))
                }
                _ => None,
            })
            .collect();
        assert_eq!(delivered, [(FIRST, "interrupt", "steer")]);
        assert!(session.operations().queue.is_empty());
        assert_eq!(
            actor_tests::texts(&session).await,
            ["sub-interrupt", FIRST, "after"]
        );
    }
}
