//! A queued send whose run routing refuses while it has a saved reset used: the send waits in
//! the queue, its run is asked for again at the time routing names, and every command works
//! meanwhile. Time is the injected test clock's; no test waits for real.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use broca_session_loop::parts::{MemoryParts, SharedParts};
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use serde_json::{json, Value};
use tokio::sync::Notify;

use super::tests::{
    self, bind, deployment, executor, idle, request, send, send_as, text_step, texts, triple,
    Commands, ADDR,
};
use super::*;
use crate::session_cmd::SendKey;

mod immediate_spending_tests;

/// When every test starts.
pub(super) const START: u64 = 1_000_000;

/// Refuses each run with the next scripted refusal; a run with none left runs its model.
pub(super) struct Routed {
    inner: tests::LoopExecutor,
    clock: broca_core::Clock,
    refusals: Mutex<VecDeque<Option<broca_core::RunError>>>,
    /// Every run asked for: which, and when.
    asked: Mutex<Vec<(String, u64)>>,
    pub(super) network: Arc<std::sync::atomic::AtomicBool>,
    /// While set, every run asked for gets its answer only once this is notified.
    pub(super) hold: Mutex<Option<Arc<Notify>>>,
    /// What sends ask about their model list; nothing by default.
    pub(super) list: Mutex<Option<Arc<dyn crate::executor::SendListCheck>>>,
}

/// Says whether there is a network as its test decides.
pub(super) struct Switched(pub(super) Arc<std::sync::atomic::AtomicBool>);

#[async_trait::async_trait]
impl broca_core::network::NetworkCheck for Switched {
    async fn is_there(&self, _: tokio::time::Instant) -> bool {
        self.0.load(std::sync::atomic::Ordering::SeqCst)
    }
}

impl Routed {
    /// Refuses the next runs with `refusals` instead of what is left of the script.
    pub(super) fn refuse(&self, refusals: Vec<Option<broca_core::RunError>>) {
        *self.refusals.lock().unwrap() = refusals.into();
    }

    #[cfg(debug_assertions)]
    pub(super) fn model_calls(&self) -> usize {
        self.inner.provider.inner.calls().len()
    }
}

#[async_trait::async_trait]
impl RunExecutor for Routed {
    fn network_check(&self) -> Option<Arc<dyn broca_core::network::NetworkCheck>> {
        Some(Arc::new(Switched(Arc::clone(&self.network))))
    }

    fn send_list_check(&self) -> Option<Arc<dyn crate::executor::SendListCheck>> {
        self.list.lock().unwrap().clone()
    }

    async fn execute_on_store(
        &self,
        job: StoreRunJob,
        out: mpsc::Sender<broca_core::OutputEvent>,
    ) -> StoreRunEnd {
        self.asked
            .lock()
            .unwrap()
            .push((job.req.run_id.0.clone(), self.clock.now_ms()));
        let hold = self.hold.lock().unwrap().clone();
        if let Some(hold) = hold {
            hold.notified().await;
        }
        let refusal = self.refusals.lock().unwrap().pop_front().flatten();
        match refusal {
            Some(error) => StoreRunEnd {
                parts: job.parts,
                result: Err(StoreRunError::Admission(error)),
            },
            None => {
                let mut job = job;
                super::queue_identity::tests::allow_scripted_choice(&mut job).await;
                self.inner.execute_on_store(job, out).await
            }
        }
    }
}

pub(super) fn refused(code: &str, detail: Value) -> broca_core::RunError {
    broca_core::RunError::AccountSelectionRefused(broca_core::AccountSelectionRefusal {
        routing_code: code.into(),
        retry_after_s: None,
        resets_at_ms: detail["reset_at_ms"].as_u64(),
        routing_detail: Some(Box::new(detail)),
        decision_id: None,
        class: broca_protocol::ErrorClass::Transient,
    })
}

/// Routing's answer while a saved reset is being used.
fn waits_until(at_ms: u64) -> Option<broca_core::RunError> {
    Some(refused(
        "no_route",
        json!({"reason": "concurrency_full", "reset_at_ms": at_ms, "waiting_for": "saved_reset"}),
    ))
}

pub(super) struct Fixture {
    pub(super) root: std::path::PathBuf,
    pub(super) clock: broca_core::Clock,
    pub(super) backend: &'static MemoryBackend,
    pub(super) parts: SharedParts,
    pub(super) cipher: broca_session_store::keys::Cipher,
}

pub(super) struct Serving {
    pub(super) executor: Arc<Routed>,
    pub(super) commands: Commands,
    pub(super) served: JoinHandle<Session<&'static MemoryBackend>>,
}

impl Fixture {
    pub(super) fn new(label: &str) -> Self {
        // Tests that run beside each other in one process may use one label, and the folder holds
        // the test's clock: two tests in one folder would set each other's time.
        static FIXTURES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let number = FIXTURES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let root = broca_test_support::scratch_root().join(format!(
            "saved-reset-{label}-{}-{number}",
            std::process::id()
        ));
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(
            root.join("test-clock"),
            json!({"now_ms": START}).to_string(),
        )
        .unwrap();
        Self {
            clock: broca_core::Clock::for_state_root(&root).unwrap(),
            root,
            backend: Box::leak(Box::default()),
            parts: SharedParts::new(Box::new(MemoryParts::default())),
            cipher: broca_session_store::keys::Cipher::XChaCha20Poly1305,
        }
    }

    pub(super) fn time(&self, now_ms: u64) {
        std::fs::write(
            self.root.join("test-clock"),
            json!({"now_ms": now_ms}).to_string(),
        )
        .unwrap();
        self.clock.refresh().unwrap();
    }

    /// The session's actor, not yet served; the session is created the first time.
    pub(super) async fn actor(
        &self,
        refusals: Vec<Option<broca_core::RunError>>,
        answers: &[&str],
        gate: Option<Arc<Notify>>,
        reopen: bool,
    ) -> (Arc<Routed>, StoreActor<&'static MemoryBackend>) {
        let steps = answers
            .iter()
            .map(|text| text_step(&format!("answer-{text}"), text))
            .collect();
        let executor = Arc::new(Routed {
            inner: executor(steps, gate),
            clock: self.clock.clone(),
            refusals: Mutex::new(refusals.into()),
            asked: Mutex::default(),
            network: Arc::new(true.into()),
            hold: Mutex::default(),
            list: Mutex::default(),
        });
        let addr = SessionAddr(ADDR.into());
        let session = if reopen {
            Session::load(self.backend, addr, &triple(), &deployment())
                .await
                .unwrap()
        } else {
            Session::create(
                self.backend,
                addr,
                triple(),
                &deployment().creating(self.cipher),
                false,
            )
            .await
            .unwrap()
        };
        let backend = self.backend;
        let actor = StoreActor::new(
            bind(),
            session,
            executor.clone(),
            Box::new(self.parts.clone()),
        )
        .with_readers(Arc::new(move || backend))
        .with_retention_clock(self.clock.clone());
        (executor, actor)
    }

    pub(super) async fn serve(
        &self,
        refusals: Vec<Option<broca_core::RunError>>,
        answers: &[&str],
        gate: Option<Arc<Notify>>,
        reopen: bool,
    ) -> Serving {
        let (executor, actor) = self.actor(refusals, answers, gate, reopen).await;
        let (sender, receiver) = mpsc::unbounded_channel();
        Serving {
            executor,
            commands: Commands::over(sender, self.backend),
            served: tokio::spawn(actor.serve(receiver)),
        }
    }

    pub(super) async fn new_session(
        label: &str,
        refusals: Vec<Option<broca_core::RunError>>,
        answers: &[&str],
    ) -> (Self, Serving) {
        let fixture = Self::new(label);
        let serving = fixture.serve(refusals, answers, None, false).await;
        (fixture, serving)
    }
}

impl Serving {
    pub(super) fn asked(&self) -> Vec<(String, u64)> {
        self.executor.asked.lock().unwrap().clone()
    }

    pub(super) fn asked_runs(&self) -> Vec<String> {
        self.asked().into_iter().map(|(run, _)| run).collect()
    }

    /// Waits until `count` runs were asked for and the refused ones were taken back.
    pub(super) async fn until_asked(&self, count: usize) {
        broca_test_support::wait_until("the run is asked for", || async {
            let asked = self.asked();
            if asked.len() >= count {
                Ok(())
            } else {
                Err(format!("{asked:?}"))
            }
        })
        .await;
        idle(&self.commands).await;
        assert_eq!(self.asked().len(), count, "{:?}", self.asked());
    }

    /// Lets the actor act on whatever is due, and checks that no run was asked for.
    pub(super) async fn stays_asked(&self, count: usize) {
        for _ in 0..20 {
            tests::status(&self.commands).await;
            tokio::task::yield_now().await;
        }
        assert_eq!(self.asked().len(), count, "{:?}", self.asked());
    }

    /// An ordered send that may start a run on an idle session, as an agent's message is sent.
    pub(super) async fn order(&self, run_id: &str, text: &str, order: Value) -> SendOutcome {
        self.send(run_id, text, Some(order)).await
    }

    async fn send(&self, run_id: &str, text: &str, order: Option<Value>) -> SendOutcome {
        let key = SendKey::SendId(format!("key-{run_id}"));
        let request = self.commands.caller().shape(run_id, &key, request(text));
        let (reply, answer) = oneshot::channel();
        self.commands
            .send(LineageCmd::Send {
                send: crate::session_cmd::ActorSend {
                    opening_agent_id: None,
                    list_wait: Default::default(),
                    session_class: None,
                    retention: None,
                    stop_sequences_named: false,
                    conversation_key: None,
                    title: None,
                    run_id: Some(RunId(run_id.into())),
                    request: Box::new(request),
                    kind: RunKind::FreshOrResume,
                    key,
                    skip_materialization: false,
                    delivery: broca_protocol::Delivery::Queue,
                    plan: None,
                    order: order.map(|order| Box::new(serde_json::from_value(order).unwrap())),
                },
                reply,
            })
            .unwrap();
        answer.await.unwrap()
    }

    pub(super) async fn message(&self, run_id: &str, text: &str) -> SendOutcome {
        self.order(run_id, text, json!({"modes": ["idle_start"]}))
            .await
    }

    pub(super) async fn retract(&self, run_id: &str) -> RetractOutcome {
        let (reply, answer) = oneshot::channel();
        self.commands
            .send(LineageCmd::Retract {
                submission_id: broca_protocol::SubmissionId(format!("sub-{run_id}")),
                reply,
            })
            .unwrap();
        answer.await.unwrap()
    }

    /// What `session.send_status` answers.
    pub(super) async fn send_status(&self, run_id: &str) -> Value {
        use crate::store_reads::{StoreReadOutcome, StoreReadReply, StoreReadRequest};
        let (reply, answer) = oneshot::channel();
        self.commands
            .send(LineageCmd::StoreRead {
                request: Box::new(StoreReadRequest::SendStatus {
                    assigned: Some(RunId(run_id.into())),
                    send_id: format!("key-{run_id}"),
                    principal: None,
                    include_replaced: false,
                    recheck_access: false,
                }),
                reply,
            })
            .unwrap();
        let StoreReadOutcome::Served(reply) = answer.await.unwrap() else {
            panic!("the actor holds the whole session");
        };
        let StoreReadReply::SendStatus(status) = *reply else {
            panic!("another read was answered");
        };
        serde_json::to_value(status.unwrap()).unwrap()
    }

    pub(super) async fn close(self) -> Session<&'static MemoryBackend> {
        idle(&self.commands).await;
        drop(self.commands);
        self.served.await.unwrap()
    }
}

pub(super) fn is_pending(outcome: &SendOutcome, run_id: &str) {
    assert!(
        matches!(outcome, SendOutcome::Pending { submission_id, .. }
            if submission_id.0 == format!("sub-{run_id}")),
        "{outcome:?}"
    );
}

/// Every run the session's records start, in order, and every send they take back or end.
pub(super) async fn started_and_ended(
    session: &Session<&'static MemoryBackend>,
) -> (Vec<String>, Vec<Retraction>) {
    let mut started = Vec::new();
    let mut ended = Vec::new();
    for (_, record) in session.open_log_records().await.unwrap() {
        match record {
            Record::RunStart(start) => started.push(start.run_id),
            Record::Retraction(retraction) => ended.push(retraction),
            _ => {}
        }
    }
    (started, ended)
}

#[tokio::test]
async fn a_queued_send_waits_for_a_saved_reset_and_its_run_starts_once() {
    let (fixture, serving) = Fixture::new_session(
        "plain",
        vec![waits_until(START + 5_000), waits_until(START + 10_000)],
        &["hello"],
    )
    .await;
    is_pending(&serving.message("m1", "first").await, "m1");
    serving.until_asked(1).await;
    assert_eq!(serving.send_status("m1").await["state"], "pending");
    fixture.time(START + 4_999);
    serving.stays_asked(1).await;
    fixture.time(START + 5_000);
    serving.until_asked(2).await;
    assert_eq!(serving.send_status("m1").await["state"], "pending");
    fixture.time(START + 10_000);
    serving.until_asked(3).await;
    assert_eq!(
        serving.asked(),
        [
            ("m1".to_owned(), START),
            ("m1".to_owned(), START + 5_000),
            ("m1".to_owned(), START + 10_000)
        ]
    );
    let session = serving.close().await;
    assert_eq!(texts(&session).await, ["first", "hello"]);
    let (started, ended) = started_and_ended(&session).await;
    assert_eq!(started, ["m1"]);
    assert_eq!(ended, []);
    assert!(session.operations().queue.is_empty());
}

#[tokio::test]
async fn a_plain_send_queued_behind_a_run_waits_too() {
    let fixture = Fixture::new("behind-a-run");
    let gate = Arc::new(Notify::new());
    let serving = fixture
        .serve(
            vec![None, waits_until(START + 5_000)],
            &["one", "two"],
            Some(gate.clone()),
            false,
        )
        .await;
    assert!(matches!(
        send(&serving.commands, "r1", "first").await,
        SendOutcome::Active { .. }
    ));
    is_pending(&send(&serving.commands, "r2", "second").await, "r2");
    gate.notify_one();
    serving.until_asked(2).await;
    gate.notify_one();
    fixture.time(START + 5_000);
    serving.until_asked(3).await;
    let session = serving.close().await;
    assert_eq!(texts(&session).await, ["first", "one", "second", "two"]);
}

#[tokio::test]
async fn the_refusal_after_ninety_seconds_ends_the_send_and_the_next_one_runs() {
    let mut refusals: Vec<_> = (0..=18)
        .map(|step| waits_until(START + (step + 1) * 5_000))
        .collect();
    refusals.push(None);
    let (fixture, serving) = Fixture::new_session("bound", refusals, &["next done"]).await;
    is_pending(&serving.message("m1", "first").await, "m1");
    is_pending(&serving.message("m2", "next").await, "m2");
    for step in 1..18 {
        serving.until_asked(step as usize).await;
        fixture.time(START + step * 5_000);
    }
    // 85 seconds after the first refusal it still waits.
    serving.until_asked(18).await;
    assert_eq!(serving.send_status("m1").await["state"], "pending");
    fixture.time(START + 90_000);
    serving.until_asked(20).await;
    assert_eq!(serving.asked()[18], ("m1".to_owned(), START + 90_000));
    assert_eq!(serving.asked()[19], ("m2".to_owned(), START + 90_000));
    let session = serving.close().await;
    let (started, ended) = started_and_ended(&session).await;
    assert_eq!(started, ["m2"]);
    assert_eq!(ended.len(), 1);
    assert_eq!(ended[0].submission_id, "sub-m1");
    let failure = serde_json::to_value(ended[0].failure.as_ref().unwrap()).unwrap();
    assert_eq!(
        failure["error"]["detail"]["routing_detail"]["waiting_for"],
        "saved_reset"
    );
    assert_eq!(failure["error"]["resets_at_ms"], START + 95_000);
}

#[tokio::test]
async fn a_time_in_the_past_waits_a_second_and_one_far_ahead_fifteen() {
    let (fixture, serving) = Fixture::new_session(
        "bounds",
        vec![waits_until(START - 60_000), waits_until(START + 3_600_000)],
        &["hello"],
    )
    .await;
    is_pending(&serving.message("m1", "first").await, "m1");
    fixture.time(START + 999);
    serving.stays_asked(1).await;
    fixture.time(START + 1_000);
    serving.until_asked(2).await;
    fixture.time(START + 15_999);
    serving.stays_asked(2).await;
    fixture.time(START + 16_000);
    serving.until_asked(3).await;
    assert_eq!(texts(&serving.close().await).await, ["first", "hello"]);
}

#[tokio::test]
async fn every_other_refusal_ends_the_queued_send_at_once() {
    for (label, code, detail) in [
        (
            "other-value",
            "no_route",
            json!({"reason": "concurrency_full", "reset_at_ms": START + 5_000, "waiting_for": "a_place"}),
        ),
        (
            "full-place",
            "no_route",
            json!({"reason": "concurrency_full", "reset_at_ms": START + 5_000}),
        ),
        (
            "no-time",
            "no_route",
            json!({"reason": "concurrency_full", "waiting_for": "saved_reset"}),
        ),
        (
            "other-code",
            "account_pool_exhausted",
            json!({"reason": "concurrency_full", "reset_at_ms": START + 5_000, "waiting_for": "saved_reset"}),
        ),
    ] {
        let (fixture, serving) =
            Fixture::new_session(label, vec![Some(refused(code, detail))], &["hello"]).await;
        is_pending(&serving.message("m1", "first").await, "m1");
        serving.until_asked(1).await;
        fixture.time(START + 60_000);
        serving.stays_asked(1).await;
        let session = serving.close().await;
        let (started, ended) = started_and_ended(&session).await;
        assert_eq!(started, [] as [&str; 0], "{label}");
        assert_eq!(ended.len(), 1, "{label}");
        assert!(ended[0].failure.is_some(), "{label}");
    }
}

#[tokio::test]
async fn a_direct_send_is_refused_with_routings_time() {
    let (fixture, serving) =
        Fixture::new_session("direct", vec![waits_until(START + 5_000)], &["hello"]).await;
    let outcome = send(&serving.commands, "r1", "first").await;
    let SendOutcome::AccountSelectionRefused(refusal) = outcome else {
        panic!("{outcome:?}");
    };
    assert_eq!(refusal.resets_at_ms, Some(START + 5_000));
    fixture.time(START + 60_000);
    serving.stays_asked(1).await;
    let session = serving.close().await;
    assert!(session.operations().queue.is_empty());
    assert_eq!(started_and_ended(&session).await, (vec![], vec![]));
}

/// Later sends queue behind the waiting one, a retry of it included, and none of them has a run
/// asked for early.
#[tokio::test]
async fn later_sends_run_after_the_waiting_one_in_their_order() {
    let (fixture, serving) = Fixture::new_session(
        "order",
        vec![waits_until(START + 5_000)],
        &["one", "two", "three"],
    )
    .await;
    is_pending(&serving.message("m1", "first").await, "m1");
    is_pending(&send(&serving.commands, "r2", "second").await, "r2");
    is_pending(&serving.message("m3", "third").await, "m3");
    is_pending(&serving.message("m1", "first").await, "m1");
    serving.stays_asked(1).await;
    fixture.time(START + 5_000);
    serving.until_asked(4).await;
    assert_eq!(serving.asked_runs(), ["m1", "m1", "r2", "m3"]);
    assert_eq!(
        texts(&serving.close().await).await,
        ["first", "one", "second", "two", "third", "three"]
    );
}

#[tokio::test]
async fn taking_the_waiting_send_back_ends_the_wait_and_starts_the_next_one() {
    let (_fixture, serving) =
        Fixture::new_session("retract", vec![waits_until(START + 5_000)], &["two"]).await;
    is_pending(&serving.message("m1", "first").await, "m1");
    is_pending(&serving.message("m2", "second").await, "m2");
    serving.stays_asked(1).await;
    assert_eq!(serving.retract("m1").await, RetractOutcome::Retracted);
    // The clock hasn't moved: the next send doesn't wait for the first one's time.
    serving.until_asked(2).await;
    assert_eq!(serving.asked_runs(), ["m1", "m2"]);
    let session = serving.close().await;
    assert_eq!(started_and_ended(&session).await.0, ["m2"]);
    assert_eq!(texts(&session).await, ["second", "two"]);
}

#[tokio::test]
async fn a_send_taken_back_while_it_waits_alone_never_runs() {
    let (fixture, serving) =
        Fixture::new_session("retract-alone", vec![waits_until(START + 5_000)], &["one"]).await;
    is_pending(&serving.message("m1", "first").await, "m1");
    assert_eq!(serving.retract("m1").await, RetractOutcome::Retracted);
    assert_eq!(serving.retract("m1").await, RetractOutcome::NotPending);
    fixture.time(START + 60_000);
    serving.stays_asked(1).await;
    assert_eq!(started_and_ended(&serving.close().await).await.0.len(), 0);
}

/// `run.cancel` names a run, and the waiting send has none yet, as for every queued send: it
/// answers `not_active`, writes nothing, and the send is taken back with `session.retract`.
#[tokio::test]
async fn a_stop_during_the_wait_finds_no_run_and_leaves_the_send_waiting() {
    let (fixture, serving) =
        Fixture::new_session("stop", vec![waits_until(START + 5_000)], &["one"]).await;
    is_pending(&serving.message("m1", "first").await, "m1");
    let (reply, answer) = oneshot::channel();
    serving
        .commands
        .send(LineageCmd::Cancel {
            run_id: RunId("m1".into()),
            at: broca_records::record::RunCancelAt::Now,
            reply,
        })
        .unwrap();
    assert_eq!(answer.await.unwrap(), CancelOutcome::NotActive);
    assert_eq!(serving.send_status("m1").await["state"], "pending");
    fixture.time(START + 5_000);
    serving.until_asked(2).await;
    assert_eq!(texts(&serving.close().await).await, ["first", "one"]);
}

#[tokio::test]
async fn an_interrupting_send_runs_at_once_and_the_waiting_one_after_it() {
    let (_fixture, serving) = Fixture::new_session(
        "interrupt",
        vec![waits_until(START + 5_000), None, None],
        &["now done", "one"],
    )
    .await;
    is_pending(&serving.message("m1", "first").await, "m1");
    let outcome = send_as(
        &serving.commands,
        "r2",
        request("now"),
        SendKey::Minted,
        broca_protocol::Delivery::Interrupt,
    )
    .await;
    is_pending(&outcome, "r2");
    serving.until_asked(3).await;
    assert_eq!(serving.asked_runs(), ["m1", "r2", "m1"]);
    assert_eq!(
        texts(&serving.close().await).await,
        ["now", "now done", "first", "one"]
    );
}

/// The ninety seconds belong to one send. The next one, refused after the first was taken back
/// or while an interrupt goes ahead of it, has its own.
#[tokio::test]
async fn each_waiting_send_has_its_own_ninety_seconds() {
    for interrupts in [false, true] {
        let (fixture, serving) = Fixture::new_session(
            &format!("own-bound-{interrupts}"),
            vec![
                waits_until(START + 15_000),
                waits_until(START + 94_000),
                waits_until(START + 94_000),
                waits_until(START + 99_000),
            ],
            &["two", "one"],
        )
        .await;
        is_pending(&serving.message("m1", "first").await, "m1");
        fixture.time(START + 89_000);
        serving.until_asked(2).await;
        if interrupts {
            let outcome = send_as(
                &serving.commands,
                "m2",
                request("second"),
                SendKey::Minted,
                broca_protocol::Delivery::Interrupt,
            )
            .await;
            is_pending(&outcome, "m2");
        } else {
            is_pending(&serving.message("m2", "second").await, "m2");
            assert_eq!(serving.retract("m1").await, RetractOutcome::Retracted);
        }
        serving.until_asked(3).await;
        // Ninety-four seconds after the first send's refusal, five after the second one's.
        fixture.time(START + 94_000);
        serving.until_asked(4).await;
        fixture.time(START + 99_000);
        let mut asked = vec!["m1", "m1", "m2", "m2", "m2"];
        if interrupts {
            asked.push("m1");
        }
        serving.until_asked(asked.len()).await;
        assert_eq!(serving.asked_runs(), asked);
        let (started, ended) = started_and_ended(&serving.close().await).await;
        assert_eq!(started, &asked[4..]);
        assert!(ended.iter().all(|end| end.failure.is_none()), "{ended:?}");
    }
}

#[tokio::test]
async fn a_waiting_send_superseded_by_a_newer_one_never_runs() {
    let (fixture, serving) =
        Fixture::new_session("superseded", vec![waits_until(START + 5_000)], &["two"]).await;
    let order = json!({"modes": ["idle_start"], "dedupe_key": "state"});
    is_pending(&serving.order("m1", "old", order.clone()).await, "m1");
    let outcome = serving.order("m2", "new", order).await;
    assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
    serving.until_asked(2).await;
    fixture.time(START + 60_000);
    serving.stays_asked(2).await;
    assert_eq!(serving.asked_runs(), ["m1", "m2"]);
    let session = serving.close().await;
    assert_eq!(started_and_ended(&session).await.0, ["m2"]);
    assert_eq!(texts(&session).await, ["new", "two"]);
}

/// The queue reads a send's expiry from the real clock, so this writes the record that its
/// check writes for a send whose time has passed.
#[tokio::test]
async fn a_waiting_send_that_expired_is_not_asked_for_again() {
    let fixture = Fixture::new("expired");
    let (executor, mut actor) = fixture
        .actor(vec![waits_until(START + 5_000)], &["two"], None, false)
        .await;
    let mut serving_actor = Direct {
        executor,
        actor: &mut actor,
    };
    serving_actor.message("m1", "first").await;
    serving_actor.message("m2", "second").await;
    assert_eq!(serving_actor.asked(), ["m1"]);
    let expired = Record::SendEnded(broca_session_store::record::SendEnded {
        submission_id: "sub-m1".into(),
        reason: Some(json!("expired")),
    });
    serving_actor.actor.append_own(expired).await.unwrap();
    serving_actor.actor.settle_queued_send_wait().await;
    serving_actor.actor.run_to_end().await;
    assert_eq!(serving_actor.asked(), ["m1", "m2"]);
}

/// Once a write has failed, the session takes no more, not even the end of an expired send, and
/// every drain stops there. The waiting send's time is past, so without a new one the actor
/// would wake again at once, for ever.
#[tokio::test]
async fn a_drain_that_starts_nothing_puts_the_next_try_off() {
    let fixture = Fixture::new("no-spin");
    let (executor, mut actor) = fixture
        .actor(vec![waits_until(START + 5_000)], &[], None, false)
        .await;
    let mut direct = Direct {
        executor,
        actor: &mut actor,
    };
    direct.message("m1", "first").await;
    // Sends whose expiry has passed, made from the first one's records.
    let queued = direct.actor.session.open_log_records().await.unwrap();
    let expired = |submission: &str| -> Vec<Record> {
        let mut records = Vec::new();
        for (_, record) in &queued {
            let mut record = record.clone();
            match &mut record {
                Record::QueuedSend(send) => send.submission_id = submission.into(),
                Record::DeliveryOrdered(ordered) => {
                    ordered.submission_id = submission.into();
                    ordered.order["expires_at_ms"] = json!(1);
                }
                _ => continue,
            }
            records.push(record);
        }
        assert_eq!(records.len(), 2);
        records
    };
    Writer::append(&mut direct.actor.durable(), &expired("sub-m2"), true)
        .await
        .unwrap();
    fixture.backend.crash_after(Some(0));
    Writer::append(&mut direct.actor.durable(), &expired("sub-m3"), true)
        .await
        .unwrap_err();
    assert!(direct.actor.session.poisoned());
    for tried in [START + 5_000, START + 20_000] {
        assert_eq!(direct.actor.queued_send_deadline(), Some(tried));
        fixture.time(tried);
        direct.actor.wake_queued_send().await;
        direct.actor.settle_queued_send_wait().await;
        assert!(direct.actor.run.is_none());
        assert_eq!(direct.asked(), ["m1"]);
    }
    assert_eq!(direct.actor.queued_send_deadline(), Some(START + 35_000));
}

/// An actor driven command by command, for what only the actor itself shows.
pub(super) struct Direct<'a> {
    pub(super) executor: Arc<Routed>,
    pub(super) actor: &'a mut StoreActor<&'static MemoryBackend>,
}

impl Direct<'_> {
    pub(super) fn asked(&self) -> Vec<String> {
        let asked = self.executor.asked.lock().unwrap();
        asked.iter().map(|(run, _)| run.clone()).collect()
    }

    pub(super) async fn message(&mut self, run_id: &str, text: &str) {
        let mut request = request(text);
        if self.actor.session.next_seq() > 1 && !self.asked().is_empty() {
            request.tools = None;
        }
        let (reply, answer) = oneshot::channel();
        self.actor
            .handle(LineageCmd::Send {
                send: crate::session_cmd::ActorSend {
                    opening_agent_id: None,
                    list_wait: Default::default(),
                    session_class: None,
                    retention: None,
                    stop_sequences_named: false,
                    conversation_key: None,
                    title: None,
                    run_id: Some(RunId(run_id.into())),
                    request: Box::new(request),
                    kind: RunKind::FreshOrResume,
                    key: SendKey::Minted,
                    skip_materialization: false,
                    delivery: broca_protocol::Delivery::Queue,
                    plan: None,
                    order: Some(Box::new(
                        serde_json::from_value(json!({"modes": ["idle_start"]})).unwrap(),
                    )),
                },
                reply,
            })
            .await;
        self.actor.run_to_end().await;
        is_pending(&answer.await.unwrap(), run_id);
    }
}

#[tokio::test]
async fn a_waiting_session_is_not_closed_as_idle() {
    let fixture = Fixture::new("holds-open");
    let (executor, mut actor) = fixture
        .actor(vec![waits_until(START + 5_000)], &["one"], None, false)
        .await;
    let mut direct = Direct {
        executor,
        actor: &mut actor,
    };
    direct.message("m1", "first").await;
    assert!(direct.actor.idle_holds().contains(&"queued_send_wait"));
    let long = std::time::Duration::from_secs(3_600);
    assert!(direct.actor.at_idle_deadline(long).await.is_none());
    // Once the run started, the wait holds nothing any more.
    fixture.time(START + 5_000);
    direct.actor.wake_queued_send().await;
    direct.actor.run_to_end().await;
    direct.actor.settle_queued_send_wait().await;
    assert_eq!(direct.asked(), ["m1", "m1"]);
    assert!(direct.actor.idle_holds().is_empty());
    assert!(direct.actor.at_idle_deadline(long).await.is_some());
}

/// A module that drains before a restart leaves the waiting send queued, also when its time
/// comes while the timer already runs.
#[tokio::test]
async fn a_draining_module_leaves_the_waiting_send_for_the_restart() {
    let fixture = Fixture::new("draining");
    let (executor, mut actor) = fixture
        .actor(vec![waits_until(START + 5_000)], &["one"], None, false)
        .await;
    let opener = crate::opener::DefaultOpener::new(
        Arc::new(broca_core::FileLeaseStore::new(fixture.root.join("leases"))),
        executor.clone(),
        Arc::new(crate::store_open::StoreSlot::awaiting_key(
            std::path::Path::new("/nonexistent-broca-test-store"),
            1,
        )),
    );
    let registry = crate::registry::LineageRegistry::new(Arc::new(opener));
    actor.registry = Some(registry.handle());
    let mut direct = Direct {
        executor,
        actor: &mut actor,
    };
    direct.message("m1", "first").await;
    registry.begin_accepting_drain(u64::MAX);
    assert_eq!(direct.actor.queued_send_deadline(), None);
    fixture.time(START + 5_000);
    direct.actor.wake_queued_send().await;
    assert_eq!(direct.asked(), ["m1"]);
    assert_eq!(direct.actor.session.operations().queue.len(), 1);
}

/// A module that stops starts no run for the waiting send.
#[tokio::test]
async fn a_stopping_module_does_not_ask_again() {
    let fixture = Fixture::new("stopping");
    let (executor, mut actor) = fixture
        .actor(vec![waits_until(START + 5_000)], &["one"], None, false)
        .await;
    let mut direct = Direct {
        executor,
        actor: &mut actor,
    };
    direct.message("m1", "first").await;
    assert_eq!(direct.actor.queued_send_deadline(), Some(START + 5_000));
    direct.actor.stop_for_shutdown().await;
    assert_eq!(direct.actor.queued_send_deadline(), None);
    fixture.time(START + 5_000);
    direct.actor.wake_queued_send().await;
    assert_eq!(direct.asked(), ["m1"]);
    assert_eq!(direct.actor.session.operations().queue.len(), 1);
}

/// Nothing about the wait is stored. The reopened session asks by itself, waits again, and
/// starts the turn once.
#[tokio::test]
async fn a_restart_during_the_wait_starts_the_turn_once() {
    let (fixture, serving) =
        Fixture::new_session("restart", vec![waits_until(START + 5_000)], &[]).await;
    is_pending(&serving.message("m1", "first").await, "m1");
    drop(serving.close().await);
    fixture.time(START + 2_000);
    let serving = fixture
        .serve(vec![waits_until(START + 7_000)], &["one"], None, true)
        .await;
    serving.until_asked(1).await;
    assert_eq!(serving.send_status("m1").await["state"], "pending");
    fixture.time(START + 7_000);
    serving.until_asked(2).await;
    let session = serving.close().await;
    assert_eq!(
        started_and_ended(&session).await,
        (vec!["m1".into()], vec![])
    );
    assert_eq!(texts(&session).await, ["first", "one"]);
}
