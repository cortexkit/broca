use super::queued_unreadable_tests::Interrupted;
use super::tests::{
    auth_failure, bind, deployment, idle, request, text_step, triple, Commands, ADDR,
};
use super::*;
use crate::session_cmd::SendKey;
use broca_core::provider::Provider;
use broca_core::{OutputEvent, RunError, StubProvider, StubToolPlane};
use broca_session_loop::account_move::{AccountContinue, Answer, Move, Wall};
use broca_session_loop::parts::{MemoryParts, SharedParts};
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use tokio::sync::Notify;

enum RoutingReply {
    Hold(Option<u64>),
    Refuse,
    Move,
}

struct ScriptedExecutor {
    clock: broca_core::clock::Clock,
    replies: std::sync::Mutex<VecDeque<RoutingReply>>,
    asks: AtomicUsize,
    admissions: AtomicUsize,
    fail_admission: AtomicBool,
    fail_after_move: AtomicBool,
    reached_model: Arc<Notify>,
    release_failure: Arc<Notify>,
    /// While set, each routing question waits for `ask_release` after telling `ask_entered`.
    gate_asks: AtomicBool,
    ask_entered: Arc<Notify>,
    ask_release: Arc<Notify>,
}

struct Continuation<'a> {
    executor: &'a ScriptedExecutor,
    probe: bool,
    recheck: bool,
}

fn selected(account: &str) -> broca_records::record::AuthSelection {
    serde_json::from_value(serde_json::json!({"credential_id":format!("credential-{account}"),"account_ref":account,"auth_method":"oauth",
        "account_decision":{"path":"routed","admission_id":"r1","decision_id":format!("decision-{account}"),"conversation_key":"conversation"}})).unwrap()
}

fn sign_in_error() -> broca_protocol::ProviderError {
    serde_json::from_value(serde_json::json!({"class":"auth_required","provider_code":"needs_reauth","message":"vault needs sign-in"})).unwrap()
}

struct PendingModel(Arc<Notify>);
#[async_trait::async_trait]
impl Provider for PendingModel {
    async fn step(
        &self,
        _: broca_protocol::StepId,
        _: &broca_protocol::request::CallOptions,
    ) -> mpsc::Receiver<broca_protocol::NormalizedEvent> {
        self.0.notify_one();
        std::future::pending().await
    }
}

#[async_trait::async_trait]
impl AccountContinue<Box<dyn Provider>> for Continuation<'_> {
    async fn ask(&self, _: &Wall<'_>) -> Answer<Box<dyn Provider>> {
        self.executor.asks.fetch_add(1, Ordering::SeqCst);
        if self.executor.gate_asks.load(Ordering::SeqCst) {
            self.executor.ask_entered.notify_one();
            self.executor.ask_release.notified().await;
        }
        match self
            .executor
            .replies
            .lock()
            .unwrap()
            .pop_front()
            .expect("scripted continuation")
        {
            RoutingReply::Hold(until_ms) => {
                Answer::Hold(broca_protocol::error::AccountContinueAnswer {
                    routing_code: "pool_wait".into(),
                    until_ms,
                    reason: None,
                    spend_limit: None,
                })
            }
            RoutingReply::Refuse => {
                Answer::Stay(Some(broca_protocol::error::AccountContinueAnswer {
                    routing_code: "pin_unavailable".into(),
                    until_ms: None,
                    reason: None,
                    spend_limit: None,
                }))
            }
            RoutingReply::Move => Answer::Move(Box::new(Move {
                selection: selected("B"),
                account: "B".into(),
                valid_until_ms: self.executor.clock.now_ms() + 600_000,
                render: None,
                context_limit: None,
                provider: if self.executor.fail_after_move.load(Ordering::SeqCst) {
                    Box::new(PendingModel(self.executor.reached_model.clone()))
                } else {
                    Box::new(StubProvider::new(vec![text_step("answer", "done")]))
                },
            })),
        }
    }
    fn adopted(&self, _: &broca_records::record::AuthSelection) {}
    fn recheck_sign_in(&self) -> bool {
        self.recheck
    }
    fn probe_only(&self) -> bool {
        self.probe
    }
}

#[async_trait::async_trait]
impl RunExecutor for ScriptedExecutor {
    async fn execute_on_store(
        &self,
        job: StoreRunJob,
        out: mpsc::Sender<OutputEvent>,
    ) -> StoreRunEnd {
        self.admissions.fetch_add(1, Ordering::SeqCst);
        let StoreRunJob {
            mut req,
            mut control,
            mut writer,
            mut parts,
            mode,
            ..
        } = job;
        if mode != StoreRunMode::Fresh && self.fail_admission.load(Ordering::SeqCst) {
            return StoreRunEnd {
                parts,
                result: Err(StoreRunError::Admission(RunError::CredentialsUnavailable)),
            };
        }
        let first_run = req.run_id.0 == "r1";
        if mode == StoreRunMode::Fresh && first_run {
            control.auth_selection = Some(selected("A"));
        }
        let provider: Box<dyn Provider> = Box::new(StubProvider::new(if first_run {
            vec![auth_failure()]
        } else {
            vec![text_step("queued-answer", "done")]
        }));
        let tools = StubToolPlane::new().with_canned_text("read", "one item");
        let now = || self.clock.now_ms();
        let continuation = Continuation {
            executor: self,
            probe: matches!(mode, StoreRunMode::ProbeSignIn { .. }),
            recheck: matches!(
                mode,
                StoreRunMode::ProbeSignIn { .. } | StoreRunMode::RecheckSignIn
            ),
        };
        let result = async {
            let admission = if mode == StoreRunMode::Fresh {
                Some(broca_session_loop::admit::admission(&mut req, &control, &provider, writer.operations(), Some(now())).map_err(StoreRunError::Admission)?)
            } else { None };
            let seams = broca_session_loop::Seams {
ordered: None,
                steer_yields: None,
                provider:&provider, tools:&tools, bind:req.session.clone(), out:Some(&out), cancel:control.cancel.clone().unwrap_or_default(), stop:Default::default(),
                held:None, approval:&broca_core::AllowAll, hook_plane:None, now_ms:&now, session_address:None, compaction_plane:None,
                compaction_session:None, compaction_changes:false, keep_warm:None, account_reports:None, max_same_account_wait:Default::default(),
                accepting_drain: None,
                auth_selection:None, step_progress:None, model_call_ready:None,
                shutdown_seal: None,
                pause_for_auth_at_start:first_run.then(sign_in_error), account_continue:first_run.then_some(&continuation),
            };
            if let Some(admission) = admission {
                broca_session_loop::run(&mut writer, parts.as_mut(), admission, &seams).await.map_err(StoreRunError::Loop)
            } else {
                let resumed = broca_session_loop::resume(&mut writer, parts.as_ref(), &seams);
                tokio::pin!(resumed);
                tokio::select! {
                    result = &mut resumed => result.map_err(StoreRunError::Loop),
                    () = self.release_failure.notified(), if self.fail_after_move.load(Ordering::SeqCst) =>
                        Err(StoreRunError::Loop(broca_session_loop::LoopError::Parts("injected read failure after durable pause lift".into()))),
                }
            }
        }.await;
        StoreRunEnd { parts, result }
    }
}

struct Fixture {
    actor: StoreActor<&'static MemoryBackend>,
    executor: Arc<ScriptedExecutor>,
    root: std::path::PathBuf,
    backend: &'static MemoryBackend,
    parts: SharedParts,
}

impl Fixture {
    async fn new(label: &str, replies: Vec<RoutingReply>) -> Self {
        let root = broca_test_support::scratch_root()
            .join(format!("sign-in-clock-{label}-{}", std::process::id()));
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(root.join("test-clock"), br#"{"now_ms":1000}"#).unwrap();
        let clock = broca_core::clock::Clock::for_state_root(&root).unwrap();
        let executor = Arc::new(ScriptedExecutor {
            clock: clock.clone(),
            replies: std::sync::Mutex::new(replies.into()),
            asks: AtomicUsize::new(0),
            admissions: AtomicUsize::new(0),
            fail_admission: AtomicBool::new(false),
            fail_after_move: AtomicBool::new(false),
            reached_model: Arc::default(),
            release_failure: Arc::default(),
            gate_asks: AtomicBool::new(false),
            ask_entered: Arc::default(),
            ask_release: Arc::default(),
        });
        let backend: &'static MemoryBackend = Box::leak(Box::default());
        let parts = SharedParts::new(Box::new(MemoryParts::default()));
        let session = Session::create(
            backend,
            SessionAddr(ADDR.into()),
            triple(),
            &deployment(),
            false,
        )
        .await
        .unwrap();
        let actor = StoreActor::new(bind(), session, executor.clone(), Box::new(parts.clone()))
            .with_retention_clock(clock);
        Self {
            actor,
            executor,
            root,
            backend,
            parts,
        }
    }
    fn time(&self, now: u64) {
        std::fs::write(
            self.root.join("test-clock"),
            serde_json::to_vec(&serde_json::json!({"now_ms":now})).unwrap(),
        )
        .unwrap();
        self.executor.clock.refresh().unwrap();
    }
    async fn check(&mut self) {
        let answer = self.begin().await;
        self.actor.run_current_to_end().await;
        answer.await.unwrap();
    }
    /// Sends the first message, or its retry, and leaves its run to be served.
    async fn begin(&mut self) -> oneshot::Receiver<SendOutcome> {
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
                    run_id: Some(RunId("r1".into())),
                    request: Box::new(request("first")),
                    kind: RunKind::FreshOrResume,
                    key: SendKey::RunId,
                    skip_materialization: false,
                    delivery: broca_protocol::Delivery::Queue,
                    plan: None,
                    order: None,
                },
                reply,
            })
            .await;
        answer
    }
    async fn wake(&mut self) {
        let timer = self
            .actor
            .account_limit_timer
            .clone()
            .expect("timed hold is armed");
        self.actor.wake_account_limit(timer).await.unwrap();
        self.actor.run_current_to_end().await;
    }
    fn next(&self) -> u64 {
        self.actor
            .account_limit_timer
            .as_ref()
            .unwrap()
            .resume_not_before_ms
    }
}

#[tokio::test]
async fn timed_holds_use_the_later_of_the_router_time_and_thirty_second_floor() {
    for (until, expected) in [(2_000, 31_000), (90_000, 90_000)] {
        let mut fixture = Fixture::new(
            &format!("timed-floor-{until}"),
            vec![RoutingReply::Hold(Some(until)), RoutingReply::Move],
        )
        .await;
        fixture.check().await;
        assert_eq!(fixture.executor.asks.load(Ordering::SeqCst), 1);
        assert_eq!(
            fixture.next(),
            expected,
            "the answer was received at 1000 ms"
        );
        fixture.time(expected - 1);
        fixture.wake().await;
        assert_eq!(fixture.executor.asks.load(Ordering::SeqCst), 1);
        fixture.time(expected);
        fixture.wake().await;
        assert_eq!(fixture.executor.asks.load(Ordering::SeqCst), 2);
        assert_eq!(
            fixture
                .actor
                .session
                .operations()
                .run
                .as_ref()
                .unwrap()
                .finished,
            Some(broca_protocol::RunFinishReason::Completed)
        );
    }
}

impl Fixture {
    fn assert_moved(&self, label: &str) {
        assert_eq!(self.executor.asks.load(Ordering::SeqCst), 2, "{label}");
        let run = self.actor.session.operations().run.as_ref().unwrap();
        assert_eq!(
            run.finished,
            Some(broca_protocol::RunFinishReason::Completed),
            "{label}"
        );
    }
}

/// Routing said when to ask it again about a turn that waits for a sign-in, and the turn can't be read
/// at that time. It is asked at the next try.
#[tokio::test]
async fn a_timed_hold_whose_turn_cannot_be_read_for_a_moment_is_tried_again() {
    let replies = vec![RoutingReply::Hold(Some(2_000)), RoutingReply::Move];
    let mut fixture = Fixture::new("unreadable-hold", replies).await;
    fixture.check().await;
    let (parts, failing) = Interrupted::over(fixture.parts.clone());
    fixture.actor.parts = parts;
    let due = fixture.next();
    fixture.time(due);
    failing.store(true, Ordering::SeqCst);
    let timer = fixture.actor.account_limit_timer.clone().unwrap();
    let error = fixture.actor.wake_account_limit(timer).await.unwrap_err();
    assert!(error.contains("too many open files"), "{error}");
    assert!(fixture.actor.run.is_none());
    let again = fixture.next();
    assert!(again > due, "not at once");

    failing.store(false, Ordering::SeqCst);
    fixture.time(again);
    fixture.wake().await;
    fixture.assert_moved("timed hold");
}

/// A chat opens with a turn that waits for a sign-in, and the turn can't be read at that moment.
/// Routing is asked for another account once it can.
#[tokio::test]
async fn the_question_at_the_open_waits_until_the_turn_can_be_read() {
    let replies = vec![RoutingReply::Refuse, RoutingReply::Move];
    let mut fixture = Fixture::new("unreadable-open", replies).await;
    fixture.check().await;
    let Fixture {
        actor,
        executor,
        root,
        backend,
        parts,
    } = fixture;
    drop(actor);
    let session = Session::load(backend, SessionAddr(ADDR.into()), &triple(), &deployment())
        .await
        .unwrap();
    let (parts, failing) = Interrupted::over(parts);
    failing.store(true, Ordering::SeqCst);
    let actor = StoreActor::new(bind(), session, executor.clone(), Box::new(parts.clone()))
        .with_retention_clock(executor.clock.clone());
    let mut fixture = Fixture {
        actor,
        executor,
        root,
        backend,
        parts,
    };
    fixture.actor.recover().await;
    fixture.actor.probe_sign_in().await;
    assert!(fixture.actor.run.is_none());
    assert!(fixture.actor.sign_in_open_owed);

    failing.store(false, Ordering::SeqCst);
    fixture.actor.probe_sign_in().await;
    fixture.actor.run_current_to_end().await;
    fixture.assert_moved("open");
}

#[tokio::test]
async fn harness_freeze_clears_a_due_sign_in_timer_and_an_owed_probe() {
    for frozen in [true, false] {
        let mut fixture = Fixture::new(
            &format!("frozen-timed-hold-{frozen}"),
            vec![RoutingReply::Hold(Some(2_000)), RoutingReply::Move],
        )
        .await;
        fixture.check().await;
        assert_eq!(fixture.executor.asks.load(Ordering::SeqCst), 1);
        if frozen {
            fixture
                .actor
                .append_own(Record::HarnessFrozen(
                    broca_session_store::record::HarnessFrozen {
                        move_id: "move-one".into(),
                        request_key: "freeze-one".into(),
                    },
                ))
                .await
                .unwrap();
        }
        fixture.time(fixture.next());
        let before = fixture.actor.session.next_seq();
        fixture.wake().await;
        let run = fixture.actor.session.operations().run.as_ref().unwrap();
        if frozen {
            assert_eq!(run.paused, Some(broca_protocol::PauseReason::AuthRequired));
            assert_eq!(run.finished, None);
            assert!(fixture.actor.account_limit_timer.is_none());
            fixture.actor.sign_in_open_owed = true;
            fixture.actor.sign_in_open_deadline =
                Some(tokio::time::Instant::now() + std::time::Duration::from_secs(120));
            fixture.actor.probe_sign_in().await;
            assert!(fixture.actor.run.is_none(), "no probe is on its way");
            assert!(!fixture.actor.sign_in_open_owed);
            assert!(fixture.actor.sign_in_open_deadline.is_none());
            assert_eq!(fixture.actor.session.next_seq(), before);
            assert_eq!(fixture.executor.asks.load(Ordering::SeqCst), 1);
        } else {
            assert_eq!(
                run.finished,
                Some(broca_protocol::RunFinishReason::Completed)
            );
            assert_eq!(fixture.executor.asks.load(Ordering::SeqCst), 2);
        }
    }
}

#[tokio::test]
async fn an_untimed_hold_has_a_floor_but_never_schedules_a_timer() {
    let mut fixture = Fixture::new(
        "untimed-floor",
        vec![RoutingReply::Hold(None), RoutingReply::Move],
    )
    .await;
    fixture.check().await;
    assert!(fixture.actor.account_limit_timer.is_none());
    fixture.check().await;
    assert_eq!(
        fixture.executor.asks.load(Ordering::SeqCst),
        1,
        "an immediate keyed retry must not ask again"
    );
    fixture.time(30_999);
    fixture.check().await;
    assert_eq!(fixture.executor.asks.load(Ordering::SeqCst), 1);
    assert!(fixture.actor.account_limit_timer.is_none());
    fixture.time(31_000);
    assert!(
        fixture.actor.account_limit_timer.is_none(),
        "passing the floor does not make an untimed hold automatic"
    );
    fixture.check().await;
    assert_eq!(fixture.executor.asks.load(Ordering::SeqCst), 2);
    assert_eq!(
        fixture
            .actor
            .session
            .operations()
            .run
            .as_ref()
            .unwrap()
            .finished,
        Some(broca_protocol::RunFinishReason::Completed)
    );
}

#[tokio::test]
async fn failed_timed_hold_admissions_double_the_delay_up_to_ten_minutes() {
    let mut fixture = Fixture::new(
        "failed-admission-backoff",
        vec![RoutingReply::Hold(Some(2_000)), RoutingReply::Move],
    )
    .await;
    fixture.check().await;
    fixture
        .executor
        .fail_admission
        .store(true, Ordering::SeqCst);
    let schedule = [
        (31_000, 61_000),
        (61_000, 121_000),
        (121_000, 241_000),
        (241_000, 481_000),
        (481_000, 961_000),
        (961_000, 1_561_000),
        (1_561_000, 2_161_000),
    ];
    for (index, (now, expected)) in schedule.into_iter().enumerate() {
        fixture.time(now);
        fixture.wake().await;
        assert_eq!(
            fixture.executor.admissions.load(Ordering::SeqCst),
            index + 2
        );
        assert_eq!(
            fixture.executor.asks.load(Ordering::SeqCst),
            1,
            "failed admission is not an exchange"
        );
        assert_eq!(
            fixture.next(),
            expected,
            "backoff after failure {}",
            index + 1
        );
        assert_eq!(
            fixture
                .actor
                .session
                .operations()
                .run
                .as_ref()
                .unwrap()
                .paused,
            Some(broca_protocol::PauseReason::AuthRequired)
        );
    }
    fixture
        .executor
        .fail_admission
        .store(false, Ordering::SeqCst);
    fixture.time(2_161_000);
    fixture.wake().await;
    assert_eq!(fixture.executor.asks.load(Ordering::SeqCst), 2);
    assert_eq!(
        fixture
            .actor
            .session
            .operations()
            .run
            .as_ref()
            .unwrap()
            .finished,
        Some(broca_protocol::RunFinishReason::Completed)
    );
}

#[tokio::test]
async fn a_probe_loop_error_after_pause_lift_ends_the_orphan_and_drains_the_queue() {
    let mut fixture = Fixture::new(
        "post-lift-cleanup",
        vec![RoutingReply::Refuse, RoutingReply::Move],
    )
    .await;
    fixture.check().await;
    let Fixture {
        actor,
        executor,
        backend,
        parts,
        ..
    } = fixture;
    drop(actor);
    executor.fail_after_move.store(true, Ordering::SeqCst);
    let session = Session::load(backend, SessionAddr(ADDR.into()), &triple(), &deployment())
        .await
        .unwrap();
    let actor = StoreActor::new(bind(), session, executor.clone(), Box::new(parts))
        .with_retention_clock(executor.clock.clone());
    let (tx, rx) = mpsc::unbounded_channel();
    let commands = Commands::over(tx, backend);
    let task = tokio::spawn(actor.serve(rx));
    executor.reached_model.notified().await;
    let mut queued_request = request("queued");
    queued_request.tools = None;
    let queued = tests::send_with(&commands, "r2", queued_request, SendKey::Minted).await;
    assert!(matches!(queued, crate::actor::SendOutcome::Pending { .. }));
    executor.release_failure.notify_one();
    idle(&commands).await;
    drop(commands);
    let session = task.await.unwrap();
    let run = session.operations().run.as_ref().unwrap();
    assert_eq!(
        run.run_id, "r2",
        "the failed unpaused r1 must not block queued work"
    );
    assert_eq!(
        run.finished,
        Some(broca_protocol::RunFinishReason::Completed)
    );
    let records = session.open_log_records().await.unwrap();
    let resumed = records
        .iter()
        .position(|(_, record)| matches!(record, Record::Resumed(_)))
        .unwrap();
    let ended = records.iter().position(|(_, record)| matches!(record, Record::RunEnd(end) if end.run_id == "r1" && end.reason == broca_protocol::RunFinishReason::Error)).unwrap();
    assert!(resumed < ended);
}

/// The session `fixture` left paused for sign-in, opened again by a new actor over the same
/// records, which serves it on its own task and starts the probe owed at open.
async fn reopened(
    fixture: Fixture,
) -> (
    Arc<ScriptedExecutor>,
    Commands,
    tokio::task::JoinHandle<Session<&'static MemoryBackend>>,
) {
    reopened_with(fixture, None).await
}

async fn reopened_with(
    fixture: Fixture,
    seed: Option<Record>,
) -> (
    Arc<ScriptedExecutor>,
    Commands,
    tokio::task::JoinHandle<Session<&'static MemoryBackend>>,
) {
    let Fixture {
        actor,
        executor,
        backend,
        parts,
        ..
    } = fixture;
    drop(actor);
    let mut session = Session::load(backend, SessionAddr(ADDR.into()), &triple(), &deployment())
        .await
        .unwrap();
    if let Some(record) = seed {
        session.append(&[record], true).await.unwrap();
    }
    let actor = StoreActor::new(bind(), session, executor.clone(), Box::new(parts))
        .with_retention_clock(executor.clock.clone());
    let (tx, rx) = mpsc::unbounded_channel();
    let commands = Commands::over(tx, backend);
    let task = tokio::spawn(actor.serve(rx));
    (executor, commands, task)
}

mod harness_freeze;
mod stop_all;

/// A keyed send to a session whose sign-in probe moved the run to another account and resumed
/// it is answered while that run works, as for any running run; the actor doesn't wait for the
/// run to end before it serves the send, or anything after it.
#[tokio::test]
async fn a_keyed_send_after_a_probe_resumed_the_run_is_answered_while_it_runs() {
    let mut fixture = Fixture::new(
        "keyed-after-lift",
        vec![RoutingReply::Refuse, RoutingReply::Move],
    )
    .await;
    fixture.check().await;
    fixture
        .executor
        .fail_after_move
        .store(true, Ordering::SeqCst);
    let (executor, commands, task) = reopened(fixture).await;
    executor.reached_model.notified().await;
    let queued = tokio::time::timeout(
        broca_test_support::EVENT_HANG_GUARD,
        tests::send_with(
            &commands,
            "r2",
            tests::untooled("queued"),
            SendKey::SendId("q2".into()),
        ),
    )
    .await
    .expect("a keyed send is answered while the resumed run works");
    assert!(
        matches!(queued, crate::actor::SendOutcome::Pending { .. }),
        "{queued:?}"
    );
    assert!(matches!(
        tests::status(&commands).await,
        crate::session_cmd::LineageStatus::Active { .. }
    ));
    executor.release_failure.notify_one();
    idle(&commands).await;
    drop(commands);
    let session = task.await.unwrap();
    let run = session.operations().run.as_ref().unwrap();
    assert_eq!(run.run_id, "r2", "the keyed send ran after the resumed run");
    assert_eq!(
        run.finished,
        Some(broca_protocol::RunFinishReason::Completed)
    );
}

/// While a sign-in probe hasn't decided yet, the session's run is still the paused one: its
/// status reads as probing, a plain send and a steer are refused as for any run paused for sign-in,
/// and an interrupt waits for the probe's decision, then ends the paused run and runs.
#[tokio::test]
async fn commands_during_an_undecided_probe_meet_the_paused_run() {
    let mut fixture = Fixture::new(
        "undecided-probe",
        vec![RoutingReply::Refuse, RoutingReply::Hold(None)],
    )
    .await;
    fixture.check().await;
    fixture.executor.gate_asks.store(true, Ordering::SeqCst);
    let (executor, commands, task) = reopened(fixture).await;
    executor.ask_entered.notified().await;
    assert_eq!(
        tests::status(&commands).await,
        crate::session_cmd::LineageStatus::Probing,
        "a probing run reads as its probe deciding, which session.status answers as paused"
    );
    let paused = crate::actor::SendOutcome::RunPaused {
        run_id: RunId("r1".into()),
        reason: broca_protocol::PauseReason::AuthRequired,
    };
    assert_eq!(
        tests::send_with(&commands, "r2", tests::untooled("plain"), SendKey::Minted).await,
        paused,
        "a plain send"
    );
    assert_eq!(
        tests::send_as(
            &commands,
            "s1",
            tests::untooled("steered"),
            SendKey::Minted,
            broca_protocol::Delivery::Steer
        )
        .await,
        paused,
        "a steer"
    );
    let (interrupted, ()) = tokio::join!(
        tests::send_as(
            &commands,
            "r3",
            tests::untooled("interrupting"),
            SendKey::Minted,
            broca_protocol::Delivery::Interrupt
        ),
        async {
            tokio::task::yield_now().await;
            executor.ask_release.notify_one();
        }
    );
    assert!(
        matches!(interrupted, crate::actor::SendOutcome::Pending { .. }),
        "{interrupted:?}"
    );
    idle(&commands).await;
    drop(commands);
    let session = task.await.unwrap();
    let records = session.open_log_records().await.unwrap();
    assert!(
        records.iter().any(|(_, record)| matches!(record,
            Record::RunEnd(end) if end.run_id == "r1"
                && end.reason == broca_protocol::RunFinishReason::Cancelled)),
        "the interrupt ended the paused run"
    );
    let run = session.operations().run.as_ref().unwrap();
    assert_ne!(run.run_id, "r1");
    assert_eq!(
        run.finished,
        Some(broca_protocol::RunFinishReason::Completed),
        "the interrupt's message ran"
    );
    assert_eq!(executor.asks.load(Ordering::SeqCst), 2);
}

/// A run whose sign-in is only being probed is still paused, so a queued send isn't moved into it:
/// the send stays queued, as a steer sent now would be refused.
#[tokio::test]
async fn an_undecided_probe_takes_no_promoted_send() {
    use super::promote_tests::{ask, no_active_run, waiting};
    let mut fixture = Fixture::new(
        "promote-while-probing",
        vec![RoutingReply::Refuse, RoutingReply::Hold(None)],
    )
    .await;
    fixture.check().await;
    fixture.actor.append_own(waiting()).await.unwrap();
    fixture.executor.gate_asks.store(true, Ordering::SeqCst);
    let (executor, commands, task) = reopened(fixture).await;
    executor.ask_entered.notified().await;
    assert_eq!(
        tests::status(&commands).await,
        crate::session_cmd::LineageStatus::Probing
    );
    let (reply, answer) = oneshot::channel();
    let command = LineageCmd::Promote {
        ask: Box::new(ask()),
        reply,
    };
    commands.send(command).unwrap();
    assert_eq!(answer.await.unwrap().unwrap(), no_active_run());
    executor.ask_release.notify_one();
    idle(&commands).await;
    drop(commands);
    let session = task.await.unwrap();
    let queue = &session.operations().queue;
    assert_eq!(queue.len(), 1);
    assert!(!queue[0].was_promoted());
}

/// The caller's stop ends the paused run while its sign-in probe is still deciding, with `sends`
/// already waiting for that decision. Returns their answers and the session once it is idle.
async fn stopped_while_probing(
    label: &str,
    sends: &[(&str, broca_protocol::Delivery)],
) -> (
    Vec<crate::actor::SendOutcome>,
    Session<&'static MemoryBackend>,
) {
    let mut fixture =
        Fixture::new(label, vec![RoutingReply::Refuse, RoutingReply::Hold(None)]).await;
    fixture.check().await;
    fixture.executor.gate_asks.store(true, Ordering::SeqCst);
    let (executor, commands, task) = reopened(fixture).await;
    executor.ask_entered.notified().await;
    let (answers, ()) = tokio::join!(
        futures::future::join_all(sends.iter().map(|&(id, delivery)| tests::send_as(
            &commands,
            id,
            tests::untooled(id),
            SendKey::SendId(format!("key-{id}")),
            delivery,
        ))),
        async {
            tokio::task::yield_now().await;
            let (reply, stopped) = oneshot::channel();
            commands
                .send(LineageCmd::Cancel {
                    run_id: RunId("r1".into()),
                    at: broca_records::record::RunCancelAt::Now,
                    reply,
                })
                .unwrap();
            assert_eq!(stopped.await.unwrap(), CancelOutcome::Ack);
            executor.ask_release.notify_one();
        }
    );
    idle(&commands).await;
    drop(commands);
    (answers, task.await.unwrap())
}

/// Each run's start and end in the session, in order: a start as `None`.
async fn starts_and_ends(
    session: &Session<&'static MemoryBackend>,
) -> Vec<(String, Option<broca_protocol::RunFinishReason>)> {
    let records = session.open_log_records().await.unwrap();
    records
        .into_iter()
        .filter_map(|(_, record)| match record {
            Record::RunStart(start) => Some((start.run_id, None)),
            Record::RunEnd(end) => Some((end.run_id, Some(end.reason))),
            _ => None,
        })
        .collect()
}

/// A caller repeats its keyed send while both wait for a sign-in probe, and the probe's run is
/// stopped. The first is queued behind the run that is ending, and the second is answered as the
/// same queued send, so the message runs once.
#[tokio::test]
async fn a_send_repeated_behind_a_probe_runs_once() {
    use broca_protocol::{Delivery, RunFinishReason};
    let (answers, session) = stopped_while_probing(
        "repeated-behind-probe",
        &[("r2", Delivery::Queue), ("r2", Delivery::Queue)],
    )
    .await;
    for answer in &answers {
        assert!(
            matches!(answer, crate::actor::SendOutcome::Pending { submission_id, .. }
                if submission_id.0 == "sub-r2"),
            "{answers:?}"
        );
    }
    assert_eq!(
        starts_and_ends(&session).await,
        [
            ("r1".to_owned(), None),
            ("r1".to_owned(), Some(RunFinishReason::Cancelled)),
            ("r2".to_owned(), None),
            ("r2".to_owned(), Some(RunFinishReason::Completed)),
        ]
    );
}

/// An interrupt waits for a sign-in probe behind a plain send, and the probe's run is stopped.
/// Neither send has started a run when the interrupt is taken, so it interrupts nothing: it runs
/// first, and the send ahead of it still runs in full.
#[tokio::test]
async fn an_interrupt_behind_a_probe_cuts_no_send_that_waited_with_it() {
    use broca_protocol::{Delivery, RunFinishReason};
    let (answers, session) = stopped_while_probing(
        "interrupt-behind-probe",
        &[("r2", Delivery::Queue), ("i3", Delivery::Interrupt)],
    )
    .await;
    assert!(
        answers
            .iter()
            .all(|answer| matches!(answer, crate::actor::SendOutcome::Pending { .. })),
        "{answers:?}"
    );
    assert_eq!(
        starts_and_ends(&session).await,
        [
            ("r1".to_owned(), None),
            ("r1".to_owned(), Some(RunFinishReason::Cancelled)),
            ("i3".to_owned(), None),
            ("i3".to_owned(), Some(RunFinishReason::Completed)),
            ("r2".to_owned(), None),
            ("r2".to_owned(), Some(RunFinishReason::Completed)),
        ]
    );
}
