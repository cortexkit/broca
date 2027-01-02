//! Memory budgets of a store actor, measured with the counting allocator on a synthetic session
//! shaped like production ones (`broca_session_store::synthetic`), and the memory report's
//! estimates for the same actor held to what the allocator measured.
//!
//! The budget is the one `.cortexkit/internal-docs/designs/session-storage/27-memory-shape.md`
//! sets: an idle open session holds at most `1.2 x W + 400 B x messages`, where `W` is the
//! window's messages as compact JSON; a session inside a provider call holds that plus the
//! request's bytes, plus its compaction entries until they share content with its messages. An
//! idle actor need not hold its plan's decoded tools. Each limit below is today's measure plus 10%,
//! with today's measure and the design's target beside it. A change that lowers a holder lowers
//! its limit; none may raise one.
//!
//! Every measured actor runs on a current-thread runtime whose blocking pool joins the test's
//! counting group, so the live projection's seeding off the actor is counted too.

use std::sync::Arc;

use broca_session_loop::parts::{MemoryParts, SharedParts};
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::record::Record;
use broca_session_store::session::Session;
use broca_session_store::synthetic::{window_bytes, write, Runs, Shape};
use broca_test_support::alloc::{installed, thousandths, Budget, Counts, Group};
use tokio::sync::{mpsc, Notify};

use super::tests::{
    bind, deployment, executor, idle, plan_manifest, read_step, request, send_planned, send_with,
    text_step, triple, untooled, Commands, Hold, LoopExecutor, ADDR,
};
use super::StoreActor;
use crate::actor::{LineageCmd, SendKey, SendOutcome, SubscribeOutcome};
use crate::executor::{RunExecutor, StoreRunEnd, StoreRunJob};
use crate::fanout::FromCursor;
use crate::memory_report::MemoryAnswer;

/// Window messages of the measured session.
const MESSAGES: usize = 1_000;

/// What an idle actor with one live subscriber holds, in thousandths of `W`. Today: 1.648.
/// Target: about 1,288 at this session's 4.5 KB per message (1.2 x W + 400 B x messages). The
/// failure names the holders by the memory report's estimate, which a test below holds to the
/// allocator's total.
const IDLE_TOTAL: u64 = 1_814;

// Limits on what an actor holds inside a provider call, beyond the idle actor, in thousandths of
// `W`.
/// Today: 2.719, of which the request's bytes are 1.000 (the test's provider holds the request
/// as JSON, standing in for a transport's body) and the request's options, which hold one copy of
/// the window, 1.115. Target: the request's bytes and nothing else on a session without
/// compaction entries, about 1,000.
const IN_CALL_ABOVE_IDLE: u64 = 2_991;

/// How far an estimate may be from what the allocator measured, in percent.
const ESTIMATE_TOLERANCE: u64 = 15;

/// A synthetic session of `MESSAGES` messages at the actor tests' address, on a backend of its
/// own, with its `W`. Written before any counting starts.
fn synthetic() -> (&'static MemoryBackend, usize) {
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let w = futures::executor::block_on(async {
        let mut session = Session::create(
            backend,
            SessionAddr(ADDR.into()),
            triple(),
            &deployment(),
            false,
        )
        .await
        .unwrap();
        write(&mut session, &Shape::production(MESSAGES))
            .await
            .unwrap();
        window_bytes(&session.conversation)
    });
    (backend, w)
}

/// A current-thread runtime whose blocking threads count with `group`.
fn counted_runtime(group: &'static Group) -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .on_thread_start(group.joiner())
        .build()
        .unwrap()
}

/// The session at `backend` loaded into an actor that serves subscribers, with a live
/// subscriber attached and the live projection seeded.
async fn subscribed_actor(
    backend: &'static MemoryBackend,
    executor: Arc<dyn crate::executor::RunExecutor>,
) -> (
    StoreActor<&'static MemoryBackend>,
    mpsc::Receiver<crate::fanout::Delivery>,
) {
    let session = Session::load(backend, SessionAddr(ADDR.into()), &triple(), &deployment())
        .await
        .unwrap();
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let mut actor = StoreActor::new(bind(), session, executor, Box::new(parts))
        .with_readers(Arc::new(move || backend));
    let (sink, deliveries) = mpsc::channel(4096);
    assert_eq!(
        actor.subscribe(
            FromCursor::Start,
            true,
            crate::fanout::SubscribeMode::Both,
            sink
        ),
        SubscribeOutcome::Attached
    );
    broca_test_support::wait_until("the live projection is seeded", || {
        let seeded = actor.fanout.as_ref().unwrap().head().is_some();
        async move {
            if seeded {
                Ok(())
            } else {
                Err("not seeded yet".into())
            }
        }
    })
    .await;
    // The subscriber's catch-up task registers its live receiver once the projection answers.
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    (actor, deliveries)
}

/// An idle actor as the allocator measured it, with its estimate.
struct IdleActor {
    w: usize,
    counts: Counts,
    memory: broca_wire::MemorySession,
}

fn idle_actor() -> IdleActor {
    assert!(
        installed(),
        "the crate's tests count with the counting allocator"
    );
    let (backend, w) = synthetic();
    let group = Group::new();
    let runtime = counted_runtime(group);
    let counting = group.start();
    let (actor, deliveries) = runtime.block_on(subscribed_actor(
        backend,
        Arc::new(executor(Vec::new(), None)),
    ));
    let counts = counting.read();
    let memory = actor.memory().session;
    drop(deliveries);
    drop(actor);
    drop(runtime);
    IdleActor { w, counts, memory }
}

/// An idle actor with one live subscriber holds no more than its budget.
#[test]
fn an_idle_actor_with_a_subscriber_holds_no_more_than_its_budget() {
    let idle = idle_actor();
    let w = idle.w;
    let budget = Budget::new(
        format!("an idle store actor of {MESSAGES} messages with a live subscriber"),
        "W",
        w,
    )
    .holder(
        "total",
        idle.counts.held.max(0) as u64,
        thousandths(w, IDLE_TOTAL),
    );
    eprintln!(
        "{}\n  estimated by holder: {:?}",
        budget.table(),
        idle.memory.holders
    );
    budget.check();
}

/// The memory report's estimate of an idle actor is within [`ESTIMATE_TOLERANCE`] of what the
/// allocator measured.
#[test]
fn the_estimate_of_an_idle_actor_matches_the_allocator() {
    let idle = idle_actor();
    let measured = idle.counts.held.max(0) as u64;
    let estimated = idle.memory.holders.total;
    eprintln!(
        "estimated {estimated}, measured {measured}, {:+.1}%\n  {:?}",
        (estimated as f64 - measured as f64) * 100.0 / measured as f64,
        idle.memory.holders
    );
    assert!(
        estimated.abs_diff(measured) * 100 <= measured * ESTIMATE_TOLERANCE,
        "an idle actor: estimated {estimated} bytes, measured {measured}, off by more than \
         {ESTIMATE_TOLERANCE}%: {:?}",
        idle.memory.holders
    );
}

/// The actor's answer to the memory report.
pub(super) async fn report(commands: &Commands) -> broca_wire::MemorySession {
    let (reply, answer) = tokio::sync::oneshot::channel();
    commands.send(LineageCmd::MemoryReport { reply }).unwrap();
    match answer.await.unwrap() {
        MemoryAnswer::Store(memory) => memory.session,
        other => panic!("a store actor answered {other:?}"),
    }
}

/// An actor whose run is inside a provider call holds no more than the idle actor plus its
/// budget, and the report sizes the request in flight. Once the call has ended the report sees
/// no request, and the request's options are freed: the report never kept them alive.
#[test]
fn an_actor_inside_a_provider_call_holds_no_more_than_its_budget() {
    assert!(
        installed(),
        "the crate's tests count with the counting allocator"
    );
    let (backend, w) = synthetic();
    let group = Group::new();
    let runtime = counted_runtime(group);
    let gate = Arc::new(Notify::new());
    let hold = Arc::new(Hold::default());
    let mut gated = executor(vec![text_step("a1", "done")], Some(Arc::clone(&gate)));
    gated.provider.hold = Some(Arc::clone(&hold));
    let counting = group.start();
    let (commands, served, idle_held, deliveries) = runtime.block_on(async {
        let (actor, deliveries) = subscribed_actor(backend, Arc::new(gated)).await;
        let idle_held = counting.read().held;
        let (sender, receiver) = mpsc::unbounded_channel();
        let commands = Commands::over(sender, backend);
        let served = tokio::spawn(actor.serve(receiver));
        (commands, served, idle_held, deliveries)
    });
    let (in_call, memory) = runtime.block_on(async {
        // The synthetic session's first run froze no tools, so its sends name none.
        let sent = send_with(
            &commands,
            "r-measured",
            untooled("one more question"),
            SendKey::Minted,
        )
        .await;
        assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
        hold.reached.notified().await;
        let in_call = counting.read();
        (in_call, report(&commands).await)
    });
    let request_bytes = hold.body_len.load(std::sync::atomic::Ordering::SeqCst);
    let above_idle = (in_call.held - idle_held).max(0) as u64;
    let budget = Budget::new(
        format!("a store actor of {MESSAGES} messages inside a provider call"),
        "W",
        w,
    )
    .holder(
        "above the idle actor",
        above_idle,
        thousandths(w, IN_CALL_ABOVE_IDLE),
    );
    eprintln!(
        "{}\n  request bytes {request_bytes} ({:.3} x W)\n  estimated by holder: {:?}",
        budget.table(),
        request_bytes as f64 / w as f64,
        memory.holders
    );
    assert!(memory.run_in_progress);
    // A restart gate names the run it may cut by this id.
    assert_eq!(memory.run_id.as_deref(), Some("r-measured"));
    assert!(memory.holders.request_in_flight > 0, "{memory:?}");
    assert_eq!(memory.request_body_bytes, None);
    assert_eq!(
        memory.request_body_untracked.as_deref(),
        Some(super::memory::BODY_UNTRACKED)
    );
    budget.check();
    let after = runtime.block_on(async {
        gate.notify_one();
        idle(&commands).await;
        report(&commands).await
    });
    assert!(!after.run_in_progress);
    assert_eq!(after.run_id, None);
    assert_eq!(after.holders.request_in_flight, 0);
    assert_eq!(after.request_body_untracked, None);
    let options = hold.options.lock().unwrap().clone().unwrap();
    assert!(
        options.upgrade().is_none(),
        "the ended call's options are freed"
    );
    drop(commands);
    drop(deliveries);
    runtime.block_on(async { drop(served.await) });
}

/// A compaction provider that is always ready and never hands over a view.
struct Quiet;

#[async_trait::async_trait]
impl broca_core::CompactionPlane for Quiet {
    async fn setup(
        &self,
        _: &str,
        _: &broca_protocol::BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
        _: broca_core::compaction_provider::setup::SetupRequest,
    ) -> Result<
        broca_core::compaction_provider::setup::SetupAnswer,
        broca_core::CompactionUnavailable,
    > {
        panic!("a session on the current compaction contract never calls the first protocol")
    }

    async fn call_v2(
        &self,
        _: &str,
        _: &broca_protocol::BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
        method: &str,
        _: serde_json::Value,
        _: u64,
    ) -> Result<Box<serde_json::value::RawValue>, broca_core::compaction_v2::runtime::CallError>
    {
        let answer = match method {
            "compaction.setup" => serde_json::json!({"answer": "ready"}),
            "compaction.notice" => serde_json::json!({"answer": "received"}),
            "compaction.ride" => serde_json::json!({"answer": "nothing"}),
            other => panic!("unexpected compaction method {other}"),
        };
        Ok(serde_json::value::to_raw_value(&answer).unwrap())
    }
}

/// The actor tests' executor, which shows a test the seal its latest run was given. With a
/// compaction plane, its runs start on the current compaction contract.
struct Watched {
    inner: LoopExecutor,
    seal: std::sync::Mutex<Option<broca_core::ShutdownSeal>>,
}

#[async_trait::async_trait]
impl RunExecutor for Watched {
    fn compaction_plane(&self) -> Option<Arc<dyn broca_core::CompactionPlane>> {
        self.inner.compaction_plane()
    }

    async fn execute_on_store(
        &self,
        mut job: StoreRunJob,
        out: mpsc::Sender<broca_core::OutputEvent>,
    ) -> StoreRunEnd {
        self.seal
            .lock()
            .unwrap()
            .clone_from(&job.control.shutdown_seal);
        if self.compaction_plane().is_some() {
            job.control.new_log_compaction_plan_version =
                Some(broca_core::compaction_v2::conditions::RECORDED_PLAN_VERSION);
            job.control.admitted_context_limit = Some(200_000);
        }
        self.inner.execute_on_store(job, out).await
    }
}

/// An executor whose runs call the `read` tool, wait for it, then answer. The provider notes each
/// request it sends on the seal its run gives it, as a transport does.
struct ToolWaiter {
    executor: Arc<Watched>,
    hold: Arc<Hold>,
    /// Signalled when the tool call is out, and what answers it.
    tool: (Arc<Notify>, Arc<Notify>),
}

impl ToolWaiter {
    fn new(compacted: bool) -> Self {
        let hold = Arc::new(Hold::default());
        let tool = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let mut inner = executor(vec![read_step("a1"), text_step("a2", "done")], None);
        inner.provider.hold = Some(Arc::clone(&hold));
        inner.provider.notes_sends = true;
        inner.provider.render_config = Some(settings());
        inner.planes.tool_gate = Some(tool.clone());
        inner.planes.compaction =
            compacted.then(|| Arc::new(Quiet) as Arc<dyn broca_core::CompactionPlane>);
        Self {
            executor: Arc::new(Watched {
                inner,
                seal: Default::default(),
            }),
            hold,
            tool,
        }
    }

    /// Waits until the run's tool call is out and everything the run started before it is done.
    async fn waits(&self) {
        tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, self.tool.0.notified())
            .await
            .expect("the run calls its tool");
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
    }

    /// The body of the last request the run's seal keeps, if any.
    fn kept_body(&self) -> Option<usize> {
        let seal = self.executor.seal.lock().unwrap().clone();
        let sent = seal.expect("the run has a seal").last_sent();
        sent.map(|sent| sent.bytes().len())
    }

    /// Whether anything still holds the options the last request was rendered from.
    fn holds_options(&self) -> bool {
        let options = self.hold.options.lock().unwrap().clone();
        options.expect("the run sent a request").upgrade().is_some()
    }
}

/// Render settings of about 24 KB decoded, as a chat freezes them for a model with many options.
fn settings() -> serde_json::Value {
    let frozen = broca_provider::families::openai_chat_frozen_config("m");
    let mut settings = serde_json::to_value(frozen).unwrap();
    settings["static_options"] = (0..240)
        .map(|n| {
            (
                format!("option_{n:03}"),
                serde_json::json!(format!("value {n}")),
            )
        })
        .collect::<serde_json::Map<_, _>>()
        .into();
    settings
}

/// What a turn that waits for its tool holds, and what it could hold too much of.
struct ToolWait {
    /// Bytes above the idle actor's.
    held: u64,
    /// The size of its last request.
    request: usize,
    /// One decoded copy of the settings every turn froze.
    settings: usize,
    /// The request body the run's seal keeps, if it keeps one.
    kept_body: Option<usize>,
    /// Whether anything still holds the options its last request was rendered from.
    holds_options: bool,
}

/// A chat of `earlier` finished turns under the same settings, then one more turn, measured while
/// it waits for a tool.
fn tool_wait(earlier: usize, compacted: bool) -> ToolWait {
    use broca_test_support::alloc::measure;

    let plan = if compacted {
        serde_json::json!({"compaction_item": {"provider": "ck-mc", "preset": "default"}})
    } else {
        serde_json::json!({})
    };
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let (copy, one) = measure(settings);
    drop(copy);

    // The first turn runs through an actor. The others copy its start, so they froze the same.
    let seeding = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    seeding.block_on(async {
        let session = Session::create(
            backend,
            SessionAddr(ADDR.into()),
            triple(),
            &deployment(),
            false,
        )
        .await
        .unwrap();
        let first = ToolWaiter::new(compacted);
        let actor = StoreActor::new(
            bind(),
            session,
            Arc::clone(&first.executor) as Arc<dyn RunExecutor>,
            Box::new(parts.clone()),
        )
        .with_readers(Arc::new(move || backend));
        let (sender, receiver) = mpsc::unbounded_channel();
        let commands = Commands::over(sender, backend);
        let served = tokio::spawn(actor.serve(receiver));
        let manifest = plan_manifest("plan-1", plan);
        let sent = send_planned(
            &commands,
            "first",
            untooled("start"),
            "plan-1",
            Some(manifest),
        )
        .await;
        assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
        first.waits().await;
        first.tool.1.notify_one();
        idle(&commands).await;
        drop(commands);
        let mut session = served.await.unwrap();
        let start = session.operations.run.as_ref().unwrap().start.clone();
        let start = start.expect("the first turn's start");
        let shape = Shape {
            assistant_text_bytes: 100,
            input_text_bytes: 200,
            ..Shape::production(2)
        };
        let mut runs = Runs::new(&shape, session.conversation.placed);
        for turn in 1..earlier {
            let run_id = format!("earlier-{turn}");
            let mut batches = runs.start(&run_id);
            batches.extend(runs.finish(&run_id, 1));
            for mut batch in batches {
                for record in &mut batch {
                    if let Record::RunStart(written) = record {
                        **written = start.clone();
                        written.run_id.clone_from(&run_id);
                    }
                }
                session.append(&batch, false).await.unwrap();
            }
        }
        session.sync().await.unwrap();
    });
    drop(seeding);

    let waiter = ToolWaiter::new(compacted);
    let group = Group::new();
    let runtime = counted_runtime(group);
    let counting = group.start();
    let (commands, served, idle_held) = runtime.block_on(async {
        let session = Session::load(backend, SessionAddr(ADDR.into()), &triple(), &deployment())
            .await
            .unwrap();
        assert_eq!(session.conversation.episodes.len(), earlier);
        let actor = StoreActor::new(
            bind(),
            session,
            Arc::clone(&waiter.executor) as Arc<dyn RunExecutor>,
            Box::new(parts),
        )
        .with_readers(Arc::new(move || backend));
        broca_test_support::wait_until("the live projection is seeded", || {
            let seeded = actor.fanout.as_ref().unwrap().head().is_some();
            async move {
                if seeded {
                    Ok(())
                } else {
                    Err("not seeded yet".into())
                }
            }
        })
        .await;
        let idle_held = counting.read().held;
        let (sender, receiver) = mpsc::unbounded_channel();
        let served = tokio::spawn(actor.serve(receiver));
        (Commands::over(sender, backend), served, idle_held)
    });
    let (held, memory) = runtime.block_on(async {
        let sent = send_planned(&commands, "waits", untooled("read it"), "plan-1", None).await;
        assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
        waiter.waits().await;
        (counting.read().held, report(&commands).await)
    });
    assert!(memory.run_in_progress);
    // The scripted provider keeps a copy of each request's options for the tests that read them,
    // which no real provider does.
    let (calls, recorded) = measure(|| waiter.executor.inner.provider.inner.calls());
    drop(calls);
    let wait = ToolWait {
        held: (held - idle_held - recorded.held).max(0) as u64,
        request: waiter
            .hold
            .body_len
            .load(std::sync::atomic::Ordering::SeqCst),
        settings: one.held.max(0) as usize,
        kept_body: waiter.kept_body(),
        holds_options: waiter.holds_options(),
    };
    eprintln!(
        "{earlier} earlier turns, {}: {} bytes held while waiting for a tool (last request {} \
         bytes, one copy of the settings {} bytes)\n  estimated by holder: {:?}",
        if compacted {
            "compacted"
        } else {
            "not compacted"
        },
        wait.held,
        wait.request,
        wait.settings,
        memory.holders
    );
    runtime.block_on(async {
        waiter.tool.1.notify_one();
        idle(&commands).await;
        drop(commands);
        drop(served.await);
    });
    wait
}

/// A turn that nothing keeps warm holds nothing of its last request while it waits for a tool,
/// and the settings its earlier turns share once: on the compaction contract or off it, it holds
/// less than that request and one copy of the settings for each earlier turn would take. Printed
/// for a turn with one and with 250 turns before it.
#[test]
fn a_turn_waiting_for_a_tool_holds_no_request_and_shares_its_settings() {
    assert!(
        installed(),
        "the crate's tests count with the counting allocator"
    );
    let waits = [(1, false), (250, false), (1, true), (250, true)]
        .map(|(earlier, compacted)| (earlier, compacted, tool_wait(earlier, compacted)));
    for (earlier, compacted, wait) in &waits {
        let turn = format!("a turn after {earlier} others, compacted: {compacted}");
        assert_eq!(wait.kept_body, None, "{turn}: its seal keeps the request");
        assert!(
            !wait.holds_options,
            "{turn}: the request's options are held"
        );
        if *earlier > 1 {
            let limit = (wait.request + earlier * wait.settings) as u64;
            assert!(
                wait.held < limit,
                "{turn}: {} bytes held, not under {limit}",
                wait.held
            );
        }
    }
}

/// The report counts what a turn waiting for a tool keeps: the settings its turns froze and,
/// only when the turn is kept warm, the body of its last request, which it names too.
#[tokio::test]
async fn the_report_counts_a_waiting_turns_settings_and_the_request_it_keeps() {
    use broca_test_support::alloc::measure;

    let (copy, one) = measure(settings);
    drop(copy);
    for warmed in [false, true] {
        let dir = broca_test_support::scratch_root()
            .join(format!("store-turn-memory-{}-{warmed}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let waiter = ToolWaiter::new(false);
        let executor = Arc::clone(&waiter.executor) as Arc<dyn RunExecutor>;
        // The session stays open for both reports.
        let idle_ttl = std::time::Duration::from_secs(3_600);
        let runtime = crate::store_open::StoreRuntime::open(
            &dir,
            deployment(),
            Arc::clone(&executor),
            idle_ttl,
        )
        .await
        .unwrap();
        let opener = crate::opener::DefaultOpener::new(
            Arc::new(broca_core::FileLeaseStore::new(dir.join("leases"))),
            executor,
            Arc::new(crate::store_open::StoreSlot::loaded(Arc::new(runtime))),
        )
        .with_idle_ttl(idle_ttl);
        let registry = crate::registry::LineageRegistry::new(Arc::new(opener));
        let key = broca_protocol::BindIdentity::new(dir.join("project"), "store-actor", "s1");
        let mut send = request(&"a long message ".repeat(8_000));
        if warmed {
            let cache = serde_json::json!({"keep_warm": "auto"});
            send.cache = Some(serde_json::from_value(cache).unwrap());
        }
        let sent = registry
            .route_submission(
                &key,
                crate::session_cmd::ActorSend {
                    opening_agent_id: None,
                    list_wait: Default::default(),
                    session_class: None,
                    retention: None,
                    stop_sequences_named: false,
                    conversation_key: None,
                    title: None,
                    run_id: Some(broca_protocol::RunId("r1".into())),
                    request: Box::new(send),
                    kind: crate::executor::RunKind::FreshOrResume,
                    key: SendKey::Minted,
                    skip_materialization: false,
                    delivery: broca_protocol::Delivery::Queue,
                    plan: None,
                    order: None,
                },
            )
            .await
            .unwrap();
        assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
        waiter.waits().await;
        let waiting = registry.memory_report().await.sessions.remove(0);
        let kept = waiter.kept_body();
        assert_eq!(kept.is_some(), warmed, "only a warm sends a request again");
        assert_eq!(waiting.request_body_bytes, kept.map(|bytes| bytes as u64));
        assert_eq!(waiting.request_body_untracked, None);
        assert_eq!(waiting.holders.summed(), waiting.holders);

        waiter.tool.1.notify_one();
        broca_test_support::wait_until("the session is idle", || async {
            match registry.route_status(&key).await {
                Ok(crate::actor::LineageStatus::Idle) => Ok(()),
                other => Err(format!("{other:?}")),
            }
        })
        .await;
        let idle = registry.memory_report().await.sessions.remove(0);
        assert_eq!(idle.request_body_bytes, None);
        let grown = waiting.holders.rest.saturating_sub(idle.holders.rest);
        let turn = kept.unwrap_or(0) as u64 + one.held.max(0) as u64;
        // Half of it: what the actor itself holds also moves a little while the run ends.
        assert!(
            2 * grown >= turn,
            "kept warm: {warmed}: the report counts {grown} bytes for a turn that keeps {turn}: \
             {:?}",
            waiting.holders
        );
        drop(registry);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[tokio::test]
async fn an_idle_planned_actor_releases_its_first_run_manifest_and_tools() {
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let mut manifest = plan_manifest("plan-1", serde_json::json!({}));
    manifest.fetches.push(broca_records::ProviderFetch {
        provider: "files".into(),
        outcome: broca_records::FetchOutcome::Answered {
            catalog_digest: "catalog".into(),
            tools: Arc::clone(&manifest.tools),
            text: Some("provider text".into()),
            result_ops: None,
            reply: None,
            declarations_frozen: None,
            reference_slots: None,
        },
    });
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
    let runner = Arc::new(executor(vec![text_step("a1", "hello")], None));
    let actor = StoreActor::new(bind(), session, runner, Box::new(parts.clone()));
    let (sender, receiver) = mpsc::unbounded_channel();
    let commands = Commands::over(sender, backend);
    let served = tokio::spawn(actor.serve(receiver));
    assert!(matches!(
        send_planned(&commands, "r1", untooled("first"), "plan-1", Some(manifest)).await,
        SendOutcome::Active { .. }
    ));
    idle(&commands).await;
    drop(commands);
    drop(served.await.unwrap());

    // Reopen from the settled run's records and keep the actor alive after it learns admission.
    let session = Session::load(backend, SessionAddr(ADDR.into()), &triple(), &deployment())
        .await
        .unwrap();
    let actor = StoreActor::new(
        bind(),
        session,
        Arc::new(executor(vec![], None)),
        Box::new(parts),
    );
    let start = actor.session.operations.owner.first_start.as_ref().unwrap();
    let decoded = broca_session_loop::run::frozen_manifest(start, &actor.parts)
        .unwrap()
        .unwrap();
    let broca_records::FetchOutcome::Answered { tools: fetched, .. } = &decoded.fetches[0].outcome
    else {
        panic!("the provider answered at admission");
    };
    assert_eq!(decoded.tools.len(), 2);
    assert_eq!(fetched.len(), 2);
    let (manifest, tools, fetched) = (
        Arc::downgrade(&decoded),
        Arc::downgrade(&decoded.tools),
        Arc::downgrade(fetched),
    );
    actor
        .admission
        .learn(&actor.session, &actor.parts, &actor.key, None)
        .unwrap();
    drop(decoded);

    assert_eq!(
        actor.admission.known().unwrap().tool_names,
        ["read", "edit"]
    );
    assert!(
        manifest.upgrade().is_none(),
        "the idle actor still holds its first run's decoded manifest"
    );
    assert!(
        tools.upgrade().is_none(),
        "the model's tools are still held"
    );
    assert!(
        fetched.upgrade().is_none(),
        "the provider's tools are still held"
    );
    assert!(actor.memory().setup.is_empty());
}

/// The estimates the memory report makes of a live projection, an image index and a request in
/// flight are each within [`ESTIMATE_TOLERANCE`] of what the allocator measured for the same
/// value: the projection and the request built from the synthetic session, which holds no
/// images, and the index from a session of [`INDEXED_IMAGES`] images.
#[test]
fn the_estimates_of_a_projection_an_image_index_and_a_request_match_the_allocator() {
    use broca_test_support::alloc::measure;

    assert!(
        installed(),
        "the crate's tests count with the counting allocator"
    );
    let (backend, _) = synthetic();
    let (session, records) = futures::executor::block_on(async {
        let session = Session::load(backend, SessionAddr(ADDR.into()), &triple(), &deployment())
            .await
            .unwrap();
        let records = session.open_log_records().await.unwrap();
        (session, records)
    });
    let (control, projected) = measure(|| {
        let mut control = Box::new(crate::store_control::StoreControl::default());
        for (at, (seq, record)) in records.iter().enumerate() {
            let next = records.get(at + 1).map(|(_, record)| record);
            control.project(*seq, record, next).unwrap();
        }
        control
    });
    let images = images(INDEXED_IMAGES);
    let (index, indexed) = measure(|| Box::new(index_of(&images)));
    let (request, built) = measure(|| {
        Box::new(broca_protocol::request::CallOptions::new(
            session
                .conversation
                .held_messages()
                .unwrap()
                .iter()
                .map(|message| broca_protocol::Message::clone(message))
                .collect(),
        ))
    });
    let rows = [
        ("live projection", control.held_bytes(), projected),
        (
            "image index",
            std::mem::size_of::<crate::store_media::SessionIndex>() + index.held_bytes(),
            indexed,
        ),
        (
            "request in flight",
            super::memory::request_bytes(&request),
            built,
        ),
    ];
    let table: String = rows
        .iter()
        .map(|(holder, estimated, counts)| {
            format!(
                "\n  {holder:<20} estimated {estimated:>10}, measured {:>10}",
                counts.held
            )
        })
        .collect();
    eprintln!("{table}");
    for (holder, estimated, counts) in rows {
        let measured = counts.held.max(0) as u64;
        assert!(
            (estimated as u64).abs_diff(measured) * 100 <= measured * ESTIMATE_TOLERANCE,
            "{holder}: estimated {estimated} bytes, measured {measured}, off by more than \
             {ESTIMATE_TOLERANCE}%{table}"
        );
    }
}

/// The report over an idle synthetic session and one session of today's storage: sizes and
/// counts only, nothing from the transcript. Printed, as the serve layer serializes it, for
/// readers to check.
#[test]
fn the_report_of_a_synthetic_store_carries_sizes_and_counts_only() {
    let (backend, _) = synthetic();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let (actor, deliveries) = runtime.block_on(subscribed_actor(
        backend,
        Arc::new(executor(Vec::new(), None)),
    ));
    let views = crate::store_reads::ViewCache::default();
    let settled = crate::store_status::SettledRuns::default();
    let report = crate::memory_report::assemble(
        vec![actor.memory()],
        0,
        views.memory(|view| view.held_bytes().total()),
        settled.memory(),
    );
    let json = serde_json::to_string_pretty(&report).unwrap();
    println!("{json}");
    assert_eq!(report.sessions.len(), 1);
    assert_eq!(report.largest, [ADDR]);
    assert_eq!(
        report.sessions[0].window_messages,
        actor.session.conversation.messages.len() as u64
    );
    assert_eq!(report.totals, report.sessions[0].holders);
    // No message id, no text and no tool input of the session is in the report.
    for content in [
        "m-syn-",
        "call-run-",
        "lorem",
        "vexa",
        "tumbral",
        "synthetic.tools",
    ] {
        assert!(
            !json.contains(content),
            "the report carries {content:?}: {json}"
        );
    }
    drop(deliveries);
    drop(actor);
}

/// Images in the session an image index's estimate and budget are measured on.
const INDEXED_IMAGES: u32 = 500;

/// What the image index of a session with [`INDEXED_IMAGES`] images may hold, in bytes: 500 KiB,
/// so about 1 KiB per image.
const INDEX_OF_500_IMAGES: u64 = 500 * 1024;

/// A session of `count` runs, each sending one image, written as the actor serves a run's
/// writes.
fn images(count: u32) -> crate::store_media::tests::Store {
    use crate::store_media::tests::{photo, Store};
    futures::executor::block_on(async {
        let mut store = Store::new().await;
        for n in 0..count {
            store.run(&format!("r{n}"), photo("look", n), Some(n)).await;
        }
        store
    })
}

/// The image index an open builds for `store`'s session from all its records.
fn index_of(store: &crate::store_media::tests::Store) -> crate::store_media::SessionIndex {
    futures::executor::block_on(async {
        let last = store.session.next_seq() - 1;
        let history = store.session.media_history(last).await.unwrap();
        crate::store_media::SessionIndex::from_history(
            &store.session,
            store.backend,
            history,
            last,
            &store.parts,
        )
    })
}

/// A session that never sent an image holds no image index, however long it runs: over 1,000
/// model steps, applying what each step's writes handed over allocates nothing that stays.
#[test]
fn a_session_without_images_holds_no_image_index_after_a_thousand_steps() {
    use crate::store_media::tests::{
        assistant, attempt, facts, input, said, start, step_end, step_start, Store,
    };
    use broca_session_store::record::Placement;
    use broca_test_support::alloc::measure;

    assert!(
        installed(),
        "the crate's tests count with the counting allocator"
    );
    let (grown, content) = futures::executor::block_on(async {
        let mut store = Store::new().await;
        let mid = store.session.message_id(2);
        let config = store.config.clone();
        store
            .append(
                vec![
                    start("r1", vec![config]),
                    input("r1", Placement::RunInput, None, said("go")),
                    facts(1, mid),
                ],
                true,
            )
            .await;
        let mut grown = 0;
        for step in 1..=1_000 {
            let ordinal = store.session.conversation.placed + 1;
            let mid = store.session.message_id(2);
            for records in [
                vec![step_start("r1", step)],
                vec![attempt("r1", step)],
                vec![
                    assistant("r1", step),
                    step_end("r1", step, 0),
                    facts(ordinal, mid.clone()),
                ],
            ] {
                store.session.append(&records, true).await.unwrap();
                let Store {
                    session,
                    index,
                    parts,
                    ..
                } = &mut store;
                let ((), counts) = measure(|| index.absorb(session, parts));
                grown += counts.held;
            }
        }
        assert!(store.index.index().is_none());
        (grown, store.index.content_bytes())
    });
    let budget = Budget::new(
        "the image index of a session without images, over 1,000 steps",
        "byte",
        1,
    )
    .holder("index growth, measured", grown.max(0) as u64, 0)
    .holder("index content, estimated", content as u64, 0);
    eprintln!("{}", budget.table());
    budget.check();
}

/// A session with [`INDEXED_IMAGES`] images holds under [`INDEX_OF_500_IMAGES`] of image index:
/// the engine, its aging state and where each image's bytes are, as an open that builds the index
/// from the session's records holds them.
#[test]
fn a_session_with_500_images_holds_under_500_kb_of_image_index() {
    use broca_test_support::alloc::measure;

    assert!(
        installed(),
        "the crate's tests count with the counting allocator"
    );
    let images = images(INDEXED_IMAGES);
    let (index, counts) = measure(|| index_of(&images));
    let captures = index
        .index()
        .map(|index| index.session().facts().captures.len());
    assert_eq!(captures, Some(INDEXED_IMAGES as usize));
    let budget = Budget::new(
        format!("the image index of a session with {INDEXED_IMAGES} images"),
        "KiB",
        1024,
    )
    .holder("index", counts.held.max(0) as u64, INDEX_OF_500_IMAGES);
    let per_image = |bytes: usize| bytes as f64 / f64::from(INDEXED_IMAGES);
    let parts: String = index
        .held_parts()
        .iter()
        .map(|(part, bytes)| {
            format!(
                "\n    {part:<28} {bytes:>10} B, {:>8.1} B per image",
                per_image(*bytes)
            )
        })
        .collect();
    eprintln!(
        "{}\n  estimated: {} bytes ({:.1} per image), by part:{parts}",
        budget.table(),
        index.held_bytes(),
        per_image(index.held_bytes()),
    );
    budget.check();
}

/// An open of a sealed session with images starts from the image index its seal saved, then
/// applies the events of the open log's later records, which the session's load already read
/// and handed over. Opening the index reads that one saved object and no record.
#[test]
fn an_open_of_a_sealed_session_reads_no_record_twice() {
    use crate::store_media::tests::{addr, deployment, photo, triple};

    let mut store = images(50);
    let (log_reads, object_reads, ready) = futures::executor::block_on(async {
        store.seal().await;
        for n in 50..60 {
            store.run(&format!("r{n}"), photo("look", n), Some(n)).await;
        }
        let backend = store.backend;
        let parts = store.parts;
        store.session.close().await.unwrap();
        let mut session = Session::load(backend, addr(), &triple(), &deployment())
            .await
            .unwrap();
        let (logs, objects) = (backend.log_reads(), backend.object_reads());
        let mut index = crate::store_media::SessionIndex::new(&session, Some(backend));
        index.open(&mut session, &parts).await;
        (
            backend.log_reads() - logs,
            backend.object_reads() - objects,
            index.ready(),
        )
    });
    assert!(ready, "the saved index carried the session, with no build");
    let budget = Budget::new("an open of a sealed session with images", "read", 1)
        .holder("log reads by the index's open", log_reads as u64, 0)
        .holder("object reads by the index's open", object_reads as u64, 1);
    eprintln!("{}", budget.table());
    budget.check();
}

/// The closed-session view cache holds no more than its byte cap, as the allocator measures the
/// views it keeps: five synthetic sessions' views loaded into a cache capped at two and a half
/// views' walked size keep two, and the cache counts what they hold.
#[test]
fn the_view_cache_holds_no_more_than_its_byte_cap() {
    use crate::store_reads::{CachedBytes, ViewCache};
    use broca_session_store::session::SessionView;
    use broca_test_support::alloc::measure;

    assert!(
        installed(),
        "the crate's tests count with the counting allocator"
    );
    let addr = || SessionAddr(ADDR.into());
    let (triple, deployment) = (triple(), deployment());
    let backends: Vec<&'static MemoryBackend> = (0..5).map(|_| synthetic().0).collect();
    let per_view =
        futures::executor::block_on(Session::view(backends[0], addr(), &triple, &deployment))
            .unwrap()
            .loaded_bytes();
    let cap = per_view * 5 / 2;
    let cache: ViewCache<SessionView<&'static MemoryBackend>> = ViewCache::new(64, cap);
    let ((), counts) = measure(|| {
        futures::executor::block_on(async {
            for (n, backend) in backends.iter().enumerate() {
                let position = Session::stored_position(backend, &addr(), &deployment)
                    .await
                    .unwrap()
                    .unwrap();
                let load = Session::view_at(*backend, addr(), &triple, &deployment, &position);
                cache
                    .view(&format!("s{n}"), position, "test", load)
                    .await
                    .unwrap();
            }
        })
    });
    let (kept, counted) = cache.usage();
    eprintln!(
        "one view {per_view}, cap {cap}, held {}, counted {counted}, kept {kept}",
        counts.held
    );
    assert_eq!(kept, 2);
    assert!(counted <= cap);
    assert!(
        counts.held.max(0) as u64 <= cap,
        "the view cache holds {} bytes, over its cap of {cap}",
        counts.held
    );
}
