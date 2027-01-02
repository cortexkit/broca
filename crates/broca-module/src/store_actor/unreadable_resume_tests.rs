//! A turn that waits for a restart while the plan that its chat accepted last can't be read. The
//! hooks of a turn that goes on are in that plan; a turn that is stopped needs none of them.

use std::sync::atomic::{AtomicBool, Ordering};

use broca_core::hooks::{HookAnswer, HookCall};
use broca_core::HookUnavailable;
use broca_protocol::{PauseReason, RunFinishReason, SessionScope};
use broca_session_store::backend::{MemoryBackend, SessionAddr};

use super::queued_unreadable_tests::{plan, refresh, Failing};
use super::sign_in_probe_tests::registry_over;
use super::tests::{
    actor_with, auth_failure, bind, deployment, executor, idle, send_planned, text_step, triple,
    untooled, Commands, LoopExecutor, ADDR,
};
use super::*;

/// Modules that could answer hooks. The plans here ask none.
struct Unasked;

#[async_trait::async_trait]
impl broca_core::HookPlane for Unasked {
    async fn hook(
        &self,
        _: &str,
        _: &BindIdentity,
        _: Option<&SessionScope>,
        _: HookCall,
    ) -> Result<HookAnswer, HookUnavailable> {
        unreachable!("no plan here has a hook")
    }
}

struct Opened {
    commands: Commands,
    served: JoinHandle<Session<&'static MemoryBackend>>,
    runner: Arc<LoopExecutor>,
    failing: Arc<AtomicBool>,
    /// Kept for as long as the actor is served.
    _registry: crate::registry::LineageRegistry,
}

impl Opened {
    /// A chat whose turn `r1` waits for a restart, opened while its newest plan can't be read, for
    /// good when `damaged`. The turn may go on by itself at once when `ready`.
    async fn new(label: &str, damaged: bool, ready: bool) -> Self {
        let now = broca_core::clock::epoch_millis();
        Self::paused_at(label, damaged, ready, now).await
    }

    /// The same, whose turn waits since `paused_at_ms`.
    async fn paused_at(label: &str, damaged: bool, ready: bool, paused_at_ms: Option<u64>) -> Self {
        let runner = |steps| {
            let mut executor = executor(steps, None);
            executor.planes.hooks = Some(Arc::new(Unasked));
            executor
        };
        let (parts, failing) = Failing::of("second text", damaged);
        let first = runner(vec![auth_failure()]);
        let (commands, served, backend) = actor_with(first, parts.clone()).await;
        let sent = send_planned(
            &commands,
            "r1",
            untooled("first"),
            "plan-1",
            Some(plan("plan-1", "first text")),
        );
        let sent = sent.await;
        assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
        idle(&commands).await;
        refresh(&commands, plan("plan-2", "second text")).await;
        drop(commands);
        let mut session = served.await.unwrap();
        let paused = Record::Pause(broca_session_store::record::Pause {
            run_id: "r1".into(),
            reason: PauseReason::Restart,
            ts_ms: paused_at_ms,
            error: None,
            account_limit: None,
            spend_limit: None,
            unsettled: None,
            routing_admission: None,
        });
        session.append(&[paused], true).await.unwrap();
        drop(session);

        failing.store(true, Ordering::SeqCst);
        let runner = Arc::new(runner(vec![text_step("answer", "done")]));
        let registry = registry_over(&format!("unreadable-resume-{label}"), runner.clone());
        if ready {
            registry.enable_restart_resumes();
        }
        let session = Session::load(backend, SessionAddr(ADDR.into()), &triple(), &deployment())
            .await
            .unwrap();
        let mut actor = StoreActor::new(bind(), session, runner.clone(), Box::new(parts))
            .with_readers(Arc::new(move || backend))
            .with_billing(crate::store_billing::StoreBilling {
                index: Arc::new(broca_store::SqliteStore::open_in_memory().unwrap()),
            });
        actor.registry = Some(registry.handle());
        let (sender, receiver) = mpsc::unbounded_channel();
        let commands = Commands::over(sender, backend);
        let served = tokio::spawn(actor.serve(receiver));
        idle(&commands).await;
        Self {
            commands,
            served,
            runner,
            failing,
            _registry: registry,
        }
    }

    fn model_calls(&self) -> usize {
        self.runner.provider.inner.calls().len()
    }

    /// What the chat has recorded once it is idle and closed.
    async fn close(self) -> Vec<Record> {
        idle(&self.commands).await;
        drop(self.commands);
        let session = self.served.await.unwrap();
        let records = session.open_log_records().await.unwrap();
        records.into_iter().map(|(_, record)| record).collect()
    }

    /// How `r1` ended, with its error's code and message.
    async fn end(self) -> Option<(RunFinishReason, Option<(String, String)>)> {
        self.close()
            .await
            .into_iter()
            .find_map(|record| match record {
                Record::RunEnd(end) if end.run_id == "r1" => {
                    let error = end.error.map(|error| error.parse()).map(|error| {
                        let text = |name: &str| error[name].as_str().unwrap_or_default().to_owned();
                        (text("provider_code"), text("message"))
                    });
                    Some((end.reason, error))
                }
                _ => None,
            })
    }
}

/// A person stops the turn. It ends, whether or not the plan can be read later.
#[tokio::test]
async fn a_stop_ends_a_paused_turn_whose_newest_plan_cannot_be_read() {
    for damaged in [false, true] {
        let chat = Opened::new(&format!("stop-{damaged}"), damaged, false).await;
        let (reply, stopped) = oneshot::channel();
        let stop = LineageCmd::Cancel {
            run_id: RunId("r1".into()),
            at: broca_records::record::RunCancelAt::Now,
            reply,
        };
        assert!(chat.commands.send(stop).is_ok());
        assert_eq!(stopped.await.unwrap(), CancelOutcome::Ack);
        assert_eq!(
            chat.end().await,
            Some((RunFinishReason::Cancelled, None)),
            "damaged: {damaged}"
        );
    }
}

/// The plan can't be read at the moment the turn is to go on. The turn is tried again and goes on
/// without anybody opening the chat.
#[tokio::test(start_paused = true)]
async fn a_turn_goes_on_after_a_restart_once_its_newest_plan_can_be_read() {
    let chat = Opened::new("later", false, true).await;
    assert_eq!(chat.model_calls(), 0);
    chat.failing.store(false, Ordering::SeqCst);
    broca_test_support::wait_until("the turn goes on", || {
        let calls = chat.model_calls();
        let goes_on = (calls == 1).then_some(());
        std::future::ready(goes_on.ok_or(format!("{calls} model calls")))
    })
    .await;
    assert_eq!(chat.end().await, Some((RunFinishReason::Completed, None)));
}

/// A plan that is damaged for good ends the turn, with a reason a person can read, rather than
/// being tried for ever.
#[tokio::test]
async fn a_turn_ends_after_a_restart_when_its_newest_plan_is_damaged() {
    let chat = Opened::new("damaged", true, true).await;
    assert_eq!(chat.model_calls(), 0);
    let (reason, error) = chat.end().await.expect("the turn has ended");
    assert_eq!(reason, RunFinishReason::Interrupted);
    let (code, message) = error.unwrap();
    assert_eq!(code, "restart_resume_refused");
    assert!(
        message.starts_with("This turn can't go on: a stored part of its chat is damaged"),
        "{message}"
    );
}

/// What a turn spent before the restart is in the usage export as soon as the turn ends, also when it
/// ends without going on: its plan is damaged, or it waited for too long. Nobody has to open the chat
/// again for that.
#[tokio::test]
async fn a_turn_that_ends_without_going_on_is_billed_at_once() {
    let now = broca_core::clock::epoch_millis();
    for (label, paused_at_ms) in [("damaged", now), ("too-old", Some(1))] {
        let chat = Opened::paused_at(&format!("billed-{label}"), true, true, paused_at_ms).await;
        let records = chat.close().await;
        let ended = records
            .iter()
            .position(|record| matches!(record, Record::RunEnd(end) if end.run_id == "r1"))
            .expect("the turn has ended");
        assert!(
            records[ended..]
                .iter()
                .any(|record| matches!(record, Record::Billed(billed) if billed.run_id == "r1")),
            "{label}: {:?}",
            &records[ended..]
        );
    }
}
