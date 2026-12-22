//! Calls that end together with their batch, and for a stop with their run, in one durable
//! append: nobody can see some of them ended and the others not, and none costs a sync of its
//! own.

use super::super::super::super::subscribe_tests::subscribe;
use super::super::super::super::tests::{
    bind, deployment, idle, send_planned, text_step, triple, Commands, ADDR,
};
use super::super::super::super::StoreActor;
use super::*;
use crate::actor::LineageCmd;
use crate::store_reads::{PageRequest, StoreReadOutcome, StoreReadReply, StoreReadRequest};
use broca_session_loop::parts::{MemoryParts, SharedParts};
use broca_session_store::backend::SessionAddr;
use broca_session_store::session::Appended;
use tokio::sync::oneshot;

/// One write the session's writer made: the names of the records it appended, or none for a
/// sync alone, and whether it was durable when it returned.
#[derive(Debug, Clone, PartialEq)]
struct Write {
    records: Vec<&'static str>,
    durable: bool,
}

/// A store actor over a session in memory, which keeps every write the actor makes.
struct Direct {
    backend: &'static MemoryBackend,
    parts: SharedParts,
    commands: Commands,
    executor: Arc<HeldExecutor>,
    writes: Arc<Mutex<Vec<Write>>>,
    deliveries: mpsc::Receiver<Delivery>,
}

impl Direct {
    /// The actor, with the run `r1` sent to it, whose first step makes `calls`. `structured` is
    /// what the run's render config says of its structured output.
    async fn run(
        script: Script,
        calls: &[(&str, &str)],
        stop_when: Value,
        structured: Option<Value>,
    ) -> Self {
        let tools = HoldingTools::default();
        assert!(tools.4.set(Arc::new(script)).is_ok());
        let steps = vec![calls_step(calls), text_step("last", "done")];
        let mut executor = HeldExecutor::new(steps, Arc::new(tools), None);
        executor.provider.render_config = structured;
        let executor = Arc::new(executor);
        let backend: &'static MemoryBackend = Box::leak(Box::default());
        let mut session = Session::create(
            backend,
            SessionAddr(ADDR.into()),
            triple(),
            &deployment(),
            false,
        )
        .await
        .unwrap();
        let writes = Arc::new(Mutex::new(Vec::new()));
        let kept = Arc::clone(&writes);
        session.add_append_observer(Box::new(move |appended| {
            let write = match appended {
                Appended::Records {
                    records, durable, ..
                } => Write {
                    records: records.iter().map(|record| record.name()).collect(),
                    durable,
                },
                Appended::Synced => Write {
                    records: Vec::new(),
                    durable: true,
                },
                Appended::Replaced => panic!("nothing reverts this session"),
            };
            kept.lock().unwrap().push(write);
        }));
        let parts = SharedParts::new(Box::new(MemoryParts::default()));
        let actor = StoreActor::new(bind(), session, executor.clone(), Box::new(parts.clone()))
            .with_readers(Arc::new(move || backend));
        let (commands, receiver) = mpsc::unbounded_channel();
        let commands = Commands::over(commands, backend);
        tokio::spawn(actor.serve(receiver));
        let deliveries = subscribe(&commands, FromCursor::Start, false).await;
        let plan = plan(false);
        let sent = send_planned(
            &commands,
            "r1",
            planned_request(stop_when),
            &plan.identity,
            plan.manifest.as_deref().cloned(),
        )
        .await;
        assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
        Self {
            backend,
            parts,
            commands,
            executor,
            writes,
            deliveries,
        }
    }

    fn script(&self) -> &Script {
        self.executor.tools.4.get().unwrap()
    }

    async fn cancel(&self) {
        let (reply, answer) = oneshot::channel();
        self.commands
            .send(LineageCmd::Cancel {
                run_id: RunId("r1".into()),
                at: broca_records::record::RunCancelAt::Now,
                reply,
            })
            .unwrap();
        assert_eq!(answer.await.unwrap(), CancelOutcome::Ack);
    }

    /// Both reads of `page`, the display one projected from it as `session.history` does.
    fn both(page: &broca_wire::SessionReadResponse) -> Shown {
        let rows: Vec<_> = page
            .messages
            .iter()
            .map(|message| json!({"row": crate::history::project(message, None)}))
            .collect();
        shown(
            &serde_json::to_value(page).unwrap(),
            &json!({ "messages": rows }),
        )
    }

    /// Both reads as the open actor serves them.
    async fn shown(&self) -> Shown {
        let request = opted_request(
            &BindIdentity::new("/project", "store-actor", "s1"),
            (None, None),
            (true, false, false),
        );
        let (reply, answer) = oneshot::channel();
        self.commands
            .send(LineageCmd::StoreRead {
                request: Box::new(StoreReadRequest::Page(PageRequest::of(&request))),
                reply,
            })
            .unwrap();
        let StoreReadOutcome::Served(reply) = answer.await.unwrap() else {
            panic!("the open actor answers from memory");
        };
        let StoreReadReply::Page(Ok(page)) = *reply else {
            panic!("a page answers a page");
        };
        Self::both(&page.response)
    }

    /// Both reads of the session as a module opening it from storage finds it.
    async fn reopened(&self) -> Shown {
        let view = Session::view(
            self.backend,
            SessionAddr(ADDR.into()),
            &triple(),
            &deployment(),
        )
        .await
        .unwrap();
        let request = opted_request(
            &BindIdentity::new("/project", "store-actor", "s1"),
            (None, None),
            (true, false, false),
        );
        let page = crate::store_read::serve_view(&view, &self.parts, &request)
            .await
            .unwrap();
        Self::both(&page)
    }

    /// Checks that the last `calls.len()` ends of the step's calls were stored by one durable
    /// write holding `end` after them, that what was written after it is `rest`, and that the
    /// live events and both reads tell every end of the step, `earlier` ones included.
    async fn ended_together(
        mut self,
        case: &str,
        earlier: usize,
        calls: &[Seen],
        end: &[&'static str],
        rest: &[Write],
    ) {
        idle(&self.commands).await;
        let writes = self.writes.lock().unwrap().clone();
        let ends = |write: &Write| {
            write
                .records
                .iter()
                .filter(|name| **name == "ToolOutcome")
                .count()
        };
        let at: Vec<_> = (0..writes.len())
            .filter(|at| ends(&writes[*at]) > 0)
            .collect();
        let last = *at.last().expect("the calls ended");
        assert_eq!(at.len(), 1 + earlier, "{case}: {writes:?}");
        assert!(writes[last].durable, "{case}");
        assert_eq!(ends(&writes[last]), calls.len() - earlier, "{case}");
        let after: Vec<_> = writes[last]
            .records
            .iter()
            .copied()
            .filter(|name| ["BatchEnd", "RunEnd"].contains(name))
            .collect();
        assert_eq!(after, end, "{case}: {:?}", writes[last]);
        assert_eq!(&writes[last + 1..], rest, "{case}: no other write or sync");

        let shown = self.shown().await;
        assert_eq!(shown.calls, calls, "{case}");
        assert!(shown.grouped, "{case}");
        assert_eq!(self.reopened().await, shown, "{case}");
        let mut live = Live {
            deliveries: std::mem::replace(&mut self.deliveries, mpsc::channel(1).1),
            ends: Vec::new(),
        };
        live.run_end().await;
        live.told(calls, &shown);
    }
}

fn step_count(n: u64) -> Value {
    json!([{"type": "step_count", "n": n}])
}

#[tokio::test]
async fn a_step_limit_ends_its_calls_and_the_run_in_one_write() {
    let run = Direct::run(
        Script::new(&[], &[]),
        &[("first", "read"), ("second", "say")],
        step_count(1),
        None,
    )
    .await;
    let calls = [
        ended("first", 0, "error", 47, Some("cancelled")),
        ended("second", 0, "error", 47, Some("cancelled")),
    ];
    run.ended_together("step limit", 0, &calls, &["BatchEnd", "RunEnd"], &[])
        .await;
}

/// The run completes at a step it was told to stop at, so the step's calls were interrupted
/// though nothing cancelled them.
#[tokio::test]
async fn a_stop_on_a_tool_call_ends_its_calls_and_the_run_in_one_write() {
    let run = Direct::run(
        Script::new(&[], &[]),
        &[("first", "read"), ("second", "say")],
        json!([{"type": "has_tool_call"}]),
        None,
    )
    .await;
    let calls = [
        ended("first", 0, "interrupted", 41, Some("interrupted")),
        ended("second", 0, "interrupted", 41, Some("interrupted")),
    ];
    run.ended_together("stop on a call", 0, &calls, &["BatchEnd", "RunEnd"], &[])
        .await;
}

#[tokio::test]
async fn a_cancel_before_dispatch_ends_its_calls_and_the_run_in_one_write() {
    let run = Direct::run(
        Script::new(&[], &[]),
        &[("first", "cut_in_hook"), ("second", "read")],
        step_count(9),
        None,
    )
    .await;
    broca_test_support::wait_for(
        "the hook is asked",
        run.script().in_hook.notified(),
        String::new,
    )
    .await;
    run.script().at(10);
    run.cancel().await;
    let calls = [
        ended("first", 10, "cancelled", 69, Some("cancelled")),
        ended("second", 10, "cancelled", 69, Some("cancelled")),
    ];
    run.ended_together("cancel", 0, &calls, &["BatchEnd", "RunEnd"], &[])
        .await;
}

/// A run parked on two held calls, its third call answered, is cancelled: its close-out ends
/// both held calls, the batch and the run together.
#[tokio::test]
async fn closing_a_parked_batch_ends_its_calls_and_the_run_in_one_write() {
    let run = Direct::run(
        Script::new(
            &[
                ("fast", Answer::Text("quick")),
                ("one", Answer::Held),
                ("two", Answer::Held),
            ],
            &[],
        ),
        &[("fast", "read"), ("one", "read"), ("two", "read")],
        step_count(9),
        None,
    )
    .await;
    run.script().all_sent(&["fast", "one", "two"]).await;
    idle(&run.commands).await;
    let parked = run.shown().await;
    assert_eq!(
        parked.calls,
        [
            ended("fast", 0, "ok", 5, None),
            running("one"),
            running("two"),
        ]
    );
    run.script().at(10);
    run.cancel().await;
    let calls = [
        ended("fast", 0, "ok", 5, None),
        ended("one", 10, "cancelled", 79, Some("cancelled")),
        ended("two", 10, "cancelled", 79, Some("cancelled")),
    ];
    run.ended_together("close-out", 1, &calls, &["BatchEnd", "RunEnd"], &[])
        .await;
}

/// The runner answers `submit_result` itself, without sending it anywhere, and skips its
/// sibling.
#[tokio::test]
async fn a_submitted_result_ends_its_calls_and_the_run_in_one_write() {
    let run = Direct::run(
        Script::new(&[], &[]),
        &[("submit", "submit_result"), ("sibling", "read")],
        step_count(9),
        Some(json!({"structured_output": {
            "mode": "submit_tool", "name": "result", "schema_jcs": "{\"type\":\"object\"}",
            "enforcement": "best_effort", "delivery": "unconstrained",
        }})),
    )
    .await;
    let calls = [
        ended("submit", 0, "ok", 43, None),
        ended("sibling", 0, "error", 85, Some("cancelled")),
    ];
    run.ended_together("submit", 0, &calls, &["BatchEnd", "RunEnd"], &[])
        .await;
}

/// No provider can be reached, so none of the step's calls is sent. They end with their batch,
/// and the run goes on.
#[tokio::test]
async fn an_unreachable_provider_ends_its_calls_with_their_batch() {
    let mut script = Script::new(&[], &[]);
    script.unavailable = true;
    let run = Direct::run(
        script,
        &[("first", "read"), ("second", "say")],
        step_count(9),
        None,
    )
    .await;
    idle(&run.commands).await;
    let writes = run.writes.lock().unwrap().clone();
    let last = writes
        .iter()
        .position(|write| write.records.contains(&"BatchEnd"))
        .unwrap();
    let rest = writes[last + 1..].to_vec();
    assert!(rest
        .iter()
        .all(|write| !write.records.contains(&"ToolOutcome")));
    let calls = [
        ended("first", 0, "error", 22, Some("not_executed")),
        ended("second", 0, "error", 22, Some("not_executed")),
    ];
    run.ended_together("unreachable", 0, &calls, &["BatchEnd"], &rest)
        .await;
}
