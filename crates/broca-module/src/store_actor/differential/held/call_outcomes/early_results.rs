//! The late result of a held call that arrives while other calls of its step still run. The chat
//! keeps it at once, and only then may the provider forget it: a provider keeps a result for a
//! limited time, and a step can run for longer than that.

use super::super::harness_freeze::{freeze_live, thaw_parked};
use super::super::intake::Intake;
use super::*;
use broca_core::tool_plane::ProviderHeldReply;
use broca_records::record::RunCancelAt;
use broca_session_store::record::CallOutcome;

mod files;

const LATE: &str = "late answer from event-1";

/// The calls the runner asked their provider to give up.
#[derive(Default)]
struct Withdrawn(Mutex<Vec<String>>);

#[async_trait]
impl crate::held_slots::HeldWithdrawal for Withdrawn {
    async fn withdraw(&self, call: &ProviderHeldReply) -> Result<(), String> {
        self.0.lock().unwrap().push(call.tool_call_id.0.clone());
        Ok(())
    }

    async fn withdraw_after_scope_end(&self, _: &ProviderHeldReply) -> Result<(), String> {
        unreachable!("these runs have no scope")
    }
}

/// A run in a step with `calls`. Those named `held…` are held; `slow` runs until the test lets it
/// answer.
struct Step {
    side: Side,
    withdrawn: Arc<Withdrawn>,
}

impl Step {
    async fn new(calls: &[&'static str], for_person: &[&'static str]) -> Self {
        let answers: Vec<_> = calls
            .iter()
            .map(|id| match *id {
                "slow" => ("slow", Answer::Text("done slowly")),
                held => (held, Answer::Held),
            })
            .collect();
        let made: Vec<_> = calls.iter().map(|id| (*id, "read")).collect();
        let text_step = super::super::super::super::tests::text_step;
        let side = Side::scripted(
            Cipher::XChaCha20Poly1305,
            Script::new(&answers, &["slow"]),
            vec![
                calls_step(&made),
                text_step("last", "done"),
                text_step("next", "done again"),
            ],
        )
        .await;
        *side.executor.tools.5.lock().unwrap() = Some(LiveHeld {
            slots: side.executor.slots.clone(),
            sibling: RunCut::default(),
        });
        *side.executor.tools.6.lock().unwrap() = for_person.to_vec();
        let withdrawn = Arc::new(Withdrawn::default());
        side.executor.slots.with_withdrawals(withdrawn.clone());
        side.send_planned_as(false, Some(owner())).await;
        side.script().all_sent(calls).await;
        let held = calls.iter().filter(|id| **id != "slow").count();
        let step = Self { side, withdrawn };
        step.until_held(held).await;
        step
    }

    async fn until_held(&self, count: usize) {
        broca_test_support::wait_until("the provider holds its calls", || async {
            let status = self.side.status().await;
            match status["held_calls"].as_array().map_or(0, Vec::len) == count {
                true => Ok(()),
                false => Err(status.to_string()),
            }
        })
        .await;
    }

    /// The provider's feed with one entry, the late result of the call `id`.
    async fn feed(&self, id: &str) -> Intake {
        feed_of(&self.side, self.side.script().sent_key(id)).await
    }

    async fn ended(&self, state: &str) {
        until_state(&self.side, state).await;
    }

    async fn pauses(&self) -> usize {
        let records = self.side.records().await;
        let pauses = records.iter().filter(|r| matches!(r, Record::Pause(_)));
        pauses.count()
    }
}

async fn feed_of(side: &Side, key: String) -> Intake {
    let rig = Intake::for_key(side, key).await;
    rig.feed.entries.lock().unwrap().truncate(1);
    rig
}

async fn until_state(side: &Side, state: &str) {
    broca_test_support::wait_until("the run's state", || async {
        let status = side.status().await;
        match status["state"] == state {
            true => Ok(()),
            false => Err(format!("wanted {state}: {status}")),
        }
    })
    .await;
    side.idle().await;
}

/// The tool results of the model's request `at`, in their order, without the advice that the
/// runner adds to a result it has seen before.
fn told(side: &Side, at: usize) -> Vec<(String, String)> {
    let calls = side.executor.provider.inner.calls();
    let content = calls[at].prompt.iter().flat_map(|message| &message.content);
    let results = content.filter_map(|block| match block {
        ContentBlock::ToolResult(result) => Some((
            result.tool_call_id.0.clone(),
            without_advice(&result.output),
        )),
        _ => None,
    });
    results.collect()
}

fn without_advice(output: &ToolOutput) -> String {
    let text = output.model_text();
    let end = text.find("\n\nTool repetition guidance");
    text[..end.unwrap_or(text.len())].to_owned()
}

async fn outcomes(side: &Side) -> Vec<(String, CallOutcome)> {
    let outcomes = side.outcomes().await.into_iter();
    outcomes
        .map(|outcome| (outcome.tool_call_id.0, outcome.outcome))
        .collect()
}

fn completed(id: &str) -> (String, CallOutcome) {
    (id.into(), CallOutcome::Completed)
}

fn result(id: &str, text: &str) -> (String, String) {
    (id.into(), text.into())
}

/// The provider never serves the entry again. The run still goes on by itself, without a pause and
/// with both results in the order of the calls, and nothing says any longer that it waits.
#[tokio::test]
async fn a_late_result_is_kept_while_a_sibling_runs_and_the_run_goes_on_without_the_feed() {
    for calls in [["held", "slow"], ["slow", "held"]] {
        let step = Step::new(&calls, &[]).await;
        let side = &step.side;
        let mut live = Live::of(side).await;
        let rig = step.feed("held").await;
        rig.tick().await;
        assert_eq!(rig.acks(), 1);
        assert_eq!(outcomes(side).await, [completed("held")]);
        let status = side.status().await;
        assert_eq!(status["state"], "active");
        assert!(status.get("held_calls").is_none(), "{status}");
        assert!(!status.to_string().contains("tool_held"), "{status}");

        rig.feed.entries.lock().unwrap().clear();
        side.script().let_answer("slow");
        step.ended("completed").await;
        let mut wanted = vec![result("held", LATE), result("slow", "done slowly")];
        if calls[0] == "slow" {
            wanted.reverse();
        }
        assert_eq!(told(side, 1), wanted);
        assert_eq!(step.pauses().await, 0);
        assert_eq!(rig.delivery.calls.load(Ordering::SeqCst), 1);
        assert!(side.executor.slots.is_empty());

        live.run_end().await;
        let waits: Vec<bool> = live
            .units
            .iter()
            .filter_map(|control| match &control.1 {
                Some(ControlUnit::Status { status, .. }) => Some(!status.held_calls().is_empty()),
                _ => None,
            })
            .collect();
        assert_eq!(
            waits,
            [true, false],
            "one event says it waits, one that it doesn't"
        );
        drop(live);
        assert!(side.registry.stop_and_seal().await);
    }
}

/// With both held calls answered the step ends without a pause. With one still open the run pauses
/// once, as it does today, and that call's result takes it on.
#[tokio::test]
async fn the_run_pauses_only_for_a_held_call_that_has_no_result() {
    for both in [true, false] {
        let step = Step::new(&["held", "slow", "held_too"], &[]).await;
        let side = &step.side;
        step.feed("held").await.tick().await;
        if both {
            step.feed("held_too").await.tick().await;
        }
        side.script().let_answer("slow");
        if !both {
            side.idle().await;
            let status = side.status().await;
            let held = status["held_calls"].as_array().unwrap();
            assert_eq!(held.len(), 1, "{status}");
            assert_eq!(held[0]["call_key"], side.script().sent_key("held_too"));
            let kinds: Vec<_> = side.records().await.iter().map(kind).collect();
            assert_eq!(kinds.last().unwrap(), "Pause");
            assert_eq!(step.pauses().await, 1, "{kinds:?}");
            step.feed("held_too").await.tick().await;
        }
        step.ended("completed").await;
        assert_eq!(step.pauses().await, usize::from(!both));
        assert_eq!(
            told(side, 1),
            [
                result("held", LATE),
                result("slow", "done slowly"),
                result("held_too", LATE)
            ]
        );
        assert_eq!(side.executor.provider.inner.calls().len(), 2);
        assert!(side.registry.stop_and_seal().await);
    }
}

fn kind(record: &Record) -> String {
    let text = format!("{record:?}");
    let end = text.find(['(', ' ']).unwrap_or(text.len());
    text[..end].to_owned()
}

/// The result arrives when the run has already decided to pause for the call, and its task hasn't
/// ended yet. No batch takes it from the slot any more, so the run has to be taken up again for it
/// as soon as it is parked. The provider doesn't serve the entry a second time.
#[tokio::test]
async fn a_result_that_arrives_while_the_run_parks_takes_the_run_on() {
    use broca_core::tool_plane::ProviderHeldLifecycle;
    let step = Step::new(&["held", "slow"], &[]).await;
    let side = &step.side;
    let parking = RunCut::default();
    *side.executor.after_held_pause.lock().unwrap() = Some(parking.clone());
    side.script().let_answer("slow");
    parking.wait("the run has paused and not ended").await;

    let rig = step.feed("held").await;
    let key = side.script().sent_key("held");
    let ((), ()) = tokio::join!(rig.tick(), async {
        broca_test_support::wait_until("the result is handed over", || async {
            match side.executor.slots.result_waits(&side.key, &key) {
                true => Ok(()),
                false => Err("the slot is empty".into()),
            }
        })
        .await;
        assert_eq!(outcomes(side).await, [completed("slow")]);
        rig.feed.entries.lock().unwrap().clear();
        parking.proceed.notify_one();
        step.ended("completed").await;
    });
    assert_eq!(rig.acks(), 1);
    assert_eq!(rig.delivery.calls.load(Ordering::SeqCst), 1);
    let wanted = [result("held", LATE), result("slow", "done slowly")];
    assert_eq!(told(side, 1), wanted);
    assert_eq!(step.pauses().await, 1);
    assert!(side.registry.stop_and_seal().await);
}

/// The process ends while the sibling still runs, before or after the provider heard that its
/// result is kept. The next process ends the run, as it does whenever a call was still running, and
/// the held call keeps its real result. Serving the entry again changes nothing.
#[tokio::test]
async fn a_crash_after_the_result_was_kept_loses_it_neither_before_nor_after_the_ack() {
    for acknowledged in [false, true] {
        let step = Step::new(&["held", "slow"], &[]).await;
        let rig = step.feed("held").await;
        rig.refuse_acks(!acknowledged);
        assert_eq!(rig.try_tick().await.is_ok(), acknowledged);
        assert_eq!(rig.acks(), usize::from(acknowledged));

        let next = step.side.restarted().await;
        let sweep = next.registry.recover_store_crash_orphans().await.unwrap();
        assert!(sweep.failed.is_empty(), "{sweep:?}");
        until_state(&next, "interrupted").await;
        let ends = [completed("held"), ("slow".into(), CallOutcome::Unknown)];
        assert_eq!(outcomes(&next).await, ends);

        let rig = feed_of(&next, step.side.script().sent_key("held")).await;
        rig.tick().await;
        assert_eq!(rig.delivery.calls.load(Ordering::SeqCst), 0);
        assert_eq!(rig.acks(), 1);
        assert_eq!(outcomes(&next).await, ends);

        // The next turn's model sees the result that was kept.
        next.send_run("r2").await;
        next.idle().await;
        assert_eq!(told(&next, 0)[0], result("held", LATE));
        assert!(next.registry.stop_and_seal().await);
        step.side.script().let_answer("slow");
        assert!(step.side.registry.stop_and_seal().await);
    }
}

/// A planned restart takes the run on after the step: no call is sent again.
#[tokio::test]
async fn a_restart_goes_on_with_the_kept_result() {
    let step = Step::new(&["held", "slow"], &[]).await;
    step.feed("held").await.tick().await;
    step.side.registry.begin_stop();
    step.side.script().let_answer("slow");
    step.side.idle().await;
    assert!(step.side.registry.stop_and_seal().await);
    let records = step.side.records().await;
    let for_restart = |record: &&Record| {
        matches!(record, Record::Pause(pause)
            if pause.reason == broca_protocol::PauseReason::Restart)
    };
    assert_eq!(records.iter().filter(for_restart).count(), 1);
    assert_eq!(step.pauses().await, 1);

    let next = step.side.restarted().await;
    next.registry.enable_restart_resumes();
    next.registry.recover_store_crash_orphans().await.unwrap();
    until_state(&next, "completed").await;
    let wanted = [result("held", LATE), result("slow", "done slowly")];
    assert_eq!(told(&next, 0), wanted);
    // `sent_key` refuses a call that was sent twice.
    next.script().sent_key("held");
    next.script().sent_key("slow");
    assert!(next.registry.stop_and_seal().await);
}

/// A cancel, a stop at the step's end and a message that interrupts end the run as they do for a
/// call that answered live: the kept result stays in the chat, a later turn's model sees it, and
/// its provider isn't asked to give the call up.
#[tokio::test]
async fn an_ended_run_keeps_the_late_result_like_a_live_one() {
    for by in ["cancel", "stop", "message"] {
        let step = Step::new(&["held", "slow", "held_open"], &[]).await;
        let side = &step.side;
        step.feed("held").await.tick().await;
        match by {
            "cancel" => side.cancel().await,
            "stop" => {
                let run = RunId("r1".into());
                let at = RunCancelAt::StepBoundary;
                let stopped = side.registry.route_cancel_at(&side.key, run, at).await;
                assert_eq!(stopped.unwrap(), CancelOutcome::Ack);
            }
            _ => {
                let mut message = request("stop and do this");
                message.tools = None;
                message.principal = Some(owner());
                let sent = side.registry.route_submission(
                    &side.key,
                    crate::session_cmd::ActorSend {
                        opening_agent_id: None,
                        list_wait: Default::default(),
                        session_class: None,
                        retention: None,
                        stop_sequences_named: false,
                        conversation_key: None,
                        title: None,
                        run_id: Some(RunId("r2".into())),
                        request: Box::new(message),
                        kind: RunKind::FreshOrResume,
                        key: SendKey::Minted,
                        skip_materialization: false,
                        delivery: broca_protocol::Delivery::Interrupt,
                        plan: None,
                        order: None,
                    },
                );
                let sent = sent.await.unwrap();
                assert!(!matches!(sent, SendOutcome::Error(_)), "{sent:?}");
            }
        }
        side.script().let_answer("slow");
        until_state(side, "cancelled").await;
        let ends = outcomes(side).await;
        assert_eq!(ends[0], completed("held"), "{by}");
        assert_eq!(ends.len(), 3, "{by}: {ends:?}");
        if by != "message" {
            side.send_run("r2").await;
        }
        side.idle().await;
        assert_eq!(told(side, 1)[0], result("held", LATE), "{by}");
        let withdrawn = step.withdrawn.0.lock().unwrap().clone();
        assert!(!withdrawn.contains(&"held".into()), "{by}: {withdrawn:?}");
        assert!(side.registry.stop_and_seal().await);
    }
}

/// A stop at the step's end while one call runs and one is held: the run ends when the running call
/// has answered, and the held call's provider is asked once to give it up. An approval that nobody
/// waits for any more would otherwise stay open.
#[tokio::test]
async fn a_stop_ends_the_run_and_gives_up_the_call_that_is_still_held() {
    let step = Step::new(&["slow", "held"], &["held"]).await;
    let side = &step.side;
    // Reached only by a run that reports a pause for its held call.
    let paused = RunCut::default();
    *side.executor.after_held_pause.lock().unwrap() = Some(paused);
    let (run, at) = (RunId("r1".into()), RunCancelAt::StepBoundary);
    let stopped = side.registry.route_cancel_at(&side.key, run, at).await;
    assert_eq!(stopped.unwrap(), CancelOutcome::Ack);
    side.script().let_answer("slow");
    step.ended("cancelled").await;
    assert_eq!(*step.withdrawn.0.lock().unwrap(), ["held"]);
    assert!(
        side.executor.after_held_pause.lock().unwrap().is_some(),
        "the run was reported as paused"
    );
    let records = side.records().await;
    let ends = records.iter().filter(|r| matches!(r, Record::RunEnd(_)));
    assert_eq!((ends.count(), step.pauses().await), (1, 0));
    assert!(side.registry.stop_and_seal().await);
}

/// A freeze for a move lets a running turn finish, with the result that was kept before it. A
/// result that arrives under the freeze is kept in the same way.
#[tokio::test]
async fn a_frozen_run_finishes_with_the_kept_result() {
    for frozen_first in [false, true] {
        let step = Step::new(&["held", "slow"], &[]).await;
        let side = &step.side;
        let actor = side.registry.actor_for(&side.key).await.unwrap();
        if frozen_first {
            assert_eq!(freeze_live(&actor).await.paused, None);
        }
        let rig = step.feed("held").await;
        rig.tick().await;
        assert_eq!(rig.acks(), 1);
        assert_eq!(freeze_live(&actor).await.paused, None);
        side.script().let_answer("slow");
        step.ended("completed").await;
        assert_eq!(
            told(side, 1),
            [result("held", LATE), result("slow", "done slowly")]
        );
        assert_eq!(step.pauses().await, 0);
        assert!(side.registry.stop_and_seal().await);
    }
}

/// A run that needs a person stays where it is under a freeze. Its result waits at the provider
/// until the step has nothing running left, and is then saved for the thaw.
#[tokio::test]
async fn a_frozen_run_that_needs_a_person_takes_no_result_while_a_sibling_runs() {
    let step = Step::new(&["held", "slow"], &["held"]).await;
    let side = &step.side;
    let actor = side.registry.actor_for(&side.key).await.unwrap();
    freeze_live(&actor).await;
    let rig = step.feed("held").await;
    rig.tick().await;
    assert_eq!((rig.acks(), outcomes(side).await.len()), (0, 0));
    assert_eq!(rig.delivery.calls.load(Ordering::SeqCst), 0);

    side.script().let_answer("slow");
    side.idle().await;
    rig.tick().await;
    assert_eq!(rig.acks(), 1);
    assert_eq!(outcomes(side).await, [completed("slow")]);
    side.registry.enable_restart_resumes();
    thaw_parked(side, &actor).await;
    step.ended("completed").await;
    assert_eq!(
        told(side, 1),
        [result("held", LATE), result("slow", "done slowly")]
    );
    assert!(side.registry.stop_and_seal().await);
}

/// A step whose calls are all held stores and sends what it did before a late result was kept while
/// other calls run. The pins were recorded with the code from before that change, commit
/// `36289c4ad`: recorded with this code, they would only compare it with itself.
#[tokio::test]
async fn a_step_of_held_calls_only_is_unchanged() {
    use broca_test_support::pins::Text;
    let step = Step::new(&["held", "held_too"], &[]).await;
    let side = &step.side;
    side.idle().await;
    for id in ["held", "held_too"] {
        step.feed(id).await.tick().await;
        side.idle().await;
        // A chat that waits for a result can close meanwhile, and is then opened again for it.
        // Only the first opening always comes.
        let mut kinds: Vec<_> = side.records().await.iter().map(kind).collect();
        let first = kinds.remove(0);
        kinds.retain(|kind| *kind != first);
        kinds.insert(0, first);
        broca_test_support::pin!("records", Text(kinds.join("\n")));
    }
    step.ended("completed").await;
    let calls = side.executor.provider.inner.calls();
    assert_eq!(calls.len(), 2);
    for call in &calls {
        let said: Vec<_> = call.prompt.iter().map(|m| (&m.role, &m.content)).collect();
        let said = serde_json::to_string_pretty(&said).unwrap();
        broca_test_support::pin!("request", Text(said));
    }
    broca_test_support::pins_checked!();
    assert!(side.registry.stop_and_seal().await);
}
