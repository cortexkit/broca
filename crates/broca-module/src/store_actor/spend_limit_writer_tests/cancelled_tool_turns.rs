//! A person interrupts a turn that a restart stopped between the model's answer and its tool call,
//! with another message waiting to join it. The old turn ends, the waiting message joins its
//! conversation, and the interrupting message runs, wherever the process ends.

use super::waiting_messages::enough;
use super::*;
use broca_protocol::{RunFinishReason, ToolCallId};

const REPLACEMENT: &str = "replacement";

/// A run whose model asked for a tool before the process ended. The call wasn't sent, the run
/// waits for the restart to continue it, and a person's message waits to join it.
async fn stopped_before_its_call(name: &str) -> Fixture {
    let mut fixture = Fixture::new(name, Lane::Tool, enough()).await;
    let _admission = fixture.begin(RUN, broca_protocol::Delivery::Queue).await;
    let asked = |fixture: &Fixture| {
        let conversation = fixture.actor.session.conversation();
        conversation.open_tool_turn().is_some()
    };
    while !asked(&fixture) {
        assert!(fixture.serve(1).await);
    }
    let mut fixture = fixture.crash(None).await;
    let run = fixture.actor.unfinished_run().unwrap();
    assert_eq!(run.paused, Some(PauseReason::Restart));
    assert!(run.open_batch.is_none());
    assert!(asked(&fixture));
    fixture.steer().await;
    fixture
}

impl Fixture {
    async fn interrupt(&mut self) {
        let delivery = broca_protocol::Delivery::Interrupt;
        let reply = self.begin(REPLACEMENT, delivery).await.await.unwrap();
        assert!(matches!(reply, SendOutcome::Pending { .. }), "{reply:?}");
    }

    async fn assert_replaced(&self, label: &str) {
        let records = self.actor.session.open_log_records().await.unwrap();
        let mut results = Vec::new();
        let mut ends = Vec::new();
        for (_, record) in &records {
            match record {
                Record::ToolReply(reply) if reply.run_id == RUN => {
                    results.push(reply.result.clone());
                }
                Record::RunEnd(end) if end.run_id == RUN => ends.push(end.reason),
                _ => {}
            }
        }
        let not_run = broca_core::tool_results::not_dispatched_result(&ToolCallId("c1".into()));
        assert_eq!(results, [not_run], "{label}");
        assert_eq!(ends, [RunFinishReason::Cancelled], "{label}");
        assert_eq!(self.copies_in_conversation().await, 1, "{label}");
        let operations = self.actor.session.operations();
        assert!(operations.queue.is_empty(), "{label}");
        let run = operations.run.as_ref().unwrap();
        assert_eq!(
            (run.run_id.as_str(), run.finished),
            (REPLACEMENT, Some(RunFinishReason::Completed)),
            "{label}"
        );
    }
}

#[tokio::test]
async fn an_interrupt_ends_a_turn_that_a_restart_stopped_before_its_call() {
    let mut fixture = stopped_before_its_call("cancelled-turn").await;
    fixture.interrupt().await;
    fixture.actor.run_to_end().await;
    fixture.assert_replaced("no crash").await;
}

/// The process ends after each durable write that follows the interrupt. The first case is the
/// chat an earlier version left behind: the interrupt is queued and the old turn hasn't ended.
#[tokio::test]
async fn an_interrupted_tool_turn_comes_free_at_the_next_open_after_a_crash_at_any_write() {
    for served in 0_usize.. {
        let label = format!("cancelled-turn-crash-{served}");
        let mut fixture = stopped_before_its_call(&label).await;
        fixture.interrupt().await;
        let more = fixture.serve(served).await;
        let mut fixture = fixture.crash(None).await;
        fixture.actor.run_to_end().await;
        fixture.assert_replaced(&label).await;
        if !more {
            assert!(served > 0, "the old turn's end was never cut");
            break;
        }
    }
}
