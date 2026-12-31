//! A new run whose input a module refused ends with that refusal and never reaches the model,
//! whatever else holds the run's start and wherever the process ends.

use super::waiting_messages::enough;
use super::*;
use broca_protocol::RunFinishReason;

impl Fixture {
    async fn refusing_input(name: &str, lane: Lane) -> Self {
        let fixture = Self::new(name, lane, enough()).await;
        let refused = &fixture.executor.input_refused;
        refused.store(true, Ordering::SeqCst);
        fixture
    }

    /// Whether the session holds the refused run. The run is over then, with the refusal as its
    /// error, and the model was never asked.
    fn holds_refused_run(&self, label: &str) -> bool {
        assert_eq!(self.count_sends(), 0, "{label}");
        let Some(run) = self.actor.session.operations().run.as_ref() else {
            return false;
        };
        assert_eq!(run.finished, Some(RunFinishReason::Error), "{label}");
        assert_eq!(run.paused, None, "{label}");
        let error = run.end_error.as_ref().expect("the run's error");
        assert_eq!(
            error["provider_code"],
            cortexkit_role_llm_runner::errors::PRE_USER_UNAVAILABLE,
            "{label}"
        );
        true
    }
}

/// Routing refuses the same run at a spending limit. The limit clears later, which wakes a run
/// that waits for it, so the refused run must not be waiting.
#[tokio::test]
async fn a_refused_input_ends_its_run_even_when_a_spending_limit_would_pause_it() {
    let mut fixture = Fixture::refusing_input("refused-at-limit", Lane::Admission).await;
    fixture.start().await;
    assert!(fixture.holds_refused_run("at the limit"));
    assert_unused_admission(&fixture, Some(RUN)).await;
    assert_eq!(fixture.actor.spend_deadline(), None);
    for now in [START + 60_000, RESET] {
        fixture.tick(now).await;
    }
    assert!(fixture.holds_refused_run("after the limit cleared"));
    assert!(fixture.executor.budget.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_refused_input_without_a_routing_question_has_nothing_to_withdraw() {
    let mut fixture = Fixture::refusing_input("refused-no-card", Lane::Api).await;
    fixture.start().await;
    assert!(fixture.holds_refused_run("no routing question"));
    assert_unused_admission(&fixture, None).await;
}

/// The process ends after each durable write of the refused run, and the next one opens the
/// session and continues what it finds.
#[tokio::test]
async fn a_refused_input_never_reaches_the_model_after_a_crash_at_any_write() {
    let mut held = 0;
    for served in 0_usize.. {
        let label = format!("refused-crash-{served}");
        let mut fixture = Fixture::refusing_input(&label, Lane::Api).await;
        let _admission = fixture.begin(RUN, broca_protocol::Delivery::Queue).await;
        let more = fixture.serve(served).await;
        let mut fixture = fixture.crash(None).await;
        fixture.go_on().await;
        held += usize::from(fixture.holds_refused_run(&label));
        if !more {
            break;
        }
    }
    assert!(held > 0, "no crash came after the run's start");
}
