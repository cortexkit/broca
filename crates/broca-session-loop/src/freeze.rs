//! What a freeze for a move to another harness does to the session's unfinished run.
//!
//! What the session accepted before the freeze still finishes. A run that waits for a restart, for
//! an account's limit or for a tool's late result goes on by itself, as it would without the
//! freeze. Only a run that needs a person stays where it is until the freeze is lifted, also when
//! the person has answered in the meantime.
//!
//! Once no run is left and nothing queued can start one, the coordinator is told that the session
//! is idle. The session takes no new messages, so nothing starts after that. Both facts are in the
//! session's own records, so a restart changes neither.

use broca_protocol::PauseReason;
use broca_session_store::fold::operations::{CallState, Operations, Run};
use cortexkit_role_tool_provider::result::is_person_wait;

/// Whether the session is frozen and its unfinished run stays where it is until the freeze is
/// lifted, because the run can't go on without a person.
pub fn keeps_run(operations: &Operations) -> bool {
    operations.harness_freeze.is_some()
        && operations
            .run
            .as_ref()
            .is_some_and(|run| run.finished.is_none() && person_pause(run).is_some())
}

/// The pause of `run` that only a person ends: a sign-in, a spending limit, or a tool call whose
/// provider said that a person must act. Such a call counts until the run has its outcome, also
/// when the provider's answer is already saved. While it does, the whole batch stays: another
/// call's result alone wouldn't let the run take its next step.
pub fn person_pause(run: &Run) -> Option<PauseReason> {
    run.paused
        .filter(|reason| matches!(reason, PauseReason::AuthRequired | PauseReason::SpendLimit))
        .or_else(|| held_for_person(run).then_some(PauseReason::ToolHeld))
}

fn held_for_person(run: &Run) -> bool {
    run.open_batch.as_ref().is_some_and(|batch| {
        (0..batch.calls.len()).any(|position| {
            batch.state(position) == CallState::ProviderHeld
                && batch
                    .held_reply(position)
                    .is_some_and(|held| is_person_wait(&held.reason))
        })
    })
}

/// Whether the latest run is going on. A resumed run is, although the pause it was stopped with is
/// only cleared by its next step: it may first send the tool calls the stop kept back, which can
/// take an hour. For a run that a freeze keeps, the pause stands until a step follows: the process
/// that recorded the resume may have ended before the run went on.
pub fn run_goes_on(operations: &Operations) -> bool {
    operations.run_going && !keeps_run(operations)
}
