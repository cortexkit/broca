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
        .filter(|reason| needs_person(*reason, Some(run)))
        .or_else(|| held_for_person(run).map(|_| PauseReason::ToolHeld))
}

/// Whether only a person ends a pause for `reason`. For held tool calls that depends on the calls
/// that `run` has open.
pub fn needs_person(reason: PauseReason, run: Option<&Run>) -> bool {
    match reason {
        PauseReason::AuthRequired | PauseReason::SpendLimit => true,
        PauseReason::ToolHeld => run.is_some_and(|run| held_for_person(run).is_some()),
        _ => false,
    }
}

/// Since when a tool call of `run` waits for a person, the one that waits longest.
pub fn held_for_person(run: &Run) -> Option<u64> {
    let batch = run.open_batch.as_ref()?;
    let held = (0..batch.calls.len())
        .filter(|position| batch.state(*position) == CallState::ProviderHeld)
        .filter_map(|position| batch.held_reply(position));
    held.filter(|held| is_person_wait(&held.reason))
        .map(|held| held.held_at_ms)
        .min()
}

/// Whether the latest run is going on. A resumed run is, although the pause it was stopped with is
/// only cleared by its next step: it may first send the tool calls the stop kept back, which can
/// take an hour. For a run that a freeze keeps, the pause stands until a step follows: the process
/// that recorded the resume may have ended before the run went on.
pub fn run_goes_on(operations: &Operations) -> bool {
    operations.run_going && !keeps_run(operations)
}
