//! What opening a session does with the work it finds unfinished, decided from the session's
//! folded state alone, so that a read without an actor predicts the same.

use broca_session_store::fold::operations::{Operations, Resolution, Run};

use broca_session_loop::freeze::keeps_run;
use broca_session_loop::run::only_ends;

use crate::executor::StoreRunMode;

/// What opening the session does with its unfinished latest run `run` before it takes any
/// command: seal it as a crash's orphan, which pauses it for the restart when it continues
/// after a cut (`broca_session_loop::run::continues_after_cut`), or resume it to its end. `None`
/// leaves it as it is: a sign-in/account pause, or one waiting on calls a provider holds. A
/// restart pause has a resume mode whose actor waits for registration readiness. A held batch
/// with every result already durable resumes to finish its barrier. A run that gave up its scope
/// before the crash resumes only to end (`broca_session_loop::run::only_ends`): nothing it waits
/// for could let it go on, and the calls that providers still hold are withdrawn with that end.
/// A read of the session that no actor holds predicts the run's end from this same decision
/// (`store_status`), so what it serves is what the next open records. `kept` says that a freeze for a move to another harness
/// keeps the run until it is lifted (`broca_session_loop::freeze::keeps_run`).
pub(crate) fn recovery_mode(run: &Run, kept: bool) -> Option<StoreRunMode> {
    if kept {
        return super::harness_freeze::recovery_mode(run);
    }
    if run.finished.is_none() && run.cancel.is_some() {
        return Some(StoreRunMode::Resume);
    }
    if only_ends(run) {
        return Some(StoreRunMode::Resume);
    }
    match run.resolution() {
        Resolution::Resume | Resolution::Interrupted(_) => Some(match run.cancel {
            None => StoreRunMode::Seal(broca_core::seal::SealCause::CrashOrphan),
            Some(_) => StoreRunMode::Resume,
        }),
        Resolution::Idle(_) => Some(StoreRunMode::Resume),
        Resolution::ProviderHeld(waiting) if waiting.is_empty() => Some(StoreRunMode::Resume),
        Resolution::Paused(broca_protocol::PauseReason::Restart) => Some(StoreRunMode::Resume),
        Resolution::ProviderHeld(_) | Resolution::Paused(_) => None,
    }
}

/// An interrupt can end an ordinary pause on open; provider-held calls stay parked until
/// their late results arrive, and a pause that a freeze keeps stays as well. Reads and the actor
/// must agree on this queued-work exception.
pub(crate) fn pause_interrupt_waits(operations: &Operations) -> bool {
    !keeps_run(operations)
        && operations
            .run
            .as_ref()
            .filter(|run| run.finished.is_none())
            .and_then(|run| run.paused)
            .is_some_and(|reason| reason != broca_protocol::PauseReason::ToolHeld)
        && operations
            .queue
            .first()
            .is_some_and(|first| first.interrupt)
}

/// Whether opening the session leaves its run waiting on held calls, and records that when no
/// pause says so yet. A run that a freeze keeps for a sign-in or a spending limit stays in that
/// pause: what it needs first is the person. One that gave up its scope waits for nothing, unless
/// a freeze keeps it.
pub(super) fn waits_on_hold(run: &Run, kept: bool) -> bool {
    use broca_protocol::PauseReason;
    matches!(run.resolution(), Resolution::ProviderHeld(waiting) if !waiting.is_empty())
        && (kept || !only_ends(run))
        && !(kept
            && matches!(
                run.paused,
                Some(PauseReason::AuthRequired | PauseReason::SpendLimit)
            ))
}

pub(crate) fn recovery_changes_reads(operations: &Operations) -> bool {
    match operations.run.as_ref().filter(|run| run.finished.is_none()) {
        Some(run) => {
            // Use the actor's seal/resume decision. Two more things change the state before a
            // read can answer it: a queued interrupt, and a run waiting on held calls whose pause
            // a crash kept from being written, which opening the session writes.
            let kept = keeps_run(operations);
            recovery_mode(run, kept).is_some()
                || pause_interrupt_waits(operations)
                || (run.paused != Some(broca_protocol::PauseReason::ToolHeld)
                    && waits_on_hold(run, kept))
        }
        None => {
            let now = broca_core::clock::epoch_millis();
            operations
                .queue
                .iter()
                .any(|pending| crate::store_open::recovery::opening_drains(pending, now))
        }
    }
}
