//! When the history before a compaction cut is sealed: between two steps, never inside one.
//!
//! A seal moves every ledger record written so far out of the open log. The records of the step
//! in progress, its start first of all, are read back from the open log when a restart sends the
//! step again, when a crash cut its call, and when a subscriber resumes at one of its units. So
//! the step that applies a cut runs to its end on the log it started in, and the cut waits for the
//! next boundary: just before the next step starts, or after the run ended or paused between
//! steps. A cut still waiting when the process stops is sealed before the next step any process
//! starts.

use super::*;
use crate::compaction::{cut_to_seal, seal_at_cut, Ctx};

#[cfg(test)]
thread_local! {
    /// Has this thread's runs seal nothing, so a test can compare a session whose cuts were sealed
    /// with one that kept every message in its window.
    pub(crate) static NEVER_SEALS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Seals the history before the session's waiting cut, if there is one and no step is open.
/// Returns whether the window moved. A seal that fails is logged and leaves the cut waiting: the
/// run goes on with the longer log, and the next boundary tries again.
pub(super) async fn seal<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    ctx: &Ctx,
    after_input: bool,
) -> bool {
    // A process that is stopping has little time left; the next one seals before its first step.
    if seams.stop.is_cancelled() || seams.is_accepting_drain() {
        return false;
    }
    #[cfg(test)]
    if NEVER_SEALS.with(std::cell::Cell::get) {
        return false;
    }
    let Some(ordinal) = cut_to_seal(writer, ctx) else {
        return false;
    };
    match seal_before(writer, seams, ctx, ordinal, after_input).await {
        Ok(moved) => moved,
        Err(error) => {
            tracing::warn!(
                target: "compaction",
                session = %seams.bind.session,
                ?error,
                "the history before a compaction cut could not be sealed; the next step boundary tries again",
            );
            false
        }
    }
}

async fn seal_before<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    ctx: &Ctx,
    ordinal: u64,
    after_input: bool,
) -> Result<bool, LoopError> {
    if step_is_open(writer).await? {
        return Ok(false);
    }
    let start = writer.conversation().window_start();
    seal_at_cut(writer, seams, ctx, ordinal, after_input).await?;
    let sealed_from = writer.conversation().window_start();
    ctx.session.sealed_at(ordinal, sealed_from);
    Ok(sealed_from != start)
}

/// Whether the latest run is inside a step: its next step has a start, or its last step's calls
/// aren't all answered.
async fn step_is_open<W: Writer>(writer: &W) -> Result<bool, LoopError> {
    let Some(run) = writer
        .operations()
        .run
        .as_ref()
        .filter(|run| run.finished.is_none())
    else {
        return Ok(false);
    };
    if run.open_batch.is_some() || writer.conversation().open_tool_turn().is_some() {
        return Ok(true);
    }
    let step_id = run.completed_steps + 1;
    Ok(writer.open_log_records().await?.iter().any(|(_, record)| {
        matches!(record, Record::StepStart(start)
            if start.run_id == run.run_id && start.step_id == step_id)
    }))
}
