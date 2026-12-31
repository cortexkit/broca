//! Evidence and detached cleanup for a spending question abandoned at a durable end.

pub mod delivery;
pub mod evidence;
pub(crate) mod terminal;

// Both write formats that 0.4.304 is the first public version to read: record-fields/v37 (the mark of a
// run that goes on after a restart) and record-fields/v36 (a saved spending question).
pub const CLOSES_ENDED_CARDS: bool = true;
pub const WAITS_FOR_SPENDING_CHECKS: bool = true;

pub fn waits_for_spending_checks() -> bool {
    #[cfg(all(debug_assertions, feature = "test-hooks"))]
    if std::env::var_os("BROCA_TEST_HOOKS_SPEND_WAIT_V1").as_deref()
        == Some(std::ffi::OsStr::new("1"))
    {
        return true;
    }
    WAITS_FOR_SPENDING_CHECKS
}

#[cfg(test)]
mod spend_wait_switch_tests;

pub fn closes_ended_cards() -> bool {
    #[cfg(feature = "test-hooks")]
    if std::env::var_os("BROCA_TEST_HOOKS_ENDED_CARDS_V1").as_deref()
        == Some(std::ffi::OsStr::new("1"))
    {
        return true;
    }
    CLOSES_ENDED_CARDS
}

use crate::executor::RunExecutor;
use broca_protocol::{PauseReason, RunId};
use broca_session_store::backend::SessionBackend;
use broca_session_store::fold::operations::{Operations, Run};
use broca_session_store::record::{Record, SpendLimitPause};
use broca_session_store::session::Session;
use std::{
    sync::{Arc, OnceLock},
    time::Duration,
};

/// A process's activation result, shared by its executor and its service description and health.
#[derive(Clone, Default)]
pub struct Startup(Arc<OnceLock<Result<Arc<delivery::Controller>, &'static str>>>);

impl Startup {
    pub fn finish(&self, result: Result<Arc<delivery::Controller>, &'static str>) {
        assert!(
            self.0.set(result).is_ok(),
            "spending card startup runs once"
        );
    }

    pub fn controller(&self) -> Option<Arc<delivery::Controller>> {
        self.0.get()?.as_ref().ok().cloned()
    }

    pub fn health(&self) -> Option<serde_json::Value> {
        Some(match self.0.get()? {
            Ok(controller) => serde_json::json!(controller.counts()),
            Err(reason) => serde_json::json!({"reason": reason}),
        })
    }
}

pub(crate) type Abandoned = (RunId, SpendLimitPause);

pub(crate) fn paused_run(operations: &Operations) -> Option<&Run> {
    // Resumed marks the run going before its first StepStart clears the old pause.
    operations.run.as_ref().filter(|run| {
        !operations.run_going
            && run.finished.is_none()
            && run.paused == Some(PauseReason::SpendLimit)
    })
}

pub(crate) async fn current<B: SessionBackend>(
    session: &Session<B>,
    run_id: &str,
) -> Option<Abandoned> {
    paused_run(&session.operations).filter(|run| run.run_id == run_id)?;
    let pause = match session.newest_pause(run_id).await {
        Ok(pause) => pause,
        Err(error) => {
            tracing::warn!(target: "budget", run_id, ?error, "could not read the spending pause for card withdrawal");
            return None;
        }
    }?;
    pause
        .1
        .spend_limit
        .as_deref()
        .cloned()
        .map(|pause| (RunId(run_id.to_owned()), pause))
}

/// Read the pause before writing the terminal batch, which clears the run's paused state.
pub(crate) async fn before_append<B: SessionBackend>(
    session: &Session<B>,
    records: &[Record],
) -> Option<Abandoned> {
    let (end, ended) = records
        .iter()
        .enumerate()
        .find_map(|(index, record)| match record {
            Record::RunEnd(ended) => Some((index, ended)),
            _ => None,
        })?;
    for record in records[..end].iter().rev() {
        match record {
            Record::Pause(pause) if pause.run_id == ended.run_id => {
                return pause
                    .spend_limit
                    .as_deref()
                    .cloned()
                    .map(|pause| (RunId(ended.run_id.clone()), pause));
            }
            Record::RunStart(_) | Record::Resumed(_) | Record::StepStart(_) => return None,
            _ => {}
        }
    }
    current(session, &ended.run_id).await
}

pub(crate) fn withdraw(executor: &Arc<dyn RunExecutor>, (_, pause): Abandoned) {
    let executor = executor.clone();
    tokio::spawn(async move {
        let _ = tokio::time::timeout(
            Duration::from_secs(8),
            executor.withdraw_spend_limit(&pause),
        )
        .await;
    });
}

/// Crash trial only: marks that the process reached `place` when the trial wants its cut there.
#[cfg(all(debug_assertions, feature = "test-clock"))]
pub fn cut_here(place: &str) -> bool {
    let Some(marker) = std::env::var_os("BROCA_TEST_WITHDRAWAL_CUT") else {
        return false;
    };
    let here = std::env::var("BROCA_TEST_WITHDRAWAL_CUT_AT").as_deref() == Ok(place);
    if here {
        std::fs::File::create(marker).expect("mark the cut");
    }
    here
}
