//! Evidence and detached cleanup for a spending question abandoned at a durable end.

pub mod delivery;
pub mod evidence;
pub(crate) mod terminal;

// The restart mark raises the session format to record-fields/v37. A public release
// that can read that format must be available before a shipping build writes it.
pub const CLOSES_ENDED_CARDS: bool = false;
pub const WAITS_FOR_SPENDING_CHECKS: bool = false;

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
