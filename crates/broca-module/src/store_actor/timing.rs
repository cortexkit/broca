use broca_session_store::backend::SessionBackend;
use tokio::time::Instant;

use super::{send_preview::SendPhases, Commands, Event, StoreActor};
use crate::store_timing::{actor_hold, command_kind, millis, run_request_kind, SLOW_HOLD};

impl Event {
    pub(super) fn hold_kind(&self) -> Option<&'static str> {
        match self {
            Self::Command(Some(command)) => Some(command_kind(command)),
            Self::Request(Some(request)) => Some(run_request_kind(request)),
            Self::Done(_) => Some("Run::Done"),
            Self::KeptWarm(_) => Some("Run::KeptWarm"),
            Self::Command(None)
            | Self::Request(None)
            | Self::MediaBuilt(_)
            | Self::Warmed(_)
            | Self::IdleDeadline
            | Self::Collect
            | Self::AccountLimit(_)
            | Self::SpendLimit => None,
        }
    }
}

impl<B: SessionBackend> StoreActor<B> {
    pub(super) fn report_event_hold(
        &self,
        hold: Option<(&'static str, Instant)>,
        commands: &Commands,
        phases: &SendPhases,
    ) {
        let Some((kind @ ("Send" | "RunRequest::RidingRefresh"), started)) = hold else {
            self.report_hold(hold, commands);
            return;
        };
        let elapsed = started.elapsed();
        if elapsed <= SLOW_HOLD {
            return;
        }
        // While the preview task runs, this actor can answer reads but mutations still wait.
        let preview = &phases.preview;
        let occupied = elapsed.saturating_sub(preview.wait);
        let message = if occupied > SLOW_HOLD {
            "slow store actor hold"
        } else if kind == "Send" {
            "slow send preparation"
        } else {
            "slow mid-run refresh preview"
        };
        if kind == "RunRequest::RidingRefresh" {
            tracing::warn!(target: "broca.store_actor", session_address = %self.session.address().0,
                kind, hold_ms = millis(occupied), elapsed_ms = millis(elapsed),
                queued_commands = commands.len(), preview_ms = millis(preview.total),
                preview_wait_ms = millis(preview.wait), snapshot_ms = millis(preview.history.snapshot),
                replay_ms = millis(preview.history.replay), render_ms = millis(preview.history.render),
                "{message}");
            return;
        }
        tracing::warn!(target: "broca.store_actor", session_address = %self.session.address().0,
            kind, hold_ms = millis(occupied), elapsed_ms = millis(elapsed),
            queued_commands = commands.len(), plan_ms = millis(phases.plan), preview_ms = millis(preview.total),
            preview_wait_ms = millis(preview.wait), snapshot_ms = millis(preview.history.snapshot),
            replay_ms = millis(preview.history.replay), render_ms = millis(preview.history.render),
            hook_ms = millis(phases.hooks), recovery_ms = millis(phases.recovery),
            run_setup_ms = millis(phases.setup), "{message}");
    }

    /// Sample the mailbox only for slow handlers. Time spent selecting a new command, or
    /// waiting to retry a deferred one, does not occupy this handler.
    pub(super) fn report_hold(&self, hold: Option<(&'static str, Instant)>, commands: &Commands) {
        if let Some((kind, started)) = hold {
            actor_hold(&self.session.address().0, kind, started, || commands.len());
        }
    }
}
