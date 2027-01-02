use std::{fmt, time::Duration};

use broca_session_store::backend::SessionBackend;
use tokio::time::Instant;

use super::{send_preview::SendPhases, Commands, Event, StoreActor};
use crate::store_timing::{actor_hold, command_kind, millis, run_request_kind, SLOW_HOLD};

macro_rules! send_phases {
    ($($phase:ident => $name:literal),+ $(,)?) => {
        #[derive(Clone, Copy)]
        pub(super) enum SendPhase { $($phase),+ }

        const SEND_PHASES: &[(SendPhase, &str)] = &[
            $((SendPhase::$phase, $name)),+
        ];
    };
}

send_phases! {
    ImportReceipt => "import_receipt",
    Retention => "retention",
    Scope => "scope",
    OrderedTemplate => "ordered_template",
    OrderedProjection => "ordered_projection",
    SenderLookup => "sender_lookup",
    QueueState => "queue_state",
    RecordedSend => "recorded_send",
    Keyed => "keyed",
    FrozenSettings => "frozen_settings",
    SignIn => "sign_in",
    Media => "media",
    Hooks => "hooks",
    HookWriter => "hook_writer",
    QueueLookup => "queue_lookup",
    QueueDedupe => "queue_dedupe",
    QueueWrite => "queue_write",
    SteerWrite => "steer_write",
    OrderedWrite => "ordered_write",
    InterruptSignal => "interrupt_signal",
    DrainExpire => "drain_expire",
    DrainSelect => "drain_select",
    DrainLoad => "drain_load",
    DrainEnd => "drain_end",
    RunMedia => "run_media",
    KeepWarm => "keep_warm",
    Exports => "exports",
    PauseRearm => "pause_rearm",
}

#[derive(Default)]
pub(super) struct SendDetails {
    pub(super) requested_delivery: Option<&'static str>,
    pub(super) delivery: Option<&'static str>,
    pub(super) branch: Option<&'static str>,
    times: [Option<Duration>; SEND_PHASES.len()],
}

impl SendDetails {
    pub(super) fn note(&mut self, phase: SendPhase, elapsed: Duration) {
        let time = &mut self.times[phase as usize];
        *time = Some(time.unwrap_or_default() + elapsed);
    }
}

impl fmt::Debug for SendDetails {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut map = out.debug_map();
        for &(phase, name) in SEND_PHASES {
            if let Some(time) = self.times[phase as usize] {
                map.entry(&name, &time.as_micros());
            }
        }
        map.finish()
    }
}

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
            | Self::SummaryBuilt(_)
            | Self::Warmed(_)
            | Self::IdleDeadline
            | Self::Collect
            | Self::AccountLimit(_)
            | Self::SignInsChanged
            | Self::RoutingChanged
            | Self::SpendLimit
            | Self::SpendRepeat(_)
            | Self::SpendRosterChanged
            | Self::QueuedSend
            | Self::QueuedExpiry
            | Self::KeyLoaded
            | Self::ListChecked
            | Self::StopAllOver
            | Self::RestartRetry
            | Self::TerminalRetry
            | Self::ModelReleased(_)
            | Self::VaultDeadline => None,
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
        // A preview only frees the actor while it can accept reads. A fenced mailbox or a
        // preview awaited from inside admission can still hold it.
        let preview = &phases.preview;
        let occupied = elapsed.saturating_sub(preview.readable_wait);
        if kind == "RunRequest::RidingRefresh" {
            if occupied > SLOW_HOLD {
                tracing::warn!(
                session_address = %self.session.address().0,
                kind,
                hold_ms = millis(occupied),
                elapsed_ms = millis(elapsed),
                queued_commands = commands.len(),
                preview_ms = millis(preview.total),
                preview_wait_ms = millis(preview.wait),
                snapshot_ms = millis(preview.history.snapshot),
                replay_ms = millis(preview.history.replay),
                render_ms = millis(preview.history.render),
                    "slow store actor hold"
                );
            } else {
                tracing::warn!(
                session_address = %self.session.address().0,
                kind,
                hold_ms = millis(occupied),
                elapsed_ms = millis(elapsed),
                queued_commands = commands.len(),
                preview_ms = millis(preview.total),
                preview_wait_ms = millis(preview.wait),
                snapshot_ms = millis(preview.history.snapshot),
                replay_ms = millis(preview.history.replay),
                render_ms = millis(preview.history.render),
                    "slow mid-run refresh preview"
                );
            }
            return;
        }
        if occupied > SLOW_HOLD {
            tracing::warn!(
                session_address = %self.session.address().0,
                kind,
                hold_ms = millis(occupied),
                elapsed_ms = millis(elapsed),
                requested_delivery = phases.details.requested_delivery.unwrap_or("unknown"),
                delivery = phases.details.delivery.unwrap_or("unknown"),
                branch = phases.details.branch.unwrap_or("admission"),
                phase_us = ?phases.details,
                queued_commands = commands.len(),
                plan_ms = millis(phases.plan),
                preview_ms = millis(preview.total),
                preview_wait_ms = millis(preview.wait),
                preview_readable_ms = millis(preview.readable_wait),
                snapshot_ms = millis(preview.history.snapshot),
                replay_ms = millis(preview.history.replay),
                render_ms = millis(preview.history.render),
                history_comparisons = preview.history.comparisons,
                previous_shape_warm = preview.history.previous_warm,
                previous_shape_cold = preview.history.previous_cold,
                route_family = preview.history.family.as_ref().map(broca_provider::spec::WireFamilyId::wire_name).unwrap_or("unknown"),
                candidate_body_bytes = preview.history.candidate.bytes,
                candidate_body_rows = preview.history.candidate.rows,
                joined_body_bytes = preview.history.joined.bytes,
                joined_body_rows = preview.history.joined.rows,
                wire_render_ms = millis(preview.history.wire_render),
                shape_ms = millis(preview.history.shape),
                hook_ms = millis(phases.hooks),
                recovery_ms = millis(phases.recovery),
                run_setup_ms = millis(phases.setup),
                "slow store actor hold"
            );
        } else {
            tracing::warn!(
                session_address = %self.session.address().0,
                kind,
                hold_ms = millis(occupied),
                elapsed_ms = millis(elapsed),
                requested_delivery = phases.details.requested_delivery.unwrap_or("unknown"),
                delivery = phases.details.delivery.unwrap_or("unknown"),
                branch = phases.details.branch.unwrap_or("admission"),
                phase_us = ?phases.details,
                queued_commands = commands.len(),
                plan_ms = millis(phases.plan),
                preview_ms = millis(preview.total),
                preview_wait_ms = millis(preview.wait),
                preview_readable_ms = millis(preview.readable_wait),
                snapshot_ms = millis(preview.history.snapshot),
                replay_ms = millis(preview.history.replay),
                render_ms = millis(preview.history.render),
                history_comparisons = preview.history.comparisons,
                previous_shape_warm = preview.history.previous_warm,
                previous_shape_cold = preview.history.previous_cold,
                route_family = preview.history.family.as_ref().map(broca_provider::spec::WireFamilyId::wire_name).unwrap_or("unknown"),
                candidate_body_bytes = preview.history.candidate.bytes,
                candidate_body_rows = preview.history.candidate.rows,
                joined_body_bytes = preview.history.joined.bytes,
                joined_body_rows = preview.history.joined.rows,
                wire_render_ms = millis(preview.history.wire_render),
                shape_ms = millis(preview.history.shape),
                hook_ms = millis(phases.hooks),
                recovery_ms = millis(phases.recovery),
                run_setup_ms = millis(phases.setup),
                "slow send preparation"
            );
        }
    }

    /// Sample the mailbox only for slow handlers. Time spent selecting a new command, or
    /// waiting to retry a deferred one, does not occupy this handler.
    pub(super) fn report_hold(&self, hold: Option<(&'static str, Instant)>, commands: &Commands) {
        if let Some((kind, started)) = hold {
            actor_hold(&self.session.address().0, kind, started, || commands.len());
        }
    }
}
