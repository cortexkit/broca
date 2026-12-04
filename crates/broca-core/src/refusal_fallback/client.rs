//! The `client`-mode refusal round: pure transitions over the recorded schedule, as the run
//! loop applies them live and replay folds them.
//!
//! In client mode a refusal on a routed category is retried in the same request on the first
//! fallback target that can take it. When the retry is served, a round starts on that target and
//! the retry counts as its first response. When the refused answer had already streamed content
//! and can't be continued (or the refusal came after a tool call), the refusal stands for its
//! step and the round starts with the next request instead (a deferred round). Any other refusal
//! stands and starts no round.
//!
//! A round ends when its responses are used up, as the schedule always ended one, and also when
//! it has been idle longer than the cache lifetime its last step asked for, or when it can no
//! longer go on (another model, another account, another compaction view, or the serving model
//! can't take the request). An early end counts
//! like a used-up round: the next refusal before ten clean responses doubles the next round.

use super::*;

/// The cache lifetime a round step's idle clock uses when the step sent no cache marker.
pub const DEFAULT_IDLE_TTL_MS: u64 = 5 * 60 * 1000;

/// The schedule an in-request retry served by `target` starts: a round on `target` whose first
/// response is the retry's, with its idle clock starting now (`at_ms`) under the cache lifetime
/// the retry asked for.
pub fn on_retry_served(
    previous: Option<&RefusalFallbackSchedule>,
    source: &ModelHandle,
    target: &ModelHandle,
    category: &str,
    at_ms: Option<u64>,
    ttl_ms: Option<u64>,
) -> RefusalFallbackSchedule {
    let mut next = on_source_refusal(previous, source, target, at_ms);
    if let RefusalFallbackPhase::Fallback { remaining } = &mut next.phase {
        *remaining = remaining.saturating_sub(1).max(1);
    }
    next.category = Some(category.to_owned());
    next.idle_ttl_ms = Some(ttl_ms.unwrap_or(DEFAULT_IDLE_TTL_MS));
    next.idle_since_ms = at_ms;
    next
}

/// The schedule a refusal that stood for its step starts: a deferred round whose first step is
/// the next request, on the first of the category's targets that can take it then (`first`
/// names the first in order). Its idle clock starts at the refusal.
pub fn on_deferred_refusal(
    previous: Option<&RefusalFallbackSchedule>,
    source: &ModelHandle,
    first: &ModelHandle,
    category: &str,
    at_ms: Option<u64>,
    ttl_ms: Option<u64>,
) -> RefusalFallbackSchedule {
    let mut next = on_source_refusal(previous, source, first, at_ms);
    next.category = Some(category.to_owned());
    next.deferred = true;
    next.idle_ttl_ms = Some(ttl_ms.unwrap_or(DEFAULT_IDLE_TTL_MS));
    next.idle_since_ms = at_ms;
    next
}

/// The schedule after a refusal that starts no round: a probe starts counting clean responses
/// again, and a schedule that isn't there stays absent.
pub fn on_standing_refusal(
    previous: Option<&RefusalFallbackSchedule>,
    at_ms: Option<u64>,
) -> Option<RefusalFallbackSchedule> {
    let mut next = previous?.clone();
    if let RefusalFallbackPhase::Probe { clean } = &mut next.phase {
        *clean = 0;
    }
    if at_ms.is_some() {
        next.updated_at_ms = at_ms;
    }
    Some(next)
}

/// The schedule after a round step `serving` answered: one response fewer, and the idle clock
/// restarted now under the cache lifetime the step asked for.
pub fn on_round_step(
    schedule: &RefusalFallbackSchedule,
    serving: &ModelHandle,
    at_ms: Option<u64>,
    ttl_ms: Option<u64>,
) -> RefusalFallbackSchedule {
    let mut next = on_step_committed(
        Some(schedule),
        CommittedStep {
            route: StepRoute::Fallback,
            refused: false,
            served_by_server_side_fallback: false,
        },
        at_ms,
    )
    .expect("a schedule commits to a schedule");
    next.fallback = serving.clone();
    next.deferred = false;
    match next.phase {
        RefusalFallbackPhase::Fallback { .. } => {
            next.idle_ttl_ms = Some(ttl_ms.unwrap_or(DEFAULT_IDLE_TTL_MS));
            next.idle_since_ms = at_ms;
        }
        RefusalFallbackPhase::Probe { .. } => end_clock(&mut next),
    }
    next
}

/// Whether `schedule`'s round has been idle past its clock at `now_ms`.
pub fn idle_expired(schedule: &RefusalFallbackSchedule, now_ms: Option<u64>) -> bool {
    matches!(schedule.phase, RefusalFallbackPhase::Fallback { .. })
        && match (schedule.idle_ttl_ms, schedule.idle_since_ms, now_ms) {
            (Some(ttl), Some(since), Some(now)) => now.saturating_sub(since) > ttl,
            _ => false,
        }
}

/// `schedule` with its round ended early: the next step goes to the source, which then probes as
/// after a used-up round.
pub fn end_round(
    schedule: &RefusalFallbackSchedule,
    at_ms: Option<u64>,
) -> RefusalFallbackSchedule {
    let mut next = schedule.clone();
    if let RefusalFallbackPhase::Fallback { .. } = next.phase {
        next.phase = RefusalFallbackPhase::Probe { clean: 0 };
        end_clock(&mut next);
        if at_ms.is_some() {
            next.updated_at_ms = at_ms;
        }
    }
    next
}

fn end_clock(schedule: &mut RefusalFallbackSchedule) {
    schedule.deferred = false;
    schedule.idle_ttl_ms = None;
    schedule.idle_since_ms = None;
    schedule.round_account = None;
    schedule.round_view = None;
}

/// Whether a round is running: steps go to its serving model.
pub fn round_running(schedule: Option<&RefusalFallbackSchedule>) -> bool {
    matches!(
        schedule.map(|schedule| schedule.phase),
        Some(RefusalFallbackPhase::Fallback { remaining }) if remaining > 0
    )
}

#[cfg(test)]
#[path = "client_tests.rs"]
mod tests;
