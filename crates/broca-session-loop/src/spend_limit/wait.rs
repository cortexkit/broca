//! A missing verdict and a confirmed limit have different clocks. The former
//! starts at the unanswered request, not when an actor next opens the chat.

use broca_session_store::fold::operations::Run;
use broca_session_store::record::RunStart;

pub fn check_deadline(since: u64, finished_step: bool, refuse_at_limit: bool) -> Option<u64> {
    (!finished_step || refuse_at_limit).then(|| since.saturating_add(60_000))
}

/// A reader that cannot repeat the saved question ends it as at the deadline.
pub fn spending_unsettled_error() -> broca_protocol::ProviderError {
    let mut error = CheckWait::unavailable();
    error.provider_code = Some(
        broca_protocol::PauseReason::SpendingUnsettled
            .as_str()
            .into(),
    );
    error.message = "The Spending Tracker is still adding up earlier spending.".into();
    error
}

#[derive(Clone, Copy)]
pub struct CheckWait {
    since: u64,
    deadline: Option<u64>,
}

impl CheckWait {
    pub fn unavailable() -> broca_protocol::ProviderError {
        broca_protocol::ProviderError {
            class: broca_protocol::ErrorClass::Transient,
            provider_code: Some("spend_check_unavailable".into()),
            message: "The Spending Tracker did not answer in time.".into(),
            cause: None,
            status: None,
            retry_after_secs: None,
            provider_subcode: None,
            refusal: None,
            resets_at_ms: None,
            resets_at_source: None,
            limit_window: None,
            account_ref: None,
            credential_id: None,
            affordable_max_tokens: None,
            provider_details: None,
            account_continue: None,
            media_failure: None,
            pool_reset: None,
        }
    }

    pub fn from_run(run: &Run, since: u64) -> Self {
        let refuse = run
            .start
            .as_ref()
            .is_some_and(Self::stored_refuses_at_limit);
        Self {
            since,
            deadline: check_deadline(since, run.completed_steps != 0, refuse),
        }
    }

    pub fn for_key_search(run: &Run, since: u64) -> Self {
        Self {
            since,
            deadline: check_deadline(since, run.completed_steps != 0, false),
        }
    }

    pub fn refuses_at_limit(start: &RunStart) -> bool {
        crate::spend_refuse::ends_at_spend_limit() && Self::stored_refuses_at_limit(start)
    }

    // Report the stored policy on reads even when this build cannot dispatch the run.
    pub fn stored_refuses_at_limit(start: &RunStart) -> bool {
        start.refuse_spend_limit == Some(true)
            || start
                .run_choices
                .as_ref()
                .is_some_and(|choices| choices["config"]["on_spend_limit"] == "refuse")
    }

    pub(crate) fn run_refuses_at_limit(run: &Run) -> bool {
        run.start.as_ref().is_some_and(Self::refuses_at_limit)
    }

    pub fn expired(self, now: u64) -> bool {
        self.deadline.is_some_and(|end| now >= end)
    }

    pub(crate) fn bound(self, call: tokio::time::Instant, now: u64) -> tokio::time::Instant {
        self.deadline.map_or(call, |end| {
            call.min(
                tokio::time::Instant::now()
                    + std::time::Duration::from_millis(end.saturating_sub(now)),
            )
        })
    }

    /// Ask after one, two, four and eight seconds, then at most fifteen seconds
    /// apart. Derive the next tick from the original question even after restart.
    pub fn next(self, now: u64) -> u64 {
        let next = match now.saturating_sub(self.since) {
            0..1_000 => self.since.saturating_add(1_000),
            1_000..3_000 => self.since.saturating_add(3_000),
            3_000..7_000 => self.since.saturating_add(7_000),
            7_000..15_000 => self.since.saturating_add(15_000),
            _ => now.saturating_add(15_000),
        };
        next.min(self.deadline.unwrap_or(u64::MAX))
    }
}

#[test]
fn only_a_running_turn_that_can_wait_for_approval_has_no_deadline() {
    for (finished, refuse) in [(false, false), (false, true), (true, false), (true, true)] {
        let wait = CheckWait {
            since: 500,
            deadline: check_deadline(500, finished, refuse),
        };
        let mut next = 500;
        for expected in [1500, 3500, 7500, 15500, 30500, 45500, 60500] {
            next = wait.next(next);
            assert_eq!(next, expected);
        }
        assert!(!wait.expired(60499));
        assert_eq!(wait.expired(60500), !finished || refuse);
        assert_eq!(
            wait.next(60499),
            if finished && !refuse { 75499 } else { 60500 }
        );
    }
}
