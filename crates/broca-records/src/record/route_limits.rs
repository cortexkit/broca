//! The token limits routing set for a run, apart from the caller's.

use serde::{Deserialize, Serialize};

/// The token limits routing set for a run's account, before the caller's limits lowered what the
/// run froze. A later run that keeps the account while routing gives no answer takes its limits
/// from these, because a caller's limit counts for its own message only. They say nothing about
/// another account that the run was moved to.
///
/// A run's start keeps them as `route_limits` in its config, and only when a caller's limit hid
/// them ([`RouteLimits::from_frozen`] would tell something else). Earlier versions skip the
/// member and read the frozen limits instead.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouteLimits {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_tokens: Option<u64>,
}

impl RouteLimits {
    /// Routing's limits as far as a run's frozen ones show them, for a start that doesn't keep
    /// them apart. An output cap below the caller's is routing's; one equal to the caller's
    /// hides it. The caller's context limit isn't recorded, so the frozen window counts as
    /// routing's: a window that is too small for one message is better than a request that
    /// doesn't fit the account's.
    pub fn from_frozen(
        context_limit: Option<u64>,
        output: Option<u64>,
        caller_output: Option<u64>,
    ) -> Self {
        Self {
            context_tokens: context_limit,
            output_tokens: output
                .filter(|output| caller_output.is_none_or(|caller| *output < caller)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_frozen_cap_shows_routings_only_below_the_callers() {
        let output = |frozen, caller| {
            RouteLimits::from_frozen(Some(9_000), Some(frozen), caller).output_tokens
        };
        assert_eq!(output(703, None), Some(703));
        assert_eq!(output(703, Some(5_000)), Some(703));
        assert_eq!(output(500, Some(500)), None);
    }
}
