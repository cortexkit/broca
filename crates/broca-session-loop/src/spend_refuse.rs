//! Activation of the per-send spending policy, shared by admission and recovery.

// The mark on a send and on its turn is record-fields/v30, which the public version 0.4.304 was the first to read.
pub const ENDS_AT_SPEND_LIMIT: bool = true;
// A saved spending question is record-fields/v36, which the public version 0.4.304 was the first to read.
pub const WAITS_FOR_SPENDING_CHECKS: bool = true;

/// Refusing a limit also needs the spending-check writer, which saves unanswered questions
/// so they can be repeated after a restart.
pub fn ends_at_spend_limit() -> bool {
    waits_for_spending_checks() && enabled()
}

fn enabled() -> bool {
    #[cfg(all(debug_assertions, feature = "test-hooks"))]
    match std::env::var("BROCA_TEST_HOOKS_SPEND_REFUSE_V1").as_deref() {
        Ok("1") => return true,
        Ok("off") => return false,
        _ => {}
    }
    ENDS_AT_SPEND_LIMIT
}

pub fn waits_for_spending_checks() -> bool {
    #[cfg(all(debug_assertions, feature = "test-hooks"))]
    match std::env::var("BROCA_TEST_HOOKS_SPEND_WAIT_V1").as_deref() {
        Ok("1") => return true,
        Ok("off") => return false,
        _ => {}
    }
    WAITS_FOR_SPENDING_CHECKS
}

#[cfg(test)]
mod tests;
