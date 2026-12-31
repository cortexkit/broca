use std::time::Duration;

// First admission waits for durable writes. Their latency on hosted runners is not what the
// behavior rigs measure. Keep the extra time on the send reply, not on other client operations.
pub const SEND_REPLY_DEADLINE: Duration = broca_test_support::EVENT_HANG_GUARD;

pub fn deadline(method: &str) -> Duration {
    if method == "session.send" {
        SEND_REPLY_DEADLINE
    } else if method == "session.stop_all" {
        // The runner may use its whole budget before it answers. Who tests that budget measures it.
        Duration::from_millis(cortexkit_role_llm_runner::stop_all::BUDGET_MS)
            + broca_subc::connection::RESPONSE_TIMEOUT
    } else {
        broca_subc::connection::RESPONSE_TIMEOUT
    }
}
