//! Whether the receipt of a message that joined a running turn names that message.
//!
//! `session.send` and `session.send_status` answer for such a message with
//! `delivered: {as: "step", ref}`. The runner contract has `ref` name the stored message, by the id
//! `session.read` serves it under. Up to now broca gives the id of the run there, and some callers
//! read it as one.

/// Whether a delivery recorded from now on says which message it became, so that its receipt names
/// that message. While this is off, a new delivery is recorded without it and its receipt names the
/// run. A delivery that recorded its message is answered with it whatever this says, because a
/// receipt that was given once must never change.
///
/// It is off until every caller that read the run's id from a step's `ref` takes it from `run_id`.
pub const DELIVERED_MESSAGE_RECORDED: bool = false;

/// [`DELIVERED_MESSAGE_RECORDED`], which a debug test build can switch on with
/// `BROCA_TEST_DELIVERED_MESSAGE_RECORDED=1`.
pub fn delivered_message_recorded() -> bool {
    #[cfg(all(debug_assertions, feature = "test-delivered-message"))]
    if test::on() {
        return true;
    }
    DELIVERED_MESSAGE_RECORDED
}

/// Switches it on or off in this process.
#[cfg(all(debug_assertions, feature = "test-delivered-message"))]
pub fn record_delivered_message_for_test(on: bool) {
    test::RECORDED.store(on, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(all(debug_assertions, feature = "test-delivered-message"))]
mod test {
    use std::sync::atomic::{AtomicBool, Ordering};

    pub(super) static RECORDED: AtomicBool = AtomicBool::new(false);

    pub(super) fn on() -> bool {
        RECORDED.load(Ordering::SeqCst)
            || std::env::var_os("BROCA_TEST_DELIVERED_MESSAGE_RECORDED")
                .is_some_and(|value| value == "1")
    }
}
