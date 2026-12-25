//! Whether a queued send's wait for the credential vault is stored and told to its sender.
//!
//! A queued send whose run a restarting vault refused is asked for again for five minutes, in
//! every build. The two switches here say how much of that wait others can rely on.

/// Whether the wait is stored (`SendWaiting`), so that its five minutes hold over a restart of
/// broca, and a run that would start after them is refused. It is off for one release, the first
/// that reads the record, so that a rollback from the build that writes it finds a reader.
pub const VAULT_WAIT_RECORDED: bool = false;

/// Whether the sender is told: `send_awaits` names the vault while the send waits, and a send that
/// waited in vain ends `not_delivered` with the reason `credential_vault_unavailable`. It is off
/// until the apps that read these answers are tested against broca's recorded ones
/// (`broca-module-serve/tests/samples/broca-vault-wait-v1`).
pub const VAULT_WAIT_SAID: bool = false;

// Only a stored wait can be told: a deadline that a restart moves would be a wrong one.
const _: () = assert!(VAULT_WAIT_RECORDED || !VAULT_WAIT_SAID);

/// [`VAULT_WAIT_RECORDED`], which a debug test build can switch on with
/// `BROCA_TEST_VAULT_WAIT_RECORDED=1`.
pub fn vault_wait_recorded() -> bool {
    #[cfg(all(debug_assertions, feature = "test-vault-wait"))]
    if test::on(&test::RECORDED, "BROCA_TEST_VAULT_WAIT_RECORDED") {
        return true;
    }
    VAULT_WAIT_RECORDED
}

/// [`VAULT_WAIT_SAID`], which a debug test build that records the wait can switch on with
/// `BROCA_TEST_VAULT_WAIT_SAID=1`.
pub fn vault_wait_said() -> bool {
    #[cfg(all(debug_assertions, feature = "test-vault-wait"))]
    if vault_wait_recorded() && test::on(&test::SAID, "BROCA_TEST_VAULT_WAIT_SAID") {
        return true;
    }
    VAULT_WAIT_SAID
}

/// Until the returned value is dropped, a send's wait for the vault is recorded on this thread, and
/// with `said` its sender is told, too. Only on this thread, because tests of one process run beside each other, and those that
/// check the build with the switches off must not see it. An actor under `#[tokio::test]` runs on
/// its test's thread.
#[cfg(all(debug_assertions, feature = "test-vault-wait"))]
#[must_use = "the switches are off again once this is dropped"]
pub fn record_vault_wait_for_test(said: bool) -> RecordedForTest {
    test::RECORDED.set(true);
    test::SAID.set(said);
    RecordedForTest(std::marker::PhantomData)
}

/// See [`record_vault_wait_for_test`]. It stays on the thread that it switched.
#[cfg(all(debug_assertions, feature = "test-vault-wait"))]
pub struct RecordedForTest(std::marker::PhantomData<*const ()>);

#[cfg(all(debug_assertions, feature = "test-vault-wait"))]
impl Drop for RecordedForTest {
    fn drop(&mut self) {
        test::RECORDED.set(false);
        test::SAID.set(false);
    }
}

#[cfg(all(debug_assertions, feature = "test-vault-wait"))]
mod test {
    use std::cell::Cell;
    use std::thread::LocalKey;

    std::thread_local! {
        pub(super) static RECORDED: Cell<bool> = const { Cell::new(false) };
        pub(super) static SAID: Cell<bool> = const { Cell::new(false) };
    }

    pub(super) fn on(switch: &'static LocalKey<Cell<bool>>, variable: &str) -> bool {
        switch.get() || std::env::var_os(variable).is_some_and(|value| value == "1")
    }
}
