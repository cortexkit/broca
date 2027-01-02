// Run both modes even when the suite inherits a single setting. A child avoids changing
// the switch under other tests running in parallel.
pub(crate) fn both_billing_modes_in_children(_test: &str) -> bool {
    #[cfg(all(debug_assertions, feature = "test-hooks"))]
    {
        const CHILD: &str = "BROCA_BILLING_MODE_TEST_CHILD";
        if let Ok(mode) = std::env::var(CHILD) {
            assert_eq!(super::bills_linked_chats(), mode == "1");
            return true;
        }
        let (_, test) = _test.split_once("::").expect("crate-qualified test name");
        for mode in ["off", "1"] {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", test, "--nocapture"])
                .env(CHILD, mode)
                .env("BROCA_TEST_HOOKS_BILLING_OWNER_V1", mode)
                .env("BROCA_TEST_HOOKS_SPEND_WAIT_V1", "1")
                .output()
                .unwrap();
            let stdout = String::from_utf8_lossy(&output.stdout);
            assert!(
                output.status.success()
                    && stdout
                        .lines()
                        .any(|line| line.starts_with("test result: ok. 1 passed;")),
                "expected one passing child for {test} (billing {mode})\n{stdout}\n{}",
                String::from_utf8_lossy(&output.stderr),
            );
        }
        false
    }
    #[cfg(not(all(debug_assertions, feature = "test-hooks")))]
    true
}

#[cfg(all(debug_assertions, feature = "test-hooks"))]
#[test]
fn linked_billing_switch_requires_spending_wait() {
    const CHILD: &str = "BROCA_LINKED_BILLING_SWITCH_TEST_CHILD";
    if std::env::var_os(CHILD).is_some() {
        assert!(super::bills_linked_chats());
        return;
    }
    for (wait, accepted) in [("off", false), ("1", true)] {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "billing_owner::switch_tests::linked_billing_switch_requires_spending_wait",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .env("BROCA_TEST_HOOKS_BILLING_OWNER_V1", "1")
            .env("BROCA_TEST_HOOKS_SPEND_WAIT_V1", wait)
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stdout.contains("running 1 test"), "{stdout}\n{stderr}");
        assert_eq!(output.status.success(), accepted, "{stdout}\n{stderr}");
        if !accepted {
            assert!(stderr.contains("linked chats require the stored spending check wait"));
        }
    }
}
