use super::{waits_for_spending_checks, WAITS_FOR_SPENDING_CHECKS};

#[test]
fn spend_wait_switch_is_test_hooks_only() {
    // Set the switch only in a child so it cannot affect another test in this process.
    const CHILD: &str = "BROCA_SPEND_WAIT_SWITCH_TEST_CHILD";
    if std::env::var_os(CHILD).is_some() {
        let enabled = cfg!(all(debug_assertions, feature = "test-hooks"))
            && std::env::var("BROCA_TEST_HOOKS_SPEND_WAIT_V1").as_deref() == Ok("1");
        assert_eq!(
            waits_for_spending_checks(),
            enabled || WAITS_FOR_SPENDING_CHECKS
        );
        return;
    }
    for value in ["1", "0"] {
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "spend_card::spend_wait_switch_tests::spend_wait_switch_is_test_hooks_only",
            ])
            .env(CHILD, "1")
            .env("BROCA_TEST_HOOKS_SPEND_WAIT_V1", value)
            .status()
            .unwrap();
        assert!(status.success(), "switch value {value}: {status}");
    }
}
