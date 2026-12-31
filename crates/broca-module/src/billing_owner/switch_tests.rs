use super::bills_linked_chats;

#[test]
fn linked_billing_switch_requires_spending_wait() {
    const CHILD: &str = "BROCA_LINKED_BILLING_SWITCH_TEST_CHILD";
    if std::env::var_os(CHILD).is_some() {
        assert!(bills_linked_chats());
        return;
    }
    for (wait, accepted) in [("0", false), ("1", true)] {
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
