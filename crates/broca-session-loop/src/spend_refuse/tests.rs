use super::*;

#[test]
fn opted_in_spending_switch_requires_the_exact_writer() {
    const CHILD: &str = "BROCA_SPEND_REFUSAL_SWITCH_TEST_CHILD";
    if std::env::var_os(CHILD).is_some() {
        let set = |name, built: bool| match std::env::var(name).as_deref() {
            _ if !cfg!(all(debug_assertions, feature = "test-hooks")) => built,
            Ok("1") => true,
            Ok("off") => false,
            _ => built,
        };
        let refused = set("BROCA_TEST_HOOKS_SPEND_REFUSE_V1", ENDS_AT_SPEND_LIMIT);
        let writer = set("BROCA_TEST_HOOKS_SPEND_WAIT_V1", WAITS_FOR_SPENDING_CHECKS);
        assert_eq!(ends_at_spend_limit(), refused && writer);
        assert_eq!(crate::inert::blocks_send(Some(true)), !(refused && writer));
        assert!(!crate::inert::blocks_send(None));
        return;
    }
    for (refuse, writer) in [("off", "off"), ("off", "1"), ("1", "off"), ("1", "1")] {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "spend_refuse::tests::opted_in_spending_switch_requires_the_exact_writer",
            ])
            .env(CHILD, "1")
            .env("BROCA_TEST_HOOKS_SPEND_REFUSE_V1", refuse)
            .env("BROCA_TEST_HOOKS_SPEND_WAIT_V1", writer)
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "{refuse}/{writer}: {stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}
