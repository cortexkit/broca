//! The kit's cases about hooks on tool results and about saved outputs, against the real program
//! behind the real daemon. The whole suite takes long, and this takes a minute.

use super::*;

/// What the cases need. The suite skips every other case that needs more.
pub(super) const CAPABILITIES: &[Capability] = &[
    Capability::ToolResultHooksFirst,
    Capability::HookStructured,
    Capability::SavedOutput,
    Capability::ToolResultCut,
    Capability::Plans,
    Capability::Queue,
    Capability::TranscriptReads,
    Capability::SessionRetention,
];

#[cfg(feature = "test-clock")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_kits_tool_result_cases_pass() {
    for (name, env_key) in [
        ("ck-subc", "SUBC_CORE_BIN"),
        ("fake-aft-stub", "FAKE_AFT_STUB_BIN"),
    ] {
        if !sibling_bin(name, env_key).exists() {
            assert!(!require_subc(), "{name} is missing");
            println!("SKIP: {name} is missing; BROCA_REQUIRE_SUBC=1 makes that a failure");
            return;
        }
    }
    std::env::remove_var("SUBC_MODULE_ID");
    std::env::remove_var("SUBC_LAUNCH_NONCE");
    let scratch = broca_test_support::scratch_root()
        .join(format!("broca-kit-tool-results-{}", std::process::id()));
    broca_test_support::remove_rig_dir(&scratch);
    std::fs::create_dir_all(&scratch).unwrap();
    let mut subject = BrocaSubject::new(&scratch).await;
    subject.only = Some(CAPABILITIES);
    subject.process_kills_disabled = true;
    let work_dir = scratch.join("suite");
    std::fs::create_dir_all(&work_dir).unwrap();
    let report = Box::pin(run_suite_with(&subject, &work_dir, SuiteOptions::new()))
        .await
        .expect("the suite set up");
    let outcomes: Vec<_> = report
        .cases
        .iter()
        .filter(|case| {
            [
                "saved_output_",
                "tool_result_hooks_first_",
                "hook_structured_",
            ]
            .iter()
            .any(|prefix| case.case.starts_with(prefix))
        })
        .map(|case| (case.case, case.outcome.clone()))
        .collect();
    println!("{outcomes:#?}");
    let failed: Vec<_> = outcomes
        .iter()
        .filter(|(_, outcome)| *outcome != CaseOutcome::Passed)
        .collect();
    assert!(failed.is_empty(), "{failed:#?}");
    // Its services still have files open in the folder, which Windows then refuses to delete.
    drop(subject);
    broca_test_support::remove_rig_dir(&scratch);
}
