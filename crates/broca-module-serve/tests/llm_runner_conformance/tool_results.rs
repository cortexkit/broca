//! The kit's cases about hooks on tool results and about saved outputs, against the real program
//! behind the real daemon. The whole suite takes long, and this takes a minute.

use super::*;

/// What the cases need. The suite skips every other case that needs more.
pub(super) const CAPABILITIES: &[Capability] = &[
    Capability::ToolResultHooksFirst,
    Capability::SavedOutput,
    Capability::ToolResultCut,
    Capability::Plans,
    Capability::Queue,
    Capability::TranscriptReads,
    Capability::SessionRetention,
    Capability::Streaming,
    Capability::LiveEvents,
];

/// A case that the kit can't pass with a runner like this one. It takes the plan before it installs
/// the hook, so no hook is asked. It also expects the data that a tool sends beside its text to be
/// stored, and Model Runner keeps none of it.
#[cfg(feature = "test-clock")]
const WAITS_FOR_THE_KIT: &str = "tool_result_hooks_first_program_data";

/// These need a tool provider that keeps its replies, or loses them, over a restart. The scripted one
/// can't be told to.
#[cfg(feature = "test-clock")]
const NEED_ANOTHER_PROVIDER: [&str; 2] = [
    "tool_result_hooks_first_restart_kept_reply",
    "tool_result_hooks_first_restart_lost_reply",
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
            case.case.starts_with("saved_output_")
                || case.case.starts_with("tool_result_hooks_first_")
        })
        .map(|case| (case.case, case.outcome.clone()))
        .collect();
    println!("{outcomes:#?}");
    assert_eq!(outcomes.len(), 20, "the kit has other cases now");
    let failed: Vec<_> = outcomes
        .iter()
        .filter(|(name, outcome)| match outcome {
            CaseOutcome::Passed | CaseOutcome::PassedWithInapplicableRule { .. } => false,
            CaseOutcome::Inapplicable { .. } => !NEED_ANOTHER_PROVIDER.contains(name),
            _ => *name != WAITS_FOR_THE_KIT,
        })
        .collect();
    assert!(failed.is_empty(), "{failed:#?}");
    // Its services still have files open in the folder, which Windows then refuses to delete.
    drop(subject);
    broca_test_support::remove_rig_dir(&scratch);
}
