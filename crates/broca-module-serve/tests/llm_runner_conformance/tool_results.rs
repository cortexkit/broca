//! The kit's cases about hooks on tool results and about saved outputs, against the real program
//! behind the real daemon. The whole suite takes long, and this takes a few minutes.

use std::sync::atomic::{AtomicU32, Ordering};

use super::*;

/// What the cases need. The suite skips every other case that needs more.
const CAPABILITIES: &[Capability] = &[
    Capability::ToolResultHooksFirst,
    Capability::HookStructured,
    Capability::RenderedModelInput,
    Capability::SavedOutput,
    Capability::ToolResultCut,
    Capability::Plans,
    Capability::Queue,
    Capability::TranscriptReads,
    Capability::SessionRetention,
    Capability::Streaming,
    Capability::LiveEvents,
];

/// Its tool answers with an error within the model's limits. The kit expects the tool's error code to
/// be stored, and Model Runner stores the code only of a result that it cut.
const SHORT_ERROR: &str = "tool_result_hooks_first_program_data";

/// These need a tool provider that keeps its replies, or loses them, over a restart. The scripted one
/// can't be told to.
const NEED_ANOTHER_PROVIDER: [&str; 2] = [
    "tool_result_hooks_first_restart_kept_reply",
    "tool_result_hooks_first_restart_lost_reply",
];

/// The outcomes of the kit's cases whose names begin with one of `prefixes`, on a runner that says it
/// can do only `capabilities`. `None` when the programs that they need aren't there.
pub(super) async fn outcomes_of(
    capabilities: &'static [Capability],
    prefixes: &[&str],
    kills: bool,
) -> Option<Vec<(&'static str, CaseOutcome)>> {
    for (name, env_key) in [
        ("ck-subc", "SUBC_CORE_BIN"),
        ("fake-aft-stub", "FAKE_AFT_STUB_BIN"),
    ] {
        if !sibling_bin(name, env_key).exists() {
            assert!(!require_subc(), "{name} is missing");
            println!("SKIP: {name} is missing; BROCA_REQUIRE_SUBC=1 makes that a failure");
            return None;
        }
    }
    std::env::remove_var("SUBC_MODULE_ID");
    std::env::remove_var("SUBC_LAUNCH_NONCE");
    // Two tests come here, side by side in one process, and each deletes its folder at its end.
    static CALLS: AtomicU32 = AtomicU32::new(0);
    let scratch = broca_test_support::scratch_root().join(format!(
        "broca-kit-tool-results-{}-{}",
        std::process::id(),
        CALLS.fetch_add(1, Ordering::Relaxed)
    ));
    broca_test_support::remove_rig_dir(&scratch);
    std::fs::create_dir_all(&scratch).unwrap();
    let mut subject = BrocaSubject::new(&scratch).await;
    subject.only = Some(capabilities);
    subject.process_kills_disabled = !kills;
    let work_dir = scratch.join("suite");
    std::fs::create_dir_all(&work_dir).unwrap();
    let report = Box::pin(run_suite_with(&subject, &work_dir, SuiteOptions::new()))
        .await
        .expect("the suite set up");
    let outcomes: Vec<_> = report
        .cases
        .iter()
        .filter(|case| prefixes.iter().any(|prefix| case.case.starts_with(prefix)))
        .map(|case| (case.case, case.outcome.clone()))
        .collect();
    println!("{outcomes:#?}");
    // Its services still have files open in the folder, which Windows then refuses to delete.
    drop(subject);
    broca_test_support::remove_rig_dir(&scratch);
    Some(outcomes)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_kits_tool_result_cases_pass() {
    let prefixes = [
        "saved_output_",
        "tool_result_hooks_first_",
        "hook_structured_",
    ];
    let Some(outcomes) = outcomes_of(CAPABILITIES, &prefixes, false).await else {
        return;
    };
    assert_eq!(outcomes.len(), 24, "the kit has other cases now");
    let failed: Vec<_> = outcomes
        .iter()
        .filter(|(name, outcome)| match outcome {
            CaseOutcome::Passed | CaseOutcome::PassedWithInapplicableRule { .. } => false,
            CaseOutcome::Inapplicable { .. } => !NEED_ANOTHER_PROVIDER.contains(name),
            CaseOutcome::Failed { reason } => {
                *name != SHORT_ERROR
                    || !reason.starts_with(
                        "without a replace: the stored result has is_error true and code None",
                    )
            }
            _ => true,
        })
        .collect();
    assert!(failed.is_empty(), "{failed:#?}");
}
