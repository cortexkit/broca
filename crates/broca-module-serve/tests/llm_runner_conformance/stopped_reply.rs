//! The kit's `stopped_reply` cases (llm-runner §6.2) against real `ck-broca` routes.
//!
//! A runner that finishes receiving a step before it starts any tool starts no tool while
//! the reply is still arriving, so `stopped_reply_tool_ran` checks that the reply and its
//! unsent tool call are both dropped and reports its tool-ran rule inapplicable by name.
//! `Surfaces` also names `session.entries` and the runner's store files, which this adapter
//! does not expose through `session_entries_replies` or `post_tool_durable_state` (both are
//! shared with other capability groups' cases). Everything the cases do read — `session.read`
//! with and without originals, raw and display `session.history`, `session.subscribe` events,
//! and model requests — passes and is pinned here by exact outcome.

use super::*;
use cortexkit_role_llm_runner_conformance::Script;

pub(super) const CAPABILITIES: &[Capability] = &[
    Capability::StoppedReply,
    Capability::RenderedModelInput,
    Capability::RunCancel,
    Capability::TranscriptReads,
    Capability::HostHistory,
    Capability::HistoryDisplay,
    Capability::Streaming,
];

/// The kit names its sessions `cf-<case name>-<n>`; a dropped reply leaves no assistant
/// message in the next request, so the scripted model must count requests, not assistant
/// messages, to choose turn 1 for the second prompt.
pub(super) fn request_numbered_turns(session: &str) -> bool {
    session.starts_with("cf-stopped_reply_")
}

pub(super) fn pins() -> impl Iterator<Item = (&'static str, CaseOutcome)> {
    [
        (
            "stopped_reply_dropped",
            CaseOutcome::PassedWithInapplicableRule {
                reason: "this adapter gives no view of session.entries, the runner's store, so the kit didn't search it for text from before the hooks".into(),
            },
        ),
        (
            "stopped_reply_tool_ran",
            CaseOutcome::PassedWithInapplicableRule {
                reason: "the runner starts no tool while the reply is still arriving, so there was no reply to keep".into(),
            },
        ),
    ]
    .into_iter()
}

#[test]
fn stopped_reply_pins_cover_every_kit_case_and_the_focused_capabilities_run_them() {
    let kit_cases: Vec<&str> = cortexkit_role_llm_runner_conformance::CASES
        .iter()
        .filter(|spec| spec.name.starts_with("stopped_reply_"))
        .map(|spec| spec.name)
        .collect();
    let pinned: Vec<(&'static str, CaseOutcome)> = pins().collect();
    assert_eq!(
        pinned.iter().map(|(name, _)| *name).collect::<Vec<_>>(),
        kit_cases,
        "every stopped_reply case of the kit must be pinned, in kit order"
    );
    for (name, outcome) in &pinned {
        assert!(
            matches!(outcome, CaseOutcome::PassedWithInapplicableRule { .. }),
            "{name} must pass every rule the case checks"
        );
        let spec = cortexkit_role_llm_runner_conformance::CASES
            .iter()
            .find(|spec| spec.name == *name)
            .unwrap();
        for required in spec.requires {
            assert!(
                CAPABILITIES.contains(required),
                "{name} requires {required:?}, which the focused run must declare so the case runs"
            );
        }
    }
    assert_eq!(
        Capability::StoppedReply.group(),
        Some(cortexkit_role_llm_runner::capabilities::STOPPED_REPLY)
    );
}

#[test]
fn only_stopped_reply_kit_sessions_number_turns_by_request() {
    assert!(request_numbered_turns("cf-stopped_reply_dropped-1"));
    assert!(request_numbered_turns("cf-stopped_reply_tool_ran-2"));
    assert!(!request_numbered_turns("stopped_reply_dropped-1"));
    assert!(!request_numbered_turns("cf-other_stopped_reply_dropped-1"));
}

#[tokio::test]
async fn installing_a_stopped_reply_script_numbers_turns_by_model_requests() {
    let root = broca_test_support::scratch_root().join("stopped-reply-turn-numbering");
    let subject = BrocaSubject::new(&root).await;
    for (session, numbered) in [
        ("cf-stopped_reply_dropped-1", true),
        ("cf-stopped_reply_tool_ran-2", true),
        ("cf-ordinary-session-3", false),
    ] {
        subject
            .install_script(session, Script { turns: vec![] })
            .await
            .unwrap();
        assert_eq!(
            subject
                .shared
                .failure_turns
                .lock()
                .unwrap()
                .contains_key(session),
            numbered,
            "{session} turn numbering by model requests"
        );
    }
}

#[cfg(feature = "test-clock")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_kits_stopped_reply_cases_pass() {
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
        .join(format!("broca-kit-stopped-reply-{}", std::process::id()));
    broca_test_support::remove_rig_dir(&scratch);
    std::fs::create_dir_all(&scratch).unwrap();
    let mut subject = BrocaSubject::new(&scratch).await;
    subject.stopped_reply_only = true;
    subject.process_kills_disabled = true;
    let work_dir = scratch.join("suite");
    std::fs::create_dir_all(&work_dir).unwrap();
    let report = Box::pin(run_suite_with(&subject, &work_dir, SuiteOptions::new()))
        .await
        .expect("the suite set up");
    let stopped: Vec<_> = report
        .cases
        .iter()
        .filter(|case| case.case.starts_with("stopped_reply_"))
        .map(|case| (case.case, case.outcome.clone()))
        .collect();
    let expected: Vec<(&str, CaseOutcome)> = pins().collect();
    assert_eq!(stopped, expected, "{}", report.render());
    drop(subject);
    broca_test_support::remove_rig_dir(&scratch);
}
