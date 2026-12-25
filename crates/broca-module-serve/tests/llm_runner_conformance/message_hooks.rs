//! The kit's cases about modules that change the person's messages, and about which plan's hooks
//! count, against the real program behind the real daemon.

use super::*;

const CAPABILITIES: &[Capability] = &[
    Capability::PreUserReplace,
    Capability::HooksAtAcceptance,
    Capability::SessionChange,
    Capability::Plans,
    Capability::HoldToolCalls,
    Capability::HistoryDisplay,
    Capability::Steer,
    Capability::Queue,
    Capability::TranscriptReads,
    Capability::Streaming,
    Capability::LiveEvents,
];

/// The fixture has no module that compacts a chat among its scripted hooks, and no app that sends a
/// picture between two texts.
const CANT_BE_SET_UP: [&str; 2] = [
    "pre_user_replace_reduction_owner",
    "pre_user_replace_picture",
];

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_kits_cases_on_message_hooks_pass() {
    let prefixes = ["pre_user_replace_", "hooks_at_acceptance_"];
    let kills = !skip_crash_kills();
    let Some(outcomes) = tool_results::outcomes_of(CAPABILITIES, &prefixes, kills).await else {
        return;
    };
    assert_eq!(outcomes.len(), 16, "the kit has other cases now");
    let failed: Vec<_> = outcomes
        .iter()
        .filter(|(name, outcome)| match outcome {
            CaseOutcome::Passed => false,
            CaseOutcome::Inapplicable { .. } => {
                !CANT_BE_SET_UP.contains(name) && (kills || !name.ends_with("_restart"))
            }
            _ => true,
        })
        .collect();
    assert!(failed.is_empty(), "{failed:#?}");
}
