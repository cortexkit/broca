use super::*;
fn reconciled(state: broca_core::RunIndexState) -> broca_core::ReconciledRunState {
    broca_core::ReconciledRunState {
        finish: None,
        account_limit_pause: None,
        spend_limit: None,
        held_calls: Vec::new(),
        state,
        context_ceiling: None,
        ceiling_deadline_ms: None,
        ride_wait_deadline_ms: None,
        budget_detail: None,
        structured_output: None,
        live_step: None,
        undelivered_steers: None,
        final_step_finish_reason: None,
        indeterminate_tool_calls: None,
        usage: None,
        run_usage: Default::default(),
        retries_used: 0,
        error: None,
        pause_reason: None,
        auth_selection: None,
        title: None,
    }
}
#[test]
fn a_ceiling_wait_status_is_active_with_reason_and_absolute_deadline() {
    let mut state = reconciled(broca_core::RunIndexState::Active);
    state.ceiling_deadline_ms = Some(123_456);
    let wire =
        serde_json::to_value(run_status_response_with_reader_policy(Some(state), false)).unwrap();
    assert_eq!(wire["state"], "active");
    assert_eq!(
        wire["reason"],
        cortexkit_role_llm_runner::run::RUN_REASON_CONTEXT_CEILING_WAIT
    );
    assert_eq!(wire["deadline_ms"], 123_456);
    assert!(wire.get("pause_reason").is_none());
}
#[test]
fn a_ceiling_terminal_status_carries_detail_without_a_provider_error() {
    let mut state = reconciled(broca_core::RunIndexState::ContextCeiling);
    state.context_ceiling = Some(broca_protocol::ContextCeilingDetail::new(
        100,
        90,
        "view_timeout",
    ));
    let wire =
        serde_json::to_value(run_status_response_with_reader_policy(Some(state), false)).unwrap();
    assert_eq!(wire["state"], "context_ceiling");
    assert_eq!(
        wire["context_ceiling"],
        serde_json::json!({"window":100,"size":90,"cause":"view_timeout"})
    );
    assert!(wire.get("error").is_none());
    assert!(wire.get("deadline_ms").is_none());
}
/// A rewrite ride's reported wait is a runner-owned wait (llm-runner 0.5.2 §6): the
/// active run carries its `deadline_ms`, with the display reason `compaction_wait`, and the
/// role's `RunStatus` reads it as a wait until that deadline.
#[test]
fn a_ride_wait_reports_compaction_wait_by_its_deadline() {
    let mut state = reconciled(broca_core::RunIndexState::Active);
    state.ride_wait_deadline_ms = Some(234_567);
    let wire =
        serde_json::to_value(run_status_response_with_reader_policy(Some(state), false)).unwrap();
    assert_eq!(wire["state"], "active");
    assert_eq!(wire["reason"], "compaction_wait");
    assert_eq!(wire["deadline_ms"], 234_567);
    let status: cortexkit_role_llm_runner::run::RunStatus = serde_json::from_value(wire).unwrap();
    assert_eq!(status.runner_wait_until(), Some(234_567));
}
