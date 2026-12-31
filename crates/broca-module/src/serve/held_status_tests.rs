use super::*;

fn state(index: broca_core::RunIndexState) -> broca_core::ReconciledRunState {
    broca_core::ReconciledRunState {
        finish: None,
        account_limit_pause: None,
        spend_limit: None,
        state: index,
        held_calls: Vec::new(),
        budget_detail: None,
        context_ceiling: None,
        ceiling_deadline_ms: None,
        ride_wait_deadline_ms: None,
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
fn active_and_paused_status_omit_empty_held_calls() {
    for index in [
        broca_core::RunIndexState::Active,
        broca_core::RunIndexState::Paused,
    ] {
        let wire = serde_json::to_value(run_status_response_with_reader_policy(
            Some(state(index)),
            false,
        ))
        .unwrap();
        assert!(
            wire.get("held_calls").is_none(),
            "empty held_calls must be omitted, not null or []: {wire}"
        );
        let decoded: cortexkit_role_llm_runner::run::RunStatus =
            serde_json::from_value(wire).unwrap();
        assert!(!decoded.is_held_wait());
        assert!(decoded.held_calls().is_empty());
    }
}

#[test]
fn provider_held_recovery_parks_report_active_status_with_open_calls() {
    let expected = serde_json::json!([{
        "call_key": "lineage:4", "tool": "ask", "provider": "tools",
        "reason": "running", "held_at_ms": 42
    }]);
    for index in [
        broca_core::RunIndexState::Active,
        broca_core::RunIndexState::Paused,
    ] {
        let mut reconciled = state(index.clone());
        reconciled.pause_reason = (index == broca_core::RunIndexState::Paused)
            .then_some(broca_protocol::PauseReason::ToolHeld);
        reconciled
            .held_calls
            .push(cortexkit_role_llm_runner::run::HeldCall::new(
                "lineage:4",
                "ask",
                "tools",
                "running",
                42,
            ));
        let wire = serde_json::to_value(run_status_response_with_reader_policy(
            Some(reconciled),
            false,
        ))
        .unwrap();
        assert_eq!(
            wire["held_calls"], expected,
            "open held calls must be reported on live and paused runs"
        );
        assert!(wire.get("deadline_ms").is_none());
        assert_eq!(wire["state"], "active");
        assert!(wire.get("pause_reason").is_none());
        assert!(wire.get("reason").is_none());
        let decoded: cortexkit_role_llm_runner::run::RunStatus =
            serde_json::from_value(wire).unwrap();
        assert!(decoded.is_held_wait());
        assert_eq!(decoded.held_calls()[0].tool(), "ask");
        assert!(!cortexkit_role_tool_provider::result::is_person_wait(
            decoded.held_calls()[0].reason()
        ));
    }
}
