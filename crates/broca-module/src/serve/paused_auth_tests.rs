use super::run_status_response_with_reader_policy;

#[test]
fn paused_auth_uses_frozen_identity_and_open_path_vocabulary() {
    for (frozen, wire) in [
        ("routed", "routed"),
        ("pinned", "pinned"),
        ("disabled", "default"),
        ("unreachable", "default"),
        ("unsupported", "default"),
        ("single_candidate", "default"),
        ("legacy_static", "default"),
        ("candidates_unknown", "default"),
        ("auth_required", "default"),
        ("future_choice", "future_choice"),
    ] {
        for reason in [
            broca_protocol::PauseReason::Restart,
            broca_protocol::PauseReason::AuthRequired,
        ] {
            let state = broca_core::ReconciledRunState {
                finish: None,
                account_limit_pause: None,
                spend_limit: None,
                held_calls: Vec::new(),
                run_usage: Default::default(),
                budget_detail: None,
                context_ceiling: None,
                ceiling_deadline_ms: None,
                structured_output: None,
                live_step: None,
                title: None,
                state: broca_core::RunIndexState::Paused,
                undelivered_steers: None,
                final_step_finish_reason: None,
                indeterminate_tool_calls: None,
                usage: None,
                retries_used: 0,
                error: None,
                pause_reason: Some(reason),
                auth_selection: Some(broca_records::record::AuthSelection {
                    billing_vault_facts: None,
                    auth_method: None,
                    credential_id: "requested-key".into(),
                    resolved_credential_id: Some("resolved-key".into()),
                    account_ref: Some("7b66addd-0000-4000-8000-000000000001".into()),
                    vault_request: None,
                    account_decision: Some(broca_records::record::AccountDecision {
                        path: frozen.into(),
                        paid_credits: (frozen == "routed").then_some(broca_records::PaidCredits),
                        conversation_key: None,
                        conversation_key_source: None,
                        admission_id: None,
                        decision_id: None,
                        routed_ref: None,
                    }),
                }),
                ride_wait_deadline_ms: None,
            };
            let value = serde_json::to_value(run_status_response_with_reader_policy(
                Some(state.clone()),
                false,
            ))
            .unwrap();
            assert_eq!(value["auth_selection"], "requested-key");
            assert_eq!(value["auth"]["path"], wire);
            assert_eq!(value["auth"]["credential_id"], "resolved-key");
            assert_eq!(
                value["auth"]["account_ref"],
                "7b66addd-0000-4000-8000-000000000001"
            );
            if frozen == "routed" {
                let mut unmarked = state.clone();
                unmarked
                    .auth_selection
                    .as_mut()
                    .unwrap()
                    .account_decision
                    .as_mut()
                    .unwrap()
                    .paid_credits = None;
                assert_eq!(
                    value,
                    serde_json::to_value(run_status_response_with_reader_policy(
                        Some(unmarked),
                        false,
                    ))
                    .unwrap()
                );
            }
            let mut legacy = state;
            let selection = legacy.auth_selection.as_mut().unwrap();
            selection.resolved_credential_id = None;
            selection.account_ref = None;
            selection.account_decision = None;
            let value = serde_json::to_value(run_status_response_with_reader_policy(
                Some(legacy.clone()),
                false,
            ))
            .unwrap();
            assert_eq!(
                value["auth"],
                serde_json::json!({"credential_id": "requested-key"})
            );
            legacy
                .auth_selection
                .as_mut()
                .unwrap()
                .credential_id
                .clear();
            let value = serde_json::to_value(run_status_response_with_reader_policy(
                Some(legacy.clone()),
                false,
            ))
            .unwrap();
            assert!(value.get("auth_selection").is_none());
            legacy.auth_selection = None;
            let value =
                serde_json::to_value(run_status_response_with_reader_policy(Some(legacy), false))
                    .unwrap();
            assert!(value.get("auth").is_none());
            assert!(value.get("auth_selection").is_none());
        }
    }
}
