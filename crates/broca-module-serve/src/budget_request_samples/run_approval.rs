use super::*;
use broca_session_loop::spend_limit::{BudgetOwner, HoldRelease, ModelDispatch, ReleaseMode};

#[tokio::test]
async fn run_approval_final_release_does_not_borrow_another_issuers_capability() {
    for (roster_module, named) in [("replacement-tracker", false), (OWNER_MODULE, true)] {
        let root = fresh_vault_root("release-run-approval-capability");
        let (connection, exchanges, owner) = budget_socket_with_replies(
            &root,
            1,
            &["budget-limits-known/v1", "budget-run-approval/v1"],
            Arc::default(),
            Arc::default(),
            BudgetSocketReplies {
                roster_module,
                expects_limits_consumer: true,
                ..Default::default()
            },
        )
        .await;
        let client = Client::new(
            connection,
            BindIdentity::new(&root, "broca", "test"),
            Arc::new(DaemonScopes(vec![])),
            Arc::default(),
        )
        .patient()
        .with_billing_declarations(true)
        .observe_limits(&root);
        assert!(
            client
                .release(HoldRelease {
                    run_id: RUN,
                    hold_id: HOLD,
                    issuer: Some(OWNER_MODULE),
                    mode: ReleaseMode::EndedRun,
                    dispatch: ModelDispatch::Unknown,
                })
                .await
        );
        tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, owner)
            .await
            .unwrap()
            .unwrap();
        let observed = exchanges.lock().unwrap();
        assert_eq!(observed.len(), 1);
        let request: Value = serde_json::from_slice(&observed[0].request).unwrap();
        assert_eq!(request["method"], "budget.release");
        assert_eq!(request["params"]["hold_id"], HOLD);
        assert_eq!(
            request["params"].get("ended_run_id"),
            named.then(|| json!(RUN)).as_ref()
        );
        drop(client);
        broca_test_support::remove_rig_dir(&root);
    }
}
