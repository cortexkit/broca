use super::*;
use broca_core::tool_plane::ProviderHeldReply;
use broca_module::held_slots::HeldWithdrawal;
use broca_module::held_withdrawals::{HeldWithdrawals, WithdrawTransport};
use broca_module::late_results_store::LateResultsStore;
use broca_module::store_open::{triple, StoreRuntime};
use broca_protocol::{RunFinishReason, ToolCallId};
use broca_records::session_storage::StorageClass;
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::codec::Digest;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::record::{
    BatchEnd, BatchStart, CallOutcome, Record, RunEnd, RunStart, ToolHeld, ToolIntent, ToolOutcome,
};
use broca_session_store::session::Session;
use serde_json::json;
use std::{path::Path, time::Duration};

struct NoRuns;

#[async_trait::async_trait]
impl broca_module::executor::RunExecutor for NoRuns {}

struct Route(Arc<crate::SubcConnection>, Arc<ScriptedDescriber>);

#[async_trait::async_trait]
impl WithdrawTransport for Route {
    async fn withdraw(
        &self,
        call: &LateResultRegistration,
        session_identity: bool,
    ) -> (WithdrawVerdict, Value) {
        withdraw_held_call(&self.0, self.1.as_ref(), call, session_identity).await
    }
}

async fn seed_cancelled_hold(root: &Path, call: &LateResultRegistration) -> DeploymentKey {
    let backend = LocalBackend::for_state_root(StorageClass::Ordinary.store_root(root), root);
    let address = SessionAddr(broca_core::session_addr(&call.bind));
    let key = DeploymentKey::new(1, &[7; 32]);
    let mut session = Session::create(&backend, address, triple(&call.bind), &key, false)
        .await
        .unwrap();
    let run = "run";
    let batch = "batch";
    let id = ToolCallId("ask".into());
    let records = [
        Record::RunStart(Box::new(RunStart {
            run_id: run.into(),
            model: serde_json::from_value(json!({"provider_module_id":"p","model_id":"m"}))
                .unwrap(),
            scope: Some(json!(call.scope.as_ref().unwrap())),
            renderer_version: 1,
            imported_ids: None,
            render_identity: None,
            message_marks: None,
            named_speaker: None,
            kept_notice: None,
            setup: Vec::new(),
            submission_id: None,
            send_id: None,
            request_identity_digest: None,
            ts_ms: Some(1),
            written_at_ms: Some(1),
            session_class: None,
            retention_secs: None,
            title: None,
            context_limit: None,
            service_tier: None,
            route_decision_id: None,
            compaction_plan_version: None,
            auth_selection: None,
            run_choices: None,
            origin: None,
            principal: None,
            hooks: None,
            keep_warm: None,
            on_restart: None,
            seeded: None,
            refusal_schedule: None,
        })),
        Record::BatchStart(BatchStart {
            run_id: run.into(),
            batch_id: batch.into(),
            step_id: 1,
            planned: vec![id.clone()],
            mid: None,
            shown_tags: Vec::new(),
        }),
        Record::ToolIntent(ToolIntent {
            run_id: run.into(),
            batch_id: batch.into(),
            tool_call_id: id.clone(),
            tool_name: Some("ask".into()),
            module_id: Some(call.module.clone()),
            args_digest: Digest([0; 32]),
            args: None,
            call_key: Some(call.call_key.clone()),
            approval_digest: None,
            dispatched_at_ms: Some(2),
            schema_pin: None,
            hooks: None,
            key_derived: None,
            tool_route: None,
            wake_at_ms: None,
        }),
        Record::ToolHeld(ToolHeld {
            batch_id: batch.into(),
            tool_call_id: id.clone(),
            call_key: call.call_key.clone(),
            module: call.module.clone(),
            reason: "approval".into(),
            detail_digest: None,
            held_at_ms: 3,
            sequential: false,
        }),
        Record::ToolOutcome(ToolOutcome {
            run_id: run.into(),
            batch_id: batch.into(),
            tool_call_id: id,
            outcome: CallOutcome::Interrupted,
            result_digest: Digest([0; 32]),
            is_error: true,
            reason: Some("provider_held_cancelled".into()),
            finished_at_ms: Some(4),
            yielded_by: None,
            display_fact: None,
            activity_watermark_ms: None,
            unsent_intent_key: None,
            detail: None,
            hooks: None,
            call_key: None,
        }),
        Record::BatchEnd(BatchEnd {
            run_id: run.into(),
            batch_id: batch.into(),
        }),
        Record::RunEnd(RunEnd {
            run_id: run.into(),
            reason: RunFinishReason::Cancelled,
            usage: None,
            ts_ms: Some(5),
            retries_used: 0,
            interrupt_reason: None,
            error: None,
        }),
    ];
    session.append(&records, true).await.unwrap();
    session.close().await.unwrap();
    key
}

async fn withdraw_cancelled_hold(recover: bool) {
    let label = if recover { "recover" } else { "live" };
    let root = broca_test_support::scratch_root().join(format!("withdraw-follow-{label}"));
    std::fs::create_dir_all(&root).unwrap();
    let call = scoped_call();
    let key = seed_cancelled_hold(&root, &call).await;
    let runtime = Arc::new(
        StoreRuntime::open(&root, key, Arc::new(NoRuns), Duration::from_secs(600))
            .await
            .unwrap(),
    );
    let path = root.join("late-results.db");
    let store = LateResultsStore::open(&path).unwrap();
    store.register_calls(std::slice::from_ref(&call)).unwrap();
    let store = if recover {
        // The cancel seal survived a stop before the withdrawal hook could send anything.
        drop(store);
        let reopened = LateResultsStore::open(&path).unwrap();
        reopened.recovery_snapshot().unwrap();
        reopened
    } else {
        store
    };
    let frozen = store
        .withdrawal_call(&call.module, &call.call_key)
        .unwrap()
        .unwrap();
    assert_eq!(frozen.scope.unwrap().scope_epoch, ORIGINAL);

    let (conn, daemon) = rig(true);
    let conn = Arc::new(conn);
    let (asked, task) = serve(
        conn.clone(),
        daemon,
        &["tools"],
        vec![Answer::Refuse("scope_ended"), Answer::Accept],
        vec![Answer::Accept],
        br#"{"answer":"withdrawn"}"#,
    );
    let store = Arc::new(store);
    let transport = Route(
        conn,
        ScriptedDescriber::new(vec![live(LATER, "run-1-agent-a")]),
    );
    let withdrawals = HeldWithdrawals::new(store.clone(), Arc::new(transport));
    withdrawals.with_store_runtime(runtime.clone());
    withdrawals.bind_stopping_signal(Default::default());
    broca_test_support::event_timeout(
        "settle a cancelled hold after its scope moved",
        async {
            if recover {
                withdrawals.recover().await.unwrap();
            } else {
                withdrawals
                    .withdraw(&ProviderHeldReply {
                        tool_call_id: ToolCallId("ask".into()),
                        call_key: call.call_key.clone(),
                        module: call.module.clone(),
                        reason: "approval".into(),
                        detail_digest: None,
                    })
                    .await
                    .unwrap();
            }
            withdrawals.recover().await.unwrap();
        },
        || format!("outbox health: {}", withdrawals.health()),
    )
    .await
    .unwrap();
    assert_eq!(
        *asked.lock().unwrap(),
        [selector(ORIGINAL), selector(LATER)]
    );
    assert_eq!(
        store
            .withdrawal_state(&call.module, &call.call_key)
            .unwrap(),
        Some(("done".into(), 1)),
    );
    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn cancelling_a_held_call_settles_the_outbox_at_the_later_epoch() {
    withdraw_cancelled_hold(false).await;
}

#[tokio::test]
async fn recovering_a_cancelled_hold_settles_the_outbox_at_the_later_epoch() {
    withdraw_cancelled_hold(true).await;
}
