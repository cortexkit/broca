use super::*;
use crate::serve::ServeHandler;
use broca_session_store::record::{Record, StepRefused, StepStart};
use serde_json::{json, Value};
use std::sync::atomic::Ordering;

const REFUSED_AT: u64 = FIXTURE_NOW_MS - 2_000;
const LAST_REPLY_AT: u64 = FIXTURE_NOW_MS - 1_000;
const DEADLINE: u64 = LAST_REPLY_AT + 300_000;

async fn append_round(
    root: &Path,
    key: &BindIdentity,
    used_up: bool,
    new_account: Option<&str>,
    seal: bool,
) {
    let mut store = Session::load(
        LocalBackend::new(StorageClass::Ordinary.store_root(root)),
        SessionAddr(broca_core::session_addr(key)),
        &triple(key),
        &deployment(),
    )
    .await
    .unwrap();
    let mut start = store
        .operations
        .run
        .as_ref()
        .unwrap()
        .start
        .clone()
        .unwrap();
    let mut end = store
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .rev()
        .find_map(|(_, record)| {
            if let Record::RunEnd(end) = record {
                Some(end)
            } else {
                None
            }
        })
        .unwrap();
    let provider = start.model.provider_module_id.clone();
    let target = json!({"provider_module_id": provider, "model_id": "fallback-stub"});
    let account = |id: &str| json!({"credential_id": "stub:fixture", "account_ref": id});
    start.run_id = "refusal-round".into();
    start.ts_ms = Some(REFUSED_AT - 1);
    start.auth_selection = Some(account("original"));
    end.run_id.clone_from(&start.run_id);
    let schedule = |at, phase: Value| {
        json!({
            "source": start.model, "fallback": target, "phase": phase, "re_refusals": 0,
            "category": "synthetic", "updated_at_ms": at, "idle_since_ms": at, "idle_ttl_ms": 300_000,
            "round_account": "original", "round_view": 0,
        })
    };
    let begin = schedule(REFUSED_AT + 10, json!({"kind": "fallback", "remaining": 9}));
    let latest = schedule(
        LAST_REPLY_AT,
        if used_up {
            json!({"kind": "probe", "clean": 0})
        } else {
            json!({"kind": "fallback", "remaining": 8})
        },
    );
    let run_id = start.run_id.clone();
    let step_start = |step_id| {
        Record::StepStart(StepStart {
            run_id: run_id.clone(),
            answer_check: None,
            step_id,
            mid: None,
            started_at_ms: Some(REFUSED_AT - 1),
            account_ref: None,
            steers: Vec::new(),
        })
    };
    let step_end = |step_id, reason, schedule| {
        Record::StepEnd(broca_session_store::record::StepEnd {
            run_id: run_id.clone(),
            step_id,
            finish_reason: None,
            retries_used: 0,
            usage: None,
            service_tier_used: None,
            speed_used: None,
            call_count: 0,
            fallback: Some(
                json!({"route": {"model": target, "reason": reason}, "refusal_fallback": schedule})
                    .into(),
            ),
            hooks: None,
            budget_finalize: None,
            total_usage: None,
            stop_met: None,
            limiting_stop_met: None,
            estimated: Vec::new(),
            stopped: None,
            by_model: Vec::new(),
        })
    };
    store
        .append(
            &[
                Record::RunStart(Box::new(start.clone())),
                step_start(1),
                Record::StepRefused(StepRefused {
                    run_id: run_id.clone(),
                    step_id: 1,
                    usage: Default::default(),
                    served_model: None,
                    usage_iterations: None,
                    discarded_blocks: 0,
                    schedule: Value::Null,
                    ts_ms: Some(REFUSED_AT),
                    by_model: Vec::new(),
                    category: Some("synthetic".into()),
                    credited: Some(true),
                }),
                step_end(1, "refusal", begin),
                step_start(2),
                step_end(2, "schedule", latest.clone()),
                Record::RunEnd(end.clone()),
            ],
            true,
        )
        .await
        .unwrap();
    if let Some(new_account) = new_account {
        start.run_id = "moved-account".into();
        start.auth_selection = Some(account(new_account));
        start.refusal_schedule = Some(latest);
        end.run_id.clone_from(&start.run_id);
        store
            .append(
                &[Record::RunStart(Box::new(start)), Record::RunEnd(end)],
                true,
            )
            .await
            .unwrap();
    }
    if seal {
        store.seal(None, FIXTURE_NOW_MS).await.unwrap();
    }
    store.close().await.unwrap();
}

async fn head(registry: &LineageRegistry, key: &BindIdentity) -> Value {
    serde_json::to_value(
        registry
            .head_for(key, None, &Default::default())
            .await
            .unwrap(),
    )
    .unwrap()
}

#[tokio::test]
async fn head_fallback_kept_after_close_expires_without_another_log_read() {
    let (root, runtime, registry, key) = closed_read_fixture("head-fallback-idle", 1).await;
    append_round(&root, &key, false, None, true).await;
    let first = head(&registry, &key).await;
    let fallback = first["fallback"]
        .as_object()
        .expect("closed head reports the round");
    assert_eq!(fallback["since_ms"], REFUSED_AT);
    assert_eq!(fallback["until"], "idle");
    assert_eq!(fallback["until_ms"], DEADLINE);
    assert_eq!(fallback["category"], "synthetic");
    assert_eq!(fallback["remaining_replies"], 8);
    let reads = runtime.log_reads.load(Ordering::Relaxed);
    assert_eq!(head(&registry, &key).await, first);
    assert!(registry.slot_state(&key).is_none());

    std::fs::write(
        root.join("test-clock"),
        json!({"now_ms": DEADLINE + 1}).to_string(),
    )
    .unwrap();
    registry
        .handle()
        .retention_service()
        .unwrap()
        .clock
        .refresh()
        .unwrap();
    assert!(head(&registry, &key).await.get("fallback").is_none());
    assert_eq!(runtime.log_reads.load(Ordering::Relaxed), reads);

    if let Some(path) = std::env::var_os("BROCA_HEAD_FALLBACK_ROLLBACK_METADATA") {
        let triple = triple(&key);
        std::fs::write(path, json!({
            "root": StorageClass::Ordinary.store_root(&root), "addr": broca_core::session_addr(&key),
            "project_root": triple.project_root, "harness": triple.harness, "session": triple.session,
        }).to_string()).unwrap();
    } else {
        drop(registry);
        drop(runtime);
        std::fs::remove_dir_all(root).unwrap();
    }
}

#[tokio::test]
async fn head_fallback_omits_a_used_up_round_and_a_recorded_account_mismatch() {
    for (name, used_up, current_account, show) in [
        ("head-fallback-match", false, Some("original"), true),
        ("head-fallback-used-up", true, None, false),
        ("head-fallback-moved", false, Some("new"), false),
    ] {
        let (root, runtime, registry, key) = closed_read_fixture(name, 1).await;
        append_round(&root, &key, used_up, current_account, false).await;
        assert_eq!(
            head(&registry, &key).await.get("fallback").is_some(),
            show,
            "{name}"
        );
        drop(registry);
        drop(runtime);
        std::fs::remove_dir_all(root).unwrap();
    }
}
