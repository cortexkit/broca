use super::*;
use broca_session_store::{
    backend::{MemoryBackend, SessionAddr},
    head::SessionTriple,
    keys::DeploymentKey,
    session::Session,
    synthetic::Shape,
};
use std::ops::ControlFlow;

#[tokio::test]
async fn post_apply_preparation_ends_the_run_with_the_normal_close_out() {
    use crate::compaction::Send;
    let triple = SessionTriple {
        project_root: "/project".into(),
        harness: "test".into(),
        session: "s".into(),
    };
    let key = DeploymentKey::new(1, &[7; 32]);
    let new_session = || {
        Session::create(
            MemoryBackend::default(),
            SessionAddr("0123456789abcdef".into()),
            triple.clone(),
            &key,
            true,
        )
    };
    let mut source = new_session().await.unwrap();
    broca_session_store::synthetic::write(
        &mut source,
        &Shape {
            runs: 1,
            ..Shape::production(12)
        },
    )
    .await
    .unwrap();
    let records: Vec<_> = source
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .map(|(_, record)| record)
        .collect();
    let at = records
        .iter()
        .position(|record| matches!(record, Record::StepStart(start) if start.step_id == 2))
        .unwrap();
    let start = records
        .iter()
        .find_map(|record| match record {
            Record::RunStart(start) => Some(start),
            _ => None,
        })
        .unwrap();
    let admission = admission_of_start(start, &crate::parts::MemoryParts::default()).unwrap();
    let seams = Seams {
        ordered: None,
        provider: &(),
        tools: &(),
        bind: BindIdentity {
            project_root: "/project".into(),
            harness: "test".into(),
            session: "s".into(),
        },
        out: None,
        cancel: CancellationToken::new(),
        stop: CancellationToken::new(),
        accepting_drain: None,
        held: None,
        approval: &broca_core::capability::AllowAll,
        hook_plane: None,
        now_ms: &|| 11,
        session_address: None,
        compaction_plane: None,
        compaction_session: None,
        compaction_changes: false,
        keep_warm: None,
        shutdown_seal: None,
        account_reports: None,
        max_same_account_wait: Default::default(),
        auth_selection: None,
        step_progress: None,
        model_call_ready: None,
        pause_for_auth_at_start: None,
        account_continue: None,
        steer_yields: None,
    };
    for (prepared, reason) in [
        (
            Send::Ceiling(serde_json::json!({"tokens":100, "limit":50})),
            RunFinishReason::ContextCeiling,
        ),
        (
            Send::Unavailable("the compactor is unavailable".into()),
            RunFinishReason::Error,
        ),
        (Send::OverflowRideUnanswered, RunFinishReason::Error),
    ] {
        let mut writer = new_session().await.unwrap();
        writer.append(&records[..=at], true).await.unwrap();
        let ControlFlow::Break(closed) =
            finish_applied_preparation(&mut writer, &admission, &seams, 2, prepared)
                .await
                .unwrap()
        else {
            panic!("a terminal preparation must end the run")
        };
        assert_eq!(closed.reason, reason);
        let log = writer.open_log_records().await.unwrap();
        let Some((_, Record::RunEnd(end))) = log.last() else {
            panic!("a terminal preparation must write RunEnd")
        };
        assert_eq!(end.reason, reason);
        if reason == RunFinishReason::ContextCeiling {
            assert!(
                matches!(log[log.len()-2].1, Record::CeilingDecided(ref decision) if decision.step_id == 2)
            );
        } else {
            assert_eq!(
                end.error.as_ref().unwrap().parse()["provider_code"],
                "compaction_unavailable"
            );
        }
    }
}
