use super::*;
use crate::store_actor::tests::{bind, executor};
use broca_session_loop::{shared::ActorWriter, Writer};
use broca_session_store::{
    backend::{MemoryBackend, SessionAddr},
    head::SessionTriple,
    keys::DeploymentKey,
    record::{Record, SessionRefresh},
    session::Session,
    synthetic::Shape,
};
use std::sync::Arc;

#[tokio::test]
async fn a_newer_ineligible_refresh_skips_the_hold_without_failing_the_step() {
    let key = bind();
    let triple = SessionTriple {
        project_root: key.project_root.to_string_lossy().into_owned(),
        harness: key.harness.clone(),
        session: key.session.clone(),
    };
    let addr = SessionAddr("0123456789abcdef".into());
    let deployment = DeploymentKey::new(1, &[7; 32]);
    let create = || {
        Session::create(
            MemoryBackend::default(),
            addr.clone(),
            triple.clone(),
            &deployment,
            true,
        )
    };
    let mut source = create().await.unwrap();
    broca_session_store::synthetic::write(
        &mut source,
        &Shape {
            runs: 1,
            ..Shape::production(12)
        },
    )
    .await
    .unwrap();
    let mut records: Vec<_> = source
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .map(|(_, record)| record)
        .collect();
    let boundary = records
        .iter()
        .position(|record| matches!(record, Record::StepStart(start) if start.step_id == 2))
        .unwrap();
    records.truncate(boundary + 1);
    let step = records.pop().unwrap();
    let Record::StepStart(start) = &step else {
        unreachable!()
    };
    for record in &mut records {
        if let Record::RunStart(start) = record {
            start.run_choices = Some(serde_json::json!({"config":{"mid_run_apply":true}}));
        }
    }
    let accept = |generation, policy: &str| {
        Record::SessionRefresh(SessionRefresh {
            generation,
            policy: policy.into(),
            run_in_progress: true,
            applies_from_next_run: false,
            setup: Vec::new(),
            manifest: None,
            selection: None,
            refetch: Vec::new(),
            system_note: None,
            accepted_at_ms: None,
        })
    };
    records.push(accept(1, broca_core::plan_notes::NOTES_UNTIL_REBUILD));
    let mut session = create().await.unwrap();
    session.append(&records, true).await.unwrap();
    let (writer, mut link) = ActorWriter::new(&session, None);
    assert!(broca_session_loop::run::tests_mid_run_refresh(
        writer.operations(),
        2
    ));
    let mut actor = StoreActor::new(
        key,
        session,
        Arc::new(executor(vec![], None)),
        Box::new(broca_session_loop::parts::MemoryParts::default()),
    );
    let run_id = start.run_id.clone();
    let run = tokio::spawn(async move { writer.hold_step_frames(&run_id, 2, None).await });
    let request = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, link.next())
        .await
        .unwrap()
        .unwrap();
    actor
        .session
        .append(&[accept(2, "on_prefix_rebuild")], true)
        .await
        .unwrap();
    let operations = &actor.session.operations;
    assert!(!broca_session_loop::run::tests_mid_run_refresh(
        operations, 2
    ));
    assert_eq!(
        operations
            .plan
            .as_ref()
            .unwrap()
            .pending
            .as_ref()
            .unwrap()
            .generation,
        2
    );
    actor.serve_request(request).await;
    let decision = run.await.unwrap();
    assert!(
        matches!(decision, Ok(None)),
        "a superseded pending change must not hold or fail the next model step"
    );
}
