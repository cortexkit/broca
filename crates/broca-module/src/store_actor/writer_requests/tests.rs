use crate::store_actor::tests::bind;
use broca_session_loop::{shared::ActorWriter, writer::RidingRefresh, Writer};
use broca_session_store::{
    backend::{MemoryBackend, SessionAddr},
    head::SessionTriple,
    keys::DeploymentKey,
    record::{Record, RefreshApplied, SessionRefresh},
    session::Session,
    synthetic::Shape,
};

#[tokio::test]
async fn restart_cache_witness_does_not_read_the_log() {
    use broca_session_store::synthetic;
    let key = bind();
    let triple = SessionTriple {
        project_root: key.project_root.to_string_lossy().into_owned(),
        harness: key.harness.clone(),
        session: key.session.clone(),
    };
    let addr = SessionAddr("0123456789abcdef".into());
    let deployment = DeploymentKey::new(1, &[7; 32]);
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let mut store = Session::create(backend, addr.clone(), triple.clone(), &deployment, true)
        .await
        .unwrap();
    synthetic::write(&mut store, &Shape::production(12))
        .await
        .unwrap();
    let last = store.attempt_position().last_cut.unwrap();
    drop(store);
    let store = Session::load(backend, addr, &triple, &deployment)
        .await
        .unwrap();
    let reads_before = backend.log_reads();
    let root = broca_test_support::scratch_root().join("restart-cache-witness");
    let actor = super::super::StoreActor::new(
        key,
        store,
        std::sync::Arc::new(crate::store_actor::tests::executor(Vec::new(), None)),
        Box::new(broca_session_loop::parts::MemoryParts::default()),
    )
    .with_restart_cache(
        &root,
        std::sync::Arc::new(crate::store_actor::restart_shapes::RestartShapes::new(
            &root,
        )),
    );
    let (writer, _link) = ActorWriter::new(&actor.session, None);
    let source = writer
        .with_cache_evidence(actor.cache_evidence.clone())
        .cache_evidence_source()
        .unwrap();
    assert!(!source.file.exists(), "a crash left no cache file");
    assert_eq!(source.position.lock().unwrap().last_cut, Some(last));
    assert_eq!(
        backend.log_reads(),
        reads_before,
        "the cut is supplied without a log read"
    );
}

#[tokio::test]
async fn a_newer_ineligible_refresh_prevents_the_earlier_refresh_from_committing() {
    stale_refresh_cannot_commit(false).await;
}

#[tokio::test]
async fn a_policy_change_invalidates_a_preview_under_on_next_view() {
    stale_refresh_cannot_commit(true).await;
}

async fn stale_refresh_cannot_commit(change_policy: bool) {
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
    let policy = if change_policy {
        broca_protocol::session_change::ON_NEXT_VIEW
    } else {
        broca_core::plan_notes::NOTES_UNTIL_REBUILD
    };
    records.push(accept(1, policy));
    let mut session = create().await.unwrap();
    session.append(&records, true).await.unwrap();
    let (mut writer, mut link) = ActorWriter::new(&session, None);
    assert!(broca_session_loop::run::tests_mid_run_refresh(
        writer.operations(),
        2
    ));
    let refresh = RidingRefresh {
        run_id: start.run_id.clone(),
        policy: policy.into(),
        applied: RefreshApplied {
            generation: 1,
            applied_by: "fold".into(),
            manifest_digest: "next".into(),
            composition_digest: None,
            absent_items: Vec::new(),
            reason: None,
            at_step: Some(2),
            removals: Vec::new(),
        },
    };
    let run = tokio::spawn(async move { writer.commit_riding_refresh(refresh).await });
    let request = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, link.next())
        .await
        .unwrap()
        .unwrap();
    let change = if change_policy {
        Record::RefreshPolicy(broca_session_store::record::RefreshPolicy {
            generation: 1,
            policy: broca_core::plan_notes::NOTES_UNTIL_REBUILD.into(),
            send_id: "wait-for-rebuild".into(),
        })
    } else {
        accept(2, "on_prefix_rebuild")
    };
    session.append(&[change], true).await.unwrap();
    let operations = &session.operations;
    assert_eq!(
        broca_session_loop::run::tests_mid_run_refresh(operations, 2),
        change_policy
    );
    assert_eq!(
        operations
            .plan
            .as_ref()
            .unwrap()
            .pending
            .as_ref()
            .unwrap()
            .generation,
        if change_policy { 1 } else { 2 }
    );
    link.serve(&mut session, request).await;
    let decision = run.await.unwrap();
    assert!(
        matches!(decision, Ok(None)),
        "a stale preview must not commit or fail the next model step"
    );
}
