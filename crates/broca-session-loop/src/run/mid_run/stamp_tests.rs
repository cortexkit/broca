use super::*;
use broca_session_store::{
    backend::{MemoryBackend, SessionAddr},
    head::SessionTriple,
    keys::DeploymentKey,
    record::{RefreshApplied, SessionRefresh},
    session::Session,
    synthetic::Shape,
};

fn manifest(digest: &str) -> PlanManifest {
    serde_json::from_value(serde_json::json!({
        "plan":"{}", "plan_identity":"fixture", "composition_digest":digest,
        "fetches":[], "tools":[], "system_text":digest, "system_digest":digest,
        "join_version":1, "role_versions":{}, "rich_ui":{"dialect":"1.0", "catalog_digest":digest.repeat(64)},
    })).unwrap()
}

#[tokio::test]
async fn reopening_a_durable_apply_recovers_the_stamp_for_its_resumed_step_only() {
    let triple = SessionTriple {
        project_root: "/project".into(),
        harness: "test".into(),
        session: "s".into(),
    };
    let addr = SessionAddr("0123456789abcdef".into());
    let key = DeploymentKey::new(1, &[7; 32]);
    let mut synthetic = Session::create(
        MemoryBackend::default(),
        addr.clone(),
        triple.clone(),
        &key,
        true,
    )
    .await
    .unwrap();
    broca_session_store::synthetic::write(
        &mut synthetic,
        &Shape {
            runs: 1,
            ..Shape::production(12)
        },
    )
    .await
    .unwrap();
    let mut records: Vec<_> = synthetic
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
    records.truncate(at + 1);
    let mut parts = crate::parts::MemoryParts::default();
    let start = records
        .iter_mut()
        .find_map(|record| match record {
            Record::RunStart(start) => Some(start),
            _ => None,
        })
        .unwrap();
    let original = manifest("a");
    let old = manifest_parts(&original, &mut parts, &mut start.setup).unwrap();
    start.run_choices = Some(serde_json::json!({"manifest": old, "config":{"mid_run_apply":true}}));
    let run_id = start.run_id.clone();
    let replacement = manifest("b");
    let mut setup = Vec::new();
    let manifest = manifest_parts(&replacement, &mut parts, &mut setup).unwrap();
    records.extend([
        Record::SessionRefresh(SessionRefresh {
            generation: 1,
            policy: broca_core::plan_notes::NOTES_UNTIL_REBUILD.into(),
            run_in_progress: true,
            applies_from_next_run: false,
            setup,
            manifest,
            selection: None,
            refetch: Vec::new(),
            system_note: None,
            accepted_at_ms: None,
            model_timing: None,
        }),
        Record::RefreshApplied(RefreshApplied {
            generation: 1,
            applied_by: "fold".into(),
            manifest_digest: "b".into(),
            composition_digest: None,
            absent_items: Vec::new(),
            reason: None,
            at_step: Some(2),
            removals: Vec::new(),
        }),
    ]);
    let backend = MemoryBackend::default();
    let mut writer = Session::create(&backend, addr.clone(), triple.clone(), &key, true)
        .await
        .unwrap();
    writer.append(&records, true).await.unwrap();
    let writer = Session::load(&backend, addr, &triple, &key).await.unwrap();
    let replay = read(&writer, &parts, &run_id, 2).await.unwrap();
    let run = writer.operations().run.as_ref().unwrap();
    let baseline = frozen_admission(run, &parts).unwrap();
    assert_eq!(
        baseline.manifest.as_ref().unwrap().rich_ui,
        original.rich_ui
    );
    let mut after = baseline;
    replay.overlay(&mut after, 2);
    assert_eq!(
        after.manifest.as_ref().unwrap().rich_ui,
        replacement.rich_ui
    );
    assert!(replay.applied_at(2));
    assert!(!replay.applied_at(1));
    assert!(!replay.applied_at(3));
}
