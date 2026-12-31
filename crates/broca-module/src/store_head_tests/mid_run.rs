use super::*;
use broca_session_loop::run::manifest_parts;
use broca_session_store::{
    backend::{MemoryBackend, SessionAddr},
    head::SessionTriple,
    keys::DeploymentKey,
    record::{RefreshApplied, SessionRefresh},
    synthetic::Shape,
};

#[tokio::test]
async fn the_head_keeps_the_latest_step_stamp_even_when_it_clears_the_run_start_stamp() {
    let triple = SessionTriple {
        project_root: "/project".into(),
        harness: "test".into(),
        session: "head-stamps".into(),
    };
    let addr = SessionAddr("0123456789abcdef".into());
    let key = DeploymentKey::new(1, &[7; 32]);
    let create = || {
        Session::create(
            MemoryBackend::default(),
            addr.clone(),
            triple.clone(),
            &key,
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
    let boundary = |records: &[Record], step| {
        records
            .iter()
            .position(|record| matches!(record, Record::StepStart(start) if start.step_id == step))
            .unwrap()
    };
    let run_start = records
        .iter_mut()
        .find_map(|record| match record {
            Record::RunStart(start) => Some(start),
            _ => None,
        })
        .unwrap();
    let manifest = |text: &str, stamp| -> broca_records::record::PlanManifest {
        serde_json::from_value(json!({
        "plan":"{}", "plan_identity":"fixture", "composition_digest":text, "fetches":[], "tools":[],
        "system_text":text, "system_digest":text, "join_version":1, "role_versions":{}, "rich_ui":stamp,
    })).unwrap()
    };
    let stamp = |digit: &str| json!({"dialect":"1.0", "catalog_digest":digit.repeat(64)});
    let mut parts = broca_session_loop::parts::MemoryParts::default();
    let original = manifest("original", stamp("a"));
    let stored = manifest_parts(&original, &mut parts, &mut run_start.setup).unwrap();
    run_start.run_choices = Some(json!({"manifest":stored,"config":{"mid_run_apply":true}}));
    let mut writer = create().await.unwrap();
    let expected = |digest: Option<&str>, head: StoreHead| {
        assert_eq!(
            head.reply
                .last_run_rich_ui
                .as_ref()
                .map(|stamp| stamp.catalog_digest().to_owned()),
            digest.map(|digit| digit.repeat(64))
        );
    };
    let mut through = boundary(&records, 2);
    writer.append(&records[..through], true).await.unwrap();
    expected(Some("a"), build(&writer, &parts, true).await.unwrap());
    for (generation, step, digest) in [(1, 2, Some("b")), (2, 3, None)] {
        let text = format!("apply-{generation}");
        let replacement = manifest(&text, digest.map_or(serde_json::Value::Null, stamp));
        let mut setup = Vec::new();
        let stored = manifest_parts(&replacement, &mut parts, &mut setup).unwrap();
        let at = boundary(&records, step);
        writer.append(&records[through..=at], true).await.unwrap();
        through = at + 1;
        writer
            .append(
                &[
                    Record::SessionRefresh(SessionRefresh {
                        generation,
                        policy: broca_core::plan_notes::NOTES_UNTIL_REBUILD.into(),
                        run_in_progress: true,
                        applies_from_next_run: false,
                        setup,
                        manifest: stored,
                        selection: None,
                        refetch: Vec::new(),
                        system_note: None,
                        accepted_at_ms: None,
                        model_timing: None,
                    }),
                    Record::RefreshApplied(RefreshApplied {
                        generation,
                        applied_by: "fold".into(),
                        manifest_digest: text,
                        composition_digest: None,
                        absent_items: Vec::new(),
                        reason: None,
                        at_step: Some(step),
                        removals: Vec::new(),
                    }),
                ],
                true,
            )
            .await
            .unwrap();
        expected(digest, build(&writer, &parts, true).await.unwrap());
    }
    writer.append(&records[through..], true).await.unwrap();
    let closed = Session::load(writer.backend().power_loss(), addr.clone(), &triple, &key)
        .await
        .unwrap();
    let built = build(&closed, &parts, false).await.unwrap();
    let heads = KeptHeads::default();
    heads.keep(addr.0.clone(), closed.position(), &built, "read");
    expected(None, built);
    expected(None, heads.get(&addr.0, closed.position()).unwrap());
}
