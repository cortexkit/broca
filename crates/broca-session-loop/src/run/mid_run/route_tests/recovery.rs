use super::*;
use crate::refusal::client::Clock;
use broca_provider::{
    families::{anthropic_apikey_frozen_config, openai_chat_frozen_config},
    wire::RefusalFallbackConfig,
};
use broca_session_store::{
    record::{PartKind, PlanNote, PlanNoteKind, PlanNotes, RefreshApplied, SessionRefresh},
    synthetic::Shape,
};

#[tokio::test]
async fn recovering_an_unsent_applied_step_keeps_the_validated_source_route() {
    let (writer, parts, provider) = reopened_apply(false, None).await;
    let (_, resumed) = routes(&writer, &parts, &provider, None).await;
    provider.step(StepId(2), &CallOptions::new(vec![])).await;
    assert_eq!(resumed.route, StepRoute::Source);
    assert_eq!(*provider.sent.lock().unwrap(), [StepRoute::Source]);
}

#[tokio::test]
async fn recovering_an_applied_client_round_on_another_account_uses_the_source() {
    let (writer, parts, provider) = reopened_apply(true, Some("original")).await;
    let (_, same_account) = routes(&writer, &parts, &provider, Some("original")).await;
    assert_eq!(same_account.route, StepRoute::Fallback);
    let (_, moved) = routes(&writer, &parts, &provider, Some("moved")).await;
    provider.step(StepId(2), &CallOptions::new(vec![])).await;
    assert_eq!(moved.route, StepRoute::Source);
    assert_eq!(*provider.sent.lock().unwrap(), [StepRoute::Source]);
}

#[tokio::test]
async fn returning_to_the_old_round_account_cannot_revive_its_fallback() {
    let (writer, parts, provider) = reopened_apply(true, Some("moved")).await;
    let (_, stayed) = routes(&writer, &parts, &provider, Some("moved")).await;
    let (_, returned) = routes(&writer, &parts, &provider, Some("original")).await;
    provider.step(StepId(2), &CallOptions::new(vec![])).await;
    assert_eq!(stayed.route, StepRoute::Source);
    assert_eq!(returned.route, StepRoute::Source);
    assert_eq!(*provider.sent.lock().unwrap(), [StepRoute::Source]);
}

#[tokio::test]
async fn a_missing_original_client_account_cannot_prove_a_validated_fallback() {
    let (writer, parts, provider) = reopened_apply(true, None).await;
    let (_, routed) = routes(&writer, &parts, &provider, Some("original")).await;
    assert_eq!(routed.route, StepRoute::Source);
}

async fn routes(
    writer: &Session<MemoryBackend>,
    parts: &dyn Parts,
    provider: &ConfiguredFallback,
    account: Option<&str>,
) -> (Admission, Route) {
    let run = writer.operations().run.as_ref().unwrap();
    let replay = read(writer, parts, &run.run_id, 2).await.unwrap();
    let admission = resumed_admission(run, parts, &replay).unwrap();
    assert_eq!(
        admission.manifest.as_ref().unwrap().system_text,
        "applied system"
    );
    let route = first_route(
        writer,
        parts,
        &BindIdentity::new("/project", "test", "s"),
        provider,
        FirstRoute {
            cut_step: Some(2),
            step: 2,
            applied_eligibility: true,
            blocked: &[],
            prompt: &[],
            admission: &admission,
        },
        || Clock {
            now_ms: Some(100),
            ttl_ms: None,
            account: account.map(str::to_owned),
        },
    )
    .await
    .unwrap();
    (admission, route)
}

async fn reopened_apply(
    client: bool,
    step_account: Option<&str>,
) -> (
    Session<MemoryBackend>,
    crate::parts::MemoryParts,
    ConfiguredFallback,
) {
    let triple = SessionTriple {
        project_root: "/project".into(),
        harness: "test".into(),
        session: "s".into(),
    };
    let key = DeploymentKey::new(1, &[7; 32]);
    let addr = SessionAddr("0123456789abcdef".into());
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
    let boundary = records
        .iter()
        .position(|record| matches!(record, Record::StepStart(start) if start.step_id == 2))
        .unwrap();
    records.truncate(boundary + 1);
    let primary = ModelHandle::new("anthropic", "primary");
    let fallback = if client {
        ModelHandle::new("anthropic", "fallback")
    } else {
        ModelHandle::new("openai", "fallback")
    };
    let mut config = anthropic_apikey_frozen_config("primary");
    if !client {
        config.refusal_fallback = Some(Box::new(RefusalFallbackConfig {
            model: fallback.clone(),
            context_limit: None,
            frozen: openai_chat_frozen_config("fallback"),
        }));
    }
    let mut parts = crate::parts::MemoryParts::default();
    let start = records
        .iter_mut()
        .find_map(|record| match record {
            Record::RunStart(start) => Some(start),
            _ => None,
        })
        .unwrap();
    start.model = primary.clone();
    start.setup.push(
        parts
            .put(
                PartKind::RenderConfig,
                &serde_json::to_value(&config).unwrap(),
            )
            .unwrap(),
    );
    start.run_choices = Some(serde_json::json!({"config":{"mid_run_apply":true}}));
    let mut schedule = refusal_fallback::on_source_refusal(None, &primary, &fallback, Some(1));
    if client {
        schedule.category = Some("test-refusal".into());
        schedule.round_account = Some("original".into());
        schedule.idle_since_ms = Some(1);
        schedule.idle_ttl_ms = Some(60);
    }
    start.refusal_schedule = Some(serde_json::to_value(schedule).unwrap());
    let Record::StepStart(step) = &mut records[boundary] else {
        unreachable!()
    };
    step.started_at_ms = Some(3);
    step.account_ref = step_account.map(str::to_owned);
    if !client {
        records.insert(
            boundary,
            Record::PlanNotes(PlanNotes {
                generation: 1,
                anchor: 1,
                model_key: "anthropic/primary".into(),
                refused_tools: Vec::new(),
                blocks: None,
                moved_tools: Vec::new(),
                notes: vec![PlanNote {
                    kind: PlanNoteKind::System,
                    text: "pending note".into(),
                    form: "legacy_text".into(),
                    tool: None,
                    tool_dispatch: None,
                }],
            }),
        );
    }
    let replacement: PlanManifest = serde_json::from_value(serde_json::json!({
        "plan":"{}", "plan_identity":"fixture", "composition_digest":"new", "fetches":[], "tools":[],
        "system_text":"applied system", "system_digest":"new", "join_version":1, "role_versions":{},
    })).unwrap();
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
            manifest_digest: "new".into(),
            composition_digest: None,
            absent_items: Vec::new(),
            reason: None,
            at_step: Some(2),
            removals: Vec::new(),
        }),
    ]);
    let mut writer = Session::create(
        MemoryBackend::default(),
        addr.clone(),
        triple.clone(),
        &key,
        true,
    )
    .await
    .unwrap();
    writer.append(&records, true).await.unwrap();
    let writer = Session::load(writer.backend().power_loss(), addr, &triple, &key)
        .await
        .unwrap();
    let provider = ConfiguredFallback {
        selected: std::sync::Mutex::new(StepRoute::Source),
        sent: Default::default(),
        client: client.then(|| refusal_fallback::ClientPlan {
            routes: vec![("test-refusal".into(), vec![fallback.model_id.clone()])],
            targets: vec![refusal_fallback::ClientTarget {
                model: fallback.clone(),
                context_limit: None,
            }],
        }),
        legacy: (!client).then_some(fallback),
    };
    (writer, parts, provider)
}
