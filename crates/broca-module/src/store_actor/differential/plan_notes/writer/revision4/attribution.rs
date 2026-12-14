use super::*;

mod first_history_fold;
use broca_core::billing::attempt::{compute_attempt_facts, AttemptFact};
use broca_core::{ChargeBasis, ChargeBasisResolver};
use broca_protocol::RunId;
use broca_session_loop::billing::{attempt_evidence, billing_records};
use broca_session_loop::parts::SharedParts;
use broca_session_loop::Writer;
use broca_session_store::{backend::MemoryBackend, head::SessionTriple, session::Session};

type Log = Vec<(u64, Record)>;

async fn snapshot(module: &Module) -> (Session<MemoryBackend>, SharedParts, Log) {
    let original = module.load().await;
    let runtime = module.registry.store_runtime().unwrap();
    let parts = runtime
        .parts_for(
            broca_records::session_storage::StorageClass::Ordinary,
            original.head().cipher(),
        )
        .clone();
    let session = Session::create(
        MemoryBackend::default(),
        original.address().clone(),
        SessionTriple {
            project_root: module.key.project_root.to_string_lossy().into_owned(),
            harness: module.key.harness.clone(),
            session: module.key.session.clone(),
        },
        &broca_session_store::keys::DeploymentKey::new(1, &[7; 32]),
        true,
    )
    .await
    .unwrap();
    (session, parts, original.open_log_records().await.unwrap())
}

async fn append(session: &mut Session<MemoryBackend>, records: &Log) {
    session
        .append(
            &records
                .iter()
                .map(|(_, record)| record.clone())
                .collect::<Vec<_>>(),
            true,
        )
        .await
        .unwrap();
}

pub(super) async fn assert_unknown_route_keeps_the_plan_waiting(
    module: &Module,
    executor: &Arc<LoopExecutor>,
    model: &ModelHandle,
) {
    let (mut session, parts, mut records) = snapshot(module).await;
    let attempt = records
        .iter_mut()
        .rev()
        .find_map(|(_, record)| match record {
            Record::Attempt(attempt) if attempt.sent_at_ms.is_some() => Some(attempt),
            _ => None,
        })
        .unwrap();
    remove_telemetry_member(attempt, "routed_model");
    append(&mut session, &records).await;
    let mut actor = crate::store_actor::StoreActor::new(
        module.key.clone(),
        session,
        executor.clone(),
        Box::new(parts),
    )
    .with_clock(Arc::new(|| 10));
    assert!(actor
        .run_plan(
            model,
            None,
            false,
            &request("r2").input,
            None,
            &mut crate::store_actor::send_preview::SendPhases::default()
        )
        .await
        .unwrap()
        .1
        .is_none());
    assert!(actor.last_send().await.unwrap().is_none());
}

fn remove_telemetry_member(attempt: &mut broca_session_store::record::Attempt, field: &str) {
    let mut telemetry = attempt
        .telemetry
        .as_ref()
        .unwrap()
        .parse()
        .as_object()
        .unwrap()
        .clone();
    assert!(telemetry.remove(field).is_some());
    attempt.telemetry =
        (!telemetry.is_empty()).then(|| serde_json::Value::Object(telemetry).into());
}

struct UnknownCharge;

impl ChargeBasisResolver for UnknownCharge {
    fn resolve_charge_basis(&self, _: &str, _: &str) -> (ChargeBasis, u32) {
        (ChargeBasis::Unknown, 1)
    }
    fn charge_basis_overrides(&self) -> String {
        broca_core::NO_CHARGE_BASIS_OVERRIDES.into()
    }
}

fn billing_facts(module: &Module, parts: &SharedParts, records: &Log) -> Vec<AttemptFact> {
    let evidence = attempt_evidence(records, "r1");
    assert!(evidence[0].routed_model.is_none());
    let billing = billing_records(records, "r1", &module.key, parts).unwrap();
    compute_attempt_facts(
        &billing,
        &RunId("r1".into()),
        &evidence,
        "fixed-instance",
        &UnknownCharge,
    )
    .attempts
}

fn live_projection(records: &Log) -> Vec<String> {
    let mut projection = crate::store_control::StoreControl::default();
    records
        .iter()
        .enumerate()
        .flat_map(|(at, (seq, record))| {
            projection
                .project_live(*seq, record, records.get(at + 1).map(|(_, record)| record))
                .unwrap()
        })
        .map(|unit| format!("{unit:?}"))
        .collect()
}

pub(super) async fn assert_compatible_source_marker(module: &Module) {
    let (mut session, parts, mut records) = snapshot(module).await;
    for (_, record) in &mut records {
        if let Record::Attempt(attempt) = record {
            attempt.served_account_ref = Some("fixture-account".into());
        }
    }
    let mut without = records.clone();
    let source = without
        .iter_mut()
        .find_map(|(_, record)| match record {
            Record::Attempt(attempt) if attempt.sent_at_ms.is_some() => Some(attempt),
            _ => None,
        })
        .unwrap();
    let attempt_id = source.attempt_id.clone();
    let telemetry = source.telemetry.as_ref().unwrap().parse();
    assert_eq!(telemetry["sent_on_primary"], true);
    assert!(
        telemetry.get("routed_model").is_none(),
        "older readers use absence to identify the primary"
    );
    remove_telemetry_member(source, "sent_on_primary");

    let find_source = |records: &Log| {
        billing_facts(module, &parts, records)
            .into_iter()
            .find(|fact| fact.attempt_id.as_deref() == attempt_id.as_deref())
            .expect("the source send has an export fact")
    };
    let before = find_source(&without);
    let after = find_source(&records);
    assert_eq!(before.fact_id, after.fact_id);
    assert_eq!(
        serde_json::to_vec(&before).unwrap(),
        serde_json::to_vec(&after).unwrap()
    );
    let events = live_projection(&records);
    assert!(!events.is_empty());
    assert_eq!(live_projection(&without), events);

    // The projected control units and entries are the inputs the CLI displays; the attempt's
    // diagnostic object never becomes a control event or a message.
    append(&mut session, &records).await;
    let (mut unmarked_session, _, _) = snapshot(module).await;
    append(&mut unmarked_session, &without).await;
    let entries = session.entries(1, 25).await.unwrap();
    assert!(!entries.is_empty());
    assert_eq!(entries, unmarked_session.entries(1, 25).await.unwrap());
    let accepted = session.accepted_send("fixture-account", 0).await.unwrap();
    assert_eq!(accepted, broca_core::provider::AcceptedSendEvidence::At(1));
    assert_eq!(
        accepted,
        unmarked_session
            .accepted_send("fixture-account", 0)
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn elapsed_ttl_does_not_prove_a_ride_inside_the_same_run() {
    use broca_provider::wire::{CacheClass, CachePolicy, CacheTtl, MarkerSyntax};
    let first = manifest(&plan("before", &["read"], None, None), "plan-1");
    let pending = manifest(&plan("after", &["read"], None, None), "plan-2");
    let model = ModelHandle::new("bedrock", "claude-opus-5-5");
    let mut frozen = broca_provider::families::bedrock_frozen_config("claude-opus-5-5");
    frozen.cache = Some(CachePolicy {
        version: 1,
        class: CacheClass::Markers {
            syntax: MarkerSyntax::BedrockCachePoint,
            ttl: CacheTtl::FiveMinutes,
            max_breakpoints: 4,
            lookback_blocks: 20,
            tail: None,
            omit_ttl: false,
        },
    });
    let mut executor = executor(vec![confirmed(text_step("a1", "ready"))], None);
    executor.provider.render_config = Some(serde_json::to_value(&frozen).unwrap());
    let (module, executor) = module_with_executor(executor, false, false).await;
    let mut req = request("r1");
    req.model = model.clone();
    send_request(&module, "r1", Some(&first), &mut req).await;
    refresh(&module, 1, pending, Some(NOTE)).await;
    let (mut session, parts, mut records) = snapshot(&module).await;
    records.retain(|(_, record)| !matches!(record, Record::RunEnd(_) | Record::Billed(_)));
    let start = records
        .iter_mut()
        .find_map(|(_, record)| match record {
            Record::RunStart(start) => Some(start),
            _ => None,
        })
        .unwrap();
    start
        .run_choices
        .get_or_insert_with(|| serde_json::json!({"config":{}}))["config"]["mid_run_apply"] =
        true.into();
    assert!(start.declares_mid_run_apply());
    append(&mut session, &records).await;
    let mut actor =
        crate::store_actor::StoreActor::new(module.key.clone(), session, executor, Box::new(parts))
            .with_clock(Arc::new(|| 360_001));
    let sent = actor.session.operations.last_cache_send.as_ref().unwrap();
    assert!(
        actor
            .reported_cache_lapsed(Some(sent), &model, 360_001)
            .await
    );
    let shape = |text| {
        Arc::new(
            broca_provider::cache_evidence::request_shape::from_body(
                frozen.family_id,
                &serde_json::to_vec(
                    &serde_json::json!({"messages":[{"role":"user","content":[{"text":text}]}]}),
                )
                .unwrap(),
            )
            .unwrap(),
        )
    };
    actor
        .request_shapes
        .remember("00".repeat(32), shape("same history"));
    let candidate = |text| broca_session_loop::writer::RidingCandidate {
        run_id: "r1".into(),
        step: 2,
        model: model.clone(),
        view_version: 0,
        shape: Some(shape(text)),
    };
    assert!(
        actor
            .riding_refresh(candidate("same history"), None, &mut Default::default())
            .await
            .is_none(),
        "the elapsed lifetime is not a mid-run riding point"
    );
    assert!(
        actor
            .riding_refresh(
                candidate("rewritten history"),
                None,
                &mut Default::default()
            )
            .await
            .is_some(),
        "a separately proven history ride can apply the pending change"
    );
}

pub(super) async fn assert_mid_run_fallback_keeps_the_plan_waiting(
    module: &Module,
    executor: Arc<LoopExecutor>,
    model: ModelHandle,
    shape: broca_core::request_shape::RequestShape,
    body: &[u8],
) {
    let (mut session, parts, mut records) = snapshot(module).await;
    records.retain(|(_, record)| !matches!(record, Record::RunEnd(_) | Record::Billed(_)));
    let start = records
        .iter_mut()
        .find_map(|(_, record)| match record {
            Record::RunStart(start) => Some(start),
            _ => None,
        })
        .unwrap();
    let primary = start.model.clone();
    start
        .run_choices
        .get_or_insert_with(|| serde_json::json!({"config":{}}))["config"]["mid_run_apply"] =
        true.into();
    append(&mut session, &records).await;
    let mut actor =
        crate::store_actor::StoreActor::new(module.key.clone(), session, executor, Box::new(parts));
    let shape = Arc::new(shape);
    actor.request_shapes.remember(
        broca_core::render::request_digest_hex(body),
        Arc::clone(&shape),
    );
    let last = actor.last_send().await.unwrap().unwrap();
    assert_eq!(last.model, model);
    let digest = broca_core::render::request_digest_hex(body);
    let replay = actor
        .replay_shape_request(&last.attempt, &digest)
        .await
        .unwrap();
    assert_eq!(replay.request.route.as_ref().unwrap().model, model);
    assert_eq!(
        &broca_provider::cache_evidence::request_shape::from_recorded(&replay.request).unwrap(),
        shape.as_ref()
    );
    let mut replayed = Default::default();
    let mut cached = Default::default();
    let input = &request("next").input;
    let cold = actor
        .compare_send_history(&last, 1, input, None, &mut replayed)
        .await;
    let warm = actor
        .compare_send_history(&last, 1, input, None, &mut cached)
        .await;
    assert_eq!(cold, warm);
    assert_eq!(replayed.preview.history.request_replays, 1);
    assert_eq!(cached.preview.history.request_replays, 0);
    let candidate = |model| broca_session_loop::writer::RidingCandidate {
        run_id: "r1".into(),
        step: 2,
        model,
        view_version: 0,
        shape: Some(Arc::clone(&shape)),
    };
    assert!(
        actor
            .riding_refresh(candidate(model.clone()), None, &mut Default::default())
            .await
            .is_none(),
        "a second send on the same legacy fallback does not lose its cache"
    );
    assert!(
        actor
            .riding_refresh(candidate(primary), None, &mut Default::default())
            .await
            .is_some(),
        "a genuine route change still applies"
    );
}
