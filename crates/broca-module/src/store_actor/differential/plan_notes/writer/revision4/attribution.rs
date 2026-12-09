use super::*;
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
    let actor = crate::store_actor::StoreActor::new(
        module.key.clone(),
        session,
        executor.clone(),
        Box::new(parts),
    )
    .with_clock(Arc::new(|| 10));
    assert!(actor
        .run_plan(model, None, false, &request("r2").input)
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
