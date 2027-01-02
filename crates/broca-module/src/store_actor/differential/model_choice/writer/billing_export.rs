use super::*;
use crate::store_actor::billing_tests::{attempt, billing, Export};
use broca_core::billing::attempt::{compute_attempt_facts, RunAttemptFacts};
use broca_core::context::ExportIndex;
use broca_session_loop::billing::{attempt_evidence, billing_records, session_records};
use broca_session_loop::parts::{MemoryParts, SharedParts};
use broca_session_store::{backend::SessionBackend, session::Recovery};

fn fact_bytes<T: serde::Serialize>(rows: &[T]) -> Vec<String> {
    rows.iter()
        .map(|row| serde_json::to_string(row).unwrap())
        .collect()
}

async fn rebuilt(
    session: &Session<&MemoryBackend>,
    parts: &SharedParts,
    source: &str,
) -> (Vec<String>, Vec<String>) {
    let records = session_records(session, "r1").await.unwrap();
    let attempts = attempt_evidence(&records, "r1");
    let billing = billing_records(&records, "r1", &tests::bind(), parts).unwrap();
    let RunAttemptFacts {
        segments, attempts, ..
    } = compute_attempt_facts(
        &billing,
        &broca_protocol::RunId("r1".into()),
        &attempts,
        source,
    );
    (fact_bytes(&segments), fact_bytes(&attempts))
}

async fn trial_billing(cipher: Cipher) {
    let mut second_step = text_step("m2", "another model's answer");
    second_step.splice(0..0, [attempt(1, "http_error"), attempt(2, "complete")]);
    let routes = Arc::new(Routes {
        grants: true,
        provider: executor(vec![second_step], None).provider,
        asked: Mutex::default(),
        released: Mutex::default(),
        proposed: AtomicU64::default(),
        unavailable_at_step: None,
        wait: Mutex::default(),
    });
    let mut first_step = tests::read_step("m1");
    first_step.insert(0, attempt(1, "complete"));
    let mut script = executor(vec![first_step], None);
    script.auth_selection = Some(serde_json::from_value(json!({
        "credential_id": "original-key", "account_ref": "original-account",
        "account_decision": {"path":"routed", "admission_id":"r1", "decision_id":"original-decision"},
    })).unwrap());
    let reached = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    script.batch_close_gate = Some((reached.clone(), release.clone()));
    script.model_trial = Some(routes.clone());

    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let export = Export::clean(backend);
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let addr = SessionAddr(tests::ADDR.into());
    let triple = tests::triple();
    let deployment = tests::deployment().creating(cipher);
    let session = Session::create(backend, addr.clone(), triple.clone(), &deployment, false)
        .await
        .unwrap();
    let actor = StoreActor::new(
        tests::bind(),
        session,
        Arc::new(script),
        Box::new(parts.clone()),
    )
    .with_readers(Arc::new(move || backend))
    .with_billing(billing(&export));
    let (commands, receiver) = mpsc::unbounded_channel();
    let served = tokio::spawn(actor.serve(receiver));
    let commands = Commands::over(commands, backend);
    start_following(&commands).await;
    wait_for(&reached).await;
    select_at_step(&commands, backend, &parts, cipher, 1, "other").await;
    release.notify_one();
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, idle(&commands))
        .await
        .unwrap();
    drop(commands);
    let session = served.await.unwrap();
    drop(session);

    let attempts = export.attempts();
    let rows: Vec<_> = attempts
        .iter()
        .map(|fact| {
            (
                fact.step_id,
                fact.attempt,
                fact.model.as_str(),
                fact.auth_selection.as_deref(),
                fact.usage_by_model.is_some(),
            )
        })
        .collect();
    assert_eq!(
        rows,
        [
            (1, 1, "m", Some("original-key"), true),
            (2, 1, "other", Some("fixture-key"), false),
            (2, 2, "other", Some("fixture-key"), true),
        ]
    );
    let trial = routes.asked.lock().unwrap()[0].clone();
    assert_eq!(attempts[1].admission_id.as_deref(), Some(trial.as_str()));
    assert_eq!(attempts[2].admission_id.as_deref(), Some(trial.as_str()));
    let segments: Vec<_> = export.facts().into_iter().map(|(_, json)| json).collect();
    let from_live = (segments, fact_bytes(&attempts));

    let mut reopened = Session::load(backend, addr.clone(), &triple, &deployment)
        .await
        .unwrap();
    assert_eq!(
        rebuilt(&reopened, &parts, export.source_instance_id()).await,
        from_live
    );
    let (_, after_billing) = reopened.open_log();
    // Tear an unsynced record after the bill, not any byte the billed run depends on.
    reopened
        .append(
            &[Record::Event(broca_session_store::record::Event {
                name: "fixture_after_billing".into(),
                run_id: None,
                body: Some(json!("tail".repeat(64))),
            })],
            false,
        )
        .await
        .unwrap();
    let (log, log_end) = reopened.open_log();
    drop(reopened);
    let mut bytes = backend.read_log(&addr, &log, 0..log_end).await.unwrap();
    bytes[(after_billing + (log_end - after_billing) / 2) as usize] ^= 0x40;
    backend.set_log(&addr, &log, bytes);
    let repair = Session::recover(backend, addr.clone(), &triple, &deployment, 19_000)
        .await
        .unwrap();
    assert!(matches!(repair, Recovery::Recovered(_)));
    let repaired = Session::load(backend, addr, &triple, &deployment)
        .await
        .unwrap();
    assert_eq!(
        rebuilt(&repaired, &parts, export.source_instance_id()).await,
        from_live
    );
}

#[tokio::test]
async fn mid_run_model_bills_the_actual_placement_live_reopened_and_repaired() {
    if !crate::model_change::changes_model_in_a_run() {
        return;
    }
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        trial_billing(cipher).await;
    }
}
