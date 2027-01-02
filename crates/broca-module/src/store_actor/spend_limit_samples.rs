use broca_protocol::run_events::{RunEvent, RunEventDetail};
use broca_protocol::{BindIdentity, ControlUnit, PauseReason, RunId, SpendLimitReached};
use broca_session_loop::parts::{MemoryParts, SharedParts};
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::record::{
    Pause, Record, Resumed, RoutingAdmission, SpendLimitPause, SpendLimitQuestion,
};
use broca_session_store::session::Session;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};

use super::tests::{actor_with, bind, deployment, executor, idle, send, text_step, triple, ADDR};

const RUN: &str = "example-run";
const PRIVATE_KEY: &str = "private-affinity-must-not-be-projected";

fn assert_no_saved_admission(body: &Value) {
    let text = body.to_string();
    for private in [
        PRIVATE_KEY,
        "routing_admission",
        "private-offer-credential",
        "private-offer-digest",
        "private-cause",
    ] {
        assert!(
            !text.contains(private),
            "unexpected private member or value: {private}"
        );
    }
}

#[derive(Default)]
struct Bus(Mutex<Vec<RunEvent>>);

impl crate::store_run_events::RunEventSink for Bus {
    fn durable(
        &self,
        _: &BindIdentity,
        _: &str,
        _: u64,
        events: Vec<RunEvent>,
    ) -> Option<broca_session_store::session::AppendWait> {
        self.0.lock().unwrap().extend(events);
        None
    }
}

struct Served {
    status: Value,
    result: Value,
    controls: Vec<Value>,
    events: Vec<Value>,
    role_pause: Value,
}

async fn served(session: &Session<&MemoryBackend>, parts: &SharedParts, bus: &Bus) -> Served {
    let reader = crate::store_status::Reader {
        labels: Default::default(),
        parts,
        live: false,
        settled: None,
        session_name: "example-session",
        live_step: None,
    };
    let run_id = RunId(RUN.into());
    let status = reader.run_status(session, &run_id).await.unwrap();
    let result = reader.run_result(session, &run_id).await.unwrap();
    let records = session.open_log_records().await.unwrap();
    let mut projector = crate::store_control::StoreControl::default();
    let mut controls = Vec::new();
    let mut role_pause = Value::Null;
    for (index, (seq, record)) in records.iter().enumerate() {
        for projected in projector
            .project(*seq, record, records.get(index + 1).map(|(_, next)| next))
            .unwrap()
        {
            let Some(unit) = projected.unit else { continue };
            if matches!(unit, ControlUnit::Paused { .. }) {
                role_pause = serde_json::to_value(projected.event.unwrap()).unwrap();
            } else if !matches!(unit, ControlUnit::RunFinished { .. }) {
                continue;
            }
            let frame =
                broca_wire::encode_subscribe_control(*seq, projected.sub_index, &unit).unwrap();
            controls.push(serde_json::from_slice(&frame).unwrap());
        }
    }
    let events = bus
        .0
        .lock()
        .unwrap()
        .iter()
        .filter(|event| {
            matches!(
                event.detail,
                RunEventDetail::Paused { .. } | RunEventDetail::Ended { .. }
            )
        })
        .map(|event| serde_json::from_slice(&event.jcs().unwrap()).unwrap())
        .collect();
    Served {
        status: serde_json::to_value(status).unwrap(),
        result: serde_json::to_value(result).unwrap(),
        controls,
        events,
        role_pause,
    }
}

fn pinned_bytes(actual: &Value, expected: &Value) {
    let projected: Value = expected
        .as_object()
        .unwrap()
        .keys()
        .map(|key| (key.clone(), actual[key].clone()))
        .collect::<serde_json::Map<_, _>>()
        .into();
    assert_eq!(
        broca_protocol::canonical_json_bytes(&projected),
        broca_protocol::canonical_json_bytes(expected),
        "{projected} != {expected}"
    );
}

#[tokio::test]
async fn spend_limit_pause_projects_the_contract_and_serves_reader_samples() {
    let vectors: Value = serde_json::from_str(
        cortexkit_role_llm_runner::vectors::file("spend-limit-pause.json").unwrap(),
    )
    .unwrap();
    let detail: SpendLimitReached =
        serde_json::from_value(vectors["status"]["spend_limit"].clone()).unwrap();

    // Take ordinary start-to-finish records from a deterministic run. The fixture writer
    // inserts the pause and resume at the first dispatch boundary, without a budget service.
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let mut step = text_step("example-answer", "The run continued.");
    step.insert(0, super::billing_tests::attempt(1, "complete"));
    let (commands, finished, _) = actor_with(executor(vec![step], None), parts.clone()).await;
    assert!(matches!(
        send(&commands, RUN, "Continue when the limit clears.").await,
        crate::actor::SendOutcome::Active { .. }
    ));
    idle(&commands).await;
    drop(commands);
    let finished = finished.await.unwrap();
    let records: Vec<_> = finished
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .map(|(_, mut record)| {
            if let Record::RunEnd(end) = &mut record {
                end.ts_ms = Some(1_900_000_001_000);
            }
            record
        })
        .filter(|record| !matches!(record, Record::WriterOpened(_)))
        .collect();
    let step = records
        .iter()
        .position(|record| matches!(record, Record::StepStart(_)))
        .unwrap();
    let (prefix, tail) = records.split_at(step);
    // Keep the existing samples' record positions. The private case alone needs an attempt
    // record so its completed run exports real attempt usage.
    let sample_tail: Vec<_> = tail
        .iter()
        .filter(|record| !matches!(record, Record::Attempt(_)))
        .cloned()
        .collect();

    for (name, card_id, private) in [
        ("with-card", detail.card_id.clone(), false),
        ("refused", None, false),
        ("reserved", None, false),
        ("private-admission", detail.card_id.clone(), true),
    ] {
        let backend = MemoryBackend::default();
        let address = SessionAddr(ADDR.into());
        let mut writer = Session::create(&backend, address.clone(), triple(), &deployment(), false)
            .await
            .unwrap();
        let bus = Arc::new(Bus::default());
        crate::store_run_events::observe(&mut writer, &bind(), bus.clone());
        writer.append(prefix, true).await.unwrap();
        let floor = broca_records::floor::RECORD_FIELDS_FEATURE_V6;
        assert!(!writer.head().features.iter().any(|name| name == floor));
        let mut answer = detail.clone();
        answer.card_id = card_id.clone();
        // Simulate a later writer. The current writer still omits this field on disk.
        if name == "reserved" {
            assert!(answer.limit.spent_nanos > 0);
            answer.limit.held_nanos = Some(1);
        }
        let mut pause = Pause {
            run_id: RUN.into(),
            reason: PauseReason::SpendLimit,
            ts_ms: Some(1_900_000_000_000),
            error: None,
            account_limit: None,
            spend_limit: Some(Box::new(SpendLimitPause {
                detail: answer,
                request_id: format!("{RUN}:step-1"),
                question: SpendLimitQuestion::BudgetOwner,
            })),
            unsettled: None,
            routing_admission: None,
        };
        if private {
            let spend = pause.spend_limit.as_mut().unwrap();
            spend.detail.causes =
                Some(json!([{"module":"example-router", "code":"private-cause"}]));
            spend.question = SpendLimitQuestion::RoutingAdmission;
            spend.request_id = RUN.into();
            let saved = json!({
                "auth_method": "apikey", "conversation_key_source": "caller",
                "params": {
                    "provider": "p", "model": "m", "affinity_model": "m",
                    "conversation_key": PRIVATE_KEY, "caller": {"runner": "broca"},
                    "admission_id": RUN, "mode": "admit", "initial_input_bytes": 42,
                    "initial_input_estimated": true, "hold_wait_max_s": 0,
                    "candidates": {"view_digest": "private-offer-digest", "accounts": [{
                        "account_id": "example-account", "credential_id": "private-offer-credential"
                    }]}
                }
            });
            pause.routing_admission = Some(Box::new(
                RoutingAdmission::from_json(saved, RUN, false).unwrap(),
            ));
        }
        let pause_seq = writer.append(&[Record::Pause(pause)], true).await.unwrap();
        assert!(writer.head().features.iter().any(|name| name == floor));
        let view = Session::view(&backend, address.clone(), &triple(), &deployment())
            .await
            .unwrap();
        assert!(view.head().features.iter().any(|name| name == floor));
        if private {
            let (_, restored) = view.newest_pause(RUN).await.unwrap().unwrap();
            let evidence = restored.spend_limit.as_ref().unwrap();
            assert_eq!(
                evidence.detail.causes.as_ref().unwrap()[0]["code"],
                "private-cause"
            );
            let head = crate::store_head::build(&view, &parts, false)
                .await
                .unwrap();
            let body = serde_json::to_value(head.reply).unwrap();
            assert_eq!(
                body["last_run_spend_limit"],
                serde_json::to_value(&detail).unwrap()
            );
            assert_no_saved_admission(&body);
        }
        let paused = served(&view, &parts, &bus).await;
        let mut expected = vectors.clone();
        if name == "reserved" {
            for surface in ["status", "result", "event"] {
                expected[surface]["spend_limit"]["limit"]["held_nanos"] = json!(1);
            }
        }
        if card_id.is_none() {
            for surface in ["status", "result", "event"] {
                expected[surface]["spend_limit"]
                    .as_object_mut()
                    .unwrap()
                    .remove("card_id");
            }
        }
        pinned_bytes(&paused.status, &expected["status"]);
        assert_eq!(paused.status["pause_reason"], expected["status"]["reason"]);
        pinned_bytes(&paused.result, &expected["result"]);
        pinned_bytes(&paused.role_pause, &expected["event"]);
        let mut control = expected["event"].clone();
        control["type"] = json!("paused");
        assert_eq!(paused.controls.len(), 1);
        pinned_bytes(&paused.controls[0]["unit"], &control);
        assert_eq!(paused.events.len(), 1);
        pinned_bytes(
            &paused.events[0],
            &json!({"run_id": RUN,
            "pause_reason": expected["status"]["reason"], "spend_limit": expected["status"]["spend_limit"]}),
        );
        if private {
            for body in [
                &paused.status,
                &paused.result,
                &paused.role_pause,
                &paused.controls[0],
                &paused.events[0],
            ] {
                assert_no_saved_admission(body);
            }
        } else {
            sample(name, &paused);
        }

        if card_id.is_some() {
            drop(view);
            writer
                .append(
                    &[Record::Resumed(Resumed {
                        run_id: RUN.into(),
                        resumed_from_seq: pause_seq,
                        messages: 1,
                        model_steps: 0,
                        tool_results: 0,
                        redone: Vec::new(),
                        indeterminate: Vec::new(),
                        terminal_batch: None,
                    })],
                    true,
                )
                .await
                .unwrap();
            writer
                .append(if private { tail } else { &sample_tail }, true)
                .await
                .unwrap();
            let view = Session::view(&backend, address, &triple(), &deployment())
                .await
                .unwrap();
            let completed = served(&view, &parts, &bus).await;
            for body in [&completed.status, &completed.result] {
                assert_eq!(body["state"], "completed", "{body}");
                assert!(body.get("spend_limit").is_none());
            }
            assert_eq!(
                completed.result["final_message"]["text"],
                "The run continued."
            );
            assert_eq!(completed.controls[0], paused.controls[0]);
            assert_eq!(completed.events[0], paused.events[0]);
            assert_eq!(completed.controls[1]["unit"]["type"], "run_finished");
            assert_eq!(completed.events[1]["terminal"], "completed");
            if private {
                assert_no_saved_admission(&completed.result);
                assert_spend_exports_are_private(&view, &parts).await;
            } else {
                sample("completed", &completed);
            }
        }
    }
}

async fn assert_spend_exports_are_private(view: &Session<&MemoryBackend>, parts: &SharedParts) {
    use broca_core::billing::attempt::compute_attempt_facts;
    use broca_session_loop::billing::{attempt_evidence, billing_records};

    let log = view.records_from(0).await.unwrap();
    let bill = billing_records(&log, RUN, &bind(), parts).unwrap();
    let attempts = attempt_evidence(&log, RUN);
    let export = compute_attempt_facts(&bill, &RunId(RUN.into()), &attempts, "synthetic");
    assert_eq!(export.attempts.len(), 1);
    assert_no_saved_admission(&json!({"segments": export.segments, "attempts": export.attempts}));
}

fn sample(name: &str, value: &Served) {
    let Some(dir) = std::env::var_os("BROCA_SPEND_LIMIT_SAMPLE_DIR") else {
        return;
    };
    write_sample(&std::path::PathBuf::from(dir), name, value);
}

fn write_sample(dir: &std::path::Path, name: &str, value: &Served) {
    std::fs::create_dir_all(dir).unwrap();
    for (surface, body) in [
        ("run_status", value.status.clone()),
        ("run_result", value.result.clone()),
        ("control", json!(value.controls)),
        ("bus", json!(value.events)),
    ] {
        let mut bytes = serde_json::to_vec_pretty(&body).unwrap();
        bytes.push(b'\n');
        std::fs::write(dir.join(format!("{name}.{surface}.json")), bytes).unwrap();
    }
}

#[cfg(feature = "test-clock")]
#[path = "spend_limit_writer_tests.rs"]
mod writer;
