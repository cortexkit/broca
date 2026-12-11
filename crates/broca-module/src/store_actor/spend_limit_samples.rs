use broca_protocol::run_events::{RunEvent, RunEventDetail};
use broca_protocol::{BindIdentity, ControlUnit, PauseReason, RunId, SpendLimitReached};
use broca_session_loop::parts::{MemoryParts, SharedParts};
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::record::{Pause, Record, Resumed, SpendLimitPause, SpendLimitQuestion};
use broca_session_store::session::Session;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};

use super::tests::{actor_with, bind, deployment, executor, idle, send, text_step, triple, ADDR};

const RUN: &str = "example-run";

#[derive(Default)]
struct Bus(Mutex<Vec<RunEvent>>);

impl crate::store_run_events::RunEventSink for Bus {
    fn durable(&self, _: &BindIdentity, _: &str, _: u64, events: Vec<RunEvent>) {
        self.0.lock().unwrap().extend(events);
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
    let (commands, finished, _) = actor_with(
        executor(
            vec![text_step("example-answer", "The run continued.")],
            None,
        ),
        parts.clone(),
    )
    .await;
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

    for (name, card_id) in [("with-card", detail.card_id.clone()), ("refused", None)] {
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
        let pause_seq = writer
            .append(
                &[Record::Pause(Pause {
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
                })],
                true,
            )
            .await
            .unwrap();
        assert!(writer.head().features.iter().any(|name| name == floor));
        let view = Session::view(&backend, address.clone(), &triple(), &deployment())
            .await
            .unwrap();
        assert!(view.head().features.iter().any(|name| name == floor));
        let paused = served(&view, &parts, &bus).await;
        let mut expected = vectors.clone();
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
        sample(name, &paused);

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
                    })],
                    true,
                )
                .await
                .unwrap();
            writer.append(tail, true).await.unwrap();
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
            sample("completed", &completed);
        }
    }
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
