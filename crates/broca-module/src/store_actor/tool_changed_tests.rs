//! A call its provider refuses because it now serves another major of the tool raises
//! `tool_changed` on the control lane (llm-runner `tool_versions`), projected from the call's
//! stored outcome, so a replay from a cursor serves it again.

use broca_protocol::caller::ControlUnit;
use cortexkit_role_llm_runner::live::{LiveEvent, ToolChanged};
use serde_json::json;
use std::sync::Arc;

use super::subscribe_tests::{resume, subscribe};
use super::tests::{actor, executor, idle, read_step, send, text_step};
use crate::actor::SendOutcome;
use crate::fanout::{ControlEvent, Delivery, FromCursor};
use crate::store_control::StoreControl;

#[tokio::test]
async fn a_major_change_refusal_raises_tool_changed_on_its_calls_message() {
    let expected = format!("tp2:read:{}:2", "a".repeat(64));
    let current = format!("tp2:read:{}:3", "b".repeat(64));
    let mut executor = executor(vec![read_step("a1"), text_step("a2", "done")], None);
    executor.planes.major_changed =
        Some(json!({"tool": "read", "expected": expected, "current": current}));
    let (commands, served, _) = actor(executor).await;
    assert!(matches!(
        send(&commands, "r1", "read it").await,
        SendOutcome::Active { .. }
    ));
    idle(&commands).await;
    drop(commands);
    let session = served.await.unwrap();
    let records = session.open_log_records().await.unwrap();
    let mut control = StoreControl::default();
    let mut changed = Vec::new();
    for (at, (seq, record)) in records.iter().enumerate() {
        let next = records.get(at + 1).map(|(_, record)| record);
        for unit in control.project(*seq, record, next).unwrap() {
            if let Some(LiveEvent::ToolChanged(event)) = unit.event {
                changed.push((unit.unit.expect("tool_changed has a unit"), event));
            }
        }
    }
    let [(unit, event)] = changed.as_slice() else {
        panic!("one tool_changed, got {changed:?}");
    };
    assert_eq!(*event, ToolChanged::new("aft", "read", expected, current));
    assert!(
        matches!(unit, ControlUnit::MessageBoundary { .. }),
        "it rides the boundary of the call's message: {unit:?}"
    );
}

async fn through_run_finished(
    stream: &mut tokio::sync::mpsc::Receiver<Delivery>,
) -> Vec<Arc<ControlEvent>> {
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        let mut controls = Vec::new();
        loop {
            match stream.recv().await.expect("subscription remains open") {
                Delivery::Control(control) => {
                    let finished = matches!(control.1, Some(ControlUnit::RunFinished { .. }));
                    controls.push(control);
                    if finished {
                        return controls;
                    }
                }
                Delivery::Display(_) => {}
                other => panic!("unexpected delivery: {other:?}"),
            }
        }
    })
    .await
    .expect("receive the run's terminal control")
}

fn major_change_step(call_id: &str) -> Vec<broca_protocol::NormalizedEvent> {
    let mut step = read_step("a1");
    let broca_protocol::NormalizedEvent::Control(
        broca_protocol::ProviderControl::AssistantMessage { message },
    ) = &mut step[0]
    else {
        panic!("scripted assistant message");
    };
    let broca_protocol::content::ContentBlock::ToolCall(call) = &mut message.content[0] else {
        panic!("scripted tool call");
    };
    call.tool_call_id.0 = call_id.into();
    step
}

fn capture_refusal_warnings(call_id: &'static str) -> broca_test_support::LogCapture {
    broca_test_support::LogCapture::observe(move |event| {
        event.target == "broca.store_control"
            && event.level == tracing::Level::WARN
            && event
                .fields
                .get("tool_call_id")
                .is_some_and(|id| id == call_id)
    })
}

async fn observe_major_change_refusal(
    call_id: &'static str,
    refusal: serde_json::Value,
    expected_event: Option<ToolChanged>,
) -> Vec<broca_test_support::LogEvent> {
    let logs = capture_refusal_warnings(call_id);
    let mut executor = executor(
        vec![major_change_step(call_id), text_step("a2", "done")],
        None,
    );
    executor.planes.major_changed = Some(refusal);
    let (commands, served, _) = actor(executor).await;
    let mut live = subscribe(&commands, FromCursor::Start, true).await;
    assert!(matches!(
        send(&commands, "r1", "read it").await,
        SendOutcome::Active { .. }
    ));
    let live_controls = through_run_finished(&mut live).await;
    let warnings = logs.events();
    let run_start = live_controls
        .iter()
        .find(|control| matches!(control.1, Some(ControlUnit::RunStarted { .. })))
        .expect("live run start")
        .0;
    let mut replay = subscribe(&commands, resume(run_start), false).await;
    let replay_controls = through_run_finished(&mut replay).await;
    for controls in [&live_controls, &replay_controls] {
        assert!(controls.iter().any(|control| matches!(&control.1,
            Some(ControlUnit::ToolResult { result }) if result.tool_call_id.0 == call_id && result.is_error
        )));
        let events: Vec<_> = controls
            .iter()
            .filter_map(|control| match &control.2 {
                Some(LiveEvent::ToolChanged(event)) => Some(event),
                _ => None,
            })
            .collect();
        assert_eq!(events.as_slice(), expected_event.iter().collect::<Vec<_>>());
    }
    assert_eq!(
        logs.events().len(),
        warnings.len(),
        "cursor replay must stay quiet"
    );
    idle(&commands).await;
    drop(commands);
    let session = served.await.unwrap();
    crate::store_fanout::measure_seed(&session).await.unwrap();
    assert_eq!(
        logs.events().len(),
        warnings.len(),
        "seeding from history must stay quiet"
    );
    warnings
}

#[tokio::test]
async fn malformed_major_change_refusal_warns_once_even_with_cursor_replay() {
    let warnings = observe_major_change_refusal(
        "major-change-without-current",
        json!({"tool": "read", "expected": "private-expected-pin"}),
        None,
    )
    .await;
    let [warning] = warnings.as_slice() else {
        panic!("one WARN for the missing current pin, got {warnings:?}");
    };
    assert_eq!(warning.fields["dispatched_provider"], "aft");
    assert_eq!(warning.fields["missing_or_invalid"], "refusal.current");
    assert!(!warning
        .fields
        .values()
        .any(|value| value.contains("private-expected-pin")));
}

#[tokio::test]
async fn complete_major_change_refusal_raises_event_without_warn() {
    let warnings = observe_major_change_refusal(
        "major-change-with-complete-detail",
        json!({"tool": "read", "expected": "tp2:read:abc:2", "current": "tp2:read:def:3"}),
        Some(ToolChanged::new(
            "aft",
            "read",
            "tp2:read:abc:2",
            "tp2:read:def:3",
        )),
    )
    .await;
    assert!(
        warnings.is_empty(),
        "a raisable refusal must not warn: {warnings:?}"
    );
}

#[tokio::test]
async fn routed_schema_or_major_refusal_neither_emits_tool_changed_nor_warns() {
    use broca_session_store::record::Record;
    use cortexkit_role_tool_provider::errors::{TOOL_MAJOR_CHANGED, TOOL_SCHEMA_CHANGED};

    let call_id = "routed-change-no-refresh";
    let mut executor = executor(
        vec![major_change_step(call_id), text_step("a2", "done")],
        None,
    );
    executor.planes.major_changed =
        Some(json!({"tool":"read","expected":"default-pin","current":"remote-pin"}));
    let (commands, served, _) = actor(executor).await;
    assert!(matches!(
        send(&commands, "r1", "read it").await,
        SendOutcome::Active { .. }
    ));
    idle(&commands).await;
    drop(commands);
    let session = served.await.unwrap();
    let original = session.open_log_records().await.unwrap();
    // Neither code can signal a change to the default provider's tool definition from a routed call.
    // A routed major refusal missing a pin also must not warn, unlike its local counterpart.
    for (reason, current) in [
        (TOOL_MAJOR_CHANGED, Some("remote-pin".into())),
        (TOOL_MAJOR_CHANGED, None),
        (TOOL_SCHEMA_CHANGED, Some("c".repeat(64))),
        (TOOL_SCHEMA_CHANGED, None),
    ] {
        let mut records = original.clone();
        let outcome = records
            .iter_mut()
            .find_map(|(_, record)| match record {
                Record::ToolOutcome(outcome) if outcome.tool_call_id.0 == call_id => Some(outcome),
                _ => None,
            })
            .expect("the provider refused the call");
        assert_eq!(outcome.reason.as_deref(), Some(TOOL_MAJOR_CHANGED));
        outcome.reason = Some(reason.into());
        let mut detail = outcome.detail.as_ref().unwrap().parse();
        detail["provider"] = json!("fed:0123456789abcdef0123456789abcdef:aft");
        detail["routed_target"] = json!(true);
        let refusal = detail["refusal"].as_object_mut().unwrap();
        if reason == TOOL_SCHEMA_CHANGED {
            refusal.insert("expected".into(), json!("d".repeat(64)));
        }
        if let Some(current) = current {
            refusal.insert("current".into(), json!(current));
        } else {
            assert!(refusal.remove("current").is_some());
        }
        outcome.detail = Some(detail.into());

        let logs = capture_refusal_warnings(call_id);
        let mut control = StoreControl::default();
        for (at, (seq, record)) in records.iter().enumerate() {
            let next = records.get(at + 1).map(|(_, record)| record);
            for unit in control.project_live(*seq, record, next).unwrap() {
                assert!(!matches!(unit.event, Some(LiveEvent::ToolChanged(_))));
            }
        }
        assert!(
            logs.events().is_empty(),
            "a routed refusal is not a missing-detail case: {:?}",
            logs.events()
        );
    }
}
