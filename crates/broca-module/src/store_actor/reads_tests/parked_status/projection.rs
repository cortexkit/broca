use super::*;
use broca_protocol::BindPrincipal;
use broca_records::record::SendEndReason;
use broca_session_store::record::{
    Delivery, DeliveryOrdered, QueuedSend, ResultAppend, Retraction, RideEnvelope, RideForm,
    SendEnded, Steer,
};
use serde_json::json;

mod delivered_message;
mod memory_relief;
mod undelivered;

fn send(id: &str, key: &str, principal: Option<BindPrincipal>) -> StoreReadRequest {
    StoreReadRequest::SendStatus {
        assigned: Some(RunId(id.into())),
        send_id: key.into(),
        principal,
    }
}

fn run(id: &str) -> StoreReadRequest {
    StoreReadRequest::RunStatusReply(RunId(id.into()))
}

fn bytes(reply: StoreReadReply) -> Vec<u8> {
    use crate::serve::ServeError;
    match reply {
        StoreReadReply::SendStatus(Ok(reply)) => serde_json::to_vec(&reply).unwrap(),
        StoreReadReply::RunStatusReply(Ok(reply)) => serde_json::to_vec(&reply).unwrap(),
        StoreReadReply::SendStatus(Err(ServeError::UnknownSend)) => {
            br#"{"state":"unknown_send"}"#.to_vec()
        }
        StoreReadReply::SendStatus(Err(ServeError::SendRetracted { submission_id })) => {
            serde_json::to_vec(&json!({"state":"retracted","submission_id":submission_id})).unwrap()
        }
        StoreReadReply::SendStatus(Err(ServeError::SendEnded {
            submission_id,
            outcome,
            reason,
        })) => serde_json::to_vec(&broca_wire::ordered_send_ended_reply(
            &submission_id,
            outcome,
            reason,
        ))
        .unwrap(),
        StoreReadReply::SendStatus(Err(error)) | StoreReadReply::RunStatusReply(Err(error)) => {
            panic!("{error:?}")
        }
        _ => panic!("expected a status reply"),
    }
}

fn loads(m: &Module) -> u64 {
    m.runtime().views().memory(|_| 0).loads.unwrap()
}

async fn compared(m: &Module, request: &StoreReadRequest, state: &str) -> Value {
    let before = loads(m);
    let expected = bytes(m.fresh(request).await);
    let reply: Value = serde_json::from_slice(&expected).unwrap();
    assert_eq!(reply["state"], state, "{reply}");
    assert_eq!(
        bytes(m.served(request).await),
        expected,
        "first read: {request:?}"
    );
    assert_eq!(
        bytes(m.served(request).await),
        expected,
        "repeat: {request:?}"
    );
    assert_eq!(loads(m), before, "a whole-view load for {request:?}");
    reply
}

fn queued(id: &str, receipt: Value) -> Record {
    Record::QueuedSend(QueuedSend {
        submission_id: format!("sub-{id}"),
        send_id: Some(id.into()),
        input: Vec::new(),
        setup: Vec::new(),
        ts_ms: None,
        written_at_ms: None,
        request: None,
        receipt: Some(receipt.into()),
        delivery: None,
        message_marks: None,
        named_speaker: None,
        kept_notice: None,
        media: Vec::new(),
    })
}

fn ordered(id: &str, principal: Option<&BindPrincipal>) -> Record {
    Record::DeliveryOrdered(DeliveryOrdered {
        submission_id: format!("sub-{id}"),
        order: json!({"modes":["steer"]}),
        sent_by: principal.map(|principal| serde_json::to_value(principal).unwrap()),
    })
}

fn ended(id: &str, reason: SendEndReason) -> Record {
    Record::SendEnded(SendEnded {
        submission_id: format!("sub-{id}"),
        reason: Some(serde_json::to_value(reason).unwrap()),
    })
}

fn retracted(id: &str) -> Record {
    Record::Retraction(Retraction {
        submission_id: format!("sub-{id}"),
        failure: None,
        ended: None,
    })
}

#[tokio::test]
async fn closed_status_projection_preserves_queued_fates_and_recorded_waits() {
    let m = closed_run().await;
    let mut writer = m.writer().await;
    let awaits = json!({
        "party":"runner", "reason":"runner_restart", "since_ms":100, "deadline_ms":90100
    });
    writer
        .append(
            &[
                queued("retract", json!({})),
                retracted("retract"),
                queued("expire", json!({})),
                ended("expire", SendEndReason::Expired),
                queued("replace", json!({})),
                ended(
                    "replace",
                    SendEndReason::Superseded {
                        by: broca_protocol::SubmissionId("sub-next".into()),
                    },
                ),
                ordered("wait", None),
                queued("wait", json!({"send_awaits": awaits})),
            ],
            true,
        )
        .await
        .unwrap();
    writer.close().await.unwrap();

    for (id, state) in [
        ("retract", "retracted"),
        ("expire", "expired"),
        ("replace", "superseded"),
        ("wait", "pending"),
    ] {
        compared(&m, &run(id), state).await;
        let reply = compared(&m, &send(id, id, None), state).await;
        if id == "wait" {
            assert_eq!(reply["send_awaits"], awaits);
        }
    }
}

/// What a closed chat's waiting send says it waits for: the vault while it does, whatever was under
/// way when it was queued, and nothing once something else refused its run. The broca restart that
/// its own record names is over by then.
#[cfg(feature = "test-clock")]
#[tokio::test]
async fn a_closed_chats_send_says_that_it_waits_for_the_vault() {
    use broca_session_store::record::{SendWaitReason, SendWaiting};
    let restart = json!({
        "party":"runner", "reason":"runner_restart", "since_ms":100, "deadline_ms":90100
    });
    let vault = json!({
        "party": "runner", "reason": "credential_vault_unavailable",
        "since_ms": 5_000, "deadline_ms": 305_000,
    });
    for told in [true, false] {
        let _switches = broca_protocol::vault_wait::record_vault_wait_for_test(told);
        let m = closed_run().await;
        let mut records = vec![
            ordered("wait", None),
            queued("wait", json!({"send_awaits": restart})),
        ];
        for (waiting, expected) in [
            (None, Some(&restart)),
            (Some(true), Some(&vault)),
            (Some(false), None),
            (Some(true), Some(&vault)),
        ] {
            records.extend(waiting.map(|waiting| {
                Record::SendWaiting(SendWaiting {
                    submission_id: "sub-wait".into(),
                    reason: SendWaitReason::CredentialVaultUnavailable,
                    first_refused_ms: 5_000,
                    waiting,
                    at_ms: 6_000,
                })
            }));
            let mut writer = m.writer().await;
            writer.append(&records, true).await.unwrap();
            writer.close().await.unwrap();
            records.clear();
            compared(&m, &run("wait"), "pending").await;
            let reply = compared(&m, &send("wait", "wait", None), "pending").await;
            let expected = if told { expected } else { Some(&restart) };
            assert_eq!(reply.get("send_awaits"), expected, "{told} {waiting:?}");
        }
    }
}

#[tokio::test]
async fn closed_status_projection_resolves_delegated_ids_and_refuses_mismatched_sender() {
    let m = closed_run().await;
    let owner = BindPrincipal::Reserved {
        module_id: "m-core".into(),
    };
    let delegate = BindPrincipal::Reserved {
        module_id: "m-aft".into(),
    };
    let stranger = BindPrincipal::Reserved {
        module_id: "m-other".into(),
    };
    let qualified = |id: &str| {
        crate::send_fate::qualified_sender_run_id(&RunId(id.into()), &delegate)
            .unwrap()
            .0
    };
    let delegated = qualified("shared");
    let mismatch = qualified("mismatch");
    let duplicate = qualified("duplicate");
    let mut writer = m.writer().await;
    writer
        .append(
            &[
                ordered("shared", Some(&owner)),
                queued("shared", json!({})),
                retracted("shared"),
                ordered(&delegated, Some(&delegate)),
                queued(&delegated, json!({})),
                ended(&delegated, SendEndReason::Expired),
                ordered(&mismatch, Some(&stranger)),
                queued(&mismatch, json!({})),
                retracted(&mismatch),
                ordered(&duplicate, Some(&delegate)),
                queued(&duplicate, json!({})),
                queued(&duplicate, json!({"principal": delegate})),
                retracted(&duplicate),
            ],
            true,
        )
        .await
        .unwrap();
    writer.close().await.unwrap();

    compared(&m, &send("shared", "shared", Some(owner)), "retracted").await;
    let request = send("shared", "shared", Some(delegate.clone()));
    let expected = serde_json::from_slice::<Value>(&bytes(m.fresh(&request).await)).unwrap();
    let reply = compared(&m, &request, expected["state"].as_str().unwrap()).await;
    assert_eq!(reply["submission_id"], format!("sub-{delegated}"));
    let before = m.runtime().parked_send_status_memory().hits;
    compared(
        &m,
        &send("shared", "shared", Some(BindPrincipal::Direct)),
        "unknown_send",
    )
    .await;
    assert_eq!(
        m.runtime().parked_send_status_memory().hits,
        before + 2,
        "the caller still has to own the send on a memo hit"
    );
    compared(
        &m,
        &send("shared", "shared", Some(stranger)),
        "unknown_send",
    )
    .await;
    for id in ["mismatch", "duplicate"] {
        compared(&m, &send(id, id, Some(delegate.clone())), "unknown_send").await;
    }
}

#[tokio::test]
async fn closed_status_projection_does_not_replace_the_run_result() {
    let m = closed_run().await;
    // The module has never cached the result of the run added by this writer.
    let mut writer = m.writer().await;
    let mut shape = broca_session_store::synthetic::Shape::production(12);
    shape.runs = 1;
    broca_session_store::synthetic::write(&mut writer, &shape)
        .await
        .unwrap();
    writer.close().await.unwrap();
    compared(&m, &run("run-0000"), "completed").await;
    let request = StoreReadRequest::RunResult(RunId("run-0000".into()));
    let result = |reply| match reply {
        StoreReadReply::RunResult(Ok(reply)) => serde_json::to_vec(&reply).unwrap(),
        _ => panic!("expected a completed run result"),
    };
    assert_eq!(
        result(m.served(&request).await),
        result(m.fresh(&request).await)
    );
}

#[tokio::test]
async fn closed_status_projection_checks_legacy_steer_and_the_ordered_delivery_call_key() {
    let m = closed_run().await;
    let mut writer = m.writer().await;
    let steer = |id| {
        Record::Steer(Steer {
            input: Vec::new(),
            written_at_ms: None,
            tags_v1: None,
            receipt: Some(json!({"send_id":id}).into()),
            media: Vec::new(),
            message_marks: None,
            named_speaker: None,
            kept_notice: None,
        })
    };
    let call = broca_protocol::ToolCallId("provider-call".into());
    writer
        .append(
            &[
                steer("legacy"),
                steer("shadow"),
                ordered("shadow", None),
                queued("shadow", json!({})),
                retracted("shadow"),
                ordered("ride", None),
                queued("ride", json!({})),
                Record::ResultAppend(ResultAppend {
                    run_id: "r1".into(),
                    tool_call_id: call.clone(),
                    text: "delivered".into(),
                    notice: None,
                    written_at_ms: None,
                    send_id: None,
                    ride: Some(RideEnvelope {
                        call_key: "ride-key".into(),
                        sender: "broca".into(),
                        forms: vec!["tool_result".into()],
                        form: RideForm::Append,
                        speaks_for: None,
                        named_speaker: None,
                    }),
                }),
                Record::Delivery(Delivery {
                    submission_id: "sub-ride".into(),
                    run_id: "r1".into(),
                    mode: "tool_result".into(),
                    input: Vec::new(),
                    tool_call_id: Some(call),
                    appended_text: Some("delivered".into()),
                    written_at_ms: None,
                    tags_v1: None,
                    input_listed: None,
                    message: None,
                }),
            ],
            true,
        )
        .await
        .unwrap();
    let mut shape = broca_session_store::synthetic::Shape::production(12);
    shape.runs = 1;
    broca_session_store::synthetic::write(&mut writer, &shape)
        .await
        .unwrap();
    writer.seal(None, 1_800_000_000_000).await.unwrap();
    writer.close().await.unwrap();

    let legacy = compared(&m, &send("legacy", "legacy", None), "finished").await;
    assert_eq!(legacy["run_id"], "r1");
    assert_eq!(legacy["delivered"]["as"], "turn");
    assert_eq!(legacy["delivered"]["ref"], "run-0000");
    compared(&m, &send("shadow", "shadow", None), "retracted").await;
    let ride = compared(&m, &send("ride", "ride", None), "finished").await;
    assert_eq!(ride["delivered"]["ref"], "r1");
    assert_eq!(ride["delivered"]["call_key"], "ride-key");
    let carrying_run = compared(&m, &run("ride"), "completed").await;
    assert_eq!(carrying_run["delivered"]["ref"], "r1");
    assert!(carrying_run.get("step").is_none());
}

#[tokio::test]
async fn closed_status_projection_uses_the_carrier_key_only_for_legacy_tool_result_delivery() {
    use broca_session_store::synthetic::{self, Shape};

    let m = module_with_runtime(
        |_| Arc::new(executor(Vec::new(), None)),
        |runtime| runtime.with_view_bytes_for_test(1),
    )
    .await;
    let mut template = Session::create(
        MemoryBackend::default(),
        m.addr(),
        m.triple(),
        &deployment_key(),
        false,
    )
    .await
    .unwrap();
    let mut shape = Shape::production(6);
    shape.runs = 1;
    synthetic::write(&mut template, &shape).await.unwrap();
    let mut records: Vec<_> = template
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .map(|(_, record)| record)
        .collect();
    let (intent, carrier) = records
        .iter()
        .find_map(|r| match r {
            Record::ToolIntent(intent) => Some((
                intent.tool_call_id.clone(),
                intent.call_key.clone().unwrap(),
            )),
            _ => None,
        })
        .unwrap();
    let insert_at = records
        .iter()
        .position(|r| matches!(r, Record::TurnFacts(_)))
        .unwrap()
        + 1;
    let deliveries = [("old-result", "tool_result"), ("old-steer", "steer")]
        .into_iter()
        .flat_map(|(id, mode)| {
            [
                ordered(id, None),
                queued(id, json!({})),
                Record::Delivery(Delivery {
                    submission_id: format!("sub-{id}"),
                    run_id: "run-0000".into(),
                    mode: mode.into(),
                    input: Vec::new(),
                    tool_call_id: Some(intent.clone()),
                    appended_text: None,
                    written_at_ms: None,
                    tags_v1: None,
                    input_listed: None,
                    message: None,
                }),
            ]
        });
    records.splice(insert_at..insert_at, deliveries);

    let mut writer = Session::create(m.backend(), m.addr(), m.triple(), &deployment_key(), true)
        .await
        .unwrap();
    writer.append(&records, true).await.unwrap();
    writer.close().await.unwrap();

    let result = compared(&m, &send("old-result", "old-result", None), "finished").await;
    assert_eq!(result["delivered"]["call_key"], carrier);
    let steer = compared(&m, &send("old-steer", "old-steer", None), "finished").await;
    assert!(steer["delivered"].get("call_key").is_none());
}

async fn write_status_fixture(
    m: &Module,
    messages: usize,
) -> broca_session_store::synthetic::Written {
    use broca_session_store::synthetic::{self, Shape};

    let mut writer = m.writer().await;
    let mut start = writer.find_run_start("r1").await.unwrap().unwrap();
    let mut end = writer
        .find_id(broca_session_store::idindex::IdKind::RunId, "r1")
        .await
        .unwrap()
        .into_iter()
        .find_map(|(_, record)| match record {
            Record::RunEnd(end) => Some(end),
            _ => None,
        })
        .unwrap();
    start.run_id = "final".into();
    start.send_id = Some("final".into());
    start.submission_id = None;
    end.run_id = "final".into();
    let written = synthetic::write(&mut writer, &Shape::production(messages))
        .await
        .unwrap();
    assert!(written.messages >= messages);
    writer
        .append(
            &[Record::RunStart(Box::new(start)), Record::RunEnd(end)],
            true,
        )
        .await
        .unwrap();
    writer.close().await.unwrap();
    written
}

#[test]
#[ignore = "synthetic 40k-message allocation measurement"]
fn closed_status_projection_40k_peak() {
    use broca_test_support::alloc::Group;

    let group = Group::new();
    let rt = tokio::runtime::Builder::new_current_thread()
        .on_thread_start(group.joiner())
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let m = closed_run().await;
        let written = write_status_fixture(&m, 40_000).await;

        let before = loads(&m);
        for (operation, request) in [("run.status", run("run-0005")), ("send_status", send("final", "final", None))] {
            let measure = group.start();
            let cold = bytes(m.served(&request).await);
            let cold_peak = measure.read().peak;
            drop(measure);
            let measure = group.start();
            let repeat = bytes(m.served(&request).await);
            let repeat_peak = measure.read().peak;
            drop(measure);
            assert_eq!(cold, repeat);
            assert_eq!(cold, bytes(m.fresh(&request).await));
            println!("{} messages, {} synthetic records; {operation} peak requested heap: cold {cold_peak} B, repeat {repeat_peak} B", written.messages, written.records);
        }
        if std::env::var_os("BROCA_STATUS_PEAK_BASELINE").is_none() {
            assert_eq!(loads(&m), before);
        }
    });
}
