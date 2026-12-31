//! The receipts of closed sessions whose deliveries recorded the message they became, beside those
//! that didn't and name the run they joined instead.

use broca_session_store::record::{DeliveredMessage, SteerPlace, StepStart};
use broca_session_store::synthetic::{self, Shape};

use super::*;

pub(super) fn steer(id: &str) -> Record {
    Record::Steer(Steer {
        input: Vec::new(),
        written_at_ms: None,
        tags_v1: None,
        receipt: Some(json!({"send_id": id}).into()),
        media: Vec::new(),
        message_marks: None,
        named_speaker: None,
        kept_notice: None,
    })
}

/// The start of a step of `run` that says about the steer at `seq` what `place` does: nothing, that
/// it waits on, or the message it became.
fn step(run: &str, seq: u64, place: Option<Option<&str>>) -> Record {
    Record::StepStart(StepStart {
        run_id: run.into(),
        answer_check: None,
        step_id: 1,
        mid: None,
        started_at_ms: None,
        account_ref: None,
        steers: place
            .into_iter()
            .map(|mid| SteerPlace {
                seq,
                mid: mid.map(Into::into),
            })
            .collect(),
    })
}

/// A steer's receipt comes from the first step that placed it, and once there it stays, whatever a
/// later step says.
#[tokio::test]
async fn a_steers_receipt_names_what_the_step_that_took_it_recorded() {
    let (listed, waits, unlisted) = (Some(Some("its-message")), Some(None), None);
    let message = json!({"as": "step", "ref": "its-message"});
    let run = json!({"as": "step", "ref": "r1"});
    for (steps, expected) in [
        (vec![listed], Some(&message)),
        (vec![listed, unlisted], Some(&message)),
        (vec![waits], None),
        (vec![waits, listed], Some(&message)),
        (vec![unlisted], Some(&run)),
        (vec![unlisted, listed], Some(&run)),
        (vec![waits, unlisted], Some(&run)),
    ] {
        let m = closed_run().await;
        let mut writer = m.writer().await;
        let seq = writer.next_seq();
        let mut records = vec![steer("joins")];
        records.extend(steps.iter().map(|place| step("r1", seq, *place)));
        writer.append(&records, true).await.unwrap();
        writer.close().await.unwrap();
        for sealed in [false, true] {
            if sealed {
                let mut writer = m.writer().await;
                writer.seal(None, 1_800_000_000_000).await.unwrap();
                writer.close().await.unwrap();
            }
            let request = send("joins", "joins", None);
            let state: Value = serde_json::from_slice(&bytes(m.fresh(&request).await)).unwrap();
            let reply = compared(&m, &request, state["state"].as_str().unwrap()).await;
            assert_eq!(reply["run_id"], "r1", "{reply}");
            assert_eq!(
                reply.get("delivered"),
                expected,
                "{steps:?} sealed {sealed}"
            );
        }
    }
}

/// A steer that no step of its run took starts the next turn, and its receipt names that run.
#[tokio::test]
async fn a_steer_that_waited_past_its_run_names_the_run_that_took_it() {
    let m = closed_run().await;
    let mut writer = m.writer().await;
    let seq = writer.next_seq();
    let records = [steer("joins"), step("r1", seq, Some(None))];
    writer.append(&records, true).await.unwrap();
    let mut shape = Shape::production(12);
    shape.runs = 1;
    synthetic::write(&mut writer, &shape).await.unwrap();
    writer.close().await.unwrap();
    let request = send("joins", "joins", None);
    let state: Value = serde_json::from_slice(&bytes(m.fresh(&request).await)).unwrap();
    let reply = compared(&m, &request, state["state"].as_str().unwrap()).await;
    assert_eq!(reply["delivered"], json!({"as": "turn", "ref": "run-0000"}));
}

pub(super) fn delivery(
    id: &str,
    mode: &str,
    call: Option<&str>,
    message: Option<DeliveredMessage>,
) -> Record {
    Record::Delivery(Delivery {
        submission_id: format!("sub-{id}"),
        run_id: "run-0000".into(),
        mode: mode.into(),
        input: Vec::new(),
        tool_call_id: call.map(|call| broca_protocol::ToolCallId(call.into())),
        appended_text: None,
        written_at_ms: None,
        tags_v1: None,
        input_listed: None,
        message,
    })
}

/// Each way a queued send joins a turn, with and without its message recorded, in the answers for
/// the send and for the run id it was given. A ride whose result isn't stored yet names only its
/// call, and gets the id of the result's message once that is stored.
#[tokio::test]
async fn a_queued_sends_receipt_names_the_message_its_delivery_recorded() {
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
    let records = template.open_log_records().await.unwrap();
    let mut records: Vec<_> = records.into_iter().map(|(_, record)| record).collect();
    let (call, results) = records
        .iter()
        .find_map(|record| match record {
            Record::BatchStart(batch) => {
                Some((batch.planned[0].0.clone(), batch.mid.clone().unwrap()))
            }
            _ => None,
        })
        .unwrap();
    // The deliveries go in while the batch's results are still out.
    let answered = records
        .iter()
        .position(|record| matches!(record, Record::ToolReply(_)))
        .unwrap();
    let rest = records.split_off(answered);
    let message = |mid: Option<&str>, call_key: Option<&str>| {
        Some(DeliveredMessage {
            mid: mid.map(Into::into),
            call_key: call_key.map(Into::into),
        })
    };
    let steer = message(Some("steer-message"), None);
    let system = message(Some("system-message"), None);
    let ride = message(Some("results-message"), Some("ride-key"));
    let early = message(None, Some("ride-key"));
    for record in [
        delivery("steer", "steer", None, steer),
        delivery("system", "turn_system", None, system),
        delivery("ride", "tool_result", Some(&call), ride),
        delivery("early", "tool_result", Some(&call), early),
        delivery("old", "steer", None, None),
    ] {
        let Record::Delivery(delivery) = &record else {
            unreachable!()
        };
        let id = delivery.submission_id.strip_prefix("sub-").unwrap();
        records.extend([ordered(id, None), queued(id, json!({})), record]);
    }
    let mut writer = Session::create(m.backend(), m.addr(), m.triple(), &deployment_key(), true)
        .await
        .unwrap();
    writer.append(&records, true).await.unwrap();
    writer.close().await.unwrap();
    let step = |name: &str| json!({"as": "step", "ref": name});
    let ride = |name: &str| json!({"as": "step", "ref": name, "call_key": "ride-key"});
    let answered = |early: Value| {
        [
            ("steer", step("steer-message")),
            ("system", step("system-message")),
            ("ride", ride("results-message")),
            ("early", early),
            ("old", step("run-0000")),
        ]
    };
    let open = answered(json!({"as": "step", "call_key": "ride-key"}));
    // Read without the module, which would end the run it finds unfinished.
    for (id, expected) in &open {
        let reply = bytes(m.fresh(&send(id, id, None)).await);
        let reply: Value = serde_json::from_slice(&reply).unwrap();
        assert_eq!(reply["state"], "active", "{reply}");
        assert_eq!(&reply["delivered"], expected, "{id}");
    }

    let mut writer = m.writer().await;
    writer.append(&rest, true).await.unwrap();
    writer.close().await.unwrap();
    for sealed in [false, true] {
        if sealed {
            let mut writer = m.writer().await;
            writer.seal(None, 1_800_000_000_000).await.unwrap();
            writer.close().await.unwrap();
        }
        for (id, expected) in &answered(ride(&results)) {
            let reply = compared(&m, &send(id, id, None), "finished").await;
            assert_eq!(&reply["delivered"], expected, "{id} sealed {sealed}");
            let reply = compared(&m, &run(id), "completed").await;
            assert_eq!(&reply["delivered"], expected, "{id} sealed {sealed}");
        }
    }
}
