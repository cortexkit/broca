//! A queued send that ended undelivered in one record with its run's error, read back from every
//! surface and checked against the answers the runner contract records for it.

use super::*;
use crate::store_control::StoreControl;
use broca_session_store::record::QueueEnd;

/// The contract's cases whose send never started its run.
fn cases() -> Vec<Value> {
    let vectors: Value = serde_json::from_str(
        cortexkit_role_llm_runner::vectors::file("catalog-withdrawn.json").unwrap(),
    )
    .unwrap();
    let cases: Vec<Value> = vectors["runs"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|case| case.get("send_status").is_some())
        .cloned()
        .collect();
    assert_eq!(cases.len(), 2);
    cases
}

fn run_id(case: &Value) -> &str {
    case["send_status"]["run_id"].as_str().unwrap()
}

/// The queued send of `case` and the record that ended it, with `ended` or without.
fn records(case: &Value, ended: bool) -> [Record; 2] {
    let id = run_id(case);
    [
        queued(id, json!({})),
        Record::Retraction(Retraction {
            submission_id: format!("sub-{id}"),
            failure: Some(json!({"run_id": id, "error": case["status"]["error"]})),
            ended: ended.then(|| QueueEnd {
                reason: json!({"kind": case["send_status"]["reason"]}),
                at_ms: case["status"]["awaits"]["since_ms"].as_u64().unwrap(),
            }),
        }),
    ]
}

/// `reply` answers every member the contract records, and beside them only what Broca adds to
/// each failed run's status: here, that it sent, used and retried nothing.
fn answers(mut reply: Value, contract: &Value) {
    let members = reply.as_object_mut().unwrap();
    if let Some(usage) = members.remove("usage") {
        assert_eq!(
            usage,
            json!({"by_model": [], "steps": 0, "unreported_steps": 0})
        );
    }
    if let Some(retries) = members.remove("retries_used") {
        assert_eq!(retries, 0);
    }
    if let Some(steers) = members.remove("undelivered_steers") {
        assert_eq!(steers, json!([]));
    }
    assert_eq!(&reply, contract);
}

async fn append(m: &Module, records: &[Record], seal: bool) {
    let mut writer = m.writer().await;
    if !records.is_empty() {
        writer.append(records, true).await.unwrap();
    }
    if seal {
        writer.seal(None, 1_800_000_000_000).await.unwrap();
    }
    writer.close().await.unwrap();
}

async fn head(m: &Module) -> Value {
    let reply = |reply| match reply {
        StoreReadReply::Head(Ok(head)) => serde_json::to_value(head.reply).unwrap(),
        _ => panic!("expected a head"),
    };
    let served = reply(m.served(&StoreReadRequest::Head).await);
    assert_eq!(served, reply(m.fresh(&StoreReadRequest::Head).await));
    served
}

async fn result(m: &Module, id: &str) -> Value {
    let request = StoreReadRequest::RunResult(RunId(id.into()));
    match m.served(&request).await {
        StoreReadReply::RunResult(Ok(reply)) => serde_json::to_value(reply).unwrap(),
        _ => panic!("expected a run result"),
    }
}

async fn lineage(m: &Module) -> Value {
    m.compare(
        &pages()
            .into_iter()
            .map(StoreReadRequest::Page)
            .collect::<Vec<_>>(),
        "pages",
    )
    .await;
    let page = crate::store_read::serve_read(
        &m.registry,
        &m.runtime(),
        crate::serve::SessionReadRequest::new(m.key.clone(), Some(1), Some(20)),
    )
    .await
    .unwrap();
    let mut page = serde_json::to_value(page).unwrap();
    page["lineage_state"].take()
}

/// Every surface says the send was not delivered and why, and that its run ended in error when
/// the record says, before and after the record is sealed into a checkpoint.
#[tokio::test]
async fn an_undelivered_send_reads_as_the_contract_records_it() {
    for case in cases() {
        let m = closed_run().await;
        let id = run_id(&case);
        // Broca names a queued submission after its run; the contract leaves both ids opaque.
        let mut send_status = case["send_status"].clone();
        send_status["submission_id"] = json!(format!("sub-{id}"));
        for sealed in [false, true] {
            if sealed {
                append(&m, &[], true).await;
            } else {
                append(&m, &records(&case, true), false).await;
            }
            let reply = compared(&m, &send(id, id, None), "not_delivered").await;
            assert_eq!(reply, send_status);
            answers(compared(&m, &run(id), "error").await, &case["status"]);
            answers(result(&m, id).await, &case["result"]);
            let head = head(&m).await;
            // Broca's head repeats a failed run's state as its reason.
            let mut last = head["last_run_state"].clone();
            assert_eq!(
                last.as_object_mut().unwrap().remove("reason"),
                Some(json!("error"))
            );
            assert_eq!(last, case["head"], "sealed: {sealed}");
            assert_eq!(head["last_run_error"], case["last_run_error"]);
            let lineage = lineage(&m).await;
            assert_eq!(lineage["last_run_id"], id);
            assert_eq!(lineage["state"], "error");
            assert_eq!(lineage["error"], case["status"]["error"]);
            // The run before it keeps its own answers.
            let before = compared(&m, &run("r1"), "completed").await;
            assert!(before.get("awaits").is_none(), "{before}");
        }
        // The next run is the latest one again.
        let mut writer = m.writer().await;
        let mut shape = broca_session_store::synthetic::Shape::production(12);
        shape.runs = 1;
        broca_session_store::synthetic::write(&mut writer, &shape)
            .await
            .unwrap();
        writer.close().await.unwrap();
        assert_eq!(head(&m).await["last_run_state"]["run_id"], "run-0000");
        assert_eq!(lineage(&m).await["last_run_id"], "run-0000");
        compared(&m, &send(id, id, None), "not_delivered").await;
    }
}

/// An undelivered send behind a run that itself ended in error leaves that run's wait alone.
#[tokio::test]
async fn an_undelivered_send_leaves_the_failed_run_before_it_alone() {
    let m = closed_run().await;
    let error = json!({"class": "permanent", "message": "refused", "provider_code": "bad"});
    let mut writer = m.writer().await;
    let mut start = writer
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .find_map(|(_, record)| match record {
            Record::RunStart(start) => Some(start),
            _ => None,
        })
        .unwrap();
    start.run_id = "failed".into();
    start.send_id = None;
    let end = Record::RunEnd(broca_session_store::record::RunEnd {
        run_id: "failed".into(),
        reason: broca_protocol::RunFinishReason::Error,
        usage: None,
        ts_ms: Some(5_000),
        retries_used: 0,
        interrupt_reason: None,
        error: Some(error.into()),
    });
    writer
        .append(&[Record::RunStart(start), end], true)
        .await
        .unwrap();
    writer.close().await.unwrap();
    let before = compared(&m, &run("failed"), "error").await;
    assert_eq!(before["awaits"]["since_ms"], 5_000);
    append(&m, &records(&cases()[0], true), false).await;
    assert_eq!(compared(&m, &run("failed"), "error").await, before);
}

/// A send refused at admission, whose record names no undelivered end, keeps its answers: the
/// send finished with its run's error, nothing says when, and the head stays on the run before.
#[tokio::test]
async fn a_refused_send_without_an_end_keeps_its_answers() {
    let m = closed_run().await;
    let before = (head(&m).await, lineage(&m).await);
    let case = &cases()[0];
    let id = run_id(case);
    for sealed in [false, true] {
        if sealed {
            append(&m, &[], true).await;
        } else {
            append(&m, &records(case, false), false).await;
        }
        let reply = compared(&m, &send(id, id, None), "finished").await;
        assert_eq!(
            reply,
            json!({"state": "finished", "run_id": id, "reason": "error"})
        );
        let status = compared(&m, &run(id), "error").await;
        answers(
            status,
            &json!({"state": "error", "error": case["status"]["error"]}),
        );
        for key in ["last_run_state", "last_run_error"] {
            assert_eq!(head(&m).await[key], before.0[key], "{key}");
        }
        assert_eq!(lineage(&m).await, before.1);
    }
}

/// The control stream ends the run with its error, and says since when it waits on its caller
/// only when the record does.
#[test]
fn the_control_stream_ends_an_undelivered_run_with_its_reason() {
    for case in cases() {
        for ended in [true, false] {
            let mut control = StoreControl::default();
            let [queued, retraction] = records(&case, ended);
            assert!(control.project(1, &queued, None).unwrap().is_empty());
            let units: Vec<Value> = control
                .project(2, &retraction, None)
                .unwrap()
                .into_iter()
                .map(|unit| serde_json::to_value(unit.unit.unwrap()).unwrap())
                .collect();
            let awaits = ended.then(|| case["status"]["awaits"].clone());
            let id = run_id(&case);
            assert_eq!(
                units[0],
                json!({"type": "run_started", "run_id": id, "submission_id": format!("sub-{id}")})
            );
            assert_eq!(units[1]["type"], "error");
            assert_eq!(units[1]["error"], case["status"]["error"]);
            assert_eq!(units[1].get("awaits"), awaits.as_ref());
            assert_eq!(units[2]["type"], "run_finished");
            assert_eq!(units[2]["run_id"], id);
            assert_eq!(units[2]["reason"], "error");
            assert_eq!(units[2].get("awaits"), awaits.as_ref());
            assert_eq!(units.len(), 3);
        }
    }
}
