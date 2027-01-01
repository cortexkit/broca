//! A queued send that ended undelivered in one record with its run's error, read back from every
//! surface and checked against the answers the runner contract records for it.

use super::*;
use crate::store_control::StoreControl;
use broca_session_store::record::QueueEnd;

/// The contract's case of a send that got no sign-in from a restarting credential vault. The
/// contract records its two replies in files of their own; the head repeats them.
fn vault_case() -> Value {
    let case = |file: &str, list: &str, wanted: &dyn Fn(&Value) -> bool| -> Value {
        let vectors = cortexkit_role_llm_runner::vectors::file(file).unwrap();
        let vectors: Value = serde_json::from_str(vectors).unwrap();
        let cases = vectors[list].as_array().unwrap();
        cases.iter().find(|case| wanted(case)).unwrap().clone()
    };
    let code = "credential_vault_unavailable";
    let send = case("send-status.json", "replies", &|case| {
        case["reply"]["reason"] == code
    });
    let run = case("run-result.json", "answers", &|case| {
        case["answer"]["error"]["class"] == code
    });
    let result = &run["answer"];
    let mut status = result.clone();
    let mut head = result.clone();
    status.as_object_mut().unwrap().remove("run_id");
    head.as_object_mut().unwrap().remove("error");
    json!({
        "send_status": send["reply"],
        "status": status,
        "result": result,
        "head": head,
        "last_run_error": {
            "class": code, "provider_code": code, "cause": result["error"]["cause"],
        },
    })
}

/// The error of `case` as the log stores it: a missing vault as a transient one.
fn stored_error(case: &Value) -> Value {
    let mut error = case["status"]["error"].clone();
    if error["class"] == "credential_vault_unavailable" {
        error["class"] = json!("transient");
    }
    error
}

/// The contract's cases whose send never started its run.
fn cases() -> Vec<Value> {
    let vectors: Value = serde_json::from_str(
        cortexkit_role_llm_runner::vectors::file("catalog-withdrawn.json").unwrap(),
    )
    .unwrap();
    let mut cases: Vec<Value> = vectors["runs"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|case| case.get("send_status").is_some())
        .cloned()
        .collect();
    assert_eq!(cases.len(), 2);
    cases.push(vault_case());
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
            failure: Some(json!({"run_id": id, "error": stored_error(case)})),
            ended: ended.then(|| QueueEnd {
                reason: json!({"kind": case["send_status"]["reason"]}),
                at_ms: case["status"]["awaits"]["since_ms"].as_u64().unwrap(),
            }),
        }),
    ]
}

/// `reply` answers every member the contract records, and beside them only what Broca adds to
/// each failed run's status: here, that it sent, used and retried nothing.
fn answers(mut reply: Value, contract: &Value, nothing_ran: bool) {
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
    let mut expected = contract.clone();
    if nothing_ran {
        expected["error"]["nothing_ran"] = json!(true);
    }
    assert_eq!(reply, expected);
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

/// The send's receipt and its run's error are two views of the same retraction. A reader
/// must understand this ending before a runner starts writing it.
#[tokio::test]
async fn a_routing_refusal_keeps_its_run_error_and_receipt_after_sealing() {
    for snapshot in [
        None,
        Some(json!({"accounts":2,"resets_at_ms":1_400_000,"limit_window":"five_hour"})),
    ] {
        check_routing_refusal(snapshot).await;
    }
}

async fn check_routing_refusal(display: Option<Value>) {
    let m = closed_run().await;
    let id = "sample-m1";
    let mut case = json!({
        "send_status": {
            "state": "not_delivered", "reason": "routing_refused",
            "run_id": id, "submission_id": "sub-sample-m1",
        },
        "status": {
            "state": "error", "awaits": {"party": "caller", "since_ms": 1_000_000},
            "error": {
                "class": "transient", "provider_code": "account_limit_exhausted",
                "message": "no account is free",
                "detail": {"routing_detail": {"reset_at_ms": 1_005_000}},
            },
        },
    });
    if let Some(hint) = &display {
        case["status"]["error"]["pool_reset"] = hint.clone();
    }
    append(&m, &records(&case, true), false).await;
    for sealed in [false, true] {
        if sealed {
            append(&m, &[], true).await;
        }
        assert_eq!(
            compared(&m, &send(id, id, None), "not_delivered").await,
            case["send_status"]
        );
        let status = compared(&m, &run(id), "error").await;
        let mut projected = case["status"]["error"].clone();
        projected["nothing_ran"] = json!(true);
        assert_eq!(status["error"], projected);
        assert_eq!(status["awaits"], case["status"]["awaits"]);
        assert_eq!(result(&m, id).await["error"], status["error"]);
        let current = head(&m).await;
        assert_eq!(current["last_run_state"]["run_id"], id);
        assert_eq!(
            current["last_run_error"].get("pool_reset"),
            display.as_ref()
        );
        assert!(current["last_run_error"].get("resets_at_ms").is_none());
        assert!(result(&m, "r1").await.get("error").is_none());
    }
}

/// A receipt alone doesn't tell the sender whether to retry. The full error must
/// stay readable even after the runner has sealed the undelivered message.
#[tokio::test]
async fn refused_starts_keep_their_receipt_and_full_error_after_sealing() {
    for (id, reason, error) in [
        (
            "run-wait-4",
            "start_refused",
            json!({
                "class":"transient", "provider_code":"concurrency_full",
                "message":"the routing module refused to choose a provider account for this send (no_route); retry after 5 s",
                "resets_at_ms":1005000, "retry_after_secs":5.0,
                "detail":{"routing_detail":{"reason":"concurrency_full", "reset_at_ms":1005000}}
            }),
        ),
        (
            "run-wait-6",
            "start_refused",
            json!({
                "class":"transient", "provider_code":"account_selection_refused",
                "message":"AI Model Routing did not answer in time to choose an account for this message."
            }),
        ),
        (
            "run-wait-5",
            "start_refused",
            json!({
                "class":"permanent", "provider_code":"model_unknown",
                "message":"The model is no longer in the list.",
                "detail":{"provider":"example-provider", "model":"example-model"}
            }),
        ),
        (
            "run-summary-1",
            "spend_limit_reached",
            json!({
                "class":"permanent", "provider_code":"spend_limit_reached",
                "message":"A person's spending limit was reached before the run started.",
                "detail":{"limit":{
                    "scope":"project", "id":"example-project", "period":"day",
                    "limit_nanos":200_000_000, "spent_nanos":200_000_000, "resets_at_ms":1_900_000_300_000_u64
                }}
            }),
        ),
    ] {
        let m = closed_run().await;
        let case = json!({
            "send_status": {
                "state":"not_delivered", "reason":reason,
                "run_id":id, "submission_id":format!("sub-{id}")
            },
            "status": {
                "state":"error", "awaits":{"party":"nobody", "since_ms":1_900_000_600_000_u64},
                "error":error
            }
        });
        append(&m, &records(&case, true), false).await;
        for sealed in [false, true] {
            if sealed {
                append(&m, &[], true).await;
            }
            let mut receipt = case["send_status"].clone();
            if reason == "spend_limit_reached" {
                receipt["detail"] = error["detail"].clone();
            }
            assert_eq!(
                compared(&m, &send(id, id, None), "not_delivered").await,
                receipt
            );
            let status = compared(&m, &run(id), "error").await;
            let mut projected = error.clone();
            projected["nothing_ran"] = json!(true);
            assert_eq!(status["error"], projected);
            // Only a spending refusal leaves the usage out; every other start that never ran names
            // zero steps.
            let usage = status.get("usage").map(|usage| &usage["steps"]);
            let spending = reason == "spend_limit_reached";
            assert_eq!(usage, (!spending).then_some(&json!(0)), "{status}");
            let result = result(&m, id).await;
            assert_eq!(result["run_id"], id);
            assert_eq!(result["error"], projected);
        }
    }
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
            answers(compared(&m, &run(id), "error").await, &case["status"], true);
            answers(result(&m, id).await, &case["result"], true);
            let head = head(&m).await;
            // Broca's head repeats a failed run's state as its reason.
            let mut last = head["last_run_state"].clone();
            assert_eq!(
                last.as_object_mut().unwrap().remove("reason"),
                Some(json!("error"))
            );
            assert_eq!(last, case["head"], "sealed: {sealed}");
            let mut summary = case["last_run_error"].clone();
            summary["nothing_ran"] = json!(true);
            assert_eq!(head["last_run_error"], summary);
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

#[tokio::test]
async fn pool_reset_in_a_queued_error_never_moves_to_an_earlier_run() {
    let m = closed_run().await;
    let before = head(&m).await;
    assert_eq!(before["last_run_state"]["run_id"], "r1");
    let id = "queued-no-end";
    let hint = json!({"accounts":2,"resets_at_ms":1_400_000,"limit_window":"monthly"});
    let case = json!({
        "send_status":{"run_id":id},
        "status":{"error":{"class":"transient","provider_code":"account_limit_exhausted",
            "message":"no account is free", "pool_reset":hint, "retry_after_secs":120.0}}
    });
    append(&m, &records(&case, false), false).await;
    for sealed in [false, true] {
        if sealed {
            append(&m, &[], true).await;
        }
        let receipt = compared(&m, &send(id, id, None), "finished").await;
        assert_eq!(
            receipt,
            json!({"state":"finished","run_id":id,"reason":"error"})
        );
        let status = compared(&m, &run(id), "error").await;
        assert_eq!(status["error"], case["status"]["error"]);
        assert_eq!(result(&m, id).await["error"], status["error"]);
        let current = head(&m).await;
        for field in ["last_run_state", "last_run_error"] {
            assert_eq!(current.get(field), before.get(field));
        }
    }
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
            false,
        );
        for key in ["last_run_state", "last_run_error"] {
            assert_eq!(head(&m).await[key], before.0[key], "{key}");
        }
        assert_eq!(lineage(&m).await, before.1);
    }
}

/// A send can end undelivered while another send's run is still open. That run stays the latest
/// one, with its own wait and its last step's finish reason, and the control stream says nothing:
/// it announces no run before the open one has finished.
#[test]
fn an_undelivered_send_beside_an_open_run_leaves_that_run_alone() {
    use broca_session_store::fold::operations::Operations;
    use broca_session_store::synthetic::{Runs, Shape};
    let mut runs = Runs::new(&Shape::production(3), 0);
    let mut batches = runs.start("open");
    batches.extend(runs.tool_step("open", 1, 1));
    batches.extend(runs.finish("open", 2));
    let records: Vec<Record> = batches.concat();
    let end = records
        .iter()
        .rposition(|record| matches!(record, Record::RunEnd(_)))
        .unwrap();
    let case = &cases()[2];
    let [queued, retraction] = self::records(case, true);
    let mut control = StoreControl::default();
    let mut alone = StoreControl::default();
    let mut operations = Operations::default();
    let mut seq = 0;
    for record in records[..end].iter().chain([&queued]) {
        seq += 1;
        control.project(seq, record, None).unwrap();
        alone.project(seq, record, None).unwrap();
        if record.stream() == broca_session_store::record::Stream::Ledger {
            operations.apply(record).unwrap();
        }
    }
    let open = operations.run.clone().unwrap();
    assert!(open.finished.is_none() && open.last_finish_reason.is_some());
    assert!(control
        .project(seq + 1, &retraction, None)
        .unwrap()
        .is_empty());
    operations.apply(&retraction).unwrap();
    assert_eq!(operations.run.as_ref().unwrap(), &open);
    assert!(operations.queue.is_empty());
    assert!(crate::store_read::latest_undelivered(&operations).is_none());

    let units = |control: &mut StoreControl| -> Vec<Value> {
        let units = control.project(seq + 2, &records[end], None).unwrap();
        let units = units.into_iter().filter_map(|unit| unit.unit);
        units
            .map(|unit| serde_json::to_value(unit).unwrap())
            .collect()
    };
    let ended = units(&mut control);
    assert!(!ended.is_empty());
    assert_eq!(ended, units(&mut alone));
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
