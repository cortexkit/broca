//! Drive both drain modes over the real module connection against a scripted model and tools.

use std::sync::{Arc, Mutex};

use broca_core::{BatchCtx, DispatchResult, ToolManifest, ToolPlane, ToolPlaneError};
use broca_protocol::{
    content::{ContentBlock, ToolCall, ToolOutput, ToolResult},
    PauseReason, SessionScope, ToolCallId,
};
use broca_session_store::record::{CallOutcome, Record};
use serde_json::{json, Value};
use subc_protocol::scope::{ScopeKind, ScopeStamp};
use subc_protocol::{Frame, FrameType, Principal};

use crate::delivery_rig::{result, Rig, Step};
use crate::plan_admission::{vector, CountingAdmitter};

fn now_ms() -> u64 {
    broca_core::clock::epoch_millis().unwrap()
}

fn ready(frame: &Frame) -> bool {
    frame.header.ty == FrameType::Request
        && frame.header.channel == 0
        && frame.body == br#"{"op":"module.drain_ready"}"#
}

#[tokio::test]
async fn anonymous_progress_never_replaces_readiness() {
    for (class, kind, tool) in [
        ("consult", Some("consultation"), false),
        ("summary", Some("summary"), true),
        ("untrusted_class", None, false),
    ] {
        let mut rig = Rig::reporting_waits(class).await;
        rig.script
            .push(&[Step::Call("private-tool-id"), Step::Text("not yet")]);
        rig.script.hold_model(!tool);
        rig.script.hold_tool(tool);
        let active = rig
            .send_with(
                "private-send-id",
                "private prompt",
                None,
                json!({"session_class":class,"on_restart":"resume"}),
            )
            .await;
        assert_eq!(
            active.header.ty,
            FrameType::Response,
            "{}",
            String::from_utf8_lossy(&active.body)
        );
        rig.wait_entered().await;
        let started = tokio::time::Instant::now();
        rig.drain_push(true, now_ms() + 60_000).await;
        let progress = rig.waiting_report().await;
        assert_eq!(
            (
                progress.header.ty,
                progress.header.channel,
                progress.header.epoch
            ),
            (FrameType::Request, 0, 0)
        );
        let report: Value = serde_json::from_slice(&progress.body).unwrap();
        let rows = if let Some(kind) = kind {
            let age = report["waiting"][0]["since_ms"].as_u64().unwrap();
            assert!(age < 60_000, "not an epoch time");
            json!([{"kind":kind,"phase":if tool {"tool"} else {"answer"},"since_ms":age}])
        } else {
            json!([])
        };
        assert_eq!(report, json!({"op":"module.drain_waiting", "waiting":rows}));
        if !tool {
            rig.drain_frame(FrameType::Error, progress.header.corr, b"{}".to_vec())
                .await;
            let next = rig.waiting_report().await;
            assert!(started.elapsed() >= std::time::Duration::from_secs(1));
            assert_ne!(next.header.corr, progress.header.corr);
            rig.drain_frame(
                FrameType::Response,
                next.header.corr,
                br#"{"op":"module.drain_waiting"}"#.to_vec(),
            )
            .await;
        }
        health(&mut rig).await;
        assert!(!rig.registry().stopping_signal().is_cancelled());
        rig.script.hold_model(false);
        rig.script.hold_tool(false);
        let ready = rig.drain_ready().await;
        assert_ne!(progress.header.corr, ready.header.corr);
        // A late progress acknowledgement is not the readiness acknowledgement.
        rig.drain_frame(
            FrameType::Response,
            progress.header.corr,
            br#"{"op":"module.drain_waiting"}"#.to_vec(),
        )
        .await;
        health(&mut rig).await;
        assert!(!rig.registry().stopping_signal().is_cancelled());
        rig.drain_frame(FrameType::Response, ready.header.corr, ready.body)
            .await;
        rig.finish().await;
    }
}

async fn health(rig: &mut Rig) {
    let reply = rig.request(0, json!({"op":"health.check"})).await;
    assert_eq!(reply.header.ty, FrameType::Response);
    assert!(
        !rig.skipped.iter().any(ready),
        "unexpected module.drain_ready"
    );
}

async fn check_refused(rig: &mut Rig) {
    let refused = rig.send("refused", "must not be admitted", None).await;
    assert_eq!(refused.header.ty, FrameType::Error);
    let body: Value = serde_json::from_slice(&refused.body).unwrap();
    assert_eq!(body["detail"]["cause"], "module_stopping", "{body}");
    assert!(
        !rig.skipped.iter().any(ready),
        "unexpected module.drain_ready"
    );
}

#[test]
fn manifest_declares_accepting_drain() {
    let manifest = broca_module_serve::manifest::manifest("broca");
    assert!(manifest
        .capabilities
        .unwrap()
        .provides
        .iter()
        .any(|cap| cap == "accepting-drain/v1"));
}

#[tokio::test]
async fn ordinary_drain_stops_admission_without_readiness_exchange() {
    let mut rig = Rig::start("ordinary-drain").await;
    rig.drain_push(false, now_ms() + 60_000).await;
    check_refused(&mut rig).await;
    health(&mut rig).await;
    assert!(!rig.session_stored().await);
    rig.finish().await;
}

#[tokio::test]
async fn accepting_drain_finishes_step_and_recovers_queued_send_and_unsent_tools() {
    let mut rig = Rig::start("accepting-drain").await;
    let _diagnostics = rig.failure_diagnostics();
    rig.script.push(&[Step::Calls(&["first", "second"])]);
    rig.script.hold_model(true);
    let active = rig
        .send_with("in-flight", "run", None, json!({"on_restart":"resume"}))
        .await;
    let run_id = result(&active)["run_id"].as_str().unwrap().to_owned();
    rig.wait_entered().await;

    rig.drain_push(true, now_ms() + 60_000).await;
    // An idle session would normally start immediately; a send behind the active run
    // would have queued even without the drain.
    let idle = rig.bind_session(8, "idle-during-drain").await;
    let pending = rig.request(8, json!({"method":"session.send", "params":{
        "send_id":"deferred", "prompt":"run after restart", "model":{"provider":"fake","model":"fake"}
    }})).await;
    let submission = result(&pending)["submission_id"]
        .as_str()
        .expect("pending reply")
        .to_owned();
    let idle_records = rig.records_for(&idle).await;
    assert!(idle_records.iter().any(
        |record| matches!(record, Record::QueuedSend(send) if send.submission_id == submission)
    ));
    assert!(!idle_records
        .iter()
        .any(|record| matches!(record, Record::RunStart(_))));
    health(&mut rig).await;
    assert_eq!(rig.script.prompts.lock().unwrap().len(), 1);
    assert!(!rig
        .records()
        .await
        .iter()
        .any(|record| matches!(record, Record::StepEnd(_))));

    rig.script.hold_model(false);
    let ready = rig.drain_ready().await;
    assert!(!rig.registry().stopping_signal().is_cancelled());
    // Receipt of readiness proves the end and pause were already durable, not just scheduled.
    let records = rig.records().await;
    assert!(records
        .iter()
        .any(|record| matches!(record, Record::StepEnd(end) if end.run_id == run_id)));
    assert!(records.iter().any(|record| matches!(record, Record::Pause(pause) if pause.run_id == run_id && pause.reason == PauseReason::Restart)));
    assert_eq!(
        records
            .iter()
            .filter(|r| matches!(r, Record::StepStart(_)))
            .count(),
        1
    );
    assert!(rig.script.dispatched.lock().unwrap().is_empty());

    rig.drain_frame(FrameType::Response, ready.header.corr, ready.body)
        .await;
    rig.drain_push(true, now_ms() + 60_000).await;
    check_refused(&mut rig).await;
    health(&mut rig).await;
    rig.drain_frame(FrameType::Goodbye, 0, Vec::new()).await;
    assert!(rig.registry().stop_and_seal().await);
    let mut rig = rig.restart().await;
    let idle = rig.bind_session(8, "idle-during-drain").await;
    rig.registry().enable_restart_resumes();
    let sweep = rig.registry().recover_store_crash_orphans().await.unwrap();
    assert!(sweep.failed.is_empty(), "{sweep:?}");
    rig.wait_for_finished(2).await;
    broca_test_support::wait_until("deferred send finishes after restart", || async {
        let records = rig.records_for(&idle).await;
        if records.iter().any(|record| matches!(record, Record::RunEnd(end) if Some(end.run_id.as_str()) == submission.strip_prefix("sub-"))) {
            Ok(())
        } else {
            Err(format!("idle session log: {records:?}"))
        }
    }).await;
    let calls = rig.script.dispatched.lock().unwrap().clone();
    assert_eq!(
        calls.len(),
        2,
        "each call dispatches once after restart: {calls:?}"
    );
    assert!(calls.iter().any(|id| id == "first"));
    assert!(calls.iter().any(|id| id == "second"));
    rig.finish().await;
}

async fn bind_drain_scope(rig: &mut Rig, channel: u16, epoch: u64) {
    let owner = Principal::Reserved {
        module_id: "prefrontal-core".into(),
    };
    let scope = ScopeStamp::new(owner.clone(), "drain-head", epoch, ScopeKind::Head)
        .with_owner_authorized(true);
    rig.bind_with_scope(channel, Some(owner), Some(scope)).await;
}

async fn queue_send(rig: &mut Rig, channel: u16, send_id: &str, prompt: &str) -> Frame {
    rig.request(
        channel,
        json!({"method":"session.send", "params":{
            "send_id":send_id, "prompt":prompt, "delivery":"queue",
            "model":{"provider":"fake","model":"fake"}
        }}),
    )
    .await
}

async fn begin_drain_with_work_in_flight(rig: &mut Rig) -> u64 {
    begin_drain_with_keeper(rig, "drain-keeper").await
}

async fn begin_drain_with_keeper(rig: &mut Rig, session: &str) -> u64 {
    // Keep an unrelated run in its model step so readiness cannot close the accepting window.
    rig.bind_session(10, session).await;
    rig.script.hold_model(true);
    let active = queue_send(rig, 10, "keeper", "in flight at restart").await;
    assert_eq!(result(&active)["state"], "active");
    broca_test_support::wait_for(
        "keeper enters its model step",
        rig.script.entered.notified(),
        || format!("{:?}", rig.script.provider_output.lock().unwrap()),
    )
    .await;
    let deadline = now_ms() + 60_000;
    rig.drain_push(true, deadline).await;
    deadline
}

fn assert_send_refused(frame: &Frame, code: &str) {
    let body: Value = serde_json::from_slice(&frame.body).unwrap();
    assert_eq!(frame.header.ty, FrameType::Error, "{body}");
    assert_eq!(body["code"], code, "{body}");
    assert!(body.get("send_awaits").is_none(), "{body}");
}

async fn check_first_send_retry(rig: &mut Rig, channel: u16, stamped: bool) {
    begin_drain_with_work_in_flight(rig).await;
    let first = queue_send(rig, channel, "deferred", "run after restart").await;
    let pending = result(&first);
    assert_eq!(pending["state"], "pending", "{pending}");
    let submission = pending["submission_id"].as_str().unwrap();
    let records = rig.records().await;
    assert!(records.iter().any(
        |record| matches!(record, Record::QueuedSend(send) if send.submission_id == submission)
    ));
    assert!(!records.iter().any(|r| matches!(r, Record::RunStart(_))));

    if stamped {
        let other = queue_send(rig, channel, "other", "a different send").await;
        assert_send_refused(&other, "scope_freeze_busy");
    }
    let retry = queue_send(rig, channel, "deferred", "run after restart").await;
    assert_eq!(result(&retry), pending);
    let changed = queue_send(rig, channel, "deferred", "changed prompt").await;
    assert_send_refused(&changed, "send_id_reuse");
    assert_eq!(rig.records().await, records, "retries must not write again");

    if stamped && std::env::var_os("BROCA_CAPTURE_SAMPLES").is_some() {
        for (name, reply) in [("first-send.json", first), ("retry.json", retry)] {
            println!(
                "BROCA_SAMPLE {name} {}",
                std::str::from_utf8(&reply.body).unwrap()
            );
        }
    }
}

#[tokio::test]
async fn accepting_drain_retries_an_unstamped_first_send() {
    let mut rig = Rig::start("drain-retry-unstamped").await;
    check_first_send_retry(&mut rig, 7, false).await;
    rig.finish().await;
}

fn cached_first_send() -> Value {
    json!({
        "cache": {"key": "drain-classify", "ttl": "long", "keep_warm": "tool_waits"},
        "system": "Return a classification.",
        "session_class": "classification",
    })
}

async fn restart_after_drain(mut rig: Rig) -> Rig {
    rig.script.hold_model(false);
    let ready = rig.drain_ready().await;
    rig.drain_frame(FrameType::Response, ready.header.corr, ready.body)
        .await;
    rig.drain_frame(FrameType::Goodbye, 0, Vec::new()).await;
    assert!(rig.registry().stop_and_seal().await);
    rig.restart().await
}

async fn send_status(rig: &mut Rig, send_id: &str) -> Frame {
    rig.request(
        7,
        json!({"method":"session.send_status", "params":{"send_id":send_id}}),
    )
    .await
}

#[tokio::test]
async fn a_queued_send_reports_its_restart_wait_until_its_run_starts() {
    let mut rig = Rig::start("send-awaits").await;
    let deadline = begin_drain_with_work_in_flight(&mut rig).await;
    let before = now_ms();
    let send = queue_send(&mut rig, 7, "deferred", "run after restart").await;
    let after = now_ms();
    let status = send_status(&mut rig, "deferred").await;
    let retry = queue_send(&mut rig, 7, "deferred", "run after restart").await;
    let mut rig = restart_after_drain(rig).await;
    // A cold status read would otherwise open the actor and start the send before replying.
    // Keep the replacement in a drain to read the persisted wait without starting the run.
    begin_drain_with_keeper(&mut rig, "replacement-drain-keeper").await;
    let recovered_status = send_status(&mut rig, "deferred").await;
    let recovered_send = queue_send(&mut rig, 7, "deferred", "run after restart").await;
    assert!(!rig
        .records()
        .await
        .iter()
        .any(|r| matches!(r, Record::RunStart(_))));

    let mut rig = restart_after_drain(rig).await;
    rig.script.hold_model(true);
    rig.registry().enable_restart_resumes();
    let sweep = rig.registry().recover_store_crash_orphans().await.unwrap();
    assert!(sweep.failed.is_empty(), "{sweep:?}");
    rig.wait_entered().await;
    let started_status = send_status(&mut rig, "deferred").await;
    let started_send = queue_send(&mut rig, 7, "deferred", "run after restart").await;

    for (name, reply) in [
        ("drain-send.json", &send),
        ("drain-send-status.json", &status),
        ("recovered-send.json", &recovered_send),
        ("recovered-send-status.json", &recovered_status),
        ("started-send.json", &started_send),
        ("started-send-status.json", &started_status),
    ] {
        sample_deferred_reply(name, reply);
    }
    let pending = result(&send);
    assert_eq!(pending["state"], "pending", "{pending}");
    let since = pending["send_awaits"]["since_ms"]
        .as_u64()
        .expect("send_awaits.since_ms");
    assert!((before..=after).contains(&since), "{pending}");
    assert_eq!(
        pending["send_awaits"],
        json!({
            "party": "runner", "reason": "runner_restart", "since_ms": since, "deadline_ms": deadline + 90_000
        })
    );
    for reply in [&retry, &status, &recovered_send, &recovered_status] {
        assert_eq!(result(reply), pending);
    }
    let decoded: cortexkit_role_llm_runner::send::SendReply =
        serde_json::from_value(pending.clone()).unwrap();
    assert!(decoded.send_awaits.is_some());
    assert_eq!(serde_json::to_value(decoded).unwrap(), pending);
    for reply in [&started_send, &started_status] {
        let body = result(reply);
        assert_eq!(body["state"], "active", "{body}");
        assert!(body.get("send_awaits").is_none(), "{body}");
    }
    rig.finish().await;
}

#[tokio::test]
async fn sends_queued_behind_a_live_run_do_not_report_a_restart_wait() {
    let mut rig = Rig::start("ordinary-queued-send").await;
    rig.script.hold_model(true);
    let active = queue_send(&mut rig, 7, "active", "hold the model").await;
    assert_eq!(result(&active)["state"], "active");
    rig.wait_entered().await;
    for (send_id, draining) in [("ordinary-queued", false), ("still-behind-a-run", true)] {
        if draining {
            rig.drain_push(true, now_ms() + 60_000).await;
        }
        let pending = result(&queue_send(&mut rig, 7, send_id, "wait behind the run").await);
        assert_eq!(pending["state"], "pending", "{pending}");
        assert!(pending.get("send_awaits").is_none(), "{pending}");
        assert_eq!(result(&send_status(&mut rig, send_id).await), pending);
    }
    rig.finish().await;
}

#[tokio::test]
async fn an_ordered_idle_start_reports_its_restart_wait() {
    let mut rig = Rig::start("ordered-restart-wait").await;
    let deadline = begin_drain_with_work_in_flight(&mut rig).await;
    let reply = rig
        .send_with(
            "ordered",
            "start when idle",
            None,
            json!({"delivery": ["idle_start"]}),
        )
        .await;
    let pending = result(&reply);
    assert_eq!(pending["state"], "pending", "{pending}");
    assert_eq!(
        pending["send_awaits"]["reason"], "runner_restart",
        "{pending}"
    );
    assert_eq!(
        pending["send_awaits"]["deadline_ms"],
        deadline + 90_000,
        "{pending}"
    );
    assert_eq!(result(&send_status(&mut rig, "ordered").await), pending);
    let decoded: cortexkit_role_llm_runner::send::SendReply =
        serde_json::from_value(pending.clone()).unwrap();
    assert_eq!(serde_json::to_value(decoded).unwrap(), pending);
    rig.finish().await;
}

#[tokio::test]
async fn accepting_drain_recovers_a_planless_creating_send_with_its_cache() {
    let mut direct = Rig::start_with_retention("direct-planless-cache").await;
    let mut extra = cached_first_send();
    extra["retention"] = json!(3600);
    let now = direct
        .send_with("classify", "a message", Some("queue"), extra.clone())
        .await;
    assert_eq!(result(&now)["state"], "active");
    direct.wait_for_finished(1).await;
    let direct_cache = direct.script.run_caches.lock().unwrap()[0].clone();
    let direct_admission = direct.admissions().await.remove(0);
    assert_eq!(
        direct_cache.cache,
        Some(serde_json::from_value(extra["cache"].clone()).unwrap())
    );

    let mut rig = Rig::start_with_retention("drain-planless-cache").await;
    begin_drain_with_work_in_flight(&mut rig).await;
    let first = rig
        .send_with("classify", "a message", Some("queue"), extra.clone())
        .await;
    let pending = result(&first);
    assert_eq!(pending["state"], "pending", "{pending}");
    let submission = pending["submission_id"].as_str().unwrap();
    let records = rig.records().await;
    assert!(records
        .iter()
        .any(|r| matches!(r, Record::QueuedSend(send) if send.submission_id == submission)));
    assert!(!records.iter().any(|r| matches!(r, Record::RunStart(_))));

    let mut rig = restart_after_drain(rig).await;
    rig.enable_retention();
    rig.registry().enable_restart_resumes();
    let sweep = rig.registry().recover_store_crash_orphans().await.unwrap();
    assert!(sweep.failed.is_empty(), "{sweep:?}");
    assert_eq!(sweep.opened_for.get("queued_sends"), Some(&1), "{sweep:?}");
    rig.wait_for_finished(1).await;
    let status = send_status(&mut rig, "classify").await;
    let ended = result(&status);
    assert_eq!(ended["state"], "finished", "{ended}");
    assert_eq!(ended["run_id"].as_str(), submission.strip_prefix("sub-"));
    assert_eq!(*rig.script.run_caches.lock().unwrap(), [direct_cache]);
    let recovered = rig.admissions().await.remove(0);
    assert_eq!(recovered.tools, direct_admission.tools);
    assert_eq!(recovered.global_system, direct_admission.global_system);
    assert_eq!(recovered.input, direct_admission.input);
    for (records, expected_submission) in [
        (direct.records().await, None),
        (rig.records().await, Some(submission)),
    ] {
        let start = records
            .iter()
            .find_map(|r| match r {
                Record::RunStart(start) => Some(start),
                _ => None,
            })
            .unwrap();
        assert_eq!(start.submission_id.as_deref(), expected_submission);
        assert_eq!(start.keep_warm, Some(json!("tool_waits")));
        assert_eq!(start.session_class.as_deref(), Some("classification"));
        assert_eq!(start.retention_secs, Some(3600));
    }
    let direct_retry = direct
        .send_with("classify", "a message", Some("queue"), extra)
        .await;
    assert_eq!(result(&direct_retry)["state"], ended["state"]);
    rig.finish().await;
    direct.finish().await;
}

fn sample_deferred_reply(name: &str, frame: &Frame) {
    if std::env::var_os("BROCA_CAPTURE_SAMPLES").is_some() {
        println!(
            "BROCA_SAMPLE {name} {}",
            std::str::from_utf8(&frame.body).unwrap()
        );
    }
}

#[tokio::test]
async fn accepting_drain_retries_the_cached_creating_send() {
    let mut rig = Rig::start("drain-retry-cache").await;
    begin_drain_with_work_in_flight(&mut rig).await;
    let extra = cached_first_send();
    let first = rig
        .send_with("classify", "a message", Some("queue"), extra.clone())
        .await;
    let pending = result(&first);
    assert_eq!(pending["state"], "pending", "{pending}");
    let before = rig.records().await;
    let retry = rig
        .send_with("classify", "a message", Some("queue"), extra.clone())
        .await;
    assert_eq!(result(&retry), pending);
    assert_eq!(retry.body, first.body);
    sample_deferred_reply("first-send.json", &first);
    sample_deferred_reply("retry.json", &retry);
    let mut changed = extra.clone();
    changed["cache"]["ttl"] = json!("short");
    let mismatch = rig
        .send_with("classify", "a message", Some("queue"), changed.clone())
        .await;
    assert_send_refused(&mismatch, "send_id_reuse");
    assert_eq!(rig.records().await, before, "retries must not write again");

    let mut rig = restart_after_drain(rig).await;
    rig.registry().enable_restart_resumes();
    let sweep = rig.registry().recover_store_crash_orphans().await.unwrap();
    assert!(sweep.failed.is_empty(), "{sweep:?}");
    rig.wait_for_finished(1).await;
    let status = send_status(&mut rig, "classify").await;
    assert_eq!(result(&status)["state"], "finished");
    sample_deferred_reply("send-status.json", &status);
    let retry = rig
        .send_with("classify", "a message", Some("queue"), extra)
        .await;
    let ended = result(&retry);
    assert_eq!(ended["state"], "finished", "{ended}");
    let mismatch = rig
        .send_with("classify", "a message", Some("queue"), changed)
        .await;
    assert_send_refused(&mismatch, "send_id_reuse");
    let later = rig
        .send_with(
            "another",
            "a different message",
            Some("queue"),
            json!({"cache":{"ttl":"long"}}),
        )
        .await;
    assert_send_refused(&later, "invalid_params");
    let body: Value = serde_json::from_slice(&later.body).unwrap();
    assert_eq!(body["detail"]["field"], "cache", "{body}");
    rig.finish().await;
}

async fn retract_deferred(rig: &mut Rig, channel: u16, submission: &str) -> Frame {
    rig.request(
        channel,
        json!({"method":"session.retract", "params":{"submission_id":submission}}),
    )
    .await
}

#[tokio::test]
async fn accepting_drain_retracts_a_deferred_first_send_and_reports_when_too_late() {
    let mut rig = Rig::start("drain-retract-first").await;
    begin_drain_with_work_in_flight(&mut rig).await;
    let first = rig
        .send_with(
            "withdrawn",
            "never mind",
            Some("queue"),
            cached_first_send(),
        )
        .await;
    let pending = result(&first);
    assert_eq!(pending["state"], "pending");
    assert_eq!(
        pending["send_awaits"]["reason"], "runner_restart",
        "{pending}"
    );
    let withdrawn = pending["submission_id"].as_str().unwrap();
    assert_eq!(
        result(&retract_deferred(&mut rig, 7, withdrawn).await),
        "retracted"
    );
    assert!(rig.records().await.iter().any(|r| matches!(r, Record::Retraction(end) if end.submission_id == withdrawn && end.failure.is_none())));
    assert_send_refused(&send_status(&mut rig, "withdrawn").await, "send_retracted");

    rig.bind_session(8, "too-late-to-retract").await;
    let second = queue_send(&mut rig, 8, "too-late", "run after restart").await;
    let pending = result(&second);
    assert_eq!(pending["state"], "pending");
    let too_late = pending["submission_id"].as_str().unwrap().to_owned();
    let logs = broca_test_support::LogCapture::observe({
        let too_late = too_late.clone();
        move |event| {
            event.target == "session.retract"
                && event.fields.get("submission_id") == Some(&too_late)
        }
    });
    let mut rig = restart_after_drain(rig).await;
    let active = rig.bind_session(8, "too-late-to-retract").await;
    rig.registry().enable_restart_resumes();
    let sweep = rig.registry().recover_store_crash_orphans().await.unwrap();
    assert!(sweep.failed.is_empty(), "{sweep:?}");
    broca_test_support::wait_until("the deferred send has finished", || async {
        let records = rig.records_for(&active).await;
        if records.iter().any(|r| matches!(r, Record::RunEnd(end) if Some(end.run_id.as_str()) == too_late.strip_prefix("sub-"))) {
            Ok(())
        } else {
            Err(format!("{records:?}"))
        }
    }).await;
    assert_send_refused(&send_status(&mut rig, "withdrawn").await, "send_retracted");
    assert!(!rig
        .records()
        .await
        .iter()
        .any(|r| matches!(r, Record::RunStart(_))));
    assert_eq!(
        result(&retract_deferred(&mut rig, 8, &too_late).await),
        "already_started"
    );
    let events = logs.events();
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0].fields["refusal_code"], "already_started");
    rig.finish().await;
}

struct InvalidFrozenCache;

#[async_trait::async_trait]
impl broca_fetch_plan::PlanAdmitter for InvalidFrozenCache {
    async fn admit(
        &self,
        plan: &broca_fetch_plan::Plan,
        session: &broca_protocol::BindIdentity,
        scope: Option<&SessionScope>,
    ) -> Result<broca_fetch_plan::Admitted, broca_fetch_plan::Refusal> {
        let mut admitted = CountingAdmitter::default()
            .admit(plan, session, scope)
            .await?;
        // Supply a damaged frozen plan while the request's own plan passes validation.
        let mut frozen: Value =
            serde_json::from_str(admitted.manifest.plan.as_json_text()).unwrap();
        frozen["cache"] = json!({"ttl": "unknown"});
        admitted.manifest.plan =
            broca_records::record::OpaqueJson::from_json_text(frozen.to_string()).unwrap();
        Ok(admitted)
    }
}

#[tokio::test]
async fn accepting_drain_ends_a_deferred_send_whose_frozen_cache_cannot_be_read() {
    let mut rig = Rig::start_with_scopes("drain-invalid-frozen-cache").await;
    bind_drain_scope(&mut rig, 7, 1).await;
    rig.registry()
        .set_plan_admitter(Arc::new(InvalidFrozenCache));
    begin_drain_with_work_in_flight(&mut rig).await;
    let first = rig.request(7, json!({"method":"session.send", "params":{
        "send_id":"unstartable", "prompt":"never reaches the model", "delivery":"queue",
        "plan": vector("plans/broca-head-no-compaction.json"), "model":{"provider":"fake","model":"fake"}
    }})).await;
    let pending = result(&first);
    assert_eq!(pending["state"], "pending");
    assert_eq!(
        pending["send_awaits"]["reason"], "runner_restart",
        "{pending}"
    );
    let submission = pending["submission_id"].as_str().unwrap().to_owned();
    let run_id = submission.strip_prefix("sub-").unwrap();
    let logs = broca_test_support::LogCapture::observe({
        let submission = submission.clone();
        move |event| {
            event.target == "session.send" && event.fields.get("submission_id") == Some(&submission)
        }
    });
    let mut rig = restart_after_drain(rig).await;
    bind_drain_scope(&mut rig, 7, 1).await;
    rig.registry().enable_restart_resumes();
    let sweep = rig.registry().recover_store_crash_orphans().await.unwrap();
    assert!(sweep.failed.is_empty(), "{sweep:?}");
    let status = result(&send_status(&mut rig, "unstartable").await);
    assert_eq!(status["state"], "finished", "{status}");
    assert!(status.get("send_awaits").is_none(), "{status}");
    assert_eq!(status["reason"], "error");
    assert_eq!(status["run_id"], run_id);
    let run = result(
        &rig.request(
            7,
            json!({"method":"run.status", "params":{"run_id":run_id}}),
        )
        .await,
    );
    assert!(
        run["error"]["message"].as_str().unwrap().contains("cache"),
        "{run}"
    );
    assert_eq!(logs.events().len(), 1);
    assert!(!rig
        .records()
        .await
        .iter()
        .any(|r| matches!(r, Record::RunStart(_))));
    rig.finish().await;
}

#[tokio::test]
async fn accepting_drain_retries_a_scoped_first_send() {
    let mut rig = Rig::start_with_scopes("drain-retry-scoped").await;
    bind_drain_scope(&mut rig, 8, 1).await;
    check_first_send_retry(&mut rig, 8, true).await;
    rig.finish().await;
}

async fn wait_for_first_epoch_to_finish(rig: &Rig) {
    rig.wait_for_finished(1).await;
    broca_test_support::wait_until("the first epoch's run is idle", || async {
        let in_flight = rig.registry().slot_counts().runs_in_flight;
        if in_flight == 0 {
            Ok(())
        } else {
            Err(format!("{in_flight} runs still in flight"))
        }
    })
    .await;
}

#[tokio::test]
async fn accepting_drain_retries_a_scope_reopen() {
    let mut rig = Rig::start_with_scopes("drain-retry-reopen").await;
    bind_drain_scope(&mut rig, 8, 1).await;
    bind_drain_scope(&mut rig, 9, 2).await;
    rig.script.push(&[Step::Text("first answer")]);
    let first = queue_send(&mut rig, 8, "first", "freeze the first epoch").await;
    assert_eq!(result(&first)["state"], "active");
    wait_for_first_epoch_to_finish(&rig).await;

    begin_drain_with_work_in_flight(&mut rig).await;
    let reopening = queue_send(&mut rig, 9, "reopen", "reopen after restart").await;
    let pending = result(&reopening);
    assert_eq!(pending["state"], "pending", "{pending}");
    let other = queue_send(&mut rig, 9, "other-reopen", "a different send").await;
    assert_send_refused(&other, "scope_freeze_busy");
    let unstamped = queue_send(&mut rig, 7, "reopen", "reopen after restart").await;
    assert_send_refused(&unstamped, "scope_owner_mismatch");
    let retry = queue_send(&mut rig, 9, "reopen", "reopen after restart").await;
    assert_eq!(result(&retry), pending);
    let changed = queue_send(&mut rig, 9, "reopen", "changed prompt").await;
    assert_send_refused(&changed, "send_id_reuse");
    rig.finish().await;
}

#[derive(Default)]
struct ScopedToolRoutes(Mutex<Vec<Option<SessionScope>>>);

#[async_trait::async_trait]
impl ToolPlane for ScopedToolRoutes {
    async fn batch_started(
        &self,
        ctx: &BatchCtx,
        _: &[ToolCall],
        _: &ToolManifest,
    ) -> Result<(), ToolPlaneError> {
        // The real tool plane uses this scope when opening provider routes for the batch.
        self.0.lock().unwrap().push(ctx.scope.clone());
        Ok(())
    }

    async fn dispatch(&self, _: &BatchCtx, call: &ToolCall) -> DispatchResult {
        DispatchResult::Completed(
            ToolResult {
                tool_call_id: call.tool_call_id.clone(),
                output: ToolOutput::Text { text: "ok".into() },
                cut: None,
                provider_error_code: None,
                refused: false,
                is_error: false,
            }
            .into(),
        )
    }

    async fn batch_finished(&self, _: &BatchCtx) -> Result<(), ToolPlaneError> {
        Ok(())
    }
}

#[tokio::test]
async fn accepting_drain_recovers_a_scope_reopen_under_its_new_epoch() {
    let mut rig = Rig::start_with_scopes("drain-recover-reopen").await;
    bind_drain_scope(&mut rig, 8, 1).await;
    bind_drain_scope(&mut rig, 9, 2).await;
    rig.registry()
        .set_plan_admitter(Arc::new(CountingAdmitter::default()));
    let first = rig
        .request(
            8,
            json!({"method":"session.send", "params":{
                "send_id":"first", "prompt":"freeze the first epoch",
                "model":{"provider":"fake","model":"fake"},
                "plan":vector("plans/broca-head-no-compaction.json")
            }}),
        )
        .await;
    assert_eq!(result(&first)["state"], "active");
    wait_for_first_epoch_to_finish(&rig).await;

    begin_drain_with_work_in_flight(&mut rig).await;
    let reopening = queue_send(&mut rig, 9, "reopen", "reopen after restart").await;
    let pending = result(&reopening);
    assert_eq!(pending["state"], "pending", "{pending}");
    let run_id = pending["submission_id"]
        .as_str()
        .and_then(|id| id.strip_prefix("sub-"))
        .unwrap()
        .to_owned();
    rig.script.hold_model(false);
    let ready = rig.drain_ready().await;
    rig.drain_frame(FrameType::Response, ready.header.corr, ready.body)
        .await;
    rig.drain_frame(FrameType::Goodbye, 0, Vec::new()).await;
    assert!(rig.registry().stop_and_seal().await);

    let rig = rig.restart().await;
    let tool_routes = Arc::new(ScopedToolRoutes::default());
    *rig.script.tool_plane.lock().unwrap() = Some(tool_routes.clone());
    rig.script.push(&[
        Step::Usage {
            content: vec![ContentBlock::ToolCall(ToolCall {
                tool_call_id: ToolCallId("reopened-tool".into()),
                tool_name: "read".into(),
                input: json!({}).into(),
                thought_signature: None,
                provider_state: None,
            })],
            usage: Default::default(),
        },
        Step::Text("run finished under the reopened scope"),
    ]);
    rig.registry().enable_restart_resumes();
    let sweep = rig.registry().recover_store_crash_orphans().await.unwrap();
    assert!(sweep.failed.is_empty(), "{sweep:?}");
    let records = rig.wait_for_finished(2).await;
    let epoch = records.iter().find_map(|record| match record {
        Record::RunStart(start) if start.run_id == run_id => {
            serde_json::to_value(&start.scope).unwrap()["scope_epoch"].as_u64()
        }
        _ => None,
    });
    let route_epochs: Vec<_> = tool_routes
        .0
        .lock()
        .unwrap()
        .iter()
        .map(|scope| scope.as_ref().map(|scope| scope.scope_epoch))
        .collect();
    assert_eq!((epoch, route_epochs), (Some(2), vec![Some(2)]));
    rig.finish().await;
}

/// The owner's first send under its scope to a chat that had none comes during the drain. It is
/// answered `pending`, and its run after the restart is on that scope, not on none.
#[tokio::test]
async fn accepting_drain_recovers_an_adopted_scope() {
    let mut rig = Rig::start_with_scopes("drain-recover-adoption").await;
    let owner = Principal::Reserved {
        module_id: "prefrontal-core".into(),
    };
    rig.bind_with_scope(8, Some(owner), None).await;
    bind_drain_scope(&mut rig, 9, 1).await;
    rig.script.push(&[Step::Text("first answer")]);
    let first = queue_send(&mut rig, 8, "first", "before any scope").await;
    assert_eq!(result(&first)["state"], "active");
    wait_for_first_epoch_to_finish(&rig).await;

    begin_drain_with_work_in_flight(&mut rig).await;
    let adopting = queue_send(&mut rig, 9, "adopt", "adopt after restart").await;
    let pending = result(&adopting);
    assert_eq!(pending["state"], "pending", "{pending}");
    let rig = restart_after_drain(rig).await;
    rig.registry().enable_restart_resumes();
    let sweep = rig.registry().recover_store_crash_orphans().await.unwrap();
    assert!(sweep.failed.is_empty(), "{sweep:?}");
    let records = rig.wait_for_finished(2).await;
    let scopes: Vec<_> = records
        .iter()
        .filter_map(|record| match record {
            Record::RunStart(start) => {
                Some(serde_json::to_value(&start.scope).unwrap()["ref"].clone())
            }
            _ => None,
        })
        .collect();
    assert_eq!(scopes, [Value::Null, json!("drain-head")]);
    rig.finish().await;
}

#[tokio::test]
async fn accepting_drain_deadline_stops_admission_while_step_is_stuck() {
    let mut rig = Rig::start("accepting-drain-deadline").await;
    rig.script.hold_model(true);
    rig.send("stuck", "model never releases its step", None)
        .await;
    rig.wait_entered().await;
    let stopping = rig.registry().stopping_signal();
    rig.drain_push(true, now_ms() + 1_000).await;
    health(&mut rig).await;
    assert!(
        !stopping.is_cancelled(),
        "admission stays open before the deadline"
    );
    broca_test_support::wait_for("accepting drain expires", stopping.cancelled(), || {
        format!(
            "in-flight runs: {}",
            rig.registry().slot_counts().runs_in_flight
        )
    })
    .await;
    assert_eq!(rig.registry().slot_counts().runs_in_flight, 1);
    check_refused(&mut rig).await;
    health(&mut rig).await;
    rig.finish().await;
}

#[tokio::test]
async fn restart_now_retries_only_the_unfinished_answer() {
    restart_during_answer("early-restart", true).await;
}

#[tokio::test]
async fn drain_deadline_retries_only_the_unfinished_answer() {
    restart_during_answer("deadline-restart", false).await;
}

async fn restart_during_answer(tag: &str, early: bool) {
    let mut rig = Rig::start(tag).await;
    rig.script.hold_tool(true);
    rig.script.push(&[
        Step::Call("completed-before-update"),
        Step::Stream(vec![ContentBlock::Text {
            text: "unfinished reply".into(),
        }]),
    ]);
    let sent = rig
        .send_with(
            "original",
            "one request",
            None,
            json!({"on_restart":"resume"}),
        )
        .await;
    let run_id = result(&sent)["run_id"].as_str().unwrap().to_owned();
    rig.wait_entered().await;
    // Let the first tool finish. Hold the next answer after its first display event but
    // before the provider confirms the message, as when an update interrupts a stream.
    rig.script.hold_stream(true);
    rig.script.hold_tool(false);
    rig.wait_entered().await;
    let before = rig.records().await;
    assert!(before.iter().any(|r| matches!(r, Record::ToolOutcome(call)
        if call.tool_call_id.0 == "completed-before-update" && call.outcome == CallOutcome::Completed)));
    assert_eq!(
        before
            .iter()
            .filter(|r| matches!(r, Record::StepEnd(_)))
            .count(),
        1
    );
    let request = {
        let requests = rig.script.rendered.lock().unwrap();
        assert_eq!(requests.len(), 2);
        requests[1].clone()
    };

    let stop = rig.registry().stopping_signal();
    let deadline = now_ms() + if early { 600_000 } else { 1_000 };
    rig.drain_push(true, deadline).await;
    health(&mut rig).await;
    assert!(!stop.is_cancelled());
    if early {
        rig.drain_push(false, now_ms() + 1_000).await;
    }
    broca_test_support::wait_for("admission stopped", stop.cancelled(), || {
        format!("early={early}, original deadline={deadline}")
    })
    .await;
    assert_eq!(now_ms() < deadline, early);
    check_refused(&mut rig).await;
    health(&mut rig).await;
    rig.drain_frame(FrameType::Goodbye, 0, Vec::new()).await;
    assert!(rig.registry().stop_and_seal().await);
    rig.script.hold_stream(false);
    assert_eq!(
        &*rig.script.dispatched.lock().unwrap(),
        &["completed-before-update"]
    );

    let mut rig = rig.restart().await;
    let cut = rig.records().await;
    assert!(cut.iter().any(|r| matches!(r, Record::Pause(p)
        if p.run_id == run_id && p.reason == PauseReason::Restart)));
    assert!(!cut.iter().any(|r| matches!(r, Record::RunEnd(_))));
    rig.script.push(&[Step::Text("finished after restart")]);
    rig.registry().enable_restart_resumes();
    let sweep = rig.registry().recover_store_crash_orphans().await.unwrap();
    assert!(sweep.failed.is_empty(), "{sweep:?}");
    let records = rig.wait_for_finished(2).await;
    assert!(records
        .iter()
        .any(|r| matches!(r, Record::RunEnd(end) if end.run_id == run_id)));
    assert_eq!(&*rig.script.rendered.lock().unwrap(), &[request]);
    assert!(rig.script.dispatched.lock().unwrap().is_empty());
    assert_eq!(
        rig.transcript().await,
        [
            ("user".into(), "one request".into()),
            ("assistant".into(), "tool_call".into()),
            ("tool".into(), "tool_result".into()),
            ("assistant".into(), "finished after restart".into()),
        ]
    );
    rig.finish().await;
}

#[tokio::test]
async fn accepting_drain_finishes_dispatched_tool_batch_before_ready() {
    let mut rig = Rig::start("accepting-drain-tool-batch").await;
    rig.script.push(&[
        Step::Call("in-flight-tool"),
        Step::Text("not before restart"),
    ]);
    rig.script.hold_tool(true);
    let active = rig
        .send_with("tools", "run", None, json!({"on_restart":"resume"}))
        .await;
    assert_eq!(active.header.ty, FrameType::Response);
    rig.wait_entered().await;
    assert!(rig.records().await.iter().any(|record| matches!(record, Record::ToolIntent(intent) if intent.tool_call_id.0 == "in-flight-tool")));
    rig.drain_push(true, now_ms() + 60_000).await;
    health(&mut rig).await;
    assert!(!rig.registry().stopping_signal().is_cancelled());
    assert!(!rig
        .records()
        .await
        .iter()
        .any(|record| matches!(record, Record::BatchEnd(_))));

    rig.script.hold_tool(false);
    let ready = rig.drain_ready().await;
    let records = rig.records().await;
    assert!(records.iter().any(|record| matches!(record,
        Record::ToolOutcome(outcome) if outcome.tool_call_id.0 == "in-flight-tool"
            && outcome.outcome == CallOutcome::Completed
    )));
    let closed = records
        .iter()
        .position(|record| matches!(record, Record::BatchEnd(_)))
        .expect("tool results are durable");
    assert!(records[closed + 1..].iter().any(
        |record| matches!(record, Record::Pause(pause) if pause.reason == PauseReason::Restart)
    ));
    assert_eq!(rig.script.prompts.lock().unwrap().len(), 1);
    assert_eq!(&*rig.script.dispatched.lock().unwrap(), &["in-flight-tool"]);
    rig.drain_frame(FrameType::Response, ready.header.corr, ready.body)
        .await;
    rig.finish().await;
}

async fn restart_paused_in_accepting_drain(tag: &str) -> (Rig, String, Frame) {
    let mut rig = Rig::start(tag).await;
    // The old process has already registered its dependencies, as in a live upgrade.
    rig.registry().enable_restart_resumes();
    rig.script.push(&[Step::Call("pause-boundary")]);
    rig.script.hold_tool(true);
    let active = rig.send("before-drain", "original prompt", None).await;
    let run_id = result(&active)["run_id"].as_str().unwrap().to_owned();
    rig.wait_entered().await;

    rig.drain_push(true, now_ms() + 60_000).await;
    health(&mut rig).await;
    rig.script.hold_tool(false);
    let ready = rig.drain_ready().await;
    // Don't acknowledge readiness yet: the old process still accepts requests.
    assert!(!rig.registry().stopping_signal().is_cancelled());
    assert!(rig.records().await.iter().any(|record| matches!(record,
        Record::Pause(pause) if pause.run_id == run_id && pause.reason == PauseReason::Restart
    )));
    (rig, run_id, ready)
}

async fn read_paused_transcript(rig: &mut Rig) {
    assert_eq!(
        rig.transcript().await,
        [
            ("user".into(), "original prompt".into()),
            ("assistant".into(), "tool_call".into()),
            ("tool".into(), "tool_result".into()),
        ]
    );
}

#[tokio::test]
async fn accepting_drain_serves_session_read_for_restart_pause() {
    let (mut rig, _, _) = restart_paused_in_accepting_drain("drain-read").await;
    read_paused_transcript(&mut rig).await;
    rig.finish().await;
}

#[tokio::test]
async fn accepting_drain_serves_session_head_for_restart_pause() {
    let (mut rig, run_id, _) = restart_paused_in_accepting_drain("drain-head").await;
    let reply = rig
        .request(7, json!({"method":"session.head", "params":{}}))
        .await;
    let state = &result(&reply)["last_run_state"];
    assert_eq!(state["run_id"], run_id);
    assert_eq!(state["state"], "paused");
    assert_eq!(state["reason"], "restart");
    rig.finish().await;
}

#[tokio::test]
async fn accepting_drain_serves_run_status_for_restart_pause() {
    let (mut rig, run_id, _) = restart_paused_in_accepting_drain("drain-status").await;
    let reply = rig
        .request(
            7,
            json!({"method":"run.status", "params":{"run_id":run_id}}),
        )
        .await;
    let status = result(&reply);
    assert_eq!(status["state"], "paused");
    assert_eq!(status["pause_reason"], "restart");
    rig.finish().await;
}

async fn steer_and_check_resume(mut rig: Rig, run_id: String, ready: Frame) {
    let steer = rig
        .send("drain-steer", "continue here", Some("steer"))
        .await;
    let reply = result(&steer);
    assert_eq!(reply["state"], "paused");
    assert_eq!(reply["pause_reason"], "restart");
    assert_eq!(reply["run_id"], run_id);
    let records = rig.records().await;
    assert!(records.iter().any(|record| matches!(record,
        Record::Steer(steer) if steer.receipt.as_ref().is_some_and(|receipt| {
            receipt.parse()["send_id"] == "drain-steer"
        })
    )));
    assert!(!records
        .iter()
        .any(|record| matches!(record, Record::Resumed(_))));
    assert_eq!(rig.script.prompts.lock().unwrap().len(), 1);

    rig.drain_frame(FrameType::Response, ready.header.corr, ready.body)
        .await;
    rig.drain_frame(FrameType::Goodbye, 0, Vec::new()).await;
    assert!(rig.registry().stop_and_seal().await);
    let rig = rig.restart().await;
    rig.script.push(&[Step::Text("resumed")]);
    rig.registry().enable_restart_resumes();
    let sweep = rig.registry().recover_store_crash_orphans().await.unwrap();
    assert_eq!((sweep.recovered, sweep.failed.len()), (1, 0), "{sweep:?}");
    let records = rig.wait_for_finished(2).await;
    assert_eq!(
        records
            .iter()
            .filter(|record| matches!(record, Record::RunStart(_)))
            .count(),
        1,
        "the steer joins the paused run rather than starting a new one"
    );
    assert!(records.iter().any(|record| matches!(record,
        Record::RunEnd(end) if end.run_id == run_id && end.reason == broca_protocol::RunFinishReason::Completed
    )));
    {
        let prompts = rig.script.prompts.lock().unwrap();
        assert_eq!(prompts.len(), 1);
        assert_eq!(
            prompts[0]
                .iter()
                .flat_map(|message| &message.content)
                .filter(|block| {
                    matches!(block, ContentBlock::Text { text } if text.as_str() == "continue here")
                })
                .count(),
            1,
            "the resumed model call includes the steer exactly once"
        );
    }
    rig.finish().await;
}

#[tokio::test]
async fn accepting_drain_allows_read_then_steer_for_restart_pause() {
    let (mut rig, run_id, ready) = restart_paused_in_accepting_drain("drain-read-steer").await;
    read_paused_transcript(&mut rig).await;
    steer_and_check_resume(rig, run_id, ready).await;
}

/// A direct steer passes even without the accepting-drain read exception: it needs no caller
/// read. This control checks durable delivery to the same run after restart.
#[tokio::test]
async fn accepting_drain_keeps_direct_steer_for_restart_resume() {
    let (rig, run_id, ready) = restart_paused_in_accepting_drain("drain-direct-steer").await;
    steer_and_check_resume(rig, run_id, ready).await;
}
