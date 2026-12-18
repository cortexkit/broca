use super::{
    capture_runner_display_sample,
    delivery_rig::{result, without_writer_opens, Rig, Step},
};
use serde_json::{json, Value};
use subc_protocol::{Frame, FrameType};

async fn head(rig: &mut Rig) -> Value {
    result(&head_frame(rig).await)
}

async fn head_frame(rig: &mut Rig) -> Frame {
    rig.request(7, json!({"method":"session.head","params":{}}))
        .await
}

fn expectation(head: &Value) -> Value {
    let mut expect = json!({
        "incarnation": head["incarnation"],
        "history_version": head["history_version"],
    });
    if let Some(ordinal) = head.get("last_ordinal") {
        expect["last_ordinal"] = ordinal.clone();
    }
    expect
}

async fn release(rig: &mut Rig, expect: Value) -> Frame {
    rig.request(
        7,
        json!({"method":"session.release","params":{"expect":expect}}),
    )
    .await
}

fn refusal(frame: &Frame, code: &str) -> Value {
    assert_eq!(
        frame.header.ty,
        FrameType::Error,
        "expected {code}, got {}",
        String::from_utf8_lossy(&frame.body)
    );
    let body: Value = serde_json::from_slice(&frame.body).unwrap();
    assert_eq!(body["code"], code, "{body}");
    body["detail"].clone()
}

#[tokio::test]
async fn conditional_release_refuses_a_send_after_the_head_read() {
    let mut rig = Rig::start_with_idle_ttl(
        "conditional-release-changed",
        std::time::Duration::from_millis(100),
    )
    .await;
    rig.enable_retention();
    let _diagnostics = rig.failure_diagnostics();
    rig.script
        .push(&[Step::Text("first"), Step::Text("second")]);
    result(&rig.send("first", "first turn", None).await);
    rig.wait_for_finished(1).await;
    rig.wait_idle().await;
    let old = expectation(&head(&mut rig).await);

    result(&rig.send("second", "second turn", None).await);
    rig.wait_for_finished(2).await;
    rig.wait_idle().await;
    rig.wait_closed().await;
    let before_frame = head_frame(&mut rig).await;
    let before = result(&before_frame);
    let records = without_writer_opens(rig.records().await);
    let address = broca_core::session_addr(&rig.session);
    let stored_head = broca_records::session_storage::session_storage_head(
        &rig.dir,
        broca_records::session_storage::StorageClass::Ordinary,
        &address,
    );
    assert!(stored_head.is_file());
    let mark = rig.dir.join("session-store/retained").join(address);
    assert!(!mark.exists());
    assert_ne!(before["last_ordinal"], old["last_ordinal"]);
    assert_eq!(before["incarnation"], old["incarnation"]);
    assert_eq!(before["history_version"], old["history_version"]);
    let reply = release(&mut rig, old).await;
    assert_eq!(refusal(&reply, "revision_changed"), json!({"head":before}));
    capture_runner_display_sample("revision_changed.reply.json", &reply);
    assert_eq!(head_frame(&mut rig).await.body, before_frame.body);
    assert_eq!(without_writer_opens(rig.records().await), records);
    assert!(!mark.exists());
    let current = expectation(&before);
    let mut wrong_incarnation = current.clone();
    wrong_incarnation["incarnation"] = json!("stale");
    let mut wrong_version = current.clone();
    wrong_version["history_version"] = json!(before["history_version"].as_u64().unwrap() + 1);
    let mut missing_ordinal = current.clone();
    assert!(missing_ordinal
        .as_object_mut()
        .unwrap()
        .remove("last_ordinal")
        .is_some());
    for wrong in [wrong_incarnation, wrong_version, missing_ordinal] {
        rig.wait_closed().await;
        let reply = release(&mut rig, wrong).await;
        assert_eq!(refusal(&reply, "revision_changed"), json!({"head":before}));
        assert_eq!(head_frame(&mut rig).await.body, before_frame.body);
        assert_eq!(without_writer_opens(rig.records().await), records);
        assert!(!mark.exists());
    }
    let mut null_ordinal = current.clone();
    null_ordinal["last_ordinal"] = Value::Null;
    refusal(&release(&mut rig, null_ordinal).await, "invalid_params");
    refusal(&release(&mut rig, Value::Null).await, "invalid_params");
    assert_eq!(without_writer_opens(rig.records().await), records);

    let reply = release(&mut rig, current).await;
    assert_eq!(result(&reply), json!({"state":"deleted"}));
    capture_runner_display_sample("accepted.reply.json", &reply);
    let stale = json!({"incarnation":"stale","history_version":0});
    assert_eq!(
        result(&release(&mut rig, stale).await),
        json!({"state":"absent"})
    );
    rig.finish().await;
}

async fn assert_busy(rig: &mut Rig, state: &str) {
    let before = head(rig).await;
    let records = rig.records().await;
    assert!(before.get("released").is_none());
    let reply = release(rig, expectation(&before)).await;
    assert_eq!(refusal(&reply, "run_active"), json!({"state":state}));
    capture_runner_display_sample(&format!("run_active.{state}.reply.json"), &reply);
    assert_eq!(head(rig).await, before);
    assert_eq!(rig.records().await, records);
}

#[tokio::test]
async fn conditional_release_refuses_an_active_run_but_ignores_stale_expect_after_release() {
    let mut rig = Rig::start_with_retention("conditional-release-active").await;
    let _diagnostics = rig.failure_diagnostics();
    rig.script.push(&[Step::Text("answer")]);
    rig.script.hold_model(true);
    result(&rig.send("active", "held at the model", None).await);
    rig.wait_entered().await;

    let before = head(&mut rig).await;
    let stale = json!({"incarnation":"stale","history_version":0});
    let reply = release(&mut rig, stale.clone()).await;
    assert_eq!(refusal(&reply, "revision_changed"), json!({"head":before}));
    assert_busy(&mut rig, "active").await;

    let reply = rig
        .request(7, json!({"method":"session.release","params":{}}))
        .await;
    assert_eq!(result(&reply), json!({"state":"pending"}));
    let released = head(&mut rig).await;
    assert!(released.get("released").is_some());
    let records = rig.records().await;
    assert_eq!(
        result(&release(&mut rig, stale).await),
        json!({"state":"pending"})
    );
    assert_eq!(head(&mut rig).await, released);
    assert_eq!(rig.records().await, records);
    rig.script.hold_model(false);
    rig.finish().await;
}

#[tokio::test]
async fn conditional_release_refuses_a_paused_run() {
    let mut rig = Rig::start_with_retention("conditional-release-paused").await;
    let _diagnostics = rig.failure_diagnostics();
    *rig.script.pause_next_run.lock().unwrap() = true;
    result(&rig.send("pause", "pause for re-authentication", None).await);
    rig.wait_for_finished(1).await;
    rig.wait_idle().await;
    assert_eq!(head(&mut rig).await["last_run_state"]["state"], "paused");
    assert_busy(&mut rig, "paused").await;
    rig.finish().await;
}

#[tokio::test]
async fn conditional_release_refuses_a_queued_send_on_an_idle_session() {
    let mut rig = Rig::start_with_retention("conditional-release-queued").await;
    let _diagnostics = rig.failure_diagnostics();
    rig.script.push(&[Step::Text("answer")]);
    result(&rig.send("first", "finish a run", None).await);
    rig.wait_for_finished(1).await;
    rig.wait_idle().await;
    // This send can join a tool result, but cannot start its own run.
    let sent = rig
        .send_with(
            "queued",
            "wait for a tool result",
            None,
            json!({"delivery":["tool_result"]}),
        )
        .await;
    assert_eq!(result(&sent)["state"], "pending");
    assert_eq!(head(&mut rig).await["last_run_state"]["state"], "completed");
    assert_busy(&mut rig, "queued").await;
    rig.finish().await;
}

#[tokio::test]
async fn conditional_release_of_an_absent_session_skips_comparison() {
    let mut rig = Rig::start_with_retention("conditional-release-absent").await;
    let describe = rig
        .request(7, json!({"method":"role.describe","params":{}}))
        .await;
    assert_eq!(
        result(&describe)["session_retention"]["release_expect"],
        true
    );
    let reply = release(&mut rig, json!({"incarnation":"stale","history_version":1})).await;
    assert_eq!(result(&reply), json!({"state":"absent"}));
    capture_runner_display_sample("absent.reply.json", &reply);
    assert!(!rig.session_stored().await);
    rig.finish().await;
}

#[tokio::test]
async fn conditional_release_checks_the_owner_before_the_revision() {
    let mut rig = Rig::start_with_retention("conditional-release-owner").await;
    let _diagnostics = rig.failure_diagnostics();
    let principal = |name: &str| {
        Some(subc_protocol::Principal::Reserved {
            module_id: name.into(),
        })
    };
    rig.bind_as(7, principal("release-owner")).await;
    rig.bind_as(8, principal("other-caller")).await;
    rig.script.push(&[Step::Text("answer")]);
    result(&rig.send("first", "establish an owner", None).await);
    rig.wait_for_finished(1).await;
    rig.wait_idle().await;
    let records = rig.records().await;
    let reply = rig
        .request(
            8,
            json!({"method":"session.release","params":{
                "expect":{"incarnation":"stale","history_version":1}
            }}),
        )
        .await;
    let detail = refusal(&reply, "scope_owner_mismatch");
    assert!(detail.get("head").is_none());
    assert_eq!(rig.records().await, records);
    rig.finish().await;
}
