//! `run.status` on the run id of a queued send, through the real serve path and core loop.
//!
//! A queued send's reply names only its submission id, `sub-<run id>`. Callers derive the run id
//! from it and poll `run.status` and `session.read` on that id to learn what became of the send.
//! A send using the `delivery_order` group may never become a run of its own: it can be delivered
//! into the run already going (as a steer, say), replaced, expire or be withdrawn. Broca answers
//! the id for every one of those, from the session's log alone, so the answer survives a restart.
//! This is a broca extension; the llm-runner role contract answers an id naming no run `unknown`.
//!
//! The same holds for a re-send of the queued send's `send_id`: once the session's log records
//! where the send was delivered, the re-send's `delivered` receipt says so, before and after a
//! restart.

use crate::delivery_rig::*;
use broca_session_store::record::Record;

use std::time::Duration;

use serde_json::{json, Value};
use subc_protocol::Frame;

/// Short, so an idle session's actor closes quickly and a restart reopens a closed session.
const IDLE_TTL: Duration = Duration::from_millis(200);

/// The ordered list every send here uses unless it says otherwise: deliver into the running
/// turn at its next step, or start a run when the session is idle.
fn steer_or_idle_start() -> serde_json::Value {
    serde_json::json!({"delivery": ["steer", "idle_start"]})
}

fn run_id_of(frame: &Frame) -> String {
    result(frame)["run_id"].as_str().unwrap().to_owned()
}

/// The run id a queued send's submission id was minted from.
fn provisional_run_id(frame: &Frame) -> String {
    let reply = result(frame);
    assert_eq!(reply["state"], "pending", "{reply}");
    reply["submission_id"]
        .as_str()
        .unwrap()
        .strip_prefix("sub-")
        .unwrap()
        .to_owned()
}

async fn run_status(rig: &mut Rig, run_id: &str) -> Frame {
    rig.request(
        7,
        serde_json::json!({"method": "run.status", "params": {"run_id": run_id}}),
    )
    .await
}

fn send_delivered(records: &[Record]) -> Vec<(String, String)> {
    records
        .iter()
        .filter_map(|record| match record {
            Record::Delivery(delivery) => {
                Some((delivery.submission_id.clone(), delivery.run_id.clone()))
            }
            _ => None,
        })
        .collect()
}

fn started_runs(records: &[Record]) -> Vec<String> {
    records
        .iter()
        .filter_map(|record| match record {
            Record::RunStart(start) => Some(start.run_id.clone()),
            _ => None,
        })
        .collect()
}

fn step_receipt(mid: &str) -> serde_json::Value {
    serde_json::json!({"as": "step", "ref": mid})
}

/// The `mid` that `session.read` serves for the user message whose text is `text`.
async fn row_mid(rig: &mut Rig, text: &str) -> String {
    let read = result(
        &rig.request(
            7,
            serde_json::json!({"method": "session.read", "params": {}}),
        )
        .await,
    );
    read["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| {
            entry["message"]["content"]
                .as_array()
                .is_some_and(|blocks| blocks.iter().any(|b| b["text"] == text))
        })
        .unwrap_or_else(|| panic!("no row for {text} in {read}"))["mid"]
        .as_str()
        .unwrap()
        .to_owned()
}

/// An ordered send queued behind a running run and delivered into it as a steer never becomes a
/// run of its own. Its run id answers `pending` while it waits, then the run it joined (with a
/// `step` receipt naming the stored message, and nothing naming the joined run), on the live
/// session and after a restart alike. `run.cancel` on the id cancels nothing: the run it joined
/// goes on. A re-send of its `send_id` answers the joined run with the same receipt, after the
/// restart too.
#[tokio::test]
async fn a_send_delivered_as_a_steer_answers_the_run_it_joined_across_a_restart() {
    let mut rig = Rig::start_with_idle_ttl("provisional-steer", IDLE_TTL).await;
    rig.script.push(&[
        Step::Call("call-1"),
        Step::Call("call-2"),
        Step::Text("done"),
    ]);
    rig.script.hold_tool(true);
    let joined = run_id_of(&rig.send("turn-1", "task", None).await);
    rig.wait_entered().await;

    let queued = rig
        .send_with("note", "also this", None, steer_or_idle_start())
        .await;
    let provisional = provisional_run_id(&queued);
    let pending = run_status(&mut rig, &provisional).await;
    assert_golden(
        &pending,
        "run_status.provisional_pending.json",
        &provisional,
    );
    let resent = rig
        .send_with("note", "also this", None, steer_or_idle_start())
        .await;
    assert_eq!(result(&resent), result(&queued), "still queued");

    // The tool result's step boundary delivers the send into the running turn. Its records are
    // durable once the next tool call's dispatch intent is, and that call is held, so the run
    // the send joined is still going.
    rig.script.hold_model(true);
    rig.script.hold_tool(false);
    rig.wait_entered().await;
    rig.script.hold_tool(true);
    rig.script.hold_model(false);
    rig.wait_entered().await;
    let records = rig.records().await;
    assert_eq!(
        send_delivered(&records),
        [(format!("sub-{provisional}"), joined.clone())],
        "delivered once, into the running turn"
    );
    // The delivery is answered once it is durable; until then the send is still pending.
    let live = broca_test_support::event_timeout(
        "the durable delivery is answered",
        async {
            loop {
                let live = result(&run_status(&mut rig, &provisional).await);
                if live["state"] != "pending" {
                    return live;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        },
        || "run.status still answered pending".into(),
    )
    .await
    .expect("the durable delivery is answered");
    assert_eq!(live["state"], "active", "{live}");
    let mid = row_mid(&mut rig, "also this").await;
    assert_eq!(live["delivered"], step_receipt(&mid), "{live}");
    let active_status = rig
        .request(
            7,
            serde_json::json!({"method":"send.status", "params":{"send_id":"note"}}),
        )
        .await;
    let active_resent = rig
        .send_with("note", "also this", None, steer_or_idle_start())
        .await;
    assert_eq!(
        String::from_utf8_lossy(&active_status.body),
        String::from_utf8_lossy(&active_resent.body),
        "send.status answers the same bytes as a re-send while the step is active"
    );
    let active_reply = result(&active_status);
    assert_eq!(active_reply["state"], "active");
    assert_eq!(active_reply["run_id"], joined);
    assert_eq!(active_reply["delivered"], step_receipt(&mid));
    pin_resend_with_mid(
        &active_status,
        "send_status.active_step.json",
        &joined,
        &mid,
    );

    // Cancelling the send's run id cancels nothing: the send is part of another run now.
    assert_eq!(rig.cancel(&provisional).await, "not_active");
    let still = result(&run_status(&mut rig, &joined).await);
    assert_eq!(still["state"], "active", "the joined run goes on: {still}");

    rig.script.hold_tool(false);
    rig.wait_for_finished(1).await;
    // The terminal record is durable before the live actor stops reporting the run as
    // active, so wait for the joined run's status to settle before taking it as the
    // expected answer; the restart below reads the settled state from the log.
    let joined_status = broca_test_support::event_timeout(
        "the joined run's status settles to its terminal",
        async {
            loop {
                let status = run_status(&mut rig, &joined).await;
                if result(&status)["state"] != "active" {
                    return status;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        },
        || "run.status on the joined run still answered active".into(),
    )
    .await
    .expect("the joined run's status settles");
    let ended_live = run_status(&mut rig, &provisional).await;
    let mut expected = result(&joined_status);
    expected["delivered"] = step_receipt(&mid);
    assert_eq!(
        result(&ended_live),
        expected,
        "the joined run's whole status"
    );

    rig.wait_closed().await;
    rig = rig.restart().await;
    let records = rig.records().await;
    assert_eq!(
        started_runs(&records),
        std::slice::from_ref(&joined),
        "no run of its own"
    );

    // Closed session: nothing has reopened the actor yet.
    let restarted = run_status(&mut rig, &provisional).await;
    assert_golden_with_mid(
        &restarted,
        "run_status.provisional_delivered_steer.json",
        &joined,
        &mid,
    );
    assert_eq!(result(&restarted), expected);

    let status_frame = rig
        .request(
            7,
            serde_json::json!({"method": "send.status", "params": {"send_id": "note"}}),
        )
        .await;
    pin_resend_with_mid(&status_frame, "send_status.step.json", &joined, &mid);
    // The re-send after the restart answers the run the send joined, with the
    // `step` receipt naming the message, never `pending`.
    let resent_frame = rig
        .send_with("note", "also this", None, steer_or_idle_start())
        .await;
    assert_eq!(
        resent_frame.body, status_frame.body,
        "send.status is the same bytes as a re-send"
    );
    pin_resend_with_mid(
        &resent_frame,
        "send_reply.ordered_resend_step.json",
        &joined,
        &mid,
    );
    let resent = result(&resent_frame);
    assert_eq!(resent["state"], "finished", "{resent}");
    assert_eq!(resent["run_id"], joined.as_str(), "{resent}");
    assert_eq!(resent["delivered"], step_receipt(&mid), "{resent}");

    // The re-send reopened the session's actor: the live path answers the same bytes.
    let reopened = run_status(&mut rig, &provisional).await;
    assert_eq!(reopened.body, restarted.body);
    assert_eq!(rig.cancel(&provisional).await, "not_active");
    assert_eq!(
        started_runs(&rig.records().await),
        [joined],
        "nothing ran the send again"
    );
    rig.finish().await;
}

/// An ordered send queued behind a run whose last step is under way is not delivered into that
/// run (no further step boundary comes); it starts its own run once the session is idle, under
/// the run id its submission was minted from. That id then answers its own run's status with no
/// receipt, and a re-send of its `send_id` carries the `turn` receipt naming the run, after a
/// restart too.
#[tokio::test]
async fn an_ordered_send_that_starts_its_own_run_answers_that_run() {
    let mut rig = Rig::start_with_idle_ttl("provisional-started", IDLE_TTL).await;
    rig.script
        .push(&[Step::Text("first"), Step::Text("second")]);
    rig.script.hold_model(true);
    let first = run_id_of(&rig.send("turn-1", "task", None).await);
    rig.wait_entered().await;
    let queued = rig
        .send_with("later", "and then", None, steer_or_idle_start())
        .await;
    let provisional = provisional_run_id(&queued);
    rig.script.hold_model(false);
    rig.wait_for_finished(2).await;
    let records = rig.records().await;
    assert_eq!(started_runs(&records), [first, provisional.clone()]);
    assert!(send_delivered(&records).is_empty(), "{records:?}");

    // As above: the terminal record lands before the live actor stops answering `active`.
    let status = broca_test_support::event_timeout(
        "the started run's status settles to its terminal",
        async {
            loop {
                let status = run_status(&mut rig, &provisional).await;
                if result(&status)["state"] != "active" {
                    return status;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        },
        || "run.status on the started run still answered active".into(),
    )
    .await
    .expect("the started run's status settles");
    assert_golden(&status, "run_status.provisional_started.json", &provisional);
    let turn = serde_json::json!({"as": "turn", "ref": provisional});
    let resent = result(
        &rig.send_with("later", "and then", None, steer_or_idle_start())
            .await,
    );
    assert_eq!(resent["state"], "finished", "{resent}");
    assert_eq!(resent["run_id"], provisional.as_str(), "{resent}");
    assert_eq!(resent["delivered"], turn, "{resent}");

    rig.wait_closed().await;
    rig = rig.restart().await;
    assert_eq!(
        run_status(&mut rig, &provisional).await.body,
        status.body,
        "the same answer after a restart"
    );
    let status_frame = rig
        .request(
            7,
            serde_json::json!({"method": "send.status", "params": {"send_id": "later"}}),
        )
        .await;
    pin_resend(&status_frame, "send_status.turn.json", &provisional);
    let resent_frame = rig
        .send_with("later", "and then", None, steer_or_idle_start())
        .await;
    assert_eq!(
        resent_frame.body, status_frame.body,
        "send.status is the same bytes as a re-send"
    );
    pin_resend(
        &resent_frame,
        "send_reply.ordered_resend_turn.json",
        &provisional,
    );
    let resent = result(&resent_frame);
    assert_eq!(resent["run_id"], provisional.as_str(), "{resent}");
    assert_eq!(resent["delivered"], turn, "{resent}");
    rig.finish().await;
}

#[tokio::test]
async fn immediate_plain_send_has_a_durable_turn_receipt() {
    immediate_turn_receipt("plain", json!({})).await;
}

#[tokio::test]
async fn immediate_interrupt_send_has_a_durable_turn_receipt() {
    immediate_turn_receipt("interrupt", json!({"delivery": "interrupt"})).await;
}

#[tokio::test]
async fn immediate_ordered_idle_start_has_a_durable_turn_receipt() {
    immediate_turn_receipt("idle-start", steer_or_idle_start()).await;
}

async fn immediate_turn_receipt(kind: &str, delivery: Value) {
    const SEND_ID: &str = "immediate";
    const PROMPT: &str = "start a turn now";
    let status = || json!({"method": "session.send_status", "params": {"send_id": SEND_ID}});
    let mut rig = Rig::start_with_idle_ttl(&format!("receipt-{kind}"), IDLE_TTL).await;
    rig.script.push(&[Step::Text("ready"), Step::Text("done")]);
    // The opening turn admits the session. Test each delivery mode once it is idle, with
    // the same frozen settings before and after the retry.
    let opening = run_id_of(&rig.send("open", "open the session", None).await);
    rig.wait_for_finished(1).await;
    rig.wait_idle().await;
    rig.script.hold_model(true);
    let initial = rig.send_with(SEND_ID, PROMPT, None, delivery.clone()).await;
    let run_id = run_id_of(&initial);
    let turn = json!({"as": "turn", "ref": run_id});
    assert_eq!(result(&initial)["state"], "active");
    assert_eq!(result(&initial)["delivered"], turn, "initial {kind} send");

    rig.wait_entered().await;
    let live_status = rig.request(7, status()).await;
    let live_retry = rig.send_with(SEND_ID, PROMPT, None, delivery.clone()).await;
    assert_eq!(result(&live_retry), result(&live_status));
    assert_eq!(live_retry.body, live_status.body);
    assert_eq!(result(&live_status)["state"], "active");
    assert_eq!(result(&live_status)["run_id"], run_id);
    assert_eq!(result(&live_status)["delivered"], turn);

    rig.script.hold_model(false);
    rig.wait_for_finished(2).await;
    rig.wait_idle().await;
    let finished_status = rig.request(7, status()).await;
    let finished_retry = rig.send_with(SEND_ID, PROMPT, None, delivery.clone()).await;
    assert_eq!(finished_retry.body, finished_status.body);
    assert_eq!(result(&finished_status)["state"], "finished");
    assert_eq!(result(&finished_status)["run_id"], run_id);
    assert_eq!(result(&finished_status)["delivered"], turn);
    rig.wait_closed().await;
    let records = rig.records().await;
    assert_eq!(started_runs(&records), [opening, run_id]);
    assert!(send_delivered(&records).is_empty());

    rig = rig.restart().await;
    let restarted_status = rig.request(7, status()).await;
    assert_eq!(rig.registry().slot_counts().open, 0);
    let restarted_retry = rig.send_with(SEND_ID, PROMPT, None, delivery).await;
    assert_eq!(restarted_status.body, finished_status.body);
    assert_eq!(restarted_retry.body, finished_retry.body);
    assert_eq!(
        without_writer_opens(rig.records().await),
        without_writer_opens(records)
    );
    assert!(rig.script.prompts.lock().unwrap().is_empty());
    rig.finish().await;

    capture_immediate_turn_replies(
        kind,
        &[
            ("initial.session.send", &initial),
            ("active.session.send_status", &live_status),
            ("active.session.send", &live_retry),
            ("finished.session.send_status", &finished_status),
            ("finished.session.send", &finished_retry),
            ("restarted.session.send_status", &restarted_status),
            ("restarted.session.send", &restarted_retry),
        ],
    );
}

fn capture_immediate_turn_replies(kind: &str, replies: &[(&str, &Frame)]) {
    let Some(dir) = std::env::var_os("BROCA_IMMEDIATE_TURN_SAMPLE_DIR") else {
        return;
    };
    let dir = std::path::PathBuf::from(dir);
    std::fs::create_dir_all(&dir).unwrap();
    for (name, frame) in replies {
        std::fs::write(dir.join(format!("{kind}.{name}.json")), &frame.body).unwrap();
    }
}

/// A message that interrupts a turn is queued first and starts a turn of its own once the other one
/// has ended. Its receipt then names that turn, whatever the interrupted turn was doing.
#[tokio::test]
async fn an_interrupt_during_a_turn_reports_its_own_turn_across_reopen() {
    for kind in ["interrupt-in-text", "interrupt-in-tool"] {
        interrupt_during_a_turn(kind, kind == "interrupt-in-tool").await;
    }
}

async fn interrupt_during_a_turn(kind: &str, in_tool: bool) {
    const SEND_ID: &str = "interrupts";
    const PROMPT: &str = "do this instead";
    let status = || json!({"method": "session.send_status", "params": {"send_id": SEND_ID}});
    let delivery = json!({"delivery": "interrupt"});
    let mut rig = Rig::start_with_idle_ttl(&format!("receipt-{kind}"), IDLE_TTL).await;
    if in_tool {
        rig.script.push(&[Step::Call("call-1"), Step::Text("done")]);
        rig.script.hold_tool(true);
    } else {
        rig.script
            .push(&[Step::Text("cut off"), Step::Text("done")]);
        rig.script.hold_stream(true);
    }
    let first = run_id_of(&rig.send("first", "a long task", None).await);
    rig.wait_entered().await;

    rig.script.hold_model(true);
    let initial = rig.send_with(SEND_ID, PROMPT, None, delivery.clone()).await;
    let own_run = provisional_run_id(&initial);
    rig.script.hold_stream(false);
    rig.script.hold_tool(false);
    rig.wait_entered().await;
    let turn = json!({"as": "turn", "ref": own_run});
    let active = rig.request(7, status()).await;
    let active_retry = rig.send_with(SEND_ID, PROMPT, None, delivery.clone()).await;
    assert_eq!(result(&active)["state"], "active", "{kind}");
    assert_eq!(result(&active)["run_id"], own_run, "{kind}");
    assert_eq!(result(&active)["delivered"], turn, "{kind}");
    assert_eq!(active_retry.body, active.body, "{kind}");

    rig.script.hold_model(false);
    rig.wait_for_finished(2).await;
    rig.wait_idle().await;
    let finished = rig.request(7, status()).await;
    assert_eq!(result(&finished)["state"], "finished", "{kind}");
    assert_eq!(result(&finished)["run_id"], own_run, "{kind}");
    assert_eq!(result(&finished)["delivered"], turn, "{kind}");
    rig.wait_closed().await;
    assert_eq!(started_runs(&rig.records().await), [first, own_run]);

    rig = rig.restart().await;
    let restarted = rig.request(7, status()).await;
    assert_eq!(restarted.body, finished.body, "{kind}");
    rig.finish().await;
    capture_immediate_turn_replies(
        kind,
        &[
            ("initial.session.send", &initial),
            ("active.session.send_status", &active),
            ("active.session.send", &active_retry),
            ("finished.session.send_status", &finished),
            ("restarted.session.send_status", &restarted),
        ],
    );
}

#[tokio::test]
async fn a_plain_queued_send_reports_its_own_turn_across_reopen() {
    let mut rig = Rig::start_with_idle_ttl("plain-queued-turn", IDLE_TTL).await;
    rig.script
        .push(&[Step::Text("first"), Step::Text("second")]);

    // Hold the first run's final message, then hold the queued run at model entry. Switching
    // gates before releasing the first run keeps both observations independent of timing.
    rig.script.hold_stream(true);
    let immediate = result(&rig.send("direct", "first turn", Some("queue")).await);
    assert_eq!(immediate["state"], "active");
    let first = immediate["run_id"].as_str().unwrap();
    let first_turn = json!({"as": "turn", "ref": first});
    assert_eq!(immediate["delivered"], first_turn);
    rig.wait_entered().await;
    assert_eq!(rig.script.prompts.lock().unwrap().len(), 1);

    let queued = rig.send("queued", "next turn", Some("queue")).await;
    let own_run = provisional_run_id(&queued);
    for frame in plain_send_replies(&mut rig, "queued", "next turn").await {
        assert_eq!(frame.body, queued.body, "the first run is still in flight");
    }
    assert_eq!(rig.script.prompts.lock().unwrap().len(), 1);

    rig.script.hold_model(true);
    rig.script.hold_stream(false);
    rig.wait_entered().await;
    assert_eq!(rig.script.prompts.lock().unwrap().len(), 2);
    let active = plain_send_replies(&mut rig, "queued", "next turn").await;
    assert_eq!(rig.script.prompts.lock().unwrap().len(), 2);

    rig.script.hold_model(false);
    rig.wait_for_finished(2).await;
    rig.wait_closed().await;
    assert_eq!(rig.script.prompts.lock().unwrap().len(), 2);
    rig = rig.restart().await;
    assert_eq!(rig.registry().slot_counts().open, 0);
    let finished = plain_send_replies(&mut rig, "queued", "next turn").await;
    let direct = plain_send_replies(&mut rig, "direct", "first turn").await;
    assert_eq!(
        started_runs(&rig.records().await),
        [first.to_owned(), own_run.clone()]
    );
    assert!(send_delivered(&rig.records().await).is_empty());
    assert_golden(
        &run_status(&mut rig, &own_run).await,
        "run_status.provisional_started.json",
        &own_run,
    );
    rig.wait_closed().await;
    assert!(
        rig.script.prompts.lock().unwrap().is_empty(),
        "retries must not call the model"
    );
    rig.finish().await;

    capture_plain_send_replies("queued", &finished);
    capture_plain_send_replies("immediate", &direct);
    for frame in direct {
        let reply = result(&frame);
        assert_eq!(reply["state"], "finished", "{reply}");
        assert_eq!(reply["run_id"], first, "{reply}");
        assert_eq!(reply["delivered"], first_turn, "{reply}");
    }
    for frame in &finished {
        assert_golden(frame, "send_status.turn.json", &own_run);
    }
    for frame in active {
        assert_eq!(
            result(&frame),
            serde_json::json!({"state": "active", "run_id": own_run,
                "delivered": {"as": "turn", "ref": own_run}}),
        );
    }
}

async fn plain_send_replies(rig: &mut Rig, send_id: &str, prompt: &str) -> [Frame; 3] {
    let status = |method| serde_json::json!({"method": method, "params": {"send_id": send_id}});
    [
        rig.request(7, status("session.send_status")).await,
        rig.request(7, status("send.status")).await,
        rig.send(send_id, prompt, Some("queue")).await,
    ]
}

/// With `BROCA_QUEUED_TURN_SAMPLE_DIR` set, retain untouched reply bodies for reader checks.
fn capture_plain_send_replies(label: &str, replies: &[Frame; 3]) {
    let Some(dir) = std::env::var_os("BROCA_QUEUED_TURN_SAMPLE_DIR") else {
        return;
    };
    let dir = std::path::PathBuf::from(dir);
    std::fs::create_dir_all(&dir).unwrap();
    for (name, frame) in ["session.send_status", "send.status", "resend"]
        .into_iter()
        .zip(replies)
    {
        std::fs::write(dir.join(format!("{label}.{name}.json")), &frame.body).unwrap();
    }
}

/// Pins a re-send or send-status reply from the real serve path, with
/// `@RUN_ID@` standing for the run the reply names. `BROCA_UPDATE_GOLDEN` writes them.
fn pin_resend(frame: &Frame, file: &str, run_id: &str) {
    pin_resend_with_mid(frame, file, run_id, "");
}

/// [`pin_resend`] for a reply whose `delivered` names a step: `@MID@` stands for the message
/// id in `ref`.
fn pin_resend_with_mid(frame: &Frame, file: &str, run_id: &str, mid: &str) {
    if std::env::var_os("BROCA_UPDATE_GOLDEN").is_some() {
        let mut body = String::from_utf8(frame.body.to_vec()).expect("UTF-8 reply");
        if !run_id.is_empty() {
            body = body.replace(run_id, "@RUN_ID@");
        }
        if !mid.is_empty() {
            body = body.replace(mid, "@MID@");
        }
        std::fs::write(golden_path(file), body).expect("write the re-send golden");
    }
    assert_golden_with_mid(frame, file, run_id, mid);
}

/// A queued send that ends undelivered answers its terminal send state for good: `retracted`
/// once withdrawn, `superseded` once a newer send under its dedupe key replaced it, `expired`
/// once its expiry passed. The answers are the same after a restart.
#[tokio::test]
async fn an_undelivered_send_answers_its_terminal_state_across_a_restart() {
    let mut rig = Rig::start_with_idle_ttl("provisional-ended", IDLE_TTL).await;
    rig.script.hold_model(true);
    rig.send("turn-1", "task", None).await;
    rig.wait_entered().await;

    let idle_start = serde_json::json!({"delivery": ["idle_start"]});
    let withdrawn = provisional_run_id(
        &rig.send_with("withdrawn", "never mind", None, idle_start.clone())
            .await,
    );
    let retract = rig
        .request(
            7,
            serde_json::json!({"method": "session.retract", "params": {"submission_id": format!("sub-{withdrawn}")}}),
        )
        .await;
    assert_eq!(result(&retract), "retracted");

    let keyed = serde_json::json!({"delivery": ["steer"], "dedupe_key": "ctx"});
    let replaced = provisional_run_id(&rig.send_with("old", "old", None, keyed.clone()).await);
    let replacement = provisional_run_id(&rig.send_with("new", "new", None, keyed).await);

    // Already past its expiry when it arrives: ended durably at once, and answered so.
    let expiring = serde_json::json!({"delivery": ["steer"], "expires_at_ms": 1});
    let expired_reply = result(&rig.send_with("late", "late", None, expiring).await);
    assert_eq!(expired_reply["state"], "expired", "{expired_reply}");
    let expired = expired_reply["submission_id"]
        .as_str()
        .unwrap()
        .strip_prefix("sub-")
        .unwrap()
        .to_owned();

    let expected = [
        (withdrawn.clone(), "retracted"),
        (replaced.clone(), "superseded"),
        (expired.clone(), "expired"),
        (replacement.clone(), "pending"),
    ];
    for (run_id, state) in &expected {
        let status = run_status(&mut rig, run_id).await;
        assert_eq!(result(&status), serde_json::json!({"state": state}));
    }

    rig.script.hold_model(false);
    rig.wait_for_finished(1).await;
    rig.wait_closed().await;
    rig = rig.restart().await;
    for (run_id, state) in &expected {
        let status = run_status(&mut rig, run_id).await;
        assert_eq!(
            result(&status),
            serde_json::json!({"state": state}),
            "after the restart"
        );
    }
    rig.finish().await;
}

#[tokio::test]
async fn send_status_writes_nothing_and_never_opens_a_closed_actor() {
    let mut rig = Rig::start_with_idle_ttl("send-status-read-only", IDLE_TTL).await;
    let before = rig.records().await;
    let reply = rig
        .request(
            7,
            serde_json::json!({"method": "send.status", "params": {"send_id": "absent"}}),
        )
        .await;
    assert_eq!(reply.header.ty, subc_protocol::FrameType::Error);
    assert_eq!(
        rig.records().await,
        before,
        "even an unknown send must not create a log"
    );
    rig.script.push(&[Step::Text("done")]);
    rig.send("first", "hi", None).await;
    rig.wait_for_finished(1).await;
    rig.wait_closed().await;
    rig = rig.restart().await;
    let before = rig.records().await;
    let reply = rig
        .request(
            7,
            serde_json::json!({"method": "send.status", "params": {"send_id": "first"}}),
        )
        .await;
    assert_eq!(result(&reply)["state"], "finished");
    assert_eq!(rig.records().await, before);
    assert_eq!(
        rig.registry().slot_counts().open,
        0,
        "polling a closed session must not reopen it"
    );
    assert_eq!(started_runs(&rig.records().await).len(), 1);
    rig.finish().await;
}

#[tokio::test]
async fn send_status_unknown_send_is_terminal_and_strict() {
    let mut rig = Rig::start_with_idle_ttl("send-status-unknown", IDLE_TTL).await;
    rig.send("known", "hi", None).await;
    rig.wait_for_finished(1).await;
    rig.wait_closed().await;
    rig = rig.restart().await;
    let reply = rig
        .request(
            7,
            serde_json::json!({"method": "send.status", "params": {"send_id": "absent"}}),
        )
        .await;
    pin_resend(&reply, "send_status.unknown_send.json", "");
    let error: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(reply.header.ty, subc_protocol::FrameType::Error);
    assert_eq!(error["code"], "unknown_send");
    let reply = rig.request(7, serde_json::json!({"method": "send.status", "params": {"send_id": "known", "typo": true}})).await;
    let error: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(error["code"], "invalid_params");
    assert_eq!(error["detail"]["field"], "typo");
    rig.finish().await;
}

#[tokio::test]
async fn session_send_status_alias_preserves_reply_bytes_for_known_and_unknown_sends() {
    let mut rig = Rig::start("send-status-alias").await;
    rig.script.push(&[Step::Text("done")]);
    rig.send("known", "hi", None).await;
    rig.wait_for_finished(1).await;

    for (params, expected_type) in [
        (
            serde_json::json!({"send_id": "known"}),
            subc_protocol::FrameType::Response,
        ),
        (
            serde_json::json!({"send_id": "absent"}),
            subc_protocol::FrameType::Error,
        ),
        (
            serde_json::json!({"send_id": "known", "typo": true}),
            subc_protocol::FrameType::Error,
        ),
    ] {
        let legacy = rig
            .request(
                7,
                serde_json::json!({"method": "send.status", "params": params}),
            )
            .await;
        let alias = rig
            .request(
                7,
                serde_json::json!({"method": "session.send_status", "params": params}),
            )
            .await;
        assert_eq!(legacy.header.ty, expected_type, "{params}");
        assert_eq!(alias.header.ty, legacy.header.ty, "{params}");
        assert_eq!(alias.body, legacy.body, "{params}");
        if params["send_id"] == "absent" {
            pin_resend(&legacy, "send_status.unknown_send.json", "");
        }
    }
    rig.finish().await;
}

#[tokio::test]
async fn send_status_pending_answers_resend_bytes_after_restart() {
    let mut rig = Rig::start_with_idle_ttl("send-status-pending", IDLE_TTL).await;
    rig.send("first", "hi", None).await;
    rig.wait_for_finished(1).await;
    let extra = serde_json::json!({"delivery": ["steer"]});
    let pending = rig.send_with("waiting", "wait", None, extra.clone()).await;
    let provisional = provisional_run_id(&pending);
    rig.wait_closed().await;
    rig = rig.restart().await;
    let reply = rig
        .request(
            7,
            serde_json::json!({"method": "send.status", "params": {"send_id": "waiting"}}),
        )
        .await;
    pin_resend(&reply, "send_status.pending.json", &provisional);
    assert_eq!(reply.body, pending.body);
    assert_eq!(rig.registry().slot_counts().open, 0);
    let resend = rig.send_with("waiting", "wait", None, extra).await;
    assert_eq!(reply.body, resend.body);
    rig.finish().await;
}
