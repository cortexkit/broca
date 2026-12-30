use super::samples::{
    compare_or_record, read_with_display_facts, reads, request, Samples, Subscription,
};
use super::{
    finished_events, text_block, text_delta_event, tool_arg_delta_event, tool_block, work_tool,
    FinishReason, Rig, Value,
};
use serde_json::json;
use tokio::sync::oneshot;

const SET: &str = "joined-message-v1";
const TOOL_CALL: &str = "count-boxes";
const TOOL_RESULT: &str = "12";
const STEER_ID: &str = "give-only-the-count";
const STEER: &str = "Just give me the count, please.";
const FIRST_WORDS: &str = "I'll count them.";
const PREFIX: &str = "The count";
const TAIL: &str = " is 12.";
const REPLY: &str = "The count is 12.";

fn script_turn(rig: &Rig) {
    *rig.script.block_order.lock().unwrap() = true;
    rig.script.hold_tool(true);
    rig.script.tool_results.lock().unwrap().insert(
        TOOL_CALL.into(),
        super::DispatchResult::Completed(
            super::ToolResult {
                tool_call_id: super::ToolCallId(TOOL_CALL.into()),
                output: super::ToolOutput::Text {
                    text: TOOL_RESULT.into(),
                },
                cut: None,
                provider_error_code: None,
                refused: false,
                is_error: false,
            }
            .into(),
        ),
    );
    let args = json!({"command":"count boxes"});
    let mut first = vec![
        text_delta_event(FIRST_WORDS, 0),
        tool_arg_delta_event(TOOL_CALL, &args.to_string(), 1),
    ];
    first.extend(finished_events(
        vec![text_block(FIRST_WORDS), tool_block(TOOL_CALL, "work", args)],
        FinishReason::ToolCalls,
    ));
    let mut second: Vec<_> = ["The", " count", " is", " 12."]
        .map(|text| text_delta_event(text, 0))
        .into();
    second.extend(finished_events(vec![text_block(REPLY)], FinishReason::Stop));
    rig.script
        .normalized_steps
        .lock()
        .unwrap()
        .extend([first, second]);
}

async fn send_status(rig: &mut Rig, samples: &mut Samples, phase: &str) -> Value {
    request(
        rig,
        samples,
        &format!("session.send_status.{phase}"),
        json!({
            "method":"session.send_status", "params":{"send_id":STEER_ID}
        }),
    )
    .await
}

fn assert_order(sub: &Subscription, joined_mid: &str, reply_mid: &str) {
    let frames: Vec<_> = sub.frames().collect();
    let position = |predicate: &dyn Fn(&Value) -> bool, what| {
        frames
            .iter()
            .position(predicate)
            .unwrap_or_else(|| panic!("{} missing {what}: {frames:?}", sub.name))
    };
    let boundary = |kind| {
        position(
            &|frame| {
                frame["kind"] == "control"
                    && frame["event"]["type"] == kind
                    && frame["event"]["mid"] == joined_mid
            },
            kind,
        )
    };
    let tool = position(
        &|frame| {
            frame["kind"] == "control"
                && frame["event"]["type"] == "tool_finished"
                && frame["event"]["tool_call_id"] == TOOL_CALL
        },
        "tool_finished",
    );
    let start = boundary("message_started");
    let finish = boundary("message_finished");
    let reply = position(
        &|frame| frame["kind"] == "display" && frame["event"]["mid"] == reply_mid,
        "reply display",
    );
    assert!(tool < start && start < finish && finish < reply,
        "{}: tool finished at {tool}, joined message at {start}–{finish}, first reply display at {reply}", sub.name);
}

fn text_row<'a>(page: &'a Value, role: &str, text: &str) -> &'a Value {
    page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["message"]["role"] == role && row["message"]["content"][0]["text"] == text)
        .unwrap_or_else(|| panic!("session.read missing {role} message {text:?}: {page}"))
}

fn assert_late(sub: &Subscription, joined_mid: &str, reply_mid: &str) {
    let mut boundaries = Vec::new();
    let mut words = String::new();
    for frame in sub.frames() {
        let event = &frame["event"];
        if event["mid"] == joined_mid || frame["unit"]["mid"] == joined_mid {
            assert_eq!(frame["kind"], "control", "{frame}");
            assert!(
                words.is_empty(),
                "late listener got a joined boundary after reply text: {frame}"
            );
            boundaries.push(event["type"].as_str().unwrap().to_owned());
        }
        if event["type"] == "text_delta" {
            assert_eq!(
                event["mid"], reply_mid,
                "late listener got earlier text: {frame}"
            );
            words.push_str(event["delta"].as_str().unwrap());
        }
    }
    assert_eq!(
        boundaries,
        ["message_started", "message_finished"],
        "late listener must see one replay of the joined message's boundaries"
    );
    assert_eq!(
        words, REPLY,
        "late listener must see the whole reply exactly once"
    );
}

#[tokio::test]
async fn joined_message_samples() {
    let mut rig = Rig::start(SET).await;
    let diagnostics = rig.failure_diagnostics();
    let mut samples = Samples::new();
    let mut ordered = Subscription::open(&mut rig, &mut samples, "ordered", 8).await;
    let mut plain = Subscription::open(&mut rig, &mut samples, "plain", 9).await;
    for sub in [&mut ordered, &mut plain] {
        sub.until(&mut rig, "display_reset", |_| true).await;
    }

    script_turn(&rig);
    // Completing a step can reset its display buffer. Keep the stream open until both
    // listeners have seen the text and command arguments, even if they are slow to read.
    rig.script.hold_stream(true);
    let sent = request(
        &mut rig,
        &mut samples,
        "session.send.open",
        json!({
            "method":"session.send", "params":{
                "send_id":"count-the-boxes", "prompt":"Run a command to count the boxes.",
                "model":{"provider":"fake","model":"fake"}, "tools":[work_tool()]
            }
        }),
    )
    .await;
    let run_id = sent["run_id"].as_str().unwrap();
    for sub in [&mut ordered, &mut plain] {
        sub.until_text_ends_with(&mut rig, FIRST_WORDS).await;
        sub.until(&mut rig, "tool_input_delta", |event| {
            event["tool_call_id"] == TOOL_CALL
        })
        .await;
    }
    rig.script.hold_stream(false);
    for sub in [&mut ordered, &mut plain] {
        sub.until(&mut rig, "tool_started", |event| {
            event["tool_call_id"] == TOOL_CALL
        })
        .await;
    }

    let steer = request(&mut rig, &mut samples, "session.send.steer", json!({
        "method":"session.send", "params":{
            "send_id":STEER_ID, "client_message_id":"chat-message-2", "prompt":STEER, "delivery":"steer"
        }
    })).await;
    assert_eq!(
        steer["run_id"], run_id,
        "the steer joins the same turn: {steer}"
    );
    let waiting = send_status(&mut rig, &mut samples, "waiting").await;
    assert_eq!(waiting["state"], "active", "{waiting}");
    assert_eq!(waiting["run_id"], run_id, "{waiting}");
    assert!(
        waiting.get("delivered").is_none(),
        "the tool is still held: {waiting}"
    );

    let (release, pause) = oneshot::channel();
    *rig.script.pause_next_stream_before.lock().unwrap() = Some((2, pause));
    rig.script.hold_stream(true);
    rig.script.hold_tool(false);
    let reply_mid = ordered.until_text_ends_with(&mut rig, PREFIX).await;
    assert_eq!(
        plain.until_text_ends_with(&mut rig, PREFIX).await,
        reply_mid
    );
    {
        let prompts = rig.script.prompts.lock().unwrap();
        assert_eq!(prompts.len(), 2);
        let prompt = serde_json::to_value(&prompts[1]).unwrap();
        let messages = prompt.as_array().unwrap();
        let [.., tool, steer] = messages.as_slice() else {
            panic!("expected a tool result and steer: {prompt}")
        };
        assert_eq!(tool["role"], "tool", "{prompt}");
        assert_eq!(
            tool["content"][0]["output"]["text"], TOOL_RESULT,
            "{prompt}"
        );
        assert_eq!(steer["role"], "user", "{prompt}");
        assert_eq!(steer["content"][0]["text"], STEER, "{prompt}");
    }

    let started = send_status(&mut rig, &mut samples, "step-started").await;
    let held = read_with_display_facts(&mut rig, &mut samples, "reply-held").await;
    let joined = text_row(&held, "user", STEER);
    let joined_mid = joined["mid"].as_str().unwrap();
    let joined_ordinal = joined["ordinal"].as_u64().unwrap();
    assert!(
        !held["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["mid"] == reply_mid),
        "the held reply must not be a saved message yet: {held}"
    );
    for sub in [&ordered, &plain] {
        assert_order(sub, joined_mid, &reply_mid);
    }
    assert_eq!(started["state"], "active", "{started}");
    assert_eq!(started["run_id"], run_id, "{started}");
    assert_eq!(
        started["delivered"],
        json!({"as":"step", "ref":joined_mid}),
        "{started}"
    );

    let mut late = Subscription::open(&mut rig, &mut samples, "late", 10).await;
    late.until(&mut rig, "display_reset", |_| true).await;
    assert_eq!(late.until_text_ends_with(&mut rig, PREFIX).await, reply_mid);
    release.send(()).unwrap();

    for sub in [&mut ordered, &mut plain, &mut late] {
        assert_eq!(sub.until_text_ends_with(&mut rig, TAIL).await, reply_mid);
    }
    rig.script.hold_stream(false);
    for sub in [&mut ordered, &mut plain, &mut late] {
        sub.until(&mut rig, "run_finished", |e| {
            e["reason"] == "completed" && e["run_id"] == run_id
        })
        .await;
    }
    assert_late(&late, joined_mid, &reply_mid);
    for sub in [ordered, plain, late] {
        sub.save(&mut samples);
    }

    let (read, head) = reads(&mut rig, &mut samples, "turn-ended").await;
    let joined = text_row(&read, "user", STEER);
    assert_eq!(joined["mid"], joined_mid, "{read}");
    assert_eq!(joined["ordinal"], joined_ordinal, "{read}");
    let reply = text_row(&read, "assistant", REPLY);
    assert_eq!(reply["mid"], reply_mid, "{read}");
    assert!(
        joined_ordinal < reply["ordinal"].as_u64().unwrap(),
        "joined message must precede the reply: {read}"
    );

    drop(diagnostics);
    let mut rig = rig.restart().await;
    let (reopened, _) = reads(&mut rig, &mut samples, "after-restart").await;
    assert_eq!(
        reopened["messages"], read["messages"],
        "reading the reopened chat"
    );
    rig.finish().await;

    compare_or_record(
        SET,
        "BROCA_RECORD_JOINED_MESSAGE",
        "run-sid-exampleCountBoxes1",
        samples,
        run_id,
        head["incarnation"].as_str().unwrap(),
    );
}
