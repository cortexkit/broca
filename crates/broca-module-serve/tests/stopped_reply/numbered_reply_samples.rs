use super::samples::{
    announced_part, compare_or_record, delta_part, reads, request, PartKey, Samples, Subscription,
    TextParts,
};
use super::{
    enable_entries, finished_events, plan_send_extra, text_block, text_delta_event,
    tool_arg_delta_event, tool_block, FinishReason, Record, Rig, Value,
};
use serde_json::json;
use std::collections::BTreeSet;

/// The set and the first reply as it's shown. A new chat is cleaned by the rule that its version
/// writes: rule 6 keeps a section sign of the text, and the one before it took every sign away.
fn expectation() -> (&'static str, &'static str) {
    if broca_session_loop::compaction::writes_reply_cleaning_6() {
        (
            "numbered-reply-v2",
            "The entry doesn't exist yet, see and section §12.5.",
        )
    } else {
        (
            "numbered-reply-v1",
            "The entry doesn't exist yet, see  and section 12.5.",
        )
    }
}
const FIRST: [&str; 5] = [
    "§574",
    "81§ The entry",
    " doesn't exist yet, see §",
    "3§ and section §12",
    ".5.",
];
const PREFIX: &str = "The entry doesn't exist yet, see";
const ONLY_NUMBER: &str = "§57482§";
const LAST: &str = "Done.";
fn script_turn(rig: &Rig) -> tokio::sync::oneshot::Sender<()> {
    let (release, pause) = tokio::sync::oneshot::channel();
    *rig.script.pause_next_stream_before.lock().unwrap() = Some((3, pause));
    *rig.script.block_order.lock().unwrap() = true;
    *rig.script.media_frozen.lock().unwrap() = Some(
        broca_provider::families::anthropic_apikey_frozen_config("example-model"),
    );
    let args = json!({"entry":"Moonberry"});
    let (id, name) = ("check-moonberry", "work");
    let mut first: Vec<_> = FIRST.iter().map(|text| text_delta_event(text, 0)).collect();
    first.push(tool_arg_delta_event(id, &args.to_string(), 1));
    first.extend(finished_events(
        vec![text_block(&FIRST.concat()), tool_block(id, name, args)],
        FinishReason::ToolCalls,
    ));
    let mut second = vec![text_delta_event("§574", 0), text_delta_event("82§", 0)];
    second.extend(finished_events(
        vec![text_block(ONLY_NUMBER)],
        FinishReason::Stop,
    ));
    rig.script
        .normalized_steps
        .lock()
        .unwrap()
        .extend([first, second]);
    rig.script
        .push(&[super::Step::Stream(vec![text_block(LAST)])]);
    rig.script.hold_tool(true);
    release
}

fn read_texts(read: &Value) -> Vec<(PartKey, String)> {
    let mut parts = Vec::new();
    for row in read["messages"].as_array().unwrap() {
        let message = &row["message"];
        if message["role"] != "assistant" {
            continue;
        }
        let mid = row["mid"].as_str().unwrap();
        for (index, block) in message["content"].as_array().unwrap().iter().enumerate() {
            if block["type"] == "text" {
                parts.push((
                    (mid.to_owned(), index),
                    block["text"].as_str().unwrap().to_owned(),
                ));
            }
        }
    }
    parts
}

fn assert_subscription(sub: &Subscription, expected: &TextParts, only_number: &PartKey) {
    let mut parts = TextParts::new();
    let mut announcements = BTreeSet::new();
    let mut saw_text = false;
    let mut originals = Vec::new();
    // What the live words must never show: a message's number, or by the older rule any sign.
    let removed = if broca_session_loop::compaction::writes_reply_cleaning_6() {
        "§574"
    } else {
        "§"
    };
    for frame in sub.frames() {
        let event = &frame["event"];
        if frame["kind"] == "display" {
            assert!(
                !event.to_string().contains(removed),
                "{}: {frame}",
                sub.name
            );
        }
        if frame["unit"]["type"] == "assistant_message" {
            for block in frame["unit"]["message"]["content"].as_array().unwrap() {
                if block["type"] == "text" {
                    originals.push(block["text"].as_str().unwrap().to_owned());
                }
            }
        }
        match event["type"].as_str() {
            Some("display_reset") => {
                assert!(!saw_text, "{} reset after a text delta: {frame}", sub.name);
                parts.clear();
                announcements.clear();
            }
            Some("block_started") if event["kind"] == "text" => {
                assert!(sub.ordered, "plain subscriber got an announcement: {frame}");
                assert!(
                    announcements.insert(announced_part(event)),
                    "duplicate announcement: {frame}"
                );
            }
            Some("text_delta") => {
                saw_text = true;
                let key = delta_part(event);
                assert_ne!(
                    &key, only_number,
                    "{} got a delta for the number-only block: {frame}",
                    sub.name
                );
                if sub.ordered {
                    assert!(
                        announcements.contains(&key),
                        "unannounced text delta: {frame}"
                    );
                }
                parts
                    .entry(key)
                    .or_default()
                    .push_str(event["delta"].as_str().unwrap());
            }
            _ => {}
        }
    }
    if sub.ordered {
        assert!(
            announcements.contains(only_number),
            "{} didn't announce the number-only text block",
            sub.name
        );
    }
    // An empty text part should match session.read without receiving a text delta.
    parts.entry(only_number.clone()).or_default();
    assert_eq!(
        &parts, expected,
        "{}: snapshot and deltas must equal session.read",
        sub.name
    );
    assert_eq!(
        originals,
        [FIRST.concat(), ONLY_NUMBER.into(), LAST.into()],
        "{}: raw assistant controls",
        sub.name
    );
}

/// A listener hears of a message that joined the running turn before the first words of the reply
/// to it, so an app never shows the reply above the message.
fn assert_told_before_its_reply(sub: &Subscription, message: &str, reply: &str) {
    let position = |kind: &str, event: Option<&str>, mid: &str| {
        sub.frames().position(|frame| {
            frame["kind"] == kind
                && frame["event"]["mid"] == mid
                && event.is_none_or(|event| frame["event"]["type"] == event)
        })
    };
    let told = position("control", Some("message_finished"), message).unwrap();
    let words = position("display", None, reply).unwrap();
    assert!(
        told < words,
        "{}: told at {told}, words at {words}",
        sub.name
    );
}

#[tokio::test]
async fn numbered_reply_samples() {
    let (set, clean_first) = expectation();
    let mut rig = Rig::start(set).await;
    enable_entries(&rig);
    let mut samples = Samples::new();
    let mut ordered = Subscription::open(&mut rig, &mut samples, "ordered", 8).await;
    let mut plain = Subscription::open(&mut rig, &mut samples, "plain", 9).await;
    for sub in [&mut ordered, &mut plain] {
        sub.until(&mut rig, "display_reset", |_| true).await;
    }

    let release = script_turn(&rig);
    let mut params = plan_send_extra();
    params["send_id"] = "look-up-moonberry".into();
    params["prompt"] = "Check whether the Moonberry entry exists.".into();
    params["model"] = json!({"provider":"fake","model":"fake"});
    let sent = request(
        &mut rig,
        &mut samples,
        "session.send.open",
        json!({"method":"session.send","params":params}),
    )
    .await;
    let run_id = sent["run_id"].as_str().unwrap();
    ordered.until_text_ends_with(&mut rig, PREFIX).await;

    let mut late = Subscription::open(&mut rig, &mut samples, "late", 10).await;
    late.until(&mut rig, "display_reset", |_| true).await;
    late.until_text_ends_with(&mut rig, PREFIX).await;
    release.send(()).unwrap();

    ordered
        .until(&mut rig, "tool_started", |e| {
            e["tool_call_id"] == "check-moonberry"
        })
        .await;
    // The second reply has no tool call. A steer while it is still streaming keeps the same run
    // going for the final reply rather than ending the run and starting a second one.
    rig.script.hold_stream(true);
    rig.script.hold_tool(false);
    ordered
        .until(&mut rig, "block_started", |e| e["kind"] == "text")
        .await;
    let steered = request(&mut rig, &mut samples, "session.send.steer", json!({"method":"session.send","params":{
        "send_id":"brief-confirmation","prompt":"Please finish with a short confirmation.","delivery":"steer"
    }})).await;
    assert_eq!(steered["run_id"], run_id);
    rig.script.hold_stream(false);

    for sub in [&mut ordered, &mut plain, &mut late] {
        sub.until(&mut rig, "run_finished", |e| e["reason"] == "completed")
            .await;
    }
    rig.wait_idle().await;
    let (read, head) = reads(&mut rig, &mut samples, "turn-ended").await;
    let texts = read_texts(&read);
    assert_eq!(texts.len(), 3, "expected one text part per reply: {read}");
    assert_eq!(texts[0].1, clean_first, "{read}");
    assert_eq!(texts[1].1, "", "{read}");
    assert_eq!(texts[2].1, LAST, "{read}");
    let expected = texts.iter().cloned().collect();
    let joined = read["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["message"]["role"] == "user")
        .nth(1)
        .unwrap();
    for sub in [ordered, plain, late] {
        assert_subscription(&sub, &expected, &texts[1].0);
        assert_told_before_its_reply(&sub, joined["mid"].as_str().unwrap(), &texts[2].0 .0);
        sub.save(&mut samples);
    }
    let ((first_mid, _), _) = &texts[0];
    assert!(
        rig.records().await.iter().any(
            |r| matches!(r, Record::EntryFacts(f) if f.render_tags && f.mid.as_str() == first_mid)
        ),
        "the model's parts were not numbered"
    );
    let mut rig = rig.restart().await;
    let (reopened, _) = reads(&mut rig, &mut samples, "after-restart").await;
    assert_eq!(read_texts(&reopened), texts, "reading the reopened chat");
    rig.finish().await;

    compare_or_record(
        set,
        "BROCA_RECORD_NUMBERED_REPLY",
        "run-sid-exampleMoonberry1",
        samples,
        run_id,
        head["incarnation"].as_str().unwrap(),
    );
}
