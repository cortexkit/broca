//! The end-of-turn word of the plan that each reply was written under, through the serve loop. While
//! `role.describe` doesn't declare `turn_end_stamp`, clients must see none of it.

use super::*;
use broca_protocol::TURN_END_STAMP_SERVED;

fn worded(tools: &[&str], text: &str, method: Option<&str>, word: Option<&str>) -> Value {
    let mut plan = planned(tools, text, method);
    if let Some(word) = word {
        plan["turn_end_word"] = json!(word);
    }
    plan
}

/// `value`, where this build serves it.
fn served(value: Value) -> Option<Value> {
    TURN_END_STAMP_SERVED.then_some(value)
}

/// What `session.head` says of the plan in force.
async fn in_force(rig: &mut Rig) -> Option<Value> {
    let head = result(&call(rig, "session.head", json!({})).await);
    head.get("plan_reply").cloned()
}

/// The words of the three replies, in order: a word, a plan without one, and another word.
fn words() -> [Value; 3] {
    [json!("sent"), Value::Null, json!("done")]
}

#[tokio::test]
async fn a_word_changes_between_two_steps_and_earlier_replies_keep_theirs() {
    round(false).await;
}

#[tokio::test]
async fn a_word_changes_across_a_restart_and_earlier_replies_keep_theirs() {
    round(true).await;
}

/// One run of three steps, each under a plan that says something else about replies. With `restart`
/// the runner stops while the third plan waits, and the next process applies it.
async fn round(restart: bool) {
    let mut rig = Rig::start(if restart {
        "turn-end-stamp-restart"
    } else {
        "turn-end-stamp-live"
    })
    .await;
    let _diagnostics = rig.failure_diagnostics();
    rig.registry()
        .set_plan_admitter(Arc::new(FixtureAdmitter(Admitter::default())));
    mounted(&mut rig).await;
    assert_eq!(in_force(&mut rig).await, None, "nothing is written yet");
    rig.script.hold_tool(true);
    let last = "Third words.";
    rig.script.push(&[
        text_and_tool("First words.", "word-tool-1"),
        text_and_tool("Second words.", "word-tool-2"),
        Step::Stream(vec![broca_protocol::ContentBlock::Text {
            text: last.into(),
        }]),
    ]);
    let corr = live(&mut rig).await;
    let first = worded(
        &["spare", "work"],
        "Use the tool.",
        Some("say"),
        Some("sent"),
    );
    let sent = call(
        &mut rig,
        "session.send",
        json!({
            "send_id":"words", "prompt":"hello", "on_restart":"resume",
            "model":{"provider":"fake","model":"fake"}, "plan":first
        }),
    )
    .await;
    assert_eq!(sent.header.ty, FrameType::Response, "{sent:?}");
    rig.wait_entered().await;
    let say = served(json!({"reply_method": "say", "turn_end_word": "sent"}));
    assert_eq!(in_force(&mut rig).await, say);
    let second = worded(&["work"], "Answer in plain text.", Some("text"), None);
    accept(&mut rig, 1, second).await;
    assert_eq!(in_force(&mut rig).await, say, "the newer plan still waits");

    // The second model is held before its reply, so this head is read before any message has the
    // stamp of the second plan.
    rig.script.hold_model(true);
    rig.script.hold_tool(false);
    rig.wait_entered().await;
    let text = served(json!({"reply_method": "text", "turn_end_word": null}));
    assert_eq!(in_force(&mut rig).await, text);
    rig.script.hold_tool(true);
    rig.script.hold_model(false);
    rig.wait_entered().await;
    let third = worded(&[], "End with another word.", Some("text"), Some("done"));
    accept(&mut rig, 2, third).await;
    assert_eq!(in_force(&mut rig).await, text);

    if restart {
        rig = rig.restart_at_tool_boundary().await;
        mounted(&mut rig).await;
        rig.script.push(&[Step::Text(last)]);
        rig.registry().enable_restart_resumes();
        rig.wait_idle().await;
        let records = rig.wait_for_finished(1).await;
        let resumed = |record: &Record| matches!(record, Record::Resumed(_));
        assert!(records.iter().any(resumed));
    } else {
        rig.script.hold_tool(false);
        let live = frames(&through_end(&mut rig, corr).await);
        rig.wait_idle().await;
        told_in_time(&live);
        // Only live events carry text deltas, so check the change precedes the first words here.
        for (marker, word) in [("Second words", &words()[1]), ("Third words", &words()[2])] {
            let shown = |frame: &Value| {
                let delta = frame["event"]["delta"].as_str();
                delta.is_some_and(|delta| delta.contains(marker))
            };
            let shown = live.iter().position(shown).unwrap();
            let change = live.iter().position(|frame| is_change_to(frame, word));
            assert_eq!(change.is_some(), TURN_END_STAMP_SERVED);
            assert!(change.is_none_or(|change| change < shown), "{marker}");
        }
    }
    let replay = rig.subscribe_open(8, json!({"from":"start"})).await;
    told_in_time(&frames(&through_end(&mut rig, replay).await));
    let done = served(json!({"reply_method": "text", "turn_end_word": "done"}));
    assert_eq!(in_force(&mut rig).await, done);
    every_reply_keeps_its_word(&mut rig).await;
    rig.finish().await;
}

fn is_change_to(frame: &Value, word: &Value) -> bool {
    frame["event"]["type"] == "turn_end_word_changed"
        && frame["event"].get("turn_end_word") == Some(word)
}

/// The run's start names its plan's word. Each change is one event, after the step before it and
/// before the start of the step that is written under it.
fn told_in_time(frames: &[Value]) {
    let start = frames
        .iter()
        .find(|frame| frame["event"]["type"] == "run_started")
        .unwrap();
    assert_eq!(
        start["event"].get("turn_end_word").cloned(),
        served(json!("sent"))
    );
    let at = |step: u64, event: &str| {
        let found =
            |frame: &Value| frame["event"]["type"] == event && frame["unit"]["step_id"] == step;
        frames.iter().position(found)
    };
    let changes: Vec<_> = frames
        .iter()
        .enumerate()
        .filter(|(_, frame)| frame["event"]["type"] == "turn_end_word_changed")
        .collect();
    assert_eq!(changes.len(), if TURN_END_STAMP_SERVED { 2 } else { 0 });
    for ((place, change), step) in changes.into_iter().zip(2u64..) {
        assert_eq!(change["kind"], "control");
        assert!(
            is_change_to(change, &words()[step as usize - 1]),
            "{change}"
        );
        assert!(place < at(step, "message_started").unwrap());
        let before = at(step - 1, "message_started").unwrap();
        assert!(before < place);
    }
}

/// The rows of `messages` that say something of a word: each reply its own, and no other row.
fn stamps_of<'a>(messages: impl Iterator<Item = &'a Value>) -> Vec<Option<Value>> {
    let mut stamps = Vec::new();
    for row in messages {
        let word = row.get("turn_end_word").cloned();
        if row["role"] == "assistant" {
            stamps.push(word);
        } else {
            assert_eq!(word, None, "{row}");
        }
    }
    stamps
}

async fn every_reply_keeps_its_word(rig: &mut Rig) {
    let known = words().map(Some).to_vec();
    let expected = words().map(served).to_vec();
    let display = result(&call(rig, "session.history", json!({"form":"display"})).await);
    let rows = display["messages"].as_array().unwrap().iter();
    assert_eq!(stamps_of(rows.map(|entry| &entry["row"])), expected);
    let raw = result(&call(rig, "session.history", json!({"form":"raw"})).await);
    let raw = raw["messages"].as_array().unwrap().iter();
    assert_eq!(stamps_of(raw), [None, None, None]);

    // The stamps are stored in every build, also in one that doesn't serve them.
    let records = rig.records().await;
    let stored: Vec<_> = records
        .iter()
        .filter_map(|record| match record {
            Record::EntryFacts(facts) => facts.reply().turn_end_word,
            _ => None,
        })
        .map(|stamp| Some(json!(stamp)))
        .collect();
    assert_eq!(stored, known);

    let plain = call(rig, "session.read", json!({})).await;
    let disabled = call(rig, "session.read", json!({"include_turn_end_word":false})).await;
    assert_eq!(disabled.body, plain.body);
    let asked = call(rig, "session.read", json!({"include_turn_end_word":true})).await;
    if !TURN_END_STAMP_SERVED {
        let error: Value = serde_json::from_slice(&asked.body).unwrap();
        assert_eq!(asked.header.ty, FrameType::Error, "{error}");
        assert_eq!(error["code"], "invalid_params");
        assert_eq!(error["detail"]["field"], "include_turn_end_word");
        return;
    }
    let page = result(&asked);
    assert_eq!(
        stamps_of(page["messages"].as_array().unwrap().iter()),
        known
    );
    // The opt-in adds these members and changes no other byte.
    let mut restored = String::from_utf8(asked.body.clone()).unwrap();
    for word in words() {
        let member = format!(",\"turn_end_word\":{word}");
        assert_eq!(restored.matches(&member).count(), 1);
        restored = restored.replace(&member, "");
    }
    assert_eq!(restored.as_bytes(), plain.body);
}
