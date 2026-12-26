use super::{
    enable_entries, finished_events, plan_send_extra, result, text_block, text_delta_event,
    tool_arg_delta_event, tool_block, FinishReason, FrameType, Record, Rig, Value,
};
use crate::delivery_rig::normalize_snapshot_bytes;
use serde_json::{json, value::RawValue};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::{fs, path::Path};

const SET: &str = "numbered-reply-v1";
const FIRST: [&str; 5] = [
    "§574",
    "81§ The entry",
    " doesn't exist yet, see §",
    "3§ and section §12",
    ".5.",
];
const PREFIX: &str = "The entry doesn't exist yet, see";
const CLEAN_FIRST: &str = "The entry doesn't exist yet, see  and section 12.5.";
const ONLY_NUMBER: &str = "§57482§";
const LAST: &str = "Done.";
const CLOCK: u64 = 1_800_000_000_000;

type Samples = BTreeMap<String, Vec<u8>>;
type PartKey = (String, usize);
type TextParts = BTreeMap<PartKey, String>;

fn delta_part(event: &Value) -> PartKey {
    (
        event["mid"].as_str().unwrap().to_owned(),
        event["part"].as_str().unwrap().parse().unwrap(),
    )
}

fn announced_part(event: &Value) -> PartKey {
    (
        event["mid"].as_str().unwrap().to_owned(),
        usize::try_from(event["order"].as_u64().unwrap()).unwrap(),
    )
}

struct Subscription {
    name: &'static str,
    corr: u64,
    ordered: bool,
    bytes: Vec<u8>,
}

impl Subscription {
    async fn open(rig: &mut Rig, samples: &mut Samples, name: &'static str, channel: u16) -> Self {
        rig.bind(channel).await;
        let ordered = name != "plain";
        let mut params = json!({"from":"live"});
        if ordered {
            params["block_order"] = true.into();
        }
        let request = json!({"method":"session.subscribe","params":params});
        let corr = rig.request_open(channel, request.clone()).await;
        samples.insert(
            format!("{name}.session.subscribe.request.json"),
            serde_json::to_vec(&request).unwrap(),
        );
        Self {
            name,
            corr,
            ordered,
            bytes: Vec::new(),
        }
    }

    async fn until(
        &mut self,
        rig: &mut Rig,
        kind: &str,
        mut predicate: impl FnMut(&Value) -> bool,
    ) {
        tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
            loop {
                let frame = rig.reply_to(self.corr).await;
                assert_eq!(frame.header.ty, FrameType::StreamData, "{frame:?}");
                let data: Value = serde_json::from_slice(&frame.body).unwrap();
                self.bytes.extend_from_slice(&frame.body);
                self.bytes.push(b'\n');
                if data["event"]["type"] == kind && predicate(&data["event"]) {
                    break;
                }
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "{} subscriber did not see {kind}:\n{}",
                self.name,
                String::from_utf8_lossy(&self.bytes)
            )
        });
    }

    async fn until_text_ends_with(&mut self, rig: &mut Rig, suffix: &str) {
        let mut parts = TextParts::new();
        self.until(rig, "text_delta", |event| {
            let words = parts.entry(delta_part(event)).or_default();
            words.push_str(event["delta"].as_str().unwrap());
            words.ends_with(suffix)
        })
        .await;
    }

    fn frames(&self) -> impl Iterator<Item = Value> + '_ {
        std::str::from_utf8(&self.bytes)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
    }

    fn save(self, samples: &mut Samples) {
        samples.insert(
            format!("{}.session.subscribe.frames.jsonl", self.name),
            self.bytes,
        );
    }
}

async fn request(rig: &mut Rig, samples: &mut Samples, name: &str, body: Value) -> Value {
    let response = rig.request(7, body.clone()).await;
    assert_eq!(
        response.header.ty,
        FrameType::Response,
        "{name}: {response:?}"
    );
    let result = result(&response);
    samples.insert(
        format!("{name}.request.json"),
        serde_json::to_vec(&body).unwrap(),
    );
    samples.insert(format!("{name}.reply.json"), response.body);
    result
}

async fn reads(rig: &mut Rig, samples: &mut Samples, phase: &str) -> (Value, Value) {
    let mut read = Value::Null;
    let mut head = Value::Null;
    for (method, params) in [
        (
            "session.read",
            json!({"from_ordinal":1,"include_display_facts":true}),
        ),
        ("session.history", json!({"form":"display","limit":50})),
        ("session.head", json!({})),
    ] {
        let reply = request(
            rig,
            samples,
            &format!("{method}.{phase}"),
            json!({"method":method,"params":params}),
        )
        .await;
        match method {
            "session.read" => read = reply,
            "session.head" => head = reply,
            _ => {}
        }
    }
    (read, head)
}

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
    for frame in sub.frames() {
        let event = &frame["event"];
        if frame["kind"] == "display" {
            assert!(!event.to_string().contains('§'), "{}: {frame}", sub.name);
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
    let mut rig = Rig::start(SET).await;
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
    assert_eq!(texts[0].1, CLEAN_FIRST, "{read}");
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

    compare_or_record(samples, run_id, head["incarnation"].as_str().unwrap());
}

fn control_without_seq(line: &str) -> String {
    let fields: BTreeMap<&str, &RawValue> = serde_json::from_str(line).unwrap();
    let seq = fields["seq"].get();
    let at = seq.as_ptr() as usize - line.as_ptr() as usize;
    let before = line[..at].strip_suffix(r#""seq":"#).unwrap();
    let after = &line[at + seq.len()..];
    // Drop just the envelope field and its comma, without reserializing the control frame.
    if let Some(before) = before.strip_suffix(',') {
        [before, after].concat()
    } else {
        assert_eq!(before, "{");
        [before, after.strip_prefix(',').unwrap()].concat()
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
struct DisplayPart {
    key: PartKey,
    announcement: Option<Value>,
    delta_fields: Option<Value>,
    joined: String,
}

fn subscription_contents(body: &str) -> (Vec<String>, Vec<DisplayPart>) {
    let mut controls = Vec::new();
    let mut parts: Vec<DisplayPart> = Vec::new();
    for line in body.lines() {
        let frame: Value = serde_json::from_str(line).unwrap();
        match frame["kind"].as_str() {
            Some("control") => {
                controls.push(control_without_seq(line));
                continue;
            }
            Some("display") => {}
            _ => panic!("unexpected subscription frame: {line}"),
        }
        let mut event = frame["event"].clone();
        let (key, announcement) = match event["type"].as_str() {
            Some("block_started") => (announced_part(&event), true),
            Some("text_delta" | "tool_input_delta") => (delta_part(&event), false),
            Some("display_reset") => continue,
            _ => panic!("unexpected display frame: {line}"),
        };
        let index = parts.iter().position(|part| part.key == key);
        let part = match index {
            Some(index) => &mut parts[index],
            None => {
                parts.push(DisplayPart {
                    key,
                    ..DisplayPart::default()
                });
                parts.last_mut().unwrap()
            }
        };
        if announcement {
            assert!(
                part.delta_fields.is_none(),
                "announcement followed a delta: {line}"
            );
            assert!(
                part.announcement.replace(event).is_none(),
                "duplicate announcement: {line}"
            );
        } else {
            let delta = event.as_object_mut().unwrap().remove("delta").unwrap();
            assert_eq!(
                part.delta_fields.get_or_insert_with(|| event.clone()),
                &event,
                "delta fields changed: {line}"
            );
            part.joined.push_str(delta.as_str().unwrap());
        }
    }
    (controls, parts)
}

fn compare_sample(name: &str, body: &str, saved: &str) {
    if name.ends_with(".frames.jsonl") {
        let (controls, parts) = subscription_contents(body);
        let (saved_controls, saved_parts) = subscription_contents(saved);
        assert_eq!(controls, saved_controls, "{name}: control frames");
        assert_eq!(parts, saved_parts, "{name}: display parts");
    } else {
        assert_eq!(body, saved, "{name}");
    }
}

#[test]
fn stream_comparison_ignores_framing_but_keeps_control_bytes_and_part_order() {
    let start = r#"{"kind":"control","unit":{"type":"run_started","seq":10},"seq":1}"#;
    let end = r#"{"kind":"control","unit":{"type":"run_finished"},"seq":8}"#;
    let announced = r#"{"kind":"display","event":{"type":"block_started","mid":"m","order":0,"kind":"text"},"seq":2}"#;
    let empty = r#"{"kind":"display","event":{"type":"block_started","mid":"m","order":1,"kind":"text"},"seq":7}"#;
    let delta = |text, seq| {
        json!({"kind":"display","event":{
        "type":"text_delta","mid":"m","part":"0","delta":text
    },"seq":seq})
    };
    let prefix = delta("The", 3);
    let tail = delta(" entry", 4);
    let full = delta("The entry", 6);
    let split = format!("{announced}\n{prefix}\n{start}\n{tail}\n{empty}\n{end}\n");
    let joined = format!("{start}\n{announced}\n{full}\n{empty}\n{end}\n")
        .replace(r#""seq":1}"#, r#""seq":4}"#);
    assert_ne!(split, joined);
    compare_sample("example.frames.jsonl", &joined, &split);

    let (controls, parts) = subscription_contents(&split);
    let changed = split.replace(r#""seq":10"#, r#""seq":11"#);
    assert_ne!(subscription_contents(&changed).0, controls);
    let spaced = split.replace(r#""type":"run_started"#, r#""type": "run_started"#);
    assert_ne!(subscription_contents(&spaced).0, controls);
    let reordered = format!("{empty}\n{announced}\n{prefix}\n{start}\n{tail}\n{end}\n");
    assert_ne!(subscription_contents(&reordered).1, parts);
    let changed = split.replace(" entry", " record");
    assert_ne!(subscription_contents(&changed).1, parts);
}

fn compare_or_record(samples: Samples, run_id: &str, incarnation: &str) {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/samples")
        .join(SET);
    let recording = std::env::var_os("BROCA_RECORD_NUMBERED_REPLY").is_some();
    if recording {
        fs::create_dir_all(&dir).unwrap();
    }
    let keep = |name: &str, body: String| {
        let path = dir.join(name);
        if recording {
            fs::write(&path, &body).unwrap();
            body
        } else {
            let saved =
                fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
            compare_sample(name, &body, &saved);
            saved
        }
    };

    // Keep the original JSON bytes apart from generated IDs, cursor digests and timestamps.
    let times = regex::Regex::new(
        r#"("(?:written_at|created_at|updated_at|completed_at|started_at|finished_at)":)\d+"#,
    )
    .unwrap();
    let fixed_time = format!("${{1}}{CLOCK}");
    let normalize = |line: &str| {
        let text = normalize_snapshot_bytes(line.as_bytes(), run_id, incarnation)
            .replace("@RUN_ID@", "run-sid-exampleMoonberry1")
            .replace("@LINEAGE_ID@", "00000000000000000000000000000001")
            .replace("@GENERATION@", "0000000000000001")
            .replace("@SESSION_ID@", "00000000000000000000000000000002")
            .replace("@CURSOR_DIGEST@", "0000000000000000");
        times.replace_all(&text, fixed_time.as_str()).into_owned()
    };
    let mut sums = String::new();
    for (name, bytes) in samples {
        let body = std::str::from_utf8(&bytes).unwrap();
        let body = if name.ends_with(".jsonl") {
            body.lines().map(|line| normalize(line) + "\n").collect()
        } else if name.ends_with(".reply.json") {
            normalize(body)
        } else {
            body.to_owned()
        };
        // The manifest checks the on-disk frames, not a new stream's packet boundaries.
        let pinned = keep(&name, body);
        writeln!(sums, "{:x}  {name}", Sha256::digest(pinned.as_bytes())).unwrap();
    }
    keep("SHA256SUMS", sums);
}
