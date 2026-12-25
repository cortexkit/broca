use super::{
    enable_entries, finished_events, plan_send_extra, result, text_block, text_delta_event,
    tool_arg_delta_event, tool_block, FinishReason, FrameType, Record, Rig, Value,
};
use crate::delivery_rig::normalize_snapshot_bytes;
use serde_json::json;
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
type TextParts = BTreeMap<(String, usize), String>;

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

    async fn until(&mut self, rig: &mut Rig, kind: &str, predicate: impl Fn(&Value) -> bool) {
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

fn read_texts(read: &Value) -> Vec<((String, usize), String)> {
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

fn assert_subscription(sub: &Subscription, expected: &TextParts, only_number: &(String, usize)) {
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
                let mid = event["mid"].as_str().unwrap().to_owned();
                let order = usize::try_from(event["order"].as_u64().unwrap()).unwrap();
                assert!(sub.ordered, "plain subscriber got an announcement: {frame}");
                assert!(
                    announcements.insert((mid, order)),
                    "duplicate announcement: {frame}"
                );
            }
            Some("text_delta") => {
                saw_text = true;
                let mid = event["mid"].as_str().unwrap().to_owned();
                let part = event["part"].as_str().unwrap().parse().unwrap();
                let key = (mid, part);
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
    ordered
        .until(&mut rig, "text_delta", |e| {
            e["delta"] == " doesn't exist yet, see"
        })
        .await;

    let mut late = Subscription::open(&mut rig, &mut samples, "late", 10).await;
    late.until(&mut rig, "display_reset", |_| true).await;
    late.until(&mut rig, "text_delta", |e| e["delta"] == PREFIX)
        .await;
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
    for sub in [ordered, plain, late] {
        assert_subscription(&sub, &expected, &texts[1].0);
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

fn compare_or_record(samples: Samples, run_id: &str, incarnation: &str) {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/samples")
        .join(SET);
    let recording = std::env::var_os("BROCA_RECORD_NUMBERED_REPLY").is_some();
    if recording {
        fs::create_dir_all(&dir).unwrap();
    }
    let keep = |name: &str, body: &str| {
        let path = dir.join(name);
        if recording {
            fs::write(&path, body).unwrap();
        } else {
            let saved =
                fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
            assert_eq!(body, saved, "{name}");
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
        writeln!(sums, "{:x}  {name}", Sha256::digest(body.as_bytes())).unwrap();
        keep(&name, &body);
    }
    keep("SHA256SUMS", &sums);
}
