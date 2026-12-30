use super::{result, FrameType, Rig, Value};
use crate::delivery_rig::normalize_snapshot_bytes;
use serde_json::{json, value::RawValue};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::{fs, path::Path};

const CLOCK: u64 = 1_800_000_000_000;

pub(super) type Samples = BTreeMap<String, Vec<u8>>;
pub(super) type PartKey = (String, usize);
pub(super) type TextParts = BTreeMap<PartKey, String>;

pub(super) fn delta_part(event: &Value) -> PartKey {
    (
        event["mid"].as_str().unwrap().to_owned(),
        event["part"].as_str().unwrap().parse().unwrap(),
    )
}

pub(super) fn announced_part(event: &Value) -> PartKey {
    (
        event["mid"].as_str().unwrap().to_owned(),
        usize::try_from(event["order"].as_u64().unwrap()).unwrap(),
    )
}

pub(super) struct Subscription {
    pub(super) name: &'static str,
    corr: u64,
    pub(super) ordered: bool,
    bytes: Vec<u8>,
}

impl Subscription {
    pub(super) async fn open(
        rig: &mut Rig,
        samples: &mut Samples,
        name: &'static str,
        channel: u16,
    ) -> Self {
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

    pub(super) async fn until(
        &mut self,
        rig: &mut Rig,
        kind: &str,
        mut predicate: impl FnMut(&Value) -> bool,
    ) -> Value {
        tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
            loop {
                let frame = rig.reply_to(self.corr).await;
                assert_eq!(frame.header.ty, FrameType::StreamData, "{frame:?}");
                let data: Value = serde_json::from_slice(&frame.body).unwrap();
                self.bytes.extend_from_slice(&frame.body);
                self.bytes.push(b'\n');
                let event = &data["event"];
                if event["type"] == kind && predicate(event) {
                    break data["event"].clone();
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
        })
    }

    pub(super) async fn until_text_ends_with(&mut self, rig: &mut Rig, suffix: &str) -> String {
        let mut parts = TextParts::new();
        let last = self
            .until(rig, "text_delta", |event| {
                let words = parts.entry(delta_part(event)).or_default();
                words.push_str(event["delta"].as_str().unwrap());
                words.ends_with(suffix)
            })
            .await;
        last["mid"].as_str().unwrap().to_owned()
    }

    pub(super) fn frames(&self) -> impl Iterator<Item = Value> + '_ {
        std::str::from_utf8(&self.bytes)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
    }

    pub(super) fn save(self, samples: &mut Samples) {
        samples.insert(
            format!("{}.session.subscribe.frames.jsonl", self.name),
            self.bytes,
        );
    }
}

pub(super) async fn request(
    rig: &mut Rig,
    samples: &mut Samples,
    name: &str,
    body: Value,
) -> Value {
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

pub(super) async fn read_with_display_facts(
    rig: &mut Rig,
    samples: &mut Samples,
    phase: &str,
) -> Value {
    request(
        rig,
        samples,
        &format!("session.read.{phase}"),
        json!({
            "method": "session.read", "params": {"from_ordinal":1,"include_display_facts":true}
        }),
    )
    .await
}

pub(super) async fn reads(rig: &mut Rig, samples: &mut Samples, phase: &str) -> (Value, Value) {
    let read = read_with_display_facts(rig, samples, phase).await;
    request(
        rig,
        samples,
        &format!("session.history.{phase}"),
        json!({
            "method": "session.history", "params": {"form":"display","limit":50}
        }),
    )
    .await;
    let head = request(
        rig,
        samples,
        &format!("session.head.{phase}"),
        json!({
            "method": "session.head", "params": {}
        }),
    )
    .await;
    (read, head)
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

pub(super) fn compare_or_record(
    set: &str,
    record_env: &str,
    example_run_id: &str,
    samples: Samples,
    run_id: &str,
    incarnation: &str,
) {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/samples")
        .join(set);
    let recording = std::env::var_os(record_env).is_some();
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
            .replace("@RUN_ID@", example_run_id)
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
