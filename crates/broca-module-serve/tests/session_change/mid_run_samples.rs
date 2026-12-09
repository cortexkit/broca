use super::*;
use sha2::{Digest, Sha256};
use std::{
    fs,
    path::{Path, PathBuf},
};

const OLD: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const NEW: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const FILES: &[&str] = &[
    "README.md",
    "session.head.reply.json",
    "session.head.request.json",
    "session.history.reply.json",
    "session.history.request.json",
    "session.read.reply.json",
    "session.read.request.json",
    "session.subscribe.frames.jsonl",
    "session.subscribe.request.json",
];

struct StampedAdmitter(Admitter);

#[async_trait::async_trait]
impl broca_fetch_plan::PlanAdmitter for StampedAdmitter {
    async fn admit(
        &self,
        plan: &broca_fetch_plan::Plan,
        bind: &broca_protocol::BindIdentity,
        scope: Option<&broca_protocol::SessionScope>,
    ) -> Result<broca_fetch_plan::Admitted, broca_fetch_plan::Refusal> {
        let mut admitted = self.0.admit(plan, bind, scope).await?;
        let raw: Value = serde_json::from_str(&plan.text).unwrap();
        admitted.manifest.rich_ui = Some(
            serde_json::from_value(raw["system_text_items"][0]["params"]["rich_ui"].clone())
                .unwrap(),
        );
        Ok(admitted)
    }
}

fn stamped_plan(tools: &[&str], text: &str, digest: &str) -> Value {
    let mut plan = plan(tools, text);
    plan["system_text_items"][0]["params"]["rich_ui"] =
        json!({"dialect":"1.0", "catalog_digest":digest});
    plan
}

fn set(version: u32) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join(format!("tests/samples/mid-run-rich-ui-v{version}"))
}

fn checksums(dir: &Path) -> String {
    FILES
        .iter()
        .map(|name| {
            format!(
                "{:x}  {name}\n",
                Sha256::digest(fs::read(dir.join(name)).unwrap())
            )
        })
        .collect()
}

#[tokio::test]
#[ignore = "captures real serve frames for the declared mid-run rich UI samples"]
async fn record_mid_run_rich_ui() {
    capture_mid_run_rich_ui(true).await;
}

#[tokio::test]
async fn rich_ui_apply_is_a_durable_control_before_display() {
    capture_mid_run_rich_ui(false).await;
}

async fn capture_mid_run_rich_ui(record_samples: bool) {
    let mut rig = Rig::start("mid-run-rich-ui-samples").await;
    let _diagnostics = rig.failure_diagnostics();
    fs::write(rig.dir.join("test-mid-run-apply"), b"enabled\n").unwrap();
    rig.registry()
        .set_plan_admitter(Arc::new(StampedAdmitter(Admitter::default())));
    let owner = || {
        Some(Principal::Reserved {
            module_id: "owner".into(),
        })
    };
    rig.bind_as(7, owner()).await;
    rig.bind_as(8, owner()).await;

    let cfg = broca_provider::families::anthropic_apikey_frozen_config("sample-model");
    *rig.script.media_frozen.lock().unwrap() = Some(cfg);
    *rig.script.record_sample_attempts.lock().unwrap() = true;
    let answer = |text| broca_protocol::ContentBlock::Text { text };
    rig.script.push(&[
        Step::Stream(vec![
            answer("I’ll inspect the report first.".into()),
            broca_protocol::ContentBlock::ToolCall(broca_protocol::ToolCall {
                tool_call_id: broca_protocol::ToolCallId("inspect-report".into()),
                tool_name: "work".into(),
                input: json!({}).into(),
                thought_signature: None,
                provider_state: None,
            }),
        ]),
        Step::Stream(vec![answer(
            "The report is ready under the new rubric.".into(),
        )]),
    ]);
    rig.script.hold_model(true);
    let subscription = json!({"method":"session.subscribe", "params":{"from":"live"}});
    let corr = rig.request_open(8, subscription.clone()).await;
    let first = rig.reply_to(corr).await;
    assert_eq!(first.header.ty, FrameType::StreamData, "{first:?}");
    let sent = send(
        &mut rig,
        "review-report",
        Some(stamped_plan(&["work"], "Use the original rubric.", OLD)),
        "fake",
    )
    .await;
    assert_eq!(sent.header.ty, FrameType::Response, "{sent:?}");
    assert_eq!(
        result(&sent)["baseline"]["session_capabilities"]["mid_run_apply"],
        true
    );
    rig.wait_entered().await;
    let accepted = call(
        &mut rig,
        "session.refresh",
        json!({
            "plan":stamped_plan(&[], "Use the replacement rubric.", NEW),
            "policy":"notes_until_rebuild", "generation":1, "system_note":"Switch rubrics."
        }),
    )
    .await;
    assert_eq!(accepted.header.ty, FrameType::Response, "{accepted:?}");
    assert_eq!(result(&accepted)["pending"]["generation"], 1);
    rig.script.hold_model(false);

    let mut frames = first.body.clone();
    frames.push(b'\n');
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        loop {
            let frame = rig.reply_to(corr).await;
            assert_eq!(frame.header.ty, FrameType::StreamData, "{frame:?}");
            let data: Value = serde_json::from_slice(&frame.body).unwrap();
            frames.extend_from_slice(&frame.body);
            frames.push(b'\n');
            if data["unit"]["type"] == "run_finished" {
                break;
            }
        }
    })
    .await
    .expect("the subscription reaches run_finished");
    rig.wait_idle().await;
    assert!(rig.records().await.iter().any(|record| matches!(record,
        Record::RefreshApplied(apply) if apply.at_step == Some(2) && apply.generation == 1)));

    let captured: Vec<Value> = std::str::from_utf8(&frames)
        .unwrap()
        .lines()
        .map(|body| serde_json::from_str(body).unwrap())
        .collect();
    let change = captured
        .iter()
        .find(|frame| frame["event"]["type"] == "rich_ui_changed")
        .expect("the apply changed the run's rich UI stamp");
    assert_eq!(change["kind"], "control", "{change}");
    assert!(change["cursor"].is_object(), "{change}");
    assert!(change.get("unit").is_none(), "{change}");
    let step = captured
        .iter()
        .find(|frame| frame["unit"]["type"] == "step_started" && frame["unit"]["step_id"] == 2)
        .unwrap();
    assert!(
        step["cursor"]["wal_seq"].as_u64().unwrap() < change["cursor"]["wal_seq"].as_u64().unwrap()
    );
    let first_word = captured
        .iter()
        .find(|frame| {
            frame["event"]["type"] == "text_delta" && frame["event"]["mid"] == step["event"]["mid"]
        })
        .expect("step two has live words");
    assert!(change["seq"].as_u64().unwrap() < first_word["seq"].as_u64().unwrap());
    let replay = rig
        .request_open(
            8,
            json!({"method":"session.subscribe", "params":{"from":step["cursor"]}}),
        )
        .await;
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        let mut changes = Vec::new();
        loop {
            let frame = rig.reply_to(replay).await;
            assert_eq!(frame.header.ty, FrameType::StreamData, "{frame:?}");
            let frame: Value = serde_json::from_slice(&frame.body).unwrap();
            if frame["event"]["type"] == "rich_ui_changed" {
                changes.push(frame);
            } else if frame["unit"]["type"] == "run_finished" {
                break;
            }
        }
        let [replayed] = changes.as_slice() else {
            panic!("expected one replayed change: {changes:?}");
        };
        assert_eq!(replayed["kind"], "control");
        assert_eq!(replayed["cursor"], change["cursor"]);
        assert_eq!(replayed["event"], change["event"]);
        assert!(replayed.get("unit").is_none());
    })
    .await
    .expect("replay reaches the durable run end");
    if !record_samples {
        rig.finish().await;
        return;
    }
    let dir = set(2);
    fs::write(
        dir.join("session.subscribe.request.json"),
        serde_json::to_vec(&subscription).unwrap(),
    )
    .unwrap();
    fs::write(dir.join("session.subscribe.frames.jsonl"), frames).unwrap();
    for (method, params) in [
        (
            "session.read",
            json!({"from_ordinal":1, "include_rich_ui":true}),
        ),
        (
            "session.history",
            json!({"from_ordinal":1, "form":"display"}),
        ),
        ("session.head", json!({})),
    ] {
        let request = json!({"method":method, "params":params});
        let frame = rig.request(7, request.clone()).await;
        assert_eq!(frame.header.ty, FrameType::Response, "{frame:?}");
        fs::write(
            dir.join(format!("{method}.request.json")),
            serde_json::to_vec(&request).unwrap(),
        )
        .unwrap();
        fs::write(dir.join(format!("{method}.reply.json")), &frame.body).unwrap();
    }
    fs::write(dir.join("SHA256SUMS"), checksums(&dir)).unwrap();
    check_samples(2);
    rig.finish().await;
}

fn read_reply(dir: &Path, method: &str) -> Value {
    let reply: Value =
        serde_json::from_slice(&fs::read(dir.join(format!("{method}.reply.json"))).unwrap())
            .unwrap();
    reply
        .get("result")
        .expect("a successful serve reply wraps its result")
        .clone()
}

#[test]
fn mid_run_rich_ui_samples_pin_raw_frames_and_per_step_stamps() {
    check_samples(1);
    check_samples(2);
}

fn check_samples(version: u32) {
    let dir = set(version);
    assert_eq!(
        fs::read_to_string(dir.join("SHA256SUMS")).unwrap(),
        checksums(&dir)
    );
    let frames: Vec<Value> = fs::read_to_string(dir.join("session.subscribe.frames.jsonl"))
        .unwrap()
        .lines()
        .map(|body| serde_json::from_str(body).unwrap())
        .collect();
    let step = |at| {
        frames
            .iter()
            .position(|f| f["unit"]["type"] == "step_started" && f["unit"]["step_id"] == at)
            .unwrap()
    };
    let starts: Vec<_> = frames
        .iter()
        .filter(|f| f["event"]["type"] == "run_started")
        .collect();
    assert_eq!(starts.len(), 1);
    assert_eq!(starts[0]["event"]["rich_ui"]["catalog_digest"], OLD);
    let changes: Vec<_> = frames
        .iter()
        .enumerate()
        .filter(|(_, f)| f["event"]["type"] == "rich_ui_changed")
        .collect();
    assert_eq!(changes.len(), 1);
    let (change, frame) = changes[0];
    let (first, second) = (step(1), step(2));
    if version == 1 {
        assert!(first < change && change < second);
        assert!(frame.get("cursor").is_none());
    } else {
        assert!(first < second && second < change);
        assert_eq!(frame["kind"], "control");
        assert!(frame["cursor"].is_object());
        assert!(frame.get("unit").is_none());
        let cursors: Vec<_> = frames
            .iter()
            .filter_map(|frame| {
                Some((
                    frame["cursor"]["wal_seq"].as_u64()?,
                    frame["cursor"]["sub_index"].as_u64()?,
                ))
            })
            .collect();
        assert!(cursors.windows(2).all(|pair| pair[0] < pair[1]));
    }
    assert_eq!(frame["event"]["rich_ui"]["catalog_digest"], NEW);
    let mids = [
        &frames[first]["event"]["mid"],
        &frames[second]["event"]["mid"],
    ];
    assert!(frames[second.max(change) + 1..]
        .iter()
        .any(|frame| frame["event"]["type"] == "text_delta" && &frame["event"]["mid"] == mids[1]));

    let read = read_reply(&dir, "session.read");
    let display = read_reply(&dir, "session.history");
    for (messages, envelope) in [
        (&read["messages"], "message"),
        (&display["messages"], "row"),
    ] {
        let assistant: Vec<_> = messages
            .as_array()
            .unwrap()
            .iter()
            .filter(|entry| entry[envelope]["role"] == "assistant")
            .collect();
        assert_eq!(assistant.len(), 2);
        for ((entry, digest), mid) in assistant.into_iter().zip([OLD, NEW]).zip(mids) {
            assert_eq!(&entry["mid"], mid);
            let rich_ui = if envelope == "row" {
                &entry["row"]["rich_ui"]
            } else {
                &entry["rich_ui"]
            };
            assert_eq!(rich_ui["catalog_digest"], digest);
        }
    }
    assert_eq!(
        read_reply(&dir, "session.head")["last_run_rich_ui"]["catalog_digest"],
        NEW
    );
}
