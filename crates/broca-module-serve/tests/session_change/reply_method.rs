use super::*;
use broca_module::serve::{ServeHandler as _, SessionReadRequest};
use broca_protocol::REPLY_METHOD_SERVED;
use std::{fs, path::PathBuf};

#[path = "turn_end_stamp.rs"]
mod turn_end_stamp;

struct FixtureAdmitter(Admitter);

#[async_trait::async_trait]
impl broca_fetch_plan::PlanAdmitter for FixtureAdmitter {
    async fn admit(
        &self,
        plan: &broca_fetch_plan::Plan,
        bind: &broca_protocol::BindIdentity,
        scope: Option<&broca_protocol::SessionScope>,
    ) -> Result<broca_fetch_plan::Admitted, broca_fetch_plan::Refusal> {
        let mut admitted = self.0.admit(plan, bind, scope).await?;
        if !REPLY_METHOD_SERVED {
            // Exercise the readers before admission is enabled, by using a fixture provider to
            // supply a stored plan as it would look after admission.
            let mut raw: Value =
                serde_json::from_str(admitted.manifest.plan.as_json_text()).unwrap();
            if let Some(method) = raw["system_text_items"][0]["params"]
                .as_object_mut()
                .unwrap()
                .remove("fixture_reply_method")
            {
                raw["reply_method"] = method;
                admitted.manifest.plan =
                    broca_records::record::OpaqueJson::from_json_text(raw.to_string()).unwrap();
            }
        }
        Ok(admitted)
    }
}

fn planned(tools: &[&str], text: &str, method: Option<&str>) -> Value {
    let mut plan = plan(tools, text);
    if let Some(method) = method {
        if REPLY_METHOD_SERVED {
            plan["reply_method"] = json!(method);
        } else {
            plan["system_text_items"][0]["params"]["fixture_reply_method"] = json!(method);
        }
    }
    plan
}

fn owner() -> Option<Principal> {
    Some(Principal::Reserved {
        module_id: "owner".into(),
    })
}

fn text_and_tool(text: &str, id: &str) -> Step {
    use broca_protocol::{ContentBlock, ToolCall, ToolCallId};
    Step::Stream(vec![
        ContentBlock::Text { text: text.into() },
        ContentBlock::ToolCall(ToolCall {
            tool_call_id: ToolCallId(id.into()),
            tool_name: "work".into(),
            input: json!({}).into(),
            thought_signature: None,
            provider_state: None,
        }),
    ])
}

fn setup_script(rig: &Rig) {
    *rig.script.media_frozen.lock().unwrap() = Some(
        broca_provider::families::anthropic_apikey_frozen_config("sample-model"),
    );
    *rig.script.record_sample_attempts.lock().unwrap() = true;
}

fn sample(name: &str, bytes: &[u8]) {
    if let Some(dir) = std::env::var_os("BROCA_REPLY_METHOD_SAMPLES_DIR").map(PathBuf::from) {
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join(name), bytes).unwrap();
    }
}

async fn mounted(rig: &mut Rig) {
    rig.bind_as(7, owner()).await;
    rig.bind_as(8, owner()).await;
    setup_script(rig);
}

async fn live(rig: &mut Rig) -> u64 {
    let corr = rig.subscribe_open(8, json!({"from":"live"})).await;
    let frame = rig.reply_to(corr).await;
    assert_eq!(frame.header.ty, FrameType::StreamData, "{frame:?}");
    corr
}

async fn through_end(rig: &mut Rig, corr: u64) -> Vec<Frame> {
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        let mut frames = Vec::new();
        loop {
            let frame = rig.reply_to(corr).await;
            assert_eq!(frame.header.ty, FrameType::StreamData, "{frame:?}");
            let data: Value = serde_json::from_slice(&frame.body).unwrap();
            frames.push(frame);
            if data["unit"]["type"] == "run_finished" {
                return frames;
            }
        }
    })
    .await
    .expect("subscription reaches run_finished")
}

async fn accept(rig: &mut Rig, generation: u64, next: Value) {
    let frame = call(
        rig,
        "session.refresh",
        json!({
            "plan":next, "policy":"notes_until_rebuild", "generation": generation,
            "system_note":"Follow the newer guidance when it takes effect."
        }),
    )
    .await;
    assert_eq!(result(&frame)["pending"]["generation"], generation);
}

async fn head(rig: &mut Rig, method: Option<&str>, capture_as: Option<&str>) {
    let frame = call(rig, "session.head", json!({})).await;
    let head = result(&frame);
    assert!(head["last_run_state"]["run_id"].is_string(), "{head}");
    assert_eq!(
        head.get("last_run_reply_method").and_then(Value::as_str),
        method,
        "{head}"
    );
    if let Some(name) = capture_as {
        sample(name, &frame.body);
    }
}

fn frames(frames: &[Frame]) -> Vec<Value> {
    frames
        .iter()
        .map(|frame| serde_json::from_slice(&frame.body).unwrap())
        .collect()
}

fn starts_and_changes(values: &[Value]) -> Vec<&Value> {
    values
        .iter()
        .filter(|frame| {
            matches!(
                frame["event"]["type"].as_str(),
                Some("message_started" | "reply_method_changed")
            )
        })
        .collect()
}

#[tokio::test]
async fn reply_method_switches_after_durable_apply_and_before_live_and_replayed_steps() {
    round(false).await;
}

#[tokio::test]
async fn reply_method_remains_stamped_across_a_run_restart() {
    round(true).await;
}

async fn round(restart: bool) {
    let mut rig = Rig::start(if restart {
        "reply-method-restart"
    } else {
        "reply-method-live"
    })
    .await;
    let _diagnostics = rig.failure_diagnostics();
    rig.registry()
        .set_plan_admitter(Arc::new(FixtureAdmitter(Admitter::default())));
    mounted(&mut rig).await;
    if !restart {
        let describe = call(&mut rig, "role.describe", json!({})).await;
        assert_eq!(describe.header.ty, FrameType::Response);
        sample("role.describe.reply.json", &describe.body);
    }
    rig.script.hold_tool(true);
    rig.script.push(&[
        text_and_tool("Notes under the message-tool plan.", "reply-tool-1"),
        text_and_tool("Plain-text answer under the second plan.", "reply-tool-2"),
        Step::Stream(vec![broca_protocol::ContentBlock::Text {
            text: "Answer with an unknown method.".into(),
        }]),
    ]);
    let corr = live(&mut rig).await;
    let sent = call(
        &mut rig,
        "session.send",
        json!({
            "send_id":"reply-method", "prompt":"hello", "on_restart":"resume",
            "model":{"provider":"fake","model":"fake"},
            "plan":planned(&["spare", "work"], "Use the message tool.", Some("say"))
        }),
    )
    .await;
    assert_eq!(
        sent.header.ty,
        FrameType::Response,
        "{}",
        String::from_utf8_lossy(&sent.body)
    );
    rig.wait_entered().await;
    accept(
        &mut rig,
        1,
        planned(&["work"], "Answer in plain text.", Some("text")),
    )
    .await;
    head(
        &mut rig,
        Some("say"),
        (!restart).then_some("session.head.say.reply.json"),
    )
    .await;
    let pending = call(&mut rig, "session.plan_view", json!({})).await;
    assert_eq!(result(&pending)["reply_method"], "say");
    assert_eq!(result(&pending)["pending"]["generation"], 1);
    assert!(result(&pending)["pending"].get("reply_method").is_none());
    if !restart {
        sample("session.plan_view.pending.reply.json", &pending.body);
    }

    // Hold the second model before its reply so the attach head sees the new method even
    // before this step has stored a stamped message.
    rig.script.hold_model(true);
    rig.script.hold_tool(false);
    rig.wait_entered().await;
    head(
        &mut rig,
        Some("text"),
        (!restart).then_some("session.head.text.reply.json"),
    )
    .await;
    let applied = call(&mut rig, "session.plan_view", json!({})).await;
    assert_eq!(result(&applied)["reply_method"], "text");
    if !restart {
        sample("session.plan_view.applied.reply.json", &applied.body);
    }
    rig.script.hold_tool(true);
    rig.script.hold_model(false);
    rig.wait_entered().await;
    accept(
        &mut rig,
        2,
        planned(&[], "Continue without a reply method.", None),
    )
    .await;

    let frames_live = if restart {
        rig = rig.restart_at_tool_boundary().await;
        mounted(&mut rig).await;
        rig.script
            .push(&[Step::Text("Answer with an unknown method.")]);
        // Enable restart resumes before the first request opens the parked actor.
        rig.registry().enable_restart_resumes();
        rig.wait_idle().await;
        let records = rig.wait_for_finished(1).await;
        assert!(records
            .iter()
            .any(|record| matches!(record, Record::Resumed(_))));
        None
    } else {
        rig.script.hold_tool(false);
        let live = through_end(&mut rig, corr).await;
        rig.wait_idle().await;
        let json = frames(&live);
        let start = json
            .iter()
            .find(|frame| frame["event"]["type"] == "run_started")
            .unwrap();
        assert_eq!(start["event"]["reply_method"], "say");
        for (marker, method) in [
            ("Plain-text answer", json!("text")),
            ("Answer with an unknown method", Value::Null),
        ] {
            let word = json
                .iter()
                .position(|f| {
                    f["event"]["delta"]
                        .as_str()
                        .is_some_and(|text| text.contains(marker))
                })
                .unwrap();
            let change = json
                .iter()
                .position(|f| {
                    f["event"]["type"] == "reply_method_changed"
                        && f["event"].get("reply_method") == Some(&method)
                })
                .unwrap();
            assert!(
                change < word,
                "the next step displayed words before its method changed"
            );
        }
        let raw_lines = live
            .iter()
            .flat_map(|frame| frame.body.iter().copied().chain(*b"\n"))
            .collect::<Vec<_>>();
        sample("session.subscribe.live.frames.jsonl", &raw_lines);
        Some(json)
    };

    let replay = rig.subscribe_open(8, json!({"from":"start"})).await;
    let replay = frames(&through_end(&mut rig, replay).await);
    let steps = starts_and_changes(&replay);
    let changes: Vec<_> = steps
        .iter()
        .enumerate()
        .filter(|(_, frame)| frame["event"]["type"] == "reply_method_changed")
        .collect();
    assert_eq!(changes.len(), 2, "{steps:?}");
    for (index, (position, change)) in changes.into_iter().enumerate() {
        assert_eq!(change["kind"], "control");
        assert_eq!(
            change["event"].get("reply_method"),
            Some(&[json!("text"), Value::Null][index])
        );
        let message = steps[position + 1];
        assert_eq!(message["event"]["type"], "message_started");
        assert_eq!(message["unit"]["step_id"], index + 2);
        let cursor = replay
            .iter()
            .find(|frame| {
                frame["event"]["type"] == "message_finished"
                    && frame["unit"]["step_id"] == index + 1
            })
            .or_else(|| {
                replay.iter().find(|frame| {
                    frame["unit"]["type"] == "step_finished"
                        && frame["unit"]["step_id"] == index + 1
                })
            })
            .expect("the previous step finished")["cursor"]
            .clone();
        let joined = rig.subscribe_open(8, json!({"from":cursor})).await;
        let joined = frames(&through_end(&mut rig, joined).await);
        let matching = starts_and_changes(&joined);
        let here = matching
            .iter()
            .position(|frame| frame["cursor"] == change["cursor"])
            .unwrap();
        assert_eq!(matching[here + 1]["cursor"], message["cursor"]);
        if let Some(live) = &frames_live {
            let order = starts_and_changes(live);
            let here = order
                .iter()
                .position(|frame| frame["cursor"] == change["cursor"])
                .unwrap();
            assert_eq!(order[here + 1]["cursor"], message["cursor"]);
        }
    }
    head(
        &mut rig,
        None,
        (!restart).then_some("session.head.cleared.reply.json"),
    )
    .await;
    assert_reply_stamps(&mut rig, !restart).await;
    rig.finish().await;
}

async fn assert_reply_stamps(rig: &mut Rig, capture: bool) {
    let display = call(rig, "session.history", json!({"form":"display"})).await;
    let display_result = result(&display);
    let mut assistants = 0;
    for entry in display_result["messages"].as_array().unwrap() {
        let row = &entry["row"];
        let expected = if row["role"] == "assistant" {
            assistants += 1;
            [Some("say"), Some("text"), None][assistants - 1]
        } else {
            None
        };
        assert_eq!(
            row.get("reply_method").and_then(Value::as_str),
            expected,
            "{row}"
        );
    }
    assert_eq!(assistants, 3);

    let plain = call(rig, "session.read", json!({})).await;
    let disabled = call(rig, "session.read", json!({"include_reply_method":false})).await;
    assert_eq!(disabled.body, plain.body);
    let opted = if REPLY_METHOD_SERVED {
        call(rig, "session.read", json!({"include_reply_method":true}))
            .await
            .body
    } else {
        // The reader is exercised through the registry while the public opt-in remains blocked.
        let mut req = SessionReadRequest::new(rig.session.clone(), None, None);
        req.include_reply_method = true;
        let page = rig.registry().read(req).await.unwrap();
        format!("{{\"result\":{}}}", serde_json::to_string(&page).unwrap()).into_bytes()
    };
    let received: Value = serde_json::from_slice(&opted).unwrap();
    let mut assistants = 0;
    for entry in received["result"]["messages"].as_array().unwrap() {
        let expected = if entry["role"] == "assistant" {
            assistants += 1;
            [Some("say"), Some("text"), None][assistants - 1]
        } else {
            None
        };
        assert_eq!(
            entry.get("reply_method").and_then(Value::as_str),
            expected,
            "{entry}"
        );
        assert!(entry["message"].get("reply_method").is_none());
    }
    assert_eq!(assistants, 3);
    let restored = std::str::from_utf8(&opted)
        .unwrap()
        .replace(",\"reply_method\":\"say\"", "")
        .replace(",\"reply_method\":\"text\"", "");
    assert_eq!(restored.as_bytes(), plain.body);
    if capture {
        sample("session.history.display.reply.json", &display.body);
        sample("session.read.plain.reply.json", &plain.body);
        if REPLY_METHOD_SERVED {
            sample("session.read.opt-in.reply.json", &opted);
        }
    }
}

#[tokio::test]
async fn reply_method_wire_refusals_name_the_member_and_do_not_admit() {
    let mut rig = Rig::start("reply-method-refusals").await;
    let admitter = Arc::new(Admitter::default());
    rig.registry().set_plan_admitter(admitter.clone());
    mounted(&mut rig).await;
    let mut refused = vec![
        Value::Null,
        json!("future-method"),
        json!(1),
        json!({"say":null}),
    ];
    if !REPLY_METHOD_SERVED {
        refused.push(json!("say"));
    }
    for method in refused {
        let mut plan = plan(&[], "fixture");
        plan["reply_method"] = method;
        let reply = send(&mut rig, "refused", Some(plan), "fake").await;
        let error: Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(reply.header.ty, FrameType::Error, "{error}");
        assert_eq!(error["code"], "invalid_params", "{error}");
        assert_eq!(error["detail"]["field"], "plan.reply_method", "{error}");
    }
    let read = call(
        &mut rig,
        "session.read",
        json!({"include_reply_method":true}),
    )
    .await;
    if !REPLY_METHOD_SERVED {
        let error: Value = serde_json::from_slice(&read.body).unwrap();
        assert_eq!(read.header.ty, FrameType::Error, "{error}");
        assert_eq!(error["code"], "invalid_params");
        assert_eq!(error["detail"]["field"], "include_reply_method");
    } else {
        assert_eq!(read.header.ty, FrameType::Response);
    }
    assert_eq!(admitter.0.load(Ordering::SeqCst), 0);
    assert!(!rig.session_stored().await);
    rig.finish().await;
}
