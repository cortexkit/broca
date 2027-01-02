use super::*;
use broca_protocol::{NormalizedEvent, ProviderControl};
use serde_json::{json, Value};

const QUIET: Duration = Duration::from_millis(100);

fn event_is(frame: &Frame, name: &str) -> bool {
    serde_json::from_slice::<Value>(&frame.body).is_ok_and(|body| body["event"]["type"] == name)
}

fn control_frames(frames: &[Frame], control_only: bool) -> Vec<Value> {
    let mut controls = Vec::new();
    for mut body in assert_stream_sequences(frames) {
        if body["kind"] != "control" {
            assert!(!control_only, "control-only stream sent {body}");
            continue;
        }
        assert!(body["cursor"].is_object(), "{body}");
        // The sequence is stream-local, but every other member must be identical.
        body.as_object_mut().unwrap().remove("seq");
        controls.push(body);
    }
    controls
}

#[tokio::test]
async fn invalid_subscribe_lanes_name_the_failed_field() {
    let mut rig = Rig::start("invalid-subscribe-lanes").await;
    for lanes in [
        json!([]),
        json!(["display"]),
        json!(["control", "control"]),
        json!(["control", "other"]),
        json!(["control", 42]),
        json!("control"),
        json!({"control": true}),
        json!(true),
        json!(null),
    ] {
        let frame = rig
            .request(
                7,
                json!({"method":"session.subscribe","params":{"lanes":lanes}}),
            )
            .await;
        assert_eq!(frame.header.ty, FrameType::Error, "{lanes}");
        let error = refusal(&frame);
        assert_eq!(error["code"], "invalid_params", "{error}");
        assert_eq!(error["detail"]["field"], "lanes", "{error}");
    }
    // Without live words the flag changes nothing, but a wrong one is still named.
    let frame = rig
        .request(
            7,
            json!({"method":"session.subscribe","params":{"lanes":["control"],"live_ids":"yes"}}),
        )
        .await;
    assert_eq!(frame.header.ty, FrameType::Error);
    let error = refusal(&frame);
    assert_eq!(error["code"], "invalid_params", "{error}");
    assert_eq!(error["detail"]["field"], "live_ids", "{error}");
    rig.finish().await;
}

#[tokio::test]
async fn control_only_replays_the_same_events_from_live_start_and_cursor() {
    let mut rig = Rig::start("subscribe-lanes").await;
    rig.script.push(&[Step::Call("held-call")]);
    rig.script.hold_tool(true);
    assert_eq!(
        result(&rig.send("turn", "task", None).await)["state"],
        "active"
    );
    rig.wait_entered().await;
    assert_eq!(
        result(&rig.send("steer", "new direction", Some("steer")).await)["state"],
        "active"
    );

    // The held tool keeps the first step open. Its controls replay before the reset, without
    // including the run's earlier start. A live subscription has no history replay otherwise.
    let live_both = rig
        .subscribe_collect_until(19, json!({"from":"live"}), QUIET, |f| {
            event_is(f, "display_reset")
        })
        .await;
    let live = control_frames(&live_both, false);
    assert!(live
        .iter()
        .any(|body| body["event"]["type"] == "message_started"));
    assert!(live
        .iter()
        .any(|body| body["event"]["type"] == "tool_started"));
    assert!(!live
        .iter()
        .any(|body| body["event"]["type"] == "run_started"));
    let last = &live.last().unwrap()["cursor"];
    let live_control = rig
        .subscribe_collect_bound_until(
            19,
            json!({"from":"live", "lanes":["control"], "live_ids":true, "block_order":true}),
            QUIET,
            |frame| serde_json::from_slice::<Value>(&frame.body).unwrap()["cursor"] == *last,
        )
        .await;
    assert_eq!(control_frames(&live_control, true), live);

    // The second model step sees the steer, then pauses when its credential is refused.
    let auth = serde_json::from_value(json!({
        "class":"auth", "message":"sign in again", "provider_code":"needs_reauth"
    }))
    .unwrap();
    rig.script
        .normalized_steps
        .lock()
        .unwrap()
        .push_back(vec![NormalizedEvent::Control(ProviderControl::Error {
            error: auth,
            retries_used: 0,
        })]);
    rig.script.hold_tool(false);
    let records = rig.wait_for_finished(1).await;
    rig.wait_idle().await;
    assert_eq!(
        records
            .iter()
            .filter(|record| matches!(record, Record::StepStart(_)))
            .count(),
        2
    );
    assert!(records
        .iter()
        .any(|record| matches!(record, Record::Steer(_))));
    assert!(records
        .iter()
        .any(|record| matches!(record, Record::Pause(_))));

    let limits = json!({"arguments_bytes":1,"result_bytes":1,"error_result_bytes":1});
    for from in [json!("start"), live[0]["cursor"].clone()] {
        let both = rig
            .subscribe_collect_bound_until(19, json!({"from":from,"limits":limits}), QUIET, |f| {
                event_is(f, "display_reset")
            })
            .await;
        let control = rig
            .subscribe_collect_bound_until(
                19,
                json!({"from":from,"limits":limits,"lanes":["control"],"live_ids":true,"block_order":true}),
                QUIET,
                |f| event_is(f, "run_paused"),
            )
            .await;
        let control = control_frames(&control, true);
        assert_eq!(control, control_frames(&both, false));
        assert!(control
            .iter()
            .any(|body| body["event"]["type"] == "run_paused"));
        assert!(control
            .iter()
            .any(|body| body["event"]["type"] == "message_finished"));
        let tool = &control
            .iter()
            .find(|body| body["event"]["type"] == "tool_started")
            .unwrap()["event"];
        assert_eq!(tool["arguments"], "{");
        assert_eq!(tool["arguments_truncated"], true);
        assert!(tool.get("order").is_none());
        for body in control
            .iter()
            .filter(|body| body["event"]["type"] == "message_started")
        {
            assert!(body["event"].get("live_id").is_none());
        }

        for lanes in [json!(["control", "display"]), json!(["display", "control"])] {
            let explicit = rig
                .subscribe_collect_bound_until(
                    19,
                    json!({"from":from,"limits":limits,"lanes":lanes}),
                    QUIET,
                    |f| event_is(f, "display_reset"),
                )
                .await;
            assert_eq!(
                explicit.iter().map(|frame| &frame.body).collect::<Vec<_>>(),
                both.iter().map(|frame| &frame.body).collect::<Vec<_>>(),
            );
        }
    }
    rig.finish().await;
}
