//! Reader samples of runs a restart cuts, recorded from the module's serve layer (the
//! `ServeHandler` replies `LineageRegistry` gives, and subscribe frames encoded as the wire
//! encodes them) in a rig with synthetic sessions and project roots. Written only when
//! `BROCA_RESTART_RESUME_SAMPLE_DIR` names a folder, one JSON file per reply, for callers that
//! read these states.

use super::*;
use crate::fanout::Delivery;
use crate::serve::{SendRequest, SubscribeFrom};
use serde_json::json;

fn sample_dir() -> Option<std::path::PathBuf> {
    std::env::var_os("BROCA_RESTART_RESUME_SAMPLE_DIR").map(std::path::PathBuf::from)
}

fn write(name: &str, value: &Value) {
    let dir = sample_dir().expect("samples are recorded only with a sample folder");
    std::fs::create_dir_all(&dir).unwrap();
    let mut bytes = serde_json::to_vec_pretty(value).unwrap();
    bytes.push(b'\n');
    std::fs::write(dir.join(format!("{name}.json")), bytes).unwrap();
}

/// A serve reply as JSON: its body, or the error the serve layer refused with.
fn reply<T: serde::Serialize>(result: Result<T, crate::serve::ServeError>) -> Value {
    match result {
        Ok(body) => serde_json::to_value(body).unwrap(),
        Err(error) => json!({ "serve_error": format!("{error:?}") }),
    }
}

impl Rig {
    /// `session.send` of `request` as `r1`, keyed by the send id `k1`, through the serve layer.
    async fn serve_send(&self, request: SubmissionRequest) -> Value {
        reply(
            self.registry
                .send(SendRequest {
                    opening_agent_id: None,
                    list_wait: Default::default(),
                    session_class: None,
                    retention: None,
                    conversation_key: None,
                    session: self.key.clone(),
                    run_id: Some(RunId("r1".into())),
                    send_id: Some("k1".into()),
                    title: None,
                    request: Box::new(request),
                    skip_materialization: false,
                    kind: RunKind::FreshOrResume,
                    delivery: broca_protocol::Delivery::Queue,
                    stop_sequences_named: false,
                    plan: None,
                    order: None,
                })
                .await,
        )
    }

    async fn serve_status(&self) -> Value {
        reply(
            self.registry
                .run_status_reply(&self.key, RunId("r1".into()))
                .await,
        )
    }

    async fn serve_result(&self) -> Value {
        reply(
            self.registry
                .run_result(&self.key, RunId("r1".into()))
                .await,
        )
    }

    /// Subscribes from the session's start; the frames arrive on the returned receiver.
    async fn subscribe(&self) -> mpsc::Receiver<Delivery> {
        let (sink, frames) = mpsc::channel(1024);
        self.registry
            .subscribe(&self.key, SubscribeFrom::Start, sink)
            .await
            .unwrap();
        frames
    }

    /// Continues the restart pause the open actor holds, as broca's start-up sweep does once its
    /// dependencies are ready: allow restart resumes, then send the actor `ResumeRestart`.
    async fn resume_paused(&self) {
        self.registry.enable_restart_resumes();
        let actor = self.registry.actor_for(&self.key).await.unwrap();
        let (reply, answer) = tokio::sync::oneshot::channel();
        assert!(actor
            .send(crate::actor::LineageCmd::ResumeRestart { reply })
            .await
            .is_ok());
        answer.await.unwrap().unwrap();
    }
}

/// One subscribe delivery as the wire encodes it.
fn frame(delivery: &Delivery) -> Option<Value> {
    let bytes = match delivery {
        Delivery::Control(event) => broca_wire::encode_subscribe_control(
            event.0.wal_seq,
            event.0.sub_index,
            event.1.as_ref().expect("these frames have units"),
        )
        .unwrap(),
        Delivery::Display(event) => broca_wire::encode_subscribe_display(event).unwrap(),
        _ => return None,
    };
    Some(serde_json::from_slice(&bytes).unwrap())
}

/// Frames until `until` says a frame ends the capture, or none arrives for a while.
async fn frames(
    receiver: &mut mpsc::Receiver<Delivery>,
    until: impl Fn(&Value) -> bool,
) -> Vec<Value> {
    let mut seen = Vec::new();
    while let Ok(Some(delivery)) =
        tokio::time::timeout(Duration::from_secs(5), receiver.recv()).await
    {
        if let Some(frame) = frame(&delivery) {
            let done = until(&frame);
            seen.push(frame);
            if done {
                break;
            }
        }
    }
    seen
}

fn run_finished(frame: &Value) -> bool {
    frame.to_string().contains("\"run_finished\"")
}

/// The re-sent step's reply, streamed as display deltas before its assembled answer.
fn streamed_answer() -> Vec<Vec<NormalizedEvent>> {
    let mut step = vec![NormalizedEvent::Display(DisplayEvent::TextDelta {
        mid: None,
        part: None,
        message_id: MessageId("a1".into()),
        tool_call_id: None,
        delta: "the whole answer".into(),
    })];
    step.extend(super::super::super::tests::text_step(
        "a1",
        "the whole answer",
    ));
    vec![step]
}

#[tokio::test]
async fn capture_restart_resume_reader_samples() {
    if sample_dir().is_none() {
        return;
    }
    // A reply cut mid-stream by a short drain, read while paused, then continued.
    let original = Rig::new(Cutting::new(1, partial_reply(), Vec::new())).await;
    let sent = original.serve_send(request("hello")).await;
    assert_eq!(sent["state"], "active", "{sent}");
    let mut cut_frames = original.subscribe().await;
    original.provider.hung().await;
    // The subscriber has seen the reply's partial text and arguments before broca stops.
    let mut seen = frames(&mut cut_frames, |frame| {
        frame.to_string().contains("\"tool_input_delta\"")
    })
    .await;
    original.stop().await;
    seen.extend(frames(&mut cut_frames, |_| false).await);
    write("07-subscribe.cut-process", &json!(seen));
    let restarted = original
        .restarted_unready(Cutting::new(0, Vec::new(), streamed_answer()))
        .await;
    write("01-paused.run_status", &restarted.serve_status().await);
    write("01-paused.run_result", &restarted.serve_result().await);
    write(
        "02-paused.session_send_retry",
        &restarted.serve_send(request("hello")).await,
    );
    let mut resumed_frames = restarted.subscribe().await;
    restarted.resume_paused().await;
    write(
        "07-subscribe.resumed-process",
        &json!(frames(&mut resumed_frames, run_finished).await),
    );
    restarted.ended().await;
    write("03-completed.run_result", &restarted.serve_result().await);
    write("03-completed.run_status", &restarted.serve_status().await);
    assert_eq!(restarted.provider.sent(), original.provider.sent());
    restarted.stop().await;

    // A person's stop of a restart-paused run ends it cancelled; nothing resumes it.
    let original = Rig::new(Cutting::new(1, Vec::new(), Vec::new())).await;
    original.serve_send(request("hello")).await;
    original.provider.hung().await;
    original.stop().await;
    let restarted = original
        .restarted_unready(Cutting::new(0, Vec::new(), whole_answer()))
        .await;
    write(
        "04-cancel.run_cancel",
        &reply(
            restarted
                .registry
                .cancel(&restarted.key, RunId("r1".into()))
                .await,
        ),
    );
    restarted.recover().await;
    let status = restarted.serve_status().await;
    assert_eq!(status["state"], "cancelled", "{status}");
    assert!(restarted.provider.sent().is_empty(), "never resumed");
    write("04-cancel.run_status", &status);
    restarted.stop().await;

    // A crash orphan, read before anything opens its session.
    let original = Rig::new(Cutting::new(1, partial_reply(), Vec::new())).await;
    original.serve_send(request("hello")).await;
    original.provider.hung().await;
    let crashed = original
        .restarted_unready(Cutting::new(0, Vec::new(), whole_answer()))
        .await;
    write("05-crash-orphan.run_status", &crashed.serve_status().await);
    write("05-crash-orphan.run_result", &crashed.serve_result().await);
    crashed.stop().await;
    original.stop().await;

    // The third cut of the same step.
    let first = Rig::new(Cutting::new(1, Vec::new(), Vec::new())).await;
    first.serve_send(request("hello")).await;
    first.provider.hung().await;
    first.stop().await;
    let second = first
        .restarted(Cutting::new(1, Vec::new(), Vec::new()))
        .await;
    second.provider.hung().await;
    second.stop().await;
    let third = second
        .restarted(Cutting::new(1, Vec::new(), Vec::new()))
        .await;
    third.provider.hung().await;
    third.stop().await;
    let fourth = third
        .restarted(Cutting::new(0, Vec::new(), Vec::new()))
        .await;
    write("06-restart-loop.run_status", &fourth.serve_status().await);
    write("06-restart-loop.run_result", &fourth.serve_result().await);
    fourth.stop().await;
}
