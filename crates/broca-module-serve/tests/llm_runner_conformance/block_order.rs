//! The block-order fixture (llm-runner's `block_order`): a session on the Messages stand-in,
//! whose model streams each scripted part as a content block, recorded by subscribers that opted
//! in to block order.
//!
//! The first run streams reasoning, text and a call, and is followed to its end: its frames, its
//! stored entry read with display facts, its display row and its stored part keys are what the
//! kit checks announcements and storage against. The second run is held part way through its
//! message: a second subscriber attaches live (the attach snapshot), then the run is cancelled,
//! which withdraws the unstored message's words (the reset). Model Runner never resets a message
//! it has stored, so no stored reset is recorded.

use super::*;
use cortexkit_role_llm_runner::live::LiveSubscribeRequest;
use cortexkit_role_llm_runner_conformance::block_order::{
    check_replay, Observation, Replay, ReplaySource, StoredMessage,
};
use cortexkit_role_llm_runner_conformance::ScriptedTurn;
use futures::{stream, Stream, StreamExt};

/// How long a stream must stay quiet before a recording of it ends.
const QUIET: Duration = Duration::from_millis(500);
const HELD_TEXT: &str = "A partial answer.";

/// One open subscription on its own route.
struct Recording {
    route: RouteHandle,
    stream: broca_subc::SubscribeStream,
    attached_at: Instant,
}

struct RecordedFrame {
    frame: Value,
    arrival: Duration,
}

impl Recording {
    async fn open(
        route: &BrocaRoute,
        request: &LiveSubscribeRequest,
    ) -> Result<Self, HarnessError> {
        let fail = |error: String| HarnessError::new(format!("block-order subscribe: {error}"));
        let handle = route
            .connection
            .route_open_management("broca", &route.session)
            .await
            .map_err(|error| fail(error.to_string()))?;
        let params = serde_json::to_value(request).map_err(|error| fail(error.to_string()))?;
        let attached_at = Instant::now();
        let stream = route
            .connection
            .subscribe(
                &handle,
                serde_json::to_vec(&json!({"method":"session.subscribe","params":params})).unwrap(),
            )
            .await
            .map_err(|error| fail(error.to_string()))?;
        Ok(Self {
            route: handle,
            stream,
            attached_at,
        })
    }

    /// The next frame carrying a live event; a control unit with no lifecycle event of its own is
    /// skipped, since the kit's checks read events. `None` once the stream is quiet for `quiet`.
    async fn next(&mut self, quiet: Duration) -> Result<Option<RecordedFrame>, HarnessError> {
        loop {
            let frame = match tokio::time::timeout(quiet, self.stream.next()).await {
                Err(_) => return Ok(None),
                Ok(Err(error)) => return Err(HarnessError::new(error.to_string())),
                Ok(Ok(None)) => {
                    return Err(HarnessError::new("the block-order stream ended early"))
                }
                Ok(Ok(Some(frame))) => frame,
            };
            let arrival = self.attached_at.elapsed();
            let frame: Value = serde_json::from_slice(&frame)
                .map_err(|error| HarnessError::new(format!("an undecodable frame: {error}")))?;
            if frame.get("event").is_some() {
                return Ok(Some(RecordedFrame { frame, arrival }));
            }
        }
    }

    /// Frames until one matches `until`, which is included, within the shared hang guard.
    async fn until(
        &mut self,
        until: impl Fn(&Value) -> bool,
    ) -> Result<Vec<RecordedFrame>, HarnessError> {
        let mut frames = Vec::new();
        let deadline = Instant::now() + broca_test_support::EVENT_HANG_GUARD;
        while Instant::now() < deadline {
            if let Some(frame) = self.next(QUIET).await? {
                let done = until(&frame.frame);
                frames.push(frame);
                if done {
                    return Ok(frames);
                }
            }
        }
        Err(HarnessError::new(
            "the block-order stream never reached its frame",
        ))
    }

    /// Frames until the stream is quiet.
    async fn quiet(&mut self) -> Result<Vec<RecordedFrame>, HarnessError> {
        let mut frames = Vec::new();
        while let Some(frame) = self.next(QUIET).await? {
            frames.push(frame);
        }
        Ok(frames)
    }

    async fn close(self, route: &BrocaRoute) {
        drop(self.stream);
        let _ = route.connection.route_close(&self.route).await;
    }
}

fn event_type(frame: &Value) -> &str {
    frame["event"]["type"].as_str().unwrap_or_default()
}

fn replay(before: Vec<Value>, snapshot: Vec<RecordedFrame>, source: ReplaySource) -> Replay {
    let (snapshot, arrivals): (Vec<_>, Vec<_>) = snapshot
        .into_iter()
        .map(|record| (record.frame, record.arrival))
        .unzip();
    let replay = Replay::new(before, snapshot, source);
    if check_replay(&replay).is_err() {
        eprintln!("block-order snapshot rejected by rule 8 ({source:?}):");
        for (index, (frame, arrival)) in replay.snapshot.iter().zip(arrivals).enumerate() {
            eprintln!(
                "  index={index} seq={} kind={} event={} order={} attach_elapsed_us={}",
                frame["seq"],
                frame["kind"],
                event_type(frame),
                frame["event"]["order"],
                arrival.as_micros(),
            );
        }
    }
    replay
}

async fn record_attach(
    before: Vec<Value>,
    frames: impl Stream<Item = Result<RecordedFrame, HarnessError>>,
) -> Result<Replay, HarnessError> {
    tokio::pin!(frames);
    let missing =
        || HarnessError::new("the block-order attach snapshot never sent its final text delta");
    let snapshot = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        let mut snapshot = Vec::new();
        while let Some(record) = frames.next().await.transpose()? {
            // The held model has streamed two blocks; the second one's coalesced text is the
            // last snapshot delta. A control made durable after the attach can follow it on the
            // live stream, even though the model is still held.
            let last = record.frame["kind"] == "display"
                && event_type(&record.frame) == "text_delta"
                && record.frame["event"]["order"] == 1
                && record.frame["event"]["delta"] == HELD_TEXT;
            snapshot.push(record);
            if last {
                return Ok(snapshot);
            }
        }
        Err(missing())
    })
    .await
    .map_err(|_| missing())??;
    let replayed_control = snapshot
        .iter()
        .take_while(|record| record.frame["kind"] == "control")
        .count();
    Ok(replay(
        before,
        snapshot,
        ReplaySource::LiveAttach { replayed_control },
    ))
}

fn send(session: &str, n: u32) -> Value {
    let mut fields = json!({
        "prompt": format!("{SESSION_MARKER}{session} prompt {n}"),
        "send_id": format!("{session}-{n}"),
        "model": {"provider": output_refs::PROVIDER, "model": MEDIA_FIXTURE_MODEL},
    });
    if n == 1 {
        fields["tools"] = json!([{
            "name": SCRIPTED_TOOL,
            "description": "Answers each call with its scripted result.",
            "input_schema": {"type": "object"},
            "module": TOOL_MODULE,
        }]);
    }
    fields
}

async fn started(route: &BrocaRoute, fields: Value) -> Result<String, HarnessError> {
    match route.request("session.send", fields).await {
        Ok(Reply::Response(reply)) => reply["run_id"]
            .as_str()
            .map(str::to_owned)
            .ok_or_else(|| HarnessError::new(format!("session.send started no run: {reply}"))),
        other => Err(HarnessError::new(format!("session.send: {other:?}"))),
    }
}

/// The stored message `mid` as the kit reads it: its `session.read` entry with display facts,
/// its display row and its stored part keys.
async fn stored(route: &BrocaRoute, mid: &str) -> Result<StoredMessage, HarnessError> {
    let fail = |what: String| HarnessError::new(format!("block-order storage: {what}"));
    let page = match route
        .request(
            "session.read",
            json!({"limit": 64, "include_display_facts": true}),
        )
        .await
    {
        Ok(Reply::Response(page)) => page,
        other => return Err(fail(format!("session.read: {other:?}"))),
    };
    let entry = page["messages"]
        .as_array()
        .and_then(|entries| entries.iter().find(|entry| entry["mid"] == mid))
        .cloned()
        .ok_or_else(|| fail(format!("no read entry for {mid}")))?;
    let keys: Vec<String> = serde_json::from_value(entry["part_keys"].clone())
        .map_err(|error| fail(error.to_string()))?;
    let row = match route
        .request(
            "session.history",
            json!({"from_mid": mid, "limit": 1, "form": "display"}),
        )
        .await
    {
        Ok(Reply::Response(rows)) => rows["messages"][0].clone(),
        other => return Err(fail(format!("session.history: {other:?}"))),
    };
    Ok(StoredMessage::new(
        serde_json::from_value(entry).map_err(|error| fail(error.to_string()))?,
        serde_json::from_value(row).map_err(|error| fail(error.to_string()))?,
        keys,
    ))
}

pub(super) async fn observe(
    subject: &BrocaSubject,
    live: &Live,
    request: LiveSubscribeRequest,
) -> Result<Option<Observation>, HarnessError> {
    // The kit asks once per block-order case; each recording gets a session of its own.
    static RECORDINGS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let recording = RECORDINGS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let session = format!("block-order-{}-{recording}", std::process::id());
    let turn = |parts| ScriptedTurn::new(parts);
    subject
        .install_script(
            &session,
            Script {
                turns: vec![
                    turn(vec![
                        ScriptedPart::Reasoning("Weighing the order.".into()),
                        ScriptedPart::Text("Checking the order.".into()),
                        ScriptedPart::ToolCall(ScriptedToolCall {
                            tool_call_id: "block-order-call".into(),
                            tool: SCRIPTED_TOOL.into(),
                            arguments: json!({"block_order": &session}),
                            result: json!("ordered"),
                            hold: false,
                        }),
                    ]),
                    turn(vec![ScriptedPart::Text("The order holds.".into())]),
                    turn(vec![
                        ScriptedPart::Reasoning("Thinking again.".into()),
                        ScriptedPart::Text(HELD_TEXT.into()),
                        ScriptedPart::Text("Never streamed.".into()),
                    ]),
                ],
            },
        )
        .await?;
    let route = subject
        .session_route(live, &session, &subject.owner_stamp())
        .await?;
    let mut recorder = Recording::open(&route, &request).await?;
    // The attach's display reset proves the receiver is registered before the send.
    recorder
        .until(|frame| event_type(frame) == "display_reset")
        .await?;

    // The first run, followed to its end.
    started(&route, send(&session, 1)).await?;
    let frames = recorder
        .until(|frame| event_type(frame) == "run_finished")
        .await?
        .into_iter()
        .map(|record| record.frame)
        .collect::<Vec<_>>();
    let mid = frames
        .iter()
        .find(|frame| event_type(frame) == "tool_started")
        .and_then(|frame| frame["event"]["mid"].as_str())
        .ok_or_else(|| HarnessError::new("the ordered message started no call"))?
        .to_owned();
    let stored = stored(&route, &mid).await?;

    // The second run, held after two of its three blocks streamed.
    subject.hold_next_model_stream(&session, 2).await?;
    let run = started(&route, send(&session, 2)).await?;
    subject.await_model_step(&session).await?;
    let held = recorder
        .until(|frame| event_type(frame) == "text_delta")
        .await?
        .into_iter()
        .map(|record| record.frame)
        .collect::<Vec<_>>();
    let mut attacher = Recording::open(&route, &request).await?;
    let attach_frames = stream::unfold(&mut attacher, |attacher| async {
        attacher
            .next(broca_test_support::EVENT_HANG_GUARD)
            .await
            .transpose()
            .map(|frame| (frame, attacher))
    });
    let attach = record_attach(held.clone(), attach_frames).await?;
    attacher.close(&route).await;
    // Cancelling the held run abandons its unstored message: the reset withdraws its words.
    match route.request("run.cancel", json!({"run_id": run})).await {
        Ok(Reply::Response(_)) => {}
        other => return Err(HarnessError::new(format!("run.cancel: {other:?}"))),
    }
    let mut before_reset = recorder
        .until(|frame| event_type(frame) == "display_reset")
        .await?;
    let mut reset_snapshot = vec![before_reset.pop().expect("the reset was recorded")];
    reset_snapshot.extend(
        recorder
            .quiet()
            .await?
            .into_iter()
            .filter(|record| record.frame["kind"] == "display"),
    );
    let mut before = held;
    before.extend(before_reset.into_iter().map(|record| record.frame));
    let withdrawn = replay(
        before,
        reset_snapshot,
        ReplaySource::Reset {
            words_withdrawn: true,
        },
    );
    let _ = subject.release_model_step(&session).await;
    recorder.close(&route).await;
    Ok(Some(Observation::new(
        frames,
        stored,
        vec![attach, withdrawn],
    )))
}

#[tokio::test]
async fn live_attach_recording_stops_before_a_late_message_started() {
    let display = |seq, event| json!({"kind": "display", "seq": seq, "event": event});
    let reset = display(1, json!({"type": "display_reset"}));
    let reason = display(
        2,
        json!({"type": "block_started", "mid": "m1", "order": 0, "kind": "reasoning"}),
    );
    let text = display(
        3,
        json!({"type": "block_started", "mid": "m1", "order": 1, "kind": "text"}),
    );
    let reason_delta = display(
        4,
        json!({"type": "reasoning_delta", "mid": "m1", "order": 0, "part": "0", "delta": "Thinking again."}),
    );
    let text_delta = display(
        5,
        json!({"type": "text_delta", "mid": "m1", "order": 1, "part": "1", "delta": "A partial answer."}),
    );
    let late_start = json!({"kind": "control", "seq": 6,
        "event": {"type": "message_started", "mid": "m1"}});
    let before = vec![
        reason.clone(),
        reason_delta.clone(),
        text.clone(),
        text_delta.clone(),
    ];
    let mut frames = [
        reset,
        reason,
        text,
        reason_delta,
        text_delta,
        late_start.clone(),
    ]
    .into_iter();

    let attach = record_attach(
        before,
        stream::iter(frames.by_ref().map(|frame| {
            Ok(RecordedFrame {
                frame,
                arrival: Duration::ZERO,
            })
        })),
    )
    .await
    .unwrap();

    check_replay(&attach).unwrap();
    assert_eq!(frames.next(), Some(late_start));
    assert_eq!(frames.next(), None);
}

#[tokio::test(start_paused = true)]
async fn live_attach_recording_times_out_without_its_final_delta() {
    let result = record_attach(vec![], stream::pending()).await;
    let Err(error) = result else {
        panic!("a snapshot without its final text delta should fail");
    };
    assert_eq!(
        error.to_string(),
        "the block-order attach snapshot never sent its final text delta"
    );
}

/// The fixture on its own, as the kit reads it: the announcements, the agreement with storage,
/// and the live-attach and unstored-reset snapshots each pass the kit's checks.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_block_order_fixture_passes_the_kit_checks() {
    use cortexkit_role_llm_runner_conformance::block_order::{
        check_announcement_order, check_storage,
    };
    assert!(
        sibling_bin("ck-subc", "SUBC_CORE_BIN").exists(),
        "real daemon required"
    );
    let scratch = broca_test_support::scratch_root()
        .join(format!("block-order-subject-{}", std::process::id()));
    broca_test_support::remove_rig_dir(&scratch);
    std::fs::create_dir_all(&scratch).unwrap();
    let subject = BrocaSubject::new(&scratch).await;
    let root = scratch.join("root");
    std::fs::create_dir_all(&root).unwrap();
    let live = subject.start(&root).await.unwrap();
    let observed = observe(
        &subject,
        &live,
        LiveSubscribeRequest::default().with_block_order(true),
    )
    .await
    .unwrap()
    .expect("broca records ordered streams");
    check_announcement_order(&observed.frames, 0).unwrap();
    check_storage(&observed.frames, &observed.stored).unwrap();
    assert_eq!(observed.replays.len(), 2);
    for replay in &observed.replays {
        check_replay(replay).unwrap();
    }
    if let Some(dir) = std::env::var_os("BROCA_BLOCK_ORDER_SAMPLES") {
        let dir = std::path::PathBuf::from(dir);
        std::fs::create_dir_all(&dir).unwrap();
        let lines = |frames: &[Value]| {
            frames
                .iter()
                .map(|frame| format!("{frame}\n"))
                .collect::<String>()
        };
        std::fs::write(
            dir.join("daemon.anthropic.subscribe.block_order.jsonl"),
            lines(&observed.frames),
        )
        .unwrap();
    }
    drop(live);
    broca_test_support::remove_rig_dir(&scratch);
}
