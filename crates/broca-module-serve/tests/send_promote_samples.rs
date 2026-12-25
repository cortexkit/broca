//! Records what callers and readers see when a waiting message is moved into the running turn
//! (`session.promote`), from the in-process module's serve connection.
#![cfg(all(debug_assertions, feature = "test-clock"))]

#[path = "send_promote_samples/delivered_message.rs"]
mod delivered_message;
mod delivery_rig;

use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::head::SessionTriple;
use broca_session_store::record::{HarnessFrozen, Record};
use broca_session_store::session::Session;
use delivery_rig::{result, Rig, Step};
use regex::{Captures, Regex};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use subc_protocol::{FrameType, Principal};

const OWNER: &str = "notes-app";
const START: u64 = 1_800_000_000_000;

const SET: &str = "broca-send-promote-v1";

fn folder(set: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/samples")
        .join(set)
}

fn updating() -> bool {
    std::env::var_os("BROCA_UPDATE_GOLDEN").is_some()
}

fn capture(set: &str, name: &str, text: &str) {
    let path = folder(set).join(name);
    if updating() {
        std::fs::write(&path, text).unwrap();
    }
    assert_eq!(text, std::fs::read_to_string(path).unwrap(), "{name}");
}

fn module(name: &str) -> Option<Principal> {
    Some(Principal::Reserved {
        module_id: name.into(),
    })
}

/// One chat, and what was recorded of it so far.
struct Chat {
    rig: Rig,
    case: &'static str,
    stream: u64,
    frames: String,
    samples: Vec<(String, String)>,
    /// The id of each run that a send started or would start, with the name it is shown under.
    runs: Vec<(String, String)>,
}

impl Chat {
    async fn new(case: &'static str) -> Self {
        let rig = Rig::start(&format!("send-promote-{case}")).await;
        let mut chat = Self {
            rig,
            case,
            stream: 0,
            frames: String::new(),
            samples: Vec::new(),
            runs: Vec::new(),
        };
        chat.connect().await;
        chat
    }

    /// Opens the owner's routes, another module's route, and a live subscription.
    async fn connect(&mut self) {
        for (channel, name) in [(7, OWNER), (8, OWNER), (9, "other-app")] {
            self.rig.bind_as(channel, module(name)).await;
        }
        self.stream = self.rig.subscribe_open(8, json!({"from": "live"})).await;
        self.watch("display_reset", 1).await;
    }

    /// Records the subscriber's frames until `times` events of this `kind` came.
    async fn watch(&mut self, kind: &str, times: usize) {
        let mut seen = 0;
        while seen < times {
            let frame = self.rig.reply_to(self.stream).await;
            assert_eq!(frame.header.ty, FrameType::StreamData, "{frame:?}");
            let body: Value = serde_json::from_slice(&frame.body).unwrap();
            seen += usize::from(body["event"]["type"] == kind);
            self.frames
                .push_str(std::str::from_utf8(&frame.body).unwrap());
            self.frames.push('\n');
        }
    }

    /// Ends the recording of the frames that came since the last one, under this name.
    fn keep_frames(&mut self, phase: &str) {
        let name = format!("{}.{phase}.session.subscribe.frames.jsonl", self.case);
        let frames = std::mem::take(&mut self.frames);
        self.samples.push((name, frames));
    }

    /// Asks `method` on `channel` and records the reply, and the request of an operation that changes
    /// something. The reads have the same request every time, which the README names.
    async fn ask(&mut self, channel: u16, phase: &str, method: &str, params: Value) -> Value {
        let request = json!({"method": method, "params": params});
        let reply = self.rig.request(channel, request.clone()).await;
        let name = format!("{}.{phase}.{method}", self.case);
        if !matches!(
            method,
            "session.send_status" | "session.head" | "session.read"
        ) {
            self.samples
                .push((format!("{name}.request.json"), request.to_string()));
        }
        let text = String::from_utf8(reply.body.clone()).unwrap();
        self.samples.push((format!("{name}.reply.json"), text));
        if reply.header.ty == FrameType::Error {
            serde_json::from_slice(&reply.body).unwrap()
        } else {
            result(&reply)
        }
    }

    /// Sends the chat's first message, which starts its run, and records nothing.
    async fn open(&mut self) {
        let sent = self
            .rig
            .request(
                7,
                json!({"method": "session.send", "params": {
                    "send_id": "opening",
                    "prompt": "Read my notes.",
                    "model": {"provider": "fake", "model": "fake"},
                    "tools": [{
                        "name": "work",
                        "description": "does work",
                        "input_schema": {"type": "object"},
                    }],
                    "on_restart": "resume",
                }}),
            )
            .await;
        let run = result(&sent)["run_id"].as_str().unwrap().to_owned();
        self.runs.push((run, "run-of-opening".into()));
    }

    /// Sends a message that waits for the end of the running turn.
    async fn queue(&mut self, phase: &str, send_id: &str) -> String {
        let sent = json!({
            "send_id": send_id,
            "prompt": "Look at the last page first.",
            "model": {"provider": "fake", "model": "fake"},
            "delivery": "queue",
        });
        let sent = self.ask(7, phase, "session.send", sent).await;
        assert_eq!(sent["state"], "pending", "{sent}");
        let submission = sent["submission_id"].as_str().unwrap().to_owned();
        let run = submission.strip_prefix("sub-").unwrap().to_owned();
        self.runs.push((run, format!("run-of-{send_id}")));
        submission
    }

    async fn promote(&mut self, phase: &str, send_id: &str, request_id: &str) -> Value {
        let params = json!({"send_id": send_id, "request_id": request_id});
        self.ask(7, phase, "session.promote", params).await
    }

    /// Records the send's own status and the chat's head, and returns the status.
    async fn look(&mut self, phase: &str, send_id: &str) -> Value {
        let params = json!({"send_id": send_id});
        let status = self.ask(7, phase, "session.send_status", params).await;
        self.ask(7, phase, "session.head", json!({})).await;
        status
    }

    /// Records the whole chat once nothing runs any more, and ends it.
    async fn read(&mut self) -> String {
        self.rig.wait_idle().await;
        let params = json!({"include_display_facts": true});
        let read = self.ask(7, "end", "session.read", params).await;
        read.to_string()
    }

    /// The chat's samples with everything replaced that differs from one recording to the next.
    async fn finish(self) -> Vec<(String, String)> {
        self.rig.finish().await;
        let mut fixed = Fixed::new(self.runs);
        let samples = self.samples.into_iter();
        samples.map(|(name, text)| (name, fixed.of(text))).collect()
    }
}

/// Replaces the ids a chat mints, its cursor digests, history versions and every reading of the
/// clock. The same id has the same replacement in all samples of a chat.
struct Fixed {
    runs: Vec<(String, String)>,
    ids: HashMap<String, String>,
}

impl Fixed {
    fn new(runs: Vec<(String, String)>) -> Self {
        Self {
            runs,
            ids: HashMap::new(),
        }
    }

    fn of(&mut self, mut text: String) -> String {
        for (run, name) in &self.runs {
            text = text.replace(run, name);
        }
        for (pattern, replacement) in [
            (
                r#""digest":"[0-9a-f]{16}""#,
                r#""digest":"0000000000000000""#,
            ),
            (r#""history_version":\d+"#, r#""history_version":1"#),
            (r"\bh1\.[A-Za-z0-9_-]+\.\d+", "h1.sample.1"),
        ] {
            let pattern = Regex::new(pattern).unwrap();
            text = pattern.replace_all(&text, replacement).into_owned();
        }
        let time = Regex::new(r#"("[a-z_]+":)1[6-9]\d{11}\b"#).unwrap();
        let text = time.replace_all(&text, format!("${{1}}{START}"));
        let minted = Regex::new(r"\b(?:[0-9a-f]{32}|g[0-9a-f]{16})\b").unwrap();
        let text = minted.replace_all(&text, |found: &Captures<'_>| {
            let id = &found[0];
            let next = self.ids.len() + 1;
            let fixed = self.ids.entry(id.to_owned()).or_insert_with(|| {
                if id.starts_with('g') {
                    format!("g{next:016}")
                } else {
                    format!("{next:032}")
                }
            });
            fixed.clone()
        });
        text.into_owned()
    }
}

fn outcome(outcome: &str) -> Value {
    json!({"outcome": outcome})
}

/// The message waits, is moved into the running turn, and is there at the turn's next step.
async fn next_step() -> Vec<(String, String)> {
    let mut chat = Chat::new("next-step").await;
    chat.rig
        .script
        .push(&[Step::Call("read-notes"), Step::Text("Done.")]);
    chat.rig.script.hold_tool(true);
    chat.open().await;
    chat.rig.wait_entered().await;
    chat.queue("1-queued", "waits").await;
    let waiting = chat.look("1-queued", "waits").await;
    assert_eq!(waiting["state"], "pending");
    let promoted = chat.promote("2-promoted", "waits", "ask-1").await;
    assert_eq!(promoted, outcome("promoted"));
    assert_eq!(chat.look("2-promoted", "waits").await, waiting);
    chat.rig.script.hold_tool(false);
    chat.watch("run_finished", 1).await;
    chat.rig.wait_idle().await;
    let status = chat.look("3-delivered", "waits").await;
    assert_eq!(status["delivered"]["as"], "step", "{status}");
    chat.keep_frames("all");
    let read = chat.read().await;
    assert_eq!(read.matches("Look at the last page first.").count(), 1);
    chat.finish().await
}

/// The turn is stopped before another step, so the message starts the next one.
async fn next_turn() -> Vec<(String, String)> {
    let mut chat = Chat::new("next-turn").await;
    chat.rig
        .script
        .push(&[Step::Call("read-notes"), Step::Text("Done.")]);
    chat.rig.script.hold_tool(true);
    chat.open().await;
    chat.rig.wait_entered().await;
    chat.queue("1-queued", "waits").await;
    let promoted = chat.promote("2-promoted", "waits", "ask-1").await;
    assert_eq!(promoted, outcome("promoted"));
    chat.look("2-promoted", "waits").await;
    let running = chat.runs[0].0.clone();
    let stop = json!({"run_id": running, "at": "now"});
    chat.ask(7, "3-stopped", "run.cancel", stop).await;
    chat.rig.script.hold_tool(false);
    chat.watch("run_finished", 2).await;
    chat.rig.wait_idle().await;
    let status = chat.look("4-delivered", "waits").await;
    assert_eq!(status["delivered"]["as"], "turn", "{status}");
    assert_ne!(status["run_id"], json!(running), "{status}");
    chat.keep_frames("all");
    let read = chat.read().await;
    assert_eq!(read.matches("Look at the last page first.").count(), 1);
    chat.finish().await
}

/// The same request again gets the first answer, also after a restart in the middle of the turn and
/// after the message was delivered. Another request decides anew.
async fn repeat() -> Vec<(String, String)> {
    let mut chat = Chat::new("repeat").await;
    chat.rig.script.push(&[Step::Call("read-notes")]);
    chat.rig.script.hold_tool(true);
    chat.open().await;
    chat.rig.wait_entered().await;
    chat.queue("1-queued", "waits").await;
    for phase in ["2-first", "3-again"] {
        let answer = chat.promote(phase, "waits", "ask-1").await;
        assert_eq!(answer, outcome("promoted"));
    }
    chat.look("3-again", "waits").await;
    chat.watch("tool_started", 1).await;
    chat.keep_frames("before-restart");

    chat.rig = chat.rig.restart_at_tool_boundary().await;
    chat.connect().await;
    let answer = chat.promote("4-after-restart", "waits", "ask-1").await;
    assert_eq!(answer, outcome("promoted"));
    let status = chat.look("4-after-restart", "waits").await;
    assert_eq!(status["state"], "pending", "{status}");
    chat.rig.script.push(&[Step::Text("Done.")]);
    chat.rig.registry().enable_restart_resumes();
    let sweep = chat.rig.registry().recover_store_crash_orphans().await;
    assert!(sweep.unwrap().failed.is_empty());
    chat.watch("run_finished", 1).await;
    chat.rig.wait_idle().await;
    let answer = chat.promote("5-after-delivery", "waits", "ask-1").await;
    assert_eq!(answer, outcome("promoted"));
    let answer = chat.promote("6-new-request", "waits", "ask-2").await;
    assert_eq!(answer, outcome("delivered"));
    let status = chat.look("6-new-request", "waits").await;
    assert_eq!(status["delivered"]["as"], "step", "{status}");
    chat.keep_frames("after-restart");
    let read = chat.read().await;
    assert_eq!(read.matches("Look at the last page first.").count(), 1);
    chat.finish().await
}

/// The answers that move nothing: no turn is active, or there is no such message.
async fn not_moved() -> Vec<(String, String)> {
    let mut chat = Chat::new("not-moved").await;
    let held = chat.rig.dir.join("held-queues");
    std::fs::create_dir_all(&held).unwrap();
    std::env::set_var("BROCA_TEST_HELD_QUEUES", &held);
    let session = held.join(&chat.rig.session.session);
    chat.rig
        .script
        .push(&[Step::Text("Read."), Step::Text("Done.")]);
    chat.open().await;
    chat.watch("run_finished", 1).await;
    chat.rig.wait_idle().await;
    // The chat is idle and its queue waits, as while the module shuts down for a restart.
    std::fs::write(&session, []).unwrap();
    chat.queue("1-queued", "waits").await;
    let answer = chat.promote("2-no-turn", "waits", "ask-1").await;
    let no_turn = json!({"outcome": "not_promoted", "reason": "no_active_run"});
    assert_eq!(answer, no_turn);
    let status = chat.look("2-no-turn", "waits").await;
    assert_eq!(status["state"], "pending", "{status}");
    let answer = chat.promote("3-unknown", "never-sent", "ask-2").await;
    assert_eq!(answer, outcome("not_queued"));
    let submission = chat.queue("4-withdrawn", "withdrawn").await;
    let withdraw = json!({"submission_id": submission});
    let answer = chat
        .ask(7, "4-withdrawn", "session.retract", withdraw)
        .await;
    assert_eq!(answer, "retracted");
    let answer = chat.promote("4-withdrawn", "withdrawn", "ask-3").await;
    assert_eq!(answer, outcome("not_queued"));
    // The queue goes on: the next time the owner sends the same message again, its turn starts.
    std::fs::remove_file(&session).unwrap();
    chat.ask(
        7,
        "5-turn-starts",
        "session.send",
        json!({
            "send_id": "waits",
            "prompt": "Look at the last page first.",
            "model": {"provider": "fake", "model": "fake"},
            "delivery": "queue",
        }),
    )
    .await;
    chat.watch("run_finished", 1).await;
    chat.rig.wait_idle().await;
    let answer = chat.promote("6-delivered", "waits", "ask-4").await;
    assert_eq!(answer, outcome("delivered"));
    let status = chat.look("6-delivered", "waits").await;
    assert_eq!(status["delivered"]["as"], "turn", "{status}");
    chat.keep_frames("all");
    chat.read().await;
    chat.finish().await
}

/// Freezes the closed chat for a move to another harness, as the move does.
async fn freeze(rig: &Rig) {
    rig.wait_closed().await;
    let runtime = rig.registry().store_runtime().unwrap();
    let class = runtime.class_of(&rig.session).unwrap().unwrap();
    let mut session = Session::load(
        LocalBackend::for_state_root(class.store_root(&rig.dir), &rig.dir),
        SessionAddr(broca_core::session_addr(&rig.session)),
        &SessionTriple {
            project_root: rig.session.project_root.display().to_string(),
            harness: rig.session.harness.clone(),
            session: rig.session.session.clone(),
        },
        runtime.deployment(),
    )
    .await
    .unwrap();
    let frozen = Record::HarnessFrozen(HarnessFrozen {
        move_id: "move-one".into(),
        request_key: "freeze-one".into(),
    });
    session.append(&[frozen], true).await.unwrap();
    session.close().await.unwrap();
}

/// Every refusal. None of them changes the message, which stays queued until a request moves it.
async fn refused() -> Vec<(String, String)> {
    let mut chat = Chat::new("refused").await;
    chat.rig
        .script
        .push(&[Step::Call("read-notes"), Step::Text("Done.")]);
    chat.rig.script.hold_tool(true);
    chat.open().await;
    chat.rig.wait_entered().await;
    chat.queue("1-queued", "waits").await;
    let waiting = chat.look("1-queued", "waits").await;
    for (phase, params, field) in [
        ("2-no-request-id", json!({"send_id": "waits"}), "request_id"),
        (
            "3-bad-request-id",
            json!({"send_id": "waits", "request_id": "ask\u{e9}"}),
            "request_id",
        ),
        (
            "4-unknown-member",
            json!({"send_id": "waits", "request_id": "ask-1", "session": "delivery"}),
            "session",
        ),
    ] {
        let refused = chat.ask(7, phase, "session.promote", params).await;
        assert_eq!(refused["code"], "invalid_params", "{refused}");
        assert_eq!(refused["detail"]["field"], field, "{refused}");
    }
    let params = json!({"send_id": "waits", "request_id": "ask-1"});
    let refused = chat
        .ask(9, "5-another-caller", "session.promote", params)
        .await;
    assert_eq!(refused["code"], "scope_owner_mismatch", "{refused}");
    assert_eq!(chat.look("5-another-caller", "waits").await, waiting);

    let promoted = chat.promote("6-promoted", "waits", "ask-1").await;
    assert_eq!(promoted, outcome("promoted"));
    let refused = chat
        .promote("7-request-id-of-another-send", "other", "ask-1")
        .await;
    assert_eq!(refused["code"], "request_id_reuse", "{refused}");
    assert_eq!(refused["detail"]["field"], "send_id", "{refused}");
    chat.rig.script.hold_tool(false);
    chat.watch("run_finished", 1).await;
    chat.rig.wait_idle().await;
    chat.keep_frames("all");

    // A chat that is moving to another harness answers nothing any more, not even a repeat.
    assert!(chat.rig.registry().stop_and_seal().await);
    chat.rig = chat.rig.restart().await;
    freeze(&chat.rig).await;
    for (channel, name) in [(7, OWNER), (8, OWNER)] {
        chat.rig.bind_as(channel, module(name)).await;
    }
    let refused = chat.promote("8-moving", "waits", "ask-1").await;
    assert_eq!(refused["code"], "session_moving", "{refused}");
    chat.look("8-moving", "waits").await;
    chat.read().await;
    chat.finish().await
}

#[tokio::test]
async fn send_promote_samples() {
    let mut samples = next_step().await;
    samples.extend(next_turn().await);
    samples.extend(repeat().await);
    samples.extend(not_moved().await);
    samples.extend(refused().await);
    keep(SET, &samples);
}

/// Compares `samples` with the recorded set, or records it, with the digest of every file in it.
fn keep(set: &str, samples: &[(String, String)]) {
    if updating() {
        std::fs::create_dir_all(folder(set)).unwrap();
    }
    for (name, text) in samples {
        capture(set, name, text);
    }
    let mut names: Vec<_> = std::fs::read_dir(folder(set))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name != "SHA256SUMS")
        .collect();
    names.sort();
    assert_eq!(names.len(), samples.len() + 1, "the samples and the README");
    let sums: String = names
        .iter()
        .map(|name| {
            let bytes = std::fs::read(folder(set).join(name)).unwrap();
            format!("{:x}  {name}\n", Sha256::digest(bytes))
        })
        .collect();
    capture(set, "SHA256SUMS", &sums);
}
