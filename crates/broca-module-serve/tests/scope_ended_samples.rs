//! Records what readers see of a run that ended because its session's scope is gone, from the
//! in-process module's serve connection: how such a run ends now, and how it ended before release
//! 0.4.287, which stored chats still hold.
#![cfg(all(debug_assertions, feature = "test-clock"))]

mod delivery_rig;

use async_trait::async_trait;
use broca_core::{BatchCtx, DispatchResult, ToolManifest, ToolPlane, ToolPlaneError};
use broca_fetch_plan::{Admitted, Plan, PlanAdmitter, Refusal};
use broca_protocol::{BindIdentity, RunFinishReason, SessionScope, ToolCall};
use broca_records::record::{OpaqueJson, PlanManifest};
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::head::SessionTriple;
use broca_session_store::record::Record;
use broca_session_store::session::Session;
use cortexkit_role_tool_provider::catalog::composition_digest;
use delivery_rig::{result, Rig, Step};
use regex::Regex;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use subc_protocol::scope::{ScopeKind, ScopeStamp};
use subc_protocol::{Frame, FrameType, Principal};
use tokio::sync::Notify;

const START: u64 = 1_800_000_000_000;
const RUN: &str = "sample-scope-ended-run";
const OWNER: &str = "notes-app";

fn folder() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/samples/broca-scope-ended-v1")
}

fn updating() -> bool {
    std::env::var_os("BROCA_UPDATE_GOLDEN").is_some()
}

fn capture(name: &str, text: &str) {
    let path = folder().join(name);
    if updating() {
        std::fs::write(&path, text).unwrap();
    }
    assert_eq!(text, std::fs::read_to_string(path).unwrap(), "{name}");
}

/// Tools that find the run's scope gone, as the real ones do once they have waited for it.
#[derive(Default)]
struct GoneScope {
    asked: Notify,
    answer: Notify,
}

#[async_trait]
impl ToolPlane for GoneScope {
    async fn batch_started(
        &self,
        _: &BatchCtx,
        _: &[ToolCall],
        _: &ToolManifest,
    ) -> Result<(), ToolPlaneError> {
        self.asked.notify_one();
        self.answer.notified().await;
        Err(ToolPlaneError::ScopeDrained {
            reason: "scope_ended".into(),
        })
    }

    async fn dispatch(&self, _: &BatchCtx, _: &ToolCall) -> DispatchResult {
        unreachable!("a call under an ended scope isn't sent")
    }

    async fn batch_finished(&self, _: &BatchCtx) -> Result<(), ToolPlaneError> {
        Ok(())
    }
}

/// A chat under a scope gets its tools from a plan.
struct OneTool;

fn plan() -> Value {
    let composition = json!({
        "providers": [{"provider": "notes", "tools": [{"name": "work", "capabilities": []}]}],
        "step_transform_items": [],
    });
    json!({
        "tool_items": [{"provider": "notes", "params": {}}],
        "system_text_items": [], "step_transform_items": [],
        "composition_digest": composition_digest(&composition).unwrap(),
        "composition": composition,
    })
}

#[async_trait]
impl PlanAdmitter for OneTool {
    async fn admit(
        &self,
        plan: &Plan,
        _: &BindIdentity,
        _: Option<&SessionScope>,
    ) -> Result<Admitted, Refusal> {
        let raw: Value = serde_json::from_str(&plan.text).unwrap();
        let tool = serde_json::from_value(json!({
            "name": "work", "description": "Looks something up.",
            "input_schema": {"type": "object"}, "module": "notes",
        }))
        .unwrap();
        Ok(Admitted {
            manifest: PlanManifest {
                route_providers: Vec::new(),
                rich_ui: None,
                plan: OpaqueJson::from_json_text(plan.text.clone()).unwrap(),
                plan_identity: plan.identity.clone(),
                composition_digest: composition_digest(&raw["composition"]).unwrap(),
                fetches: Vec::new(),
                tools: Arc::new(vec![tool]),
                system_text: String::new(),
                system_digest: String::new(),
                join_version: 1,
                role_versions: Default::default(),
                declarations: Vec::new(),
            },
        })
    }
}

async fn bind(rig: &mut Rig, channel: u16) {
    let owner = Principal::Reserved {
        module_id: OWNER.into(),
    };
    let scope = ScopeStamp::new(owner.clone(), "sample-chat", 1, ScopeKind::Head)
        .with_owner_authorized(true);
    rig.bind_with_scope(channel, Some(owner), Some(scope)).await;
}

fn set_clock(dir: &Path) {
    std::fs::write(dir.join("test-clock"), json!({"now_ms": START}).to_string()).unwrap();
}

/// The frames of the subscription `stream` up to the run's end.
async fn until_the_end(rig: &mut Rig, stream: u64) -> Vec<Frame> {
    let mut frames = Vec::new();
    loop {
        let frame = rig.reply_to(stream).await;
        assert_eq!(frame.header.ty, FrameType::StreamData);
        let body: Value = serde_json::from_slice(&frame.body).unwrap();
        frames.push(frame);
        if body["unit"]["type"] == "run_finished" {
            return frames;
        }
    }
}

/// Fixes what differs from run to run: ids, digests and every reading of the clock. The order
/// and every other byte stay as they were sent.
fn fixed(body: &[u8], run: &str, head: &Value) -> String {
    let incarnation = head["incarnation"].as_str().unwrap();
    let mut text = delivery_rig::normalize_cursor_digests(body, incarnation)
        .replace("@CURSOR_DIGEST@", "0000000000000000")
        .replace(run, RUN);
    for id in ["lineage_id", "incarnation"] {
        if let Some(id) = head[id].as_str() {
            text = text.replace(id, "00000000000000000000000000000001");
        }
    }
    // Each message id begins with one that the store makes for its file.
    let file = Regex::new(r"\bg[0-9a-f]{16}\b").unwrap();
    let text = file.replace_all(&text, "g0000000000000001");
    let version = Regex::new(r#""history_version":\d+"#).unwrap();
    let text = version.replace_all(&text, r#""history_version":1"#);
    let time = Regex::new(r#"("[a-z_]+":)1[6-9]\d{11}\b"#).unwrap();
    time.replace_all(&text, format!("${{1}}{START}"))
        .into_owned()
}

/// Records what the readers see of the chat, whose only run has ended, under `case`.
async fn record(rig: &mut Rig, case: &str, run: &str, frames: &[Frame]) -> [Value; 3] {
    let mut bodies = Vec::new();
    let mut head = Value::Null;
    for (name, request) in [
        ("session.head", json!({"method":"session.head","params":{}})),
        (
            "run.status",
            json!({"method":"run.status","params":{"run_id":run}}),
        ),
        (
            "run.result",
            json!({"method":"run.result","params":{"run_id":run}}),
        ),
    ] {
        let reply = rig.request(7, request).await;
        assert_eq!(reply.header.ty, FrameType::Response, "{name}");
        let body = result(&reply);
        if name == "session.head" {
            head = body.clone();
        }
        capture(
            &format!("{case}.{name}.reply.json"),
            &fixed(&reply.body, run, &head),
        );
        bodies.push(body);
    }
    let lines: String = frames
        .iter()
        .map(|frame| fixed(&frame.body, run, &head) + "\n")
        .collect();
    capture(&format!("{case}.session.subscribe.frames.jsonl"), &lines);
    bodies.try_into().unwrap()
}

fn copy(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let to = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy(&entry.path(), &to);
        } else if let Err(error) = std::fs::copy(entry.path(), to) {
            // On Windows nobody can read a file that this process holds a lock in. Those are the
            // lock files and SQLite's shared memory, which each start makes anew.
            const ERROR_LOCK_VIOLATION: i32 = 33;
            assert!(
                cfg!(windows) && error.raw_os_error() == Some(ERROR_LOCK_VIOLATION),
                "copying {}: {error}",
                entry.path().display()
            );
        }
    }
}

/// Writes `records` to the stored chat of `rig`, which has no reader or run yet.
async fn append(rig: &Rig, records: &[Record]) {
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
    session.append(records, true).await.unwrap();
    session.close().await.unwrap();
}

#[tokio::test]
async fn scope_ended_reader_samples() {
    let mut rig = Rig::start_with_scopes("scope-ended-samples").await;
    let diagnostics = rig.failure_diagnostics();
    let dir = rig.dir.clone();
    set_clock(&dir);
    rig.registry().set_plan_admitter(Arc::new(OneTool));
    let tools = Arc::new(GoneScope::default());
    *rig.script.tool_plane.lock().unwrap() = Some(tools.clone());
    rig.script.push(&[Step::Call("look-up")]);
    bind(&mut rig, 7).await;
    bind(&mut rig, 8).await;
    let subscribe = |from: &str| json!({"method":"session.subscribe","params":{"from":from}});
    let stream = rig.request_open(8, subscribe("live")).await;
    let sent = rig
        .request(
            7,
            json!({"method":"session.send","params":{
                "send_id":"ask", "prompt":"What did I write yesterday?", "plan":plan(),
                "model":{"provider":"fake","model":"fake"},
            }}),
        )
        .await;
    let run = result(&sent)["run_id"].as_str().unwrap().to_owned();

    // The chat as it is while the run waits for its scope: both ends start from here.
    tools.asked.notified().await;
    let waiting = rig.records().await.len();
    let kept = dir.with_extension("kept");
    let _ = std::fs::remove_dir_all(&kept);
    copy(&dir, &kept);
    tools.answer.notify_one();
    let frames = until_the_end(&mut rig, stream).await;
    rig.wait_idle().await;
    let [_, status, answer] = record(&mut rig, "now", &run, &frames).await;
    assert_eq!(status["state"], "error", "{status}");
    for body in [&status, &answer] {
        assert_eq!(body["error"]["class"], "permanent", "{body}");
        assert_eq!(body["error"]["provider_code"], "scope_ended", "{body}");
    }
    let mut ending = rig.records().await.split_off(waiting);
    // The chat's idle actor and the diagnostics hold its files open, and Windows removes no open
    // file.
    assert!(rig.registry().stop_and_seal().await);
    drop(diagnostics);
    rig.finish().await;
    broca_test_support::remove_rig_dir(&dir);

    // An earlier release wrote the same records, except the end.
    let end = ending.iter_mut().find_map(|record| match record {
        Record::RunEnd(end) => Some(end),
        _ => None,
    });
    let end = end.expect("the run's end");
    end.reason = RunFinishReason::Interrupted;
    end.error = None;
    end.interrupt_reason = Some("scope_ended".into());
    std::fs::rename(&kept, &dir).unwrap();
    let idle = broca_module::actor::IDLE_TTL;
    let mut rig = Rig::open_existing_as(dir.clone(), idle, true, "runner").await;
    let _diagnostics = rig.failure_diagnostics();
    set_clock(&dir);
    append(&rig, &ending).await;
    bind(&mut rig, 7).await;
    bind(&mut rig, 8).await;
    let stream = rig.request_open(8, subscribe("start")).await;
    let frames = until_the_end(&mut rig, stream).await;
    let [_, status, answer] = record(&mut rig, "before", &run, &frames).await;
    assert_eq!(status["state"], "interrupted", "{status}");
    for body in [&status, &answer] {
        assert_eq!(body["reason"], "scope_ended", "{body}");
    }
    rig.finish().await;

    let mut names: Vec<_> = std::fs::read_dir(folder())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name != "SHA256SUMS")
        .collect();
    names.sort();
    assert_eq!(
        names.len(),
        9,
        "the eight samples and the README: {names:?}"
    );
    let sums: String = names
        .iter()
        .map(|name| {
            let bytes = std::fs::read(folder().join(name)).unwrap();
            format!("{:x}  {name}\n", Sha256::digest(bytes))
        })
        .collect();
    capture("SHA256SUMS", &sums);
}
