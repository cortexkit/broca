#![cfg(all(debug_assertions, feature = "test-clock"))]

//! Serve-path checks and reader samples for routed tool calls.

mod delivery_rig;
#[path = "tool_routes_samples/entries.rs"]
mod entries_samples;
#[path = "tool_routes_samples/interrupted.rs"]
mod interrupted_samples;
#[path = "tool_routes_samples/stopped.rs"]
mod stopped;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use broca_core::capability::ToolManifest;
use broca_core::tool_plane::{
    BatchCtx, DispatchKey, ProviderHeldReply, ToolOpenGuard, ToolPlaneError,
};
use broca_core::{DispatchResult, ToolPlane};
use broca_fetch_plan::admit::{Admitted, DescribeAnswer, FetchError, Fetcher};
use broca_fetch_plan::{Plan, PlanAdmitter, Refusal};
use broca_protocol::{
    BindIdentity, ContentBlock, SessionScope, ToolCall, ToolCallId, ToolOutput, ToolResult,
};
use broca_session_store::record::Record;
use cortexkit_role_step_transform_provider::subscription::DeclareRequest;
use cortexkit_role_tool_provider::catalog::CatalogRequest;
use delivery_rig::{result, Rig, Step};
use serde_json::{json, Value};
use subc_protocol::FrameType;

const REMOTE: &str = "fed:0123456789abcdef0123456789abcdef:aft";
const PIN: &str = "923b083c9bcab2e3d3e07c7d9b4401688ad9f3d5e2c2f0c48fcd43052bdcb71b";

fn vectors() -> Value {
    serde_json::from_str(cortexkit_role_llm_runner::vectors::file("tool-routes.json").unwrap())
        .unwrap()
}

#[derive(Default)]
struct Catalog {
    sequential: bool,
}

#[async_trait]
impl PlanAdmitter for Catalog {
    async fn admit(
        &self,
        plan: &Plan,
        session: &BindIdentity,
        _: Option<&SessionScope>,
    ) -> Result<Admitted, Refusal> {
        let mut admitted =
            broca_fetch_plan::admit::admit(plan, self, session, Duration::from_secs(2)).await?;
        if self.sequential {
            for tool in Arc::make_mut(&mut admitted.manifest.tools) {
                tool.execution_mode = broca_protocol::request::ExecutionMode::Sequential;
            }
        }
        Ok(admitted)
    }
}

#[async_trait]
impl Fetcher for Catalog {
    async fn catalog(&self, provider: &str, request: &CatalogRequest) -> Result<Value, FetchError> {
        assert_eq!(provider, "aft");
        let request = serde_json::to_value(request).unwrap();
        let digest =
            cortexkit_role_tool_provider::catalog::composition_digest(&request["composition"])
                .unwrap();
        Ok(
            json!({"generation":"1","catalog_digest":"fixture","composition_digest":digest,
            "tools":[vectors()["unmarked"]["tool"].clone(), vectors()["marked"]["tool"].clone()]}),
        )
    }
    async fn declare(&self, provider: &str, _: &DeclareRequest) -> Result<Value, FetchError> {
        assert_eq!(provider, "route-hook");
        Ok(json!({"subscriptions":[subscription()]}))
    }
    async fn describe_compaction(&self, _: &str) -> Result<DescribeAnswer, FetchError> {
        unreachable!("fixture has no compaction item")
    }
}

#[derive(Default)]
struct FedFixture {
    targets: Mutex<HashMap<ToolCallId, String>>,
    dispatched: Mutex<Vec<(String, String, Value)>>,
    steps: Mutex<HashMap<ToolCallId, cortexkit_role_tool_provider::call::CallStep>>,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
    reject_registration: bool,
}

#[async_trait]
impl ToolPlane for FedFixture {
    async fn batch_finished(&self, _: &BatchCtx) -> Result<(), ToolPlaneError> {
        Ok(())
    }

    async fn batch_started(
        &self,
        _: &BatchCtx,
        calls: &[ToolCall],
        manifest: &ToolManifest,
    ) -> Result<(), ToolPlaneError> {
        let mut targets = self.targets.lock().unwrap();
        let mut seen = std::collections::HashSet::new();
        for call in calls {
            if !seen.insert(&call.tool_call_id) {
                continue;
            }
            match manifest.route_call(call) {
                Ok(Some(route)) => targets.insert(call.tool_call_id.clone(), route.target),
                Ok(None) => targets.insert(call.tool_call_id.clone(), "aft".into()),
                Err(_) => None,
            };
        }
        Ok(())
    }
    fn dispatch_target(&self, _: &BatchCtx, id: &ToolCallId) -> Option<String> {
        self.targets.lock().unwrap().get(id).cloned()
    }
    async fn register_dispatch_group(
        &self,
        _: &BatchCtx,
        _: &[broca_core::tool_plane::DispatchRegistration],
    ) -> Result<(), ToolPlaneError> {
        if self.reject_registration {
            return Err(ToolPlaneError::Unavailable(
                "fixture did not register intent".into(),
            ));
        }
        Ok(())
    }
    fn dispatch_schema_pin(
        &self,
        _: &BatchCtx,
        _: &ToolCallId,
        _: &str,
    ) -> Option<broca_records::record::DispatchSchemaPin> {
        Some(broca_records::record::DispatchSchemaPin {
            schema_digest: PIN.into(),
            semantics: 1,
            major: None,
        })
    }
    async fn dispatch(&self, ctx: &BatchCtx, call: &ToolCall) -> DispatchResult {
        let target = self
            .dispatch_target(ctx, &call.tool_call_id)
            .expect("a dispatched call has a target");
        self.dispatched.lock().unwrap().push((
            call.tool_call_id.0.clone(),
            target,
            call.input.parse(),
        ));
        match call.tool_call_id.0.as_str() {
            entries_samples::ANSWERED_ERROR => DispatchResult::Completed(
                ToolResult {
                    tool_call_id: call.tool_call_id.clone(),
                    output: entries_samples::answered_error(),
                    cut: None,
                    provider_error_code: None,
                    refused: false,
                    is_error: true,
                }
                .into(),
            ),
            entries_samples::PARTS => DispatchResult::Completed(
                ToolResult {
                    tool_call_id: call.tool_call_id.clone(),
                    output: entries_samples::parts(),
                    cut: None,
                    provider_error_code: None,
                    refused: false,
                    is_error: false,
                }
                .into(),
            ),
            "never" => DispatchResult::NotSent {
                reason: "fed_peer_away".into(),
            },
            "maybe" => DispatchResult::SentButOutcomeUnknown {
                reason: "fed_deadline".into(),
            },
            "cut" => {
                self.entered.notify_one();
                self.release.notified().await;
                DispatchResult::SentButOutcomeUnknown {
                    reason: "fake wire closed".into(),
                }
            }
            _ => DispatchResult::Completed(
                ToolResult {
                    tool_call_id: call.tool_call_id.clone(),
                    output: ToolOutput::Text {
                        text: "file contents".into(),
                    },
                    cut: None,
                    provider_error_code: None,
                    refused: false,
                    is_error: false,
                }
                .into(),
            ),
        }
    }

    async fn dispatch_guarded(
        &self,
        ctx: &BatchCtx,
        call: &ToolCall,
        key: Option<DispatchKey<'_>>,
        guard: &ToolOpenGuard,
    ) -> DispatchResult {
        if let Some(step) = guard.signals().call_step() {
            self.steps
                .lock()
                .unwrap()
                .insert(call.tool_call_id.clone(), step);
        }
        if call.tool_call_id.0 != "held-for-sample" {
            return self.dispatch(ctx, call).await;
        }
        let key = key.expect("the hold has a durable call key");
        let target = self
            .dispatch_target(ctx, &call.tool_call_id)
            .expect("the hold has a target");
        self.dispatched.lock().unwrap().push((
            call.tool_call_id.0.clone(),
            target.clone(),
            call.input.parse(),
        ));
        key.held_recorder
            .expect("the loop records the hold")
            .sync_held(&ProviderHeldReply {
                tool_call_id: call.tool_call_id.clone(),
                call_key: key.call_key.into(),
                module: target,
                reason: "running".into(),
                detail_digest: None,
            })
            .await
            .unwrap();
        std::future::pending().await
    }
}

fn plan(routes: bool) -> Value {
    let composition = json!({"providers":[{"provider":"aft","tools":[
        {"name":"inspect","capabilities":[]},{"name":"read","capabilities":[]}
    ]}]});
    let digest = cortexkit_role_tool_provider::catalog::composition_digest(&composition).unwrap();
    let mut plan = vectors()["plan"].clone();
    if !routes {
        plan["tool_items"][0]
            .as_object_mut()
            .unwrap()
            .remove("routes");
    }
    plan["system_text_items"] = json!([]);
    plan["step_transform_items"] = json!([]);
    plan["composition"] = composition;
    plan["composition_digest"] = json!(digest);
    plan
}

fn call(id: &str, name: &str, args: Value) -> ContentBlock {
    ContentBlock::ToolCall(ToolCall {
        tool_call_id: ToolCallId(id.into()),
        tool_name: name.into(),
        input: args.into(),
        thought_signature: None,
        provider_state: None,
    })
}

async fn send(rig: &mut Rig, plan: Value, resume: bool) -> String {
    send_with_catalog(rig, plan, resume, Catalog::default()).await
}

async fn send_with_catalog(rig: &mut Rig, plan: Value, resume: bool, catalog: Catalog) -> String {
    rig.registry().set_plan_admitter(Arc::new(catalog));
    let mut params = json!({"prompt":"read the notes", "send_id":"route-sample", "plan":plan,
        "model":{"provider":"fake","model":"fake"}});
    if resume {
        params["on_restart"] = json!("resume");
    }
    if params["plan"]
        .get("compaction_item")
        .is_some_and(|item| !item.is_null())
    {
        params["context_limit"] = json!(200_000);
    }
    let reply = rig
        .request(7, json!({"method":"session.send","params":params}))
        .await;
    result(&reply)["run_id"].as_str().unwrap().to_owned()
}

#[tokio::test]
async fn tool_routes_legacy_render_keeps_exact_tool_bytes() {
    let mut rig = Rig::start("routes-legacy-render").await;
    rig.script.push(&[Step::Text("done")]);
    send(&mut rig, plan(false), false).await;
    rig.wait_for_finished(1).await;
    let body: Value = serde_json::from_slice(&rig.script.rendered.lock().unwrap()[0]).unwrap();
    assert_eq!(
        serde_json::to_string(&body["tools"]).unwrap(),
        r#"[{"function":{"description":"","name":"inspect","parameters":{"properties":{"machine":{"type":"string"}},"type":"object"}},"type":"function"},{"function":{"description":"","name":"read","parameters":{"properties":{"path":{"type":"string"}},"required":["path"],"type":"object"}},"type":"function"}]"#
    );
    rig.finish().await;
}

#[tokio::test]
async fn tool_routes_call_step_keeps_model_order_and_groups_by_the_routed_provider() {
    broca_protocol::serve_tool_routes_for_test();
    let mut rig = Rig::start("routes-call-step").await;
    let transport = Arc::new(FedFixture::default());
    *rig.script.tool_plane.lock().unwrap() = Some(transport.clone());
    let v = vectors();
    rig.script.push(&[
        Step::Stream(vec![
            call(
                "first",
                "read",
                v["default_dispatch"]["model_arguments"].clone(),
            ),
            call("routed", "read", v["model_arguments"].clone()),
            call(
                "last",
                "read",
                v["default_dispatch"]["model_arguments"].clone(),
            ),
        ]),
        Step::Text("done"),
    ]);
    send_with_catalog(&mut rig, plan(true), false, Catalog { sequential: true }).await;
    rig.wait_for_finished(1).await;
    let records = rig.records().await;
    let message_id = records
        .iter()
        .find_map(|record| match record {
            Record::StepStart(start) => start.mid.as_deref(),
            _ => None,
        })
        .unwrap();
    assert_eq!(
        transport
            .dispatched
            .lock()
            .unwrap()
            .iter()
            .map(|(id, module, _)| (id.as_str(), module.as_str()))
            .collect::<Vec<_>>(),
        [("first", "aft"), ("routed", REMOTE), ("last", "aft")],
    );
    {
        let steps = transport.steps.lock().unwrap();
        assert_eq!(steps.len(), 3);
        for (index, id, earlier) in [
            (0, "first", &[][..]),
            (1, "routed", &[][..]),
            (2, "last", &[0][..]),
        ] {
            let step = &steps[&ToolCallId(id.into())];
            assert_eq!(step.message_id, message_id);
            assert_eq!(step.index, index);
            assert_eq!(step.earlier, earlier);
            assert_eq!(
                step.done, earlier,
                "sequential dispatch waits for the durable result"
            );
        }
    }
    rig.finish().await;
}

#[tokio::test]
async fn tool_routes_serve_reads_keep_the_transcript_and_stripped_intents() {
    broca_protocol::serve_tool_routes_for_test();
    let mut rig = Rig::start("routes-serve-samples").await;
    let transport = Arc::new(FedFixture::default());
    *rig.script.tool_plane.lock().unwrap() = Some(transport.clone());
    let v = vectors();
    let mut calls = ["model-call-1", "never", "maybe"]
        .into_iter()
        .map(|id| call(id, "read", v["model_arguments"].clone()))
        .collect::<Vec<_>>();
    for (index, sample) in v["invalid_calls"].as_array().unwrap().iter().enumerate() {
        calls.push(call(
            &format!("invalid-{index}"),
            "read",
            sample["arguments"].clone(),
        ));
    }
    calls.push(call(
        "model-call-2",
        "read",
        v["default_dispatch"]["model_arguments"].clone(),
    ));
    calls.push(call(
        "unmarked",
        "inspect",
        json!({"machine":"not a runner argument"}),
    ));
    calls.push(call("never", "read", v["dispatch"]["arguments"].clone()));
    rig.script.push(&[Step::Stream(calls), Step::Text("done")]);
    let run = send(&mut rig, plan(true), false).await;
    rig.wait_for_finished(1).await;
    let records = rig.records().await;
    let intent = records
        .iter()
        .find_map(|record| match record {
            Record::ToolIntent(intent) if intent.tool_call_id.0 == "model-call-1" => Some(intent),
            _ => None,
        })
        .expect("routed intent");
    assert_eq!(intent.module_id.as_deref(), Some(REMOTE));
    assert_eq!(
        intent.args.as_ref().unwrap().parse(),
        v["dispatch"]["arguments"]
    );
    assert_eq!(transport.dispatched.lock().unwrap().len(), 5);
    for (index, sample) in v["invalid_calls"].as_array().unwrap().iter().enumerate() {
        let id = format!("invalid-{index}");
        assert!(!records.iter().any(
            |record| matches!(record, Record::ToolIntent(intent) if intent.tool_call_id.0 == id)
        ));
        assert!(records.iter().any(|record| matches!(record, Record::ToolReply(reply)
            if reply.result.tool_call_id.0 == id && reply.result.output.model_text() == sample["text"].as_str().unwrap())));
    }
    let read = rig
        .request(
            7,
            json!({"method":"session.read","params":{"include_display_facts":true}}),
        )
        .await;
    let tool_calls = rig
        .request(
            7,
            json!({"method":"run.tool_calls","params":{"run_id":run}}),
        )
        .await;
    assert_eq!(read.header.ty, FrameType::Response);
    assert_eq!(tool_calls.header.ty, FrameType::Response);
    let page = result(&read);
    let assistant = page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| {
            entry["tool_calls"]
                .as_array()
                .is_some_and(|calls| !calls.is_empty())
        })
        .unwrap();
    assert_eq!(
        assistant["tool_calls"][0]["tool_route"],
        v["read"]["tool_route"]
    );
    assert_eq!(assistant["tool_calls"][0]["dispatched_to"], REMOTE);
    assert!(assistant["message"]["content"]
        .to_string()
        .contains(r#""machine":"laptop""#));
    assert!(page["messages"]
        .to_string()
        .contains(v["ran_on_part"]["text"].as_str().unwrap()));
    let calls = result(&tool_calls)["calls"].as_array().unwrap().clone();
    let find = |id: &str| {
        calls
            .iter()
            .find(|call| call["tool_call_id"] == id)
            .unwrap()
    };
    assert_eq!(find("model-call-1")["args"], v["dispatch"]["arguments"]);
    assert_eq!(find("model-call-1")["tool_route"], v["read"]["tool_route"]);
    assert_eq!(
        find("model-call-2")["args"],
        v["default_dispatch"]["arguments"]
    );
    assert!(find("model-call-2").get("tool_route").is_none());
    assert_eq!(
        find("unmarked")["args"],
        json!({"machine":"not a runner argument"})
    );
    assert_eq!(find("never")["outcome"], "refused");
    assert!(find("never").get("dispatched_to").is_none());
    assert_eq!(find("never")["args"], v["dispatch"]["arguments"]);
    let unsent = records
        .iter()
        .find_map(|record| match record {
            Record::ToolOutcome(outcome)
                if outcome.tool_call_id.0 == "never" && outcome.unsent_intent_key.is_some() =>
            {
                Some(outcome)
            }
            _ => None,
        })
        .expect("intent-backed never-sent terminal");
    assert_eq!(find("never")["call_key"], json!(unsent.unsent_intent_key));
    let copies: Vec<_> = calls
        .iter()
        .filter(|call| call["tool_call_id"] == "never")
        .collect();
    assert_eq!(copies.len(), 2);
    assert_ne!(copies[0]["call_key"], copies[1]["call_key"]);
    assert!(assistant["tool_calls"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|call| call["tool_call_id"] == "never")
        .all(|call| call.get("tool_route").is_none()));
    assert_eq!(find("maybe")["outcome"], "indeterminate");
    assert_eq!(find("maybe")["dispatched_to"], REMOTE);
    if std::env::var_os("BROCA_CAPTURE_TOOL_ROUTES").is_some() {
        let terminal = serde_json::to_vec(unsent).unwrap();
        let [interrupted_read, interrupted_calls, interrupted_terminal, interrupted_entries] =
            interrupted_samples::read_interrupted_successor().await;
        let [parts_read, parts_calls, parts_entries] =
            entries_samples::read_answer(entries_samples::PARTS).await;
        let [error_read, error_calls, error_entries] =
            entries_samples::read_answer(entries_samples::ANSWERED_ERROR).await;
        write_samples(&[
            ("session_read.reply.json", &read.body),
            ("run_tool_calls.reply.json", &tool_calls.body),
            ("unsent_tool_outcome.record.json", &terminal),
            ("interrupted_session_read.reply.json", &interrupted_read),
            ("interrupted_run_tool_calls.reply.json", &interrupted_calls),
            (
                "interrupted_tool_outcome.record.json",
                &interrupted_terminal,
            ),
            ("entries_parts.json", &parts_entries),
            ("entries_answered_error.json", &error_entries),
            ("entries_interrupted.json", &interrupted_entries),
            ("session_read_parts.reply.json", &parts_read),
            ("run_tool_calls_parts.reply.json", &parts_calls),
            ("session_read_answered_error.reply.json", &error_read),
            ("run_tool_calls_answered_error.reply.json", &error_calls),
        ]);
    }
    rig.finish().await;
}

#[tokio::test]
async fn tool_routes_registration_failure_is_intent_backed_but_never_dispatched() {
    broca_protocol::serve_tool_routes_for_test();
    let mut rig = Rig::start("routes-registration-refusal").await;
    let transport = Arc::new(FedFixture {
        reject_registration: true,
        ..Default::default()
    });
    *rig.script.tool_plane.lock().unwrap() = Some(transport.clone());
    rig.script.push(&[
        Step::Stream(vec![call(
            "unsent",
            "read",
            vectors()["model_arguments"].clone(),
        )]),
        Step::Text("done"),
    ]);
    let run = send(&mut rig, plan(true), false).await;
    rig.wait_for_finished(1).await;
    let response = rig
        .request(
            7,
            json!({"method":"run.tool_calls","params":{"run_id":run}}),
        )
        .await;
    let calls = result(&response);
    assert_eq!(calls["calls"][0]["outcome"], "refused");
    assert!(calls["calls"][0].get("dispatched_to").is_none());
    assert!(calls["calls"][0].get("tool_route").is_none());
    assert!(rig
        .records()
        .await
        .iter()
        .any(|r| matches!(r, Record::ToolOutcome(o) if o.unsent_intent_key.is_some())));
    assert!(transport.dispatched.lock().unwrap().is_empty());
    rig.finish().await;
}

fn write_samples(samples: &[(&str, &[u8])]) {
    use sha2::{Digest, Sha256};
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../.cortexkit/internal-docs/samples/tool-routes-1128");
    std::fs::create_dir_all(&dir).unwrap();
    let mut sums = Vec::new();
    for (name, bytes) in samples {
        std::fs::write(dir.join(name), bytes).unwrap();
        sums.push(format!("{:x}  {name}\n", Sha256::digest(bytes)));
    }
    sums.sort();
    std::fs::write(dir.join("SHA256SUMS"), sums.concat()).unwrap();
}

#[tokio::test]
async fn tool_routes_crash_cut_after_send_does_not_resend() {
    broca_protocol::serve_tool_routes_for_test();
    // A short idle close lets the session actor drop its files soon after the run ends, so the
    // folder can be replaced by the crash copy below (Windows can't remove a folder whose files
    // are open, and the default idle close keeps them open for minutes).
    let mut rig = Rig::start_with_idle_ttl("routes-cut", Duration::from_millis(100)).await;
    let transport = Arc::new(FedFixture::default());
    *rig.script.tool_plane.lock().unwrap() = Some(transport.clone());
    rig.script.push(&[Step::Stream(vec![call(
        "cut",
        "read",
        vectors()["model_arguments"].clone(),
    )])]);
    let run_id = send(&mut rig, plan(true), true).await;
    broca_test_support::event_timeout(
        "routed request reached the fake transport",
        transport.entered.notified(),
        String::new,
    )
    .await
    .unwrap();
    let records = rig.records().await;
    assert!(records
        .iter()
        .any(|record| matches!(record, Record::ToolIntent(intent)
        if intent.tool_call_id.0 == "cut" && intent.module_id.as_deref() == Some(REMOTE))));
    assert!(!records
        .iter()
        .any(|record| matches!(record, Record::ToolOutcome(_))));
    let dir = rig.dir.clone();
    let image = dir.with_extension("cut-image");
    let _ = std::fs::remove_dir_all(&image);
    copy_crash_image(&dir, &image);
    transport.release.notify_one();
    rig.wait_for_finished(1).await;
    rig.finish().await;
    // The session's project root sits inside the rig folder, so the copy must move back to the
    // same path. On Windows the folder can't be removed while the session actor still holds its
    // files, which it drops at its idle close.
    remove_once_released(&dir).await;
    std::fs::rename(image, &dir).unwrap();

    let mut rig = Rig::open_existing_as(dir, Duration::from_millis(100), false, "runner").await;
    *rig.script.tool_plane.lock().unwrap() = Some(transport.clone());
    rig.registry().enable_restart_resumes();
    let sweep = rig.registry().recover_store_crash_orphans().await.unwrap();
    assert_eq!((sweep.recovered, sweep.failed.len()), (1, 0), "{sweep:?}");
    rig.wait_for_finished(1).await;
    let response = rig
        .request(
            7,
            json!({"method":"run.tool_calls","params":{"run_id":run_id}}),
        )
        .await;
    let calls = result(&response);
    assert_eq!(calls["calls"][0]["outcome"], "indeterminate");
    assert_eq!(calls["calls"][0]["dispatched_to"], REMOTE);
    assert_eq!(
        transport.dispatched.lock().unwrap().len(),
        1,
        "recovery re-sent a dispatched call"
    );
    rig.finish().await;
}

/// Remove `dir`, retrying while files in it are still held open, and fail after ten seconds.
async fn remove_once_released(dir: &std::path::Path) {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        match std::fs::remove_dir_all(dir) {
            Ok(()) => return,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return,
            Err(error) if std::time::Instant::now() >= deadline => {
                panic!("remove {}: {error}", dir.display())
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
        }
    }
}

fn copy_crash_image(from: &std::path::Path, to: &std::path::Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let dest = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_crash_image(&entry.path(), &dest);
        } else if let Err(error) = std::fs::copy(entry.path(), &dest) {
            if cfg!(windows) && error.raw_os_error() == Some(33) {
                // An OS lock holds no session data and disappears on a process crash.
                std::fs::File::create(dest).unwrap();
            } else {
                panic!("copy {}: {error}", entry.path().display());
            }
        }
    }
}

fn subscription() -> Value {
    json!({"hook":"pre_tool", "phase":"mutate", "ops":[], "on_unavailable":"refuse", "budget_ms":1000})
}

struct Rewrite;

#[async_trait]
impl broca_core::HookPlane for Rewrite {
    async fn hook(
        &self,
        provider: &str,
        _: &BindIdentity,
        _: Option<&SessionScope>,
        call: cortexkit_role_step_transform_provider::hook::HookCall,
    ) -> Result<
        cortexkit_role_step_transform_provider::answer::HookAnswer,
        broca_core::HookUnavailable,
    > {
        use cortexkit_role_step_transform_provider::answer::HookAnswer;
        assert_eq!(provider, "route-hook");
        let call = serde_json::to_value(call).unwrap();
        assert_eq!(call["input"], json!({"path":"notes.txt"}));
        Ok(HookAnswer::Mutate {
            input: json!({"path":"rewritten.txt"}),
            note: None,
        })
    }
}

#[tokio::test]
async fn tool_routes_hook_rewrites_arguments_but_not_the_original_target() {
    broca_protocol::serve_tool_routes_for_test();
    let mut rig = Rig::start("routes-hook").await;
    let transport = Arc::new(FedFixture::default());
    *rig.script.tool_plane.lock().unwrap() = Some(transport.clone());
    rig.set_hook_plane(Arc::new(Rewrite));
    let mut plan = plan(true);
    let items = json!([{"provider":"route-hook","preset":"head","params":{},"subscriptions":[subscription()]}]);
    plan["step_transform_items"] = items.clone();
    plan["composition"]["step_transform_items"] = items;
    plan["composition"]["providers"]
        .as_array_mut()
        .unwrap()
        .push(json!({"provider":"route-hook","tools":[]}));
    plan["composition_digest"] = json!(cortexkit_role_tool_provider::catalog::composition_digest(
        &plan["composition"]
    )
    .unwrap());
    rig.script.push(&[
        Step::Stream(vec![call(
            "rewrite",
            "read",
            vectors()["model_arguments"].clone(),
        )]),
        Step::Text("done"),
    ]);
    send(&mut rig, plan, false).await;
    rig.wait_for_finished(1).await;
    assert_eq!(
        *transport.dispatched.lock().unwrap(),
        vec![(
            "rewrite".into(),
            REMOTE.into(),
            json!({"path":"rewritten.txt"})
        )]
    );
    rig.finish().await;
}
