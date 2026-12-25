//! What a hook on a tool's result is given of the provider's reply beside its text, and where the
//! whole text of a cut result is saved.

use super::*;
use broca_core::hooks::{HookAnswer, HookCall, HookPlan, HookPlane, HookRuntime, HookUnavailable};
use broca_core::saved_output::OutputFolder;
use broca_core::{PostToolCall, UncutResult};
use cortexkit_role_llm_runner::saved_output;

/// Keeps the one request it gets and changes nothing.
#[derive(Default)]
struct Reader(Mutex<Option<serde_json::Value>>);

#[async_trait]
impl HookPlane for Reader {
    async fn hook(
        &self,
        _: &str,
        _: &BindIdentity,
        _: Option<&SessionScope>,
        call: HookCall,
    ) -> Result<HookAnswer, HookUnavailable> {
        *self.0.lock().unwrap() = Some(serde_json::to_value(&call).unwrap());
        Ok(HookAnswer::Pass)
    }
}

/// The request that a hook with `reads_structured` gets about `result`.
async fn request_about(result: UncutResult) -> serde_json::Value {
    let subscriptions = json!([{"hook": "post_tool", "tools": ["tool"], "ops": ["append"],
        "on_unavailable": "refuse", "budget_ms": 5000, "reads_structured": true}]);
    let manifest: PlanManifest = serde_json::from_value(json!({
        "plan": json!({"step_transform_items": [
            {"provider": "reader", "subscriptions": subscriptions}
        ]}).to_string(),
        "plan_identity": "", "composition_digest": "", "tools": [], "fetches": [],
        "system_text": "", "system_digest": "", "join_version": 1, "role_versions": {},
    }))
    .map(|mut manifest: PlanManifest| {
        let answer = json!({"subscriptions": subscriptions}).to_string();
        manifest.declarations = vec![broca_records::record::FrozenDeclaration {
            provider: "reader".into(),
            answer: OpaqueJson::from_json_text(answer).unwrap(),
        }];
        manifest
    })
    .unwrap();
    let plan = HookPlan::from_manifest(&manifest).unwrap();
    let reader = Arc::new(Reader::default());
    let plane: Arc<dyn HookPlane> = reader.clone();
    let runtime = HookRuntime {
        plan: &plan,
        plane: &plane,
        bind: &ctx().bind,
        scope: None,
        cancel: None,
        stop: None,
    };
    let call = PostToolCall {
        run_id: "run",
        step_id: 1,
        tool: "tool",
        call_key: "lineage:1",
    };
    let settled = result.settle(Some(&runtime), None, call).await;
    let kept = serde_json::to_string(&settled.result).unwrap();
    assert!(!kept.contains("for programs"), "{kept}");
    let request = reader.0.lock().unwrap().take();
    request.expect("the hook is asked")
}

fn reply() -> serde_json::Value {
    json!({
        "content": [{"type": "text", "text": "for the model"}],
        "structuredContent": {"found": "for programs"},
    })
}

async fn dispatched(rig: &Arc<Rig>, format: Option<&str>) -> DispatchResult {
    let plane = rig.plane(true);
    let (ctx, call) = (ctx(), call("call"));
    let manifest = manifest_with_yield(format, true, true);
    plane
        .batch_started(&ctx, std::slice::from_ref(&call), &manifest)
        .await
        .unwrap();
    plane
        .register_dispatch_group(&ctx, &[registration(&call, "lineage:1", false)])
        .await
        .unwrap();
    let key = DispatchKey {
        call_key: "lineage:1",
        held_recorder: Some(rig.as_ref()),
    };
    plane.dispatch_keyed(&ctx, &call, key).await
}

/// On every way a reply comes in, its data goes to the hook, and the text the hook gets has none.
#[tokio::test]
async fn a_hook_gets_the_data_of_an_answer_an_interim_and_a_late_result() {
    let mut results = Vec::new();
    for format in [None, Some("tool-result/v1")] {
        let rig = Rig::new(true, true, true, true);
        *rig.reply.lock().unwrap() = reply();
        let DispatchResult::Completed(result) = dispatched(&rig, format).await else {
            panic!("the call is answered");
        };
        results.push(result);
    }

    let rig = Rig::new(true, true, true, true);
    rig.person_yield.store(true, Ordering::SeqCst);
    let mut interim = reply();
    interim["held"] = json!({"reason": "running", "yielded": true});
    *rig.reply.lock().unwrap() = interim;
    let DispatchResult::Yielded { result, .. } = dispatched(&rig, Some("tool-result/v1")).await
    else {
        panic!("the call is handed back");
    };
    results.push(result);

    use cortexkit_role_tool_provider::late_results::{kinds, LateEntry};
    let mut late = LateEntry::new(
        kinds::RESULT,
        "reserved:broca",
        "ref",
        1,
        "reserved:broca",
        "lineage:1",
        "event-1",
        1,
    );
    late.result = Some(reply());
    let id = ToolCallId("call".into());
    results.push(crate::late_results::late_entry_tool_result(&id, &late).unwrap());

    assert_eq!(results.len(), 4);
    for (at, result) in results.into_iter().enumerate() {
        let request = request_about(result).await;
        assert_eq!(
            request["structured"],
            json!({"found": "for programs"}),
            "{at}"
        );
        assert_eq!(request["blocks"], json!(["for the model"]), "{at}");
    }
}

/// Data is an object. Anything else in its place isn't passed on, and the reply still counts.
#[tokio::test]
async fn a_reply_with_something_else_for_data_is_an_answer_without_data() {
    for format in [None, Some("tool-result/v1")] {
        let rig = Rig::new(true, true, true, true);
        let mut listed = reply();
        listed["structuredContent"] = json!(["for programs"]);
        *rig.reply.lock().unwrap() = listed;
        let DispatchResult::Completed(result) = dispatched(&rig, format).await else {
            panic!("the call is answered");
        };
        let request = request_about(result).await;
        assert!(request.get("structured").is_none(), "{request}");
        assert_eq!(request["blocks"], json!(["for the model"]));
    }
}

/// A plan with one tool of `provider` that opens saved outputs, and with `hooked` a hook of the same
/// module.
fn reader_plan(provider: &str, hooked: bool) -> ToolManifest {
    let hooks = if hooked {
        json!([{"provider": provider}])
    } else {
        json!([])
    };
    let tool = json!({"name": "open", "description": "", "input_schema": {}, "module": provider,
        "execution_mode": "parallel"});
    let manifest: PlanManifest = serde_json::from_value(json!({
        "plan": json!({"step_transform_items": hooks, "composition": {"providers": [
            {"provider": provider, "tools": [{"name": "open", "capabilities": ["output.read/v1"]}]}
        ]}}).to_string(),
        "plan_identity": "", "composition_digest": "", "tools": [tool], "fetches": [],
        "system_text": "", "system_digest": "", "join_version": 1, "role_versions": {},
    }))
    .unwrap();
    ToolManifest::from_tools(manifest.tools.to_vec())
        .with_plan_manifest(&manifest)
        .unwrap()
}

/// The tool finds the file by the harness and session of its own route, so the file lies where the
/// route to that tool says.
#[tokio::test]
async fn an_output_is_saved_for_the_route_of_the_tool_that_opens_it() {
    let rig = Rig::new(true, true, true, true);
    let data = broca_test_support::scratch_root()
        .join(format!("subc-saved-output-{}", std::process::id()));
    std::fs::create_dir_all(&data).unwrap();
    let plane = rig
        .plane(true)
        .with_output_folder(OutputFolder::new(&data).unwrap());
    let long = || {
        UncutResult::from(ToolResult {
            tool_call_id: ToolCallId("call".into()),
            output: ToolOutput::Text {
                text: "line\n".repeat(2_500).into(),
            },
            cut: None,
            provider_error_code: None,
            refused: false,
            is_error: false,
        })
    };
    for (at, (provider, hooked, chat, route)) in [
        ("provider", false, "broca", "runner"),
        ("aft", false, "broca", "broca"),
        ("aft", false, "opencode", "runner"),
        ("aft", true, "opencode", "opencode"),
    ]
    .into_iter()
    .enumerate()
    {
        let session = format!("session-{at}");
        let bind = BindIdentity::new("/project", chat, session.as_str());
        let saver = plane
            .output_saver(&bind, &reader_plan(provider, hooked))
            .await
            .expect("the plan has a tool that opens the file");
        let call = PostToolCall {
            run_id: "run",
            step_id: 1,
            tool: "tool",
            call_key: "lineage:1",
        };
        long().settle(None, Some(&saver), call).await;
        let folder = saved_output::folder(&data, "broca", route, &session).unwrap();
        let file = folder.join(saved_output::file_name("lineage:1"));
        assert!(file.exists(), "{provider} for a chat of {chat}");
    }

    let bind = ctx().bind;
    assert!(plane.output_saver(&bind, &manifest()).await.is_none());
    let without_folder = rig.plane(true);
    let plan = reader_plan("aft", false);
    assert!(without_folder.output_saver(&bind, &plan).await.is_none());
    std::fs::remove_dir_all(data).unwrap();
}
