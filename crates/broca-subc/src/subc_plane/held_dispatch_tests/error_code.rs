//! A held call's late `tool-result/v1` error and its own `errorCode`, before and after hooks.

use super::*;
use broca_core::hooks::{HookAnswer, HookCall, HookPlan, HookPlane, HookRuntime, HookUnavailable};
use broca_core::{PostToolCall, UncutResult};
use broca_protocol::{BindIdentity, SessionScope, ToolOutput};
use cortexkit_role_step_transform_provider::answer::Operation;

struct ReplaceHook;

#[async_trait]
impl HookPlane for ReplaceHook {
    async fn hook(
        &self,
        _: &str,
        _: &BindIdentity,
        _: Option<&SessionScope>,
        _: HookCall,
    ) -> Result<HookAnswer, HookUnavailable> {
        Ok(HookAnswer::Ops {
            ops: vec![Operation::Replace {
                block: 0,
                value: "masked late failure".into(),
                note: None,
            }],
        })
    }
}

fn hook_plan() -> HookPlan {
    let subscriptions = json!([{"hook": "post_tool", "tools": ["tool"],
        "ops": ["replace"], "on_unavailable": "refuse", "budget_ms": 5000}]);
    let manifest: PlanManifest = serde_json::from_value(json!({
        "plan": json!({
            "step_transform_items": [{"provider": "hook", "subscriptions": subscriptions}],
            "user_grants": [{"module": "hook", "hook": "post_tool", "tools": ["tool"], "ops": ["replace"]}],
        }).to_string(),
        "plan_identity": "", "composition_digest": "",
        "tools": [{"name": "tool", "module": "files", "description": "", "input_schema": {}}],
        "fetches": [{"provider": "files", "catalog_digest": "", "tools": [],
            "result_ops": {"tool": ["replace"]}}],
        "system_text": "", "system_digest": "", "join_version": 1, "role_versions": {},
    }))
    .map(|mut manifest: PlanManifest| {
        manifest.declarations = vec![broca_records::record::FrozenDeclaration {
            provider: "hook".into(),
            answer: OpaqueJson::from_json_text(
                json!({"subscriptions": subscriptions}).to_string(),
            )
            .unwrap(),
        }];
        manifest
    })
    .unwrap();
    HookPlan::from_manifest(&manifest).unwrap()
}

async fn settle_late(uncut: UncutResult, with_hook: bool) -> ToolResult {
    let call = PostToolCall {
        run_id: "run",
        step_id: 1,
        tool: "tool",
        call_key: "lineage:1",
    };
    if !with_hook {
        return uncut.settle(None, None, call).await.result;
    }
    let plan = hook_plan();
    let plane: Arc<dyn HookPlane> = Arc::new(ReplaceHook);
    let runtime = HookRuntime {
        plan: &plan,
        plane: &plane,
        bind: &ctx().bind,
        scope: None,
        cancel: None,
        stop: None,
    };
    uncut.settle(Some(&runtime), None, call).await.result
}

#[tokio::test]
async fn held_late_error_keeps_its_code_with_and_without_post_tool_hooks() {
    for (with_hook, expected_text) in [(false, "late failure"), (true, "masked late failure")] {
        let rig = Rig::new(true, true, true, true);
        rig.held();
        *rig.late_reply.lock().unwrap() = Some(json!({
            "content": [{"type": "text", "text": "late failure"}],
            "isError": true,
            "errorCode": "not_found",
        }));
        let plane = rig.plane(true);
        let ctx = ctx();
        let call = call("held-late-code");
        let manifest = manifest_declaring(true, true);
        plane
            .batch_started(&ctx, std::slice::from_ref(&call), &manifest)
            .await
            .unwrap();
        plane
            .register_dispatch_group(&ctx, &[registration(&call, "lineage:1", false)])
            .await
            .unwrap();
        let DispatchResult::Completed(uncut) = plane
            .dispatch_keyed(
                &ctx,
                &call,
                DispatchKey {
                    call_key: "lineage:1",
                    held_recorder: Some(rig.as_ref()),
                },
            )
            .await
        else {
            panic!("held call must complete with its late result")
        };
        assert!(
            rig.held_synced.load(Ordering::SeqCst),
            "hold was recorded first"
        );

        let result = settle_late(uncut, with_hook).await;
        assert!(result.is_error);
        assert_eq!(result.cut, None);
        assert_eq!(result.provider_error_code.as_deref(), Some("not_found"));
        assert_eq!(result.output, ToolOutput::error(expected_text));
        assert!(!result.output.model_text().contains("not_found"));
        assert!(!result.output.model_text().contains("SECRET INTERIM"));
    }
}
