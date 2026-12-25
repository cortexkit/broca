use std::sync::{Arc, Mutex};

use super::post_assistant;
use broca_core::hooks::{HookPlan, HookPlane, HookRuntime, HookUnavailable};
use broca_protocol::{
    content::{AssistantMessage, ContentBlock, EncryptedReasoningFormat, ToolCall},
    BindIdentity, MessageId, SessionScope, ToolCallId,
};
use broca_records::record::{FrozenDeclaration, OpaqueJson, PlanManifest};
use cortexkit_role_step_transform_provider::{
    answer::HookAnswer,
    hook::{HookCall, Subject},
};
use serde_json::json;

#[derive(Default)]
struct Capture(Mutex<Vec<Vec<String>>>);

#[async_trait::async_trait]
impl HookPlane for Capture {
    async fn hook(
        &self,
        _provider: &str,
        _bind: &BindIdentity,
        _scope: Option<&SessionScope>,
        call: HookCall,
    ) -> Result<HookAnswer, HookUnavailable> {
        let Subject::PostAssistant { blocks, .. } = call.subject else {
            panic!("expected a post-assistant call");
        };
        self.0.lock().unwrap().push(blocks);
        Ok(HookAnswer::Ops {
            ops: serde_json::from_value(json!([{"op": "append", "block": 0, "text": " edited"}]))
                .unwrap(),
        })
    }
}

fn post_assistant_plan() -> HookPlan {
    let subscriptions = json!([
        {"hook": "post_assistant", "ops": ["append"], "on_unavailable": "pass", "budget_ms": 500}
    ]);
    let opaque = |value: serde_json::Value| OpaqueJson::from_json_text(value.to_string()).unwrap();
    let manifest = PlanManifest {
        rich_ui: None,
        plan: opaque(
            json!({"step_transform_items": [{"provider": "editor", "subscriptions": subscriptions}]}),
        ),
        route_providers: Vec::new(),
        plan_identity: String::new(),
        composition_digest: String::new(),
        fetches: Vec::new(),
        tools: Arc::default(),
        system_text: String::new(),
        system_digest: String::new(),
        join_version: 1,
        role_versions: Default::default(),
        declarations: vec![FrozenDeclaration {
            provider: "editor".into(),
            answer: opaque(json!({"subscriptions": subscriptions})),
        }],
    };
    HookPlan::from_manifest(&manifest).unwrap()
}

#[tokio::test]
async fn whole_chat_text_and_reasoning_positions_do_not_change_hook_blocks() {
    let capture = Arc::new(Capture::default());
    let plane: Arc<dyn HookPlane> = capture.clone();
    let plan = post_assistant_plan();
    let bind = BindIdentity {
        project_root: "/project".into(),
        harness: "test".into(),
        session: "session".into(),
    };
    let runtime = HookRuntime {
        plan: &plan,
        plane: &plane,
        bind: &bind,
        scope: None,
        cancel: None,
        stop: None,
    };

    for reason in [
        ContentBlock::Reasoning {
            text: "Think twice.".into(),
            signature: None,
        },
        ContentBlock::RedactedReasoning {
            data: json!({"reasoning": "Think twice.", "reasoning_details": []})
                .to_string()
                .into(),
            provider_format: Some(EncryptedReasoningFormat::OpenRouter),
        },
    ] {
        for with_call in [false, true] {
            let mut today = AssistantMessage {
                message_id: MessageId("reply".into()),
                content: vec![
                    reason.clone(),
                    ContentBlock::Text {
                        text: "Look here.".into(),
                    },
                ],
            };
            if with_call {
                today.content.push(ContentBlock::ToolCall(ToolCall {
                    tool_call_id: ToolCallId("call_1".into()),
                    tool_name: "get_time".into(),
                    input: json!({"timezone": "Europe/Madrid"}).into(),
                    thought_signature: None,
                    provider_state: None,
                }));
            }
            let mut candidate = today.clone();
            candidate.content.swap(0, 1);
            post_assistant(&runtime, "run", 1, &mut today).await;
            post_assistant(&runtime, "run", 1, &mut candidate).await;

            let inputs = std::mem::take(&mut *capture.0.lock().unwrap());
            assert_eq!(inputs, [vec!["Look here."], vec!["Look here."]]);
            assert_eq!(
                today.content[1],
                ContentBlock::Text {
                    text: "Look here. edited".into()
                }
            );
            candidate.content.swap(0, 1);
            assert_eq!(today, candidate);
        }
    }
}
