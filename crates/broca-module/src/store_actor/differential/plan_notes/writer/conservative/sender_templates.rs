use super::*;
use broca_provider::families::OpenAiResponses;
use serde_json::{json, Value};
use tokio::sync::Notify;

use crate::store_actor::tests::Hold;

pub(super) const NEW_DESCRIPTION: &str = "Read the contents of a file.";

fn plans() -> (broca_records::record::PlanManifest, Value) {
    let mut original = plan("Use the read tool when needed.", &["read"], None, None);
    original["senders"][0]["templates"] = json!([{"id": "news", "text": "Old notice"}]);
    let first = manifest(
        &original,
        &broca_fetch_plan::plan_identity(&original).unwrap(),
    );
    let mut refreshed = original;
    refreshed["senders"][0]["templates"] = json!([{"id": "news", "text": "New notice"}]);
    assert_ne!(
        first.plan_identity,
        broca_fetch_plan::plan_identity(&refreshed).unwrap()
    );
    (first, refreshed)
}

pub(super) fn signed_read() -> Vec<NormalizedEvent> {
    let mut step = read_step("a1");
    let NormalizedEvent::Control(ProviderControl::AssistantMessage { message }) = &mut step[0]
    else {
        panic!("the tool step must have an assistant message");
    };
    message.content.insert(
        0,
        ContentBlock::Reasoning {
            text: "Earlier thinking".into(),
            signature: Some(SIG.into()),
        },
    );
    confirmed(step)
}

pub(super) async fn accept_templates(
    module: &Module,
    policy: &str,
    plan: &Value,
    next: bool,
    active: bool,
) {
    let reply = module
        .registry
        .session_refresh(
            &module.key,
            Some(&core()),
            &SendScope::default(),
            plan.as_object().unwrap().clone(),
            policy.into(),
            1,
            Vec::new(),
            None,
            Default::default(),
        )
        .await
        .unwrap();
    assert_eq!(reply.pending.generation, 1);
    assert_eq!(reply.applies_from_next_run, next);
    assert_eq!(reply.run_in_progress, active);
}

#[derive(Clone, Copy)]
pub(super) enum NextRoute {
    Anthropic,
    Responses,
}

impl NextRoute {
    fn model(self) -> ModelHandle {
        match self {
            Self::Anthropic => ModelHandle::new("anthropic", "claude-opus-5-5"),
            Self::Responses => ModelHandle::new("openai", "gpt-6-luna"),
        }
    }

    pub(super) fn render(self, opts: &broca_protocol::CallOptions) -> Vec<u8> {
        match self {
            Self::Anthropic => AnthropicMessages.render(&config(), opts),
            Self::Responses => {
                OpenAiResponses.render(&openai_responses_frozen_config("gpt-6-luna"), opts)
            }
        }
    }
}

pub(super) async fn start(
    module: &Module,
    run: &str,
    route: NextRoute,
    first: Option<&broca_records::record::PlanManifest>,
) {
    let mut req = request(run);
    req.model = route.model();
    req.principal = Some(core());
    req.tools = None;
    req.policy_allowed = Default::default();
    let plan = first.map(|first| SendPlan {
        identity: first.plan_identity.clone(),
        manifest: Some(Arc::new(first.clone())),
        model_check: None,
    });
    let outcome = send_titled(module, run, req, None, plan).await;
    assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
}

async fn template_branch(
    route: NextRoute,
    policy: Option<&str>,
    rebuild: bool,
    catalog_changed: bool,
) -> Vec<u8> {
    let (first, next) = plans();
    let mut script = vec![signed_read(), confirmed(text_step("a2", "Read done."))];
    if matches!(route, NextRoute::Responses) {
        script.push(confirmed(text_step("a3", "Ready on Responses.")));
    }
    script.push(confirmed(text_step("a4", "Done.")));
    let (module, executor) = module_with_executor(on_route(script, &config()), true, true).await;
    module.registry.set_plan_admitter(Arc::new(Admitter));
    start(&module, "history", NextRoute::Anthropic, Some(&first)).await;
    module.closed().await;
    let select_responses = || {
        *executor.next_render_config.lock().unwrap() =
            Some(serde_json::to_value(openai_responses_frozen_config("gpt-6-luna")).unwrap());
    };
    if matches!(route, NextRoute::Responses) {
        select_responses();
        start(&module, "responses-history", route, None).await;
        module.closed().await;
    }
    if catalog_changed {
        // Each test case gets the same catalog update. Only a rebuild point may adopt it.
        let mut tool = first.tools[0].clone();
        tool.description = NEW_DESCRIPTION.into();
        executor
            .compatible_tools
            .lock()
            .unwrap()
            .push(broca_core::tool_plane::CompatibleTool {
                provider: "fixture".into(),
                tool,
                pin: broca_records::record::DispatchSchemaPin {
                    schema_digest: "a".repeat(64),
                    semantics: 1,
                    major: Some(1),
                },
            });
    }
    if let Some(policy) = policy {
        accept_templates(&module, policy, &next, policy != "on_prefix_rebuild", false).await;
    }
    if rebuild {
        flush(&module).await;
    }
    if matches!(route, NextRoute::Responses) {
        select_responses();
    }
    start(&module, "next", route, None).await;
    module.closed().await;

    let log = records(&module).await;
    let applied = log.iter().find_map(|record| match record {
        Record::RefreshApplied(apply) if apply.generation == 1 => Some(apply.applied_by.as_str()),
        _ => None,
    });
    let expected_apply = match policy {
        Some(_) if rebuild => Some("fold"),
        Some("immediately" | "notes_until_rebuild") => Some("append"),
        _ => None,
    };
    assert_eq!(applied, expected_apply);
    assert!(log
        .iter()
        .all(|record| !matches!(record, Record::PlanNotes(_) | Record::ConfigRefrozen(_))));

    let calls = executor.provider.inner.calls();
    assert_eq!(
        calls.len(),
        if matches!(route, NextRoute::Anthropic) {
            3
        } else {
            4
        }
    );
    let next_call = calls.last().unwrap();
    let body = route.render(next_call);
    let text = std::str::from_utf8(&body).unwrap();
    assert!(text.contains("file contents"), "{text}");
    assert!(text.contains("\"c1\""), "{text}");
    assert!(!text.contains("New notice"), "{text}");
    let adopts_catalog = catalog_changed && (policy == Some("immediately") || rebuild);
    assert_eq!(text.contains(NEW_DESCRIPTION), adopts_catalog, "{text}");
    if matches!(route, NextRoute::Anthropic) {
        assert_eq!(text.contains(SIG), !adopts_catalog, "{text}");
        assert_eq!(
            next_call.render_episodes.signed_floor.is_some(),
            adopts_catalog
        );
        let attempt = log
            .iter()
            .find_map(|record| match record {
                Record::Attempt(attempt) if attempt.run_id == "next" => Some(attempt),
                _ => None,
            })
            .expect("the provider recorded the next run's attempt");
        assert_eq!(attempt.signed_floor.is_some(), adopts_catalog);
    }
    body
}

#[tokio::test]
async fn sender_templates_leave_anthropic_request_bytes_and_signed_reasoning_intact() {
    let route = NextRoute::Anthropic;
    let control = template_branch(route, None, false, false).await;
    for policy in ["immediately", "notes_until_rebuild", "on_prefix_rebuild"] {
        assert_eq!(
            template_branch(route, Some(policy), false, false).await,
            control,
            "{policy}"
        );
    }
    assert_eq!(
        template_branch(route, Some("on_prefix_rebuild"), true, false).await,
        template_branch(route, None, true, false).await
    );
}

#[tokio::test]
async fn sender_templates_leave_openai_responses_request_bytes_intact() {
    let route = NextRoute::Responses;
    assert_eq!(
        template_branch(route, Some("immediately"), false, false).await,
        template_branch(route, None, false, false).await
    );
}

#[tokio::test]
async fn an_immediate_sender_template_refresh_can_take_new_tool_bytes_and_cut_claude_reasoning() {
    for route in [NextRoute::Anthropic, NextRoute::Responses] {
        let without_refresh = template_branch(route, None, false, true).await;
        let refreshed = template_branch(route, Some("immediately"), false, true).await;
        // The plan's tool and system items and their fetched values stay fixed. A full apply
        // allows catalog adoption whereas an ordinary run keeps its old wire tool declaration.
        assert_ne!(refreshed, without_refresh);
        let mut expected: Value = serde_json::from_slice(&without_refresh).unwrap();
        expected["tools"][0]["description"] = json!(NEW_DESCRIPTION);
        if matches!(route, NextRoute::Anthropic) {
            for message in expected["messages"].as_array_mut().unwrap() {
                if let Some(content) = message["content"].as_array_mut() {
                    content.retain(|block| block["signature"] != SIG);
                }
            }
        }
        assert_eq!(
            serde_json::from_slice::<Value>(&refreshed).unwrap(),
            expected
        );
        assert_eq!(
            template_branch(route, Some("notes_until_rebuild"), false, true).await,
            without_refresh
        );
    }
}

async fn active_branch(with_refresh: bool) -> Vec<u8> {
    let (first, next) = plans();
    let gate = Arc::new(Notify::new());
    let hold = Arc::new(Hold::default());
    let mut executor = on_route(
        vec![signed_read(), confirmed(text_step("a2", "Read done."))],
        &config(),
    );
    executor.provider.gate = Some(Arc::clone(&gate));
    executor.provider.hold = Some(Arc::clone(&hold));
    let (module, executor) = module_with_executor(executor, true, true).await;
    module.registry.set_plan_admitter(Arc::new(Admitter));
    start(&module, "history", NextRoute::Anthropic, Some(&first)).await;
    broca_test_support::wait_for("the first model request", hold.reached.notified(), || {
        format!("{:?}", module.registry.slot_state(&module.key))
    })
    .await;
    if with_refresh {
        accept_templates(&module, "immediately", &next, true, true).await;
    }
    gate.notify_one();
    broca_test_support::wait_for("the tool-result request", hold.reached.notified(), || {
        format!("{:?}", module.registry.slot_state(&module.key))
    })
    .await;
    gate.notify_one();
    module.closed().await;
    assert!(!records(&module).await.iter().any(|record| matches!(
        record,
        Record::RefreshApplied(_) | Record::PlanNotes(_) | Record::ConfigRefrozen(_)
    )));
    let calls = executor.provider.inner.calls();
    assert_eq!(calls.len(), 2);
    let body = NextRoute::Anthropic.render(&calls[1]);
    let text = std::str::from_utf8(&body).unwrap();
    assert!(
        text.contains(SIG) && text.contains("file contents"),
        "{text}"
    );
    body
}

#[tokio::test]
async fn a_sender_template_refresh_does_not_change_the_active_runs_next_request() {
    assert_eq!(active_branch(true).await, active_branch(false).await);
}
