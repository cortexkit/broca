use super::*;

const A: &str = "test-standard-only";
const B: &str = "test-other-fast";
const ORIGINAL: &str = "Original fixture instructions.";
const TRIAL: &str = "Instructions staged for the trial.";
const NEWER: &str = "Instructions accepted while the trial was answering.";

#[derive(Default)]
struct ModelRouter(Mutex<Vec<Value>>, Option<[&'static str; 2]>);

#[async_trait::async_trait]
impl RoutingTransport for ModelRouter {
    async fn capability(
        &self,
        name: &str,
    ) -> broca_module_serve::routing_capabilities::CapabilitySupport {
        use broca_module_serve::routing_capabilities::CapabilitySupport;
        match name {
            "account_for_card" | "account_first_step" => CapabilitySupport::Declared,
            _ => CapabilitySupport::NotDeclared,
        }
    }

    async fn service_tier_supported(&self) -> Result<bool, String> {
        Ok(true)
    }

    async fn request(&self, body: Vec<u8>) -> RoutingReply {
        let body: Value = serde_json::from_slice(&body).unwrap();
        if body["method"] != "route.account_for" {
            return reply(json!({}));
        }
        let params = &body["params"];
        let mut asked = self.0.lock().unwrap();
        let level = self
            .1
            .and_then(|levels| levels.get(asked.len()).copied())
            .unwrap_or("standard");
        asked.push(params.clone());
        let mut answer = approval(OPENAI_ALIAS_KEY, level, None);
        answer["admission"]["id"] = params["admission_id"].clone();
        answer.as_object_mut().unwrap().remove("budget_hold");
        reply(answer)
    }
}

struct Instructions;

#[async_trait::async_trait]
impl broca_fetch_plan::PlanAdmitter for Instructions {
    async fn admit(
        &self,
        plan: &broca_fetch_plan::Plan,
        bind: &BindIdentity,
        scope: Option<&SessionScope>,
    ) -> Result<broca_fetch_plan::Admitted, broca_fetch_plan::Refusal> {
        let mut result =
            broca_fetch_plan::PlanAdmitter::admit(&HeadSelectionAdmitter, plan, bind, scope)
                .await?;
        let definition: Value = serde_json::from_str(&plan.text).unwrap();
        let text = definition["system_text_items"][0]["params"]["text"]
            .as_str()
            .unwrap();
        result.manifest.system_text = text.into();
        result.manifest.system_digest =
            cortexkit_role_tool_provider::catalog::system_text_digest(text);
        result.manifest.composition_digest =
            definition["composition_digest"].as_str().unwrap().into();
        Ok(result)
    }
}

fn plan(model: &Value, text: &str) -> Value {
    let mut plan = selection_plan(Some(model.clone()));
    plan["system_text_items"] = json!([{"provider":"fixture-text", "params":{"text":text}}]);
    let composition =
        json!({"providers":[{"provider":"fixture-text","tools":[]}],"step_transform_items":[]});
    plan["composition_digest"] =
        json!(cortexkit_role_tool_provider::catalog::composition_digest(&composition).unwrap());
    plan["composition"] = composition;
    plan
}

fn returning_tool(step: usize) -> String {
    let delta = json!({"id":"fixture", "choices":[{"index":0,"delta":{"role":"assistant", "tool_calls":[
        {"index":0,"id":format!("call-{step}"),"type":"function","function":{"name":"not_an_available_tool","arguments":"{}"}}
    ]},"finish_reason":null}]});
    let end = json!({"id":"fixture", "choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}],
        "usage":{"prompt_tokens":100,"completion_tokens":10}});
    format!("data: {delta}\n\ndata: {end}\n\ndata: [DONE]\n\n")
}

async fn reached(http: &ResumeHttpFixture, index: usize) -> Value {
    broca_test_support::wait_until("the fixture provider's request", || async {
        let calls = http.requests.lock().unwrap();
        calls.get(index).map(body).ok_or_else(|| {
            format!(
                "{} requests so far, waiting for request {}",
                calls.len(),
                index + 1
            )
        })
    })
    .await
}

#[tokio::test]
async fn mid_run_model_a_live_trial_takes_the_superseding_plan_on_its_second_request() {
    if !broca_module::model_change::changes_model_in_a_run() || !run_catalog_drift_child(
        "saved_admission::model_plan::mid_run_model_a_live_trial_takes_the_superseding_plan_on_its_second_request",
    ) { return; }
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("model-superseding-plan");
    let vault = CapturingVaultDaemon::start(&root).await;
    let routing = Arc::new(ModelRouter::default());
    let (release_a, a_reply) = tokio::sync::oneshot::channel();
    let (release_b, b_reply) = tokio::sync::oneshot::channel();
    let calls = std::sync::atomic::AtomicUsize::new(0);
    let http = resume_http_fixture_with_gates(
        move |_| {
            let step = calls.fetch_add(1, SeqCst);
            (step < 2).then(|| (200, returning_tool(step)))
        },
        [(0, a_reply), (1, b_reply)].into(),
    )
    .await;
    let mut rig = live_rig(&root, &vault, routing.clone(), &http).await;
    let original = rig.model(A);
    let chosen = rig.model(B);
    let send = rig
        .call(
            "session.send",
            json!({
                "send_id":"trial", "prompt":"Answer using the instructions.",
                "plan":plan(&original, ORIGINAL), "generation":{"max_output_tokens":100},
            }),
        )
        .await;
    let run = tier_run(&send);
    let a = reached(&http, 0).await;
    assert_eq!(a["model"], A);
    assert!(a.to_string().contains(ORIGINAL));
    choose(&mut rig, &chosen, TRIAL).await;
    release_a.send(()).unwrap();

    let b = reached(&http, 1).await;
    assert_eq!(b["model"], B);
    assert!(b.to_string().contains(TRIAL), "{b}");
    assert!(!b.to_string().contains(ORIGINAL), "{b}");
    let selected = rig
        .call(
            "session.refresh",
            json!({
                "generation":2, "policy":"notes_until_rebuild", "plan":plan(&chosen, NEWER),
                "system_note":"The instructions were replaced while the model was answering.",
            }),
        )
        .await;
    assert_eq!(
        selected.header.ty,
        subc_protocol::FrameType::Response,
        "{}",
        tier_reply(&selected)
    );
    release_b.send(()).unwrap();

    let next = reached(&http, 2).await;
    assert_eq!(next["model"], B);
    assert!(next.to_string().contains(NEWER), "{next}");
    assert!(!next.to_string().contains(TRIAL), "{next}");
    assert!(!next.to_string().contains(ORIGINAL), "{next}");
    selection_completed(&mut rig, &run).await;
    let records = rig.records().await;
    let done = records.iter().position(|record| matches!(record,
        Record::ModelChange(change) if change.phase == broca_session_store::record::ModelChangePhase::Done
    )).unwrap();
    let trial_answer = records
        .iter()
        .position(|record| {
            matches!(record,
                Record::Assistant(answer) if answer.step_id == 2
            )
        })
        .unwrap();
    assert!(
        done < trial_answer,
        "the first tool-only B answer commits the change before its row"
    );
    let applied: Vec<_> = records
        .iter()
        .filter_map(|record| match record {
            Record::RefreshApplied(apply) if apply.generation > 0 => {
                Some((apply.generation, apply.at_step))
            }
            _ => None,
        })
        .collect();
    assert_eq!(applied, [(2, Some(3))]);
    {
        let asks = routing.0.lock().unwrap();
        assert_eq!(asks.len(), 2);
        assert_eq!(asks[1]["card"], "never");
        assert_eq!(asks[1]["run_id"], run);
        assert_eq!(asks[1]["conversation_key"], asks[0]["conversation_key"]);
        assert!(asks[1]["request_input_tokens"]
            .as_u64()
            .is_some_and(|tokens| tokens > 0));
        assert!(asks[1].get("hold_id").is_none());
        assert_ne!(asks[0]["admission_id"], asks[1]["admission_id"]);
    }
    assert_eq!(http.requests.lock().unwrap().len(), 3);
    vault.assert_healthy();
    rig.close().await;
    let _ = std::fs::remove_dir_all(&root);
}

async fn live_rig(
    root: &std::path::Path,
    vault: &CapturingVaultDaemon,
    routing: Arc<ModelRouter>,
    http: &ResumeHttpFixture,
) -> TierServeRig {
    let cache = Arc::new(ListingCache::default());
    list_rows(
        &cache,
        vec![openai_alias_row(OPENAI_ALIAS, &["openai"])],
        "fixture",
    );
    let live = executor_with_vault_addressing(
        root,
        vault,
        Duration::from_secs(2),
        cache,
        supervised_broca_identity(),
    )
    .await
    .with_routing(Arc::new(RoutingClient::new(routing, Default::default())))
    .with_provider_overrides(
        broca_module_serve::provider_overrides::ProviderOverrides::parse(
            &json!({"providers":{"openai":{"base_url":http.url}}}).to_string(),
        )
        .unwrap(),
    );
    let mut rig = TierServeRig::start_with_executor(root, live).await;
    rig.provider = OPENAI_ALIAS;
    rig.registry.set_plan_admitter(Arc::new(Instructions));
    rig
}

async fn choose(rig: &mut TierServeRig, chosen: &Value, text: &str) {
    let costs = rig
        .call(
            broca_module::model_change::COSTS_METHOD,
            json!({"model":chosen}),
        )
        .await;
    let costs = tier_reply(&costs);
    let basis = costs["result"]["basis"]
        .as_str()
        .expect("the following run offers next-step timing");
    let selected = rig
        .call(
            "session.refresh",
            json!({
                "generation":1, "policy":"immediately", "plan":plan(chosen, text),
                "model_from":"next_step", "model_basis":basis,
            }),
        )
        .await;
    let selection = tier_reply(&selected);
    assert_eq!(
        selection["result"]["model_from"], "next_step",
        "{selection}"
    );
}

#[tokio::test]
async fn mid_run_model_changes_only_the_level_and_leaves_mixed_levels_out_of_usage() {
    if !broca_module::model_change::changes_model_in_a_run() || !run_catalog_drift_child(
        "saved_admission::model_plan::mid_run_model_changes_only_the_level_and_leaves_mixed_levels_out_of_usage",
    ) { return; }
    level_change(LevelChange::OnlyLevel).await;
}

#[tokio::test]
async fn mid_run_model_uses_the_slower_level_routing_approved() {
    if !broca_module::model_change::changes_model_in_a_run()
        || !run_catalog_drift_child(
            "saved_admission::model_plan::mid_run_model_uses_the_slower_level_routing_approved",
        )
    {
        return;
    }
    level_change(LevelChange::Fallback).await;
}

#[tokio::test]
async fn mid_run_model_keeps_the_callers_level_when_the_new_model_supports_it() {
    if !broca_module::model_change::changes_model_in_a_run() || !run_catalog_drift_child(
        "saved_admission::model_plan::mid_run_model_keeps_the_callers_level_when_the_new_model_supports_it",
    ) { return; }
    level_change(LevelChange::Caller).await;
}

enum LevelChange {
    OnlyLevel,
    Fallback,
    Caller,
}

async fn level_change(change: LevelChange) {
    let _catalog = install_queued_ultrafast_catalog();
    let (from, to, requested, granted, caller) = match change {
        LevelChange::OnlyLevel => (B, B, "fast", ["standard", "fast"], None),
        LevelChange::Fallback => ("test-ultrafast", B, "fast", ["standard", "standard"], None),
        LevelChange::Caller => (
            "test-ultrafast",
            B,
            "standard",
            ["fast", "fast"],
            Some("fast"),
        ),
    };
    let root = fresh_vault_root("model-level-change");
    let vault = CapturingVaultDaemon::start(&root).await;
    let routing = Arc::new(ModelRouter(Mutex::default(), Some(granted)));
    let (release_a, a_reply) = tokio::sync::oneshot::channel();
    let calls = std::sync::atomic::AtomicUsize::new(0);
    let http = resume_http_fixture_with_gates(
        move |_| (calls.fetch_add(1, SeqCst) == 0).then(|| (200, returning_tool(0))),
        [(0, a_reply)].into(),
    )
    .await;
    let mut rig = live_rig(&root, &vault, routing.clone(), &http).await;
    let original = rig.model(from);
    let mut chosen = rig.model(to);
    chosen["service_tier"] = json!(requested);
    let mut send = json!({
        "send_id":"trial", "prompt":"Answer using the instructions.",
        "plan":plan(&original, ORIGINAL), "generation":{"max_output_tokens":100},
    });
    if let Some(level) = caller {
        send["service_tier"] = json!(level);
    }
    let sent = rig.call("session.send", send).await;
    let run = tier_run(&sent);
    let first = reached(&http, 0).await;
    assert_eq!(first["model"], from);
    assert_eq!(
        first["service_tier"] == "priority",
        granted[0] == "fast",
        "{first}"
    );
    choose(&mut rig, &chosen, ORIGINAL).await;
    release_a.send(()).unwrap();
    let second = reached(&http, 1).await;
    assert_eq!(second["model"], to);
    assert_eq!(
        second["service_tier"] == "priority",
        granted[1] == "fast",
        "{second}"
    );
    let (_, terminal) = rig.ended(&run).await;
    let result = &tier_reply(&terminal)["result"];
    assert_eq!(result["state"], "completed", "{result}");
    assert!(result["usage"].is_object(), "{result}");
    if matches!(change, LevelChange::OnlyLevel) {
        assert!(result["usage"].get("service_tier_applied").is_none());
        assert!(result["usage"].get("service_tier_served").is_none());
    }
    assert!(rig.records().await.iter().any(|record| matches!(record,
        Record::ModelChange(change) if change.phase == broca_session_store::record::ModelChangePhase::Done
    )));
    {
        let asks = routing.0.lock().unwrap();
        assert_eq!(asks.len(), 2);
        assert_eq!(asks[1]["service_tier"], caller.unwrap_or(requested));
    }
    vault.assert_healthy();
    rig.close().await;
    let _ = std::fs::remove_dir_all(&root);
}
