//! What a chat's hooks are told, and which of them count, with scripted modules that keep every
//! hook call they get.

use broca_core::hooks::{HookAnswer, HookCall, Subject};
use broca_core::HookUnavailable;
use broca_protocol::Delivery as SendDelivery;
use broca_records::record::{
    FetchOutcome, FrozenDeclaration, FrozenProviderDeclarations, OpaqueJson, PlanManifest,
    ProviderFetch,
};

use super::hooks_first::{late_entry, Masked};
use super::*;
use crate::late_results_puller::{HeldDelivery, HeldDeliveryOutcome, NoticeOutcome, YieldedCall};

mod accepted;
mod replaced;
mod steps;

type Reply = dyn Fn(&str, &HookCall) -> Option<HookAnswer> + Send + Sync;

/// One hook call as a module got it.
#[derive(Clone, Debug)]
pub(super) struct Asked {
    module: String,
    call: HookCall,
}

impl Asked {
    fn hook(&self) -> &'static str {
        match self.call.subject {
            Subject::PreUser { .. } => "pre_user",
            Subject::PostAssistant { .. } => "post_assistant",
            Subject::PreTool { .. } => "pre_tool",
            Subject::PostTool { .. } => "post_tool",
            _ => panic!("an unknown hook"),
        }
    }

    fn step(&self) -> Option<&str> {
        match &self.call.subject {
            Subject::PostAssistant { step_id, .. }
            | Subject::PreTool { step_id, .. }
            | Subject::PostTool { step_id, .. } => Some(step_id),
            _ => None,
        }
    }
}

/// The hook providers of a chat. A module that `reply` has no answer for passes.
pub(crate) struct Modules {
    asked: Mutex<Vec<Asked>>,
    reply: Mutex<Box<Reply>>,
}

impl Modules {
    fn new(
        reply: impl Fn(&str, &HookCall) -> Option<HookAnswer> + Send + Sync + 'static,
    ) -> Arc<Self> {
        Arc::new(Self {
            asked: Mutex::default(),
            reply: Mutex::new(Box::new(reply)),
        })
    }

    pub(super) async fn answer(
        &self,
        provider: &str,
        call: HookCall,
    ) -> Result<HookAnswer, HookUnavailable> {
        call.check_subject_fields().expect("a valid hook call");
        self.asked.lock().unwrap().push(Asked {
            module: provider.into(),
            call: call.clone(),
        });
        let answer = (self.reply.lock().unwrap())(provider, &call);
        Ok(answer.unwrap_or(HookAnswer::Pass))
    }

    /// The module and the hook of each call since the last time this was asked.
    fn who(&self) -> Vec<(String, &'static str)> {
        let asked = self.take().into_iter();
        asked
            .map(|asked| (asked.module.clone(), asked.hook()))
            .collect()
    }

    /// The hook calls since the last time this was asked.
    fn take(&self) -> Vec<Asked> {
        std::mem::take(&mut self.asked.lock().unwrap())
    }
}

/// A module of a plan with its subscriptions, each with a budget and `refuse` when it names none.
#[derive(Clone)]
struct Module {
    name: &'static str,
    subscriptions: Vec<Value>,
}

fn module(name: &'static str, subscriptions: Vec<Value>) -> Module {
    let filled = subscriptions.into_iter().map(|mut subscription| {
        let given = subscription.as_object_mut().unwrap();
        given
            .entry("on_unavailable")
            .or_insert_with(|| json!("refuse"));
        given.entry("budget_ms").or_insert_with(|| json!(30_000));
        subscription
    });
    Module {
        name,
        subscriptions: filled.collect(),
    }
}

/// A module that is told of everything and changes nothing.
fn reader(name: &'static str) -> Module {
    module(
        name,
        vec![
            json!({"hook": "pre_user", "ops": ["append"]}),
            json!({"hook": "post_assistant", "ops": ["append"], "on_unavailable": "pass"}),
            json!({"hook": "pre_tool", "phase": "validate", "ops": []}),
            json!({"hook": "post_tool", "ops": ["append"]}),
        ],
    )
}

/// A plan with the tool `read` and the hooks of `modules`, under the plan identity `identity`.
fn hooked(identity: &str, modules: &[Module], grants: Value) -> PlanManifest {
    let items: Vec<Value> = modules
        .iter()
        .map(|module| {
            json!({"provider": module.name, "preset": "default", "params": {},
                "subscriptions": module.subscriptions})
        })
        .collect();
    let mut plan = super::super::super::refresh::plan("do work", &["read"], None, None);
    plan["senders"] = json!([
        {"module": "prefrontal-core", "idle_start": true, "person": true},
        {"module": "tools", "idle_start": true},
    ]);
    plan["step_transform_items"] = json!(items);
    plan["user_grants"] = grants;
    let composition = &mut plan["composition"];
    composition["step_transform_items"] = json!(items);
    let providers = composition["providers"].as_array_mut().unwrap();
    providers.extend(
        modules
            .iter()
            .map(|module| json!({"provider": module.name, "tools": []})),
    );
    providers.sort_by_key(|provider| provider["provider"].as_str().unwrap().to_owned());
    let digest = cortexkit_role_tool_provider::catalog::composition_digest(composition).unwrap();
    plan["composition_digest"] = json!(digest);
    let mut manifest = super::super::super::refresh::manifest(&plan, identity);
    manifest.fetches.push(ProviderFetch {
        provider: "fixture".into(),
        outcome: FetchOutcome::Answered {
            catalog_digest: "catalog".into(),
            tools: manifest.tools.clone(),
            text: None,
            result_ops: Some(
                [(
                    "read".into(),
                    vec!["prepend".into(), "append".into(), "replace".into()],
                )]
                .into_iter()
                .collect(),
            ),
            reply: None,
            declarations_frozen: Some(Box::new(FrozenProviderDeclarations::default())),
            reference_slots: None,
        },
    });
    manifest.declarations = modules
        .iter()
        .map(|module| FrozenDeclaration {
            provider: module.name.into(),
            answer: OpaqueJson::from_json_text(
                json!({"subscriptions": module.subscriptions}).to_string(),
            )
            .unwrap(),
        })
        .collect();
    manifest
}

/// A chat whose hooks are `modules`.
struct Chat {
    inner: Masked,
    modules: Arc<Modules>,
}

impl Chat {
    async fn new(
        answers: &[(&'static str, Answer)],
        for_person: &[&'static str],
        steps: Vec<Vec<NormalizedEvent>>,
        modules: Arc<Modules>,
    ) -> Self {
        Self::gated(answers, &[], for_person, steps, modules).await
    }

    /// [`Self::new`], where each of the calls `gated` answers once the test lets it.
    async fn gated(
        answers: &[(&'static str, Answer)],
        gated: &[&'static str],
        for_person: &[&'static str],
        steps: Vec<Vec<NormalizedEvent>>,
        modules: Arc<Modules>,
    ) -> Self {
        let script = Script::new(answers, gated);
        assert!(script.modules.set(modules.clone()).is_ok());
        let side = Side::scripted(Cipher::None, script, steps).await;
        *side.executor.tools.6.lock().unwrap() = for_person.to_vec();
        Self {
            inner: Masked::over(side),
            modules,
        }
    }

    /// The chat as another process finds it when this one ends now.
    async fn restarted(&self, steps: Vec<Vec<NormalizedEvent>>) -> Self {
        Self {
            inner: Masked::over(self.side().restarted_with_steps(steps).await),
            modules: self.modules.clone(),
        }
    }

    fn side(&self) -> &Side {
        &self.inner.side
    }

    async fn send(
        &self,
        run_id: &str,
        text: &str,
        plan: Option<&PlanManifest>,
        delivery: SendDelivery,
        key: SendKey,
    ) -> SendOutcome {
        let mut request = planned_request(json!([{"type": "step_count", "n": 9}]));
        request.input = super::super::request(text).input;
        request.principal = Some(owner());
        let plan = plan.map(|manifest| SendPlan {
            identity: manifest.plan_identity.clone(),
            manifest: Some(Arc::new(manifest.clone())),
            model_check: None,
        });
        self.side()
            .registry
            .route_submission(
                &self.side().key,
                crate::session_cmd::ActorSend {
                    opening_agent_id: None,
                    list_wait: Default::default(),
                    session_class: None,
                    retention: None,
                    stop_sequences_named: false,
                    conversation_key: None,
                    title: None,
                    run_id: Some(RunId(run_id.into())),
                    request: Box::new(request),
                    kind: RunKind::FreshOrResume,
                    key,
                    skip_materialization: false,
                    delivery,
                    plan: plan.map(Box::new),
                    order: None,
                },
            )
            .await
            .unwrap()
    }

    /// Starts the run `run_id` with `text`.
    async fn starts(&self, run_id: &str, text: &str, plan: Option<&PlanManifest>) {
        let sent = self
            .send(run_id, text, plan, SendDelivery::Queue, SendKey::Minted)
            .await;
        assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
    }

    async fn refresh(&self, generation: u64, policy: &str, plan: &PlanManifest) {
        let outcome = self
            .side()
            .registry
            .route_session_refresh(
                &self.side().key,
                generation,
                policy.into(),
                Box::new(plan.clone()),
                Vec::new(),
                None,
            )
            .await
            .unwrap();
        assert!(
            matches!(
                outcome,
                crate::actor::SessionRefreshOutcome::Accepted { .. }
            ),
            "{outcome:?}"
        );
    }

    /// Waits until the run `run_id` has ended.
    async fn ended(&self, run_id: &str) {
        broca_test_support::wait_until("the run ends", || async {
            let status = self
                .side()
                .registry
                .run_status(&self.side().key, RunId(run_id.into()))
                .await
                .unwrap();
            let status = serde_json::to_value(status).unwrap();
            match status["state"] == "completed" {
                true => Ok(()),
                false => Err(status.to_string()),
            }
        })
        .await;
        self.side().idle().await;
    }

    /// The late final result of the handed-back call `id`, which the chat gets as a notice.
    async fn notices_late(&self, id: &str) {
        let registration = self.inner.registration(id);
        let call = YieldedCall {
            tool_call_id: ToolCallId(id.into()),
            tool_name: "read".into(),
        };
        let noticed = self
            .inner
            .delivery
            .notice(
                &registration,
                &call,
                crate::late_results_puller::LateAnswer::Matched(&late_entry(
                    &registration.call_key,
                )),
            )
            .await;
        assert!(matches!(noticed, Ok(NoticeOutcome::Delivered)));
    }
}
