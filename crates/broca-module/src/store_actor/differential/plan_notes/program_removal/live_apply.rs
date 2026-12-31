use super::{transitions::*, *};
use crate::{
    actor::{LineageCmd, LineageStatus},
    store_actor::{tests::Hold, StoreActor},
    store_import::{ApplyViewCommand, StoreCommand, StoreOutcome},
};
use broca_core::compaction_v2::protocol::view::{Edit, EditOp, View};
use broca_records::session_storage::StorageClass;
use broca_session_store::{backend::MemoryBackend, keys::DeploymentKey, session::Session};
use tokio::sync::{mpsc, oneshot, Notify};

fn surface(id: &str, offered: &[&str], provider: &str, params: Value) -> PlanManifest {
    let mut surface = writer::compacted("Same instructions.", offered, id);
    for tool in Arc::make_mut(&mut surface.tools) {
        tool.module = Some(provider.into());
    }
    set_program_selection(&mut surface, provider, params);
    hooked(&mut surface);
    surface
}

const HOOKS: &str = "a-hooks";

/// Gives the plan a module that is asked about every reply.
fn hooked(surface: &mut PlanManifest) {
    let subscriptions = json!([{
        "hook": "post_assistant", "ops": ["append"], "on_unavailable": "pass", "budget_ms": 30_000,
    }]);
    let mut definition: Value = serde_json::from_str(surface.plan.as_json_text()).unwrap();
    let items = json!([
        {"provider": HOOKS, "preset": "default", "params": {}, "subscriptions": subscriptions}
    ]);
    definition["step_transform_items"] = items.clone();
    let composition = &mut definition["composition"];
    composition["step_transform_items"] = items;
    let providers = composition["providers"].as_array_mut().unwrap();
    providers.insert(0, json!({"provider": HOOKS, "tools": []}));
    let digest = cortexkit_role_tool_provider::catalog::composition_digest(composition).unwrap();
    definition["composition_digest"] = json!(digest);
    surface.composition_digest = digest;
    surface.plan = OpaqueJson::from_json_text(definition.to_string()).unwrap();
    surface.declarations = vec![broca_records::record::FrozenDeclaration {
        provider: HOOKS.into(),
        answer: OpaqueJson::from_json_text(json!({"subscriptions": subscriptions}).to_string())
            .unwrap(),
    }];
}

/// Keeps the step and the plan that each hook call names.
#[derive(Default)]
struct Named(std::sync::Mutex<Vec<(String, String)>>);

#[async_trait::async_trait]
impl broca_core::HookPlane for Named {
    async fn hook(
        &self,
        _: &str,
        _: &broca_protocol::BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
        call: broca_core::hooks::HookCall,
    ) -> Result<broca_core::hooks::HookAnswer, broca_core::HookUnavailable> {
        let broca_core::hooks::Subject::PostAssistant { step_id, .. } = call.subject else {
            panic!("the plan asks about replies only");
        };
        let mut named = self.0.lock().unwrap();
        named.push((step_id, call.plan_id.expect("every call names a plan")));
        Ok(broca_core::hooks::HookAnswer::Pass)
    }
}

impl Named {
    fn take(&self) -> Vec<(String, String)> {
        std::mem::take(&mut self.0.lock().unwrap())
    }
}

async fn guarded<F: std::future::Future>(future: F) -> F::Output {
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, future)
        .await
        .unwrap()
}

async fn refresh(commands: &mpsc::Sender<LineageCmd>, generation: u64, manifest: PlanManifest) {
    let (reply, accepted) = oneshot::channel();
    commands
        .send(LineageCmd::SessionRefresh {
            generation,
            policy: broca_protocol::session_change::ON_NEXT_VIEW.into(),
            manifest: Box::new(manifest),
            refetch: Vec::new(),
            system_note: None,
            model_change: Default::default(),
            reply,
        })
        .await
        .unwrap();
    assert!(matches!(
        guarded(accepted).await.unwrap(),
        crate::actor::SessionRefreshOutcome::Accepted { .. }
    ));
}

async fn view(commands: &mpsc::Sender<LineageCmd>, view: View) {
    let (reply, accepted) = oneshot::channel();
    commands
        .send(LineageCmd::Store {
            command: StoreCommand::ApplyView(Box::new(ApplyViewCommand {
                view: serde_json::value::to_raw_value(&view).unwrap(),
                caller: Some("z-compactor".into()),
            })),
            reply,
        })
        .await
        .unwrap();
    assert!(matches!(guarded(accepted).await.unwrap(),
        StoreOutcome::ViewApplied(answer) if answer == r#"{"answer":"accepted"}"#));
}

#[tokio::test]
async fn program_removal_positive_live_applies_reach_the_original_provider_after_absence() {
    live_applies("p", MOVED).await;
}

#[tokio::test]
async fn program_removal_negative_live_applies_do_not_reach_a_replacement_provider() {
    live_applies("q", PLAIN).await;
}

async fn live_applies(returning: &str, last_wording: &str) {
    let direct = surface(
        "plan-1",
        &["read"],
        "p",
        json!({"tools":["read"], "direct":["read"]}),
    );
    let moved = surface(
        "moved",
        &["codemode"],
        "p",
        json!({"tools":["read", "codemode"], "direct":["codemode"]}),
    );
    let mut seed = writer::claude(vec![writer::confirmed(text_step("seed", "first reply"))]);
    seed.planes.compaction = Some(Arc::new(writer::Compactor));
    seed.planes.hooks = Some(Arc::new(Named::default()));
    let form = Arc::new(Form(true, false.into()));
    let (module, _) = module_with_form(seed, form).await;
    writer::send_limited(&module, "r1", Some(&direct)).await;
    assert_accepts(note_refresh(&module, 1, &moved, None).await, false);
    flush(&module).await;
    module.closed().await;

    let session = module.load().await;
    let old = session.entries(1, 2).await.unwrap()[0]
        .state
        .facts
        .as_ref()
        .unwrap()
        .mid
        .clone();
    let mut exec = writer::claude(vec![
        writer::confirmed(attempted("before-view", "read")),
        writer::confirmed(attempted("while-absent", "read")),
        writer::confirmed(attempted("returned", "read")),
        writer::confirmed(text_step("finished", "done")),
    ]);
    exec.planes.compaction = Some(Arc::new(writer::Compactor));
    let named = Arc::new(Named::default());
    exec.planes.hooks = Some(named.clone());
    let gate = Arc::new(Notify::new());
    let hold = Arc::new(Hold::default());
    exec.provider.gate = Some(gate.clone());
    exec.provider.hold = Some(hold.clone());
    let dispatches = Arc::new(std::sync::Mutex::new(Vec::new()));
    exec.tool_dispatches = Some(dispatches.clone());
    let exec = Arc::new(exec);
    let runtime = module.registry.store_runtime().unwrap();
    let storage = StorageClass::Ordinary;
    let cipher = session.head().cipher();
    let mut actor = StoreActor::new(
        module.key.clone(),
        session,
        exec,
        Box::new(runtime.parts_for(storage, cipher).clone()),
    )
    .with_deployment_storage(
        runtime.backend(storage),
        runtime.deployment_shared(),
        cipher,
    );
    actor.registry = Some(module.registry.handle());
    let (commands, receiver) = mpsc::channel(1);
    let serving = tokio::spawn(actor.serve_with_idle(receiver, None));
    writer::start_run_with_steps(&commands, Some(200_000), 5).await;
    guarded(hold.reached.notified()).await;

    let mut absent = surface("absent", &[], "p", json!({}));
    absent.fetches[0] =
        serde_json::from_value(json!({"provider":"p", "absent":"timeout"})).unwrap();
    refresh(&commands, 2, absent).await;
    view(
        &commands,
        View::seal(
            1,
            vec![Edit::new(
                1,
                EditOp::Drop {
                    mid: old,
                    part: None,
                },
            )],
        ),
    )
    .await;
    gate.notify_one();
    guarded(hold.reached.notified()).await;

    let returned = surface(
        "returned",
        &["codemode"],
        returning,
        json!({"tools":["read", "codemode"], "direct":["codemode"]}),
    );
    refresh(&commands, 3, returned).await;
    view(&commands, View::seal(2, vec![])).await;
    gate.notify_one();
    guarded(hold.reached.notified()).await;
    gate.notify_one();
    guarded(hold.reached.notified()).await;
    gate.notify_one();

    broca_test_support::wait_until("the run finishes", || async {
        let (reply, status) = oneshot::channel();
        commands.send(LineageCmd::Status { reply }).await.unwrap();
        if matches!(status.await.unwrap(), LineageStatus::Idle) {
            Ok(())
        } else {
            Err("the run is still active".into())
        }
    })
    .await;
    drop(commands);
    guarded(serving).await.unwrap();

    // Each step's hook call names the plan whose tools and system text the model had there.
    let step = |step: u64, plan: &str| (format!("run:step-{step}"), plan.to_owned());
    assert_eq!(
        named.take(),
        [
            step(1, "moved"),
            step(2, "absent"),
            step(3, "returned"),
            step(4, "returned"),
        ]
    );

    let log = records(&module).await;
    let read = log
        .iter()
        .filter_map(|record| match record {
            Record::RefreshApplied(apply) => {
                apply.removals.iter().find(|r| r.name == "read").map(|r| {
                    (
                        apply.generation,
                        apply.at_step,
                        r.provider.as_deref(),
                        r.preset.as_deref(),
                        r.moved,
                    )
                })
            }
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(
        read,
        [
            (1, None, Some("p"), Some("s"), true),
            (2, Some(2), Some("p"), Some("s"), false),
            (3, Some(3), Some("p"), Some("s"), last_wording == MOVED),
        ]
    );
    assert_reply(&log, "before-view", Some(MOVED));
    assert_reply(&log, "while-absent", Some(PLAIN));
    assert_reply(&log, "returned", Some(last_wording));
    assert!(dispatches.lock().unwrap().is_empty());

    let cut = log
        .iter()
        .position(|record| {
            matches!(record,
                Record::StepStart(step) if step.run_id == "run" && step.step_id == 4
            )
        })
        .unwrap();
    resume_after_apply(&module, &log[..cut], last_wording).await;
}

async fn resume_after_apply(module: &Module, prefix: &[Record], last_wording: &str) {
    let current = module.load().await;
    let address = current.address().clone();
    let triple = current.head().triple.clone();
    let key = DeploymentKey::new(1, &[7; 32]);
    let backend = MemoryBackend::default();
    let mut copy = Session::create(&backend, address.clone(), triple.clone(), &key, true)
        .await
        .unwrap();
    assert!(matches!(prefix[0], Record::WriterOpened(_)));
    assert_eq!(copy.next_seq(), 2);
    // The copy already has its own opening record at sequence 1. Keep all following records
    // at their original sequence numbers, which the signed cutoff's message id refers to.
    copy.append(&prefix[1..], true).await.unwrap();
    drop(copy);
    let reopened = Session::load(backend, address, &triple, &key)
        .await
        .unwrap();
    let runtime = module.registry.store_runtime().unwrap();
    let parts = runtime
        .parts_for(StorageClass::Ordinary, current.head().cipher())
        .clone();
    let mut exec = writer::claude(vec![
        writer::confirmed(attempted("after-restart", "read")),
        writer::confirmed(text_step("restarted-done", "done")),
    ]);
    exec.planes.compaction = Some(Arc::new(writer::Compactor));
    let named = Arc::new(Named::default());
    exec.planes.hooks = Some(named.clone());
    let dispatches = Arc::new(std::sync::Mutex::new(Vec::new()));
    exec.tool_dispatches = Some(dispatches.clone());
    let exec = Arc::new(exec);
    let mut actor = StoreActor::new(module.key.clone(), reopened, exec.clone(), Box::new(parts));
    let start = actor
        .recovery_start(actor.session.operations.run.as_ref().unwrap())
        .unwrap();
    actor
        .start_run(start, None, None, crate::executor::StoreRunMode::Resume)
        .await;
    guarded(actor.run_current_to_end()).await;
    let log = actor
        .session
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .map(|(_, record)| record)
        .collect::<Vec<_>>();
    assert!(
        !exec.provider.inner.calls().is_empty(),
        "the restarted run never reached the provider: {:?}",
        &log[prefix.len()..]
    );
    let plans: Vec<_> = named.take().into_iter().map(|(_, plan)| plan).collect();
    assert_eq!(plans, ["returned", "returned"]);
    assert!(dispatches.lock().unwrap().is_empty());
    assert_reply(&log, "before-view", Some(MOVED));
    assert_reply(&log, "while-absent", Some(PLAIN));
    assert_reply(&log, "returned", Some(last_wording));
    assert_reply(&log, "after-restart", Some(last_wording));
    assert!(log.len() > prefix.len());
    for (before, replayed) in prefix[1..].iter().zip(&log[1..]) {
        assert_eq!(
            (before.kind(), before.encode_body()),
            (replayed.kind(), replayed.encode_body())
        );
    }
}
