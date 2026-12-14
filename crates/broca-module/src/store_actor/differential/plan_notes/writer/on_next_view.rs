use super::*;
use broca_core::compaction_v2::{
    protocol::view::{Edit, EditOp, View},
    received::ReceivedView,
};
use broca_core::CompactionPlane;
use broca_session_store::record::{SessionRefresh, ViewApplied};
use tokio::sync::{mpsc, oneshot, Notify};

const POLICY: &str = cortexkit_role_llm_runner::rungs::ON_NEXT_VIEW;

#[tokio::test]
async fn on_next_view_renders_the_new_view_and_the_new_surface_in_the_same_step() {
    use crate::{
        actor::{LineageCmd, LineageStatus},
        store_actor::{tests::Hold, StoreActor},
        store_import::{ApplyViewCommand, StoreCommand, StoreOutcome},
    };

    let (module, _) = seeded_session().await;
    let mut session = module.load().await;
    let view = later_drop(&session).await;
    store_pending(&module, &mut session).await;
    let mut exec = claude(vec![
        confirmed(read_step("a3")),
        confirmed(text_step("a4", "done")),
    ]);
    exec.planes.compaction = Some(Arc::new(in_place::Compactor));
    let gate = Arc::new(Notify::new());
    let hold = Arc::new(Hold::default());
    exec.provider.gate = Some(Arc::clone(&gate));
    exec.provider.hold = Some(Arc::clone(&hold));
    let executor = Arc::new(exec);
    let runtime = module.registry.store_runtime().unwrap();
    let storage = broca_records::session_storage::StorageClass::Ordinary;
    let cipher = session.head().cipher();
    let mut actor = StoreActor::new(
        module.key.clone(),
        session,
        executor.clone(),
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
    mid_run_preview::start_run(&commands, Some(200_000)).await;
    guarded(hold.reached.notified()).await;
    let (reply, answer) = oneshot::channel();
    assert!(commands
        .send(LineageCmd::Store {
            command: StoreCommand::ApplyView(Box::new(ApplyViewCommand {
                view: serde_json::value::to_raw_value(&view).unwrap(),
                caller: Some("z-compactor".into()),
            })),
            reply,
        })
        .await
        .is_ok());
    assert!(
        matches!(guarded(answer).await.unwrap(), StoreOutcome::ViewApplied(answer) if answer == r#"{"answer":"accepted"}"#)
    );
    gate.notify_one();
    guarded(hold.reached.notified()).await;
    gate.notify_one();
    broca_test_support::wait_until("the run finishes", || async {
        let (reply, status) = oneshot::channel();
        assert!(commands.send(LineageCmd::Status { reply }).await.is_ok());
        matches!(status.await.unwrap(), LineageStatus::Idle)
            .then_some(())
            .ok_or_else(|| "the run is still active".into())
    })
    .await;
    drop(commands);
    let session = guarded(serving).await.unwrap();

    let calls = executor.provider.inner.calls();
    assert_eq!(names(&calls[0]), ["read"]);
    assert_eq!(calls[0].applied_view_version, 0);
    assert_eq!(calls[1].applied_view_version, 1);
    assert!(!shown(&calls[1])
        .iter()
        .any(|(_, _, text)| text.ends_with("r2")));
    let records = records(&module).await;
    let applied = records.iter().position(|record| matches!(record,
        Record::RefreshApplied(apply) if apply.reason.as_deref() == Some("next_view") && apply.at_step == Some(2)
    )).unwrap_or_else(|| panic!("the second step did not apply the plan: {:?}", session.operations.plan));
    assert_new_surface(&calls[1]);
    let sent = records.iter().position(|record| matches!(record,
        Record::Attempt(attempt) if attempt.run_id == "run" && attempt.step_id == 2 && attempt.sent_at_ms.is_some()
    )).unwrap();
    assert!(applied < sent);
    if std::env::var_os("BROCA_CAPTURE_SAMPLES").is_some() {
        let Record::RefreshApplied(apply) = &records[applied] else {
            unreachable!()
        };
        println!(
            "BROCA_SAMPLE refresh-applied {}",
            serde_json::to_string(apply).unwrap()
        );
    }
}

async fn guarded<F: std::future::Future>(future: F) -> F::Output {
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, future)
        .await
        .unwrap()
}

#[tokio::test]
async fn on_next_view_applies_at_the_next_run_even_when_the_view_keeps_the_head() {
    expect_run_start_apply(false, true).await;
}

#[tokio::test]
async fn on_next_view_applies_at_the_same_boundary_after_store_reload() {
    expect_run_start_apply(true, true).await;
}

#[tokio::test]
async fn on_next_view_applies_at_run_start_when_the_waiting_view_can_render() {
    expect_run_start_apply(false, false).await;
}

#[tokio::test]
async fn on_next_view_waits_for_a_new_step_after_a_first_step_refusal() {
    expect_over_limit_apply(1).await;
}

#[tokio::test]
async fn on_next_view_waits_for_a_new_step_after_a_later_step_refusal() {
    expect_over_limit_apply(2).await;
}

async fn expect_over_limit_apply(refused_step: u64) {
    let (module, _) = seeded_session().await;
    let mut session = module.load().await;
    let view = later_drop(&session).await;
    store_pending(&module, &mut session).await;

    let refusal = NormalizedEvent::Control(ProviderControl::Error {
        error: serde_json::from_value(serde_json::json!({
            "class": "context_overflow",
            "message": "prompt is too long: 201000 tokens > 200000 maximum",
            "status": 400,
        }))
        .unwrap(),
        retries_used: 0,
    });
    let mut steps = Vec::new();
    if refused_step == 2 {
        steps.push(confirmed(read_step("before-refusal")));
    }
    steps.extend([
        vec![refusal],
        confirmed(read_step("refused-step-reply")),
        confirmed(text_step("next-step-reply", "done")),
    ]);
    let mut executor = claude(steps);
    executor.planes.compaction = Some(Arc::new(OverLimitView(view)));
    let executor = Arc::new(executor);
    in_place::start_with_writer(&module, executor.clone(), session, model(), None).await;

    let calls = executor.provider.inner.calls();
    let first_try = (refused_step - 1) as usize;
    let [refused, retried, next] = &calls[first_try..] else {
        panic!(
            "expected a refusal, same-step retry and next step; got {} calls",
            calls.len()
        );
    };
    assert_eq!(refused.applied_view_version, 0);
    assert_eq!(retried.applied_view_version, 1);
    assert_eq!(names(refused), ["read"]);
    assert_eq!(names(retried), ["read"]);
    assert!(shown(retried)
        .iter()
        .any(|(role, turn, text)| { *role == Role::System && !*turn && text == "before" }));
    assert_eq!(next.applied_view_version, 1);
    assert_new_surface(next);

    let applied = records_of_apply(&module).await;
    assert_eq!(applied.len(), 1);
    assert_eq!(applied[0].at_step, Some(refused_step + 1));
    assert_eq!(applied[0].reason.as_deref(), Some("next_view"));
}

struct OverLimitView(View);

#[async_trait::async_trait]
impl CompactionPlane for OverLimitView {
    async fn setup(
        &self,
        provider: &str,
        bind: &BindIdentity,
        scope: Option<&broca_protocol::SessionScope>,
        request: broca_core::compaction_provider::setup::SetupRequest,
    ) -> Result<
        broca_core::compaction_provider::setup::SetupAnswer,
        broca_core::CompactionUnavailable,
    > {
        in_place::Compactor
            .setup(provider, bind, scope, request)
            .await
    }

    async fn call_v2(
        &self,
        provider: &str,
        bind: &BindIdentity,
        scope: Option<&broca_protocol::SessionScope>,
        method: &str,
        params: serde_json::Value,
        timeout_ms: u64,
    ) -> Result<Box<serde_json::value::RawValue>, broca_core::compaction_v2::runtime::CallError>
    {
        if method == "compaction.ride" && params["causes"] == serde_json::json!(["over_limit"]) {
            return Ok(serde_json::value::to_raw_value(&serde_json::json!({
                "answer": "view", "view": self.0,
            }))
            .unwrap());
        }
        in_place::Compactor
            .call_v2(provider, bind, scope, method, params, timeout_ms)
            .await
    }
}

#[tokio::test]
async fn on_next_view_accepted_after_step_start_still_waits_after_restart() {
    use broca_session_loop::writer::RidingCandidate;
    use broca_session_store::{backend::MemoryBackend, keys::DeploymentKey, record::StepStart};

    let (module, executor) = seeded_session().await;
    let mut source = module.load().await;
    let mut view = later_view(&source).await;
    let Record::ViewApplied(applied) = &mut view[1] else {
        unreachable!()
    };
    applied.step_id = 2;
    store_pending(&module, &mut source).await;
    let mut log = source.open_log_records().await.unwrap();
    let (_, acceptance) = log.pop().unwrap();
    assert!(matches!(acceptance, Record::SessionRefresh(_)));
    let run_end = log
        .iter()
        .position(|(_, record)| {
            matches!(record,
                Record::RunEnd(end) if end.run_id == "r2"
            )
        })
        .unwrap();
    let mut prefix: Vec<_> = log
        .into_iter()
        .take(run_end)
        .map(|(_, record)| record)
        .collect();
    let start = Record::StepStart(StepStart {
        run_id: "r2".into(),
        step_id: 2,
        mid: None,
        started_at_ms: None,
        account_ref: None,
    });
    prefix.extend([start.clone(), acceptance]);
    prefix.extend(view);
    let address = source.address().clone();
    let triple = source.head().triple.clone();
    let key = DeploymentKey::new(1, &[7; 32]);
    let mut session = broca_session_store::session::Session::create(
        MemoryBackend::default(),
        address.clone(),
        triple.clone(),
        &key,
        true,
    )
    .await
    .unwrap();
    session.append(&prefix, true).await.unwrap();
    let snapshot = session.backend().snapshot();
    let runtime = module.registry.store_runtime().unwrap();
    let parts = runtime.parts_for(
        broca_records::session_storage::StorageClass::Ordinary,
        source.head().cipher(),
    );
    let mut restarted =
        broca_session_store::session::Session::load(snapshot, address, &triple, &key)
            .await
            .unwrap();
    // The restart writes a new start for the same step, not a first request of a new step.
    restarted.append(&[start], true).await.unwrap();
    for session in [session, restarted] {
        let mut actor = crate::store_actor::StoreActor::new(
            module.key.clone(),
            session,
            executor.clone(),
            Box::new(parts.clone()),
        );
        let refresh = actor
            .riding_refresh(
                RidingCandidate {
                    run_id: "r2".into(),
                    step: 2,
                    model: model(),
                    view_version: 1,
                    shape: None,
                },
                None,
                &mut Default::default(),
            )
            .await;
        assert!(
            refresh.is_none(),
            "a late acceptance cannot change an already started step"
        );
    }
}

#[tokio::test]
async fn on_next_view_only_tests_ordinary_declaring_runs_at_a_later_step() {
    use broca_session_loop::run::tests_mid_run_refresh as eligible;

    let (module, _) = seeded_session().await;
    let mut session = module.load().await;
    store_pending(&module, &mut session).await;
    let mut operations = session.operations.clone();
    assert!(eligible(&operations, 2));
    assert!(!eligible(&operations, 1));
    for kind in ["fork", "code_mode"] {
        let run = operations.run.as_mut().unwrap();
        run.start.as_mut().unwrap().origin = Some(serde_json::json!({"kind":kind}));
        assert!(
            !eligible(&operations, 2),
            "{kind} must wait for a run start"
        );
    }
    let run = operations.run.as_mut().unwrap();
    let start = run.start.as_mut().unwrap();
    start.origin = None;
    start.run_choices.as_mut().unwrap()["config"]["mid_run_apply"] = false.into();
    operations.owner.first_start = None;
    assert!(
        !eligible(&operations, 2),
        "a run without a declaration must wait"
    );
}

async fn expect_run_start_apply(reload: bool, applied: bool) {
    let (module, executor) = seeded_session().await;
    let mut session = module.load().await;
    let records = later_view(&session).await;
    store_pending(&module, &mut session).await;
    session
        .append(&records[..if applied { 2 } else { 1 }], true)
        .await
        .unwrap();
    if reload {
        drop(session);
        session = module.load().await;
    }
    in_place::start_with_writer(&module, executor.clone(), session, model(), None).await;
    let calls = executor.provider.inner.calls();
    let sent = &calls[2];
    assert_eq!(sent.applied_view_version, 1);
    assert!(!shown(sent).iter().any(|(_, _, text)| text.ends_with("r2")));
    assert!(shown(sent).iter().any(|(_, _, text)| text.ends_with("r1")));
    assert_new_surface(sent);
    assert!(records_of_apply(&module).await.iter().any(|applied| {
        applied.generation == 1
            && applied.at_step.is_none()
            && applied.reason.as_deref() == Some("next_view")
    }));
}

#[tokio::test]
async fn on_next_view_does_not_count_a_view_applied_before_acceptance() {
    let (module, executor) = seeded_session().await;
    let mut session = module.load().await;
    let records = later_view(&session).await;
    session.append(&records, true).await.unwrap();
    // ViewApplied is durable, but no attempt has recorded this view yet.
    store_pending(&module, &mut session).await;
    in_place::start_with_writer(&module, executor.clone(), session, model(), None).await;
    let calls = executor.provider.inner.calls();
    assert_eq!(calls[2].applied_view_version, 1);
    assert_eq!(names(&calls[2]), ["read"]);
    assert!(records_of_apply(&module).await.is_empty());
}

#[tokio::test]
async fn on_next_view_waits_when_the_accepted_view_cannot_render() {
    let (module, executor) = seeded_session().await;
    let mut session = module.load().await;
    store_pending(&module, &mut session).await;
    let view = ReceivedView::from(View::seal(
        1,
        vec![Edit::new(
            1,
            EditOp::Drop {
                mid: "not-in-request-history".into(),
                part: None,
            },
        )],
    ));
    session
        .append(
            &[broca_session_loop::compaction::view_record(None, &view, None).unwrap()],
            true,
        )
        .await
        .unwrap();
    in_place::start_with_writer(&module, executor.clone(), session, model(), None).await;
    let calls = executor.provider.inner.calls();
    assert_eq!(calls[2].applied_view_version, 0);
    assert_eq!(names(&calls[2]), ["read"]);
    assert!(records_of_apply(&module).await.is_empty());
}

fn model() -> ModelHandle {
    ModelHandle::new("anthropic", "claude-opus-5-5")
}

type LocalSession =
    broca_session_store::session::Session<broca_session_store::backend::LocalBackend>;

async fn seeded_session() -> (Module, Arc<LoopExecutor>) {
    let first = in_place::compacted("before", &["read"], "plan-1");
    let mut exec = claude(vec![
        confirmed(text_step("a1", "first reply")),
        confirmed(text_step("a2", "second reply")),
        confirmed(text_step("a3", "done")),
    ]);
    exec.planes.compaction = Some(Arc::new(in_place::Compactor));
    let (module, executor) = module_with_executor(exec, true, true).await;
    in_place::send_limited(&module, "r1", Some(&first)).await;
    in_place::send_limited(&module, "r2", None).await;
    (module, executor)
}

async fn later_view(session: &LocalSession) -> [Record; 2] {
    let view = ReceivedView::from(later_drop(session).await);
    [
        broca_session_loop::compaction::view_record(None, &view, None).unwrap(),
        Record::ViewApplied(ViewApplied {
            step_id: 1,
            version: view.view().version,
            checksum: view.view().checksum.to_string(),
            head_kept: Some(true),
        }),
    ]
}

async fn later_drop(session: &LocalSession) -> View {
    let entry = session
        .entries(1, 4)
        .await
        .unwrap()
        .into_iter()
        .filter(|entry| entry.message.role == Role::User)
        .nth(1)
        .expect("the second user message is in the recorded history");
    let mid = entry.state.facts.unwrap().mid.clone();
    View::seal(1, vec![Edit::new(1, EditOp::Drop { mid, part: None })])
}

async fn store_pending(module: &Module, session: &mut LocalSession) {
    let pending = in_place::compacted("after", &[], "plan-2");
    store_next_view(module, session, &pending).await;
}

pub(super) async fn store_next_view(
    module: &Module,
    session: &mut LocalSession,
    pending: &broca_records::record::PlanManifest,
) {
    let runtime = module.registry.store_runtime().unwrap();
    let mut parts = runtime
        .parts_for(
            broca_records::session_storage::StorageClass::Ordinary,
            session.head().cipher(),
        )
        .clone();
    let mut setup = Vec::new();
    let manifest =
        broca_session_loop::run::manifest_parts(pending, &mut parts, &mut setup).unwrap();
    session
        .append(
            &[Record::SessionRefresh(SessionRefresh {
                generation: 1,
                policy: POLICY.into(),
                run_in_progress: false,
                applies_from_next_run: false,
                setup,
                manifest,
                selection: None,
                refetch: Vec::new(),
                system_note: None,
                accepted_at_ms: Some(1),
            })],
            true,
        )
        .await
        .unwrap();
}

fn assert_new_surface(request: &broca_protocol::CallOptions) {
    assert!(
        names(request).is_empty(),
        "the removed tool must not be sent"
    );
    assert!(shown(request)
        .iter()
        .any(|(role, turn, text)| *role == Role::System && !*turn && text == "after"));
}

async fn records_of_apply(module: &Module) -> Vec<broca_session_store::record::RefreshApplied> {
    records(module)
        .await
        .into_iter()
        .filter_map(|record| match record {
            Record::RefreshApplied(apply) => Some(apply),
            _ => None,
        })
        .collect()
}
