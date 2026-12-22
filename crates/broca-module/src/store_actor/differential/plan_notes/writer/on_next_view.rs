use super::*;
use crate::store_actor::{recorded_warm, StoreActor};
use broca_core::compaction_v2::{
    protocol::view::{Edit, EditOp, View},
    received::ReceivedView,
};
use broca_core::CompactionPlane;
use broca_provider::wire::{FrozenRenderConfig, WireFamily};
use broca_records::session_storage::StorageClass;
use broca_session_store::record::{SessionRefresh, ViewApplied};
use tokio::sync::{mpsc, oneshot, Notify};

const POLICY: &str = cortexkit_role_llm_runner::rungs::ON_NEXT_VIEW;

#[tokio::test]
async fn on_next_view_renders_the_new_view_and_the_new_surface_in_the_same_step() {
    let (module, _) = seeded_session().await;
    let mut session = module.load().await;
    let view = later_drop(&session).await;
    store_pending(&module, &mut session).await;
    let (calls, session) = send_with_live_view(&module, session, view, AfterSend::Finish).await;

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

#[tokio::test]
async fn a_history_cut_and_waiting_plan_render_the_same_post_tool_step() {
    let (module, mut session, through, view) = seed_for_cut().await;
    store_pending(&module, &mut session).await;
    let (calls, session) = send_with_live_view(&module, session, view, AfterSend::Finish).await;

    assert_eq!(session.conversation.window_start(), through + 1);
    assert_eq!(calls.len(), 2);
    assert_eq!(names(&calls[0]), ["read"]);
    assert_eq!(calls[0].applied_view_version, 0);
    assert_eq!(calls[1].applied_view_version, 1);
    assert_new_surface(&calls[1]);
    assert_cut_prompt(&calls[1]);
}

#[tokio::test]
async fn a_history_cut_without_a_waiting_plan_keeps_live_and_offline_requests_aligned() {
    let (module, session, through, view) = seed_for_cut().await;
    let (calls, session) = send_with_live_view(&module, session, view, AfterSend::Finish).await;
    assert_eq!(session.conversation.window_start(), through + 1);
    assert_eq!(calls.len(), 2);
    assert_eq!(names(&calls[1]), ["read"]);
    assert_eq!(calls[1].applied_view_version, 1);
    assert_cut_prompt(&calls[1]);

    let runtime = module.registry.store_runtime().unwrap();
    let parts = runtime.parts_for(StorageClass::Ordinary, session.head().cipher());
    let replay = recorded_warm::recorded_request(
        &session,
        Some(runtime.backend(StorageClass::Ordinary)),
        parts,
        &module.key,
        "run",
        Some(2),
        recorded_warm::Through::Request,
    )
    .await
    .unwrap()
    .request;
    let config = serde_json::from_value(replay.config.frozen_render_config).unwrap();
    assert_eq!(body(&config, &replay.opts), body(&config, &calls[1]));

    let (preview, _, _) =
        broca_session_loop::run::next_history_request(&session, parts, &module.key, None, None)
            .await
            .unwrap();
    assert_cut_prompt(&preview);
    assert_eq!(preview.applied_view_version, 1);
    assert!(shown(&preview)
        .iter()
        .any(|(role, _, text)| *role == Role::Assistant && text.ends_with("done")));
}

#[tokio::test]
async fn a_history_cut_resumes_the_same_post_tool_request_bytes() {
    for pending in [false, true] {
        let (module, mut session, through, view) = seed_for_cut().await;
        if pending {
            store_pending(&module, &mut session).await;
        }
        let (calls, session) =
            send_with_live_view(&module, session, view, AfterSend::Restart(None)).await;
        let [_, first_send] = calls.as_slice() else {
            panic!("the second step did not reach the provider");
        };
        assert_eq!(session.conversation.window_start(), through + 1);
        assert_eq!(
            session.operations.run.as_ref().unwrap().paused,
            Some(broca_protocol::PauseReason::Restart)
        );
        assert_eq!(names(first_send).is_empty(), pending);
        drop(session);

        let session = module.load().await;
        let mut executor = claude(vec![confirmed(text_step("a4", "done"))]);
        let config =
            serde_json::from_value(executor.provider.render_config.clone().unwrap()).unwrap();
        executor.planes.compaction = Some(Arc::new(in_place::Compactor));
        let executor = Arc::new(executor);
        let mut actor = with_executor(&module, session, executor.clone());
        let start = actor
            .recovery_start(actor.session.operations.run.as_ref().unwrap())
            .unwrap();
        actor
            .start_run(start, None, None, crate::executor::StoreRunMode::Resume)
            .await;
        guarded(actor.run_current_to_end()).await;
        let resumed = executor.provider.inner.calls();
        assert_eq!(resumed.len(), 1);
        assert_eq!(
            body(&config, &resumed[0]),
            body(&config, first_send),
            "pending plan: {pending}"
        );
    }
}

/// A step's request keeps the view it was sent with when a restart cuts the step and it is sent
/// again: a newer view the session accepted during the call waits for the next step. It must
/// not matter that the step's own view cut the history, which sealed the log the step's start
/// was written in.
#[tokio::test]
#[ignore = "a step whose view cut the history takes a newer view when a restart sends it again"]
async fn a_view_accepted_during_a_step_waits_for_the_next_one_after_a_restart() {
    use broca_core::compaction_v2::protocol::{
        read::Role as ViewRole,
        view::{InsertAt, InsertedMessage},
    };
    for cuts in [false, true] {
        let (module, session, view) = if cuts {
            let (module, session, _, view) = seed_for_cut().await;
            (module, session, view)
        } else {
            let (module, _) = seeded_session().await;
            let session = module.load().await;
            let view = later_drop(&session).await;
            (module, session, view)
        };
        let mut edits = view.edits.clone();
        edits.push(Edit::new(
            2,
            EditOp::Insert {
                at: InsertAt::Start,
                message: InsertedMessage::new("summary", ViewRole::User, vec!["Summary.".into()]),
            },
        ));
        let later = View::seal(2, edits);
        let (calls, session) =
            send_with_live_view(&module, session, view, AfterSend::Restart(Some(later))).await;
        let sent = calls.last().unwrap();
        assert_eq!(sent.applied_view_version, 1);
        assert_eq!(session.conversation.window_start() > 1, cuts);
        drop(session);

        let session = module.load().await;
        let mut executor = claude(vec![confirmed(text_step("a4", "done"))]);
        let config =
            serde_json::from_value(executor.provider.render_config.clone().unwrap()).unwrap();
        executor.planes.compaction = Some(Arc::new(in_place::Compactor));
        let executor = Arc::new(executor);
        let mut actor = with_executor(&module, session, executor.clone());
        let start = actor
            .recovery_start(actor.session.operations.run.as_ref().unwrap())
            .unwrap();
        actor
            .start_run(start, None, None, crate::executor::StoreRunMode::Resume)
            .await;
        guarded(actor.run_current_to_end()).await;
        let resumed = executor.provider.inner.calls();
        assert_eq!(resumed.len(), 1);
        assert_eq!(
            resumed[0].applied_view_version, 1,
            "the view cut the history: {cuts}"
        );
        assert!(
            body(&config, &resumed[0]) == body(&config, sent),
            "the resent request's bytes differ; the view cut the history: {cuts}"
        );
    }
}

fn body(config: &FrozenRenderConfig, opts: &broca_protocol::CallOptions) -> Vec<u8> {
    broca_provider::families::AnthropicMessages.render(&config.for_step(opts), opts)
}

fn assert_cut_prompt(request: &broca_protocol::CallOptions) {
    assert!(request
        .prompt
        .iter()
        .any(|message| message.role == Role::Tool));
    assert!(!shown(request)
        .iter()
        .any(|(_, _, text)| text.contains("reply")));
}

async fn seed_for_cut() -> (Module, LocalSession, u64, View) {
    let mut first = text_step("a1", "first reply");
    let NormalizedEvent::Control(ProviderControl::AssistantMessage { message }) = &mut first[0]
    else {
        unreachable!()
    };
    // The sealed reply has more blocks than the live tool call at the shifted position.
    message.content.push(broca_protocol::ContentBlock::Text {
        text: "another block in the first reply".into(),
    });
    let (module, _) = seed_with_first_reply(first).await;
    let session = module.load().await;
    assert_eq!(
        session.head().cipher(),
        broca_session_store::keys::Cipher::XChaCha20Poly1305
    );
    let through = session.conversation.placed;
    let tail = session.entries(through, 1).await.unwrap().pop().unwrap();
    let view = View::seal(
        1,
        vec![Edit::new(
            1,
            EditOp::Cut {
                through: tail.state.facts.unwrap().mid.clone(),
            },
        )],
    );
    (module, session, through, view)
}

/// Every unit of the control stream resumes with exactly the units after it, also in a step
/// whose view cut the history: the cut seals the log between the step's start and its end.
#[tokio::test]
#[ignore = "a cursor in a step whose view cut the history is refused as expired"]
async fn every_unit_of_a_step_that_cut_the_history_resumes() {
    let (module, session, through, view) = seed_for_cut().await;
    let (_, session) = send_with_live_view(&module, session, view, AfterSend::Finish).await;
    assert_eq!(session.conversation.window_start(), through + 1);
    let runtime = module.registry.store_runtime().unwrap();
    let actor = with_executor(&module, session, Arc::new(claude(Vec::new())))
        .with_readers(Arc::new(move || runtime.backend(StorageClass::Ordinary)));
    let (commands, receiver) = mpsc::unbounded_channel();
    let serving = tokio::spawn(actor.serve(receiver));
    crate::store_actor::subscribe_tests::every_unit_resumes(&commands).await;
    drop(commands);
    guarded(serving).await.unwrap();
}

enum AfterSend {
    Finish,
    /// The process stops with the second step's call in flight, once the session accepted this
    /// newer view during that call, if any.
    Restart(Option<View>),
}

/// Hands the session `view` as its compaction provider does (`session.apply_view`).
async fn accept_view(commands: &mpsc::Sender<crate::actor::LineageCmd>, view: &View) {
    use crate::store_import::{ApplyViewCommand, StoreCommand, StoreOutcome};
    let (reply, answer) = oneshot::channel();
    assert!(commands
        .send(crate::actor::LineageCmd::Store {
            command: StoreCommand::ApplyView(Box::new(ApplyViewCommand {
                view: serde_json::value::to_raw_value(view).unwrap(),
                caller: Some("z-compactor".into()),
            })),
            reply,
        })
        .await
        .is_ok());
    let answer = guarded(answer).await.unwrap();
    let StoreOutcome::ViewApplied(answer) = answer else {
        panic!("the view was not answered as one")
    };
    assert_eq!(answer, r#"{"answer":"accepted"}"#);
}

async fn send_with_live_view(
    module: &Module,
    session: LocalSession,
    view: View,
    after_send: AfterSend,
) -> (Vec<broca_protocol::CallOptions>, LocalSession) {
    use crate::{
        actor::{LineageCmd, LineageStatus},
        store_actor::tests::Hold,
    };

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
    let actor = with_executor(module, session, executor.clone());
    let (commands, receiver) = mpsc::channel(1);
    let serving = tokio::spawn(actor.serve_with_idle(receiver, None));
    mid_run_preview::start_run(&commands, Some(200_000)).await;
    guarded(hold.reached.notified()).await;
    accept_view(&commands, &view).await;
    gate.notify_one();
    let interrupted = {
        let idle = broca_test_support::wait_until("the run finishes", || async {
            let (reply, status) = oneshot::channel();
            assert!(commands.send(LineageCmd::Status { reply }).await.is_ok());
            matches!(status.await.unwrap(), LineageStatus::Idle)
                .then_some(())
                .ok_or_else(|| "the run is still active".into())
        });
        tokio::pin!(idle);
        tokio::select! {
            () = &mut idle => None,
            () = hold.reached.notified() => {
                match after_send {
                    AfterSend::Finish => {
                        gate.notify_one();
                        idle.await;
                        None
                    }
                    // Closing the actor's command channel seals the in-flight model step.
                    // Keep the options the provider received before it waited for the reply.
                    AfterSend::Restart(later) => {
                        let sent = hold.options.lock().unwrap().as_ref().unwrap().upgrade().unwrap();
                        if let Some(later) = &later {
                            accept_view(&commands, later).await;
                        }
                        Some(sent)
                    }
                }
            }
        }
    };
    drop(commands);
    let session = guarded(serving).await.unwrap();
    let mut calls = executor.provider.inner.calls();
    if let Some(sent) = interrupted {
        calls.push(Arc::unwrap_or_clone(sent));
        return (calls, session);
    }
    let end = session
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .find_map(|(_, record)| match record {
            Record::RunEnd(end) if end.run_id == "run" => Some(end),
            _ => None,
        })
        .unwrap();
    assert_eq!(
        end.reason,
        broca_protocol::RunFinishReason::Completed,
        "{:?}",
        end.error
    );
    (calls, session)
}

fn with_executor(
    module: &Module,
    session: LocalSession,
    executor: Arc<LoopExecutor>,
) -> StoreActor<broca_session_store::backend::LocalBackend> {
    let runtime = module.registry.store_runtime().unwrap();
    let cipher = session.head().cipher();
    let storage = StorageClass::Ordinary;
    let mut actor = StoreActor::new(
        module.key.clone(),
        session,
        executor,
        Box::new(runtime.parts_for(storage, cipher).clone()),
    )
    .with_deployment_storage(
        runtime.backend(storage),
        runtime.deployment_shared(),
        cipher,
    );
    actor.registry = Some(module.registry.handle());
    actor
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

    let mut steps = Vec::new();
    if refused_step == 2 {
        steps.push(confirmed(read_step("before-refusal")));
    }
    steps.extend([
        vec![too_long()],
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

fn too_long() -> NormalizedEvent {
    NormalizedEvent::Control(ProviderControl::Error {
        error: serde_json::from_value(serde_json::json!({
            "class": "context_overflow",
            "message": "prompt is too long: 201000 tokens > 200000 maximum",
            "status": 400,
        }))
        .unwrap(),
        retries_used: 0,
    })
}

/// A plan applied during a run moves the signed floor. From then on, every call to the
/// compaction provider names the new floor, including the notices about finished tool batches.
#[tokio::test]
async fn no_call_names_the_old_floor_after_a_plan_applies_during_the_run() {
    let (module, _) = seeded_session().await;
    let mut session = module.load().await;
    let view = later_drop(&session).await;
    let pending = in_place::compacted("after", &["read", "grep"], "plan-2");
    store_next_view(&module, &mut session, &pending).await;

    // The refused first step takes the view, so the plan applies at the second one. Two more
    // steps then finish a tool batch under the new plan.
    let mut executor = claude(vec![
        vec![too_long()],
        confirmed(read_step("before-apply")),
        confirmed(read_step("after-apply")),
        confirmed(read_step("later")),
        confirmed(text_step("end", "done")),
    ]);
    let plane = Arc::new(FloorSpy {
        inner: OverLimitView(view),
        floors: Default::default(),
    });
    executor.planes.compaction = Some(plane.clone());
    in_place::start_with_writer(&module, Arc::new(executor), session, model(), None).await;
    assert_eq!(records_of_apply(&module).await[0].at_step, Some(2));

    let calls = plane.floors.lock().unwrap();
    let mut floors: Vec<_> = calls.iter().map(|(_, floor)| floor).collect();
    floors.dedup();
    assert_eq!(floors.len(), 2, "the floor moves once: {calls:#?}");
    let moved = calls.iter().position(|(_, floor)| floor == floors[1]);
    let notices = calls[moved.unwrap()..]
        .iter()
        .filter(|(method, _)| method == "compaction.notice");
    // Each of the two later tool steps is told twice: its answer, then its tool results.
    assert!(notices.count() >= 4, "{calls:#?}");
}

/// Records the signed floor each call to the compaction provider names.
struct FloorSpy {
    inner: OverLimitView,
    floors: std::sync::Mutex<Vec<(String, Option<serde_json::Value>)>>,
}

#[async_trait::async_trait]
impl CompactionPlane for FloorSpy {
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
        self.inner.setup(provider, bind, scope, request).await
    }

    async fn provider_capabilities(&self, _: &str) -> broca_core::ProviderCapabilities {
        broca_core::ProviderCapabilities::Declared(vec![
            broca_core::compaction_v2::protocol::COMPACTION_SIGNED_FLOOR_PROVIDES.into(),
        ])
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
        let floor = params
            .pointer("/conditions/signed_floor")
            .or_else(|| params.get("signed_floor"))
            .cloned();
        self.floors.lock().unwrap().push((method.into(), floor));
        self.inner
            .call_v2(provider, bind, scope, method, params, timeout_ms)
            .await
    }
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
    seed_with_first_reply(text_step("a1", "first reply")).await
}

async fn seed_with_first_reply(reply: Vec<NormalizedEvent>) -> (Module, Arc<LoopExecutor>) {
    let first = in_place::compacted("before", &["read"], "plan-1");
    let mut exec = claude(vec![
        confirmed(reply),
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
