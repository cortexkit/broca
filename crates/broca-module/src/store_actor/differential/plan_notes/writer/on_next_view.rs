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

mod harness_freeze;
mod moving;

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
        assert_eq!(
            session.conversation.window_start(),
            1,
            "the step that cut the history is still open"
        );
        assert_eq!(
            session.operations.run.as_ref().unwrap().paused,
            Some(broca_protocol::PauseReason::Restart)
        );
        assert_eq!(names(first_send).is_empty(), pending);
        drop(session);

        let (resumed, config, session) = resume_to_end(&module).await;
        assert_eq!(
            body(&config, &resumed),
            body(&config, first_send),
            "pending plan: {pending}"
        );
        assert_eq!(
            session.conversation.window_start(),
            through + 1,
            "the history is sealed once the step has ended"
        );
    }
}

/// The first request had no view. A view accepted while the provider holds that request
/// must not change its bytes on restart, but must reach the next step of the same turn.
#[tokio::test]
async fn a_late_first_view_waits_through_a_restart_until_the_next_tool_step() {
    first_view_after_restart(true).await;
}

/// A stop before dispatch leaves no sent request bytes to preserve.
#[tokio::test]
async fn an_unsent_request_can_take_the_first_view_on_restart() {
    first_view_after_restart(false).await;
}

async fn first_view_after_restart(sent: bool) {
    use broca_core::compaction_v2::protocol::{
        read::Role as ViewRole,
        view::{InsertAt, InsertedMessage},
    };

    let (module, _) = seeded_session().await;
    let hold = Arc::new(crate::store_actor::tests::Hold {
        begin_attempt: sent,
        ..Default::default()
    });
    let mut exec = claude(vec![confirmed(read_step("a3"))]);
    exec.provider.notes_sends = sent;
    let config = serde_json::from_value(exec.provider.render_config.clone().unwrap()).unwrap();
    exec.provider.gate = Some(Arc::new(Notify::new()));
    exec.provider.hold = Some(hold.clone());
    exec.planes.compaction = Some(Arc::new(in_place::Compactor));
    let actor = with_executor(&module, module.load().await, Arc::new(exec));
    let (commands, receiver) = mpsc::channel(1);
    let serving = tokio::spawn(actor.serve_with_idle(receiver, None));
    mid_run_preview::start_run_keyed(&commands, Some(200_000), 3, crate::actor::SendKey::Minted)
        .await;
    guarded(hold.reached.notified()).await;
    let original = {
        let held = hold.options.lock().unwrap();
        let sent = held.as_ref().unwrap().upgrade().unwrap();
        assert_eq!(sent.applied_view_version, 0);
        body(&config, &sent)
    };
    let fact = "The lighthouse is ultraviolet.";
    let message = InsertedMessage::new("memory", ViewRole::User, vec![fact.into()]);
    let edit = EditOp::Insert {
        at: InsertAt::Start,
        message,
    };
    accept_view(&commands, &View::seal(1, vec![Edit::new(1, edit)])).await;
    drop(commands);
    let paused = guarded(serving).await.unwrap();
    assert_eq!(
        paused.operations.run.as_ref().unwrap().paused,
        Some(broca_protocol::PauseReason::Restart)
    );
    drop(paused);

    module.registry.enable_restart_resumes();
    let exec = claude(vec![
        confirmed(read_step("a3")),
        confirmed(text_step("a4", "done")),
    ]);
    let (exec, session) = reopen_until_idle(&module, exec).await;
    let calls = exec.provider.inner.calls();
    let [retry, next] = calls.as_slice() else {
        panic!(
            "expected one retry and one new step, got {} requests",
            calls.len()
        )
    };
    assert!(!String::from_utf8_lossy(&original).contains(fact));
    let retried = body(&config, retry);
    if sent {
        assert_eq!(retry.applied_view_version, 0);
        assert!(retried == original, "the retry changed the sent request");
    } else {
        assert_eq!(retry.applied_view_version, 1);
        assert_eq!(String::from_utf8_lossy(&retried).matches(fact).count(), 1);
    }
    assert_eq!(next.applied_view_version, 1);
    assert!(next.prompt.iter().any(|message| message.role == Role::Tool));
    assert_eq!(
        String::from_utf8_lossy(&body(&config, next))
            .matches(fact)
            .count(),
        1
    );
    let run = session.operations.run.as_ref().unwrap();
    assert_eq!(run.run_id, "run");
    assert_eq!(
        run.finished,
        Some(broca_protocol::RunFinishReason::Completed)
    );
}

/// A step's request keeps the view it was sent with when a restart cuts the step and it is sent
/// again: a newer view the session accepted during the call waits for the next step. It must
/// not matter that the step's own view cut the history.
#[tokio::test]
async fn a_view_accepted_during_a_step_waits_for_the_next_one_after_a_restart() {
    for cuts in [false, true] {
        let (module, session, view) = seed_with_view(cuts).await;
        let later = newer(&view);
        let (calls, session) =
            send_with_live_view(&module, session, view, AfterSend::Restart(Some(later))).await;
        let sent = calls.last().unwrap();
        assert_eq!(sent.applied_view_version, 1);
        assert_eq!(session.conversation.marker.is_some(), cuts);
        drop(session);

        let (resumed, config, _) = resume_to_end(&module).await;
        assert_eq!(
            resumed.applied_view_version, 1,
            "the view cut the history: {cuts}"
        );
        assert!(
            body(&config, &resumed) == body(&config, sent),
            "the resent request's bytes differ; the view cut the history: {cuts}"
        );
    }
}

/// A crash while a step's call is in flight records what the call cost, as far as it can be
/// known, since the provider may bill it. It must not matter that the step's view cut the
/// history: that call pays for its whole prompt again, with nothing of it cached.
#[tokio::test]
async fn a_crash_in_a_step_that_cut_the_history_records_what_its_call_cost() {
    for cuts in [false, true] {
        let (module, session, view) = seed_with_view(cuts).await;
        let (calls, session) = send_with_live_view(&module, session, view, AfterSend::Crash).await;
        assert_eq!(calls.last().unwrap().applied_view_version, 1);
        assert_eq!(session.conversation.marker.is_some(), cuts);
        drop(session);
        reopen_until_idle(&module, claude(Vec::new())).await;
        let costs = stopped_costs(&attempts(&all_records(&module).await, 2));
        assert!(
            matches!(costs[..], [cost] if cost > 0),
            "the call in flight cost {costs:?}; the view cut the history: {cuts}"
        );
    }
}

/// `view` with a summary in front of what it keeps, as the next version of it.
fn newer(view: &View) -> View {
    use broca_core::compaction_v2::protocol::{
        read::Role as ViewRole,
        view::{InsertAt, InsertedMessage},
    };
    let mut edits = view.edits.clone();
    edits.push(Edit::new(
        2,
        EditOp::Insert {
            at: InsertAt::Start,
            message: InsertedMessage::new("summary", ViewRole::User, vec!["Summary.".into()]),
        },
    ));
    View::seal(2, edits)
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

/// A session with two finished runs and a view for its next step, which `cuts` the history before
/// the second reply, or else drops one message and leaves the history whole.
async fn seed_with_view(cuts: bool) -> (Module, LocalSession, View) {
    if cuts {
        let (module, session, _, view) = seed_for_cut().await;
        return (module, session, view);
    }
    let (module, _) = seeded_session().await;
    let session = module.load().await;
    let view = later_drop(&session).await;
    (module, session, view)
}

async fn seed_for_cut() -> (Module, LocalSession, u64, View) {
    seed_for_cut_on(in_place::compacted("before", &["read"], "plan-1")).await
}

/// [`seed_for_cut`], on a session created with the plan `first_plan`.
async fn seed_for_cut_on(
    first_plan: broca_records::record::PlanManifest,
) -> (Module, LocalSession, u64, View) {
    let mut first = text_step("a1", "first reply");
    let NormalizedEvent::Control(ProviderControl::AssistantMessage { message }) = &mut first[0]
    else {
        unreachable!()
    };
    // The sealed reply has more blocks than the live tool call at the shifted position.
    message.content.push(broca_protocol::ContentBlock::Text {
        text: "another block in the first reply".into(),
    });
    let (module, _) = seed_with_plan(first, first_plan).await;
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
/// whose view cut the history, whether the run ends with that step or goes on to another.
#[tokio::test]
async fn every_unit_of_a_step_that_cut_the_history_resumes() {
    for after in [AfterSend::Finish, AfterSend::AnotherStep] {
        let (module, session, through, view) = seed_for_cut().await;
        let (_, session) = send_with_live_view(&module, session, view, after).await;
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
}

/// A step's view leaves out the chat's older messages. Broca then crashes during the step's call,
/// and again during the call the next process sends for the same step. The older history stays
/// unsealed until the step has ended: a seal before the step is sent again would move its first
/// try out of the open log, and the second crash would give its call the number of the first.
#[tokio::test]
async fn a_step_cut_by_two_crashes_ends_before_its_history_cut_is_sealed() {
    let (module, session, through, view) = seed_for_cut().await;
    let (_, session) = send_with_live_view(&module, session, view, AfterSend::Crash).await;
    drop(session);
    module.registry.enable_restart_resumes();
    crash_while_resent(&module).await;
    let (_, _, session) = resume_to_end(&module).await;
    assert_eq!(session.conversation.window_start(), through + 1);
    let records = all_records(&module).await;
    let mut lost_calls = attempts(&records, 2);
    lost_calls.retain(|attempt| attempt.stopped_usage.is_some());
    assert_eq!(
        lost_calls
            .iter()
            .map(|call| call.attempt)
            .collect::<Vec<_>>(),
        [0, 1],
        "each lost call has its own number"
    );
    assert_eq!(stopped_costs(&lost_calls).len(), 2, "each has its cost");
    let [sealed] = seals(&records)[..] else {
        panic!("the cut is sealed once")
    };
    assert!(
        step_end(&records, "run", 2) < sealed,
        "the history was sealed inside the step that is sent again"
    );
}

/// Opens the stored session as a new process does, and lets that process die while the call its
/// recovery sent again is in flight.
async fn crash_while_resent(module: &Module) {
    let hold = Arc::new(crate::store_actor::tests::Hold::default());
    let mut executor = claude(vec![confirmed(text_step("a5", "never read"))]);
    executor.planes.compaction = Some(Arc::new(in_place::Compactor));
    executor.provider.gate = Some(Arc::new(Notify::new()));
    executor.provider.hold = Some(Arc::clone(&hold));
    let actor = with_executor(module, module.load().await, Arc::new(executor));
    let (_commands, receiver) = mpsc::channel(1);
    let serving = tokio::spawn(actor.serve_with_idle(receiver, None));
    guarded(hold.reached.notified()).await;
    serving.abort();
    assert!(serving.await.is_err(), "the actor is gone");
}

/// The provider asks for a new sign-in during the step that applied a cut, so the run pauses
/// inside that step. The cut stays unsealed until the step has ended: the step keeps the view it
/// was first sent with only while its start is in the open log, and a newer view the session
/// accepted during the pause would otherwise change the bytes sent again.
#[tokio::test]
async fn a_step_paused_for_sign_in_keeps_its_history_cut_unsealed_and_its_view() {
    let (module, session, through, view) = seed_for_cut().await;
    let later = newer(&view);
    let (calls, session) =
        send_with_live_view(&module, session, view, AfterSend::SignInNeeded).await;
    let sent = calls.last().unwrap();
    assert_eq!(sent.applied_view_version, 1);
    assert_eq!(
        session.operations.run.as_ref().unwrap().paused,
        Some(broca_protocol::PauseReason::AuthRequired)
    );
    let sealed_in_pause = seals(&all_records(&module).await);
    drop(session);

    let mut executor = claude(vec![confirmed(text_step("a5", "done"))]);
    let config = serde_json::from_value(executor.provider.render_config.clone().unwrap()).unwrap();
    executor.planes.compaction = Some(Arc::new(in_place::Compactor));
    let executor = Arc::new(executor);
    let actor = with_executor(&module, module.load().await, executor.clone());
    let (commands, receiver) = mpsc::channel(1);
    let serving = tokio::spawn(actor.serve_with_idle(receiver, None));
    accept_view(&commands, &later).await;
    // The person signed in, and their send is retried.
    mid_run_preview::start_run_keyed(&commands, Some(200_000), 3, sign_in_key()).await;
    until_idle(&commands).await;
    drop(commands);
    let session = guarded(serving).await.unwrap();
    let resumed = executor.provider.inner.calls();
    assert_eq!(resumed.len(), 1);
    assert_eq!(resumed[0].applied_view_version, 1);
    assert!(
        body(&config, &resumed[0]) == body(&config, sent),
        "the resent request's bytes differ"
    );
    assert!(
        sealed_in_pause.is_empty(),
        "the history was sealed inside the paused step"
    );
    assert_eq!(session.conversation.window_start(), through + 1);
}

/// A process told to finish its work and leave has its runs wait for the next one between two
/// steps. It leaves a waiting cut alone, and the next process seals it before its first step.
#[tokio::test]
async fn a_draining_process_leaves_a_history_cut_to_the_next_one() {
    leaves_the_cut_to_the_next_process(Leaving::Draining).await;
}

/// As for a draining process, for one told to stop.
#[tokio::test]
async fn a_stopping_process_leaves_a_history_cut_to_the_next_one() {
    leaves_the_cut_to_the_next_process(Leaving::Stopping).await;
}

async fn leaves_the_cut_to_the_next_process(leaving: Leaving) {
    let (mut module, session, through, view) = seed_for_cut().await;
    let (_, session) = send_with_live_view(&module, session, view, AfterSend::Leave(leaving)).await;
    let run = session.operations.run.as_ref().unwrap();
    assert_eq!(run.paused, Some(broca_protocol::PauseReason::Restart));
    assert_eq!(run.completed_steps, 2);
    assert!(
        run.open_batch.is_none() && session.conversation.open_tool_turn().is_none(),
        "the run waits between two steps"
    );
    assert!(session.conversation.marker.is_some(), "a cut is waiting");
    assert!(
        seals(&all_records(&module).await).is_empty(),
        "the leaving process sealed the history"
    );
    drop(session);

    next_process(&mut module, claude(Vec::new())).await;
    let (resumed, _, session) = resume_to_end(&module).await;
    assert_cut_prompt(&resumed);
    assert_eq!(session.conversation.window_start(), through + 1);
    let records = all_records(&module).await;
    let [sealed] = seals(&records)[..] else {
        panic!("the cut is sealed once")
    };
    assert!(step_end(&records, "run", 2) < sealed);
    assert!(sealed < step_start(&records, "run", 3));
}

/// Replaces the module's registry with one a new process opens on the same folder, whose runtime
/// answers fork questions with `executor`.
async fn next_process(module: &mut Module, executor: LoopExecutor) -> Arc<LoopExecutor> {
    let executor = Arc::new(executor);
    let form = Arc::new(super::super::Form(true, true.into()));
    module.registry =
        super::super::open_registry(&module.dir, executor.clone(), form, "leases-next").await;
    executor
}

/// A fork's questions are asked on the request of the step it was prepared at. Its run went on to
/// a later step in a later log, so the open log holds the later step's request and not the fork's.
#[tokio::test]
async fn a_fork_asks_on_its_own_step_after_its_run_went_on_in_a_new_log() {
    let forked = Forked::new().await;
    assert_eq!(forked.open_steps().await, [3]);
    forked.asks_on_its_own_step("one").await;
}

/// As when only the fork's step is sealed, once a later run's cut sealed the later step too, in a
/// log after the fork's.
#[tokio::test]
async fn a_fork_asks_on_its_own_step_when_a_later_step_is_sealed_after_it() {
    let forked = Forked::new().await;
    let session = forked.module.load().await;
    let last = session.conversation.placed;
    let tail = session.entries(last, 1).await.unwrap().pop().unwrap();
    drop(session);
    // A view keeps the last turn, so the cut after the forked run needs a run behind it.
    in_place::send_limited(&forked.module, "r3", None).await;
    let session = forked.module.load().await;
    let mut accepting = claude(Vec::new());
    accepting.planes.compaction = Some(Arc::new(in_place::Compactor));
    let actor = with_executor(&forked.module, session, Arc::new(accepting));
    let (commands, receiver) = mpsc::channel(1);
    let serving = tokio::spawn(actor.serve_with_idle(receiver, None));
    let through = tail.state.facts.unwrap().mid.clone();
    let cut = Edit::new(2, EditOp::Cut { through });
    accept_view(&commands, &View::seal(2, vec![cut])).await;
    drop(commands);
    drop(guarded(serving).await.unwrap());
    in_place::send_limited(&forked.module, "r4", None).await;
    assert!(forked.open_steps().await.is_empty());
    forked.asks_on_its_own_step("one").await;
}

/// A head forked at its run's second step, which cut the history. The run then went on to a third.
struct Forked {
    module: Module,
    fork_id: String,
    /// Answers the fork's questions.
    executor: Arc<LoopExecutor>,
    /// The request the forked step sent.
    sent: broca_protocol::CallOptions,
}

impl Forked {
    async fn new() -> Self {
        let mut plan = in_place::compacted("before", &["read"], "plan-1");
        let mut value: serde_json::Value = serde_json::from_str(plan.plan.as_json_text()).unwrap();
        value["fork_callers"] = serde_json::json!(["prefrontal-core"]);
        plan.plan = broca_records::record::OpaqueJson::from_json_text(value.to_string()).unwrap();
        let (mut module, session, _, view) = seed_for_cut_on(plan).await;
        let (mut calls, session) =
            send_with_live_view(&module, session, view, AfterSend::Leave(Leaving::Draining)).await;
        drop(session);
        let mut executor = claude(vec![
            confirmed(text_step("a6", "done")),
            confirmed(text_step("a7", "done")),
        ]);
        executor.planes.compaction = Some(Arc::new(in_place::Compactor));
        let executor = next_process(&mut module, executor).await;
        let prepared = module
            .registry
            .fork_manager()
            .unwrap()
            .prepare(&module.key, Some(&core()))
            .await
            .unwrap();
        resume_to_end(&module).await;
        Self {
            module,
            fork_id: prepared.fork_id,
            executor,
            sent: calls.pop().unwrap(),
        }
    }

    /// The steps of the run whose requests the open log holds.
    async fn open_steps(&self) -> Vec<u64> {
        let session = self.module.load().await;
        let records = session.open_log_records().await.unwrap();
        records
            .iter()
            .filter_map(|(_, record)| match record {
                Record::Attempt(attempt) if attempt.run_id == "run" => Some(attempt.step_id),
                _ => None,
            })
            .collect()
    }

    async fn asks_on_its_own_step(&self, ask_id: &str) {
        let ask = serde_json::json!({
            "fork_id": self.fork_id, "ask_id": ask_id, "question": "What did you read?",
        });
        self.module
            .registry
            .fork_manager()
            .unwrap()
            .ask(
                &self.module.key,
                Some(&core()),
                serde_json::from_value(ask).unwrap(),
            )
            .await
            .unwrap();
        let bases = self.executor.planes.fork_bases.lock().unwrap();
        let [base] = &bases[..] else {
            panic!("the question was asked once")
        };
        let config = claude(Vec::new()).provider.render_config.unwrap();
        let config = serde_json::from_value(config).unwrap();
        assert!(
            body(&config, base) == body(&config, &self.sent),
            "the fork's base is another step's request"
        );
    }
}

/// The history before a cut is sealed once the step that applied it has ended and before the
/// next one starts, so the next request is built from the window after the cut.
#[tokio::test]
async fn a_history_cut_is_sealed_between_its_step_and_the_next() {
    let (module, session, through, view) = seed_for_cut().await;
    let (calls, session) =
        send_with_live_view(&module, session, view, AfterSend::AnotherStep).await;
    assert_eq!(session.conversation.window_start(), through + 1);
    assert_eq!(calls.len(), 3);
    assert_cut_prompt(&calls[1]);
    assert_cut_prompt(&calls[2]);
    let records = all_records(&module).await;
    let [sealed] = seals(&records)[..] else {
        panic!("the cut is sealed once")
    };
    assert!(step_end(&records, "run", 2) < sealed);
    assert!(sealed < step_start(&records, "run", 3));
}

/// A seal that fails costs the run nothing: it goes on with the history unsealed, and the next
/// boundary, here the run's end, seals it.
#[cfg(feature = "test-clock")]
#[tokio::test]
async fn a_failed_seal_of_a_history_cut_is_tried_again_at_the_next_boundary() {
    let (module, session, through, view) = seed_for_cut().await;
    let (calls, session) =
        send_with_live_view(&module, session, view, AfterSend::AnotherStepWithDiskFull).await;
    assert_eq!(calls.len(), 3);
    assert_cut_prompt(&calls[2]);
    assert_eq!(session.conversation.window_start(), through + 1);
    let records = all_records(&module).await;
    let [failed, sealed] = seals(&records)[..] else {
        panic!("the seal is tried twice")
    };
    let undone = position(&records, |record| {
        matches!(record, Record::ChangeAborted(_))
    });
    assert!(failed < undone && undone < step_start(&records, "run", 3));
    assert!(step_end(&records, "run", 3) < sealed);
}

/// A run a person stops, or one its provider ends with an error, seals the cut its last step
/// applied, as a run that completes does.
#[tokio::test]
async fn a_stopped_or_failed_run_seals_its_history_cut() {
    use broca_protocol::RunFinishReason;
    for (after, reason) in [
        (AfterSend::Stop, RunFinishReason::Cancelled),
        (AfterSend::Fail, RunFinishReason::Error),
    ] {
        let (module, session, through, view) = seed_for_cut().await;
        let (_, session) = send_with_live_view(&module, session, view, after).await;
        assert_eq!(
            session.operations.run.as_ref().unwrap().finished,
            Some(reason)
        );
        assert_eq!(
            session.conversation.window_start(),
            through + 1,
            "{reason:?}"
        );
    }
}

/// A cut still waiting when its process ended is sealed before the session's next step starts.
/// Here the run's own seal failed, which leaves the session as a crash just before the seal does.
#[cfg(feature = "test-clock")]
#[tokio::test]
async fn a_history_cut_left_unsealed_is_sealed_before_the_next_runs_first_step() {
    let (module, session, through, view) = seed_for_cut().await;
    let (_, session) =
        send_with_live_view(&module, session, view, AfterSend::FinishWithDiskFull).await;
    assert_eq!(session.conversation.window_start(), 1);
    drop(session);

    in_place::send_limited(&module, "r3", None).await;
    let session = module.load().await;
    assert_eq!(session.conversation.window_start(), through + 1);
    let records = all_records(&module).await;
    let [_, sealed] = seals(&records)[..] else {
        panic!("the seal is tried twice")
    };
    let started = position(
        &records,
        |record| matches!(record, Record::RunStart(start) if start.run_id == "r3"),
    );
    assert!(started < sealed && sealed < step_start(&records, "r3", 1));
}

/// The provider refuses a request as too long, the compaction provider answers with a view that
/// cuts the history, and the same step is sent once more. A crash during that second try sends
/// the same bytes again after the reopen, and records what the cut call cost once.
#[tokio::test]
async fn a_crash_after_an_over_limit_cut_resends_the_same_request_and_costs_it_once() {
    let (module, session, through, view) = seed_for_cut().await;
    let mut exec = claude(vec![
        vec![context_overflow()],
        confirmed(text_step("a3", "never read")),
    ]);
    exec.planes.compaction = Some(Arc::new(OverLimitView(view)));
    let (calls, session) = send_live(&module, session, exec, None, AfterSend::Crash).await;
    let [refused, sent] = calls.as_slice() else {
        panic!("the step is sent once more")
    };
    assert_eq!(refused.applied_view_version, 0);
    assert_eq!(sent.applied_view_version, 1);
    assert_eq!(session.conversation.window_start(), 1);

    drop(session);

    let (resumed, config, session) = resume_to_end(&module).await;
    assert_eq!(resumed.applied_view_version, 1);
    assert!(
        body(&config, &resumed) == body(&config, sent),
        "the resent request's bytes differ"
    );
    assert_eq!(session.conversation.window_start(), through + 1);
    let attempts = attempts(&all_records(&module).await, 1);
    let costs = stopped_costs(&attempts);
    assert!(matches!(costs[..], [cost] if cost > 0), "{costs:?}");
    let ordinals: std::collections::BTreeSet<_> =
        attempts.iter().map(|attempt| attempt.attempt).collect();
    assert_eq!(ordinals.len(), attempts.len(), "{ordinals:?}");
}

/// Reopens the session once restart resumes are allowed, on a provider that answers its run's
/// open step. Returns the request that provider got, the config its bytes render with, and the
/// session after the run's end.
async fn resume_to_end(
    module: &Module,
) -> (
    broca_protocol::CallOptions,
    FrozenRenderConfig,
    LocalSession,
) {
    module.registry.enable_restart_resumes();
    let executor = claude(vec![confirmed(text_step("a5", "done"))]);
    let config = serde_json::from_value(executor.provider.render_config.clone().unwrap()).unwrap();
    let (executor, session) = reopen_until_idle(module, executor).await;
    let mut resumed = executor.provider.inner.calls();
    assert_eq!(resumed.len(), 1);
    (resumed.pop().unwrap(), config, session)
}

/// Opens the stored session as a new process does, on `executor`, and closes it once its actor
/// is idle, after whatever its recovery started.
async fn reopen_until_idle(
    module: &Module,
    mut executor: LoopExecutor,
) -> (Arc<LoopExecutor>, LocalSession) {
    executor.planes.compaction = Some(Arc::new(in_place::Compactor));
    let executor = Arc::new(executor);
    let actor = with_executor(module, module.load().await, executor.clone());
    let (commands, receiver) = mpsc::channel(1);
    let serving = tokio::spawn(actor.serve_with_idle(receiver, None));
    until_idle(&commands).await;
    drop(commands);
    (executor, guarded(serving).await.unwrap())
}

/// Waits until the actor behind `commands` runs nothing.
async fn until_idle(commands: &mpsc::Sender<crate::actor::LineageCmd>) {
    use crate::actor::{LineageCmd, LineageStatus};
    broca_test_support::wait_until("the run finishes", || async {
        let (reply, status) = oneshot::channel();
        assert!(commands.send(LineageCmd::Status { reply }).await.is_ok());
        matches!(status.await.unwrap(), LineageStatus::Idle)
            .then_some(())
            .ok_or_else(|| "the run is still active".into())
    })
    .await;
}

/// Every record of the session, sealed or in its open log.
async fn all_records(module: &Module) -> Vec<Record> {
    let session = module.load().await;
    let records = session.records_from(0).await.unwrap();
    records.into_iter().map(|(_, record)| record).collect()
}

/// Where the first of `records` that `wanted` matches is.
fn position(records: &[Record], wanted: impl Fn(&Record) -> bool) -> usize {
    records
        .iter()
        .position(wanted)
        .expect("the record is written")
}

fn step_start(records: &[Record], run_id: &str, step_id: u64) -> usize {
    position(records, |record| {
        matches!(record, Record::StepStart(start)
            if start.run_id == run_id && start.step_id == step_id)
    })
}

fn step_end(records: &[Record], run_id: &str, step_id: u64) -> usize {
    position(records, |record| {
        matches!(record, Record::StepEnd(end)
            if end.run_id == run_id && end.step_id == step_id)
    })
}

/// Where each seal the session began is.
fn seals(records: &[Record]) -> Vec<usize> {
    records
        .iter()
        .enumerate()
        .filter(|(_, record)| matches!(record, Record::ChangeIntent(_)))
        .map(|(at, _)| at)
        .collect()
}

/// The tries of the live run's step `step_id`.
fn attempts(records: &[Record], step_id: u64) -> Vec<broca_session_store::record::Attempt> {
    records
        .iter()
        .filter_map(|record| match record {
            Record::Attempt(attempt) if attempt.run_id == "run" && attempt.step_id == step_id => {
                Some((**attempt).clone())
            }
            _ => None,
        })
        .collect()
}

/// The input each try that never got an answer is recorded to have cost.
fn stopped_costs(attempts: &[broca_session_store::record::Attempt]) -> Vec<u64> {
    attempts
        .iter()
        .filter_map(|attempt| attempt.stopped_usage?.input_tokens)
        .collect()
}

fn context_overflow() -> NormalizedEvent {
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

/// What happens once the second call of a live run is in flight.
enum AfterSend {
    /// It is answered, and the run ends with it.
    Finish,
    /// As [`AfterSend::Finish`], with the next object write failing for want of space.
    #[cfg(feature = "test-clock")]
    FinishWithDiskFull,
    /// It is answered with a tool call, and a third step ends the run.
    AnotherStep,
    /// As [`AfterSend::AnotherStep`], with the next object write failing for want of space.
    #[cfg(feature = "test-clock")]
    AnotherStepWithDiskFull,
    /// A person stops the run.
    Stop,
    /// The provider answers with an error that ends the run.
    Fail,
    /// The process stops with the call in flight, once the session accepted this newer view
    /// during that call, if any.
    Restart(Option<View>),
    /// The process dies with the call in flight, writing nothing more.
    Crash,
    /// The provider answers that the person must sign in again, which pauses the run.
    SignInNeeded,
    /// It is answered with a tool call, and the process is told to leave while the tool runs. The
    /// run takes the tool's result and waits for the next process before its third step.
    Leave(Leaving),
}

/// How a process is told to leave.
#[derive(Clone, Copy)]
enum Leaving {
    /// It finishes what it dispatched and starts no more.
    Draining,
    Stopping,
}

/// The key of the send whose run pauses for sign-in, so that its retry resumes the run.
fn sign_in_key() -> crate::actor::SendKey {
    crate::actor::SendKey::SendId("signed-out".into())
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

/// Sends a run whose first step calls a tool and hands the session `view` during that step, so
/// the second step applies it. Then `after_send` happens.
async fn send_with_live_view(
    module: &Module,
    session: LocalSession,
    view: View,
    after_send: AfterSend,
) -> (Vec<broca_protocol::CallOptions>, LocalSession) {
    let mut steps = vec![confirmed(read_step("a3"))];
    #[cfg(feature = "test-clock")]
    let another_step = matches!(
        after_send,
        AfterSend::AnotherStep | AfterSend::AnotherStepWithDiskFull
    );
    #[cfg(not(feature = "test-clock"))]
    let another_step = matches!(after_send, AfterSend::AnotherStep);
    match after_send {
        _ if another_step => {
            steps.push(confirmed(read_step("a4")));
            steps.push(confirmed(text_step("a5", "done")));
        }
        AfterSend::Leave(_) => steps.push(confirmed(read_step("a4"))),
        AfterSend::SignInNeeded => {
            steps.push(crate::store_actor::tests::auth_failure());
        }
        AfterSend::Fail => steps.push(vec![NormalizedEvent::Control(ProviderControl::Error {
            error: serde_json::from_value(serde_json::json!({
                "class": "permanent", "message": "the request is refused", "status": 400,
            }))
            .unwrap(),
            retries_used: 0,
        })]),
        _ => steps.push(confirmed(text_step("a4", "done"))),
    }
    let completes = !matches!(
        after_send,
        AfterSend::Stop
            | AfterSend::Fail
            | AfterSend::Restart(_)
            | AfterSend::Crash
            | AfterSend::SignInNeeded
            | AfterSend::Leave(_)
    );
    let mut exec = claude(steps);
    // Each attempt records the digest of the request it sent, which a fork checks its base by.
    let config: FrozenRenderConfig =
        serde_json::from_value(exec.provider.render_config.clone().unwrap()).unwrap();
    exec.provider.attempt_digest = Some(Arc::new(move |opts| {
        broca_core::render::request_digest_hex(&body(&config, opts))
    }));
    exec.planes.compaction = Some(Arc::new(in_place::Compactor));
    let (calls, session) = send_live(module, session, exec, Some(&view), after_send).await;
    let run = session.operations.run.as_ref().unwrap();
    assert_eq!(run.run_id, "run");
    assert_eq!(
        run.finished == Some(broca_protocol::RunFinishReason::Completed),
        completes,
        "{:?}",
        run.end_error
    );
    (calls, session)
}

/// Sends a run on `exec`, handing the session `pushed` while its first call is in flight.
/// `after_send` happens while the second is. Returns the requests the provider got and the
/// session as the run left it.
async fn send_live(
    module: &Module,
    session: LocalSession,
    mut exec: LoopExecutor,
    pushed: Option<&View>,
    after_send: AfterSend,
) -> (Vec<broca_protocol::CallOptions>, LocalSession) {
    use crate::{
        actor::{CancelOutcome, LineageCmd},
        store_actor::tests::Hold,
    };

    let gate = Arc::new(Notify::new());
    let hold = Arc::new(Hold::default());
    // Notified when a tool call is sent, and when it may answer.
    let tool = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    if matches!(after_send, AfterSend::Leave(_)) {
        exec.planes.tool_gate = Some(tool.clone());
    }
    exec.provider.gate = Some(Arc::clone(&gate));
    exec.provider.hold = Some(Arc::clone(&hold));
    let executor = Arc::new(exec);
    let actor = with_executor(module, session, executor.clone());
    let (commands, receiver) = mpsc::channel(1);
    let serving = tokio::spawn(actor.serve_with_idle(receiver, None));
    let key = match after_send {
        AfterSend::SignInNeeded => sign_in_key(),
        _ => crate::actor::SendKey::Minted,
    };
    mid_run_preview::start_run_keyed(&commands, Some(200_000), 3, key).await;
    guarded(hold.reached.notified()).await;
    if let Some(view) = pushed {
        accept_view(&commands, view).await;
    }
    gate.notify_one();
    if matches!(after_send, AfterSend::Leave(_)) {
        guarded(tool.0.notified()).await;
        tool.1.notify_one();
    }
    guarded(hold.reached.notified()).await;
    // A copy of what the provider got: the call's own is freed with the call.
    let sent = {
        let held = hold.options.lock().unwrap();
        let options = held.as_ref().unwrap().upgrade().unwrap();
        broca_protocol::CallOptions::clone(&options)
    };
    let interrupted = match after_send {
        // Closing the actor's command channel seals the in-flight model step.
        AfterSend::Restart(later) => {
            if let Some(later) = &later {
                accept_view(&commands, later).await;
            }
            true
        }
        AfterSend::Crash => {
            serving.abort();
            assert!(serving.await.is_err(), "the actor is gone");
            let mut calls = executor.provider.inner.calls();
            calls.push(sent);
            return (calls, module.load().await);
        }
        after_send => {
            match after_send {
                AfterSend::Stop => {
                    let (reply, stopped) = oneshot::channel();
                    let stop = LineageCmd::Cancel {
                        run_id: broca_protocol::RunId("run".into()),
                        at: broca_records::record::RunCancelAt::Now,
                        reply,
                    };
                    assert!(commands.send(stop).await.is_ok());
                    assert_eq!(guarded(stopped).await.unwrap(), CancelOutcome::Ack);
                }
                #[cfg(feature = "test-clock")]
                AfterSend::FinishWithDiskFull | AfterSend::AnotherStepWithDiskFull => {
                    broca_session_store::backend::fill_disk_for_next_object_for_test();
                }
                AfterSend::Leave(leaving) => {
                    gate.notify_one();
                    guarded(tool.0.notified()).await;
                    match leaving {
                        Leaving::Draining => module.registry.begin_accepting_drain(u64::MAX),
                        Leaving::Stopping => module.registry.begin_stop(),
                    }
                    tool.1.notify_one();
                }
                _ => {}
            }
            if !matches!(after_send, AfterSend::Leave(_)) {
                gate.notify_one();
            }
            let idle = until_idle(&commands);
            tokio::pin!(idle);
            loop {
                tokio::select! {
                    () = &mut idle => break,
                    () = hold.reached.notified() => gate.notify_one(),
                }
            }
            false
        }
    };
    drop(commands);
    let session = guarded(serving).await.unwrap();
    let mut calls = executor.provider.inner.calls();
    if interrupted {
        calls.push(sent);
    }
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
    )
    .with_earlier_messages(Arc::new(crate::chat_border::OnlyFormats));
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
        vec![context_overflow()],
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
        vec![context_overflow()],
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
        answer_check: None,
        step_id: 2,
        mid: None,
        started_at_ms: None,
        account_ref: None,
        steers: Vec::new(),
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
    seed_with_plan(reply, in_place::compacted("before", &["read"], "plan-1")).await
}

async fn seed_with_plan(
    reply: Vec<NormalizedEvent>,
    first: broca_records::record::PlanManifest,
) -> (Module, Arc<LoopExecutor>) {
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
                model_timing: None,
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
