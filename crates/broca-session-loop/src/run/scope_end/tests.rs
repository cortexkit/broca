//! What the loop does while its tool plane waits for the run's ended scope, and with what comes
//! of that wait. The wait itself is the plane's.

use super::*;
use broca_core::tool_plane::{
    BatchCtx, DispatchKey, DispatchResult, ProviderHeldLifecycle, ToolOpenGuard, ToolPlaneError,
};
use broca_protocol::content::ContentBlock;
use broca_protocol::{MessageId, SubmissionRequest};
use broca_session_store::{
    backend::{MemoryBackend, SessionAddr},
    head::SessionTriple,
    keys::{Cipher, DeploymentKey},
    record::CallOutcome,
    session::Session,
};
use std::collections::VecDeque;
use std::sync::Mutex;

const NOW: u64 = 1_800_000_000_000;

/// How the plane answers the start of a batch.
#[derive(Debug, Clone, Copy)]
enum Start {
    /// The scope is live.
    Ready,
    /// The scope stayed gone for the whole wait.
    Gone,
    /// It is gone, and the wait goes on until the run, broca or a drain ends it.
    Waits,
}

#[derive(Default)]
struct Plane {
    starts: Mutex<VecDeque<Start>>,
    /// Per batch start, whether the batch was said to send nothing.
    sends_nothing: Mutex<Vec<bool>>,
    waits: tokio::sync::Notify,
    /// The provider holds every call it gets.
    holds: bool,
    /// The scope is gone for good when this call is about to be sent.
    gives_up_at: Option<&'static str>,
    sent: Mutex<Vec<String>>,
    /// A person's cancel to deliver once the batch closes on the plane, after the plane gave
    /// up the run's scope.
    cancel_on_batch_finished: Mutex<Option<CancellationToken>>,
}

impl Plane {
    fn starting(starts: impl IntoIterator<Item = Start>) -> Self {
        Self {
            starts: Mutex::new(starts.into_iter().collect()),
            ..Self::default()
        }
    }

    fn sent(&self) -> Vec<String> {
        self.sent.lock().unwrap().clone()
    }
}

fn answer(id: &ToolCallId, text: &str) -> DispatchResult {
    DispatchResult::Completed(
        ToolResult {
            tool_call_id: id.clone(),
            output: ToolOutput::Text { text: text.into() },
            cut: None,
            provider_error_code: None,
            refused: false,
            is_error: false,
        }
        .into(),
    )
}

#[async_trait::async_trait]
impl ToolPlane for Plane {
    async fn batch_started(
        &self,
        _: &BatchCtx,
        _: &[ToolCall],
        _: &ToolManifest,
    ) -> Result<(), ToolPlaneError> {
        unreachable!("the loop starts a batch with its guard")
    }

    async fn batch_started_guarded(
        &self,
        ctx: &BatchCtx,
        _: &[ToolCall],
        _: &ToolManifest,
        guard: &ToolOpenGuard,
    ) -> Result<(), ToolPlaneError> {
        assert!(ctx.scope.is_some());
        self.sends_nothing
            .lock()
            .unwrap()
            .push(guard.sends_nothing());
        match self.starts.lock().unwrap().pop_front() {
            None | Some(Start::Ready) => return Ok(()),
            Some(Start::Gone) => {
                return Err(ToolPlaneError::ScopeDrained {
                    reason: "scope_not_live".into(),
                })
            }
            Some(Start::Waits) => {}
        }
        self.waits.notify_one();
        let drain = guard.drain_token().expect("the run's drain");
        tokio::select! {
            _ = guard.cancelled() => {}
            _ = drain.cancelled() => {}
        }
        Err(ToolPlaneError::Unavailable(
            "run cancelled or stopped".into(),
        ))
    }

    async fn dispatch(&self, _: &BatchCtx, call: &ToolCall) -> DispatchResult {
        if self.gives_up_at == Some(call.tool_call_id.0.as_str()) {
            return DispatchResult::ScopeDrained {
                reason: "scope_not_live".into(),
                sent: false,
            };
        }
        self.sent.lock().unwrap().push(call.tool_call_id.0.clone());
        answer(&call.tool_call_id, "ran")
    }

    async fn dispatch_keyed(
        &self,
        ctx: &BatchCtx,
        call: &ToolCall,
        key: DispatchKey<'_>,
    ) -> DispatchResult {
        if !self.holds || self.gives_up_at == Some(call.tool_call_id.0.as_str()) {
            return self.dispatch(ctx, call).await;
        }
        let held = ProviderHeldReply {
            tool_call_id: call.tool_call_id.clone(),
            call_key: key.call_key.into(),
            module: "provider".into(),
            reason: "running".into(),
            detail_digest: None,
        };
        let recorder = key.held_recorder.expect("the batch records holds");
        recorder.sync_held(&held).await.unwrap();
        std::future::pending().await
    }

    async fn batch_finished(&self, _: &BatchCtx) -> Result<(), ToolPlaneError> {
        if let Some(cancel) = self.cancel_on_batch_finished.lock().unwrap().take() {
            cancel.cancel();
        }
        Ok(())
    }
}

/// Hands over the late result of every held call at once, when there is one.
struct Late {
    has_results: bool,
    /// The calls whose provider was asked to stop because the run's scope ended.
    withdrawn: Mutex<Vec<String>>,
}

impl Late {
    fn new(has_results: bool) -> Self {
        Self {
            has_results,
            withdrawn: Mutex::default(),
        }
    }
}

#[async_trait::async_trait]
impl ProviderHeldLifecycle for Late {
    async fn wait(&self, _: &BatchCtx, call: &ToolCall, _: &ProviderHeldReply) -> DispatchResult {
        if !self.has_results {
            std::future::pending::<()>().await;
        }
        answer(&call.tool_call_id, "late")
    }

    async fn withdraw_held(&self, call: &ProviderHeldReply) -> Result<(), String> {
        panic!("nobody cancelled {}", call.tool_call_id.0)
    }

    async fn withdraw_after_scope_end(&self, call: &ProviderHeldReply) -> Result<(), String> {
        self.withdrawn
            .lock()
            .unwrap()
            .push(call.tool_call_id.0.clone());
        Ok(())
    }
}

/// Asks for its tool calls once, then answers.
struct Model {
    steps: Mutex<VecDeque<Vec<ContentBlock>>>,
    render_config: Value,
}

impl Model {
    fn calling(calls: &[&str]) -> Self {
        let calls = calls
            .iter()
            .map(|id| {
                ContentBlock::ToolCall(ToolCall {
                    tool_call_id: ToolCallId((*id).into()),
                    tool_name: "work".into(),
                    input: serde_json::json!({}).into(),
                    thought_signature: None,
                    provider_state: None,
                })
            })
            .collect();
        Self::asking(calls, serde_json::json!({"render_config": "stateless"}))
    }

    fn asking(calls: Vec<ContentBlock>, render_config: Value) -> Self {
        let done = vec![ContentBlock::Text {
            text: "Done.".into(),
        }];
        Self {
            steps: Mutex::new([calls, done].into()),
            render_config,
        }
    }

    /// A model whose runs serve the clock tools themselves. It asks for `work`, for an hour's
    /// sleep and then for the time.
    fn sleeping() -> Self {
        use crate::persistent_tests::{chatgpt_mode, clock_call, sleep_call};
        use broca_provider::persistent_reasoning::{self, PersistentReasoning, CURR_TIME_TOOL};
        let mut frozen = broca_provider::families::openai_responses_chatgpt_frozen_config("m");
        let mode = PersistentReasoning::Chatgpt(chatgpt_mode(NOW));
        assert!(persistent_reasoning::freeze(&mut frozen, mode));
        let calls = vec![
            clock_call("c1", "work", serde_json::json!({})),
            sleep_call("s2", 3_600_000),
            clock_call("t3", CURR_TIME_TOOL, serde_json::json!({})),
        ];
        Self::asking(calls, serde_json::to_value(&frozen).unwrap())
    }

    fn requests_left(&self) -> usize {
        self.steps.lock().unwrap().len()
    }
}

#[async_trait::async_trait]
impl Provider for Model {
    fn render_config_blob(&self) -> Value {
        self.render_config.clone()
    }

    async fn step(
        &self,
        _: StepId,
        _: &CallOptions,
    ) -> tokio::sync::mpsc::Receiver<NormalizedEvent> {
        let content = self
            .steps
            .lock()
            .unwrap()
            .pop_front()
            .expect("a scripted step");
        let finish_reason = match content[0] {
            ContentBlock::ToolCall(_) => FinishReason::ToolCalls,
            _ => FinishReason::Stop,
        };
        let (tx, rx) = tokio::sync::mpsc::channel(2);
        for event in [
            ProviderControl::AssistantMessage {
                message: AssistantMessage {
                    message_id: MessageId("m".into()),
                    content,
                },
            },
            ProviderControl::Finished {
                usage: Usage::default(),
                finish_reason,
                retries_used: 0,
            },
        ] {
            tx.try_send(NormalizedEvent::Control(event)).unwrap();
        }
        rx
    }
}

/// One stored chat and what stops its runs.
struct Chat {
    session: Session<MemoryBackend>,
    parts: crate::parts::MemoryParts,
    bind: BindIdentity,
}

/// Until the run's batch waits for its scope.
async fn waits(plane: &Plane) {
    let waits = plane.waits.notified();
    broca_test_support::wait_for("the batch waits for its scope", waits, || {
        "it did not".to_owned()
    })
    .await;
}

/// What can end a wait from outside.
#[derive(Default)]
struct Ends {
    cancel: CancellationToken,
    stop: CancellationToken,
    drain: CancellationToken,
}

impl Chat {
    async fn new() -> Self {
        let bind = BindIdentity::new("/synthetic", "scope", "s1");
        let session = Session::create(
            MemoryBackend::default(),
            SessionAddr("5e55105e55105e55".into()),
            SessionTriple {
                project_root: "/synthetic".into(),
                harness: "scope".into(),
                session: "s1".into(),
            },
            &DeploymentKey::new(1, &[7; 32]).creating(Cipher::None),
            false,
        )
        .await
        .unwrap();
        Self {
            session,
            parts: Default::default(),
            bind,
        }
    }

    fn seams<'a>(
        &self,
        model: &'a Model,
        plane: &'a Plane,
        held: &'a Late,
        ends: &Ends,
    ) -> Seams<'a, Model, Plane> {
        Seams {
            ordered: None,
            steer_yields: None,
            provider: model,
            tools: plane,
            bind: self.bind.clone(),
            out: None,
            cancel: ends.cancel.clone(),
            stop: ends.stop.clone(),
            held: Some(held),
            approval: &broca_core::capability::AllowAll,
            hook_plane: None,
            now_ms: &|| NOW,
            session_address: None,
            compaction_plane: None,
            compaction_session: None,
            compaction_changes: false,
            keep_warm: None,
            account_reports: None,
            max_same_account_wait: Default::default(),
            auth_selection: None,
            step_progress: None,
            accepting_drain: Some(ends.drain.clone()),
            model_call_ready: None,
            shutdown_seal: None,
            pause_for_auth_at_start: None,
            account_continue: None,
        }
    }

    /// A new run under a scope, whose `work` calls run in order when `sequential`.
    async fn run(
        &mut self,
        model: &Model,
        plane: &Plane,
        ends: &Ends,
        sequential: bool,
    ) -> Finished {
        let mode = if sequential { "sequential" } else { "parallel" };
        let request: SubmissionRequest = serde_json::from_value(serde_json::json!({
            "model": {"provider_module_id": "stub", "model_id": "m"},
            "input": [{"role": "user", "content": [{"type": "text", "text": "work"}]}],
            "policy_allowed": ["work"],
            "tools": [{"name": "work", "description": "", "execution_mode": mode,
                "input_schema": {"type": "object"}}],
        }))
        .unwrap();
        let mut request = broca_core::RunRequest::from_submission(
            request,
            RunId("r1".into()),
            self.bind.clone(),
            broca_protocol::SubmissionId(String::new()),
        );
        request.scope = Some(broca_protocol::SessionScope {
            owner: broca_protocol::BindPrincipal::Reserved {
                module_id: "owner".into(),
            },
            scope_ref: "chat".into(),
            scope_epoch: 1,
            agent_id_frozen: false,
            flow_id: None,
            sender: None,
            agent_id: None,
            run_id: None,
        });
        let control = broca_core::RunControl {
            cancel: Some(Default::default()),
            ..Default::default()
        };
        let operations = Writer::operations(&self.session);
        let admission =
            crate::admit::admission(&mut request, &control, model, operations, Some(NOW)).unwrap();
        let held = Late::new(false);
        let seams = self.seams(model, plane, &held, ends);
        crate::run::run(&mut self.session, &mut self.parts, admission, &seams)
            .await
            .unwrap()
    }

    async fn resume(&mut self, model: &Model, plane: &Plane, held: &Late) -> Finished {
        let seams = self.seams(model, plane, held, &Ends::default());
        crate::run::resume(&mut self.session, &self.parts, &seams)
            .await
            .unwrap()
    }

    /// The chat as the next process finds it when a crash kept the first `kept` of its records.
    async fn cut(&self, kept: usize) -> Self {
        let mut cut = Self::new().await;
        cut.parts.parts = self.parts.parts.clone();
        let records = self.records().await;
        cut.session.append(&records[..kept], true).await.unwrap();
        cut
    }

    /// What opening the chat does with a run that a crash left running.
    async fn seal(&mut self, model: &Model) -> Finished {
        let (plane, held) = (Plane::default(), Late::new(false));
        let seams = self.seams(model, &plane, &held, &Ends::default());
        let cause = broca_core::seal::SealCause::CrashOrphan;
        crate::run::seal(&mut self.session, &self.parts, &seams, cause)
            .await
            .unwrap()
    }

    async fn records(&self) -> Vec<Record> {
        let records = self.session.open_log_records().await.unwrap();
        records.into_iter().map(|(_, record)| record).collect()
    }

    /// Each stored result: the call, its outcome, and the result's text.
    async fn results(&self) -> Vec<(String, CallOutcome, String)> {
        let records = self.records().await;
        let text = |id: &ToolCallId| {
            records.iter().find_map(|record| match record {
                Record::ToolReply(reply) if reply.result.tool_call_id == *id => {
                    Some(reply.result.output.model_text())
                }
                _ => None,
            })
        };
        records
            .iter()
            .filter_map(|record| match record {
                Record::ToolOutcome(outcome) => {
                    let id = &outcome.tool_call_id;
                    Some((id.0.clone(), outcome.outcome, text(id).unwrap()))
                }
                _ => None,
            })
            .collect()
    }

    async fn error(&self) -> serde_json::Value {
        let records = self.records().await;
        let error = records.iter().rev().find_map(|record| match record {
            Record::RunEnd(end) => Some(end.error.as_ref()?.parse()),
            _ => None,
        });
        error.expect("the run ended with an error")
    }
}

/// A stop or a drain takes the run back to before its calls: none of them is stored or sent.
/// The next process waits anew, and either sends each call once or ends the run.
#[tokio::test]
async fn a_restart_during_the_wait_keeps_the_calls_for_the_next_process() {
    for (drains, comes_back) in [(true, true), (false, true), (true, false), (false, false)] {
        let mut chat = Chat::new().await;
        let model = Model::calling(&["c1", "c2"]);
        let plane = Plane::starting([Start::Waits]);
        let ends = Ends::default();
        let (paused, ()) = tokio::join!(chat.run(&model, &plane, &ends, false), async {
            waits(&plane).await;
            if drains { &ends.drain } else { &ends.stop }.cancel();
        });
        assert_eq!(paused.paused, Some(PauseReason::Restart), "drain: {drains}");
        assert!(!chat
            .records()
            .await
            .iter()
            .any(|record| matches!(record, Record::BatchStart(_) | Record::ToolReply(_))));

        let plane = Plane::starting([if comes_back {
            Start::Ready
        } else {
            Start::Gone
        }]);
        let ended = chat.resume(&model, &plane, &Late::new(false)).await;
        if comes_back {
            assert_eq!(ended.reason, RunFinishReason::Completed);
            assert_eq!(plane.sent(), ["c1", "c2"]);
        } else {
            assert_eq!(ended.reason, RunFinishReason::Error);
            assert!(plane.sent().is_empty());
            assert_eq!(chat.error().await["provider_code"], SCOPE_ENDED);
            assert_eq!(model.requests_left(), 1, "the model isn't asked again");
        }
    }
}

#[tokio::test]
async fn a_persons_stop_during_the_wait_ends_the_run_cancelled() {
    let mut chat = Chat::new().await;
    let model = Model::calling(&["c1"]);
    let plane = Plane::starting([Start::Waits]);
    let ends = Ends::default();
    let (ended, ()) = tokio::join!(chat.run(&model, &plane, &ends, false), async {
        waits(&plane).await;
        ends.cancel.cancel();
    });
    assert_eq!(
        (ended.reason, ended.paused),
        (RunFinishReason::Cancelled, None)
    );
    assert!(plane.sent().is_empty());
    assert_eq!(chat.results().await.len(), 1, "the call isn't left open");
    assert_eq!(model.requests_left(), 1);
}

/// A drain and a person's stop reach the waiting run together. The stop wins over the pause for
/// the restart, and the calls that were never sent get their results with the run's end.
#[tokio::test]
async fn a_persons_stop_that_comes_with_a_drain_leaves_no_call_open() {
    let mut chat = Chat::new().await;
    let model = Model::calling(&["c1", "c2"]);
    let plane = Plane::starting([Start::Waits]);
    let ends = Ends::default();
    let (ended, ()) = tokio::join!(chat.run(&model, &plane, &ends, false), async {
        waits(&plane).await;
        ends.drain.cancel();
        ends.cancel.cancel();
    });
    assert_eq!(
        (ended.reason, ended.paused),
        (RunFinishReason::Cancelled, None)
    );
    assert!(plane.sent().is_empty());
    let results = chat.results().await;
    let ids: Vec<&str> = results.iter().map(|(id, _, _)| id.as_str()).collect();
    assert_eq!(ids, ["c1", "c2"]);
    assert!(chat.session.conversation().open_tool_turn().is_none());
}

/// A run taken up again for a late result alone needs no route, so its plane is told that
/// nothing will be sent, and the result is taken whatever has become of the scope.
#[tokio::test]
async fn a_late_result_is_taken_without_a_route() {
    let mut chat = Chat::new().await;
    let model = Model::calling(&["c1"]);
    let plane = Plane {
        holds: true,
        ..Default::default()
    };
    let paused = chat.run(&model, &plane, &Ends::default(), false).await;
    let results = chat.results().await;
    assert_eq!(paused.paused, Some(PauseReason::ToolHeld), "{results:?}");
    assert_eq!(*plane.sends_nothing.lock().unwrap(), [false]);

    let plane = Plane::default();
    let ended = chat.resume(&model, &plane, &Late::new(true)).await;
    assert_eq!(*plane.sends_nothing.lock().unwrap(), [true]);
    assert_eq!(ended.reason, RunFinishReason::Completed);
    let results = chat.results().await;
    assert_eq!(
        results,
        [("c1".into(), CallOutcome::Completed, "late".into())]
    );
}

/// The first call is held, the second was never sent, and the scope is gone for good. A late
/// result that is there is stored; without one the hold is closed and withdrawn. Either way the
/// second call never ran.
#[tokio::test]
async fn a_late_result_that_is_there_survives_the_scopes_end() {
    for there in [true, false] {
        let mut chat = Chat::new().await;
        let model = Model::calling(&["c1", "c2"]);
        let plane = Plane {
            holds: true,
            ..Default::default()
        };
        let paused = chat.run(&model, &plane, &Ends::default(), true).await;
        assert_eq!(paused.paused, Some(PauseReason::ToolHeld));

        let plane = Plane::starting([Start::Gone]);
        let held = Late::new(there);
        let ended = chat.resume(&model, &plane, &held).await;
        assert_eq!(*plane.sends_nothing.lock().unwrap(), [false]);
        assert_eq!(ended.reason, RunFinishReason::Error);
        assert_eq!(chat.error().await["provider_code"], SCOPE_ENDED);
        assert!(plane.sent().is_empty());
        let results = chat.results().await;
        let [(first, outcome, text), (second, _, not_run)] = &results[..] else {
            panic!("{results:?}")
        };
        assert_eq!((first.as_str(), second.as_str()), ("c1", "c2"));
        assert!(not_run.contains("scope_not_live"), "{not_run}");
        let withdrawn = held.withdrawn.lock().unwrap().clone();
        if there {
            assert_eq!((*outcome, text.as_str()), (CallOutcome::Completed, "late"));
            assert!(withdrawn.is_empty());
        } else {
            assert_eq!(*outcome, CallOutcome::Unknown);
            assert_eq!(withdrawn, ["c1"]);
        }
    }
}

/// A stop that cuts the wait of a batch with a held call leaves the batch parked on that call,
/// with its unsent call still to be sent.
#[tokio::test]
async fn a_stop_during_the_wait_leaves_a_held_batch_as_it_is() {
    let mut chat = Chat::new().await;
    let model = Model::calling(&["c1", "c2"]);
    let plane = Plane {
        holds: true,
        ..Default::default()
    };
    chat.run(&model, &plane, &Ends::default(), true).await;

    let plane = Plane::starting([Start::Waits]);
    let ends = Ends::default();
    let held = Late::new(false);
    let seams = chat.seams(&model, &plane, &held, &ends);
    let (paused, ()) = tokio::join!(
        crate::run::resume(&mut chat.session, &chat.parts, &seams),
        async {
            waits(&plane).await;
            ends.stop.cancel();
        }
    );
    assert_eq!(paused.unwrap().paused, Some(PauseReason::ToolHeld));
    assert!(chat.results().await.is_empty());

    let plane = Plane::default();
    let ended = chat.resume(&model, &plane, &Late::new(true)).await;
    assert_eq!(ended.reason, RunFinishReason::Completed);
    assert_eq!(plane.sent(), ["c2"]);
}

/// The plane gave up the scope, and a person's cancel arrives while the batch closes: the
/// person's cancel decides the run's end, so the run ends cancelled and not with the scope's
/// error.
#[tokio::test]
async fn a_persons_cancel_after_the_scope_is_given_up_ends_the_run_cancelled() {
    let mut chat = Chat::new().await;
    let model = Model::calling(&["c1"]);
    let ends = Ends::default();
    let plane = Plane {
        cancel_on_batch_finished: Mutex::new(Some(ends.cancel.clone())),
        ..Plane::starting([Start::Gone])
    };
    let ended = chat.run(&model, &plane, &ends, false).await;
    assert_eq!(
        (ended.reason, ended.paused),
        (RunFinishReason::Cancelled, None)
    );
    let records = chat.records().await;
    let end = records
        .iter()
        .rev()
        .find_map(|record| match record {
            Record::RunEnd(end) => Some(end),
            _ => None,
        })
        .expect("the run wrote its end");
    assert_eq!(end.reason, RunFinishReason::Cancelled);
    assert!(
        end.error.is_none(),
        "a person's cancel carries no scope error: {:?}",
        end.error
    );
    assert!(plane.sent().is_empty());
    assert_eq!(model.requests_left(), 1, "the model isn't asked again");
}

/// A stop or a drain cuts a resumed batch's wait short while the held call's answer is ready
/// from its provider: the batch is still left as it was, with its unsent call unsent and no
/// outcome written, so a later resume sends the unsent call once and takes the held one.
#[tokio::test]
async fn a_stop_or_drain_during_the_wait_leaves_a_held_batch_with_an_unsent_call_untouched() {
    for drains in [false, true] {
        let mut chat = Chat::new().await;
        let model = Model::calling(&["c1", "c2"]);
        let holding = Plane {
            holds: true,
            ..Default::default()
        };
        chat.run(&model, &holding, &Ends::default(), true).await;
        assert!(chat.results().await.is_empty());

        let plane = Plane {
            holds: false,
            ..Plane::starting([Start::Waits])
        };
        let ends = Ends::default();
        let held = Late::new(true);
        let seams = chat.seams(&model, &plane, &held, &ends);
        let (paused, ()) = tokio::join!(
            crate::run::resume(&mut chat.session, &chat.parts, &seams),
            async {
                waits(&plane).await;
                if drains { &ends.drain } else { &ends.stop }.cancel();
            }
        );
        let paused = paused.unwrap();
        assert!(
            plane.sent().is_empty(),
            "drains: {drains}: nothing is sent once stopped"
        );
        let results = chat.results().await;
        assert!(
            results.is_empty(),
            "drains: {drains}: no outcome is written for the open batch: {results:?}"
        );
        assert!(
            !chat
                .records()
                .await
                .iter()
                .any(|record| matches!(record, Record::BatchEnd(_) | Record::RunEnd(_))),
            "drains: {drains}: batch and run stay open"
        );
        assert_eq!(
            (paused.reason, paused.paused),
            (RunFinishReason::Interrupted, Some(PauseReason::ToolHeld)),
            "drains: {drains}"
        );
        assert_eq!(model.requests_left(), 1, "drains: {drains}");

        let next_plane = Plane::default();
        let ended = chat.resume(&model, &next_plane, &Late::new(true)).await;
        assert_eq!(ended.reason, RunFinishReason::Completed, "drains: {drains}");
        assert_eq!(next_plane.sent(), ["c2"], "drains: {drains}");
    }
}

/// The run gave up its scope in the middle of a batch, and the process ended before the run's end
/// was written: right after the last result, or, as an earlier version could leave it, with the
/// batch closed. The scope is back when the next process goes on. The run still ends, and the model
/// isn't asked again.
#[tokio::test]
async fn a_run_that_gave_up_its_scope_ends_after_a_crash_even_if_the_scope_is_back() {
    for sequential in [false, true] {
        let mut chat = Chat::new().await;
        let model = Model::calling(&["c1", "c2"]);
        let plane = Plane {
            gives_up_at: Some("c1"),
            ..Default::default()
        };
        let ended = chat.run(&model, &plane, &Ends::default(), sequential).await;
        assert_eq!(ended.reason, RunFinishReason::Error);
        assert_eq!(chat.error().await["provider_code"], SCOPE_ENDED);
        let records = chat.records().await;
        let at = |wanted: fn(&Record) -> bool| records.iter().position(wanted).unwrap();
        let closed = at(|record| matches!(record, Record::BatchEnd(_)));
        let ended = at(|record| matches!(record, Record::RunEnd(_)));
        for kept in [closed, ended] {
            let label = format!("sequential: {sequential}, kept: {kept} of {closed} or {ended}");
            let mut cut = chat.cut(kept).await;
            let paused = cut.seal(&model).await;
            assert_eq!(paused.paused, Some(PauseReason::Restart), "{label}");
            let plane = Plane::default();
            let ended = cut.resume(&model, &plane, &Late::new(false)).await;
            assert_eq!(ended.reason, RunFinishReason::Error, "{label}");
            assert_eq!(cut.error().await["provider_code"], SCOPE_ENDED, "{label}");
            assert_eq!(cut.results().await.len(), 2, "{label}");
            assert!(plane.sent().is_empty(), "{label}");
            assert_eq!(model.requests_left(), 1, "{label}");
            assert!(cut.session.conversation().open_tool_turn().is_none());
        }
    }
}

/// The same, with a call that a provider still held when the process ended. A late result that is
/// there is stored, and otherwise the hold is closed and withdrawn.
#[tokio::test]
async fn a_held_call_of_a_run_that_gave_up_its_scope_is_closed_after_a_crash() {
    let mut chat = Chat::new().await;
    let model = Model::calling(&["c1", "c2"]);
    let plane = Plane {
        holds: true,
        gives_up_at: Some("c1"),
        ..Default::default()
    };
    let ended = chat.run(&model, &plane, &Ends::default(), false).await;
    assert_eq!(ended.reason, RunFinishReason::Error);
    let records = chat.records().await;
    let at = |wanted: fn(&Record) -> bool| records.iter().position(wanted).unwrap();
    let refused = at(|record| matches!(record, Record::ToolOutcome(_)));
    let held = at(|record| matches!(record, Record::ToolHeld(_)));
    let kept = refused.max(held) + 1;
    let outcomes = records[..kept].iter();
    let outcomes = outcomes.filter(|record| matches!(record, Record::ToolOutcome(_)));
    assert_eq!(outcomes.count(), 1, "the held call has no result yet");
    for there in [true, false] {
        let mut cut = chat.cut(kept).await;
        let (plane, late) = (Plane::default(), Late::new(there));
        let ended = cut.resume(&model, &plane, &late).await;
        assert_eq!(ended.reason, RunFinishReason::Error, "{there}");
        assert_eq!(cut.error().await["provider_code"], SCOPE_ENDED, "{there}");
        let results = cut.results().await;
        let expected = match there {
            true => CallOutcome::Completed,
            false => CallOutcome::Unknown,
        };
        assert_eq!((results[1].0.as_str(), results[1].1), ("c2", expected));
        let withdrawn = late.withdrawn.lock().unwrap().clone();
        assert_eq!(withdrawn.is_empty(), there, "{withdrawn:?}");
        assert_eq!(model.requests_left(), 1, "{there}");
    }
}

/// Drives `run` to its end. The clock stands still, so a run that starts a sleep would never end.
async fn without_sleeping(run: impl std::future::Future<Output = Finished>) -> Finished {
    broca_test_support::wait_for("the run ends without a sleep", run, || "it sleeps".into()).await
}

fn started_sleeps(records: &[Record]) -> usize {
    let sleeps = records.iter().filter(
        |record| matches!(record, Record::ToolIntent(intent) if intent.wake_at_ms.is_some()),
    );
    sleeps.count()
}

/// The scope is gone when a batch with a sleep opens, or when its other call is about to be sent.
/// The run ends at once: neither clock call runs, and each says so. After a kill right behind the
/// refused call, the next process ends the run the same way, though the scope is back.
#[tokio::test(start_paused = true)]
async fn a_run_that_gives_up_its_scope_leaves_its_clock_calls() {
    for at_open in [true, false] {
        let mut chat = Chat::new().await;
        let model = Model::sleeping();
        let plane = match at_open {
            true => Plane::starting([Start::Gone]),
            false => Plane {
                gives_up_at: Some("c1"),
                ..Default::default()
            },
        };
        let ends = Ends::default();
        let ended = without_sleeping(chat.run(&model, &plane, &ends, false)).await;
        assert_eq!(ended.reason, RunFinishReason::Error, "at open: {at_open}");
        assert_eq!(chat.error().await["provider_code"], SCOPE_ENDED);
        let records = chat.records().await;
        assert_eq!(started_sleeps(&records), 0, "at open: {at_open}");
        assert_left(&chat).await;
        assert!(plane.sent().is_empty());
        assert_eq!(model.requests_left(), 1, "at open: {at_open}");

        if !at_open {
            let refused = records
                .iter()
                .position(|record| matches!(record, Record::ToolOutcome(_)))
                .unwrap();
            let mut killed = chat.cut(refused + 1).await;
            assert_eq!(killed.results().await.len(), 1);
            let (plane, late) = (Plane::default(), Late::new(false));
            let ended = without_sleeping(killed.resume(&model, &plane, &late)).await;
            assert_eq!(ended.reason, RunFinishReason::Error);
            assert_eq!(killed.error().await["provider_code"], SCOPE_ENDED);
            assert_eq!(started_sleeps(&killed.records().await), 0);
            assert_left(&killed).await;
            assert!(plane.sent().is_empty());
            assert_eq!(model.requests_left(), 1);
        }
    }
}

/// Each of the three calls [`Model::sleeping`] makes says that the scope was gone.
async fn assert_left(chat: &Chat) {
    let results = chat.results().await;
    let ids: Vec<&str> = results.iter().map(|(id, _, _)| id.as_str()).collect();
    assert_eq!(ids, ["c1", "s2", "t3"]);
    for (id, _, text) in &results {
        assert!(text.contains("scope_not_live"), "{id}: {text}");
    }
    assert!(chat.session.conversation().open_tool_turn().is_none());
}

/// A restart cut the sleep, and the scope is gone when the next process takes the run up. The
/// sleep isn't waited for: it says for how long it slept, and the run ends.
#[tokio::test(start_paused = true)]
async fn a_started_sleep_ends_with_the_scope_of_its_run() {
    let mut chat = Chat::new().await;
    let model = Model::sleeping();
    let plane = Plane::default();
    let ends = Ends::default();
    let (paused, ()) = tokio::join!(chat.run(&model, &plane, &ends, false), async {
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        ends.stop.cancel();
    });
    assert_eq!(paused.paused, Some(PauseReason::Restart));
    assert_eq!(started_sleeps(&chat.records().await), 1);
    assert_eq!(chat.results().await.len(), 1);

    let (plane, late) = (Plane::starting([Start::Gone]), Late::new(false));
    let ended = without_sleeping(chat.resume(&model, &plane, &late)).await;
    assert_eq!(ended.reason, RunFinishReason::Error);
    assert_eq!(chat.error().await["provider_code"], SCOPE_ENDED);
    let results = chat.results().await;
    let [(_, _, ran), (_, _, slept), (_, _, not_run)] = &results[..] else {
        panic!("{results:?}")
    };
    assert_eq!(ran, "ran");
    assert_eq!(
        *slept,
        broca_provider::persistent_reasoning::sleep_stopped_output(0)
    );
    assert!(not_run.contains("scope_not_live"), "{not_run}");
    assert!(plane.sent().is_empty());
    assert_eq!(model.requests_left(), 1);
}

/// The session's folded state and the tool plane read the same codes as the end of a scope.
#[test]
fn the_stored_state_knows_every_code_of_an_ended_scope() {
    for code in [
        "scope_ended",
        "scope_not_live",
        "scope_parent_ended",
        "scope_unsupported",
        "scope_unverifiable",
        "scope_epoch_mismatch",
        "outcome_unknown",
    ] {
        assert_eq!(
            broca_session_store::fold::operations::scope_has_ended(code),
            scope_has_ended(code),
            "{code}"
        );
    }
}
