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
        self.sent.lock().unwrap().push(call.tool_call_id.0.clone());
        answer(&call.tool_call_id, "ran")
    }

    async fn dispatch_keyed(
        &self,
        ctx: &BatchCtx,
        call: &ToolCall,
        key: DispatchKey<'_>,
    ) -> DispatchResult {
        if !self.holds {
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
        self.withdrawn
            .lock()
            .unwrap()
            .push(call.tool_call_id.0.clone());
        Ok(())
    }
}

/// Asks for its tool calls once, then answers.
struct Model(Mutex<VecDeque<Vec<ContentBlock>>>);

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
        let done = vec![ContentBlock::Text {
            text: "Done.".into(),
        }];
        Self(Mutex::new([calls, done].into()))
    }

    fn requests_left(&self) -> usize {
        self.0.lock().unwrap().len()
    }
}

#[async_trait::async_trait]
impl Provider for Model {
    async fn step(
        &self,
        _: StepId,
        _: &CallOptions,
    ) -> tokio::sync::mpsc::Receiver<NormalizedEvent> {
        let content = self.0.lock().unwrap().pop_front().expect("a scripted step");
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
