//! A call's result is written and synced as soon as the call answers, while the batch's other
//! calls still run: a `say` that answers at once is readable beside a `bash` that runs on, and
//! survives a power loss while `bash` runs. The next request still lists the batch's results in
//! the order the calls were planned.

use std::collections::VecDeque;
use std::sync::Mutex;
use std::time::Duration;

use async_trait::async_trait;
use broca_core::stub_plane::StubToolPlane;
use broca_core::tool_plane::{BatchCtx, DispatchResult, ToolPlane, ToolPlaneError};
use broca_core::ToolManifest;
use broca_protocol::content::{AssistantMessage, ContentBlock, FinishReason, Role, ToolCall};
use broca_protocol::request::CallOptions;
use broca_protocol::{
    BindIdentity, MessageId, NormalizedEvent, ProviderControl, RunId, StepId, SubmissionRequest,
    ToolCallId, Usage,
};
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::{Cipher, DeploymentKey};
use broca_session_store::record::Record;
use broca_session_store::session::Session;
use tokio::sync::mpsc;

use crate::parts::MemoryParts;
use crate::run::Seams;
use crate::writer::Writer;

mod restart_close_out;

const ADDR: &str = "e417e417e417e417";

fn finished(message: AssistantMessage, finish_reason: FinishReason) -> Vec<NormalizedEvent> {
    vec![
        NormalizedEvent::Control(ProviderControl::AssistantMessage { message }),
        NormalizedEvent::Control(ProviderControl::Finished {
            usage: Usage {
                input_tokens: Some(10),
                output_tokens: Some(1),
                ..Usage::default()
            },
            finish_reason,
            retries_used: 0,
        }),
    ]
}

fn call(id: &str, tool: &str) -> ContentBlock {
    ContentBlock::ToolCall(ToolCall {
        thought_signature: None,
        provider_state: None,
        tool_call_id: ToolCallId(id.into()),
        tool_name: tool.into(),
        input: serde_json::json!({}).into(),
    })
}

/// A step that calls `bash` and then `say`, and a final answer.
fn steps() -> VecDeque<Vec<NormalizedEvent>> {
    VecDeque::from([
        finished(
            AssistantMessage {
                message_id: MessageId("m-calls".into()),
                content: vec![call("bash-1", "bash"), call("say-1", "say")],
            },
            FinishReason::ToolCalls,
        ),
        finished(
            AssistantMessage {
                message_id: MessageId("m-answer".into()),
                content: vec![ContentBlock::Text {
                    text: "Done.".into(),
                }],
            },
            FinishReason::Stop,
        ),
    ])
}

struct Scripted {
    steps: Mutex<VecDeque<Vec<NormalizedEvent>>>,
}

#[async_trait]
impl broca_core::provider::Provider for Scripted {
    async fn step(&self, _step_id: StepId, _opts: &CallOptions) -> mpsc::Receiver<NormalizedEvent> {
        let step = self.steps.lock().unwrap().pop_front().unwrap_or_default();
        let (tx, rx) = mpsc::channel(8);
        for event in step {
            tx.try_send(event).unwrap();
        }
        rx
    }
}

/// Answers `say` at once. `bash` answers after a pause, first stopping every later write to the
/// backend when `crash` is set, as a process that dies while `bash` runs does.
struct Tools {
    inner: StubToolPlane,
    backend: &'static MemoryBackend,
    crash: bool,
}

#[async_trait]
impl ToolPlane for Tools {
    async fn batch_started(
        &self,
        ctx: &BatchCtx,
        calls: &[ToolCall],
        manifest: &ToolManifest,
    ) -> Result<(), ToolPlaneError> {
        self.inner.batch_started(ctx, calls, manifest).await
    }

    async fn dispatch(&self, ctx: &BatchCtx, call: &ToolCall) -> DispatchResult {
        if call.tool_name == "bash" {
            tokio::time::sleep(Duration::from_millis(300)).await;
            if self.crash {
                self.backend.crash_after(Some(0));
            }
        }
        self.inner.dispatch(ctx, call).await
    }

    async fn batch_finished(&self, ctx: &BatchCtx) -> Result<(), ToolPlaneError> {
        self.inner.batch_finished(ctx).await
    }
}

fn triple() -> SessionTriple {
    SessionTriple {
        project_root: "/synthetic".into(),
        harness: "early".into(),
        session: "s1".into(),
    }
}

fn deployment() -> broca_session_store::keys::DeploymentKey {
    DeploymentKey::new(1, &[7; 32])
}

/// Runs the two-call step to its end, or to the crash, and returns the backend.
async fn run_batch(crash: bool) -> &'static MemoryBackend {
    run_batch_with_parts(crash).await.0
}

/// [`run_batch`], also returning the setup parts the run stored, which its frozen admission is
/// read back from.
async fn run_batch_with_parts(crash: bool) -> (&'static MemoryBackend, MemoryParts) {
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let mut session = Session::create(
        backend,
        SessionAddr(ADDR.into()),
        triple(),
        &deployment().creating(Cipher::None),
        false,
    )
    .await
    .unwrap();
    let provider = Scripted {
        steps: Mutex::new(steps()),
    };
    let mut parts = MemoryParts::default();
    let ended = run_early(
        &mut session,
        &mut parts,
        backend,
        &provider,
        "early",
        Default::default(),
        crash,
    )
    .await;
    assert_eq!(ended.is_err(), crash, "{ended:?}");
    (backend, parts)
}

/// Runs `run_id` in the session to its end, or to the crash.
async fn run_early(
    session: &mut Session<&'static MemoryBackend>,
    parts: &mut MemoryParts,
    backend: &'static MemoryBackend,
    provider: &Scripted,
    run_id: &str,
    cancel: tokio_util::sync::CancellationToken,
    crash: bool,
) -> Result<crate::Finished, crate::LoopError> {
    let bind = BindIdentity::new("/synthetic", "early", "s1");
    let request: SubmissionRequest = serde_json::from_value(serde_json::json!({
        "model": {"provider_module_id": "stub", "model_id": "m"},
        "input": [{"role": "user", "content": [{"type": "text", "text": "run it and tell me"}]}],
        "tools": [
            {"name": "bash", "description": "runs a command", "input_schema": {"type": "object"}},
            {"name": "say", "description": "tells the person", "input_schema": {"type": "object"}},
        ],
    }))
    .unwrap();
    let mut request = broca_core::RunRequest::from_submission(
        request,
        RunId(run_id.into()),
        bind.clone(),
        broca_protocol::SubmissionId(String::new()),
    );
    request.policy_allowed = ["bash".to_owned(), "say".to_owned()].into();
    let control = broca_core::RunControl {
        cancel: Some(cancel.clone()),
        ..Default::default()
    };
    let now = || 1_800_000_000_000;
    let admission = crate::admit::admission(
        &mut request,
        &control,
        provider,
        Writer::operations(session),
        Some(now()),
    )
    .unwrap();
    let tools = Tools {
        inner: StubToolPlane::new()
            .with_canned_text("bash", "built")
            .with_canned_text("say", "sent"),
        backend,
        crash,
    };
    let seams = Seams {
        ordered: None,
        steer_yields: None,
        provider,
        tools: &tools,
        bind,
        out: None,
        cancel,
        stop: Default::default(),
        held: None,
        approval: &broca_core::capability::AllowAll,
        hook_plane: None,
        now_ms: &now,
        session_address: None,
        compaction_plane: None,
        compaction_session: None,
        compaction_changes: false,
        keep_warm: None,
        account_reports: None,
        max_same_account_wait: Default::default(),
        auth_selection: None,
        step_progress: None,
        accepting_drain: None,
        model_call_ready: None,
        shutdown_seal: None,
        pause_for_auth_at_start: None,
        account_continue: None,
    };
    crate::run::run(session, parts, admission, &seams).await
}

async fn reload(backend: &'static MemoryBackend) -> Session<&'static MemoryBackend> {
    backend.crash_after(None);
    Session::load(backend, SessionAddr(ADDR.into()), &triple(), &deployment())
        .await
        .unwrap()
}

/// Finishes whose replies and outcomes were synced together, in append order.
async fn committed_finishes(
    session: &Session<&'static MemoryBackend>,
) -> Vec<(String, u64, String, u64, u64)> {
    session
        .open_log_records()
        .await
        .unwrap()
        .windows(2)
        .filter_map(|records| {
            let (_, Record::ToolOutcome(outcome)) = &records[1] else {
                return None;
            };
            let (_, Record::ToolReply(reply)) = &records[0] else {
                panic!("a finish has no reply in its batch: {outcome:?}");
            };
            assert_eq!(reply.result.tool_call_id, outcome.tool_call_id);
            let fact = outcome.display_fact.as_ref().expect("a stored finish");
            assert_eq!(fact.unanswered, None);
            Some((
                outcome.tool_call_id.0.clone(),
                fact.finished_at_ms.unwrap(),
                fact.outcome.clone().unwrap(),
                fact.output_bytes.unwrap(),
                outcome.activity_watermark_ms.unwrap(),
            ))
        })
        .collect()
}

#[tokio::test]
async fn a_calls_result_is_written_while_the_batchs_other_call_still_runs() {
    // Nothing is written after `bash` answers: whatever the session holds was written before.
    let backend = run_batch(true).await;
    let session = reload(backend).await;
    assert_eq!(committed_finishes(&session).await, [say_finish()]);
}

fn say_finish() -> (String, u64, String, u64, u64) {
    (
        "say-1".into(),
        1_800_000_000_000,
        "ok".into(),
        4,
        1_800_000_000_000,
    )
}

#[tokio::test]
async fn a_result_a_reader_could_see_survives_a_power_loss_before_the_batch_ends() {
    // The power loss keeps only what was synced: the `say` result a reader could already see
    // must be part of it, or resume would find `say` without an outcome and stop the run.
    let backend = run_batch(true).await;
    let lost: &'static MemoryBackend = Box::leak(Box::new(backend.power_loss()));
    let session = reload(lost).await;
    assert_eq!(committed_finishes(&session).await, [say_finish()]);
}

#[tokio::test]
async fn the_next_request_lists_the_results_in_the_calls_order() {
    let backend = run_batch(false).await;
    let session = reload(backend).await;
    assert_eq!(
        committed_finishes(&session).await,
        [
            say_finish(),
            (
                "bash-1".into(),
                1_800_000_000_000,
                "ok".into(),
                5,
                1_800_000_000_000
            )
        ],
        "written as they answered"
    );
    let results: Vec<String> = Writer::conversation(&session)
        .held_messages_of(Role::Tool)
        .unwrap()
        .iter()
        .flat_map(|message| message.content.iter())
        .filter_map(|block| match block {
            ContentBlock::ToolResult(result) => Some(result.tool_call_id.0.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(results, ["bash-1", "say-1"], "listed in the calls' order");
}

/// Each call's outcome in the order they were written, as `id:Outcome`.
async fn outcomes(session: &Session<&'static MemoryBackend>) -> Vec<String> {
    session
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .filter_map(|(_, record)| match record {
            Record::ToolOutcome(outcome) => {
                Some(format!("{}:{:?}", outcome.tool_call_id.0, outcome.outcome))
            }
            _ => None,
        })
        .collect()
}

/// A person's steer the run hasn't placed yet: the run's end places it.
fn steer() -> Record {
    Record::Steer(broca_session_store::record::Steer {
        named_speaker: None,
        kept_notice: None,
        media: Vec::new(),
        input: vec![broca_protocol::content::Message::new(
            Role::User,
            vec![ContentBlock::Text {
                text: "also check the logs".into(),
            }],
        )],
        written_at_ms: Some(1_800_000_000_001),
        tags_v1: None,
        receipt: None,
        message_marks: None,
    })
}

/// The error the session's owner ends a failed run with.
fn loop_failed() -> broca_protocol::ProviderError {
    broca_protocol::ProviderError {
        class: broca_protocol::ErrorClass::Permanent,
        message: "storing the call's media failed".into(),
        provider_code: Some("runner_error".into()),
        provider_details: None,
        cause: None,
        provider_subcode: None,
        refusal: None,
        status: None,
        retry_after_secs: None,
        resets_at_ms: None,
        resets_at_source: None,
        limit_window: None,
        account_ref: None,
        credential_id: None,
        affordable_max_tokens: None,
        account_continue: None,
        media_failure: None,
        pool_reset: None,
    }
}

/// A run whose loop failed with its tool batch open, `say` answered and `bash` sent with no
/// result, as when storing a call's media fails while the log stays writable, and a person
/// steered in meanwhile. The owner's end closes the batch before it places the steer and ends
/// the run: `bash` gets an unknown outcome, the tool turn closes, and the session takes the next
/// append.
#[tokio::test]
async fn ending_a_failed_run_closes_its_open_batch_before_placing_a_steer() {
    let (backend, parts) = run_batch_with_parts(true).await;
    let mut session = reload(backend).await;
    session.append(&[steer()], true).await.unwrap();
    let facts = crate::run::open_run_facts(&session, &parts).await.unwrap();
    let ended = crate::run::end_run_with_error(
        &mut session,
        Some(facts),
        "early",
        broca_protocol::RunFinishReason::Error,
        &loop_failed(),
        1_800_000_000_002,
        None,
    )
    .await;
    assert!(ended.is_ok(), "end_run_with_error: {ended:?}");
    assert!(
        Writer::conversation(&session).open_tool_turn().is_none(),
        "the tool turn closes with the run"
    );
    assert_eq!(
        outcomes(&session).await,
        ["say-1:Completed", "bash-1:Unknown"]
    );
    let later = session.append(&[steer()], true).await;
    assert!(later.is_ok(), "a later append: {later:?}");
}

/// Records that the provider holds the open call `bash-1`.
async fn hold_bash(session: &mut Session<&'static MemoryBackend>) {
    let batch = Writer::operations(session)
        .run
        .as_ref()
        .and_then(|run| run.open_batch.clone())
        .expect("the batch is open");
    let position = (0..batch.calls.len())
        .find(|position| batch.id(*position).0 == "bash-1")
        .expect("bash is planned");
    session
        .append(
            &[Record::ToolHeld(broca_session_store::record::ToolHeld {
                batch_id: batch.batch_id.clone(),
                tool_call_id: ToolCallId("bash-1".into()),
                call_key: batch.key(position).expect("bash was sent").to_owned(),
                module: "provider".into(),
                reason: "running".into(),
                detail_digest: None,
                held_at_ms: 1_800_000_000_001,
                sequential: false,
            })],
            true,
        )
        .await
        .unwrap();
}

/// The held calls' lifecycle, logging each withdrawal.
#[derive(Default)]
struct Withdrawals(Mutex<Vec<String>>);

#[async_trait]
impl broca_core::tool_plane::ProviderHeldLifecycle for Withdrawals {
    async fn wait(
        &self,
        _ctx: &BatchCtx,
        _call: &ToolCall,
        _reply: &broca_core::tool_plane::ProviderHeldReply,
    ) -> DispatchResult {
        std::future::pending().await
    }

    async fn withdraw_held(
        &self,
        call: &broca_core::tool_plane::ProviderHeldReply,
    ) -> Result<(), String> {
        self.0.lock().unwrap().push(call.tool_call_id.0.clone());
        Ok(())
    }
}

/// A run that is cancelled before its first step sends nothing and ends once, also when the turn
/// before it was cut off with a call unanswered. The end then states that turn's facts anew, right
/// behind the run's end, and must still count as the end.
#[tokio::test]
async fn a_run_cancelled_at_its_start_ends_after_a_turn_that_was_cut_off() {
    let (backend, mut parts) = run_batch_with_parts(true).await;
    let mut session = reload(backend).await;
    hold_bash(&mut session).await;
    let facts = crate::run::open_run_facts(&session, &parts).await.unwrap();
    crate::run::end_run_with_error(
        &mut session,
        Some(facts),
        "early",
        broca_protocol::RunFinishReason::Error,
        &loop_failed(),
        1_800_000_000_002,
        None,
    )
    .await
    .unwrap();

    let cancel = tokio_util::sync::CancellationToken::new();
    cancel.cancel();
    let provider = Scripted {
        steps: Mutex::new(steps()),
    };
    let ended = run_early(
        &mut session,
        &mut parts,
        backend,
        &provider,
        "next",
        cancel,
        false,
    )
    .await
    .unwrap();
    assert_eq!(ended.reason, broca_protocol::RunFinishReason::Cancelled);
    assert_eq!(ended.paused, None);
    assert_eq!(provider.steps.lock().unwrap().len(), steps().len());
    let records = session.open_log_records().await.unwrap();
    let end = records
        .iter()
        .position(|(_, record)| matches!(record, Record::RunEnd(end) if end.run_id == "next"))
        .expect("the run's end is written");
    let after: Vec<_> = records[end + 1..]
        .iter()
        .map(|(_, record)| record)
        .collect();
    assert!(
        matches!(after[..], [Record::TurnFacts(_)]),
        "only the turn's facts follow the run's end: {after:?}"
    );
}

/// A failed run's end with a call its provider still holds: the call gets the held close
/// result, and its provider is asked to withdraw it, since nobody will collect its late result.
#[tokio::test]
async fn ending_a_failed_run_withdraws_a_call_its_provider_holds() {
    let (backend, parts) = run_batch_with_parts(true).await;
    let mut session = reload(backend).await;
    hold_bash(&mut session).await;
    let withdrawals = Withdrawals::default();
    let facts = crate::run::open_run_facts(&session, &parts).await.unwrap();
    let ended = crate::run::end_run_with_error(
        &mut session,
        Some(facts),
        "early",
        broca_protocol::RunFinishReason::Error,
        &loop_failed(),
        1_800_000_000_002,
        Some(&withdrawals),
    )
    .await;
    assert!(ended.is_ok(), "end_run_with_error: {ended:?}");
    assert!(
        Writer::conversation(&session).open_tool_turn().is_none(),
        "the tool turn closes with the run"
    );
    assert_eq!(
        outcomes(&session).await,
        ["say-1:Completed", "bash-1:Interrupted"]
    );
    let held_close = session
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .any(|(_, record)| {
            matches!(&record, Record::ToolOutcome(outcome)
                if outcome.tool_call_id.0 == "bash-1"
                    && outcome.reason.as_deref() == Some("provider_held_interrupted"))
        });
    assert!(held_close, "bash-1 gets the held close result");
    assert_eq!(*withdrawals.0.lock().unwrap(), ["bash-1"]);
}

/// Each way the session's owner ends a run outside its loop, with the run's tool batch open: a
/// failed loop's end, an end with the interruption reason the owner chose, and a refused
/// restart resume. Each closes the turn and places its results message, which carries its entry
/// facts like every other message, and the turn its calls' facts: `session.read` and
/// `session.head` refuse a session holding a message without them.
#[tokio::test]
async fn every_owner_end_places_the_closed_turn_with_its_facts() {
    // Every path is checked before the test fails, so a failure names each one missing facts.
    let mut missing = Vec::new();
    for path in ["failed", "interrupt_reason", "restart_refused"] {
        let (backend, parts) = run_batch_with_parts(true).await;
        let mut session = reload(backend).await;
        assert!(
            Writer::conversation(&session).open_tool_turn().is_some(),
            "{path}: the run left its tool turn open"
        );
        let facts = crate::run::open_run_facts(&session, &parts).await.unwrap();
        let now = 1_800_000_000_002;
        let reason = broca_protocol::RunFinishReason::Interrupted;
        let ended = match path {
            "failed" => {
                crate::run::end_run_with_error(
                    &mut session,
                    Some(facts),
                    "early",
                    reason,
                    &loop_failed(),
                    now,
                    None,
                )
                .await
            }
            "interrupt_reason" => {
                crate::run::end_run_with_error_and_interrupt_reason(
                    &mut session,
                    Some(facts),
                    "early",
                    reason,
                    &loop_failed(),
                    now,
                    Some("runner_crash".into()),
                    None,
                )
                .await
            }
            _ => {
                crate::run::end_restart_resume_refused(
                    &mut session,
                    Some(facts),
                    "early",
                    &loop_failed(),
                    now,
                    true,
                    None,
                )
                .await
            }
        };
        assert!(ended.is_ok(), "{path}: {ended:?}");
        let entries = session.entries(1, usize::MAX).await.unwrap();
        assert!(
            entries.iter().any(|entry| entry.message.role == Role::Tool),
            "{path}: the end placed the turn's results"
        );
        for entry in &entries {
            if entry.state.facts.is_none() {
                missing.push(format!(
                    "{path}: message {} has no entry facts",
                    entry.ordinal
                ));
            }
            let calls = entry
                .message
                .content
                .iter()
                .any(|block| matches!(block, ContentBlock::ToolCall(_)));
            if calls && entry.state.turn.is_none() {
                missing.push(format!(
                    "{path}: tool turn {} has no turn facts",
                    entry.ordinal
                ));
            }
        }
    }
    assert!(missing.is_empty(), "{missing:#?}");
}

/// An owner's end given no facts, as when the run's setup parts can't be read, still ends the
/// run, closing its open tool turn, through each of the three ways: a run that could never end
/// would be worse than a closed turn without its facts.
#[tokio::test]
async fn every_owner_end_without_facts_still_ends_the_run() {
    for path in ["failed", "interrupt_reason", "restart_refused"] {
        let backend = run_batch(true).await;
        let mut session = reload(backend).await;
        let now = 1_800_000_000_002;
        let ended = match path {
            "failed" => {
                crate::run::end_run_with_error(
                    &mut session,
                    None,
                    "early",
                    broca_protocol::RunFinishReason::Error,
                    &loop_failed(),
                    now,
                    None,
                )
                .await
            }
            "interrupt_reason" => {
                crate::run::end_run_with_error_and_interrupt_reason(
                    &mut session,
                    None,
                    "early",
                    broca_protocol::RunFinishReason::Interrupted,
                    &loop_failed(),
                    now,
                    Some("runner_crash".into()),
                    None,
                )
                .await
            }
            _ => {
                crate::run::end_restart_resume_refused(
                    &mut session,
                    None,
                    "early",
                    &loop_failed(),
                    now,
                    true,
                    None,
                )
                .await
            }
        };
        assert!(ended.is_ok(), "{path}: {ended:?}");
        let expected = match path {
            "failed" => broca_protocol::RunFinishReason::Error,
            _ => broca_protocol::RunFinishReason::Interrupted,
        };
        let run = Writer::operations(&session).run.clone().expect("a run");
        assert_eq!(run.finished, Some(expected), "{path}: the run ended");
        assert!(
            Writer::conversation(&session).open_tool_turn().is_none(),
            "{path}: the tool turn closes with the run"
        );
    }
}
