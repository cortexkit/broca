//! Boot recovery and shutdown cuts between a model's tool turn and the batch's durable end.

use super::*;
use broca_protocol::content::{AssistantMessage, ToolCall};
use broca_protocol::structured_output::{SKIPPED_AFTER_SUBMIT, SUBMIT_RESULT_TOOL};
use broca_protocol::{FinishReason, ProviderControl, RunFinishReason, Usage};
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::checkpoint::Checkpoint;
use broca_session_store::codec::Message;
use broca_session_store::head::SessionTriple;
use broca_session_store::log::ChainBase;
use broca_session_store::record::CallOutcome;
use broca_session_store::session::Session;
use serde_json::json;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

const CIPHER: Cipher = Cipher::XChaCha20Poly1305;
type Dispatches = Arc<Mutex<Vec<String>>>;

fn deployment() -> DeploymentKey {
    DeploymentKey::new(1, &[7; 32]).creating(CIPHER)
}

fn subject() -> (PathBuf, BindIdentity) {
    let dir = scratch_dir();
    let key = BindIdentity::new(dir.join("project"), "tool-batch-cuts", "s1");
    (dir, key)
}

fn instrumented(steps: Vec<Vec<NormalizedEvent>>) -> (CutExecutor, Dispatches) {
    let dispatches = Dispatches::default();
    let mut base = executor(Vec::new(), None);
    base.tool_dispatches = Some(Arc::clone(&dispatches));
    (
        CutExecutor {
            provider: Cutting::new(0, Vec::new(), steps),
            live: None,
            base,
        },
        dispatches,
    )
}

fn call(id: &str, name: &str, input: Value) -> ContentBlock {
    ContentBlock::ToolCall(ToolCall {
        tool_call_id: ToolCallId(id.into()),
        tool_name: name.into(),
        input: input.into(),
        thought_signature: None,
        provider_state: None,
    })
}

pub(super) fn read_call(id: &str) -> ContentBlock {
    call(id, "read", json!({"path": "synthetic.txt"}))
}

pub(super) fn tool_step(n: u64, content: Vec<ContentBlock>) -> Vec<NormalizedEvent> {
    vec![
        NormalizedEvent::Control(ProviderControl::AssistantMessage {
            message: AssistantMessage {
                message_id: MessageId(format!("a{n}")),
                content,
            },
        }),
        NormalizedEvent::Control(ProviderControl::Finished {
            usage: Usage::default(),
            finish_reason: FinishReason::ToolCalls,
            retries_used: 0,
        }),
    ]
}

async fn start(rig: &Rig, request: SubmissionRequest) {
    let reply = rig.send(request).await;
    assert!(matches!(reply, SendOutcome::Active { .. }), "{reply:?}");
}

async fn reopen(dir: PathBuf, key: BindIdentity) -> (Rig, Dispatches) {
    recover(dir, key, None).await
}

async fn recover(
    dir: PathBuf,
    key: BindIdentity,
    render_config: Option<Value>,
) -> (Rig, Dispatches) {
    let (mut executor, dispatches) = instrumented(vec![text_step("next", "after the cut")]);
    executor.provider.render_config = render_config;
    let rig = Rig::at_with_executor(dir, key, executor, None, CIPHER).await;
    rig.recover().await;
    rig.ended().await;
    (rig, dispatches)
}

async fn records(rig: &Rig) -> Vec<Record> {
    rig.view()
        .await
        .records_from(0)
        .await
        .unwrap()
        .into_iter()
        .map(|(_, record)| record)
        .collect()
}

async fn assert_single_result(rig: &Rig) {
    let records = records(rig).await;
    assert_eq!(
        records
            .iter()
            .filter(
                |r| matches!(r, Record::ToolReply(reply) if reply.result.tool_call_id.0 == "c1")
            )
            .count(),
        1
    );
    assert_eq!(
        records
            .iter()
            .filter(|r| matches!(r, Record::BatchEnd(_)))
            .count(),
        1
    );
}

async fn cut_in_tool_batch(after_result: bool) -> (Rig, Dispatches) {
    let (dir, key) = subject();
    let (mut executor, dispatches) = instrumented(vec![tool_step(1, vec![read_call("c1")])]);
    let reached = Arc::new(Notify::new());
    let gate = (Arc::clone(&reached), Arc::new(Notify::new()));
    if after_result {
        executor.base.batch_close_gate = Some(gate);
    } else {
        executor.base.planes.tool_gate = Some(gate);
    }
    let rig = Rig::at_with_executor(dir, key, executor, None, CIPHER).await;
    start(&rig, request("read it")).await;
    tokio::time::timeout(Duration::from_secs(30), reached.notified())
        .await
        .unwrap();
    assert_eq!(*dispatches.lock().unwrap(), ["c1"]);
    let records = records(&rig).await;
    assert!(records.iter().any(|r| matches!(r, Record::ToolIntent(_))));
    assert_eq!(
        records.iter().any(|r| matches!(r, Record::ToolOutcome(_))),
        after_result
    );
    assert!(!records.iter().any(|r| matches!(r, Record::BatchEnd(_))));
    (rig, dispatches)
}

#[tokio::test]
async fn crash_recovers_a_complete_tool_batch_without_dispatching_it_again() {
    let (live, _) = cut_in_tool_batch(true).await;
    let snapshot = live.snapshot_dir(false);
    live.stop().await;
    let (recovered, resent) = reopen(snapshot, live.key.clone()).await;
    assert_single_result(&recovered).await;
    assert!(resent.lock().unwrap().is_empty());
    assert_eq!(recovered.replies().await, ["after the cut"]);
    assert_eq!(recovered.provider.sent().len(), 1);
    recovered.stop().await;
}

#[tokio::test]
async fn shutdown_recovers_a_complete_tool_batch_without_dispatching_it_again() {
    let (live, _) = cut_in_tool_batch(true).await;
    live.stop().await;
    let (recovered, resent) = reopen(live.snapshot_dir(false), live.key.clone()).await;
    assert_single_result(&recovered).await;
    assert!(resent.lock().unwrap().is_empty());
    assert_eq!(recovered.replies().await, ["after the cut"]);
    assert_eq!(recovered.provider.sent().len(), 1);
    recovered.stop().await;
}

#[tokio::test]
async fn shutdown_and_crash_never_redispatch_a_call_with_only_an_intent() {
    let (live, _) = cut_in_tool_batch(false).await;
    let crash = live.snapshot_dir(false);
    live.stop().await;
    for snapshot in [crash, live.snapshot_dir(false)] {
        let (recovered, resent) = reopen(snapshot, live.key.clone()).await;
        assert!(resent.lock().unwrap().is_empty());
        assert!(recovered.provider.sent().is_empty());
        assert_single_result(&recovered).await;
        let records = records(&recovered).await;
        assert!(records
            .iter()
            .any(|r| matches!(r, Record::ToolOutcome(outcome)
            if outcome.tool_call_id.0 == "c1" && outcome.outcome == CallOutcome::Unknown)));
        assert!(records.iter().any(|r| matches!(r, Record::ToolReply(reply)
            if reply.result.tool_call_id.0 == "c1" && reply.result.is_error
                && reply.result.output.model_text().starts_with("outcome_unknown:"))));
        // The seal itself ends a batch with an unanswered call. A restart pause here would leave
        // the at-most-once decision to the resume alone.
        assert!(!records.iter().any(|r| matches!(r, Record::Pause(pause)
            if pause.reason == broca_protocol::PauseReason::Restart)));
        assert_eq!(
            recovered
                .view()
                .await
                .operations
                .run
                .as_ref()
                .unwrap()
                .finished,
            Some(RunFinishReason::Interrupted)
        );
        recovered.stop().await;
    }
}

/// A `clock.sleep` is the runner's own wait, so a cut during it leaves no call that may have run.
/// The next process, after a crash as after a stop, waits for what is left of the sleep, answers
/// it once and asks the model. The second process here starts after the wake time.
#[tokio::test]
async fn crash_and_shutdown_leave_the_rest_of_a_sleep_to_the_next_process() {
    use broca_provider::persistent_reasoning as persistent;
    let mut frozen = broca_provider::families::openai_responses_chatgpt_frozen_config("m");
    let mode = persistent::ChatgptPersistent {
        instructions: "Track the requested duration.".into(),
        turn_budget: persistent::TurnBudget {
            instructions: "Check the clock.".into(),
            deadline_template: "Finish by {{ deadline }}.".into(),
            budget_seconds: 86_400,
            refresh_interval_seconds: Some(43_200),
        },
        reminder_interval_seconds: 0,
        budget_start_ms: crate::actor::epoch_ms(),
    };
    assert!(persistent::freeze(
        &mut frozen,
        persistent::PersistentReasoning::Chatgpt(mode)
    ));
    let config = serde_json::to_value(&frozen).unwrap();
    let (dir, key) = subject();
    let sleep = call("s1", persistent::SLEEP_TOOL, json!({"duration_ms": 4_000}));
    let (mut executor, _) = instrumented(vec![tool_step(1, vec![sleep])]);
    executor.provider.render_config = Some(config.clone());
    let live = Rig::at_with_executor(dir, key, executor, None, CIPHER).await;
    start(&live, request("wait a little")).await;
    broca_test_support::wait_until("the run sleeps", || async {
        let records = records(&live).await;
        if records.iter().any(|r| matches!(r, Record::ToolIntent(_))) {
            Ok(())
        } else {
            Err(format!("{records:?}"))
        }
    })
    .await;
    let crash = live.snapshot_dir(false);
    live.stop().await;
    for snapshot in [crash, live.snapshot_dir(false)] {
        let (recovered, sent) = recover(snapshot, live.key.clone(), Some(config.clone())).await;
        let records = records(&recovered).await;
        let intents: Vec<_> = records
            .iter()
            .filter_map(|record| match record {
                Record::ToolIntent(intent) => Some(intent),
                _ => None,
            })
            .collect();
        assert_eq!(intents.len(), 1, "the sleep started again");
        let answers: Vec<_> = records
            .iter()
            .filter_map(|record| match record {
                Record::ToolReply(reply) => Some(reply),
                _ => None,
            })
            .collect();
        assert_eq!(answers.len(), 1);
        let text = answers[0].result.output.model_text();
        assert!(text.ends_with("Sleep completed."), "{text}");
        assert!(answers[0].finished_at_ms >= intents[0].wake_at_ms);
        assert!(sent.lock().unwrap().is_empty());
        assert_eq!(recovered.replies().await, ["after the cut"]);
        assert_eq!(recovered.provider.sent().len(), 1);
        let view = recovered.view().await;
        let run = view.operations.run.as_ref().unwrap();
        assert_eq!(run.finished, Some(RunFinishReason::Completed));
        recovered.stop().await;
    }
}

/// Keeps the encrypted log through the writer transaction ending the specified model step.
/// A batch interleaving does not cut inside a writer transaction.
fn cut_after_step(dir: &Path, key: &BindIdentity, step: u64) {
    let root = dir.join(broca_records::SESSION_STORAGE_DIR);
    let backend = LocalBackend::new(&root);
    let addr = SessionAddr(broca_core::session_addr(key));
    let (stored, _) = backend.read_stored_head(&addr).unwrap().unwrap();
    let (head, key) = broca_session_store::head::open(&stored, &deployment()).unwrap();
    let open = head.open_log.unwrap();
    let path = root
        .join("logs")
        .join(&addr.0)
        .join(broca_session_store::codec::hex(&open.change.0));
    let bytes = std::fs::read(&path).unwrap();
    let mut bind = head.session_id.0.to_vec();
    bind.extend_from_slice(&open.change.0);
    let log =
        broca_session_store::log::read(&bytes, &key.frame_key(), &bind, open.synced_len, |body| {
            let cp = Checkpoint::decode(body).map_err(|error| error.to_string())?;
            Ok(ChainBase {
                transcript: cp.transcript_base,
                ledger: cp.ledger_base,
            })
        })
        .unwrap();
    let at = log
        .batches
        .iter()
        .position(|batch| {
            (*batch)
                .clone()
                .any(|i| matches!(&log.records[i].1, Record::StepEnd(end) if end.step_id == step))
        })
        .expect("the requested model step ended");
    let cut = log.batch_starts[at + 1];
    std::fs::OpenOptions::new()
        .write(true)
        .open(path)
        .unwrap()
        .set_len(cut)
        .unwrap();
    // The completed source retired this marker. A crash at the selected cut would not have.
    crate::store_open::recovery::register_candidate(&root, &addr).unwrap();
}

/// A restart can come between a model's tool call and its dispatch. The continued run sends the
/// call first, and it may take an hour before the next model step starts. The run goes on all
/// that time, so callers read it as active, and the start-up sweep doesn't wait for the tool.
#[tokio::test]
async fn a_run_continued_with_an_unsent_call_is_readable_while_the_call_runs() {
    let (dir, key) = subject();
    let (executor, _) = instrumented(vec![
        tool_step(1, vec![read_call("c1")]),
        text_step("a2", "done"),
    ]);
    let live = Rig::at_with_executor(dir, key, executor, None, CIPHER).await;
    start(&live, request("read it")).await;
    live.ended().await;
    live.stop().await;
    let cut = live.snapshot_dir(false);
    cut_after_step(&cut, &live.key, 1);

    let (mut executor, sent) = instrumented(vec![text_step("next", "after the cut")]);
    let (running, finish) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    executor.base.planes.tool_gate = Some((Arc::clone(&running), Arc::clone(&finish)));
    let continued = Rig::at_with_executor(cut, live.key.clone(), executor, None, CIPHER).await;
    let sweep = {
        let registry = continued.registry.clone();
        registry.enable_restart_resumes();
        tokio::spawn(async move { registry.recover_store_crash_orphans().await })
    };
    tokio::time::timeout(Duration::from_secs(30), running.notified())
        .await
        .expect("the continued run sends the call");
    assert_eq!(*sent.lock().unwrap(), ["c1"]);
    assert_eq!(continued.status().await["state"], "active");
    let page = continued
        .registry
        .read(crate::serve::SessionReadRequest::new(
            continued.key.clone(),
            None,
            Some(10),
        ))
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_value(page).unwrap()["lineage_state"]["state"],
        "active"
    );
    tokio::time::timeout(Duration::from_secs(30), sweep)
        .await
        .expect("the sweep ends while the call runs")
        .unwrap()
        .unwrap();

    finish.notify_one();
    continued.ended().await;
    assert_single_result(&continued).await;
    assert_eq!(continued.replies().await, ["after the cut"]);
    continued.stop().await;
}

#[tokio::test]
async fn crash_before_dispatch_of_the_twentieth_repeat_keeps_the_tool_loop_limit() {
    let (dir, key) = subject();
    let (executor, sent) = instrumented(
        (1..=20)
            .map(|n| tool_step(n, vec![read_call(&format!("c{n}"))]))
            .collect(),
    );
    let live = Rig::at_with_executor(dir, key, executor, None, CIPHER).await;
    let mut req = request("read until the repeat guard stops the run");
    req.stop_when.clear();
    start(&live, req).await;
    live.ended().await;
    assert_eq!(
        *sent.lock().unwrap(),
        (1..=19).map(|n| format!("c{n}")).collect::<Vec<_>>()
    );
    live.stop().await;
    let crash = live.snapshot_dir(false);
    cut_after_step(&crash, &live.key, 20);
    let (recovered, resent) = reopen(crash, live.key.clone()).await;
    assert_eq!(
        *resent.lock().unwrap(),
        Vec::<String>::new(),
        "the twentieth call must not go out"
    );
    assert!(recovered.provider.sent().is_empty());
    let records = records(&recovered).await;
    assert_eq!(
        records
            .iter()
            .filter(|r| matches!(r, Record::ToolIntent(_)))
            .count(),
        19
    );
    assert_eq!(records.iter().filter(|r| matches!(r, Record::ToolOutcome(outcome) if outcome.outcome == CallOutcome::Completed)).count(), 19);
    assert!(records.iter().any(|record| matches!(record, Record::RunEnd(end)
        if end.reason == RunFinishReason::Error
            && end.error.as_ref().is_some_and(|error| error.parse()["provider_code"] == "tool_loop"))));
    recovered.stop().await;
}

fn submit_config() -> Value {
    json!({"structured_output": {
        "mode": "submit_tool", "name": "result", "schema_jcs": "{\"type\":\"object\"}",
        "enforcement": "best_effort", "delivery": "unconstrained"
    }})
}

/// Stores the prefix from the real submit transaction as a separate durable transaction to
/// exercise recovery when the final value and submit acknowledgement are already present.
async fn keep_submit_prefix(dir: &Path, key: &BindIdentity, source: Vec<Record>) {
    let backend = LocalBackend::new(dir.join(broca_records::SESSION_STORAGE_DIR));
    let addr = SessionAddr(broca_core::session_addr(key));
    let triple = SessionTriple {
        project_root: key.project_root.to_string_lossy().into_owned(),
        harness: key.harness.clone(),
        session: key.session.clone(),
    };
    let mut session = Session::load(backend, addr, &triple, &deployment())
        .await
        .unwrap();
    let first = source
        .iter()
        .position(|r| matches!(r, Record::StructuredResult(_)))
        .unwrap();
    let last = source
        .iter()
        .position(
            |r| matches!(r, Record::ToolOutcome(outcome) if outcome.tool_call_id.0 == "submit"),
        )
        .unwrap();
    session.append(&source[first..=last], true).await.unwrap();
}

async fn submit_cut(keep_outcome: bool) {
    let (dir, key) = subject();
    let (mut executor, sent) = instrumented(vec![tool_step(
        1,
        vec![
            call("submit", SUBMIT_RESULT_TOOL, json!({"answer": 42})),
            read_call("sibling"),
        ],
    )]);
    executor.provider.render_config = Some(submit_config());
    let live = Rig::at_with_executor(dir, key, executor, None, CIPHER).await;
    start(&live, request("submit an answer")).await;
    live.ended().await;
    assert!(sent.lock().unwrap().is_empty());
    let source = records(&live).await;
    assert!(source
        .iter()
        .any(|r| matches!(r, Record::StructuredResult(_))));
    live.stop().await;
    let crash = live.snapshot_dir(false);
    cut_after_step(&crash, &live.key, 1);
    if keep_outcome {
        keep_submit_prefix(&crash, &live.key, source).await;
    }
    let (recovered, resent) = recover(crash, live.key.clone(), Some(submit_config())).await;
    let records = records(&recovered).await;
    let resent = resent.lock().unwrap().clone();
    assert_eq!(
        (
            resent,
            recovered.provider.sent().len(),
            recovered.result().await["structured_output"]["value"].clone()
        ),
        (Vec::<String>::new(), 0, json!({"answer": 42})),
        "recovery must finish from the submit and must not run its sibling or ask the model again",
    );
    assert_eq!(
        records
            .iter()
            .filter(|r| matches!(r, Record::StructuredResult(_)))
            .count(),
        1
    );
    assert_eq!(
        records
            .iter()
            .filter(
                |r| matches!(r, Record::ToolOutcome(outcome) if outcome.tool_call_id.0 == "submit")
            )
            .count(),
        1
    );
    assert!(records.iter().any(|r| matches!(r, Record::ToolOutcome(outcome)
        if outcome.tool_call_id.0 == "sibling" && outcome.reason.as_deref() == Some(SKIPPED_AFTER_SUBMIT))));
    assert_eq!(
        recovered
            .view()
            .await
            .operations
            .run
            .as_ref()
            .unwrap()
            .finished,
        Some(RunFinishReason::Completed)
    );
    recovered.stop().await;
}

#[tokio::test]
async fn restart_pause_continues_from_the_durable_submit_call_not_its_sibling() {
    submit_cut(false).await;
}

#[tokio::test]
async fn crash_recovers_the_stored_submit_outcome_and_skips_its_sibling() {
    submit_cut(true).await;
}
