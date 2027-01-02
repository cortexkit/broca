use std::path::PathBuf;
use std::sync::Arc;

use broca_protocol::content::{ContentBlock, Message, Role, ToolOutput};
use broca_protocol::request::{GenerationConfig, ResponseFormat, ToolChoice};
use broca_protocol::spend_budget::{Period, Scope, SpendLimit};
use broca_protocol::{PauseReason, RunFinishReason, SpendLimitReached};
use broca_records::floor::{FEATURE_FLOOR_FILENAME, FORMAT_FLOOR_FILENAME};
use broca_session_loop::{settle_restored, LoopError, MemoryParts, Parts, Writer};
use broca_session_store::backend::{LocalBackend, MemoryBackend, SessionAddr, SessionBackend};
use broca_session_store::codec::Message as _;
use broca_session_store::fold::operations::CallState;
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::{random_id, Cipher, DeploymentKey};
use broca_session_store::record::{
    CallOutcome, Delivery, DeliveryOrdered, HarnessFrozen, HarnessHeldResult, HarnessThawed,
    PartKind, Pause, Placement, PromoteOutcome, QueuedSend, Record, RunEnd, SendPromoted,
    SendWaitReason, SendWaiting, SpendLimitPause, SpendLimitQuestion, Steer, ToolHeld,
};
use broca_session_store::session::Session;
use broca_session_store::synthetic::{Runs, Shape};
use serde_json::json;

const RUN: &str = "unfinished";
const RESTORED_AT: u64 = 1_800_000_000_000;
const STEER: &str = "Remember the steer accepted before the backup.";
const DELIVERED: &str = "Remember the message delivered before the backup.";
const KNOWN: &str = "The tool's recorded answer.";

fn addr() -> SessionAddr {
    SessionAddr("0123456789abcdef".into())
}

fn triple() -> SessionTriple {
    SessionTriple {
        project_root: "/project".into(),
        harness: "test".into(),
        session: "restored".into(),
    }
}

fn key() -> DeploymentKey {
    DeploymentKey::new(1, &[7; 32])
}

async fn create<B: SessionBackend>(backend: B, cipher: Cipher) -> Session<B> {
    Session::create(backend, addr(), triple(), &key().creating(cipher), true)
        .await
        .unwrap()
}

async fn reopen<B: SessionBackend>(backend: B) -> Session<B> {
    Session::load(backend, addr(), &triple(), &key())
        .await
        .unwrap()
}

fn user(text: &str) -> Message {
    Message::new(Role::User, vec![ContentBlock::Text { text: text.into() }])
}

async fn append_batches<B: SessionBackend>(session: &mut Session<B>, batches: Vec<Vec<Record>>) {
    for batch in batches {
        session.append(&batch, true).await.unwrap();
    }
}

async fn start_run<B: SessionBackend>(
    session: &mut Session<B>,
    runs: &mut Runs,
    id: &str,
) -> MemoryParts {
    let mut parts = MemoryParts::default();
    let mut batches = runs.start(id);
    let Record::RunStart(start) = &mut batches[0][0] else {
        panic!("expected a run start");
    };
    start.setup = vec![
        parts.put(PartKind::Tools, &json!([])).unwrap(),
        parts
            .put(PartKind::ResponseFormat, &json!(ResponseFormat::default()))
            .unwrap(),
    ];
    start.run_choices = Some(json!({"config": {
        "tool_choice": ToolChoice::default(),
        "generation": GenerationConfig::default(),
        "context_epoch": 0,
    }}));
    append_batches(session, batches).await;
    parts
}

async fn open_tool_turn<B: SessionBackend>(session: &mut Session<B>) -> MemoryParts {
    let mut runs = Runs::new(&Shape::production(6), 0);
    let parts = start_run(session, &mut runs, RUN).await;
    let [step, mut dispatch, mut answers]: [Vec<Record>; 3] =
        runs.tool_step(RUN, 1, 4).try_into().unwrap();
    session.append(&step, true).await.unwrap();
    // Of the four planned calls, keep the first answer, leave the second dispatched, put the
    // third on hold and omit the fourth intent (it never left the runner).
    dispatch.pop().unwrap();
    let Some(Record::ToolIntent(held)) = dispatch.last() else {
        panic!("expected an intent for the held call");
    };
    dispatch.push(Record::ToolHeld(ToolHeld {
        batch_id: held.batch_id.clone(),
        tool_call_id: held.tool_call_id.clone(),
        call_key: held.call_key.clone().unwrap(),
        module: held.module_id.clone().unwrap(),
        reason: "waiting for an answer".into(),
        detail_digest: None,
        held_at_ms: RESTORED_AT - 500,
        sequential: false,
    }));
    session.append(&dispatch, true).await.unwrap();
    let Record::ToolReply(reply) = &mut answers[0] else {
        panic!("expected the known reply");
    };
    reply.result.output = ToolOutput::Text { text: KNOWN.into() };
    session.append(&answers[..2], true).await.unwrap();
    let batch = session
        .operations()
        .run
        .as_ref()
        .unwrap()
        .open_batch
        .as_ref()
        .unwrap();
    assert_eq!(batch.state(0), CallState::Terminated);
    assert_eq!(batch.state(1), CallState::Dispatched);
    assert_eq!(batch.state(2), CallState::ProviderHeld);
    assert_eq!(batch.state(3), CallState::NotSent);
    parts
}

fn queued(id: &str, delivery: Option<&str>) -> Record {
    Record::QueuedSend(QueuedSend {
        media: Vec::new(),
        named_speaker: None,
        kept_notice: None,
        message_marks: None,
        submission_id: id.into(),
        send_id: Some(format!("send-{id}")),
        input: vec![user(id)],
        setup: Vec::new(),
        written_at_ms: Some(RESTORED_AT - 400),
        ts_ms: None,
        request: None,
        receipt: None,
        delivery: delivery.map(str::to_owned),
        wait_for_account: None,
        replaces_send_id: None,
        refuse_spend_limit: None,
    })
}

fn mixed_queue() -> Vec<Record> {
    vec![
        Record::Steer(Steer {
            input: vec![user(STEER)],
            written_at_ms: Some(RESTORED_AT - 400),
            tags_v1: None,
            receipt: None,
            media: Vec::new(),
            message_marks: None,
            named_speaker: None,
            kept_notice: None,
        }),
        Record::DeliveryOrdered(DeliveryOrdered {
            submission_id: "ordered".into(),
            order: json!({"modes": ["steer"]}),
            sent_by: None,
        }),
        queued("ordered", None),
        queued("promoted", None),
        Record::SendPromoted(SendPromoted {
            request_id: "promote-1".into(),
            caller: "test.caller".into(),
            send_id: "send-promoted".into(),
            submission_id: Some("promoted".into()),
            outcome: PromoteOutcome::Promoted,
            reason: None,
            run_id: Some(RUN.into()),
            at_ms: RESTORED_AT - 400,
        }),
        queued("interrupting", Some("interrupt")),
        queued("vault-waiting", None),
        Record::SendWaiting(SendWaiting {
            submission_id: "vault-waiting".into(),
            reason: SendWaitReason::CredentialVaultUnavailable,
            first_refused_ms: RESTORED_AT - 400,
            waiting: true,
            at_ms: RESTORED_AT - 400,
        }),
        queued("delivered", None),
        Record::Delivery(Delivery {
            submission_id: "delivered".into(),
            run_id: RUN.into(),
            mode: "steer".into(),
            input: vec![user(DELIVERED)],
            tool_call_id: None,
            appended_text: None,
            written_at_ms: Some(RESTORED_AT - 400),
            tags_v1: None,
            input_listed: Some(true),
            message: None,
        }),
    ]
}

async fn records<B: SessionBackend>(session: &Session<B>) -> Vec<Record> {
    session
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        // A writable reopen appends its own record to publish the writer's generation.
        .filter_map(|(_, record)| (!matches!(record, Record::WriterOpened(_))).then_some(record))
        .collect()
}

fn ends(records: &[Record]) -> Vec<&RunEnd> {
    records
        .iter()
        .filter_map(|record| match record {
            Record::RunEnd(end) => Some(end),
            _ => None,
        })
        .collect()
}

fn assert_restore_end(end: &RunEnd) {
    assert_eq!(end.run_id, RUN);
    assert_eq!(end.reason, RunFinishReason::Interrupted);
    assert_eq!(
        end.interrupt_reason.as_deref(),
        Some("restored_from_backup")
    );
    assert_eq!(end.ts_ms, Some(RESTORED_AT));
    assert_eq!(
        end.error.as_ref().unwrap().parse(),
        json!({
            "class": "permanent",
            "provider_code": "restored_from_backup",
            "message": "This turn was in progress when the backup was made. Some actions may already have run.",
        })
    );
}

fn assert_waiting_sends_ended(records: &[Record], mut ids: Vec<String>) {
    let mut actual: Vec<_> = records
        .iter()
        .filter_map(|record| match record {
            Record::SendEnded(ended) => {
                assert_eq!(
                    ended.reason,
                    Some(json!({"code": "delivery_unknown", "cause": "restored_from_backup"}))
                );
                Some(ended.submission_id.clone())
            }
            Record::Retraction(_) => panic!("nobody withdrew the waiting message"),
            _ => None,
        })
        .collect();
    actual.sort_unstable();
    ids.sort_unstable();
    assert_eq!(actual, ids);
}

fn assert_boundary_last(records: &[Record], at_ms: u64) {
    assert!(
        matches!(records.last(), Some(Record::RestoreBoundary(boundary)) if boundary.at_ms == at_ms)
    );
}

#[tokio::test]
async fn closes_an_open_tool_turn_and_preserves_known_words_without_delivering_the_queue() {
    for cipher in Cipher::ALL {
        let backend = MemoryBackend::default();
        let mut session = create(&backend, cipher).await;
        let parts = open_tool_turn(&mut session).await;
        session.append(&mixed_queue(), true).await.unwrap();
        let queue = &session.operations().queue;
        assert_eq!(queue.len(), 4);
        assert!(queue
            .iter()
            .any(|p| p.submission_id == "ordered" && p.ordered));
        assert!(queue
            .iter()
            .any(|p| p.submission_id == "promoted" && p.promoted_into.as_deref() == Some(RUN)));
        assert!(queue
            .iter()
            .any(|p| p.submission_id == "interrupting" && p.interrupt));
        assert!(queue
            .iter()
            .any(|p| p.submission_id == "vault-waiting" && p.waits_for_vault == Some(true)));
        assert_eq!(
            session
                .operations()
                .run
                .as_ref()
                .unwrap()
                .pending_steers
                .len(),
            2
        );
        let before = records(&session).await;
        settle_restored(&mut session, &parts, RESTORED_AT)
            .await
            .unwrap();
        drop(session);

        let durable = backend.power_loss();
        let session = reopen(&durable).await;
        assert!(session.operations().queue.is_empty());
        assert!(session
            .operations()
            .run
            .as_ref()
            .unwrap()
            .pending_steers
            .is_empty());
        assert!(session.conversation.open_tool_turn().is_none());
        let log = records(&session).await;
        assert_eq!(&log[..before.len()], &before);
        assert_waiting_sends_ended(
            &log,
            ["ordered", "promoted", "interrupting", "vault-waiting"]
                .map(str::to_owned)
                .to_vec(),
        );
        let [end] = ends(&log).try_into().unwrap();
        assert_restore_end(end);
        let tail = &log[before.len()..];
        assert!(tail[..4]
            .iter()
            .all(|record| matches!(record, Record::SendEnded(_))));
        assert!(!tail.iter().any(|record| matches!(
            record,
            Record::Delivery(_) | Record::ToolIntent(_) | Record::Pause(_) | Record::Resumed(_)
        )));
        assert_boundary_last(tail, RESTORED_AT);

        let replies: Vec<_> = log
            .iter()
            .filter_map(|record| match record {
                Record::ToolReply(reply) => Some(&reply.result),
                _ => None,
            })
            .collect();
        assert_eq!(replies.len(), 4);
        for (i, reply) in replies.iter().enumerate() {
            assert_eq!(reply.tool_call_id.0, format!("call-{RUN}-1-{i}"));
        }
        assert!(!replies[0].is_error);
        assert_eq!(replies[0].output.model_text(), KNOWN);
        assert!(
            replies[1].is_error
                && replies[1]
                    .output
                    .model_text()
                    .starts_with("outcome_unknown:")
        );
        assert!(
            replies[2].is_error
                && replies[2]
                    .output
                    .model_text()
                    .starts_with("provider_held_interrupted:")
        );
        assert!(replies[3].is_error && replies[3].output.model_text().starts_with("tool not run:"));
        let outcomes: Vec<_> = log
            .iter()
            .filter_map(|record| match record {
                Record::ToolOutcome(outcome) => Some((outcome.outcome, outcome.reason.as_deref())),
                _ => None,
            })
            .collect();
        assert_eq!(
            outcomes,
            [
                (CallOutcome::Completed, None),
                (CallOutcome::Unknown, None),
                (CallOutcome::Interrupted, Some("provider_held_interrupted")),
                (CallOutcome::Interrupted, None),
            ]
        );
        let steers: Vec<_> = tail
            .iter()
            .filter_map(|record| match record {
                Record::Input(input)
                    if matches!(input.placement, Placement::Steer | Placement::Delivered) =>
                {
                    assert!(input.receipt_seq.is_some());
                    Some(input.message.as_ref().clone())
                }
                _ => None,
            })
            .collect();
        assert_eq!(steers, [user(STEER), user(DELIVERED)]);
        for (ordinal, text) in [(4, STEER), (5, DELIVERED)] {
            let entry = session.entry_at(ordinal).await.unwrap().unwrap();
            assert_eq!(entry.message.content, user(text).content);
            assert_eq!(
                entry.state.facts.as_ref().unwrap().run_id.as_deref(),
                Some(RUN)
            );
        }
    }
}

fn pause(reason: PauseReason) -> Record {
    Record::Pause(Pause {
        run_id: RUN.into(),
        reason,
        ts_ms: Some(RESTORED_AT - 500),
        error: None,
        account_limit: None,
        spend_limit: (reason == PauseReason::SpendLimit).then(|| {
            Box::new(SpendLimitPause {
                detail: SpendLimitReached::new(SpendLimit::new(
                    Scope::Overall,
                    Period::Day,
                    20,
                    21,
                    5,
                )),
                request_id: "budget-request".into(),
                question: SpendLimitQuestion::BudgetOwner,
            })
        }),
        unsettled: None,
        routing_admission: None,
    })
}

#[tokio::test]
async fn interrupts_restart_sign_in_and_spending_pauses_and_keeps_completed_ends() {
    for reason in [
        PauseReason::Restart,
        PauseReason::AuthRequired,
        PauseReason::SpendLimit,
    ] {
        let backend = MemoryBackend::default();
        let mut session = create(&backend, Cipher::None).await;
        let mut runs = Runs::new(&Shape::production(6), 0);
        start_run(&mut session, &mut runs, "completed").await;
        append_batches(&mut session, runs.finish("completed", 1)).await;
        let before = records(&session).await;
        // The latest run is already complete and its (deliberately unreadable) setup isn't needed.
        settle_restored(&mut session, &MemoryParts::default(), RESTORED_AT - 1000)
            .await
            .unwrap();
        let after = records(&session).await;
        assert_eq!(&after[..before.len()], &before);
        assert_eq!(after.len(), before.len() + 1);
        assert_boundary_last(&after, RESTORED_AT - 1000);

        let parts = start_run(&mut session, &mut runs, RUN).await;
        session.append(&[pause(reason)], true).await.unwrap();
        drop(session);
        let mut session = reopen(&backend).await;
        assert_eq!(
            session.operations().run.as_ref().unwrap().paused,
            Some(reason)
        );
        settle_restored(&mut session, &parts, RESTORED_AT)
            .await
            .unwrap();
        drop(session);
        let durable = backend.power_loss();
        let session = reopen(&durable).await;
        let log = records(&session).await;
        let [original, interrupted] = ends(&log).try_into().unwrap();
        assert_eq!(original, ends(&before)[0]);
        assert_eq!(original.reason, RunFinishReason::Completed);
        assert_restore_end(interrupted);
        assert!(session.operations().run.as_ref().unwrap().paused.is_none());
        assert_boundary_last(&log, RESTORED_AT);
    }
}

struct ScratchRoot(PathBuf);

impl ScratchRoot {
    fn new() -> Self {
        let name = broca_session_store::codec::hex(&random_id().0);
        let dir = broca_test_support::scratch_root().join(format!("settle-restored-{name}"));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn backend(&self) -> LocalBackend {
        LocalBackend::for_state_root(self.0.join("session-store-durable"), &self.0)
    }

    async fn stored(&self, backend: &LocalBackend, session: &Session<&LocalBackend>) -> Stored {
        let (log, _) = session.open_log();
        let end = backend.log_end(&addr(), &log).await.unwrap();
        let (head, version) = backend.read_head(&addr()).await.unwrap().unwrap();
        Stored {
            head,
            version,
            log: backend.read_log(&addr(), &log, 0..end).await.unwrap(),
            floors: [FEATURE_FLOOR_FILENAME, FORMAT_FLOOR_FILENAME].map(
                |name| match std::fs::read(self.0.join(name)) {
                    Ok(bytes) => Some(bytes),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
                    Err(error) => panic!("could not read {name}: {error}"),
                },
            ),
        }
    }
}

impl Drop for ScratchRoot {
    fn drop(&mut self) {
        broca_test_support::remove_rig_dir(&self.0);
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Stored {
    head: Vec<u8>,
    version: u64,
    log: Vec<u8>,
    floors: [Option<Vec<u8>>; 2],
}

fn saved_answer<B: SessionBackend>(session: &Session<B>) -> HarnessHeldResult {
    let run = session.operations().run.as_ref().unwrap();
    let held = run.open_batch.as_ref().unwrap().held_reply(2).unwrap();
    HarnessHeldResult {
        run_id: run.run_id.clone(),
        batch_id: held.batch_id.clone(),
        tool_call_id: held.tool_call_id.clone(),
        module: held.module.clone(),
        call_key: held.call_key.clone(),
        event_id: "known-event".into(),
        result: broca_protocol::content::ToolResult {
            tool_call_id: held.tool_call_id.clone(),
            output: ToolOutput::Text {
                text: "A known answer saved while frozen.".into(),
            },
            is_error: false,
            cut: None,
            provider_error_code: None,
            refused: false,
        },
        hooked: None,
        media: Vec::new(),
    }
}

#[tokio::test]
async fn unresolved_frozen_or_thawed_answers_require_the_original_setup_before_any_write() {
    for thawed in [false, true] {
        let root = ScratchRoot::new();
        let backend = root.backend();
        let mut session = create(&backend, Cipher::XChaCha20Poly1305).await;
        let parts = open_tool_turn(&mut session).await;
        session
            .append(&[queued("pending", None)], true)
            .await
            .unwrap();
        let mut setup = vec![Record::HarnessFrozen(HarnessFrozen {
            move_id: "move".into(),
            request_key: "freeze".into(),
        })];
        let saved = thawed.then(|| saved_answer(&session));
        if let Some(saved) = &saved {
            setup.push(Record::HarnessHeldResult(Arc::new(saved.clone())));
            setup.push(Record::HarnessThawed(HarnessThawed {
                move_id: "move".into(),
                request_key: "thaw".into(),
            }));
        }
        session.append(&setup, true).await.unwrap();
        let before = root.stored(&backend, &session).await;
        let fence = session.operations().harness_freeze.clone();
        assert_eq!(fence.is_none(), thawed);
        assert!(matches!(
            settle_restored(&mut session, &MemoryParts::default(), RESTORED_AT).await,
            Err(LoopError::Parts(_))
        ));
        assert!(!session.poisoned());
        assert_eq!(root.stored(&backend, &session).await, before);
        drop(session);

        let session = Session::view(&backend, addr(), &triple(), &key())
            .await
            .unwrap();
        assert_eq!(root.stored(&backend, &session).await, before);
        assert_eq!(session.operations().harness_freeze, fence);
        let [pending] = session.operations().queue.as_slice() else {
            panic!("pending send lost")
        };
        assert_eq!(pending.submission_id, "pending");
        let run = session.operations().run.as_ref().unwrap();
        assert!(run.finished.is_none());
        let held = run.open_batch.as_ref().unwrap().saved_held_result(2);
        assert_eq!(
            held.map(|value| value.encode()),
            saved.as_ref().map(|value| value.encode())
        );
        drop(session);
        let mut session = reopen(&backend).await;
        settle_restored(&mut session, &parts, RESTORED_AT)
            .await
            .unwrap();
        drop(session);
        let session = Session::view(&backend, addr(), &triple(), &key())
            .await
            .unwrap();
        assert_eq!(session.operations().harness_freeze, fence);
        let log = records(&session).await;
        let [end] = ends(&log).try_into().unwrap();
        assert_restore_end(end);
        assert_boundary_last(&log, RESTORED_AT);
        assert_waiting_sends_ended(&log, vec!["pending".to_owned()]);
        assert!(session.conversation.open_tool_turn().is_none());
        assert_eq!(log.iter().filter(|r| matches!(r, Record::ToolReply(reply) if reply.result.output.model_text() == "A known answer saved while frozen.")).count(), usize::from(thawed));
    }
}

#[tokio::test]
async fn a_saved_answer_and_its_hook_receipt_survive_a_cut_without_lifting_the_freeze() {
    let source = MemoryBackend::default();
    let mut session = create(&source, Cipher::XChaCha20Poly1305).await;
    let parts = open_tool_turn(&mut session).await;
    let mut saved = saved_answer(&session);
    let hooks = json!({"synthetic": "edited"});
    saved.hooked = Some(broca_session_store::record::HookedHeldResult {
        reason: None,
        hooks: Some(hooks.clone().into()),
        unanswered: None,
    });
    session
        .append(
            &[
                Record::HarnessFrozen(HarnessFrozen {
                    move_id: "from-old-computer".into(),
                    request_key: "freeze".into(),
                }),
                Record::HarnessHeldResult(Arc::new(saved.clone())),
                queued("pending", None),
            ],
            true,
        )
        .await
        .unwrap();
    let fence = session.operations().harness_freeze.clone();
    let before = records(&session).await;
    drop(session);
    for cuts in [0, 1, 2, 3] {
        let crashed = source.snapshot();
        let mut session = reopen(&crashed).await;
        crashed.crash_after(Some(cuts));
        assert!(matches!(
            settle_restored(&mut session, &parts, RESTORED_AT).await,
            Err(LoopError::Session(_))
        ));
        drop(session);
        let durable = crashed.power_loss();
        let mut session = reopen(&durable).await;
        settle_restored(&mut session, &parts, RESTORED_AT)
            .await
            .unwrap();
        drop(session);
        let session = reopen(&durable).await;
        assert_eq!(session.operations().harness_freeze, fence);
        let log = records(&session).await;
        assert_eq!(log[..before.len()], before);
        let tail = &log[before.len()..];
        assert!(!tail.iter().any(|r| matches!(
            r,
            Record::HarnessThawed(_)
                | Record::ToolIntent(_)
                | Record::Resumed(_)
                | Record::Delivery(_)
        )));
        assert_waiting_sends_ended(&log, vec!["pending".to_owned()]);
        assert_eq!(
            tail.iter()
                .filter(|r| matches!(r, Record::ToolReply(reply) if reply.result == saved.result))
                .count(),
            1
        );
        let outcomes: Vec<_> = tail
            .iter()
            .filter_map(|record| match record {
                Record::ToolOutcome(outcome) if outcome.tool_call_id == saved.tool_call_id => {
                    Some(outcome)
                }
                _ => None,
            })
            .collect();
        assert_eq!(outcomes.len(), 1);
        assert_eq!(outcomes[0].outcome, CallOutcome::Completed);
        assert_eq!(outcomes[0].hooks.as_ref().unwrap().parse(), hooks);
        let [end] = ends(&log).try_into().unwrap();
        assert_restore_end(end);
        assert_boundary_last(&log, RESTORED_AT);
    }
}

#[tokio::test]
async fn unreadable_run_parts_stop_before_ending_sends_and_can_be_retried() {
    let root = ScratchRoot::new();
    let backend = root.backend();
    let mut session = create(&backend, Cipher::XChaCha20Poly1305).await;
    let parts = open_tool_turn(&mut session).await;
    session
        .append(&[queued("pending", None)], true)
        .await
        .unwrap();
    let before = root.stored(&backend, &session).await;
    assert!(matches!(
        settle_restored(&mut session, &MemoryParts::default(), RESTORED_AT).await,
        Err(LoopError::Parts(_))
    ));
    assert_eq!(root.stored(&backend, &session).await, before);
    drop(session);

    let mut session = reopen(&backend).await;
    assert_eq!(session.operations().queue.len(), 1);
    let log = records(&session).await;
    assert!(!log.iter().any(|record| matches!(
        record,
        Record::SendEnded(_) | Record::RunEnd(_) | Record::RestoreBoundary(_)
    )));
    settle_restored(&mut session, &parts, RESTORED_AT)
        .await
        .unwrap();
    drop(session);
    let session = reopen(&backend).await;
    assert!(session.operations().queue.is_empty());
    let log = records(&session).await;
    assert_waiting_sends_ended(&log, vec!["pending".into()]);
    let [end] = ends(&log).try_into().unwrap();
    assert_restore_end(end);
    assert_boundary_last(&log, RESTORED_AT);
}

#[tokio::test]
async fn retries_after_each_durable_cut_without_repeating_send_or_run_ends() {
    let source = MemoryBackend::default();
    let mut session = create(&source, Cipher::None).await;
    let parts = open_tool_turn(&mut session).await;
    session.append(&mixed_queue(), true).await.unwrap();
    let extra: Vec<_> = (0..254)
        .map(|i| queued(&format!("extra-{i}"), None))
        .collect();
    session.append(&extra, true).await.unwrap();
    let ids: Vec<_> = session
        .operations()
        .queue
        .iter()
        .map(|pending| pending.submission_id.clone())
        .collect();
    assert_eq!(ids.len(), 258);
    let before = records(&session).await;
    drop(session);

    // The memory backend counts one mutation per log append and one for the head write that
    // declares the boundary's format. A power loss keeps only log bytes that were synced.
    for (mutations, sends_ended, ended) in [
        (0, 0, false),
        (1, 256, false),
        (2, 258, false),
        (3, 258, true),
        (4, 258, true),
    ] {
        let crashed = source.snapshot();
        let mut session = reopen(&crashed).await;
        crashed.crash_after(Some(mutations));
        let result = settle_restored(&mut session, &parts, RESTORED_AT).await;
        assert!(
            matches!(result, Err(LoopError::Session(_))),
            "cut after {mutations} mutations: {result:?}"
        );
        drop(session);

        let durable = crashed.power_loss();
        let mut session = reopen(&durable).await;
        assert_eq!(
            session.operations().queue.len(),
            ids.len() - sends_ended,
            "cut after {mutations} mutations"
        );
        let interrupted = records(&session).await;
        assert_eq!(&interrupted[..before.len()], &before);
        assert_waiting_sends_ended(&interrupted, ids[..sends_ended].to_vec());
        assert_eq!(ends(&interrupted).len(), usize::from(ended));
        assert!(!interrupted
            .iter()
            .any(|record| matches!(record, Record::RestoreBoundary(_))));
        assert_eq!(
            interrupted
                .iter()
                .filter(|record| matches!(record, Record::ToolReply(_)))
                .count(),
            if ended { 4 } else { 1 }
        );
        assert_eq!(interrupted.iter().any(|record| matches!(record, Record::Input(input) if input.placement == Placement::Steer)), ended);

        settle_restored(&mut session, &parts, RESTORED_AT)
            .await
            .unwrap();
        drop(session);
        let mut session = reopen(&durable).await;
        let once = records(&session).await;
        assert!(session.operations().queue.is_empty());
        assert_waiting_sends_ended(&once, ids.clone());
        let [end] = ends(&once).try_into().unwrap();
        assert_restore_end(end);
        assert_boundary_last(&once, RESTORED_AT);
        assert!(!once[before.len()..]
            .iter()
            .any(|record| matches!(record, Record::Delivery(_))));

        settle_restored(&mut session, &parts, RESTORED_AT + 1)
            .await
            .unwrap();
        drop(session);
        let durable = durable.power_loss();
        let session = reopen(&durable).await;
        let twice = records(&session).await;
        assert!(session.operations().queue.is_empty());
        assert_eq!(&twice[..once.len()], &once);
        assert_eq!(twice.len(), once.len() + 1);
        assert_boundary_last(&twice, RESTORED_AT + 1);
    }
}
