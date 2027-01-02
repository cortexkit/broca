use super::*;

use broca_protocol::content::{ContentBlock, Message, Role};
use broca_protocol::request::ModelHandle;
use broca_protocol::{RunFinishReason, RunId, ToolCallId};
use broca_records::session_storage::StorageClass;
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::codec::Digest;
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::{Cipher, DeploymentKey};
use broca_session_store::record::{
    Event, Input, Pause, Placement, Resumed, RunEnd, RunStart, StepEnd, StepRefused, StepStart,
    ToolIntent,
};
use broca_session_store::session::Session;
use serde_json::json;
use std::future::Future;
use std::path::Path;
use std::time::Duration;

use crate::executor::RunExecutor;
use crate::late_results_store::spending::SessionIdentity;
use ReconcileOutcome::{Confirmed, NotCommitted, Unknown, Unresolved};

const RUN: &str = "first";
const REQUEST: &str = "fixture-question";
const KEY_ID: u16 = 9;

struct NoRuns;

impl RunExecutor for NoRuns {}

fn deployment(cipher: Cipher) -> DeploymentKey {
    DeploymentKey::new(KEY_ID, &[5; 32]).creating(cipher)
}

async fn runtime(root: &Path, cipher: Cipher, load_key: bool) -> Arc<StoreRuntime> {
    let runtime = StoreRuntime::open_without_key(
        root,
        KEY_ID,
        cipher,
        Arc::new(NoRuns),
        Duration::from_secs(60),
    )
    .await
    .expect("open the fixture store");
    if load_key {
        runtime.load_key_for_test(deployment(cipher)).unwrap();
    }
    Arc::new(runtime)
}

struct Fixture {
    root: std::path::PathBuf,
    class: StorageClass,
    store: Arc<StoreRuntime>,
    chat: Session<LocalBackend>,
}

impl Fixture {
    async fn new(cipher: Cipher) -> Self {
        let root = broca_test_support::scratch_root().join(broca_session_store::codec::hex(
            &broca_session_store::keys::random_id().0,
        ));
        std::fs::create_dir_all(&root).expect("create the fixture root");
        let store = runtime(&root, cipher, true).await;
        let class = match cipher {
            Cipher::None => StorageClass::Ephemeral,
            Cipher::XChaCha20Poly1305 => StorageClass::Durable,
        };
        let triple = SessionTriple {
            project_root: "synthetic-root".into(),
            harness: "synthetic-harness".into(),
            session: "synthetic-chat".into(),
        };
        let chat = Session::create(
            store.backend(class),
            SessionAddr("0123456789abcdef".into()),
            triple,
            store.deployment(),
            false,
        )
        .await
        .expect("create the fixture chat");
        Self {
            root,
            class,
            store,
            chat,
        }
    }

    fn identity(&self) -> SessionIdentity {
        SessionIdentity {
            storage_class: self.class,
            address: self.chat.address().clone(),
            session_id: self.chat.head().session_id,
            incarnation: self.chat.head().incarnation,
        }
    }

    async fn append(&mut self, records: &[Record]) -> u64 {
        self.chat
            .append(records, true)
            .await
            .expect("append fixture records")
    }

    fn reader(&self) -> StoreReconciliation {
        StoreReconciliation::new(&self.store, CancellationToken::new())
    }
}

fn start(run: &str, opening_question: bool) -> Record {
    Record::RunStart(Box::new(RunStart {
        named_speaker: None,
        kept_notice: None,
        imported_ids: None,
        render_identity: None,
        model_follow: None,
        refuse_spend_limit: None,
        message_marks: None,
        run_id: run.into(),
        model: ModelHandle::new("provider", "model"),
        setup: vec![],
        renderer_version: 1,
        submission_id: None,
        send_id: None,
        request_identity_digest: None,
        ts_ms: Some(1_000),
        written_at_ms: Some(1_000),
        session_class: None,
        retention_secs: None,
        title: None,
        context_limit: None,
        service_tier: None,
        route_decision_id: None,
        compaction_plan_version: None,
        auth_selection: None,
        run_choices: opening_question
            .then(|| json!({"record": {"abandoned_routing_admission": run}})),
        origin: opening_question.then(|| json!({"kind": "fresh"})),
        principal: None,
        scope: None,
        hooks: None,
        keep_warm: None,
        on_restart: None,
        seeded: None,
        refusal_schedule: None,
    }))
}

fn pause(run: &str, request: &str, question: &serde_json::Value) -> Record {
    Record::Pause(Pause {
        run_id: run.into(),
        reason: PauseReason::SpendLimit,
        ts_ms: None,
        error: None,
        account_limit: None,
        unsettled: None,
        routing_admission: None,
        spend_limit: Some(
            serde_json::from_value(json!({
                "detail": {
                    "limit": {"scope": "project", "id": "fixture", "period": "day",
                              "limit_nanos": 20, "spent_nanos": 19, "resets_at_ms": 80},
                    "card_id": "fixture-card"
                },
                "request_id": request,
                "question": question,
            }))
            .expect("decode synthetic spending evidence"),
        ),
    })
}

fn routing_pause(run: &str, request: &str) -> Record {
    pause(
        run,
        request,
        &json!({"kind": "routing_continuation", "wall_attempt_seq": 12}),
    )
}

fn end(run: &str) -> Record {
    Record::RunEnd(RunEnd {
        run_id: run.into(),
        reason: RunFinishReason::Cancelled,
        usage: None,
        ts_ms: Some(2_500),
        retries_used: 0,
        interrupt_reason: None,
        error: None,
    })
}

fn resume(previous: u64, terminal_batch: Option<bool>) -> Record {
    Record::Resumed(Resumed {
        run_id: RUN.into(),
        resumed_from_seq: previous,
        messages: 0,
        model_steps: 0,
        tool_results: 0,
        redone: vec![],
        indeterminate: vec![],
        terminal_batch,
    })
}

fn step_end(stopped: Option<bool>) -> Record {
    Record::StepEnd(StepEnd {
        run_id: RUN.into(),
        step_id: 1,
        usage: None,
        finish_reason: None,
        retries_used: 0,
        service_tier_used: None,
        speed_used: None,
        call_count: 0,
        fallback: None,
        hooks: None,
        budget_finalize: None,
        total_usage: None,
        stop_met: None,
        limiting_stop_met: None,
        by_model: vec![],
        estimated: vec![],
        stopped,
    })
}

fn input() -> Record {
    Record::Input(Input {
        run_id: RUN.into(),
        placement: Placement::RunInput,
        message: Arc::new(Message::new(
            Role::User,
            vec![ContentBlock::Text {
                text: "synthetic input".into(),
            }],
        )),
        media: vec![],
        written_at_ms: None,
        submission_id: None,
        notice: None,
        tags_v1: None,
        receipt_seq: None,
        pruned: vec![],
    })
}

fn withdrawal(
    session: SessionIdentity,
    sequence: u64,
    run: &str,
    target: Target,
    request: &str,
) -> Withdrawal {
    Withdrawal::new(
        session,
        RunId(run.into()),
        End::Run {
            terminal_sequence: sequence,
        },
        target,
        request.into(),
    )
    .unwrap()
}

fn routing(fixture: &Fixture, sequence: u64) -> Withdrawal {
    withdrawal(fixture.identity(), sequence, RUN, Target::Routing, REQUEST)
}

async fn assert_before_and_after_seal(
    fixture: &mut Fixture,
    id: &Withdrawal,
    expected: ReconcileOutcome,
) {
    let reader = fixture.reader();
    assert_eq!(reader.reconcile(id).await, expected, "before sealing");
    fixture
        .chat
        .seal(None, 3_000)
        .await
        .expect("seal the fixture chat");
    assert_eq!(reader.reconcile(id).await, expected, "after sealing");
    fixture
        .append(&[
            start("later", false),
            routing_pause("later", REQUEST),
            end("later"),
        ])
        .await;
    assert_eq!(reader.reconcile(id).await, expected, "after a later run");
}

async fn saved_pause(fixture: &mut Fixture) -> u64 {
    fixture
        .append(&[start(RUN, false), routing_pause(RUN, REQUEST)])
        .await
        + 1
}

macro_rules! evidence_test {
    ($name:ident, $expected:ident, |$fixture:ident| $body:block) => {
        #[tokio::test]
        async fn $name() {
            for cipher in Cipher::ALL {
                let mut $fixture = Fixture::new(cipher).await;
                let id = $body;
                assert_before_and_after_seal(&mut $fixture, &id, $expected).await;
            }
        }
    };
}

evidence_test!(missing_head_is_unresolved, Unresolved, |fixture| {
    saved_pause(&mut fixture).await;
    let seq = fixture.append(&[end(RUN)]).await;
    let mut session = fixture.identity();
    session.address = SessionAddr("fedcba9876543210".into());
    withdrawal(session, seq, RUN, Target::Routing, REQUEST)
});

evidence_test!(different_session_id_is_unresolved, Unresolved, |fixture| {
    saved_pause(&mut fixture).await;
    let seq = fixture.append(&[end(RUN)]).await;
    let mut session = fixture.identity();
    session.session_id.0[0] ^= 1;
    withdrawal(session, seq, RUN, Target::Routing, REQUEST)
});

evidence_test!(different_incarnation_is_unresolved, Unresolved, |fixture| {
    saved_pause(&mut fixture).await;
    let seq = fixture.append(&[end(RUN)]).await;
    let mut session = fixture.identity();
    session.incarnation.0[0] ^= 1;
    withdrawal(session, seq, RUN, Target::Routing, REQUEST)
});

evidence_test!(
    position_after_log_end_is_not_committed,
    NotCommitted,
    |fixture| {
        let seq = fixture.append(&[start(RUN, false), end(RUN)]).await + 100;
        routing(&fixture, seq)
    }
);

#[tokio::test]
async fn unwritten_end_at_next_sequence_is_not_committed() {
    for cipher in Cipher::ALL {
        for earlier_sealed in [false, true] {
            let mut fixture = Fixture::new(cipher).await;
            if earlier_sealed {
                fixture
                    .append(&[start("earlier", false), end("earlier")])
                    .await;
                fixture
                    .chat
                    .seal(None, 3_000)
                    .await
                    .expect("seal the earlier run");
                assert!(fixture.chat.head().ledger_dir.is_some());
            }
            let terminal = saved_pause(&mut fixture).await + 1;
            assert_eq!(fixture.chat.next_seq(), terminal);
            let id = routing(&fixture, terminal);
            let reader = fixture.reader();
            drop(fixture.chat);
            assert_eq!(
                reader.reconcile(&id).await,
                NotCommitted,
                "earlier history sealed: {earlier_sealed}"
            );
        }
    }
}

evidence_test!(
    other_ledger_record_at_position_is_not_committed,
    NotCommitted,
    |fixture| {
        let seq = saved_pause(&mut fixture).await;
        fixture.append(&[end(RUN)]).await;
        routing(&fixture, seq)
    }
);

evidence_test!(
    other_runs_end_at_position_is_not_committed,
    NotCommitted,
    |fixture| {
        saved_pause(&mut fixture).await;
        let seq = fixture.append(&[end(RUN)]).await;
        withdrawal(fixture.identity(), seq, "other", Target::Routing, REQUEST)
    }
);

evidence_test!(
    transcript_at_position_is_unresolved,
    Unresolved,
    |fixture| {
        let seq = fixture
            .append(&[
                start(RUN, false),
                input(),
                routing_pause(RUN, REQUEST),
                end(RUN),
            ])
            .await
            + 1;
        routing(&fixture, seq)
    }
);

evidence_test!(matching_pause_confirms, Confirmed, |fixture| {
    saved_pause(&mut fixture).await;
    let seq = fixture.append(&[end(RUN)]).await;
    routing(&fixture, seq)
});

evidence_test!(another_request_is_unresolved, Unresolved, |fixture| {
    saved_pause(&mut fixture).await;
    let seq = fixture.append(&[end(RUN)]).await;
    withdrawal(
        fixture.identity(),
        seq,
        RUN,
        Target::Routing,
        "other-question",
    )
});

evidence_test!(another_target_is_unresolved, Unresolved, |fixture| {
    saved_pause(&mut fixture).await;
    let seq = fixture.append(&[end(RUN)]).await;
    withdrawal(
        fixture.identity(),
        seq,
        RUN,
        Target::BudgetOwner {
            module: "astrocyte".into(),
        },
        REQUEST,
    )
});

evidence_test!(
    budget_owner_module_must_match_exactly,
    Unresolved,
    |fixture| {
        let seq = fixture
            .append(&[
                start(RUN, false),
                pause(RUN, REQUEST, &json!({"kind": "budget_owner"})),
                end(RUN),
            ])
            .await
            + 2;
        withdrawal(
            fixture.identity(),
            seq,
            RUN,
            Target::BudgetOwner {
                module: "anotherowner".into(),
            },
            REQUEST,
        )
    }
);

evidence_test!(
    newer_pause_hides_older_matching_pause,
    Unresolved,
    |fixture| {
        saved_pause(&mut fixture).await;
        let seq = fixture
            .append(&[routing_pause(RUN, "newer-question"), end(RUN)])
            .await
            + 1;
        routing(&fixture, seq)
    }
);

evidence_test!(closing_resume_can_reach_its_pause, Confirmed, |fixture| {
    let at = saved_pause(&mut fixture).await;
    let seq = fixture.append(&[resume(at, Some(true)), end(RUN)]).await + 1;
    routing(&fixture, seq)
});

evidence_test!(
    stopped_step_accounting_does_not_hide_pause,
    Confirmed,
    |fixture| {
        let at = saved_pause(&mut fixture).await;
        let seq = fixture
            .append(&[resume(at, Some(true)), step_end(Some(true)), end(RUN)])
            .await
            + 2;
        routing(&fixture, seq)
    }
);

evidence_test!(
    tool_plan_without_dispatch_does_not_hide_pause,
    Confirmed,
    |fixture| {
        use broca_session_store::synthetic::{Runs, Shape};

        let mut runs = Runs::new(&Shape::production(4), 0);
        for batch in runs.start(RUN) {
            fixture.append(&batch).await;
        }
        let [step, dispatch, answers]: [Vec<Record>; 3] =
            runs.tool_step(RUN, 1, 1).try_into().unwrap();
        fixture.append(&step).await;
        let at = fixture.append(&[routing_pause(RUN, REQUEST)]).await;
        let plan = dispatch.into_iter().next().unwrap();
        assert!(matches!(plan, Record::BatchStart(_)));
        let mut close = vec![resume(at, Some(true)), plan];
        close.extend(answers);
        let seq_at_end = close.len() as u64;
        close.push(end(RUN));
        let seq = fixture.append(&close).await + seq_at_end;
        routing(&fixture, seq)
    }
);

evidence_test!(marked_live_resume_blocks_old_pause, Unresolved, |fixture| {
    let at = saved_pause(&mut fixture).await;
    fixture.append(&[resume(at, Some(false))]).await;
    let seq = fixture.append(&[end(RUN)]).await;
    routing(&fixture, seq)
});

evidence_test!(unmarked_resume_blocks_old_pause, Unresolved, |fixture| {
    let at = saved_pause(&mut fixture).await;
    let seq = fixture.append(&[resume(at, None), end(RUN)]).await + 1;
    routing(&fixture, seq)
});

evidence_test!(step_blocks_old_pause, Unresolved, |fixture| {
    saved_pause(&mut fixture).await;
    let step = Record::StepStart(StepStart {
        answer_check: None,
        run_id: RUN.into(),
        step_id: 1,
        mid: None,
        started_at_ms: None,
        account_ref: None,
        steers: vec![],
    });
    let seq = fixture.append(&[step, end(RUN)]).await + 1;
    routing(&fixture, seq)
});

evidence_test!(completed_step_blocks_old_pause, Unresolved, |fixture| {
    saved_pause(&mut fixture).await;
    let seq = fixture.append(&[step_end(None), end(RUN)]).await + 1;
    routing(&fixture, seq)
});

evidence_test!(refused_step_blocks_old_pause, Unresolved, |fixture| {
    saved_pause(&mut fixture).await;
    let refused = Record::StepRefused(StepRefused {
        run_id: RUN.into(),
        step_id: 1,
        usage: Default::default(),
        served_model: None,
        usage_iterations: None,
        discarded_blocks: 0,
        schedule: json!({}),
        ts_ms: None,
        by_model: vec![],
        category: None,
        credited: None,
    });
    let seq = fixture.append(&[refused, end(RUN)]).await + 1;
    routing(&fixture, seq)
});

evidence_test!(tool_dispatch_blocks_old_pause, Unresolved, |fixture| {
    saved_pause(&mut fixture).await;
    let intent = Record::ToolIntent(ToolIntent {
        run_id: RUN.into(),
        batch_id: "fixture-batch".into(),
        tool_call_id: ToolCallId("fixture-call".into()),
        tool_name: None,
        module_id: None,
        args_digest: Digest([0; 32]),
        args: None,
        call_key: None,
        approval_digest: None,
        dispatched_at_ms: None,
        schema_pin: None,
        hooks: None,
        key_derived: None,
        tool_route: None,
        wake_at_ms: None,
    });
    let seq = fixture.append(&[intent, end(RUN)]).await + 1;
    routing(&fixture, seq)
});

fn cleanup_event(run: &str) -> Record {
    Record::Event(Event {
        name: "cleanup".into(),
        run_id: Some(run.into()),
        body: None,
    })
}

evidence_test!(same_run_cleanup_can_be_skipped, Confirmed, |fixture| {
    saved_pause(&mut fixture).await;
    let seq = fixture.append(&[cleanup_event(RUN), end(RUN)]).await + 1;
    routing(&fixture, seq)
});

evidence_test!(
    another_runs_record_blocks_old_pause,
    Unresolved,
    |fixture| {
        saved_pause(&mut fixture).await;
        let seq = fixture.append(&[cleanup_event("other"), end(RUN)]).await + 1;
        routing(&fixture, seq)
    }
);

evidence_test!(opening_routing_question_confirms, Confirmed, |fixture| {
    let seq = fixture.append(&[start(RUN, true), end(RUN)]).await + 1;
    withdrawal(fixture.identity(), seq, RUN, Target::Routing, RUN)
});

evidence_test!(
    different_opening_question_is_unresolved,
    Unresolved,
    |fixture| {
        let seq = fixture.append(&[start(RUN, true), end(RUN)]).await + 1;
        routing(&fixture, seq)
    }
);

evidence_test!(
    opening_question_requires_routing_target,
    Unresolved,
    |fixture| {
        let seq = fixture.append(&[start(RUN, true), end(RUN)]).await + 1;
        withdrawal(
            fixture.identity(),
            seq,
            RUN,
            Target::BudgetOwner {
                module: "astrocyte".into(),
            },
            RUN,
        )
    }
);

evidence_test!(deletion_is_unresolved, Unresolved, |fixture| {
    fixture.append(&[start(RUN, false), end(RUN)]).await;
    Withdrawal::new(
        fixture.identity(),
        RunId(RUN.into()),
        End::Delete { head_version: 1 },
        Target::Routing,
        REQUEST.into(),
    )
    .unwrap()
});

#[tokio::test]
async fn unavailable_encryption_key_is_retried_after_install() {
    let cipher = Cipher::XChaCha20Poly1305;
    let mut fixture = Fixture::new(cipher).await;
    saved_pause(&mut fixture).await;
    let seq = fixture.append(&[end(RUN)]).await;
    let id = routing(&fixture, seq);
    fixture.chat.close().await.expect("close the fixture chat");
    drop(fixture.store);
    let reopened = runtime(&fixture.root, cipher, false).await;
    let reader = StoreReconciliation::new(&reopened, CancellationToken::new());
    assert_eq!(reader.reconcile(&id).await, Unknown);
    reopened.load_key_for_test(deployment(cipher)).unwrap();
    assert_eq!(reader.reconcile(&id).await, Confirmed);
}

#[tokio::test]
async fn open_end_can_confirm_from_a_sealed_pause() {
    for cipher in Cipher::ALL {
        let mut fixture = Fixture::new(cipher).await;
        saved_pause(&mut fixture).await;
        fixture
            .chat
            .seal(None, 3_000)
            .await
            .expect("seal the unfinished run's pause");
        let seq = fixture.append(&[end(RUN)]).await;
        let id = routing(&fixture, seq);
        assert_eq!(fixture.reader().reconcile(&id).await, Confirmed);
    }
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn sync_failure_cannot_confirm_a_visible_end() {
    for cipher in Cipher::ALL {
        let mut fixture = Fixture::new(cipher).await;
        saved_pause(&mut fixture).await;
        let seq = fixture
            .chat
            .append(&[end(RUN)], false)
            .await
            .expect("write a visible unsynced end");
        let id = routing(&fixture, seq);
        let reader = fixture.reader();
        broca_session_store::backend::before_next_log_sync_for_test(
            fixture.class.store_root(&fixture.root),
            || Err(std::io::Error::other("synthetic sync failure")),
        );
        assert_eq!(reader.reconcile(&id).await, Unknown);
        assert_eq!(reader.reconcile(&id).await, Confirmed);
    }
}

struct ReadGate {
    id: Withdrawal,
    answer: tokio::sync::oneshot::Sender<ReconcileOutcome>,
}

fn held_reader(
    stop: CancellationToken,
) -> (
    StoreReconciliation,
    tokio::sync::mpsc::UnboundedReceiver<ReadGate>,
) {
    let (enter, entered) = tokio::sync::mpsc::unbounded_channel();
    let reader = StoreReconciliation::with_reader(stop, move |id, _| {
        let enter = enter.clone();
        Box::pin(async move {
            let (answer, hold) = tokio::sync::oneshot::channel();
            assert!(
                enter.send(ReadGate { id, answer }).is_ok(),
                "read observer is listening"
            );
            hold.await
                .expect("read gate is held until it answers or is cancelled")
        })
    });
    (reader, entered)
}

async fn entered_read(entered: &mut tokio::sync::mpsc::UnboundedReceiver<ReadGate>) -> ReadGate {
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, entered.recv())
        .await
        .expect("read entered")
        .expect("read observer is connected")
}

async fn guarded_answer(read: impl Future<Output = ReconcileOutcome>) -> ReconcileOutcome {
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, read)
        .await
        .expect("read answered")
}

#[tokio::test]
async fn same_identity_joins_the_running_read() {
    let fixture = Fixture::new(Cipher::None).await;
    let id = routing(&fixture, 7);
    let (reader, mut entered) = held_reader(CancellationToken::new());
    let mut first = reader.reconcile(&id);
    assert!(futures::poll!(&mut first).is_pending());
    let gate = entered_read(&mut entered).await;
    let mut joined = reader.reconcile(&id);
    assert!(futures::poll!(&mut joined).is_pending());
    gate.answer.send(Confirmed).unwrap();
    assert_eq!(guarded_answer(first).await, Confirmed);
    assert_eq!(guarded_answer(joined).await, Confirmed);
    assert!(entered.try_recv().is_err());
}

#[tokio::test]
async fn different_identity_waits_for_the_only_read_slot() {
    let fixture = Fixture::new(Cipher::None).await;
    let first_id = routing(&fixture, 7);
    let second_id = routing(&fixture, 8);
    let (reader, mut entered) = held_reader(CancellationToken::new());
    let mut first = reader.reconcile(&first_id);
    assert!(futures::poll!(&mut first).is_pending());
    let gate = entered_read(&mut entered).await;
    assert_eq!(gate.id, first_id);
    let mut second = reader.reconcile(&second_id);
    assert!(futures::poll!(&mut second).is_pending());
    assert_eq!(
        reader
            .reads
            .lock()
            .unwrap()
            .active
            .as_ref()
            .unwrap()
            .identity,
        first_id
    );
    gate.answer.send(Confirmed).unwrap();
    assert_eq!(guarded_answer(first).await, Confirmed);
    assert!(futures::poll!(&mut second).is_pending());
    let gate = entered_read(&mut entered).await;
    assert_eq!(gate.id, second_id);
    gate.answer.send(NotCommitted).unwrap();
    assert_eq!(guarded_answer(second).await, NotCommitted);
}

#[tokio::test]
async fn dropping_a_call_does_not_drop_its_read() {
    let fixture = Fixture::new(Cipher::None).await;
    let id = routing(&fixture, 7);
    let (reader, mut entered) = held_reader(CancellationToken::new());
    let mut call = reader.reconcile(&id);
    assert!(futures::poll!(&mut call).is_pending());
    let gate = entered_read(&mut entered).await;
    drop(call);
    assert!(!gate.answer.is_closed());
    let mut retry = reader.reconcile(&id);
    assert!(futures::poll!(&mut retry).is_pending());
    gate.answer.send(Confirmed).unwrap();
    assert_eq!(guarded_answer(retry).await, Confirmed);
    assert!(entered.try_recv().is_err());
}

fn active_answer(reader: &StoreReconciliation) -> Answer {
    reader
        .reads
        .lock()
        .unwrap()
        .active
        .as_ref()
        .unwrap()
        .result
        .clone()
}

async fn wait_for_answer(answer: &mut Answer) {
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, answer.changed())
        .await
        .expect("detached read completed")
        .expect("read published its answer");
}

#[tokio::test]
async fn a_definite_answer_between_calls_is_kept_for_one_retry() {
    let fixture = Fixture::new(Cipher::None).await;
    let id = routing(&fixture, 7);
    let other = routing(&fixture, 8);
    for answer in [Confirmed, NotCommitted, Unknown, Unresolved] {
        let (reader, mut entered) = held_reader(CancellationToken::new());
        let mut call = reader.reconcile(&id);
        assert!(futures::poll!(&mut call).is_pending());
        let gate = entered_read(&mut entered).await;
        let mut completion = active_answer(&reader);
        drop(call);
        gate.answer.send(answer).unwrap();
        wait_for_answer(&mut completion).await;

        let mut other_call = reader.reconcile(&other);
        assert!(futures::poll!(&mut other_call).is_pending());
        let other_gate = entered_read(&mut entered).await;
        assert_eq!(other_gate.id, other);
        other_gate.answer.send(Unresolved).unwrap();
        assert_eq!(guarded_answer(other_call).await, Unresolved);

        if matches!(answer, Confirmed | NotCommitted) {
            assert_eq!(guarded_answer(reader.reconcile(&id)).await, answer);
        }
        let mut fresh = reader.reconcile(&id);
        assert!(futures::poll!(&mut fresh).is_pending());
        let gate = entered_read(&mut entered).await;
        assert_eq!(gate.id, id);
        gate.answer.send(Unresolved).unwrap();
        assert_eq!(guarded_answer(fresh).await, Unresolved);
    }
}

#[tokio::test]
async fn discarding_evidence_clears_a_kept_answer_and_prevents_retention_in_flight() {
    let fixture = Fixture::new(Cipher::None).await;
    let id = routing(&fixture, 7);
    for discard_before_completion in [false, true] {
        let (reader, mut entered) = held_reader(CancellationToken::new());
        let mut call = reader.reconcile(&id);
        assert!(futures::poll!(&mut call).is_pending());
        let gate = entered_read(&mut entered).await;
        let mut completion = active_answer(&reader);
        drop(call);
        if discard_before_completion {
            reader.discard(&id);
        }
        gate.answer.send(Confirmed).unwrap();
        wait_for_answer(&mut completion).await;
        if !discard_before_completion {
            reader.discard(&id);
        }

        let mut fresh = reader.reconcile(&id);
        assert!(futures::poll!(&mut fresh).is_pending());
        entered_read(&mut entered)
            .await
            .answer
            .send(Unresolved)
            .unwrap();
        assert_eq!(guarded_answer(fresh).await, Unresolved);
    }
}

#[tokio::test]
async fn shutdown_cancels_the_read_and_releases_waiters() {
    let fixture = Fixture::new(Cipher::None).await;
    let id = routing(&fixture, 7);
    let stop = CancellationToken::new();
    let (reader, mut entered) = held_reader(stop.clone());
    let mut call = reader.reconcile(&id);
    assert!(futures::poll!(&mut call).is_pending());
    let mut gate = entered_read(&mut entered).await;
    stop.cancel();
    assert_eq!(guarded_answer(call).await, Unknown);
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, gate.answer.closed())
        .await
        .expect("shutdown dropped the read future");
    assert_eq!(reader.reconcile(&id).await, Unknown);
    assert!(entered.try_recv().is_err());
}

#[tokio::test]
async fn shutdown_clears_definite_answers_waiting_for_a_retry() {
    let fixture = Fixture::new(Cipher::None).await;
    let id = routing(&fixture, 7);
    let stop = CancellationToken::new();
    let (reader, mut entered) = held_reader(stop.clone());
    let mut call = reader.reconcile(&id);
    assert!(futures::poll!(&mut call).is_pending());
    let gate = entered_read(&mut entered).await;
    let mut completion = active_answer(&reader);
    drop(call);
    gate.answer.send(Confirmed).unwrap();
    wait_for_answer(&mut completion).await;
    assert!(reader.reads.lock().unwrap().kept.contains_key(&id));
    stop.cancel();
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        while !reader.reads.lock().unwrap().kept.is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("shutdown cleared the stored answers");
    assert_eq!(reader.reconcile(&id).await, Unknown);
}

#[cfg(feature = "test-clock")]
pub(crate) struct ActorLog {
    pub(crate) head: Vec<u8>,
    pub(crate) version: broca_session_store::backend::Version,
    pub(crate) change: broca_session_store::codec::Id128,
    pub(crate) bytes: Vec<u8>,
}

#[cfg(feature = "test-clock")]
pub(crate) async fn check_actor_end(
    root: &Path,
    deployment: fn() -> DeploymentKey,
    identity: &Withdrawal,
    log: ActorLog,
    expected: ReconcileOutcome,
) {
    std::fs::create_dir_all(root).expect("create the local copy's state root");
    let reopen = || async {
        Arc::new(
            StoreRuntime::open(
                root,
                deployment(),
                Arc::new(NoRuns),
                Duration::from_secs(60),
            )
            .await
            .expect("open a local store for the actor's saved bytes"),
        )
    };
    let store = reopen().await;
    let session = identity.session();
    let backend = store.backend(session.storage_class);
    let addr = &session.address;
    backend
        .write_head(addr, &log.head, None, log.version)
        .await
        .expect("copy the stored head");
    backend
        .create_log(addr, &log.change, log.version)
        .await
        .expect("create the copy's log file");
    backend
        .append_log(addr, &log.change, &log.bytes, 0, log.version, true)
        .await
        .expect("copy the actor's log bytes");
    drop(backend);
    drop(store);

    let runtime = reopen().await;
    let reader = StoreReconciliation::new(&runtime, CancellationToken::new());
    assert_eq!(reader.reconcile(identity).await, expected);
}
