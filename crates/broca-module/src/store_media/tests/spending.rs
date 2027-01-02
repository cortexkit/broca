use super::{addr, deployment, end, start, step_start, triple, RunAppends, SessionIndex};
use crate::late_results_store::spending::{
    ConfirmedWithdrawal, End, ListedWithdrawal, SessionIdentity, State as RowState, Target,
    Withdrawal,
};
use crate::late_results_store::LateResultsStore;
use crate::spend_card::delivery::{
    Controller, ReconcileOutcome, Reconciliation, SendOutcome, Transport,
};
use crate::spend_card::terminal::{
    AfterAppendFault, Class, Context, Origin, Outcome, Question, State, Writer,
};
use broca_protocol::{caller::RunFinishReason, PauseReason, RunId};
use broca_records::session_storage::StorageClass;
use broca_session_loop::{parts::MemoryParts, PendingMedia, Writer as _};
use broca_session_store::backend::{BackendError, LocalBackend, MemoryBackend, SessionBackend};
use broca_session_store::fold::{conversation::Conversation, operations::Operations};
use broca_session_store::keys::Cipher;
use broca_session_store::record::{Pause, Record, Resumed, SpendLimitPause, SpendLimitQuestion};
use broca_session_store::session::{Session, SessionError};
use broca_test_support::EVENT_HANG_GUARD;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

#[path = "spending/backend.rs"]
pub(crate) mod backend;

const RUN: &str = "sentinel-run-writer-boundary";
const REQUEST: &str = "sentinel-request-for-withdrawal:verbatim";
const CLASS: StorageClass = StorageClass::Durable;

fn scratch() -> PathBuf {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let dir = broca_test_support::scratch_root().join(format!(
        "terminal-writer-{}",
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    broca_owner_only::create_dir_all(&dir).unwrap();
    dir
}

struct Services(mpsc::UnboundedSender<Withdrawal>);

#[async_trait::async_trait]
impl Transport for Services {
    async fn send(&self, withdrawal: &ConfirmedWithdrawal) -> SendOutcome {
        self.0.send(withdrawal.withdrawal().clone()).unwrap();
        // A transport waiting for its reply must leave the session writer free to move on.
        std::future::pending().await
    }
}

#[async_trait::async_trait]
impl Reconciliation for Services {
    async fn reconcile(&self, _: &Withdrawal) -> ReconcileOutcome {
        ReconcileOutcome::Unknown
    }
}

struct Cards {
    db: PathBuf,
    controller: Arc<Controller>,
    sends: mpsc::UnboundedReceiver<Withdrawal>,
}

impl Cards {
    fn new() -> Self {
        Self::build(Some(EVENT_HANG_GUARD))
    }

    fn with_production_deadline() -> Self {
        Self::build(None)
    }

    fn build(deadline: Option<std::time::Duration>) -> Self {
        let db = scratch().join("late-results.db");
        let store = LateResultsStore::open(&db).unwrap();
        let (send, sends) = mpsc::unbounded_channel();
        let services = Arc::new(Services(send));
        let controller = Controller::new(Arc::new(store), services.clone(), services);
        let controller = match deadline {
            Some(deadline) => controller.with_prepare_deadline_for_test(deadline),
            None => controller,
        };
        Self {
            db,
            controller: Arc::new(controller),
            sends,
        }
    }

    async fn rows(&self, state: RowState) -> Vec<ListedWithdrawal> {
        // Inspect the committed rows without trying to initialize the schema over the writer.
        let db = self.db.clone();
        tokio::task::spawn_blocking(move || {
            crate::late_results_store::spending::read_rows_for_test(&db, state)
        })
        .await
        .unwrap()
    }

    async fn assert_empty(&mut self) {
        assert!(self.rows(RowState::Prepared).await.is_empty());
        assert!(self.rows(RowState::Ready).await.is_empty());
        assert!(matches!(
            self.sends.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }

    fn drive(&self) -> (CancellationToken, tokio::task::JoinHandle<()>) {
        let stop = CancellationToken::new();
        let controller = self.controller.clone();
        let task_stop = stop.clone();
        let task = tokio::spawn(async move { controller.run(task_stop).await.unwrap() });
        (stop, task)
    }

    async fn sent(&mut self, expected: &Withdrawal) {
        let sent = tokio::time::timeout(EVENT_HANG_GUARD, self.sends.recv())
            .await
            .unwrap();
        assert_eq!(sent.as_ref(), Some(expected));
    }
}

struct Boundary<B: SessionBackend> {
    session: Session<B>,
    index: SessionIndex,
    parts: MemoryParts,
    media: PendingMedia,
    state: State,
}

impl<B: SessionBackend> Boundary<B> {
    async fn new(
        backend: B,
        cipher: Cipher,
        address: broca_session_store::backend::SessionAddr,
    ) -> Self {
        let key = deployment().creating(cipher);
        let session = crate::chat_start::create(backend, address, spending_triple(), &key, false)
            .await
            .unwrap();
        Self::over(session)
    }

    fn over(session: Session<B>) -> Self {
        let index = SessionIndex::new(&session, None::<MemoryBackend>);
        Self {
            session,
            index,
            parts: MemoryParts::default(),
            media: PendingMedia::default(),
            state: State::default(),
        }
    }

    fn writer(&mut self, cards: &Cards) -> RunAppends<'_, B> {
        RunAppends {
            session: &mut self.session,
            tool_media: &self.media,
            index: &mut self.index,
            parts: &self.parts,
            restart_continued: None,
            ended_spend_pause: None,
            terminal: Some(Writer {
                controller: cards.controller.clone(),
                storage_class: CLASS,
                state: &mut self.state,
                carried: None,
            }),
            start_by: None,
        }
    }

    fn expected(&self, sequence: u64, target: Target) -> Withdrawal {
        self.expected_request(sequence, target, REQUEST)
    }

    fn expected_request(&self, sequence: u64, target: Target, request: &str) -> Withdrawal {
        Withdrawal::new(
            SessionIdentity {
                storage_class: CLASS,
                address: self.session.address().clone(),
                session_id: self.session.head().session_id,
                incarnation: self.session.head().incarnation,
            },
            RunId(RUN.into()),
            End::Run {
                terminal_sequence: sequence,
            },
            target,
            request.into(),
        )
        .unwrap()
    }

    async fn start(&mut self) {
        let mut start = start(RUN, Vec::new());
        if let Record::RunStart(start) = &mut start {
            start.route_decision_id = Some("different-run-admission-id".into());
        }
        self.session.append(&[start], true).await.unwrap();
    }

    async fn pause(&mut self) {
        self.session
            .append(&[pause(SpendLimitQuestion::BudgetOwner)], true)
            .await
            .unwrap();
    }

    fn disposition(&self, expected: Outcome) -> &crate::spend_card::terminal::Attempt {
        let disposition = self.state.disposition.as_ref().unwrap();
        assert_eq!(disposition.outcome, expected);
        assert_eq!(disposition.attempt.end.run.0, RUN);
        &disposition.attempt
    }
}

fn spending_triple() -> broca_session_store::head::SessionTriple {
    let mut triple = triple();
    triple.session = "sentinel-chat-writer-boundary".into();
    triple
}

fn pause(question: SpendLimitQuestion) -> Record {
    let vectors = cortexkit_role_llm_runner::vectors::file("spend-limit-pause.json").unwrap();
    let vectors: serde_json::Value = serde_json::from_str(vectors).unwrap();
    Record::Pause(Pause {
        run_id: RUN.into(),
        reason: PauseReason::SpendLimit,
        ts_ms: Some(42),
        error: Some(serde_json::json!({"provider": "sentinel-owner-text"}).into()),
        account_limit: None,
        spend_limit: Some(Box::new(SpendLimitPause {
            detail: serde_json::from_value(vectors["status"]["spend_limit"].clone()).unwrap(),
            question,
            request_id: REQUEST.into(),
        })),
        unsettled: None,
        routing_admission: None,
    })
}

fn resumed(previous: u64) -> Record {
    Record::Resumed(Resumed {
        run_id: RUN.into(),
        resumed_from_seq: previous,
        messages: 0,
        model_steps: 0,
        tool_results: 0,
        redone: Vec::new(),
        indeterminate: Vec::new(),
        terminal_batch: None,
    })
}

fn owner() -> Target {
    Target::BudgetOwner {
        module: "astrocyte".into(),
    }
}

fn tool_outcome(finish: Option<u64>) -> Record {
    use broca_session_store::record::{CallOutcome, OutcomeDisplayFact, ToolOutcome};
    Record::ToolOutcome(ToolOutcome {
        run_id: RUN.into(),
        batch_id: String::new(),
        tool_call_id: broca_protocol::ToolCallId("synthetic".into()),
        outcome: CallOutcome::Interrupted,
        result_digest: broca_session_store::codec::Digest([0; 32]),
        is_error: false,
        reason: None,
        finished_at_ms: finish,
        detail: None,
        hooks: None,
        call_key: None,
        yielded_by: None,
        unsent_intent_key: None,
        display_fact: Some(OutcomeDisplayFact {
            finished_at_ms: finish,
            outcome: Some("interrupted".into()),
            output_bytes: Some(0),
            unanswered: None,
        }),
        activity_watermark_ms: None,
    })
}

async fn identity(
    backend: impl SessionBackend,
    cipher: Cipher,
    question: SpendLimitQuestion,
    target: Target,
) {
    let mut cards = Cards::new();
    cards.controller.startup_barrier().await.unwrap();
    let mut writer = Boundary::new(backend, cipher, addr()).await;
    writer.start().await;
    let request = if question == SpendLimitQuestion::RoutingAdmission {
        RUN
    } else {
        REQUEST
    };
    let Record::Pause(mut pause) = pause(question) else {
        unreachable!()
    };
    pause.spend_limit.as_mut().unwrap().request_id = request.into();
    writer
        .session
        .append(&[Record::Pause(pause)], true)
        .await
        .unwrap();
    writer.session.seal(None, 1_000).await.unwrap();
    let first = writer.session.next_seq();
    let expected = writer.expected_request(first + 2, target, request);
    let mut builds = 0;
    let close = vec![resumed(first - 1), tool_outcome(Some(2_000)), end(RUN)];
    let mut build = |_: &Conversation, _: &Operations, seq| {
        assert_eq!(seq, first);
        builds += 1;
        close.clone()
    };
    let returned = writer
        .writer(&cards)
        .append_with(&mut build, false)
        .await
        .unwrap();
    assert_eq!(builds, 1);
    let mut stamped = close;
    let Record::ToolOutcome(outcome) = &mut stamped[1] else {
        unreachable!()
    };
    outcome.activity_watermark_ms = Some(2_000);
    assert_eq!(returned, stamped);
    assert!(!writer.session.unsynced());
    assert!(writer.session.kept_run_tail(RUN, first).is_empty());
    assert_eq!(
        cards.rows(RowState::Prepared).await,
        [ListedWithdrawal::Prepared(expected.clone())]
    );
    assert!(cards.rows(RowState::Ready).await.is_empty());
    assert!(cards.sends.try_recv().is_err());
    let (stop, task) = cards.drive();
    cards.sent(&expected).await;
    writer
        .writer(&cards)
        .append(&[start("next-turn", Vec::new())], true)
        .await
        .unwrap();
    stop.cancel();
    tokio::time::timeout(EVENT_HANG_GUARD, task)
        .await
        .unwrap()
        .unwrap();
    assert!(cards.sends.try_recv().is_err());
}

#[tokio::test]
async fn spending_terminal_identity_survives_a_cut_and_confirms_a_sealed_run() {
    for cipher in Cipher::ALL {
        for (question, target) in [
            (SpendLimitQuestion::BudgetOwner, owner()),
            (SpendLimitQuestion::RoutingAdmission, Target::Routing),
            (
                SpendLimitQuestion::RoutingContinuation {
                    wall_attempt_seq: 21,
                },
                Target::Routing,
            ),
        ] {
            identity(
                MemoryBackend::default(),
                cipher,
                question.clone(),
                target.clone(),
            )
            .await;
            identity(LocalBackend::new(scratch()), cipher, question, target).await;
        }
    }
}

#[derive(Clone, Copy)]
enum Form {
    Append,
    Built,
    Media,
}

impl Form {
    async fn write(
        self,
        writer: &mut RunAppends<'_, impl SessionBackend>,
        records: &[Record],
        sync: bool,
    ) -> Result<(), SessionError> {
        match self {
            Self::Append => writer.append(records, sync).await.map(|_| ()),
            Self::Media => writer
                .append_input_media(records, Vec::new(), sync)
                .await
                .map(|_| ()),
            Self::Built => {
                let mut builds = 0;
                let mut build = |_: &Conversation, _: &Operations, _| {
                    builds += 1;
                    records.to_vec()
                };
                let result = writer.append_with(&mut build, sync).await;
                assert_eq!(builds, 1);
                result.map(|_| ())
            }
        }
    }
}

fn refused(error: SessionError) {
    assert!(matches!(
        error,
        SessionError::Backend(BackendError::Corrupt(_))
    ));
    let detail = format!("{error:?}");
    for private in [RUN, REQUEST, "sentinel-chat", "sentinel-owner", "astrocyte"] {
        assert!(!detail.contains(private));
    }
}

#[tokio::test]
async fn spending_terminal_shape_refusals_do_not_write_or_poison() {
    for form in [Form::Append, Form::Built, Form::Media] {
        let mut cards = Cards::new();
        cards.controller.startup_barrier().await.unwrap();
        let mut boundary = Boundary::new(MemoryBackend::default(), Cipher::None, addr()).await;
        boundary.start().await;
        boundary.pause().await;
        let at = boundary.session.open_log();
        let next = boundary.session.next_seq();
        refused(
            form.write(&mut boundary.writer(&cards), &[end(RUN), end(RUN)], true)
                .await
                .unwrap_err(),
        );
        boundary.disposition(Outcome::Refused(Class::Permanent));
        boundary.state.begin_dispatch();
        let Record::Pause(p) = pause(SpendLimitQuestion::BudgetOwner) else {
            unreachable!()
        };
        let mut writer = boundary.writer(&cards);
        writer.terminal.as_mut().unwrap().carried = Some(Context {
            run: RunId(RUN.into()),
            origin: Origin::Loop,
            question: Question::Known {
                evidence: Arc::new(*p.spend_limit.unwrap()),
                retained: None,
            },
        });
        refused(
            form.write(&mut writer, &[end("another-run")], true)
                .await
                .unwrap_err(),
        );
        boundary.disposition(Outcome::Refused(Class::Permanent));
        if !matches!(form, Form::Built) {
            boundary.state.begin_dispatch();
            refused(
                form.write(&mut boundary.writer(&cards), &[end(RUN)], false)
                    .await
                    .unwrap_err(),
            );
            boundary.disposition(Outcome::Refused(Class::Permanent));
        }
        assert!(!boundary.session.poisoned());
        assert_eq!(boundary.session.next_seq(), next);
        assert_eq!(boundary.session.open_log(), at);
        cards.assert_empty().await;
    }
}

#[tokio::test]
async fn spending_terminal_first_refusal_holds_the_entire_pause_across_dispatches() {
    let mut cards = Cards::new(); // No startup barrier yet.
    let mut boundary = Boundary::new(MemoryBackend::default(), Cipher::None, addr()).await;
    boundary.start().await;
    let pause = pause(SpendLimitQuestion::RoutingContinuation {
        wall_attempt_seq: 99,
    });
    let Record::RunEnd(mut failed) = end(RUN) else {
        unreachable!()
    };
    failed.reason = RunFinishReason::Error;
    failed.interrupt_reason = Some("original-interrupt".into());
    failed.error = Some(serde_json::json!({"message":"private terminal failure"}).into());
    let before = boundary.session.next_seq();
    refused(
        boundary
            .writer(&cards)
            .append(&[pause.clone(), Record::RunEnd(failed.clone())], true)
            .await
            .unwrap_err(),
    );
    let mut cancelled = failed.clone();
    cancelled.reason = RunFinishReason::Cancelled;
    refused(
        boundary
            .writer(&cards)
            .append(&[Record::RunEnd(cancelled.clone())], true)
            .await
            .unwrap_err(),
    );
    let first = boundary.disposition(Outcome::Refused(Class::Transient));
    assert_eq!(first.origin, Origin::Loop);
    assert_eq!(first.end.reason, failed.reason);
    assert_eq!(first.end.interrupt_reason, failed.interrupt_reason);
    assert_eq!(first.end.error, failed.error);
    let Question::Known {
        retained: Some(saved),
        ..
    } = &first.question
    else {
        panic!("the unpublished pause was lost")
    };
    assert_eq!(Record::Pause(saved.as_ref().clone()), pause);
    assert_eq!(boundary.session.next_seq(), before);
    cards.assert_empty().await;

    cards.controller.startup_barrier().await.unwrap();
    boundary.state.begin_dispatch();
    refused(
        boundary
            .writer(&cards)
            .append(&[Record::RunEnd(cancelled.clone())], true)
            .await
            .unwrap_err(),
    );
    boundary.disposition(Outcome::Refused(Class::Permanent));
    boundary.state.begin_dispatch();
    refused(
        boundary
            .writer(&cards)
            .append(&[pause.clone(), pause, Record::RunEnd(cancelled)], true)
            .await
            .unwrap_err(),
    );
    boundary.disposition(Outcome::Refused(Class::Permanent));
    assert!(!boundary.session.poisoned());
    assert_eq!(boundary.session.next_seq(), before);
    cards.assert_empty().await;

    boundary
        .writer(&cards)
        .append(&[step_start(RUN, 1)], true)
        .await
        .unwrap();
    assert!(boundary.state.disposition.is_none());
    boundary
        .writer(&cards)
        .append(&[end(RUN)], true)
        .await
        .unwrap();
    cards.assert_empty().await;
}

#[tokio::test]
async fn spending_terminal_invalid_batch_pause_never_falls_back_to_an_older_question() {
    let mut cards = Cards::new();
    cards.controller.startup_barrier().await.unwrap();
    let mut boundary = Boundary::new(MemoryBackend::default(), Cipher::None, addr()).await;
    boundary.start().await;
    boundary.pause().await;
    let at = boundary.session.next_seq();
    let Record::Pause(mut invalid) = pause(SpendLimitQuestion::BudgetOwner) else {
        unreachable!()
    };
    invalid.spend_limit = None;
    refused(
        boundary
            .writer(&cards)
            .append(&[Record::Pause(invalid), end(RUN)], true)
            .await
            .unwrap_err(),
    );
    assert!(matches!(
        boundary
            .disposition(Outcome::Refused(Class::Permanent))
            .question,
        Question::Invalid
    ));
    boundary.state.begin_dispatch();
    refused(
        boundary
            .writer(&cards)
            .append(&[end(RUN)], true)
            .await
            .unwrap_err(),
    );
    assert_eq!(boundary.session.next_seq(), at);
    assert!(!boundary.session.poisoned());
    cards.assert_empty().await;
    boundary
        .writer(&cards)
        .append(&[resumed(at - 1)], true)
        .await
        .unwrap();
    assert!(boundary.state.disposition.is_none());
    boundary
        .writer(&cards)
        .append(&[end(RUN)], true)
        .await
        .unwrap();
    cards.assert_empty().await;
}

#[tokio::test]
async fn spending_terminal_real_resume_and_step_supersede_the_question() {
    for seal in [false, true] {
        let mut cards = Cards::new();
        // The barrier stays unavailable: none of these writes may try to prepare.
        let mut boundary = Boundary::new(MemoryBackend::default(), Cipher::None, addr()).await;
        boundary.start().await;
        boundary.pause().await;
        let at = boundary.session.next_seq();
        boundary
            .writer(&cards)
            .append(&[resumed(at - 1)], true)
            .await
            .unwrap();
        if seal {
            boundary.session.seal(None, 1_000).await.unwrap();
        }
        assert!(boundary.session.operations.run_going);
        assert_eq!(
            boundary.session.operations.run.as_ref().unwrap().paused,
            Some(PauseReason::SpendLimit)
        );
        boundary
            .writer(&cards)
            .append(&[end(RUN)], true)
            .await
            .unwrap();
        assert!(boundary.state.disposition.is_none());
        cards.assert_empty().await;
    }

    let mut cards = Cards::new();
    let mut boundary = Boundary::new(MemoryBackend::default(), Cipher::None, addr()).await;
    boundary.start().await;
    boundary.pause().await;
    boundary
        .writer(&cards)
        .append(&[step_start(RUN, 1), end(RUN)], true)
        .await
        .unwrap();
    assert!(boundary.state.disposition.is_none());
    cards.assert_empty().await;
}

#[tokio::test]
async fn spending_terminal_unrelated_run_end_reaches_the_real_fold() {
    let mut cards = Cards::new();
    let mut boundary = Boundary::new(MemoryBackend::default(), Cipher::None, addr()).await;
    boundary.start().await;
    boundary.pause().await;
    let unhandled = Record::Event(broca_session_store::record::Event {
        name: "recovery_cut".into(),
        run_id: None,
        body: None,
    });
    let error = boundary
        .writer(&cards)
        .append(&[unhandled, end("another-run")], true)
        .await
        .unwrap_err();
    assert!(
        matches!(error, SessionError::Fold(_)),
        "the unrelated terminal must reach the fold"
    );
    assert!(boundary.session.poisoned());
    assert!(boundary.state.disposition.is_none());
    cards.assert_empty().await;
}

#[tokio::test]
async fn spending_terminal_same_sequence_without_the_pause_never_confirms_a_stale_row() {
    let mut cards = Cards::new();
    cards.controller.startup_barrier().await.unwrap();
    let mut boundary = Boundary::new(MemoryBackend::default(), Cipher::None, addr()).await;
    boundary.start().await;
    boundary.pause().await;
    let at = boundary.session.next_seq();
    boundary
        .session
        .append(&[resumed(at - 1)], true)
        .await
        .unwrap();
    let at = boundary.session.next_seq();
    let stale = boundary.expected(at, owner());
    drop(cards.controller.prepare(stale.clone()).await.unwrap());
    assert_eq!(
        boundary
            .writer(&cards)
            .append(&[end(RUN)], true)
            .await
            .unwrap(),
        at
    );
    assert!(boundary.state.disposition.is_none());
    assert!(!cards.controller.has_local_confirmation(&stale));
    assert_eq!(
        cards.rows(RowState::Prepared).await,
        [ListedWithdrawal::Prepared(stale)]
    );
    assert!(cards.rows(RowState::Ready).await.is_empty());
    assert!(cards.sends.try_recv().is_err());
}

#[tokio::test]
async fn spending_terminal_without_controller_preserves_the_legacy_handoff() {
    for synthetic_resume in [false, true] {
        let mut cards = Cards::new();
        let mut boundary = Boundary::new(MemoryBackend::default(), Cipher::None, addr()).await;
        boundary.start().await;
        boundary.pause().await;
        let at = boundary.session.next_seq();
        let mut legacy = None;
        let mut writer = boundary.writer(&cards);
        writer.terminal = None;
        writer.ended_spend_pause = Some(&mut legacy);
        let mut close: Vec<_> = synthetic_resume
            .then(|| resumed(at - 1))
            .into_iter()
            .collect();
        close.push(end(RUN));
        assert_eq!(writer.append(&close, true).await.unwrap(), at);
        assert_eq!(
            legacy
                .as_ref()
                .map(|(run, pause)| (run.0.as_str(), pause.request_id.as_str())),
            (!synthetic_resume).then_some((RUN, REQUEST))
        );
        assert!(boundary.state.disposition.is_none());
        cards.assert_empty().await;
    }
}

#[tokio::test]
async fn spending_terminal_uncertain_result_drops_the_token_and_keeps_the_original_result() {
    for fault in [
        None,
        Some(AfterAppendFault::ChangedNextOnError),
        Some(AfterAppendFault::ChangedLogOnError),
        Some(AfterAppendFault::Unsynced),
        Some(AfterAppendFault::Misplaced),
        Some(AfterAppendFault::Missing),
        Some(AfterAppendFault::OtherRun),
    ] {
        let mut cards = Cards::new();
        cards.controller.startup_barrier().await.unwrap();
        let backend = MemoryBackend::default();
        let mut boundary = Boundary::new(&backend, Cipher::None, addr()).await;
        boundary.start().await;
        boundary.pause().await;
        let at = boundary.session.next_seq();
        let open = boundary.session.open_log();
        let expected = boundary.expected(at, owner());
        boundary.state.after_append_fault = fault;
        let result = if matches!(
            fault,
            Some(AfterAppendFault::ChangedNextOnError | AfterAppendFault::ChangedLogOnError)
        ) {
            // Staging points at a record that isn't media. The real error is pre-log; the
            // observation fault can remove that proof, but cannot create proof of no write.
            let media = broca_session_store::session::NewInputMedia {
                record: 0,
                message: 0,
                block: 0,
                part: None,
                bytes: Vec::new(),
            };
            boundary
                .writer(&cards)
                .append_input_media(&[end(RUN)], vec![media], true)
                .await
                .map(|(first, _)| first)
        } else {
            if fault.is_none() {
                backend.fail_once(0); // Nothing reaches append_log, but the writer is poisoned.
            }
            boundary.writer(&cards).append(&[end(RUN)], true).await
        };
        match fault {
            None => {
                assert!(matches!(
                    result,
                    Err(SessionError::Backend(BackendError::Io(_)))
                ));
                assert!(boundary.session.poisoned());
                assert_eq!(boundary.session.next_seq(), at);
                assert_eq!(backend.log_end(&addr(), &open.0).await.unwrap(), open.1);
            }
            Some(AfterAppendFault::ChangedNextOnError | AfterAppendFault::ChangedLogOnError) => {
                assert!(matches!(result, Err(SessionError::Media(_))));
                assert!(!boundary.session.poisoned());
            }
            _ => assert_eq!(result.unwrap(), at),
        }
        boundary.disposition(Outcome::Uncertain);
        assert!(!cards.controller.has_local_confirmation(&expected));
        boundary.state.begin_dispatch();
        refused(
            boundary
                .writer(&cards)
                .append(&[end(RUN)], true)
                .await
                .unwrap_err(),
        );
        assert_eq!(
            cards.rows(RowState::Prepared).await,
            [ListedWithdrawal::Prepared(expected)]
        );
        assert!(cards.rows(RowState::Ready).await.is_empty());
        assert!(cards.sends.try_recv().is_err());
    }
}

#[tokio::test]
async fn spending_terminal_head_feature_failure_is_not_written_and_retains_the_pause() {
    let mut cards = Cards::new();
    cards.controller.startup_barrier().await.unwrap();
    let backend = MemoryBackend::default();
    let mut boundary = Boundary::new(&backend, Cipher::None, addr()).await;
    boundary.start().await;
    let at = boundary.session.next_seq();
    let log = boundary.session.open_log();
    let expected = boundary.expected(at + 1, owner());
    let pause = pause(SpendLimitQuestion::BudgetOwner);
    backend.fail_once(0); // The head must name the pause's reader feature before the log append.
    let error = boundary
        .writer(&cards)
        .append(&[pause.clone(), end(RUN)], true)
        .await
        .unwrap_err();
    assert!(matches!(error, SessionError::Backend(BackendError::Io(_))));
    let attempt = boundary.disposition(Outcome::NotWritten(Class::Transient));
    let Question::Known {
        retained: Some(saved),
        ..
    } = &attempt.question
    else {
        panic!("the unpublished pause was lost")
    };
    assert_eq!(Record::Pause(saved.as_ref().clone()), pause);
    assert!(!boundary.session.poisoned());
    assert_eq!(boundary.session.next_seq(), at);
    assert_eq!(boundary.session.open_log(), log);
    boundary.state.begin_dispatch();
    refused(
        boundary
            .writer(&cards)
            .append(&[end(RUN)], true)
            .await
            .unwrap_err(),
    );
    boundary.disposition(Outcome::Refused(Class::Permanent));
    assert_eq!(
        cards.rows(RowState::Prepared).await,
        [ListedWithdrawal::Prepared(expected)]
    );
    assert!(cards.rows(RowState::Ready).await.is_empty());
    assert!(cards.sends.try_recv().is_err());
}

#[tokio::test]
async fn spending_terminal_input_media_rewrite_confirms_only_after_a_synced_append() {
    use super::{bytes, facts, input, photo};
    use broca_session_store::record::Placement;
    use broca_session_store::session::NewInputMedia;

    let mut cards = Cards::new();
    let mut boundary = Boundary::new(MemoryBackend::default(), Cipher::None, addr()).await;
    boundary.start().await;
    let first = boundary.session.next_seq();
    let expected = boundary.expected(first + 3, owner());
    let records = [
        input(RUN, Placement::RunInput, None, photo("with image", 1)),
        facts(1, boundary.session.message_id(2)),
        pause(SpendLimitQuestion::BudgetOwner),
        end(RUN),
    ];
    let media = || {
        vec![NewInputMedia {
            record: 0,
            message: 0,
            block: 1,
            part: None,
            bytes: bytes(1),
        }]
    };
    refused(
        boundary
            .writer(&cards)
            .append_input_media(&records, media(), true)
            .await
            .unwrap_err(),
    );
    assert_eq!(boundary.session.next_seq(), first);
    assert!(!boundary.session.poisoned());
    cards.assert_empty().await;

    cards.controller.startup_barrier().await.unwrap();
    boundary.state.begin_dispatch();
    let (at, rewritten) = boundary
        .writer(&cards)
        .append_input_media(&records, media(), true)
        .await
        .unwrap();
    assert_eq!(at, first);
    assert_ne!(
        rewritten[0], records[0],
        "a stored image must rewrite its input record"
    );
    assert_eq!(rewritten[1..], records[1..]);
    assert!(!boundary.session.unsynced());
    assert_eq!(
        cards.rows(RowState::Prepared).await,
        [ListedWithdrawal::Prepared(expected.clone())]
    );
    let (stop, task) = cards.drive();
    cards.sent(&expected).await;
    stop.cancel();
    tokio::time::timeout(EVENT_HANG_GUARD, task)
        .await
        .unwrap()
        .unwrap();
    assert!(cards.sends.try_recv().is_err());
}

#[tokio::test]
async fn spending_terminal_invalid_identity_and_invalid_row_are_permanent() {
    let mut cards = Cards::new();
    cards.controller.startup_barrier().await.unwrap();
    let mut invalid = Boundary::new(
        MemoryBackend::default(),
        Cipher::None,
        broca_session_store::backend::SessionAddr("not-a-hashed-address".into()),
    )
    .await;
    invalid.start().await;
    invalid.pause().await;
    let next = invalid.session.next_seq();
    refused(
        invalid
            .writer(&cards)
            .append(&[end(RUN)], true)
            .await
            .unwrap_err(),
    );
    invalid.disposition(Outcome::Refused(Class::Permanent));
    assert_eq!(invalid.session.next_seq(), next);
    assert!(!invalid.session.poisoned());
    cards.assert_empty().await;

    let mut poisoned_row = Boundary::new(MemoryBackend::default(), Cipher::None, addr()).await;
    poisoned_row.start().await;
    poisoned_row.pause().await;
    let next = poisoned_row.session.next_seq();
    drop(
        cards
            .controller
            .prepare(poisoned_row.expected(next, owner()))
            .await
            .unwrap(),
    );
    broca_store::open_sqlite_writer(&cards.db, Default::default())
        .unwrap()
        .execute_batch(
            "PRAGMA ignore_check_constraints=ON; UPDATE spending_withdrawals SET state='unknown';",
        )
        .unwrap();
    refused(
        poisoned_row
            .writer(&cards)
            .append(&[end(RUN)], true)
            .await
            .unwrap_err(),
    );
    poisoned_row.disposition(Outcome::Refused(Class::Permanent));
    assert_eq!(poisoned_row.session.next_seq(), next);
    assert!(!poisoned_row.session.poisoned());
    assert_eq!(
        cards.rows(RowState::Prepared).await,
        [ListedWithdrawal::Invalid]
    );
    assert_eq!(
        cards.rows(RowState::Ready).await,
        [ListedWithdrawal::Invalid]
    );
    assert!(cards.sends.try_recv().is_err());
}

#[tokio::test]
async fn spending_terminal_prepare_deadline_and_full_slots_refuse_before_the_append() {
    for saturate in [false, true] {
        let mut cards = Cards::with_production_deadline();
        cards.controller.startup_barrier().await.unwrap();
        let mut boundary = Boundary::new(MemoryBackend::default(), Cipher::None, addr()).await;
        boundary.start().await;
        boundary.pause().await;
        let next = boundary.session.next_seq();
        let at = boundary.session.open_log();
        let lock = broca_store::open_sqlite_writer(&cards.db, Default::default()).unwrap();
        lock.execute_batch("BEGIN IMMEDIATE").unwrap();
        let controller = cards.controller.clone();
        let mut occupied = Vec::new();
        if saturate {
            for index in 1..=8 {
                occupied.push(Box::pin(
                    controller.prepare(boundary.expected(next + index, owner())),
                ));
                assert!(futures::poll!(occupied.last_mut().unwrap()).is_pending());
            }
        }
        let started = tokio::time::Instant::now();
        refused(
            boundary
                .writer(&cards)
                .append(&[end(RUN)], true)
                .await
                .unwrap_err(),
        );
        assert!(started.elapsed() >= std::time::Duration::from_millis(300));
        boundary.disposition(Outcome::Refused(Class::Transient));
        assert_eq!(boundary.session.open_log(), at);
        assert_eq!(boundary.session.next_seq(), next);
        assert!(!boundary.session.poisoned());
        let occupied = futures::future::join_all(occupied).await;
        assert!(occupied.iter().all(Result::is_err));
        lock.execute_batch("COMMIT").unwrap();
        drop(lock);
        // Only a reader: a second store would write at its start and meet the prepares that are
        // still writing.
        let listed =
            broca_test_support::wait_until("only started prepares eventually write", || async {
                let rows = cards.rows(RowState::Prepared).await;
                if rows.len() == if saturate { 8 } else { 1 } {
                    Ok(rows)
                } else {
                    Err(format!("{} rows", rows.len()))
                }
            })
            .await;
        let expected = ListedWithdrawal::Prepared(boundary.expected(next, owner()));
        assert_eq!(listed.contains(&expected), !saturate);
        assert!(cards.rows(RowState::Ready).await.is_empty());
        assert!(cards.sends.try_recv().is_err());
    }
}

#[tokio::test]
async fn spending_terminal_missing_stored_pause_is_invalid_not_absent() {
    let mut cards = Cards::new();
    cards.controller.startup_barrier().await.unwrap();
    let mut boundary = Boundary::new(MemoryBackend::default(), Cipher::None, addr()).await;
    boundary.start().await;
    // The run's state names a spend-limit pause, but its pause record is missing.
    boundary.session.operations.run_going = false;
    boundary.session.operations.run.as_mut().unwrap().paused = Some(PauseReason::SpendLimit);
    let next = boundary.session.next_seq();
    refused(
        boundary
            .writer(&cards)
            .append(&[end(RUN)], true)
            .await
            .unwrap_err(),
    );
    assert!(matches!(
        boundary
            .disposition(Outcome::Refused(Class::Permanent))
            .question,
        Question::Invalid
    ));
    assert_eq!(boundary.session.next_seq(), next);
    assert!(!boundary.session.poisoned());
    cards.assert_empty().await;
}

#[tokio::test]
async fn spending_terminal_media_staging_error_is_not_written() {
    let mut cards = Cards::new();
    cards.controller.startup_barrier().await.unwrap();
    let mut boundary = Boundary::new(MemoryBackend::default(), Cipher::None, addr()).await;
    boundary.start().await;
    boundary.pause().await;
    let at = boundary.session.next_seq();
    let expected = boundary.expected(at, owner());
    let result = boundary
        .writer(&cards)
        .append_input_media(
            &[end(RUN)],
            vec![broca_session_store::session::NewInputMedia {
                record: 0,
                message: 0,
                block: 0,
                part: None,
                bytes: Vec::new(),
            }],
            true,
        )
        .await;
    assert!(matches!(result, Err(SessionError::Media(_))));
    let attempt = boundary.disposition(Outcome::NotWritten(Class::Permanent));
    assert!(matches!(
        &attempt.question,
        Question::Known { retained: None, .. }
    ));
    assert_eq!(boundary.session.next_seq(), at);
    assert!(!boundary.session.poisoned());
    assert_eq!(
        cards.rows(RowState::Prepared).await,
        [ListedWithdrawal::Prepared(expected)]
    );
    assert!(cards.rows(RowState::Ready).await.is_empty());
    assert!(cards.sends.try_recv().is_err());
}

#[tokio::test]
async fn spending_terminal_pre_append_checks_prove_no_log_write() {
    let mut cards = Cards::new();
    let mut boundary = Boundary::new(MemoryBackend::default(), Cipher::None, addr()).await;
    let next = boundary.session.next_seq();
    let mut started = start(RUN, Vec::new());
    let Record::RunStart(start) = &mut started else {
        unreachable!()
    };
    start.submission_id = Some("not-queued".into());
    let close = [started, pause(SpendLimitQuestion::BudgetOwner), end(RUN)];
    let bind = broca_protocol::BindIdentity::new("/project", "broca", "test");
    let mut writer = boundary.writer(&cards);
    writer.start_by = Some(crate::store_media::StartBy {
        submission: "not-queued",
        latest_ms: 0,
        now_ms: &|| 1,
        bind: &bind,
        account_allows: None,
        queued_start: None,
        selected: None,
    });
    assert!(matches!(
        writer.append(&close, true).await,
        Err(SessionError::StartedTooLate)
    ));
    boundary.disposition(Outcome::NotWritten(Class::Permanent));
    assert_eq!(boundary.session.next_seq(), next);
    assert!(!boundary.session.poisoned());
    cards.assert_empty().await;

    let mut boundary = Boundary::new(MemoryBackend::default(), Cipher::None, addr()).await;
    boundary.start().await;
    boundary.pause().await;
    let next = boundary.session.next_seq();
    let result = Form::Built
        .write(
            &mut boundary.writer(&cards),
            &[tool_outcome(None), end(RUN)],
            true,
        )
        .await;
    assert!(matches!(result, Err(SessionError::Fold(_))));
    boundary.disposition(Outcome::NotWritten(Class::Permanent));
    assert_eq!(boundary.session.next_seq(), next);
    assert!(!boundary.session.poisoned());
    cards.assert_empty().await;
}

/// When the run builds a batch while the actor holds the log for it, the batch goes
/// through the actor link, not RunAppends::append_with. The actor can reject a tool
/// result or fail to save the setup before it writes the end of the turn.
#[tokio::test]
async fn spending_terminal_held_end_keeps_the_owed_question_on_precondition_failure() {
    use broca_session_loop::durable::{Durable, PartStore};
    use broca_session_loop::parts::{DeploymentParts, Parts, SharedParts};
    use broca_session_loop::shared::ActorWriter;
    use broca_session_store::record::{PartKind, PartRef};

    struct RejectSetup;
    impl PartStore for RejectSetup {
        async fn store(&self, _: &PartRef, _: &[u8]) -> Result<(), SessionError> {
            Err(SessionError::Backend(BackendError::Io(
                std::io::Error::other("setup not stored"),
            )))
        }
    }

    for (bad_watermark, class) in [(true, Class::Permanent), (false, Class::Transient)] {
        let mut cards = Cards::new();
        cards.controller.startup_barrier().await.unwrap();
        let mut boundary = Boundary::new(MemoryBackend::default(), Cipher::None, addr()).await;
        boundary.start().await;
        boundary.pause().await;
        let before = boundary.session.open_log();
        let first = boundary.session.next_seq();
        let mut parts = SharedParts::new(Box::new(DeploymentParts::default()));
        let mut records = Vec::new();
        if bad_watermark {
            records.push(tool_outcome(None));
        } else {
            parts.put(PartKind::Tools, &serde_json::json!([])).unwrap();
        }
        records.push(end(RUN));
        let (mut run, mut link) = ActorWriter::new(&boundary.session, None);
        let result = {
            let mut writer = boundary.writer(&cards);
            let mut durable = Durable {
                writer: &mut writer,
                parts: &mut parts,
                store: Some(&RejectSetup),
                media: None,
            };
            tokio::time::timeout(EVENT_HANG_GUARD, async {
                let (result, ()) = tokio::join!(
                    async { run.append_with(&mut |_, _, _| records.clone(), false).await },
                    async {
                        let request = link.next().await.unwrap();
                        link.serve(&mut durable, request).await;
                    }
                );
                result
            })
            .await
            .unwrap()
        };
        if bad_watermark {
            assert!(
                matches!(result, Err(SessionError::Fold(message)) if message == "new display fact lacks a finish time")
            );
        } else {
            assert!(
                matches!(result, Err(SessionError::Backend(BackendError::Io(error))) if error.to_string() == "setup not stored")
            );
        }
        let attempt = boundary.disposition(Outcome::NotWritten(class));
        assert!(
            matches!(&attempt.question, Question::Known { evidence, retained: None } if evidence.request_id == REQUEST)
        );
        assert_eq!(boundary.session.next_seq(), first);
        assert_eq!(boundary.session.open_log(), before);
        assert!(!boundary.session.poisoned());
        cards.assert_empty().await;
    }
}
