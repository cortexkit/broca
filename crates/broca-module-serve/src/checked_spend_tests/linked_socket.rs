//! Follow linked reservations from the session's writer to the real budget route.

#[path = "linked_socket/failures.rs"]
mod failures;
#[path = "linked_socket/handoff.rs"]
mod handoff;
#[path = "linked_socket/interruption.rs"]
mod interruption;
#[path = "linked_socket/recovery.rs"]
mod recovery;

use super::super::{
    budget_socket_with_replies, BudgetSocketGate, BudgetSocketReplies, BudgetSocketStep,
    FIRST_EXTENSION, NOW,
};
use super::checked_spend_lock_tests::{drive, reach_gate};
use super::*;
use crate::spend_budget::CheckedEvent;
use broca_protocol::spend_budget::{Period, Scope, SpendLimit, BUDGET_RUN_ESTIMATE_CAPABILITY};
use broca_protocol::{SpendLimitReached, Usage};
use broca_records::record::AuthSelection;
use broca_session_loop::spend_limit::{
    LinkedReservation, LinkedReservationError, LinkedReservationResult, PayerObservationSource,
    PayerRefusal,
};
use broca_session_store::keys::Cipher;
use broca_session_store::record::{SpendLimitPause, SpendLimitQuestion};
use broca_test_support::wait_for;
use std::path::PathBuf;
use tokio::sync::{mpsc, oneshot};

const STEP: (&str, u64) = (RUN, 1);
const UNPRICED: &str = "example-budget-run:step-1:unpriced";
const ADMISSION: &str = "example-budget-run:0123456789abcdef";
const PRICE: u64 = 44;
const FALLBACK: &str = "example-budget-run:step-1:fallback-2";
const HOLD_CAPS: &[&str] = &[BUDGET_RUN_ESTIMATE_CAPABILITY];
const UNPRICED_CAPS: &[&str] = &[
    BUDGET_UNPRICED_CAPABILITY,
    BUDGET_UNPRICED_EXTEND_CAPABILITY,
];

type Reservation = Result<LinkedReservationResult, LinkedReservationError>;
type VerdictGate = oneshot::Receiver<oneshot::Sender<()>>;

struct Socket {
    root: PathBuf,
    identity: BindIdentity,
    scope: SessionScope,
    describes: Arc<Describes>,
    conn: Arc<SubcConnection>,
    client: Arc<Client>,
    exchanges: Exchanges,
    owner: tokio::task::JoinHandle<()>,
    rosters: Arc<AtomicUsize>,
    events: mpsc::UnboundedReceiver<CheckedEvent>,
}

impl Socket {
    async fn new(
        label: &str,
        stamps: impl IntoIterator<Item = ScopeStamp>,
        replies: BudgetSocketReplies,
        declared: bool,
    ) -> Self {
        Self::with_describer(label, Describes::stamps(stamps), replies, declared).await
    }

    async fn with_describer(
        label: &str,
        describes: Arc<Describes>,
        replies: BudgetSocketReplies,
        declared: bool,
    ) -> Self {
        let root = fresh_vault_root(label);
        let identity = identity(&root);
        let scope = scope(&original());
        let rosters = Arc::new(AtomicUsize::new(0));
        let (conn, exchanges, owner) = budget_socket_with_replies(
            &root,
            1,
            HOLD_CAPS,
            Arc::default(),
            rosters.clone(),
            replies,
        )
        .await;
        let (client, events) = traced_client(&conn, &identity, &describes, declared);
        Self {
            root,
            identity,
            scope,
            describes,
            conn,
            client,
            exchanges,
            owner,
            rosters,
            events,
        }
    }

    async fn bound<'a>(
        &self,
        memory: &'a MemoryBackend,
        cipher: Cipher,
        stamp: ScopeStamp,
    ) -> Store<'a> {
        let mut session = Session::create(
            memory,
            addr(),
            triple(&self.identity),
            &key().creating(cipher),
            false,
        )
        .await
        .unwrap();
        let initial = Describes::stamps([stamp]);
        assert!(matches!(
            observe(
                &mut session,
                initial.as_ref(),
                &self.scope,
                Instant::now() + WINDOW
            )
            .await
            .unwrap(),
            PayerDecision::Linked(_)
        ));
        assert_eq!(initial.count(), 1);
        session
    }

    async fn start(&self, session: &mut Store<'_>, selection: &AuthSelection) -> Arc<RunBudget> {
        let run = admitted(&self.scope, selection);
        session
            .append(&[Record::RunStart(run.clone())], true)
            .await
            .unwrap();
        self.budget(&self.identity, &run)
    }

    fn budget(&self, who: &BindIdentity, run: &RunStart) -> Arc<RunBudget> {
        let budget = Arc::new(RunBudget::new(self.client.clone(), who.clone()));
        budget.started_with(run);
        budget
    }

    async fn check(
        &self,
        budget: &RunBudget,
        writer: &mut ActorWriter,
        selection: &AuthSelection,
        price: u64,
        unpriced: bool,
    ) -> Reservation {
        self.reservation(budget, writer)
            .check(selection, STEP, price, unpriced, None, None)
            .await
    }

    fn reservation<'a>(
        &'a self,
        budget: &'a RunBudget,
        writer: &'a mut ActorWriter,
    ) -> LinkedReservation<'a, ActorWriter, Client> {
        LinkedReservation::new(budget, writer, &self.scope, self.client.as_ref())
    }

    fn trace(
        &mut self,
        observations: usize,
        questions: usize,
        sent: &[(&str, bool)],
    ) -> Option<Instant> {
        let mut deadline = None;
        let mut seen = (0, 0, Vec::new());
        while let Ok(event) = self.events.try_recv() {
            match event {
                CheckedEvent::Observation(scope, until) => {
                    assert_eq!(*scope, self.scope);
                    assert_eq!(until, *deadline.get_or_insert(until));
                    seen.0 += 1;
                }
                CheckedEvent::Question(until) => {
                    assert_eq!(Some(until), deadline);
                    seen.1 += 1;
                }
                CheckedEvent::Handoff(id, unpriced) => seen.2.push((id, unpriced)),
                other => panic!("unexpected event during reservation: {other:?}"),
            }
        }
        let sent: Vec<_> = sent
            .iter()
            .map(|(id, unpriced)| (id.to_string(), *unpriced))
            .collect();
        assert_eq!(seen, (observations, questions, sent));
        deadline
    }

    fn requests(&self, roster_reads: usize, describes: usize, expected: &[Value]) {
        assert_eq!(self.rosters.load(Ordering::SeqCst), roster_reads);
        assert_eq!(self.describes.count(), describes);
        assert_eq!(exchanges_on_socket(&self.exchanges), expected);
    }

    async fn finish(self, released: bool) {
        if !released {
            // This drains requests enqueued before the checked caller returned.
            let before = self.exchanges.lock().unwrap().len();
            self.conn.catalog_roster().await.unwrap();
            assert_eq!(self.exchanges.lock().unwrap().len(), before);
        }
        drop(self.client);
        drop(self.conn);
        wait_for("linked spending socket to close", self.owner, || {
            "socket still open".into()
        })
        .await
        .unwrap();
        std::fs::remove_dir_all(self.root).unwrap();
    }
}

fn traced_client(
    conn: &Arc<SubcConnection>,
    identity: &BindIdentity,
    describes: &Arc<Describes>,
    declared: bool,
) -> (Arc<Client>, mpsc::UnboundedReceiver<CheckedEvent>) {
    let (events_tx, events) = mpsc::unbounded_channel();
    let client = Client::new(
        conn.clone(),
        identity.clone(),
        describes.clone(),
        Arc::default(),
    )
    .patient()
    .with_isolated_checked_outage()
    .record_checked_events(events_tx);
    let client = if declared {
        client.with_declared_billing_fields()
    } else {
        client
    };
    (Arc::new(client), events)
}

fn original() -> ScopeStamp {
    linked_stamp(Some(AGENT), Some(PROJECT))
}

fn selection(credential: &str) -> AuthSelection {
    serde_json::from_value(json!({"credential_id": credential, "account_decision": {
        "path": "routed", "admission_id": ADMISSION,
    }}))
    .unwrap()
}

fn admitted(scope: &SessionScope, selection: &AuthSelection) -> Box<RunStart> {
    let Record::RunStart(mut run) = start(scope) else {
        unreachable!()
    };
    run.auth_selection = Some(json!(selection));
    run
}

fn payer_request(id: &str, estimate: Option<u64>, hold: Option<&str>, named: bool) -> Value {
    let mut params = match estimate {
        Some(cost) => serde_json::to_value(VerdictRequest::new(id, Kind::Model, cost)).unwrap(),
        None => serde_json::to_value(UnpricedVerdictRequest::new(id, Kind::Model)).unwrap(),
    };
    if named {
        params["agent_id"] = json!(AGENT);
        params["project_id"] = json!(PROJECT);
    }
    if let Some(hold) = hold {
        params["hold_id"] = json!(hold);
    }
    params["credential_id"] = json!(CREDENTIAL);
    serialized_verdict(params)
}

fn opener() -> Value {
    payer_request(ADMISSION, Some(0), None, true)
}

fn allow() -> Verdict {
    Verdict::allow_with_hold(HOLD, NOW + 600_000)
}

fn refuse() -> Verdict {
    Verdict::Refuse {
        limit: SpendLimit::new(Scope::Overall, Period::Day, 10, 10, NOW + 600_000),
    }
}

fn pending() -> Verdict {
    Verdict::Pending {
        limit: SpendLimit::new(Scope::Overall, Period::Day, 12, 12, NOW + 700_000),
        card_id: "synthetic-budget-card".into(),
    }
}

fn paused(result: Reservation, waiting: bool, id: &str, carded: bool) -> Box<SpendLimitPause> {
    let pause = match result {
        Ok(LinkedReservationResult::Paused(pause)) if !waiting => pause,
        Ok(LinkedReservationResult::Waiting(pause)) if waiting => pause,
        _ => panic!("expected a budget pause for {id}, got {result:?}"),
    };
    assert_eq!(pause.question, SpendLimitQuestion::BudgetOwner);
    assert_eq!(pause.request_id, id);
    let (limit, resets, card) = if carded {
        (12, NOW + 700_000, Some("synthetic-budget-card"))
    } else {
        (10, NOW + 600_000, None)
    };
    let mut detail = SpendLimitReached::new(SpendLimit::new(
        Scope::Overall,
        Period::Day,
        limit,
        limit,
        resets,
    ));
    if let Some(card) = card {
        detail = detail.with_card_id(card);
    }
    assert_eq!(json!(pause.detail), json!(detail));
    pause
}

fn payer_refused(result: Reservation, reason: PayerRefusal) {
    assert!(
        matches!(result, Err(LinkedReservationError::Payer(actual)) if actual == reason),
        "{result:?}"
    );
}

fn fallback_request() -> Value {
    let mut request = payer_request(FALLBACK, Some(PRICE), Some(HOLD), true);
    request["params"]["card"] = json!(CardPolicy::Never);
    request
}

fn usage() -> Usage {
    Usage {
        input_tokens: Some(11),
        ..Usage::default()
    }
}

fn ready(result: Reservation) {
    assert!(
        matches!(result, Ok(LinkedReservationResult::Ready)),
        "{result:?}"
    );
}

fn verdict_gate(skip: usize) -> (BudgetSocketGate, VerdictGate) {
    let (arrived, wait) = oneshot::channel();
    (
        BudgetSocketGate {
            step: BudgetSocketStep::Verdict,
            skip,
            arrived,
        },
        wait,
    )
}

#[tokio::test]
async fn linked_socket_opens_and_extends_in_both_session_ciphers() {
    for cipher in Cipher::ALL {
        let mut renewed = original();
        renewed.scope_epoch += 1;
        let mut socket = Socket::new(
            &format!("linked-priced-{}", cipher.label()),
            [original(), renewed],
            BudgetSocketReplies::default(),
            true,
        )
        .await;
        let memory = MemoryBackend::default();
        let mut session = socket.bound(&memory, cipher, original()).await;
        let selected = selection(CREDENTIAL);
        let budget = socket.start(&mut session, &selected).await;
        let seq = session.next_seq();
        let (mut writer, mut link) = ActorWriter::new(&session, None);
        ready(
            drive(
                &mut session,
                &mut link,
                socket.check(&budget, &mut writer, &selected, PRICE, false),
            )
            .await,
        );
        socket.trace(2, 2, &[(ADMISSION, false), (FIRST_EXTENSION, false)]);
        socket.requests(
            2,
            2,
            &[
                opener(),
                payer_request(FIRST_EXTENSION, Some(PRICE), Some(HOLD), true),
            ],
        );
        assert!(budget.has_hold());
        assert!(budget.latest().is_none());
        assert_eq!(session.next_seq(), seq);
        assert_eq!(
            session.operations.owner.scope.as_ref(),
            Some(&json!(socket.scope))
        );
        assert!(socket.client.release(RUN, HOLD.into()).await);
        socket.finish(true).await;
    }
}

#[tokio::test]
async fn linked_socket_sends_unpriced_or_negotiates_the_priced_id() {
    for unpriced_supported in [true, false] {
        let caps = if unpriced_supported {
            UNPRICED_CAPS
        } else {
            &[BUDGET_UNPRICED_CAPABILITY]
        };
        let mut socket = Socket::new(
            &format!("linked-unpriced-{unpriced_supported}"),
            [original(), original()],
            BudgetSocketReplies {
                capabilities: [HOLD_CAPS, caps].into(),
                verdicts: [allow(), refuse()].into(),
                ..Default::default()
            },
            true,
        )
        .await;
        let memory = MemoryBackend::default();
        let mut session = socket.bound(&memory, Cipher::None, original()).await;
        let selected = selection(CREDENTIAL);
        let budget = socket.start(&mut session, &selected).await;
        let (mut writer, mut link) = ActorWriter::new(&session, None);
        let result = drive(
            &mut session,
            &mut link,
            socket.check(&budget, &mut writer, &selected, 0, true),
        )
        .await;
        let (id, estimate) = if unpriced_supported {
            (UNPRICED, None)
        } else {
            (FIRST_EXTENSION, Some(0))
        };
        let Ok(LinkedReservationResult::Paused(pause)) = result else {
            panic!("expected a refused extension, got {result:?}")
        };
        assert_eq!(pause.request_id, id);
        assert!(pause.detail.card_id.is_none());
        let questions = if unpriced_supported { 2 } else { 3 };
        socket.trace(
            2,
            questions,
            &[(ADMISSION, false), (id, unpriced_supported)],
        );
        socket.requests(
            questions,
            2,
            &[opener(), payer_request(id, estimate, Some(HOLD), true)],
        );
        assert!(budget.has_hold());
        assert!(socket.client.release(RUN, HOLD.into()).await);
        socket.finish(true).await;
    }
}

#[tokio::test]
async fn linked_socket_callback_reports_only_the_actual_fallback_submission() {
    let mut socket = Socket::new(
        "linked-callback-fallback",
        [original()],
        BudgetSocketReplies {
            capabilities: [&[BUDGET_UNPRICED_CAPABILITY][..], UNPRICED_CAPS].into(),
            ..Default::default()
        },
        true,
    )
    .await;
    let memory = MemoryBackend::default();
    let mut session = socket.bound(&memory, Cipher::None, original()).await;
    let budget = socket.start(&mut session, &selection(CREDENTIAL)).await;
    let (mut writer, mut link) = ActorWriter::new(&session, None);
    let (sent, mut callbacks) = mpsc::unbounded_channel();
    let record = |id: &str, unpriced| sent.send((id.to_owned(), unpriced)).unwrap();
    allowed(
        drive(&mut session, &mut link, async {
            let deadline = Instant::now() + WINDOW;
            let evidence = socket.client.observe(&socket.scope, deadline).await;
            let permit = linked(
                decide_payer(&mut writer, &socket.scope, Some(evidence))
                    .await
                    .unwrap(),
            );
            let mut step = CheckedStep {
                run_id: RUN,
                step: STEP.1,
                request: priced("incoming-question", PRICE)
                    .with_credential_id(CREDENTIAL)
                    .with_hold_id(HOLD),
                unpriced: true,
            };
            budget
                .checked_step(
                    permit,
                    writer.payer_confirmation(),
                    &mut step,
                    CheckedQuestion::LinkedDispatch(&record),
                    deadline,
                )
                .await
        })
        .await,
    );
    assert_eq!(
        callbacks.try_recv().unwrap(),
        (FIRST_EXTENSION.into(), false)
    );
    assert_eq!(callbacks.try_recv(), Err(mpsc::error::TryRecvError::Empty));
    socket.trace(1, 2, &[(FIRST_EXTENSION, false)]);
    socket.requests(
        2,
        1,
        &[payer_request(
            FIRST_EXTENSION,
            Some(PRICE),
            Some(HOLD),
            true,
        )],
    );
    assert!(socket.client.release(RUN, HOLD.into()).await);
    socket.finish(true).await;
}

#[tokio::test]
async fn linked_socket_unnamed_payer_sends_neither_attribution_field() {
    let unnamed = linked_stamp(None, None);
    let mut socket = Socket::new(
        "linked-unnamed",
        [unnamed.clone(), unnamed.clone()],
        BudgetSocketReplies::default(),
        true,
    )
    .await;
    let memory = MemoryBackend::default();
    let mut session = socket.bound(&memory, Cipher::None, unnamed).await;
    let selected = selection(CREDENTIAL);
    let budget = socket.start(&mut session, &selected).await;
    let (mut writer, mut link) = ActorWriter::new(&session, None);
    ready(
        drive(
            &mut session,
            &mut link,
            socket.check(&budget, &mut writer, &selected, 0, false),
        )
        .await,
    );
    socket.trace(2, 2, &[(ADMISSION, false), (FIRST_EXTENSION, false)]);
    socket.requests(
        2,
        2,
        &[
            payer_request(ADMISSION, Some(0), None, false),
            payer_request(FIRST_EXTENSION, Some(0), Some(HOLD), false),
        ],
    );
    assert!(socket.client.release(RUN, HOLD.into()).await);
    socket.finish(true).await;
}

#[tokio::test]
async fn linked_socket_undeclared_fields_do_not_become_a_payer_and_ordinary_calls_stay_ordinary() {
    let mut socket = Socket::new(
        "linked-no-declaration",
        [],
        BudgetSocketReplies::default(),
        false,
    )
    .await;
    let memory = MemoryBackend::default();
    let mut session = create(&memory, &socket.identity).await;
    let selected = selection(CREDENTIAL);
    let budget = socket.start(&mut session, &selected).await;
    let seq = session.next_seq();
    let (mut writer, mut link) = ActorWriter::new(&session, None);
    let result = drive(
        &mut session,
        &mut link,
        socket.check(&budget, &mut writer, &selected, PRICE, false),
    )
    .await;
    assert!(
        matches!(
            result,
            Err(LinkedReservationError::Payer(PayerRefusal::Unverified))
        ),
        "{result:?}"
    );
    socket.trace(1, 0, &[]);
    socket.requests(0, 0, &[]);
    let request = VerdictRequest::new(ADMISSION, Kind::Model, 0);
    let granted = socket
        .client
        .verdict(
            &socket.identity,
            None,
            request.clone(),
            Question::Dispatch,
            Instant::now() + WINDOW,
        )
        .await;
    assert!(
        matches!(granted, BudgetReply::Answer(answer) if matches!(*answer, Verdict::Allow { .. }))
    );
    socket.trace(0, 0, &[]);
    socket.requests(1, 0, &[serialized_verdict(request)]);
    assert_eq!(session.next_seq(), seq);
    assert!(session.operations.owner.billing_binding().is_none());
    assert!(socket.client.release(RUN, HOLD.into()).await);
    socket.finish(true).await;
}

#[tokio::test]
async fn linked_socket_second_observation_locks_a_changed_agent_or_project() {
    for (field, changed) in [
        ("agent", linked_stamp(Some(OTHER_AGENT), Some(PROJECT))),
        ("project", linked_stamp(Some(AGENT), Some(WRONG_PROJECT))),
    ] {
        let mut socket = Socket::new(
            &format!("linked-lock-{field}"),
            [original(), changed, original()],
            BudgetSocketReplies::default(),
            true,
        )
        .await;
        let memory = MemoryBackend::default();
        let mut session = socket.bound(&memory, Cipher::None, original()).await;
        let selected = selection(CREDENTIAL);
        let budget = socket.start(&mut session, &selected).await;
        let seq = session.next_seq();
        let (mut writer, mut link) = ActorWriter::new(&session, None);
        let result = drive(
            &mut session,
            &mut link,
            socket.check(&budget, &mut writer, &selected, PRICE, false),
        )
        .await;
        assert!(
            matches!(
                result,
                Err(LinkedReservationError::Payer(PayerRefusal::Changed))
            ),
            "{result:?}"
        );
        socket.trace(2, 1, &[(ADMISSION, false)]);
        socket.requests(1, 2, &[opener()]);
        assert!(budget.has_hold());
        assert!(budget.latest().is_none());
        assert_eq!(session.next_seq(), seq + 1);
        let binding = session.operations.owner.billing_binding().unwrap().clone();
        assert!(binding.changed());
        assert_eq!(binding.agent_id(), Some(AGENT));
        assert_eq!(binding.project_id(), Some(PROJECT));
        let run = session
            .open_log_records()
            .await
            .unwrap()
            .into_iter()
            .find_map(|(_, record)| match record {
                Record::RunStart(run) if run.run_id == RUN => Some(run),
                _ => None,
            })
            .unwrap();
        drop((writer, link));
        let open = session.open_log().0;
        session.seal(None, NOW).await.unwrap();
        assert_ne!(session.open_log().0, open);
        session.close().await.unwrap();
        let durable = memory.power_loss();
        let mut loaded = Session::load(&durable, addr(), &triple(&socket.identity), &key())
            .await
            .unwrap();
        assert_eq!(loaded.operations.owner.billing_binding(), Some(&binding));
        let cold = socket.budget(&socket.identity, &run);
        let (mut writer, mut link) = ActorWriter::new(&loaded, None);
        let result = drive(
            &mut loaded,
            &mut link,
            socket.check(&cold, &mut writer, &selected, PRICE, false),
        )
        .await;
        assert!(
            matches!(
                result,
                Err(LinkedReservationError::Payer(PayerRefusal::Changed))
            ),
            "{result:?}"
        );
        socket.trace(1, 0, &[]);
        socket.requests(1, 3, &[opener()]);
        assert!(!cold.has_hold());
        budget
            .release(RUN, || async {
                panic!("cleanup already has the original hold")
            })
            .await;
        socket.requests(2, 3, &[opener(), release()]);
        drop(cold);
        socket.finish(true).await;
    }
}

#[tokio::test]
async fn linked_socket_wrong_address_or_failed_writer_does_not_observe_or_append() {
    let mut socket = Socket::new(
        "linked-writer-address",
        [original(), original()],
        BudgetSocketReplies::default(),
        true,
    )
    .await;
    let memory = MemoryBackend::default();
    let mut session = socket.bound(&memory, Cipher::None, original()).await;
    let selected = selection(CREDENTIAL);
    let budget = socket.start(&mut session, &selected).await;
    let binding = session.operations.owner.billing_binding().unwrap().clone();
    let before = session.next_seq();
    for wrong in [
        BindIdentity::new(
            socket.root.join("another-project"),
            &socket.identity.harness,
            &socket.identity.session,
        ),
        BindIdentity::new(&socket.root, "another-harness", &socket.identity.session),
        BindIdentity::new(&socket.root, &socket.identity.harness, "another-session"),
    ] {
        let other = socket.budget(&wrong, &admitted(&socket.scope, &selected));
        let (mut writer, mut link) = ActorWriter::new(&session, None);
        let result = drive(
            &mut session,
            &mut link,
            socket.check(&other, &mut writer, &selected, PRICE, false),
        )
        .await;
        assert!(
            matches!(
                result,
                Err(LinkedReservationError::Nonpayment(
                    CheckedNonpayment::WrongSession
                ))
            ),
            "{result:?}"
        );
        assert_eq!(session.next_seq(), before);
        assert_eq!(session.operations.owner.billing_binding(), Some(&binding));
    }
    socket.trace(0, 0, &[]);
    socket.requests(0, 0, &[]);

    let (mut writer, mut link) = ActorWriter::new(&session, None);
    ready(
        drive(
            &mut session,
            &mut link,
            socket.check(&budget, &mut writer, &selected, PRICE, false),
        )
        .await,
    );
    socket.trace(2, 2, &[(ADMISSION, false), (FIRST_EXTENSION, false)]);
    let sent = [
        opener(),
        payer_request(FIRST_EXTENSION, Some(PRICE), Some(HOLD), true),
    ];
    socket.requests(2, 2, &sent);

    let mut unwritten = admitted(&socket.scope, &selected);
    unwritten.run_id = "failed-to-start".into();
    memory.fail_once(0);
    assert!(session
        .append(&[Record::RunStart(unwritten)], true)
        .await
        .is_err());
    assert!(session.poisoned());
    let before = session.next_seq();
    let (mut writer, mut link) = ActorWriter::new(&session, None);
    let result = drive(
        &mut session,
        &mut link,
        socket.check(&budget, &mut writer, &selected, PRICE, false),
    )
    .await;
    assert!(
        matches!(
            result,
            Err(LinkedReservationError::Writer(SessionError::Poisoned))
        ),
        "{result:?}"
    );
    socket.trace(0, 0, &[]);
    socket.requests(2, 2, &sent);
    assert_eq!(session.next_seq(), before);
    assert_eq!(session.operations.owner.billing_binding(), Some(&binding));
    assert!(socket.client.release(RUN, HOLD.into()).await);
    socket.finish(true).await;
}

#[tokio::test]
async fn linked_socket_binding_append_error_prevents_handoff_and_reuse() {
    let changed = linked_stamp(Some(OTHER_AGENT), Some(PROJECT));
    let mut socket = Socket::new(
        "linked-writer-append",
        [changed, original(), original()],
        BudgetSocketReplies::default(),
        true,
    )
    .await;
    let memory = MemoryBackend::default();
    let mut session = socket.bound(&memory, Cipher::None, original()).await;
    let selected = selection(CREDENTIAL);
    let budget = socket.start(&mut session, &selected).await;
    let (mut writer, mut link) = ActorWriter::new(&session, None);
    let mut reservation =
        LinkedReservation::new(&budget, &mut writer, &socket.scope, socket.client.as_ref());
    // Applying a change to the recorded payer attempts a durable lock before any handoff.
    memory.fail_once(0);
    let result = drive(
        &mut session,
        &mut link,
        reservation.check(&selected, STEP, PRICE, false, None, None),
    )
    .await;
    assert!(
        matches!(
            result,
            Err(LinkedReservationError::Writer(SessionError::Backend(
                BackendError::Io(_)
            )))
        ),
        "{result:?}"
    );
    let result = drive(
        &mut session,
        &mut link,
        reservation.check(&selected, STEP, PRICE, false, None, None),
    )
    .await;
    assert!(
        matches!(
            result,
            Err(LinkedReservationError::Writer(SessionError::OwnerGone))
        ),
        "{result:?}"
    );
    assert!(session.poisoned());
    socket.trace(1, 0, &[]);
    socket.requests(0, 1, &[]);

    // Use a fresh fixture, not the failed writer or an assumption about what it wrote.
    let memory = MemoryBackend::default();
    let mut session = socket.bound(&memory, Cipher::None, original()).await;
    let budget = socket.start(&mut session, &selected).await;
    let (mut writer, mut link) = ActorWriter::new(&session, None);
    ready(
        drive(
            &mut session,
            &mut link,
            socket.check(&budget, &mut writer, &selected, PRICE, false),
        )
        .await,
    );
    socket.trace(2, 2, &[(ADMISSION, false), (FIRST_EXTENSION, false)]);
    socket.requests(
        2,
        3,
        &[
            opener(),
            payer_request(FIRST_EXTENSION, Some(PRICE), Some(HOLD), true),
        ],
    );
    assert!(socket.client.release(RUN, HOLD.into()).await);
    socket.finish(true).await;
}

#[tokio::test]
async fn linked_socket_failed_open_does_not_record_cleanup_lookup() {
    let mut socket = Socket::new(
        "linked-cleanup-failed-open",
        [original()],
        BudgetSocketReplies {
            refuse_open: true,
            ..Default::default()
        },
        true,
    )
    .await;
    let memory = MemoryBackend::default();
    let mut session = socket.bound(&memory, Cipher::None, original()).await;
    let selected = selection(CREDENTIAL);
    let budget = socket.start(&mut session, &selected).await;
    let (mut writer, mut link) = ActorWriter::new(&session, None);
    let result = drive(
        &mut session,
        &mut link,
        socket.check(&budget, &mut writer, &selected, PRICE, false),
    )
    .await;
    assert!(
        matches!(result, Ok(LinkedReservationResult::Unavailable)),
        "{result:?}"
    );
    assert!(!budget.has_hold());
    socket.trace(1, 1, &[]);
    socket.requests(1, 1, &[]);
    // No hold was returned, so cleanup must read the recorded sign-in rather than reuse an
    // in-memory lookup under the opener's ID.
    let reads = Arc::new(AtomicUsize::new(0));
    let recorded = reads.clone();
    budget
        .release(RUN, move || {
            recorded.fetch_add(1, Ordering::SeqCst);
            async { Ok(None) }
        })
        .await;
    assert_eq!(reads.load(Ordering::SeqCst), 1);
    socket.trace(0, 0, &[]);
    socket.requests(1, 1, &[]);
    drop(budget);
    socket.finish(false).await;
}

#[tokio::test]
async fn linked_socket_lost_or_dropped_opener_keeps_first_sign_in_for_cleanup() {
    for drop_check in [false, true] {
        let (gate, waiter) = verdict_gate(0);
        let pending = linked_stamp(None, None).with_parent_state(Some(ParentState::Pending));
        let mut socket = Socket::new(
            &format!("linked-cleanup-interrupted-{drop_check}"),
            [original(), pending, original()],
            BudgetSocketReplies {
                gate: Some(gate),
                ..Default::default()
            },
            true,
        )
        .await;
        let memory = MemoryBackend::default();
        let mut session = socket.bound(&memory, Cipher::None, original()).await;
        let selected = selection(CREDENTIAL);
        let budget = socket.start(&mut session, &selected).await;
        let (mut writer, link) = ActorWriter::new(&session, None);
        let ((), calls) = tokio::join!(
            async {
                let mut check =
                    Box::pin(socket.check(&budget, &mut writer, &selected, PRICE, false));
                let release = reach_gate(waiter, check.as_mut()).await;
                socket.requests(1, 1, &[opener()]);
                assert!(!budget.has_hold());
                if drop_check {
                    drop(check);
                } else {
                    tokio::time::pause();
                    tokio::time::advance(WINDOW).await;
                    let result = check.await;
                    tokio::time::resume();
                    assert!(
                        matches!(result, Ok(LinkedReservationResult::Unavailable)),
                        "{result:?}"
                    );
                }
                release.send(()).unwrap();
                drop(writer);
            },
            serve(&mut session, link)
        );
        assert_eq!(
            calls,
            WriterCalls {
                decisions: 1,
                confirmations: 1
            }
        );
        socket.trace(1, 1, &[(ADMISSION, false)]);
        assert!(!budget.has_hold());
        assert!(budget.latest().is_none());

        let second = selection("second-synthetic-sign-in");
        let (mut writer, mut link) = ActorWriter::new(&session, None);
        let result = drive(
            &mut session,
            &mut link,
            socket.check(&budget, &mut writer, &second, PRICE, false),
        )
        .await;
        assert!(
            matches!(
                result,
                Err(LinkedReservationError::Payer(PayerRefusal::ParentPending))
            ),
            "{result:?}"
        );
        socket.trace(1, 0, &[]);
        socket.requests(1, 2, &[opener()]);

        budget
            .release(RUN, || async {
                panic!("the opener handoff already saved a lookup")
            })
            .await;
        assert_eq!(
            socket.events.try_recv().unwrap(),
            CheckedEvent::CleanupLookup(ADMISSION.into(), Some(CREDENTIAL.into()))
        );
        socket.trace(0, 0, &[]);
        let mut lookup =
            VerdictRequest::new(ADMISSION, Kind::Model, 0).with_card(CardPolicy::Never);
        lookup.agent_id = Some(AGENT.into());
        lookup.project_id = Some(PROJECT.into());
        socket.requests(3, 3, &[opener(), serialized_verdict(lookup), release()]);
        socket.finish(true).await;
    }
}

#[tokio::test]
async fn linked_socket_deadline_during_second_writer_decision_keeps_the_open_hold() {
    let (gate, waiter) = verdict_gate(0);
    let mut socket = Socket::new(
        "linked-deadline-writer",
        [original(), original(), original()],
        BudgetSocketReplies {
            gate: Some(gate),
            ..Default::default()
        },
        true,
    )
    .await;
    let memory = MemoryBackend::default();
    let mut session = socket.bound(&memory, Cipher::None, original()).await;
    let selected = selection(CREDENTIAL);
    let budget = socket.start(&mut session, &selected).await;
    let binding = session.operations.owner.billing_binding().unwrap().clone();
    let seq = session.next_seq();
    let (mut writer, mut link) = ActorWriter::new(&session, None);
    let (arrived, second_hold) = oneshot::channel();
    let (resume, permit_serve) = oneshot::channel();
    let action = async {
        let mut check = Box::pin(socket.check(&budget, &mut writer, &selected, PRICE, false));
        let reply = reach_gate(waiter, check.as_mut()).await;
        tokio::time::pause();
        tokio::time::advance(WINDOW / 2).await;
        tokio::time::resume();
        reply.send(()).unwrap();
        tokio::select! {
            hold = second_hold => hold.unwrap(),
            result = &mut check => panic!("second decision did not wait for the writer: {result:?}"),
        }
        assert!(budget.has_hold());
        tokio::time::pause();
        tokio::time::advance(WINDOW / 2 + Duration::from_secs(1)).await;
        assert!(
            futures::poll!(check.as_mut()).is_pending(),
            "expiry must not cancel the decision"
        );
        resume.send(()).unwrap();
        let result = check.await;
        tokio::time::resume();
        assert!(
            matches!(
                result,
                Err(LinkedReservationError::Payer(PayerRefusal::Expired))
            ),
            "{result:?}"
        );
        drop(writer);
    };
    let actor = async {
        let mut decisions = 0;
        let mut gate = Some((arrived, permit_serve));
        while let Some(request) = link.next().await {
            if matches!(request, Request::Hold { .. }) {
                decisions += 1;
                if decisions == 2 {
                    let (arrived, resume) = gate.take().unwrap();
                    arrived.send(()).unwrap();
                    resume.await.unwrap();
                }
            }
            link.serve(&mut session, request).await;
        }
        assert_eq!(decisions, 2);
    };
    wait_for(
        "opener and delayed second writer decision",
        async {
            tokio::join!(action, actor);
        },
        || "writer or opener did not finish".into(),
    )
    .await;
    socket.trace(2, 1, &[(ADMISSION, false)]);
    socket.requests(1, 2, &[opener()]);
    assert!(budget.latest().is_none());
    assert!(budget.has_hold());
    assert_eq!(session.operations.owner.billing_binding(), Some(&binding));
    assert_eq!(session.next_seq(), seq);
    let (mut writer, mut link) = ActorWriter::new(&session, None);
    ready(
        drive(
            &mut session,
            &mut link,
            socket.check(&budget, &mut writer, &selected, PRICE, false),
        )
        .await,
    );
    socket.trace(1, 1, &[(FIRST_EXTENSION, false)]);
    let extension = payer_request(FIRST_EXTENSION, Some(PRICE), Some(HOLD), true);
    socket.requests(2, 3, &[opener(), extension.clone()]);
    budget
        .release(RUN, || async {
            panic!("the expired check must retain the open hold")
        })
        .await;
    socket.requests(3, 3, &[opener(), extension, release()]);
    socket.finish(true).await;
}
