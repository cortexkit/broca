//! Follow linked reservations from the session's writer to the real budget route.

#[path = "linked_socket/handoff.rs"]
mod handoff;

use super::super::{budget_socket_with_replies, BudgetSocketReplies, FIRST_EXTENSION, NOW};
use super::checked_spend_lock_tests::drive;
use super::*;
use crate::spend_budget::CheckedEvent;
use broca_protocol::spend_budget::{Period, Scope, SpendLimit, BUDGET_RUN_ESTIMATE_CAPABILITY};
use broca_protocol::SpendLimitReached;
use broca_records::record::AuthSelection;
use broca_session_loop::spend_limit::{
    LinkedReservation, LinkedReservationError, PayerObservationSource, PayerRefusal,
};
use broca_session_store::keys::Cipher;
use broca_test_support::wait_for;
use std::path::PathBuf;
use tokio::sync::{mpsc, oneshot};

const STEP: (&str, u64) = (RUN, 1);
const ADMISSION: &str = "example-budget-run:0123456789abcdef";
const PRICE: u64 = 44;
const FALLBACK: &str = "example-budget-run:step-1:fallback-2";
const HOLD_CAPS: &[&str] = &[BUDGET_RUN_ESTIMATE_CAPABILITY];

const UNPRICED_CAPS: &[&str] = &[
    BUDGET_UNPRICED_CAPABILITY,
    BUDGET_UNPRICED_EXTEND_CAPABILITY,
];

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
    .with_billing_declarations(declared)
    .record_checked_events(events_tx);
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
    let mut request = payer_request(ADMISSION, Some(0), None, true);
    request["params"]["card"] = json!(CardPolicy::Never);
    request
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

fn fallback_request() -> Value {
    let mut request = payer_request(FALLBACK, Some(PRICE), Some(HOLD), true);
    request["params"]["card"] = json!(CardPolicy::Never);
    request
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
    assert!(
        socket
            .client
            .release(broca_session_loop::spend_limit::HoldRelease::ordinary(
                RUN, HOLD
            ))
            .await
    );
    socket.finish(true).await;
}

#[tokio::test]
async fn linked_socket_undeclared_fields_do_not_become_a_payer_and_ordinary_calls_stay_ordinary() {
    let legacy = scope_stamp(
        "child",
        subc_protocol::scope::ScopeKind::Head,
        json!({"agent_id":"legacy-agent"}),
    );
    let mut socket = Socket::new(
        "linked-no-declaration",
        [legacy],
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
        socket
            .reservation(&budget, &mut writer)
            .reserve_fallback(&selected, RUN, STEP.1, 2, PRICE),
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
            Some(&socket.scope),
            request.clone(),
            Question::Dispatch,
            Instant::now() + WINDOW,
        )
        .await;
    assert!(
        matches!(granted, BudgetReply::Answer(answer) if matches!(*answer, Verdict::Allow { .. }))
    );
    socket.trace(0, 0, &[]);
    let mut attributed = request;
    attributed.agent_id = Some("legacy-agent".into());
    socket.requests(1, 1, &[serialized_verdict(attributed)]);
    assert_eq!(session.next_seq(), seq);
    assert!(session.operations.owner.billing_binding().is_none());
    assert!(
        socket
            .client
            .release(broca_session_loop::spend_limit::HoldRelease::ordinary(
                RUN, HOLD
            ))
            .await
    );
    socket.finish(true).await;
}

#[tokio::test]
async fn linked_socket_missing_billing_declaration_is_not_a_payer_change() {
    let mut socket = Socket::new(
        "linked-unverified-declaration",
        [original()],
        BudgetSocketReplies::default(),
        false,
    )
    .await;
    let memory = MemoryBackend::default();
    let mut session = socket.bound(&memory, Cipher::None, original()).await;
    let binding = session.operations.owner.billing_binding().unwrap().clone();
    let selected = selection(CREDENTIAL);
    let budget = socket.start(&mut session, &selected).await;
    let seq = session.next_seq();
    let (mut writer, mut link) = ActorWriter::new(&session, None);
    let result = drive(
        &mut session,
        &mut link,
        socket
            .reservation(&budget, &mut writer)
            .reserve_fallback(&selected, RUN, STEP.1, 2, PRICE),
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
    assert_eq!(session.next_seq(), seq);
    assert_eq!(session.operations.owner.billing_binding(), Some(&binding));
    assert!(!budget.has_hold());
    assert!(budget.latest().is_none());
    drop(budget);

    // The same scope can authorize spending once the receiving registration declares
    // the fields. An incomplete registration must not permanently lock the payer.
    (socket.client, socket.events) =
        traced_client(&socket.conn, &socket.identity, &socket.describes, true);
    let budget = socket.budget(&socket.identity, &admitted(&socket.scope, &selected));
    budget.learn_hold(HOLD.into());
    let result = drive(
        &mut session,
        &mut link,
        socket
            .reservation(&budget, &mut writer)
            .reserve_fallback(&selected, RUN, STEP.1, 2, PRICE),
    )
    .await;
    assert!(result.unwrap());
    socket.trace(1, 1, &[(FALLBACK, false)]);
    socket.requests(1, 1, &[fallback_request()]);
    assert_eq!(session.next_seq(), seq);
    assert_eq!(session.operations.owner.billing_binding(), Some(&binding));
    assert!(
        socket
            .client
            .release(broca_session_loop::spend_limit::HoldRelease::ordinary(
                RUN, HOLD
            ))
            .await
    );
    socket.finish(true).await;
}

#[tokio::test]
async fn linked_socket_refused_or_pending_fallback_cannot_change_the_step_pause() {
    let mut socket = Socket::new(
        "linked-fallback-refusals",
        std::iter::repeat_with(original).take(3),
        BudgetSocketReplies {
            verdicts: [refuse(), pending(), allow()].into(),
            ..Default::default()
        },
        true,
    )
    .await;
    let memory = MemoryBackend::default();
    let mut session = socket.bound(&memory, Cipher::None, original()).await;
    let selected = selection(CREDENTIAL);
    let budget = socket.start(&mut session, &selected).await;
    budget.learn_hold(HOLD.into());
    let detail = SpendLimitReached::new(SpendLimit::new(
        Scope::Overall,
        Period::Day,
        12,
        12,
        NOW + 700_000,
    ))
    .with_card_id("step-card");
    budget.set_latest(detail.clone());
    let (mut writer, mut link) = ActorWriter::new(&session, None);
    let mut sent = Vec::new();
    for granted in [false, false, true] {
        let result = drive(
            &mut session,
            &mut link,
            socket
                .reservation(&budget, &mut writer)
                .reserve_fallback(&selected, RUN, STEP.1, 2, PRICE),
        )
        .await;
        assert_eq!(result.unwrap(), granted);
        assert!(budget.has_hold());
        assert_eq!(budget.latest().as_ref(), Some(&detail));
        socket.trace(1, 1, &[(FALLBACK, false)]);
        sent.push(fallback_request());
        socket.requests(sent.len(), sent.len(), &sent);
    }
    budget
        .release(RUN, || async {
            panic!("the fallback kept the hold for cleanup")
        })
        .await;
    sent.push(release());
    socket.requests(4, 3, &sent);
    socket.finish(true).await;
}
