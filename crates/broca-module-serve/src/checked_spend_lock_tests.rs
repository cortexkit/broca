//! Order actual actor decisions and transport submissions without sleeping between them.

use super::super::{
    budget_socket_with_replies, BudgetSocketGate, BudgetSocketReplies, BudgetSocketStep,
};
use super::*;
use broca_session_loop::payer_confirmation::ConfirmationRefusal;
use broca_session_loop::spend_limit::CHECK_BOUND;
use broca_subc::subc_plane::observe_owner_bind_payer;
use broca_test_support::wait_for;
use futures::poll;
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

const CHANGED: CheckedNonpayment = CheckedNonpayment::Confirmation(ConfirmationRefusal::Changed);
const SHORT: Duration = Duration::from_secs(2);
static NEXT_RIG: AtomicUsize = AtomicUsize::new(0);

type Gate = oneshot::Receiver<oneshot::Sender<()>>;
type CheckedReply = Result<BudgetReply, CheckedNonpayment>;

struct Rig {
    root: PathBuf,
    identity: BindIdentity,
    scope: SessionScope,
    describes: Arc<Describes>,
    conn: Arc<SubcConnection>,
    client: Arc<Client>,
    budget: RunBudget,
    socket: JoinHandle<()>,
    exchanges: Exchanges,
    rosters: Arc<AtomicUsize>,
    gate: Option<Gate>,
}

impl Rig {
    async fn new(
        stamps: impl IntoIterator<Item = ScopeStamp>,
        at: Option<(BudgetSocketStep, usize)>,
        state: Option<&'static str>,
        refuse_open: bool,
    ) -> Self {
        let case = NEXT_RIG.fetch_add(1, Ordering::Relaxed);
        let root = fresh_vault_root(&format!("checked-spending-order-{case}"));
        let identity = identity(&root);
        let scope = scope(&original());
        let describes = Describes::stamps(stamps);
        let (gate, waiter) = at.map_or((None, None), |(step, skip)| {
            let (arrived, wait) = oneshot::channel();
            (
                Some(BudgetSocketGate {
                    step,
                    skip,
                    arrived,
                }),
                Some(wait),
            )
        });
        let rosters = Arc::new(AtomicUsize::new(0));
        let (conn, exchanges, socket) = budget_socket_with_replies(
            &root,
            1,
            &[],
            Arc::default(),
            rosters.clone(),
            BudgetSocketReplies {
                state,
                refuse_open,
                gate,
                ..BudgetSocketReplies::default()
            },
        )
        .await;
        let client = Arc::new(
            Client::new(
                conn.clone(),
                identity.clone(),
                describes.clone(),
                Arc::default(),
            )
            .with_isolated_checked_outage(),
        );
        let budget = RunBudget::new(client.clone(), identity.clone());
        Self {
            root,
            identity,
            scope,
            describes,
            conn,
            client,
            budget,
            socket,
            exchanges,
            rosters,
            gate: waiter,
        }
    }

    async fn running(
        stamps: impl IntoIterator<Item = ScopeStamp>,
        at: Option<BudgetSocketStep>,
    ) -> Self {
        Self::new(stamps, at.map(|step| (step, 0)), Some("running"), false).await
    }

    async fn decide(&self, writer: &mut impl Writer) -> Result<PayerDecision, SessionError> {
        observe(
            writer,
            self.describes.as_ref(),
            &self.scope,
            Instant::now() + WINDOW,
        )
        .await
    }

    async fn publish_lock(&self, session: &mut Store<'_>, link: &mut RunLink) {
        let first = session.next_seq();
        assert!(matches!(
            self.decide(session).await.unwrap(),
            PayerDecision::Changed
        ));
        assert_eq!(session.next_seq(), first + 1);
        let binding = session.operations.owner.billing_binding().unwrap();
        assert!(binding.changed());
        assert_eq!(binding.agent_id(), Some(AGENT));
        link.note_own(first, &[Record::BillingBinding(binding.clone())]);
    }

    async fn question(
        &self,
        writer: &impl Writer,
        permit: PayerPermit,
        deadline: Instant,
    ) -> CheckedReply {
        self.budget
            .checked_verdict(
                permit,
                writer.payer_confirmation(),
                priced(RUN, 0),
                CheckedQuestion::Dispatch,
                deadline,
            )
            .await
    }

    async fn finish(self, describes: usize, discoveries: usize, verdicts: usize, outage: bool) {
        let Self {
            root,
            describes: observed,
            conn,
            client,
            budget,
            socket,
            exchanges,
            rosters,
            ..
        } = self;
        // A later control round trip drains any verdict already queued on the same connection.
        conn.catalog_roster().await.unwrap();
        assert_eq!(rosters.load(Ordering::SeqCst), discoveries + 1);
        assert_eq!(observed.count(), describes);
        assert_eq!(client.checked_outage_recorded(), outage);
        drop(budget);
        drop(client);
        drop(conn);
        wait_for("spending socket to close", socket, || {
            "socket still open".into()
        })
        .await
        .unwrap();
        let requests = exchanges_on_socket(&exchanges);
        assert_eq!(
            requests.len(),
            verdicts,
            "unexpected spending frames: {requests:?}"
        );
        assert!(requests
            .iter()
            .all(|request| request["method"] == "budget.verdict"));
        std::fs::remove_dir_all(root).unwrap();
    }
}

fn original() -> ScopeStamp {
    linked_stamp(Some(AGENT), Some(PROJECT))
}

fn changed() -> ScopeStamp {
    linked_stamp(Some(OTHER_AGENT), Some(PROJECT))
}

/// Drive requests on the real actor lane while the caller waits, just as a run task and the
/// session actor would do. Once the actor starts serving, don't drop a pending append.
pub(super) async fn drive<T>(
    session: &mut impl Writer,
    link: &mut RunLink,
    future: impl Future<Output = T>,
) -> T {
    let mut future = std::pin::pin!(future);
    wait_for(
        "checked caller and actor",
        async {
            loop {
                let request = tokio::select! {
                    answer = &mut future => return answer,
                    request = link.next() => request.expect("run writer disconnected"),
                };
                let mut serving = std::pin::pin!(link.serve(session, request));
                tokio::select! {
                    answer = &mut future => {
                        serving.await;
                        return answer;
                    }
                    () = &mut serving => {}
                }
            }
        },
        || "checked caller or writer request did not complete".into(),
    )
    .await
}

pub(super) async fn reach_gate<T>(
    gate: Gate,
    question: Pin<&mut impl Future<Output = T>>,
) -> oneshot::Sender<()> {
    wait_for(
        "spending socket gate",
        async {
            tokio::select! {
                release = gate => release.expect("socket closed before gate"),
                _ = question => panic!("spending question completed before its gate"),
            }
        },
        || "the socket did not see the expected request".into(),
    )
    .await
}

async fn confirmation_request<T>(
    link: &mut RunLink,
    question: Pin<&mut impl Future<Output = T>>,
) -> Request {
    let request = wait_for(
        "held confirmation request",
        async {
            tokio::select! {
                request = link.next() => request.expect("run writer disconnected"),
                _ = question => panic!("spending question completed before final confirmation"),
            }
        },
        || "the actor did not receive a confirmation".into(),
    )
    .await;
    assert!(matches!(
        request,
        Request::WriterSnapshot { held: Some(_), .. }
    ));
    request
}

fn refused(reply: CheckedReply, expected: CheckedNonpayment) {
    match reply {
        Err(got) => assert_eq!(got, expected),
        Ok(BudgetReply::Answer(_)) => panic!("a refused question got a budget answer"),
        Ok(BudgetReply::Removed) => panic!("a payer refusal was treated as owner removal"),
        Ok(BudgetReply::Unavailable) => panic!("a payer refusal was treated as owner outage"),
    }
}

#[tokio::test]
async fn lock_before_initial_callback_refuses_without_discovering_budget() {
    let rig = Rig::running([original(), changed(), original()], None).await;
    let store = MemoryBackend::default();
    let mut session = create(&store, &rig.identity).await;
    let (mut writer, mut link) = ActorWriter::new(&session, None);
    let mut writer = placed(&mut writer);
    // The local run writer has seen the initial binding but not the actor's subsequent lock.
    let _unused = linked(
        drive(&mut session, &mut link, rig.decide(&mut writer))
            .await
            .unwrap(),
    );
    rig.publish_lock(&mut session, &mut link).await;
    let seq = session.next_seq();
    let outcome = drive(&mut session, &mut link, rig.decide(&mut writer))
        .await
        .unwrap();
    assert!(matches!(outcome, PayerDecision::Changed));
    assert_eq!(
        session.next_seq(),
        seq,
        "the refusal is not another lock write"
    );
    rig.finish(3, 0, 0, false).await;
}

async fn lock_before_socket_reply(
    at: BudgetSocketStep,
    owner: Option<&'static str>,
    refuse_open: bool,
) {
    let mut rig = Rig::new([original(), changed()], Some((at, 0)), owner, refuse_open).await;
    let gate = rig.gate.take().unwrap();
    let store = MemoryBackend::default();
    let mut session = create(&store, &rig.identity).await;
    let (mut writer, mut link) = ActorWriter::new(&session, None);
    let mut writer = placed(&mut writer);
    let permit = linked(
        drive(&mut session, &mut link, rig.decide(&mut writer))
            .await
            .unwrap(),
    );
    let mut question = Box::pin(rig.question(&writer, permit, Instant::now() + WINDOW));
    let release = reach_gate(gate, question.as_mut()).await;
    rig.publish_lock(&mut session, &mut link).await;
    release.send(()).unwrap();
    refused(drive(&mut session, &mut link, question).await, CHANGED);
    rig.finish(2, 1, 0, false).await;
}

#[tokio::test]
async fn lock_during_discovery_refuses_running_removed_and_unavailable_owners() {
    for owner in [Some("running"), None, Some("stopped")] {
        lock_before_socket_reply(BudgetSocketStep::Discover, owner, false).await;
    }
}

#[tokio::test]
async fn lock_during_route_open_refuses_both_opened_and_failed_routes() {
    for refuse_open in [false, true] {
        lock_before_socket_reply(BudgetSocketStep::Open, Some("running"), refuse_open).await;
    }
}

#[tokio::test]
async fn lock_in_priced_fallback_refuses_the_reused_candidate() {
    let mut rig = Rig::new(
        [original(), changed()],
        Some((BudgetSocketStep::Discover, 1)),
        Some("running"),
        false,
    )
    .await;
    let gate = rig.gate.take().unwrap();
    let store = MemoryBackend::default();
    let mut session = create(&store, &rig.identity).await;
    let (mut writer, mut link) = ActorWriter::new(&session, None);
    let mut writer = placed(&mut writer);
    let permit = linked(
        drive(&mut session, &mut link, rig.decide(&mut writer))
            .await
            .unwrap(),
    );
    let mut step = CheckedStep {
        run_id: RUN,
        step: 2,
        request: priced("original-id", 44),
        unpriced: true,
    };
    let mut question = Box::pin(rig.budget.checked_step(
        permit,
        writer.payer_confirmation(),
        &mut step,
        CheckedQuestion::Dispatch,
        Instant::now() + WINDOW,
    ));

    // The unsupported unpriced form must finish its own confirmation before priced discovery.
    let request = confirmation_request(&mut link, question.as_mut()).await;
    let release = tokio::join!(
        link.serve(&mut session, request),
        reach_gate(gate, question.as_mut()),
    )
    .1;
    assert!(exchanges_on_socket(&rig.exchanges).is_empty());
    rig.publish_lock(&mut session, &mut link).await;
    release.send(()).unwrap();
    refused(drive(&mut session, &mut link, question).await, CHANGED);
    assert_eq!(step.request.request_id, "original-id");
    assert!(step.unpriced, "no successful priced fallback was recorded");
    rig.finish(2, 2, 0, false).await;
}

#[tokio::test]
async fn unchanged_payer_sends_one_verdict() {
    let rig = Rig::running([original()], None).await;
    let store = MemoryBackend::default();
    let mut session = create(&store, &rig.identity).await;
    let (mut writer, mut link) = ActorWriter::new(&session, None);
    let mut writer = placed(&mut writer);
    let permit = linked(
        drive(&mut session, &mut link, rig.decide(&mut writer))
            .await
            .unwrap(),
    );
    let question = rig.question(&writer, permit, Instant::now() + WINDOW);
    assert_eq!(hold(drive(&mut session, &mut link, question).await), HOLD);
    rig.finish(1, 1, 1, false).await;
}

async fn actor_answer_keeps_the_lock_queued(cancel: bool) {
    let mut rig = Rig::running(
        [original(), changed(), original()],
        (!cancel).then_some(BudgetSocketStep::Verdict),
    )
    .await;
    let gate = rig.gate.take();
    let store = MemoryBackend::default();
    let mut session = create(&store, &rig.identity).await;
    let (mut writer, mut link) = ActorWriter::new(&session, None);
    let mut writer = placed(&mut writer);
    let permit = linked(
        drive(&mut session, &mut link, rig.decide(&mut writer))
            .await
            .unwrap(),
    );
    let mut question = Box::pin(rig.question(&writer, permit, Instant::now() + WINDOW));
    let request = confirmation_request(&mut link, question.as_mut()).await;
    {
        let (enqueue, received) = oneshot::channel();
        let mut actor = std::pin::pin!(async {
            link.serve(&mut session, request).await;
            received.await.unwrap();
            rig.publish_lock(&mut session, &mut link).await;
        });
        // The real store reads its snapshot synchronously. Pending here means RunLink has
        // already answered the client and is waiting for its confirmation guard to drop.
        assert!(poll!(actor.as_mut()).is_pending());
        enqueue.send(()).unwrap();
        assert!(poll!(actor.as_mut()).is_pending());
        assert_eq!(
            rig.describes.count(),
            1,
            "the actor cannot start the queued lock"
        );
        assert!(exchanges_on_socket(&rig.exchanges).is_empty());

        if let Some(gate) = gate {
            // Advance the client only through the handoff. The socket withholds its answer,
            // so serving the queued lock here also rules out holding the actor for that answer.
            assert!(poll!(question.as_mut()).is_pending());
            wait_for("queued billing lock after handoff", actor, || {
                "confirmation still held".into()
            })
            .await;
            let release = reach_gate(gate, question.as_mut()).await;
            assert_eq!(exchanges_on_socket(&rig.exchanges).len(), 1);
            release.send(()).unwrap();
            assert_eq!(
                hold(question.await),
                HOLD,
                "keep the exact hold ID from the sent question"
            );
        } else {
            drop(question);
            wait_for("queued billing lock after cancellation", actor, || {
                "confirmation still held".into()
            })
            .await;
        }
    }
    let seq = session.next_seq();
    assert!(matches!(
        drive(&mut session, &mut link, rig.decide(&mut writer))
            .await
            .unwrap(),
        PayerDecision::Changed
    ));
    assert_eq!(session.next_seq(), seq);
    rig.finish(3, 1, usize::from(!cancel), false).await;
}

#[tokio::test]
async fn actor_answer_holds_the_lock_until_the_client_hands_off() {
    actor_answer_keeps_the_lock_queued(false).await;
}

#[tokio::test]
async fn dropping_unpolled_client_releases_the_actor_without_submission() {
    actor_answer_keeps_the_lock_queued(true).await;
}

#[tokio::test]
async fn lock_after_socket_receipt_cannot_issue_a_second_question() {
    let mut rig = Rig::running(
        [original(), changed(), original()],
        Some(BudgetSocketStep::Verdict),
    )
    .await;
    let gate = rig.gate.take().unwrap();
    let store = MemoryBackend::default();
    let mut session = create(&store, &rig.identity).await;
    let (mut writer, mut link) = ActorWriter::new(&session, None);
    let mut writer = placed(&mut writer);
    let permit = linked(
        drive(&mut session, &mut link, rig.decide(&mut writer))
            .await
            .unwrap(),
    );
    let mut question = Box::pin(rig.question(&writer, permit, Instant::now() + WINDOW));
    let request = confirmation_request(&mut link, question.as_mut()).await;
    let release = tokio::join!(
        link.serve(&mut session, request),
        reach_gate(gate, question.as_mut())
    )
    .1;
    assert_eq!(exchanges_on_socket(&rig.exchanges).len(), 1);
    rig.publish_lock(&mut session, &mut link).await;
    release.send(()).unwrap();
    assert_eq!(hold(question.await), HOLD);
    assert!(matches!(
        drive(&mut session, &mut link, rig.decide(&mut writer))
            .await
            .unwrap(),
        PayerDecision::Changed
    ));
    rig.finish(3, 1, 1, false).await;
}

/// Keep Tokio from auto-advancing while a gated socket or the actor has not replied. Only the
/// test's explicit advances move the clock, so even a short bind stays fresh before its gate.
struct ManualClock(JoinHandle<()>);

impl ManualClock {
    fn pause() -> Self {
        tokio::time::pause();
        Self(tokio::spawn(async {
            let started = std::time::Instant::now();
            while started.elapsed() < broca_test_support::EVENT_HANG_GUARD {
                tokio::task::yield_now().await;
            }
        }))
    }
}

impl Drop for ManualClock {
    fn drop(&mut self) {
        self.0.abort();
        tokio::time::resume();
    }
}

#[derive(Clone, Copy)]
enum Lifetime {
    Describe,
    Bind,
}

impl Lifetime {
    fn describe_count(self) -> usize {
        usize::from(matches!(self, Self::Describe))
    }

    fn stamps(self) -> Option<ScopeStamp> {
        match self {
            Self::Describe => Some(original()),
            Self::Bind => None,
        }
    }

    async fn permit(
        self,
        rig: &Rig,
        session: &mut Store<'_>,
        link: &mut RunLink,
        writer: &mut impl Writer,
    ) -> PayerPermit {
        let now = Instant::now();
        let decision = match self {
            Self::Describe => {
                drive(
                    session,
                    link,
                    observe(writer, rig.describes.as_ref(), &rig.scope, now + SHORT),
                )
                .await
            }
            Self::Bind => {
                let mut stamp = original();
                let expires_at = SystemTime::now().duration_since(UNIX_EPOCH).unwrap() + SHORT;
                stamp.expires_at_ms = Some(expires_at.as_millis().try_into().unwrap());
                let observation =
                    observe_owner_bind_payer(&rig.scope, Some(&stamp), true, now + WINDOW);
                drive(
                    session,
                    link,
                    decide_payer(writer, &rig.scope, Some(observation)),
                )
                .await
            }
        };
        let permit = linked(decision.unwrap());
        assert!(permit.deadline() > now);
        assert!(
            permit.deadline() <= now + SHORT,
            "the permit must carry the shorter lifetime"
        );
        permit
    }
}

async fn pass(deadline: Instant) {
    assert!(
        Instant::now() < deadline,
        "the permit must still be fresh at the gate"
    );
    tokio::time::advance(deadline - Instant::now() + Duration::from_millis(1)).await;
}

async fn expire_at_socket_gate(lifetime: Lifetime, at: BudgetSocketStep) {
    let mut rig = Rig::running(lifetime.stamps(), Some(at)).await;
    let gate = rig.gate.take().unwrap();
    let clock = ManualClock::pause();
    let store = MemoryBackend::default();
    let mut session = create(&store, &rig.identity).await;
    let (mut writer, mut link) = ActorWriter::new(&session, None);
    let mut writer = placed(&mut writer);
    let permit = lifetime
        .permit(&rig, &mut session, &mut link, &mut writer)
        .await;
    let expires = permit.deadline();
    let mut question = Box::pin(rig.question(&writer, permit, Instant::now() + WINDOW));
    let release = reach_gate(gate, question.as_mut()).await;
    pass(expires).await;
    // Let the question expire with the socket still gated, then let its late reply arrive.
    refused(
        drive(&mut session, &mut link, question).await,
        CheckedNonpayment::Expired,
    );
    release.send(()).unwrap();
    drop(clock);
    rig.finish(lifetime.describe_count(), 1, 0, false).await;
}

#[tokio::test]
async fn describe_and_bind_expiry_during_owner_discovery_send_nothing() {
    for lifetime in [Lifetime::Describe, Lifetime::Bind] {
        expire_at_socket_gate(lifetime, BudgetSocketStep::Discover).await;
    }
}

#[tokio::test]
async fn describe_and_bind_expiry_during_route_open_send_nothing() {
    for lifetime in [Lifetime::Describe, Lifetime::Bind] {
        expire_at_socket_gate(lifetime, BudgetSocketStep::Open).await;
    }
}

#[tokio::test]
async fn describe_and_bind_expiry_after_actor_answers_send_nothing() {
    for lifetime in [Lifetime::Describe, Lifetime::Bind] {
        let rig = Rig::running(lifetime.stamps(), None).await;
        let clock = ManualClock::pause();
        let store = MemoryBackend::default();
        let mut session = create(&store, &rig.identity).await;
        let (mut writer, mut link) = ActorWriter::new(&session, None);
        let mut writer = placed(&mut writer);
        let permit = lifetime
            .permit(&rig, &mut session, &mut link, &mut writer)
            .await;
        let expires = permit.deadline();
        let mut question = Box::pin(rig.question(&writer, permit, Instant::now() + WINDOW));
        let request = confirmation_request(&mut link, question.as_mut()).await;
        let mut answer = Box::pin(link.serve(&mut session, request));
        assert!(poll!(answer.as_mut()).is_pending());
        pass(expires).await;
        refused(question.await, CheckedNonpayment::Expired);
        assert!(
            poll!(answer.as_mut()).is_ready(),
            "the expired question must release the actor"
        );
        drop(answer);
        assert!(!session
            .operations
            .owner
            .billing_binding()
            .unwrap()
            .changed());
        drop(clock);
        rig.finish(lifetime.describe_count(), 1, 0, false).await;
    }
}

#[tokio::test]
async fn answer_after_submission_deadline_is_unanswered_and_not_retried() {
    let mut rig = Rig::running([original()], Some(BudgetSocketStep::Verdict)).await;
    let gate = rig.gate.take().unwrap();
    let clock = ManualClock::pause();
    let store = MemoryBackend::default();
    let mut session = create(&store, &rig.identity).await;
    let (mut writer, mut link) = ActorWriter::new(&session, None);
    let mut writer = placed(&mut writer);
    // Both deadlines must precede the transport's own reply timeout to distinguish them.
    let short = CHECK_BOUND / 4;
    let permit = linked(
        drive(
            &mut session,
            &mut link,
            observe(
                &mut writer,
                rig.describes.as_ref(),
                &rig.scope,
                Instant::now() + short,
            ),
        )
        .await
        .unwrap(),
    );
    let expires = permit.deadline();
    let operation = expires + short;
    let mut question = Box::pin(rig.question(&writer, permit, operation));
    let request = confirmation_request(&mut link, question.as_mut()).await;
    let release = tokio::join!(
        link.serve(&mut session, request),
        reach_gate(gate, question.as_mut())
    )
    .1;
    assert_eq!(exchanges_on_socket(&rig.exchanges).len(), 1);
    pass(expires).await;
    assert!(
        poll!(question.as_mut()).is_pending(),
        "a submitted question keeps the operation deadline"
    );
    pass(operation).await;
    assert!(matches!(question.await, Ok(BudgetReply::Unavailable)));
    release.send(()).unwrap();
    drop(clock);
    rig.finish(1, 1, 1, true).await;
}

#[tokio::test]
async fn poisoned_writer_at_final_comparison_does_not_send() {
    let mut rig = Rig::running([original()], Some(BudgetSocketStep::Open)).await;
    let gate = rig.gate.take().unwrap();
    let store = MemoryBackend::default();
    let mut session = create(&store, &rig.identity).await;
    let (mut writer, mut link) = ActorWriter::new(&session, None);
    let mut writer = placed(&mut writer);
    let permit = linked(
        drive(&mut session, &mut link, rig.decide(&mut writer))
            .await
            .unwrap(),
    );
    let mut question = Box::pin(rig.question(&writer, permit, Instant::now() + WINDOW));
    let release = reach_gate(gate, question.as_mut()).await;
    store.fail_once(0);
    assert!(matches!(
        session.append(&[start(&rig.scope)], true).await,
        Err(SessionError::Backend(BackendError::Io(_)))
    ));
    assert!(session.poisoned());
    assert!(!session
        .operations
        .owner
        .billing_binding()
        .unwrap()
        .changed());
    release.send(()).unwrap();
    refused(
        drive(&mut session, &mut link, question).await,
        CheckedNonpayment::Confirmation(ConfirmationRefusal::Poisoned),
    );
    rig.finish(1, 1, 0, false).await;
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn failed_binding_barrier_does_not_issue_a_permit_or_send() {
    use broca_session_store::backend::{before_next_log_sync_for_test, LocalBackend};

    let rig = Rig::running([original()], None).await;
    let dir = rig.root.join("session-store");
    let store = LocalBackend::for_state_root(&dir, &rig.root);
    let mut session = Session::create(&store, addr(), triple(&rig.identity), &key(), false)
        .await
        .unwrap();
    let (mut writer, mut link) = ActorWriter::new(&session, None);
    before_next_log_sync_for_test(dir, || {
        Err(std::io::Error::other("fixture failed the binding barrier"))
    });
    let result = drive(
        &mut session,
        &mut link,
        rig.decide(&mut placed(&mut writer)),
    )
    .await;
    let Err(error) = result else {
        panic!("a failed binding barrier must refuse the decision");
    };
    assert!(
        matches!(&error, SessionError::Backend(BackendError::Io(cause)) if cause.to_string() == "fixture failed the binding barrier"),
        "unexpected storage error: {error:?}"
    );
    assert!(session.poisoned());
    drop(session);
    drop(store);
    rig.finish(1, 0, 0, false).await;
}
