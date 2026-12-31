use std::future::{pending, Future};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::Duration;

use broca_core::payer_observation::PayerObservationKind;
use broca_session_store::backend::{MemoryBackend, SessionBackend};
use broca_session_store::keys::Cipher;
use broca_session_store::record::{BillingBinding, Record};
use broca_session_store::session::Session;
use broca_test_support::EVENT_HANG_GUARD;
use cortexkit_role_llm_runner::BillingOwner;
use futures::poll;

use super::*;
use crate::session_payer::tests::{
    a, as_observed, b, create, end, payer, raw, reopen, scope, start, triple,
};

mod decisions;
mod failures;

const RUN: &str = "payer-lane-fixture";
const WINDOW: Duration = Duration::from_secs(30);

async fn bound<B: SessionBackend>(session: &mut Session<B>, owner: BillingOwner) {
    let binding =
        BillingBinding::initial(owner.billed_to_parent, owner.agent_id, owner.project_id, 0)
            .unwrap();
    session
        .append(&[Record::BillingBinding(binding)], true)
        .await
        .unwrap();
}

async fn session(store: &MemoryBackend) -> Session<&MemoryBackend> {
    let mut session = create(store, Cipher::None).await;
    bound(&mut session, a()).await;
    session
        .append(&[start(RUN, Some(raw(&scope(1))), false)], true)
        .await
        .unwrap();
    session
}

fn live(epoch: u64, payer: BillingOwner) -> PayerObservationKind {
    PayerObservationKind::Live {
        epoch,
        payer: as_observed(payer),
    }
}

struct Answer(Mutex<Option<PayerObservationKind>>);

impl Answer {
    fn new(kind: PayerObservationKind) -> Self {
        Self(Mutex::new(Some(kind)))
    }
}

impl PayerObservationSource for Answer {
    async fn observe(&self, scope: &SessionScope, deadline: Instant) -> PayerObservation {
        let kind = self
            .0
            .lock()
            .unwrap()
            .take()
            .expect("only one lookup was expected");
        PayerObservation::from_service(scope.clone(), deadline, kind)
    }
}

async fn guarded<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(EVENT_HANG_GUARD, future)
        .await
        .expect("payer lane did not make progress")
}

async fn serve_one<W: Writer>(link: &mut RunLink, writer: &mut W) {
    let request = link.next().await.expect("run writer is alive");
    link.serve(writer, request).await;
}

async fn arm<W: Writer>(
    client: &mut ActorWriter,
    link: &mut RunLink,
    writer: &mut W,
) -> Result<(), SessionError> {
    let (result, ()) =
        guarded(async { tokio::join!(client.arm_payer_lane(), serve_one(link, writer)) }).await;
    result
}

fn handle(client: &ActorWriter) -> PayerHandle {
    client.payer_handle(triple(), scope(1), RUN.into()).unwrap()
}

async fn prepare<W: Writer>(
    handle: &PayerHandle,
    kind: PayerObservationKind,
    link: &mut RunLink,
    writer: &mut W,
) -> DecisionReply {
    let source = Answer::new(kind);
    let (answer, ()) = guarded(async {
        tokio::join!(
            handle.prepare(&source, Instant::now() + WINDOW),
            serve_one(link, writer)
        )
    })
    .await;
    answer
}

fn event() -> Record {
    Record::Event(broca_session_store::record::Event {
        name: "payer-lane-test".into(),
        run_id: None,
        body: None,
    })
}

async fn append_and_read<W: Writer>(client: &mut ActorWriter, link: &mut RunLink, writer: &mut W) {
    let seq = writer.next_seq();
    let ((), ()) = guarded(async {
        tokio::join!(
            async {
                assert_eq!(client.append(&[event()], true).await.unwrap(), seq);
                assert_eq!(client.writer_snapshot().await.unwrap().triple, triple());
            },
            async {
                serve_one(link, writer).await;
                serve_one(link, writer).await;
            }
        )
    })
    .await;
}

#[tokio::test]
async fn cancelled_arms_leave_ordinary_requests_and_allow_a_fresh_arm() {
    for serve_before_drop in [false, true] {
        let store = MemoryBackend::default();
        let mut session = session(&store).await;
        let (mut client, mut link) = ActorWriter::new(&session, None);
        assert!(client.payer.is_none() && link.payer.is_none());
        assert_eq!(client.requests.max_capacity(), 1);
        let mut arming = Box::pin(client.arm_payer_lane());
        assert!(poll!(arming.as_mut()).is_pending());
        if serve_before_drop {
            guarded(serve_one(&mut link, &mut session)).await;
            assert!(link.payer.is_some(), "reply is waiting to be taken");
        }
        drop(arming);
        if !serve_before_drop {
            guarded(serve_one(&mut link, &mut session)).await;
            assert!(
                link.payer.is_none(),
                "cancelled request never installed a lane"
            );
        }
        append_and_read(&mut client, &mut link, &mut session).await;
        arm(&mut client, &mut link, &mut session).await.unwrap();
        let first = handle(&client);
        assert!(matches!(
            client.arm_payer_lane().await,
            Err(SessionError::BillingBindingRefused(_))
        ));
        assert!(poll!(Box::pin(link.next()).as_mut()).is_pending());
        prepare(&first, live(1, a()), &mut link, &mut session)
            .await
            .unwrap()
            .claim()
            .unwrap();
    }
}

struct HeldAnswer<'a> {
    entered: &'a AtomicUsize,
    release: &'a Semaphore,
}

impl PayerObservationSource for HeldAnswer<'_> {
    async fn observe(&self, scope: &SessionScope, deadline: Instant) -> PayerObservation {
        self.entered.fetch_add(1, Ordering::SeqCst);
        self.release.acquire().await.unwrap().forget();
        PayerObservation::from_service(scope.clone(), deadline, live(1, b()))
    }
}

#[tokio::test]
async fn held_lookup_leaves_the_writer_free_and_writer_loss_revokes_claims() {
    let store = MemoryBackend::default();
    let mut session = session(&store).await;
    let (mut client, mut link) = ActorWriter::new(&session, None);
    arm(&mut client, &mut link, &mut session).await.unwrap();
    let handle = handle(&client);
    let claim = prepare(&handle, live(1, a()), &mut link, &mut session)
        .await
        .unwrap();
    let entered = AtomicUsize::new(0);
    let release = Semaphore::new(0);
    let source = HeldAnswer {
        entered: &entered,
        release: &release,
    };
    let mut first = Box::pin(handle.prepare(&source, Instant::now() + WINDOW));
    let mut waiter = Box::pin(handle.prepare(&source, Instant::now() + WINDOW));
    assert!(poll!(first.as_mut()).is_pending());
    assert!(poll!(waiter.as_mut()).is_pending());
    assert_eq!(entered.load(Ordering::SeqCst), 1);

    // Cancelling next while both channels are empty must not consume the next writer request.
    assert!(poll!(Box::pin(link.next()).as_mut()).is_pending());
    append_and_read(&mut client, &mut link, &mut session).await;
    let before = session.next_seq();
    drop(client);
    assert_eq!(claim.claim(), Err(PayerRefusal::LocalFailure));
    assert_eq!(
        guarded(waiter).await.unwrap_err(),
        PayerRefusal::LocalFailure
    );
    assert!(guarded(link.next()).await.is_none());
    release.add_permits(1);
    assert_eq!(
        guarded(first).await.unwrap_err(),
        PayerRefusal::LocalFailure
    );
    assert_eq!(session.next_seq(), before);
}

#[tokio::test]
async fn accepted_decision_is_delivered_before_writer_loss() {
    let store = MemoryBackend::default();
    let mut session = session(&store).await;
    let (mut client, mut link) = ActorWriter::new(&session, None);
    arm(&mut client, &mut link, &mut session).await.unwrap();
    let handle = handle(&client);
    let source = Answer::new(live(1, b()));
    let mut change = Box::pin(handle.prepare(&source, Instant::now() + WINDOW));
    assert!(poll!(change.as_mut()).is_pending());
    drop(client);
    let before = session.next_seq();
    let request = guarded(link.next())
        .await
        .expect("already accepted decision");
    assert!(matches!(request, Request::PayerDecision(_)));
    link.serve(&mut session, request).await;
    assert_eq!(
        guarded(change).await.unwrap_err(),
        PayerRefusal::OwnerChanged
    );
    assert_eq!(session.next_seq(), before + 1);
    assert!(guarded(link.next()).await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn racing_a_submission_with_writer_loss_cannot_strand_it() {
    let store = Box::leak(Box::new(MemoryBackend::default()));
    let mut session = session(store).await;
    let (mut client, mut link) = ActorWriter::new(&session, None);
    arm(&mut client, &mut link, &mut session).await.unwrap();
    let handle = handle(&client);
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    struct RacingAnswer(Arc<tokio::sync::Barrier>);
    impl PayerObservationSource for RacingAnswer {
        async fn observe(&self, scope: &SessionScope, deadline: Instant) -> PayerObservation {
            self.0.wait().await;
            PayerObservation::from_service(scope.clone(), deadline, live(1, b()))
        }
    }
    let source = RacingAnswer(barrier.clone());
    let prep = tokio::spawn(async move { handle.prepare(&source, Instant::now() + WINDOW).await });
    guarded(barrier.wait()).await;
    drop(client);
    let mut served = 0;
    while let Some(request) = guarded(link.next()).await {
        assert!(matches!(request, Request::PayerDecision(_)));
        served += 1;
        link.serve(&mut session, request).await;
    }
    let result = guarded(prep).await.unwrap();
    match (served, result) {
        (0, Err(PayerRefusal::LocalFailure)) => assert!(!session
            .operations
            .owner
            .billing_binding()
            .unwrap()
            .changed()),
        (1, Err(PayerRefusal::OwnerChanged)) => assert!(session
            .operations
            .owner
            .billing_binding()
            .unwrap()
            .changed()),
        other => panic!("a submission was neither served nor refused: {other:?}"),
    }
}

#[tokio::test]
async fn actor_task_loss_ends_claims_while_the_writer_is_still_alive() {
    let store = Box::leak(Box::new(MemoryBackend::default()));
    let mut session = session(store).await;
    let (mut client, mut link) = ActorWriter::new(&session, None);
    let (served, ready) = oneshot::channel();
    let actor = tokio::spawn(async move {
        serve_one(&mut link, &mut session).await;
        serve_one(&mut link, &mut session).await;
        served.send(()).unwrap();
        pending::<()>().await;
        drop(link);
    });
    guarded(client.arm_payer_lane()).await.unwrap();
    let handle = handle(&client);
    let claim = guarded(handle.prepare(&Answer::new(live(1, a())), Instant::now() + WINDOW))
        .await
        .unwrap();
    guarded(ready).await.unwrap();
    actor.abort();
    assert!(guarded(actor).await.unwrap_err().is_cancelled());
    assert_eq!(claim.claim(), Err(PayerRefusal::LocalFailure));
    assert!(matches!(
        client.writer_snapshot().await,
        Err(SessionError::OwnerGone)
    ));
}
