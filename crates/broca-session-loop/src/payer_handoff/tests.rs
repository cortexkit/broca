use std::future::Future;
use std::sync::Mutex;

use broca_core::payer_observation::{ObservedPayer, PayerObservation, PayerObservationKind};
use broca_protocol::SessionScope;
use broca_session_store::backend::MemoryBackend;
use broca_session_store::keys::Cipher;
use broca_session_store::record::{BillingBinding, Record};
use broca_session_store::session::Session;
use broca_test_support::EVENT_HANG_GUARD;
use tokio::sync::Semaphore;

use super::*;
use crate::session_payer::tests::{as_observed, create, payer, raw, scope, start, triple};
use crate::shared::{ActorWriter, RunLink};
use crate::Writer;

mod deadline;
mod transport;

const RUN: &str = "payer-handoff-fixture";
const AGENT: &str = "handoff-fixture-private-agent";
const PROJECT: &str = "handoff-fixture-private-project";
const SCOPE: &str = "handoff-fixture-private-scope";
const CREDENTIAL: &str = "handoff-fixture-private-credential";
const STORAGE: &str = "handoff-fixture-private-storage-error";

fn session_scope() -> SessionScope {
    SessionScope {
        scope_ref: SCOPE.into(),
        ..scope(1)
    }
}

fn live(payer: ObservedPayer) -> PayerObservationKind {
    PayerObservationKind::Live { epoch: 1, payer }
}

fn same() -> PayerObservationKind {
    live(as_observed(payer(true, Some(AGENT), Some(PROJECT))))
}

fn changed() -> PayerObservationKind {
    live(as_observed(payer(
        true,
        Some("another-agent"),
        Some(PROJECT),
    )))
}

struct Source {
    answer: Mutex<Option<PayerObservationKind>>,
    deadline: Mutex<Option<Instant>>,
    release: Semaphore,
}

impl Source {
    fn new(answer: PayerObservationKind, ready: bool) -> Arc<Self> {
        Arc::new(Self {
            answer: Mutex::new(Some(answer)),
            deadline: Mutex::new(None),
            release: Semaphore::new(usize::from(ready)),
        })
    }

    fn deadline(&self) -> Option<Instant> {
        *self.deadline.lock().unwrap()
    }
}

impl PayerObservationSource for Source {
    async fn observe(&self, scope: &SessionScope, deadline: Instant) -> PayerObservation {
        assert_eq!(*scope, session_scope());
        assert!(self.deadline.lock().unwrap().replace(deadline).is_none());
        self.release.acquire().await.unwrap().forget();
        let answer = self.answer.lock().unwrap().take().unwrap();
        PayerObservation::from_service(scope.clone(), deadline, answer)
    }
}

async fn guarded<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(EVENT_HANG_GUARD, future)
        .await
        .expect("payer handoff did not make progress")
}

async fn serve_one<W: Writer>(link: &mut RunLink, writer: &mut W) {
    let request = link.next().await.expect("actor writer is alive");
    link.serve(writer, request).await;
}

async fn armed(store: &MemoryBackend) -> (Session<&MemoryBackend>, ActorWriter, RunLink) {
    let mut session = create(store, Cipher::None).await;
    let binding =
        BillingBinding::initial(true, Some(AGENT.into()), Some(PROJECT.into()), 0).unwrap();
    session
        .append(
            &[
                Record::BillingBinding(binding),
                start(RUN, Some(raw(&session_scope())), false),
            ],
            true,
        )
        .await
        .unwrap();
    let (mut client, mut link) = ActorWriter::new(&session, None);
    let (result, ()) = guarded(async {
        tokio::join!(client.arm_payer_lane(), serve_one(&mut link, &mut session))
    })
    .await;
    result.unwrap();
    (session, client, link)
}

fn handle(client: &ActorWriter) -> PayerHandle {
    client
        .payer_handle(triple(), session_scope(), RUN.into())
        .unwrap()
}

fn adapter(client: &ActorWriter, source: Arc<Source>) -> PayerHandoff<Source> {
    PayerHandoff::new(handle(client), source)
}

async fn prepared<W: Writer>(
    gate: &PayerHandoff<Source>,
    link: &mut RunLink,
    writer: &mut W,
) -> Result<Box<dyn HandoffClaim>, Box<ProviderError>> {
    let (result, ()) =
        guarded(async { tokio::join!(gate.prepare(), serve_one(link, writer)) }).await;
    result.map_err(Box::new)
}

fn refused<E>(result: Result<Box<dyn HandoffClaim>, E>) -> E {
    result.err().expect("send must be withheld")
}

fn assert_local(error: &ProviderError) {
    assert_eq!(error.class, ErrorClass::Transient);
    assert_eq!(error.provider_code, None);
    assert_eq!(
        error.message,
        "The payer check did not authorize this model send."
    );
}

fn locked(session: &Session<&MemoryBackend>) -> bool {
    session
        .operations
        .owner
        .billing_binding()
        .unwrap()
        .changed()
}
