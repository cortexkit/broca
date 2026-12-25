//! A queued send whose turn comes while its model list may not be used: what goes on while it
//! waits for the list, and what is left of it when it gets none. The list's answers are the
//! test's, and time is the injected test clock's.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::time::Duration;

use broca_core::{run::CatalogWithdrawn, RunError};
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::codec::Id128;
use cortexkit_role_llm_runner::errors::causes;
use serde_json::json;
use tokio::sync::{watch, Notify};

use super::saved_reset_wait_tests::{is_pending, started_and_ended, Fixture, Serving, START};
use super::tests::{deployment, idle, request, send, send_as, triple, ADDR};
use super::vault_wait_tests::until_out;
use super::*;
use crate::executor::SendListCheck;
use crate::send_list::DUE_TURN_LIST_LIMIT;
use crate::store_send_states::{SendStateChange, SendStateSink};

/// The model list, which a send may use or has to wait for.
struct List {
    usable: AtomicBool,
    /// How each wait for the list ends. `None` while the list is still being read.
    found: watch::Sender<Option<Result<(), RunError>>>,
    /// The time that each wait was given.
    waits: Mutex<Vec<Duration>>,
}

impl List {
    /// A list that `serving`'s sends may use.
    fn of(serving: &Serving) -> Arc<Self> {
        let list = Arc::new(Self {
            usable: true.into(),
            found: watch::channel(None).0,
            waits: Mutex::default(),
        });
        *serving.executor.list.lock().unwrap() = Some(list.clone());
        list
    }

    fn usable(&self, usable: bool) {
        self.usable.store(usable, Ordering::SeqCst);
    }

    fn found(&self, found: Result<(), RunError>) {
        self.found.send_replace(Some(found));
    }

    fn waits(&self) -> usize {
        self.waits.lock().unwrap().len()
    }

    async fn until_waits(&self, count: usize) {
        broca_test_support::wait_until("the list is waited for", || async {
            let waits = self.waits();
            (waits >= count).then_some(()).ok_or(format!("{waits}"))
        })
        .await;
        assert_eq!(self.waits(), count);
    }
}

#[async_trait::async_trait]
impl SendListCheck for List {
    fn permitted_for(&self) -> Option<Duration> {
        let usable = self.usable.load(Ordering::SeqCst);
        usable.then_some(Duration::from_secs(1))
    }

    fn list_id(&self) -> Option<String> {
        None
    }

    async fn may_admit(&self, left: Duration) -> Result<(), RunError> {
        self.waits.lock().unwrap().push(left);
        let mut found = self.found.subscribe();
        let answer = found.wait_for(Option::is_some).await.unwrap().clone();
        let answer = answer.unwrap();
        if answer.is_ok() {
            self.usable(true);
        }
        answer
    }
}

/// Lets the runs of `serving` answer from now on.
fn answer_every_run(gate: &Arc<Notify>) -> tokio::task::JoinHandle<()> {
    let gate = gate.clone();
    tokio::spawn(async move {
        loop {
            gate.notify_one();
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
}

/// r0 has run, with m1 and m2 queued behind it, and m1 waits for its list.
async fn m1_is_due(label: &str, answers: &[&str]) -> (Fixture, Serving, Arc<List>) {
    let fixture = Fixture::new(&format!("due-{label}"));
    let gate = Arc::new(Notify::new());
    let serving = fixture
        .serve(vec![], answers, Some(gate.clone()), false)
        .await;
    let list = List::of(&serving);
    let first = send(&serving.commands, "r0", "before").await;
    assert!(matches!(first, SendOutcome::Active { .. }), "{first:?}");
    is_pending(&serving.message("m1", "first").await, "m1");
    is_pending(&send(&serving.commands, "m2", "second").await, "m2");
    list.usable(false);
    answer_every_run(&gate);
    list.until_waits(1).await;
    (fixture, serving, list)
}

/// While the due send waits, the session answers. A send that comes then is let in by its own
/// check, waits behind the due one and starts nothing. The due send can be taken back, which starts
/// the next one, and the end of its wait starts nothing any more.
#[tokio::test]
async fn a_due_send_waits_for_its_list_in_the_queue() {
    let (_fixture, serving, list) = m1_is_due("queue", &["done", "two", "three"]).await;
    let left = list.waits.lock().unwrap()[0];
    let more = Duration::from_secs(1);
    assert!(
        left <= DUE_TURN_LIST_LIMIT && left + more > DUE_TURN_LIST_LIMIT,
        "{left:?}"
    );
    assert_eq!(serving.send_status("m1").await["state"], "pending");

    list.usable(true);
    is_pending(&send(&serving.commands, "m3", "third").await, "m3");
    serving.stays_asked(1).await;

    assert_eq!(serving.retract("m1").await, RetractOutcome::Retracted);
    serving.until_asked(3).await;
    list.found(Ok(()));
    serving.stays_asked(3).await;
    assert_eq!(serving.asked_runs(), ["r0", "m2", "m3"]);
    assert_eq!(list.waits(), 1);
    let (started, ended) = started_and_ended(&serving.close().await).await;
    assert_eq!(started, ["r0", "m2", "m3"]);
    assert_eq!(ended.len(), 1);
    assert!(ended[0].failure.is_none() && ended[0].ended.is_none());
}

/// Every run asked for from now on is admitted only once the returned notice comes.
fn hold_admissions(serving: &Serving) -> Arc<Notify> {
    let hold = Arc::new(Notify::new());
    *serving.executor.hold.lock().unwrap() = Some(hold.clone());
    hold
}

/// An interrupt runs first. The due send stays in the queue, and its list is asked for again when
/// its turn comes back.
#[tokio::test]
async fn an_interrupt_goes_ahead_of_a_due_send_that_waits_for_its_list() {
    let (_fixture, serving, list) =
        m1_is_due("interrupt", &["done", "now done", "one", "two"]).await;
    let hold = hold_admissions(&serving);
    list.usable(true);
    let interrupt = send_as(
        &serving.commands,
        "now",
        request("now"),
        crate::session_cmd::SendKey::Minted,
        broca_protocol::Delivery::Interrupt,
    );
    is_pending(&interrupt.await, "now");
    until_out(&serving, 2).await;
    list.usable(false);
    *serving.executor.hold.lock().unwrap() = None;
    hold.notify_one();
    list.until_waits(2).await;
    assert_eq!(serving.send_status("m1").await["state"], "pending");
    list.found(Ok(()));
    serving.until_asked(4).await;
    assert_eq!(serving.asked_runs(), ["r0", "now", "m1", "m2"]);
    let (started, ended) = started_and_ended(&serving.close().await).await;
    assert_eq!(started, ["r0", "now", "m1", "m2"]);
    assert!(ended.is_empty());
}

/// While the due send's run is being admitted, the session is read and the send is taken back. Its
/// run never starts, though it was admitted, and the next one does. A send that comes meanwhile is
/// answered once the start is decided.
#[tokio::test]
async fn a_due_send_is_taken_back_while_its_run_is_admitted() {
    let (_fixture, serving, list) = m1_is_due("admitted", &["done", "two", "three"]).await;
    let hold = hold_admissions(&serving);
    list.found(Ok(()));
    until_out(&serving, 2).await;
    assert_eq!(serving.send_status("m1").await["state"], "pending");
    assert_eq!(serving.retract("m1").await, RetractOutcome::Retracted);
    assert_eq!(serving.retract("m1").await, RetractOutcome::NotPending);

    *serving.executor.hold.lock().unwrap() = None;
    let mut later = Box::pin(send(&serving.commands, "m3", "third"));
    let answered = tokio::time::timeout(Duration::from_millis(100), &mut later);
    assert!(answered.await.is_err());
    hold.notify_one();
    is_pending(&later.await, "m3");
    serving.until_asked(4).await;
    assert_eq!(serving.asked_runs(), ["r0", "m1", "m2", "m3"]);
    let (started, ended) = started_and_ended(&serving.close().await).await;
    assert_eq!(started, ["r0", "m2", "m3"]);
    assert_eq!(ended.len(), 1);
    assert!(ended[0].failure.is_none() && ended[0].ended.is_none());
}

/// No list is to be had for now, which isn't the same as a list that was withdrawn. The send waits
/// as it does for any helper of a run that is away, one send at a time, and no run is asked for.
/// It runs once there is a list, or ends after ten minutes with the refusal that a new send gets,
/// in a record without `ended`.
#[tokio::test]
async fn a_due_send_without_a_list_waits_as_for_any_missing_helper() {
    let missing = || Err(RunError::Transient("no model list".into()));
    for comes_back in [true, false] {
        let (fixture, serving, list) =
            m1_is_due(&format!("missing-{comes_back}"), &["done", "one", "two"]).await;
        list.found(missing());
        let mut now = START;
        let mut tried = 1;
        for delay in [2, 4, 8, 16, 32].into_iter().chain([60; 8]) {
            // The actor has taken the last answer once it serves this.
            idle(&serving.commands).await;
            assert_eq!(serving.send_status("m1").await["state"], "pending");
            fixture.time(now + delay * 1_000 - 1);
            serving.stays_asked(1).await;
            assert_eq!(list.waits(), tried);
            if comes_back && tried == 3 {
                list.found(Ok(()));
            }
            now += delay * 1_000;
            fixture.time(now);
            tried += 1;
            list.until_waits(tried).await;
            if comes_back && tried == 4 {
                break;
            }
        }
        if comes_back {
            serving.until_asked(3).await;
            let (started, ended) = started_and_ended(&serving.close().await).await;
            assert_eq!(started, ["r0", "m1", "m2"]);
            assert!(ended.is_empty());
            continue;
        }
        fixture.time(now + 60_000);
        // The last try of the first send, and the first one of the next.
        list.until_waits(tried + 2).await;
        serving.stays_asked(1).await;
        assert_eq!(serving.send_status("m1").await["state"], "finished");
        let session = serving.close().await;
        assert_eq!(session.operations().queue.len(), 1, "the next send waits");
        let (started, ended) = started_and_ended(&session).await;
        assert_eq!(started, ["r0"]);
        let [end] = &ended[..] else {
            panic!("{ended:?}");
        };
        assert_eq!(end.submission_id, "sub-m1");
        assert!(end.ended.is_none());
        let error = &end.failure.as_ref().unwrap()["error"];
        assert_eq!(error["provider_code"], "transient");
        assert_eq!(error["class"], "transient");
        assert!(error.get("cause").is_none(), "{error}");
    }
}

/// The states that a module which sent `s1` is told of.
#[derive(Default)]
struct Told(Mutex<Vec<&'static str>>);

impl SendStateSink for Told {
    fn durable(&self, _: &BindIdentity, changes: Vec<SendStateChange>) {
        let mut told = self.0.lock().unwrap();
        let of_s1 = changes
            .into_iter()
            .filter(|change| change.notice.send_id == "s1");
        told.extend(of_s1.map(|change| change.notice.state));
    }
}

/// A send of the module `mod` under the key `id`.
async fn module_sends(serving: &Serving, id: &str) -> SendOutcome {
    let mut request = request(id);
    request.principal = Some(broca_protocol::BindPrincipal::Reserved {
        module_id: "mod".into(),
    });
    let key = crate::session_cmd::SendKey::SendId(id.into());
    let delivery = broca_protocol::Delivery::Queue;
    send_as(&serving.commands, id, request, key, delivery).await
}

/// The open log of the session on `backend`, with its bytes.
async fn open_log(backend: &MemoryBackend) -> (Id128, Vec<u8>) {
    let addr = SessionAddr(ADDR.into());
    let (triple, deployment) = (triple(), deployment());
    let view = Session::view(backend, addr.clone(), &triple, &deployment);
    let (log, end) = view.await.unwrap().open_log();
    let bytes = backend.read_log(&addr, &log, 0..end).await.unwrap();
    (log, bytes)
}

/// What the session on `backend` holds: the queued sends, and the retractions.
async fn queue_and_ends(backend: &MemoryBackend) -> (usize, Vec<Retraction>) {
    let addr = SessionAddr(ADDR.into());
    let (triple, deployment) = (triple(), deployment());
    let session = Session::load(backend, addr, &triple, &deployment);
    let session = session.await.unwrap();
    let records = session.open_log_records().await.unwrap();
    let ends = records.into_iter().filter_map(|(_, record)| match record {
        Record::Retraction(retraction) => Some(retraction),
        Record::SendEnded(_) => panic!("{record:?}"),
        _ => None,
    });
    (session.operations().queue.len(), ends.collect())
}

/// The list can't be used, so the due send ends undelivered at once. One record says so with the
/// reason and the error: a crash anywhere before its last byte leaves the send in the queue, where
/// it runs once the list may be used, and after it the send is over and never runs.
#[tokio::test]
async fn one_record_ends_a_due_send_whose_list_may_not_be_used() {
    for cause in [
        None,
        Some(causes::MODEL_LIST_REFRESH_FAILED),
        Some(causes::TRUST_RECORD_UNREADABLE),
    ] {
        let fixture = Fixture::new(&format!("due-ends-{}", cause.unwrap_or("withdrawn")));
        let gate = Arc::new(Notify::new());
        let (executor, actor) = fixture
            .actor(vec![], &["done"], Some(gate.clone()), false)
            .await;
        let told = Arc::<Told>::default();
        let actor = actor.with_send_states(told.clone());
        let (sender, receiver) = mpsc::unbounded_channel();
        let serving = Serving {
            executor,
            commands: super::tests::Commands::over(sender, fixture.backend),
            served: tokio::spawn(actor.serve(receiver)),
        };
        let list = List::of(&serving);
        let first = module_sends(&serving, "r0").await;
        assert!(matches!(first, SendOutcome::Active { .. }), "{first:?}");
        is_pending(&module_sends(&serving, "s1").await, "s1");
        list.usable(false);
        gate.notify_one();
        list.until_waits(1).await;
        let (_, before) = open_log(fixture.backend).await;

        list.found(Err(RunError::CatalogWithdrawn(CatalogWithdrawn {
            cause: cause.map(str::to_owned),
        })));
        broca_test_support::wait_until("the due send has ended", || async {
            let told = told.0.lock().unwrap().clone();
            (told.len() == 2).then_some(()).ok_or(format!("{told:?}"))
        })
        .await;
        assert_eq!(*told.0.lock().unwrap(), ["pending", "not_delivered"]);
        let replayed = module_sends(&serving, "s1").await;
        assert!(
            matches!(
                &replayed,
                SendOutcome::SendEnded { submission_id, reason }
                    if submission_id.0 == "sub-s1"
                        && *reason == broca_records::record::SendEndReason::CatalogWithdrawn
            ),
            "{replayed:?}"
        );
        // Neither time nor a usable list brings it back.
        list.found(Ok(()));
        list.usable(true);
        fixture.time(START + 60 * 60_000);
        serving.stays_asked(1).await;
        assert_eq!(list.waits(), 1);
        drop(serving.close().await);

        let (log, after) = open_log(fixture.backend).await;
        assert!(after.starts_with(&before) && after.len() > before.len());
        let cut_to = |len: usize| {
            let cut = fixture.backend.snapshot();
            cut.set_log(&SessionAddr(ADDR.into()), &log, after[..len].to_vec());
            cut
        };
        for len in before.len()..after.len() {
            let (queued, ends) = queue_and_ends(&cut_to(len)).await;
            assert_eq!(queued, 1, "{len}");
            assert!(ends.is_empty(), "{len}: {ends:?}");
        }
        let (queued, ends) = queue_and_ends(&cut_to(after.len())).await;
        assert_eq!(queued, 0);
        let [end] = &ends[..] else {
            panic!("{ends:?}");
        };
        assert_eq!(end.submission_id, "sub-s1");
        let ended = end.ended.as_ref().unwrap();
        assert_eq!(ended.reason, json!({"kind": "catalog_withdrawn"}));
        assert_eq!(ended.at_ms, START);
        let failure = end.failure.as_ref().unwrap();
        assert_eq!(failure["run_id"], "s1");
        assert_eq!(failure["error"]["provider_code"], "catalog_withdrawn");
        let stored = failure["error"]
            .get("cause")
            .and_then(|cause| cause.as_str());
        assert_eq!(stored, cause);

        // The crash just before the record's last byte, and a list that may be used after it.
        let fixture = Fixture {
            backend: Box::leak(Box::new(cut_to(after.len() - 1))),
            root: fixture.root,
            clock: fixture.clock,
            parts: fixture.parts,
        };
        let serving = fixture.serve(vec![], &["again"], None, true).await;
        serving.until_asked(1).await;
        let (started, ended) = started_and_ended(&serving.close().await).await;
        assert_eq!(started, ["r0", "s1"]);
        assert!(ended.is_empty());
    }
}
