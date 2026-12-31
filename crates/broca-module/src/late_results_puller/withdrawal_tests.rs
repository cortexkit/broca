//! A withdrawal that is owed stays owed, whatever can't be read for the moment and whatever happens
//! to the chat meanwhile.

use super::*;
use crate::held_slots::HeldWithdrawal;
use crate::held_withdrawals::HeldWithdrawals;
use broca_records::session_storage::StorageClass;

const CALL: &str = "lineage:4";

/// A cancelled chat with one held call, and what withdraws that call.
struct Owed {
    bind: BindIdentity,
    root: std::path::PathBuf,
    runtime: Arc<crate::store_open::StoreRuntime>,
    store: Arc<LateResultsStore>,
}

impl Owed {
    async fn new(name: &str, change: impl FnOnce(&mut Vec<Record>)) -> Self {
        let bind = session(name);
        let mut records = held_records(CALL, "tools");
        cancelled_held(&mut records, &["a"]);
        change(&mut records);
        let (root, runtime) = withdrawal_root(name, &bind, &records).await;
        let store = Arc::new(review_store(&root));
        let call = registration(CALL, "tools", &bind);
        store.register_calls(&[call]).unwrap();
        Self {
            bind,
            root,
            runtime,
            store,
        }
    }

    fn withdrawals(
        &self,
        route: Arc<dyn crate::held_withdrawals::WithdrawTransport>,
    ) -> Arc<HeldWithdrawals> {
        withdrawals(self.store.clone(), &self.runtime, route, Default::default())
    }

    /// Deletes the chat as retention does: its held calls are withdrawn first, with the identity
    /// its plan names.
    async fn delete(&self, service: &HeldWithdrawals, session_identity: bool) {
        use crate::retention::{HeldAtDeletion, WithdrawBeforeDelete};
        let held = HeldAtDeletion {
            module: "tools".into(),
            call_key: CALL.into(),
            session_identity,
        };
        service.withdraw_before_delete(vec![held]).await;
        let sessions = StorageClass::Ordinary.store_root(&self.root);
        let head = sessions
            .join("heads")
            .join(broca_core::session_addr(&self.bind));
        std::fs::remove_dir_all(head).unwrap();
        assert!(!self.runtime.holds(&self.bind).unwrap());
    }

    fn state(&self) -> Option<(String, u32)> {
        self.store.withdrawal_state("tools", CALL).unwrap()
    }
}

/// A start after a crash finds the cancelled run ended, but can't read the run's frozen plan, which
/// says how to name the chat to the provider. The next sweep that can read it asks the provider.
#[tokio::test]
async fn a_withdrawal_stays_owed_while_its_plan_cannot_be_read() {
    use broca_session_loop::parts::{MemoryParts, Parts};
    use broca_session_store::{backend::SessionAddr, record::PartKind};

    let tools = json!([]);
    let part = MemoryParts::default().put(PartKind::Tools, &tools).unwrap();
    let owed = Owed::new("withdraw-plan-unreadable", |records| {
        let Record::RunStart(start) = &mut records[0] else {
            panic!("expected a run start");
        };
        start.setup.push(part.clone());
    })
    .await;
    let route = Arc::new(FlakyWithdrawalRoute::default());
    // The provider answers at once.
    route.seen.lock().unwrap().push(("before".into(), false));
    let service = owed.withdrawals(route.clone());

    let error = service.recover().await.unwrap_err();
    assert!(error.contains("withdrawal plan is unreadable"), "{error}");
    assert_eq!(route.seen.lock().unwrap().len(), 1);
    assert_eq!(owed.state(), Some(("watching".into(), 0)));

    let class = StorageClass::Ordinary;
    let session = Session::load(
        owed.runtime.class_backend(class),
        SessionAddr(broca_core::session_addr(&owed.bind)),
        &crate::store_open::triple(&owed.bind),
        owed.runtime.deployment(),
    )
    .await
    .unwrap();
    let mut parts = owed
        .runtime
        .parts_for(class, session.head().cipher())
        .clone();
    drop(session);
    assert_eq!(parts.put(PartKind::Tools, &tools).unwrap(), part);

    service.recover().await.unwrap();
    assert_eq!(route.seen.lock().unwrap()[1..], [(CALL.to_owned(), false)]);
    assert_eq!(owed.state(), Some(("done".into(), 1)));
}

/// A person stops a chat and deletes it while its provider, which couldn't be reached at first, is
/// about to be asked again.
#[tokio::test(start_paused = true)]
async fn a_retry_still_asks_the_provider_after_its_chat_was_deleted() {
    let owed = Owed::new("withdraw-deleted-in-delay", |_| {}).await;
    let route = Arc::new(FlakyWithdrawalRoute::default());
    let service = owed.withdrawals(route.clone());
    service.withdraw(&held_reply(CALL)).await.unwrap();
    assert_eq!(owed.state(), Some(("pending".into(), 1)));

    owed.delete(&service, false).await;
    assert_eq!(route.seen.lock().unwrap().len(), 1, "the retry still waits");
    withdrawals_settled(&service).await;
    assert_eq!(
        *route.seen.lock().unwrap(),
        [(CALL.to_owned(), false), (CALL.to_owned(), false)]
    );
    assert_eq!(owed.state(), Some(("done".into(), 2)));
}

/// The chat is deleted while an attempt still waits for its turn to read the chat's plan.
#[tokio::test]
async fn an_attempt_under_way_takes_the_identity_of_its_deleted_chat() {
    use crate::closed_view_load::{acquire, CAPACITY_TEST, MAX_BUILDS};

    let _capacity_test = CAPACITY_TEST.lock().await;
    let owed = Owed::new("withdraw-deleted-in-read", |_| {}).await;
    let route = Arc::new(FlakyWithdrawalRoute::default());
    // The provider answers at once.
    route.seen.lock().unwrap().push(("before".into(), false));
    let service = owed.withdrawals(route.clone());
    let mut slots = Vec::new();
    for _ in 0..MAX_BUILDS {
        slots.push(acquire("other", "test").await);
    }
    let attempt = tokio::spawn({
        let service = service.clone();
        async move { service.withdraw(&held_reply(CALL)).await }
    });
    while !service.busy() {
        tokio::task::yield_now().await;
    }

    owed.delete(&service, true).await;
    drop(slots);
    attempt.await.unwrap().unwrap();
    assert_eq!(route.seen.lock().unwrap()[1..], [(CALL.to_owned(), true)]);
    assert_eq!(owed.state(), Some(("done".into(), 1)));
}

/// Turns the cancelled chat's held call into one that was still running when the turn was stopped,
/// which leaves no hold and an outcome that nobody knows unless the call ended first.
fn running_when_stopped(records: &mut Vec<Record>, reason: Option<&str>, ended: CallOutcome) {
    use broca_session_store::record::{CancelPoint, CancelRequest};
    records.truncate(3);
    records.extend([
        Record::CancelRequest(CancelRequest {
            run_id: "run".into(),
            at: CancelPoint::Now,
            reason: reason.map(str::to_owned),
        }),
        outcome("run", "b", "a", ended),
        batch_end("run", "b"),
        run_end("run", RunFinishReason::Cancelled),
    ]);
}

#[derive(Default)]
struct Asked(Mutex<Vec<Option<String>>>);

#[async_trait]
impl crate::held_withdrawals::WithdrawTransport for Asked {
    async fn withdraw(
        &self,
        call: &LateResultRegistration,
        session_identity: bool,
    ) -> crate::held_withdrawals::Withdrawal {
        self.withdraw_with_reason(call, session_identity, None)
            .await
    }

    async fn withdraw_with_reason(
        &self,
        _: &LateResultRegistration,
        _: bool,
        reason: Option<&str>,
    ) -> crate::held_withdrawals::Withdrawal {
        use cortexkit_role_tool_provider::withdraw::caller_verdict;
        self.0.lock().unwrap().push(reason.map(str::to_owned));
        let raw = json!({"answer": "withdrawn"});
        Ok((caller_verdict(Ok(&raw)), raw))
    }
}

/// A person's Stop has to reach the provider of a call that was running, or an approval card that
/// the call opened stays on the person's screen. A crash right after the stop leaves that to the
/// next start, which has only the log to tell it.
#[tokio::test]
async fn a_running_call_that_a_person_stopped_is_withdrawn_at_the_next_start() {
    let person = Some("person_stopped");
    for (name, reason, ended, asked, state) in [
        ("stop-running", person, CallOutcome::Unknown, true, true),
        (
            "stop-answered",
            person,
            CallOutcome::Completed,
            false,
            false,
        ),
        ("stop-by-program", None, CallOutcome::Unknown, false, false),
    ] {
        let owed = Owed::new(name, |records| running_when_stopped(records, reason, ended)).await;
        let route = Arc::new(Asked::default());
        owed.withdrawals(route.clone()).recover().await.unwrap();
        let expected = asked.then(|| person.map(str::to_owned));
        assert_eq!(*route.0.lock().unwrap(), Vec::from_iter(expected), "{name}");
        assert_eq!(
            owed.state(),
            state.then(|| ("done".into(), 1)),
            "{name}: a call that owes nothing keeps no watch"
        );
    }
}

/// The provider acts on a person's Stop by closing its approval card. A withdrawal owed because the
/// call's scope ended isn't that, also when a person stopped the turn as well.
#[tokio::test]
async fn a_withdrawal_owed_since_the_scopes_end_does_not_name_a_person() {
    let owed = Owed::new("scope-end-and-stop", |records| {
        running_when_stopped(records, Some("person_stopped"), CallOutcome::Unknown);
    })
    .await;
    owed.store
        .owe_withdrawal_after_scope_end("tools", CALL)
        .await
        .unwrap();
    let route = Arc::new(Asked::default());
    owed.withdrawals(route.clone()).recover().await.unwrap();
    assert_eq!(*route.0.lock().unwrap(), [None]);
    assert_eq!(owed.state(), Some(("done".into(), 1)));
}

/// The outcome alone doesn't show whether such a call owes a withdrawal, so its watch may only go
/// once the rest of the chat could be read.
#[tokio::test]
async fn a_stopped_running_call_keeps_its_watch_while_its_plan_cannot_be_read() {
    use broca_session_loop::parts::{MemoryParts, Parts};
    use broca_session_store::record::PartKind;

    let part = MemoryParts::default()
        .put(PartKind::Tools, &json!([]))
        .unwrap();
    let owed = Owed::new("stop-running-plan-unreadable", |records| {
        running_when_stopped(records, Some("person_stopped"), CallOutcome::Unknown);
        let Record::RunStart(start) = &mut records[0] else {
            panic!("expected a run start");
        };
        start.setup.push(part);
    })
    .await;
    let route = Arc::new(Asked::default());
    let error = owed.withdrawals(route.clone()).recover().await.unwrap_err();
    assert!(error.contains("withdrawal plan is unreadable"), "{error}");
    assert!(route.0.lock().unwrap().is_empty());
    assert_eq!(owed.state(), Some(("watching".into(), 0)));
}

/// A provider that is being restarted: the daemon refuses each withdrawal before it gets there, for
/// as long as `back` says, and then the provider withdraws the call.
struct RestartingProvider {
    back: Option<Duration>,
    started: tokio::time::Instant,
    asked: Mutex<Vec<Duration>>,
}

impl RestartingProvider {
    fn new(back: Option<Duration>) -> Arc<Self> {
        Arc::new(Self {
            back,
            started: tokio::time::Instant::now(),
            asked: Mutex::default(),
        })
    }

    /// The waits between two attempts, in seconds.
    fn waits(&self) -> Vec<u64> {
        let asked = self.asked.lock().unwrap();
        asked
            .windows(2)
            .map(|at| (at[1] - at[0]).as_secs())
            .collect()
    }
}

#[async_trait]
impl crate::held_withdrawals::WithdrawTransport for RestartingProvider {
    async fn withdraw(
        &self,
        _: &LateResultRegistration,
        _: bool,
    ) -> crate::held_withdrawals::Withdrawal {
        let at = self.started.elapsed();
        self.asked.lock().unwrap().push(at);
        if self.back.is_none_or(|back| at < back) {
            return Err(json!({"code": "module_reloading", "message": "the module restarts"}));
        }
        let raw = json!({"answer": "withdrawn"});
        let verdict = cortexkit_role_tool_provider::withdraw::caller_verdict(Ok(&raw));
        Ok((verdict, raw))
    }
}

/// A person stops a turn while the tool's provider restarts. The provider is told once it is back,
/// however many attempts didn't reach it: only one that did counts.
#[tokio::test(start_paused = true)]
async fn a_withdrawal_outlasts_the_restart_of_its_provider() {
    let owed = Owed::new("withdraw-restart", |_| {}).await;
    let provider = RestartingProvider::new(Some(Duration::from_secs(120)));
    let service = owed.withdrawals(provider.clone());
    service.withdraw(&held_reply(CALL)).await.unwrap();
    assert_eq!(owed.state(), Some(("pending".into(), 0)));
    withdrawals_settled(&service).await;
    assert_eq!(provider.waits(), [1, 2, 4, 8, 16, 30, 30, 30]);
    assert_eq!(owed.state(), Some(("done".into(), 1)));
}

/// A provider that never comes back is asked for ten minutes, and again at the next start.
#[tokio::test(start_paused = true)]
async fn a_withdrawal_nothing_delivers_is_given_up_until_the_next_start() {
    let owed = Owed::new("withdraw-never-back", |_| {}).await;
    let provider = RestartingProvider::new(None);
    let service = owed.withdrawals(provider.clone());
    service.withdraw(&held_reply(CALL)).await.unwrap();
    withdrawals_settled(&service).await;
    assert_eq!(provider.waits().iter().sum::<u64>(), 600);
    assert_eq!(owed.state(), Some(("failed".into(), 0)));
    assert_eq!(service.health()["failed"], 1);

    let back = RestartingProvider::new(Some(Duration::ZERO));
    owed.withdrawals(back).recover().await.unwrap();
    assert_eq!(owed.state(), Some(("done".into(), 1)));
}

/// Model Runner stops while a withdrawal waits for its provider: that wait ends, and the
/// withdrawal is still owed at the next start.
#[tokio::test(start_paused = true)]
async fn a_stop_leaves_a_withdrawal_that_waits_for_its_provider_owed() {
    let owed = Owed::new("withdraw-restart-stop", |_| {}).await;
    let provider = RestartingProvider::new(None);
    let stopping = tokio_util::sync::CancellationToken::new();
    let service = withdrawals(
        owed.store.clone(),
        &owed.runtime,
        provider.clone(),
        stopping.clone(),
    );
    service.withdraw(&held_reply(CALL)).await.unwrap();
    tokio::time::sleep(Duration::from_secs(20)).await;
    let asked = provider.waits().len();
    assert!(asked > 3, "still asked after {asked} waits");
    stopping.cancel();
    withdrawals_settled(&service).await;
    assert_eq!(provider.waits().len(), asked);
    assert_eq!(owed.state(), Some(("pending".into(), 0)));
}

/// A withdrawal owed since its scope's end is asked again at each start, but not for ever: after
/// seven days it is settled as one whose scope is gone. A row that doesn't say since when it is
/// owed counts from the moment it is first seen. A withdrawal that a person's stop owes isn't kept.
#[tokio::test]
async fn a_withdrawal_waits_seven_days_for_its_ended_scope() {
    const DAY_MS: u64 = 24 * 60 * 60 * 1_000;
    let since = |owed: &Owed, change: &str| {
        let outbox = rusqlite::Connection::open(owed.root.join("late-results.db")).unwrap();
        let changed = outbox.execute(
            &format!("UPDATE held_withdrawals SET detail = {change}"),
            [],
        );
        assert_eq!(changed.unwrap(), 1);
    };
    let owed = Owed::new("withdraw-scope-wait", |_| {}).await;
    owed.store
        .owe_withdrawal_after_scope_end("tools", CALL)
        .await
        .unwrap();
    let route = Arc::new(WithdrawalRoute {
        seen: Mutex::default(),
        mode: "scope_ended",
    });
    let service = owed.withdrawals(route.clone());
    let days_ago = |days: u64| {
        let at = crate::actor::epoch_ms() - days * DAY_MS;
        format!("json_set(detail, '$.owed_since_ms', {at})")
    };
    for change in [
        "detail".to_owned(),
        "json_remove(detail, '$.owed_since_ms')".to_owned(),
        days_ago(6),
    ] {
        since(&owed, &change);
        service.recover().await.unwrap();
        assert_eq!(owed.state(), Some(("pending".into(), 0)), "{change}");
        assert_eq!(service.health()["scope_gone"], 0, "{change}");
    }
    assert_eq!(route.seen.lock().unwrap().len(), 3);

    since(&owed, &days_ago(7));
    service.recover().await.unwrap();
    assert_eq!(owed.state(), Some(("failed".into(), 1)));
    let health = service.health();
    assert_eq!(
        (&health["scope_gone"], &health["failed"]),
        (&json!(1), &json!(0))
    );
    service.recover().await.unwrap();
    service.run_starts(&owed.bind);
    withdrawals_settled(&service).await;
    assert_eq!(route.seen.lock().unwrap().len(), 4);

    let stopped = Owed::new("withdraw-scope-wait-stop", |_| {}).await;
    let service = stopped.withdrawals(route.clone());
    service.withdraw(&held_reply(CALL)).await.unwrap();
    assert_eq!(stopped.state(), Some(("failed".into(), 1)));
    service.run_starts(&stopped.bind);
    withdrawals_settled(&service).await;
    assert_eq!(route.seen.lock().unwrap().len(), 5);
}
