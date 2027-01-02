use super::*;

mod decisions;
mod process_open;
mod withdrawal_wait;

use std::future::{ready, Future};
use std::io::Write as _;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc;

use broca_test_support::{wait_for, wait_until, EVENT_HANG_GUARD};
use futures::poll;
use tokio::sync::Notify;

const ID_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const ID_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const WITHDRAWN_FILE: &str =
    include_str!("../../../tests/fixtures/catalog-trust/withdrawn-file.json");
const WITHDRAWN_STATUS: &str =
    include_str!("../../../tests/fixtures/catalog-trust/withdrawn-status.json");

fn record(state: CatalogTrustState, id: &str) -> CatalogTrust {
    CatalogTrust {
        format: fusiform_protocol::CatalogTrustFormat::V1,
        state,
        id: id.into(),
        since_ms: 0,
        key_list_seq: 0,
        reason: String::new(),
    }
}

fn root(name: &str) -> PathBuf {
    let root = broca_test_support::scratch_root().join(name);
    broca_owner_only::create_dir(&root).unwrap();
    root
}

#[derive(Clone)]
struct Clock {
    origin: Instant,
    ms: Arc<AtomicU64>,
    hold: Arc<ClockHold>,
}

impl Clock {
    fn new() -> Self {
        Self {
            origin: Instant::now(),
            ms: Default::default(),
            hold: Arc::new(ClockHold {
                held: AtomicBool::new(true),
                wakes: watch::channel(()).0,
            }),
        }
    }

    fn now(&self) -> Instant {
        self.origin + Duration::from_millis(self.ms.load(Ordering::Relaxed))
    }

    fn advance(&self, ms: u64) {
        self.ms.fetch_add(ms, Ordering::Relaxed);
        self.hold.wakes.send_replace(());
    }
}

#[async_trait::async_trait]
impl<F, Fut> Observe for F
where
    F: Fn(Instant) -> Fut + Send + Sync,
    Fut: Future<Output = TrustObservation> + Send,
{
    async fn observe(&self, started_at: Instant) -> TrustObservation {
        self(started_at).await
    }
}

fn reader(
    disk: DiskStore,
    clock: &Clock,
    source: impl Observe + 'static,
) -> Arc<CatalogTrustReader> {
    let hold = clock.hold.clone();
    let clock = clock.clone();
    let mut r = CatalogTrustReader::already_marked(disk, move || clock.now(), source);
    Arc::get_mut(&mut r)
        .expect("a new reader is not shared yet")
        .clock_hold = hold;
    r
}

/// End the process as an ordinary clean shutdown does. Dropping a reader instead stands for a
/// crash: it writes nothing.
async fn stop(reader: Arc<CatalogTrustReader>) {
    assert!(reader.close().await, "the shutdown was not clean");
}

fn fixed(root: &Path, clock: &Clock, observation: TrustObservation) -> Arc<CatalogTrustReader> {
    reader(DiskStore::new(root.to_owned()), clock, move |_| {
        ready(observation.clone())
    })
}

type SetObservation = Arc<Mutex<TrustObservation>>;

fn scripted(
    disk: DiskStore,
    clock: &Clock,
    initial: TrustObservation,
) -> (Arc<CatalogTrustReader>, SetObservation) {
    let next = Arc::new(Mutex::new(initial));
    let source = next.clone();
    (
        reader(disk, clock, move |_| ready(source.lock().unwrap().clone())),
        next,
    )
}

async fn saved(reader: &CatalogTrustReader) {
    let revision = reader.state.lock().unwrap().save_revision;
    assert_ne!(revision, 0, "the observation must request a save");
    let mut completions = reader.writer.completions();
    wait_for(
        "catalog trust state to be durable",
        completions.wait_for(|saved| *saved >= revision),
        || {
            format!(
                "expected revision {revision}, durable {}",
                reader.writer.durable_revision()
            )
        },
    )
    .await
    .unwrap();
}

fn on_disk(root: &Path) -> SavedTrust {
    DiskStore::new(root.to_owned()).load().unwrap()
}

fn held_on_disk(root: &Path) -> bool {
    on_disk(root).remembered_withdrawal
}

async fn wait_for_staged_files_to_be_removed(root: &Path) {
    wait_until("staged trust files to be removed", || {
        ready({
            let leftovers = std::fs::read_dir(root)
                .unwrap()
                .map(|entry| entry.unwrap().file_name())
                .filter(|name| name.to_string_lossy().ends_with(".tmp"))
                .collect::<Vec<_>>();
            if leftovers.is_empty() {
                Ok(())
            } else {
                Err(format!("{leftovers:?}"))
            }
        })
    })
    .await;
}

#[tokio::test]
async fn shared_check_expires_from_first_read_and_a_failure_cannot_extend_it() {
    let clock = Clock::new();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let calls = Arc::new(AtomicUsize::new(0));
    let a = record(CatalogTrustState::Verified, ID_A);
    let r = reader(DiskStore::new(root("trust-single-flight")), &clock, {
        let (entered, release, calls, a) =
            (entered.clone(), release.clone(), calls.clone(), a.clone());
        move |_| {
            let (entered, release, a) = (entered.clone(), release.clone(), a.clone());
            let call = calls.fetch_add(1, Ordering::Relaxed);
            async move {
                if call != 0 {
                    return TrustObservation::NoAnswer;
                }
                entered.notify_one();
                release.notified().await;
                TrustObservation::Record(a)
            }
        }
    });
    let mut one = Box::pin(r.check());
    let mut two = Box::pin(r.check());
    assert!(poll!(one.as_mut()).is_pending());
    wait_for("first catalog trust read", entered.notified(), String::new).await;
    assert!(poll!(two.as_mut()).is_pending());
    clock.advance(700);
    release.notify_one();
    let (one, two) = tokio::join!(one, two);
    assert_eq!(one.decision, TrustDecision::Verified(a.clone()));
    assert_eq!(two.decision, one.decision);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    clock.advance(299);
    assert!(r.is_current(&one));
    assert_eq!(r.check().await.decision, TrustDecision::Verified(a));
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    clock.advance(1);
    assert!(!r.is_current(&one));
    let failed = r.check().await;
    assert_eq!(failed.decision, TrustDecision::Unreadable);
    assert!(r.is_current(&failed));
    assert!(!r.is_current(&one));
    assert_eq!(calls.load(Ordering::Relaxed), 2);
}

/// The model list was withdrawn while the computer slept. A permission from before counts no more
/// from the first moment after the wake, although not even a millisecond of the runtime's time has
/// passed, and neither does an answer to a question from before.
#[cfg(feature = "test-clock")]
#[tokio::test]
async fn a_sleep_ends_a_permission_and_a_read_that_is_going_on() {
    let clock = Clock::new();
    let verified = || TrustObservation::Record(record(CatalogTrustState::Verified, ID_A));
    let (r, next) = scripted(DiskStore::new(root("trust-slept")), &clock, verified());
    let before = r.check().await;
    assert!(r.is_current(&before));
    *next.lock().unwrap() = TrustObservation::Record(record(CatalogTrustState::Withdrawn, ID_A));

    broca_core::clock::pretend_sleep(Duration::from_secs(8 * 60 * 60));
    assert!(!r.is_current(&before));
    assert!(r.decision_now().is_none());
    assert_eq!(r.check().await.decision, TrustDecision::Withdrawn);
    stop(r).await;

    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let calls = Arc::new(AtomicUsize::new(0));
    let r = reader(DiskStore::new(root("trust-slept-reading")), &clock, {
        let (entered, release, calls) = (entered.clone(), release.clone(), calls.clone());
        move |_| {
            let (entered, release) = (entered.clone(), release.clone());
            let call = calls.fetch_add(1, Ordering::Relaxed);
            async move {
                if call != 0 {
                    let state = CatalogTrustState::Withdrawn;
                    return TrustObservation::Record(record(state, ID_A));
                }
                entered.notify_one();
                release.notified().await;
                TrustObservation::Record(record(CatalogTrustState::Verified, ID_A))
            }
        }
    });
    let mut waiting = Box::pin(r.check());
    assert!(poll!(waiting.as_mut()).is_pending());
    wait_for("the read before the sleep", entered.notified(), String::new).await;
    broca_core::clock::pretend_sleep(Duration::from_secs(8 * 60 * 60));
    release.notify_one();
    assert_eq!(waiting.await.decision, TrustDecision::Withdrawn);
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    stop(r).await;
}

#[tokio::test]
async fn expired_first_result_cannot_permit_or_save() {
    let clock = Clock::new();
    let disk_root = root("trust-slow-first-read");
    let r = reader(DiskStore::new(disk_root.clone()), &clock, {
        let clock = clock.clone();
        move |_| {
            clock.advance(1_000);
            ready(TrustObservation::Record(record(
                CatalogTrustState::Verified,
                ID_A,
            )))
        }
    });
    let result = r.check().await;
    assert_eq!(result.decision, TrustDecision::Unreadable);
    assert!(!r.is_current(&result));
    assert_eq!(r.state.lock().unwrap().save_revision, 0);
    assert!(!on_disk(&disk_root).ever_observed);
}

#[tokio::test]
async fn refusal_fences_an_older_inflight_read_and_later_verified_read_clears_the_hold() {
    let clock = Clock::new();
    let disk_root = root("trust-old-read-refusal");
    let (entered, release, finished) = (
        Arc::new(Notify::new()),
        Arc::new(Notify::new()),
        Arc::new(Notify::new()),
    );
    let calls = Arc::new(AtomicUsize::new(0));
    let r = reader(DiskStore::new(disk_root.clone()), &clock, {
        let (entered, release, finished) = (entered.clone(), release.clone(), finished.clone());
        move |_| {
            let call = calls.fetch_add(1, Ordering::Relaxed);
            let (entered, release, finished) = (entered.clone(), release.clone(), finished.clone());
            async move {
                if call == 0 {
                    entered.notify_one();
                    release.notified().await;
                    finished.notify_one();
                    TrustObservation::Record(record(CatalogTrustState::Verified, ID_A))
                } else {
                    TrustObservation::Legacy
                }
            }
        }
    });
    let mut first = Box::pin(r.check());
    assert!(poll!(first.as_mut()).is_pending());
    wait_for("verified read A to start", entered.notified(), String::new).await;
    r.note_withdrawal();
    assert_eq!(r.check().await.decision, TrustDecision::Withdrawn);
    assert!(held_on_disk(&disk_root));
    clock.advance(1_000);
    assert_eq!(r.check().await.decision, TrustDecision::Withdrawn);
    release.notify_one();
    wait_for("older read to complete", finished.notified(), String::new).await;
    assert_eq!(first.await.decision, TrustDecision::Withdrawn);
    stop(r).await;
    let legacy = fixed(&disk_root, &clock, TrustObservation::Legacy);
    assert_eq!(legacy.check().await.decision, TrustDecision::Withdrawn);
    stop(legacy).await;
    let b = record(CatalogTrustState::Verified, ID_B);
    let verified = fixed(&disk_root, &clock, TrustObservation::Record(b.clone()));
    assert_eq!(verified.check().await.decision, TrustDecision::Verified(b));
    assert!(!held_on_disk(&disk_root));
}

#[tokio::test]
async fn withdrawal_from_file_and_status_is_durable_before_the_check_returns() {
    for (name, from_file) in [
        ("trust-withdrawn-file", true),
        ("trust-withdrawn-status", false),
    ] {
        let disk_root = root(name);
        let lock = crate::state_root_lock::acquire(&disk_root).unwrap();
        let r = CatalogTrustReader::open_locked(&disk_root).await;
        r.install_source(super::super::tests::source(
            from_file.then(|| disk_root.join("injected-file")),
            |_| Ok(serde_json::from_str(WITHDRAWN_FILE).unwrap()),
            move |_| {
                assert!(!from_file, "a valid file must not call status");
                let mut status: Value = serde_json::from_str(WITHDRAWN_STATUS).unwrap();
                // The trust file's size limit does not apply to a record from status.
                status["trust"]["reason"] = "r".repeat(600 * 1024).into();
                ready(Some(status))
            },
        ));
        assert_eq!(r.check().await.decision, TrustDecision::Withdrawn);
        assert!(held_on_disk(&disk_root));
        let original = DiskStore::new(disk_root.clone()).load().unwrap();
        assert!(original.ever_observed);
        stop(r).await;
        drop(lock);
        let _lock = crate::state_root_lock::acquire(&disk_root).unwrap();
        let clock = Clock::new();
        let (r, next) = scripted(
            DiskStore::new(disk_root.clone()),
            &clock,
            TrustObservation::NoAnswer,
        );
        assert_eq!(r.check().await.decision, TrustDecision::Unreadable);
        *next.lock().unwrap() =
            TrustObservation::Record(record(CatalogTrustState::FirstReleasePending, ID_B));
        clock.advance(1_000);
        assert_eq!(r.check().await.decision, TrustDecision::Pending);
        saved(&r).await;
        stop(r).await;
        let downgraded = fixed(&disk_root, &clock, TrustObservation::Legacy);
        assert_eq!(downgraded.check().await.decision, TrustDecision::Withdrawn);
        assert!(held_on_disk(&disk_root));
    }
}

#[tokio::test]
async fn missing_store_allows_legacy_but_unreadable_store_needs_a_verified_saved_list() {
    let clock = Clock::new();
    let missing = root("trust-missing-store");
    let no_answer = fixed(&missing, &clock, TrustObservation::NoAnswer);
    assert_eq!(no_answer.check().await.decision, TrustDecision::Unreadable);
    assert!(!on_disk(&missing).verification_required);
    stop(no_answer).await;
    let legacy = fixed(&missing, &clock, TrustObservation::Legacy);
    assert_eq!(legacy.check().await.decision, TrustDecision::Legacy);
    saved(&legacy).await;

    let mut unknown = serde_json::to_value(SavedTrust::default()).unwrap();
    unknown["format"] = "broca-catalog-trust-state/v2".into();
    for (name, bytes) in [
        ("corrupt", b"not JSON".to_vec()),
        (
            "truncated",
            b"{\"format\":\"broca-catalog-trust-state/v1\"".to_vec(),
        ),
        ("unknown", serde_json::to_vec(&unknown).unwrap()),
    ] {
        let disk_root = root(&format!("trust-{name}-store"));
        let path = disk_root.join(store::FILE);
        let open = |observation| fixed(&disk_root, &clock, observation);
        broca_owner_only::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&path)
            .unwrap()
            .write_all(&bytes)
            .unwrap();
        // The first of these starts finds the unreadable store and replaces it with one that
        // carries the marker. Every start after it reads that valid store.
        for _ in 0..2 {
            for observation in [TrustObservation::Legacy, TrustObservation::NoAnswer] {
                let r = open(observation.clone());
                assert!(on_disk(&disk_root).verification_required);
                assert_eq!(
                    r.check().await.decision,
                    TrustDecision::Unreadable,
                    "{name}, {observation:?}"
                );
                stop(r).await;
            }
        }

        let b = record(CatalogTrustState::Verified, ID_B);
        let r = open(TrustObservation::Record(b.clone()));
        assert_eq!(r.check().await.decision, TrustDecision::Verified(b.clone()));
        saved(&r).await;
        stop(r).await;
        // A verified record alone is not enough without a list that it permits.
        let r = open(TrustObservation::Legacy);
        assert_eq!(r.check().await.decision, TrustDecision::Unreadable);
        stop(r).await;

        let r = open(TrustObservation::Record(b.clone()));
        r.follow_saved_list(|| Some(Some(ID_B.into())));
        assert_eq!(r.check().await.decision, TrustDecision::Verified(b));
        saved(&r).await;
        stop(r).await;
        let r = open(TrustObservation::Legacy);
        assert_eq!(r.check().await.decision, TrustDecision::Legacy, "{name}");
    }
}

#[tokio::test]
async fn an_unusable_status_leaves_the_saved_confirmation_and_a_record_ends_it() {
    let clock = Clock::new();
    let disk_root = root("trust-confirmation-lasts");
    let r = fixed(&disk_root, &clock, TrustObservation::Legacy);
    assert_eq!(r.check().await.decision, TrustDecision::Legacy);
    saved(&r).await;
    stop(r).await;
    let (r, next) = scripted(
        DiskStore::new(disk_root.clone()),
        &clock,
        TrustObservation::NoAnswer,
    );
    assert_eq!(r.check().await.decision, TrustDecision::SavedLegacy);
    *next.lock().unwrap() = TrustObservation::InvalidStatus;
    clock.advance(1_000);
    assert_eq!(r.check().await.decision, TrustDecision::Unreadable);
    *next.lock().unwrap() = TrustObservation::NoAnswer;
    clock.advance(1_000);
    assert_eq!(r.check().await.decision, TrustDecision::SavedLegacy);
    *next.lock().unwrap() =
        TrustObservation::Record(record(CatalogTrustState::FirstReleasePending, ID_B));
    clock.advance(1_000);
    assert_eq!(r.check().await.decision, TrustDecision::Pending);
    saved(&r).await;
    stop(r).await;
    let offline = fixed(&disk_root, &clock, TrustObservation::NoAnswer);
    assert_eq!(offline.check().await.decision, TrustDecision::Unreadable);
}

fn stall() -> (impl Fn() -> io::Result<()>, Arc<Notify>, mpsc::Sender<()>) {
    let (release, blocked) = mpsc::channel();
    let (started, wait) = (Arc::new(Notify::new()), Mutex::new(blocked));
    let signal = started.clone();
    let gate = move || {
        signal.notify_one();
        wait.lock()
            .unwrap()
            .recv_timeout(EVENT_HANG_GUARD)
            .map_err(io::Error::other)
    };
    (gate, started, release)
}

/// A queued send whose turn has come may wait longer than this for a new list, but not for the
/// record of a withdrawal: three seconds after it asked, the withdrawal is its answer.
#[tokio::test]
async fn a_withdrawal_that_cannot_be_saved_answers_a_due_turn_after_three_seconds() {
    use broca_module::executor::SendListCheck as _;

    struct Installed;

    #[async_trait::async_trait]
    impl send_list::ListSource for Installed {
        fn installed(&self) -> Option<Option<String>> {
            Some(Some(ID_A.into()))
        }

        async fn refresh(&self) -> Result<(), crate::catalog_refresh::PollError> {
            panic!("a withdrawn list is not read again")
        }
    }

    let mut disk = DiskStore::new(root("trust-due-turn"));
    let (stall, staged, release) = stall();
    disk.before_publish = Box::new(move |save| match save.remembered_withdrawal {
        true => stall(),
        false => Ok(()),
    });
    let withdrawn = record(CatalogTrustState::Withdrawn, ID_A);
    let clock = Clock::new();
    let r = reader(disk, &clock, move |_| {
        ready(TrustObservation::Record(withdrawn.clone()))
    });
    let list = SendList::new(r, Installed);
    let answer =
        tokio::spawn(async move { list.may_admit(broca_module::DUE_TURN_LIST_LIMIT).await });
    wait_for("the withdrawal's write", staged.notified(), String::new).await;
    assert!(
        !answer.is_finished(),
        "the due turn answered before its save budget"
    );
    // The write is still held; only moving the clock to the budget may end the wait.
    clock.advance(SAVE_BUDGET.as_millis() as u64);
    let answer = wait_for("the due turn's save budget", answer, String::new)
        .await
        .unwrap();
    let withdrawal = broca_core::run::CatalogWithdrawn { cause: None };
    assert!(
        matches!(&answer, Err(broca_core::RunError::CatalogWithdrawn(answer)) if *answer == withdrawal),
        "{answer:?}"
    );
    release.send(()).unwrap();
}

/// The work on a message of a long chat takes longer than a check counts. Asked again, the same list
/// still permits the message, with one more look at the record. Another list doesn't.
#[tokio::test]
async fn a_check_that_ran_out_is_repeated_for_a_send_that_was_decided() {
    use broca_module::executor::SendListCheck as _;

    struct Installed(Arc<Mutex<&'static str>>);

    #[async_trait::async_trait]
    impl send_list::ListSource for Installed {
        fn installed(&self) -> Option<Option<String>> {
            Some(Some((*self.0.lock().unwrap()).into()))
        }

        async fn refresh(&self) -> Result<(), crate::catalog_refresh::PollError> {
            panic!("the list was read again")
        }
    }

    let state = Arc::new(Mutex::new(CatalogTrustState::Verified));
    let reads = Arc::new(AtomicUsize::new(0));
    let clock = Clock::new();
    let r = reader(DiskStore::new(root("trust-decided-send")), &clock, {
        let (state, reads) = (state.clone(), reads.clone());
        move |_| {
            reads.fetch_add(1, Ordering::SeqCst);
            ready(TrustObservation::Record(record(
                *state.lock().unwrap(),
                ID_A,
            )))
        }
    });
    let installed = Arc::new(Mutex::new(ID_A));
    let list = SendList::new(r, Installed(installed.clone()));
    list.may_admit(SAVE_BUDGET).await.unwrap();
    assert!(list.permitted_for().is_some());
    let before = reads.load(Ordering::SeqCst);

    clock.advance(1_500);
    assert!(list.permitted_for().is_none(), "the check has run out");
    assert!(list.still_permits(Some(ID_A)).await);
    assert_eq!(reads.load(Ordering::SeqCst), before + 1);

    clock.advance(1_500);
    assert!(!list.still_permits(Some(ID_B)).await, "another list");
    // The first list may still be used, but the program has another one by now.
    *installed.lock().unwrap() = ID_B;
    clock.advance(1_500);
    assert!(!list.still_permits(Some(ID_A)).await, "replaced meanwhile");
    *installed.lock().unwrap() = ID_A;
    clock.advance(1_500);
    *state.lock().unwrap() = CatalogTrustState::Withdrawn;
    assert!(!list.still_permits(Some(ID_A)).await, "withdrawn meanwhile");
}

#[tokio::test]
async fn delayed_verified_write_cannot_replace_a_newer_saved_withdrawal() {
    let disk_root = root("trust-old-write-refusal");
    let clock = Clock::new();
    let mut disk = DiskStore::new(disk_root.clone());
    let (stall_a, a_staged, release_a) = stall();
    disk.before_publish = Box::new(move |save| {
        if matches!(&save.last_trust, LastTrust::Record(a) if a.id == ID_A) {
            stall_a()?;
        }
        Ok(())
    });
    let r = reader(disk, &clock, |_| {
        ready(TrustObservation::Record(record(
            CatalogTrustState::Verified,
            ID_A,
        )))
    });
    let a = r.check().await;
    assert!(matches!(a.decision, TrustDecision::Verified(_)));
    wait_for(
        "verified write A to stage",
        a_staged.notified(),
        String::new,
    )
    .await;
    r.note_withdrawal();
    assert!(!r.is_current(&a));
    assert_eq!(r.check().await.decision, TrustDecision::Withdrawn);
    assert!(held_on_disk(&disk_root));
    release_a.send(()).unwrap();
    wait_for_staged_files_to_be_removed(&disk_root).await;
    stop(r).await;
    let legacy = fixed(&disk_root, &clock, TrustObservation::Legacy);
    assert_eq!(legacy.check().await.decision, TrustDecision::Withdrawn);
    assert!(held_on_disk(&disk_root));
}

#[tokio::test]
async fn verified_b_must_land_to_clear_the_hold_and_fences_a_stalled_withdrawal_write() {
    let disk_root = root("trust-stalled-withdrawal");
    let clock = Clock::new();
    let mut disk = DiskStore::new(disk_root.clone());
    let (stall_withdrawal, withdrawal_staged, release_withdrawal) = stall();
    let (stall_b, b_staged, release_b) = stall();
    disk.before_publish = Box::new(move |save| {
        if save.remembered_withdrawal {
            stall_withdrawal()?;
        }
        if matches!(&save.last_trust, LastTrust::Record(b) if b.id == ID_B) {
            stall_b()?;
        }
        Ok(())
    });
    let (r, next) = scripted(
        disk,
        &clock,
        TrustObservation::Record(record(CatalogTrustState::Verified, ID_A)),
    );
    let a = r.check().await;
    saved(&r).await;
    r.note_withdrawal();
    assert!(!r.is_current(&a));
    wait_for(
        "withdrawal write to stall",
        withdrawal_staged.notified(),
        String::new,
    )
    .await;
    let mut blocked = Box::pin(r.check());
    assert!(poll!(blocked.as_mut()).is_pending());
    let b = record(CatalogTrustState::Verified, ID_B);
    *next.lock().unwrap() = TrustObservation::Record(b.clone());
    clock.advance(1_000);
    let mut check_b = Box::pin(r.check());
    assert!(poll!(check_b.as_mut()).is_pending());
    wait_for(
        "verified B to stage while withdrawal is stalled",
        b_staged.notified(),
        String::new,
    )
    .await;
    assert!(poll!(check_b.as_mut()).is_pending());
    {
        let state = r.state.lock().unwrap();
        let (_, observation) = state.recent.as_ref().unwrap();
        assert_eq!(
            state.decide(observation, r.writer.durable_revision()),
            TrustDecision::Withdrawn
        );
    }
    release_b.send(()).unwrap();
    assert_eq!(check_b.await.decision, TrustDecision::Verified(b.clone()));
    assert_eq!(blocked.await.decision, TrustDecision::Verified(b.clone()));
    release_withdrawal.send(()).unwrap();
    wait_for_staged_files_to_be_removed(&disk_root).await;
    assert_eq!(r.check().await.decision, TrustDecision::Verified(b.clone()));
    drop(r);
    let reopened = DiskStore::new(disk_root).load().unwrap();
    assert_eq!(reopened.last_trust, LastTrust::Record(b));
    assert!(!reopened.remembered_withdrawal);
}

#[tokio::test]
async fn failed_withdrawal_keeps_its_hold_and_retry_when_pending_or_legacy_is_observed() {
    let disk_root = root("trust-failed-withdrawal");
    let clock = Clock::new();
    let mut disk = DiskStore::new(disk_root.clone());
    let fail = Arc::new(AtomicBool::new(true));
    let failed = Arc::new(AtomicUsize::new(0));
    disk.before_publish = Box::new({
        let (fail, failed) = (fail.clone(), failed.clone());
        move |save| {
            if save.remembered_withdrawal && fail.load(Ordering::Relaxed) {
                failed.fetch_add(1, Ordering::Relaxed);
                return Err(io::Error::other("injected withdrawal write failure"));
            }
            Ok(())
        }
    });
    let (r, next) = scripted(disk, &clock, TrustObservation::Legacy);
    let legacy = r.check().await;
    saved(&r).await;
    r.note_withdrawal();
    assert!(!r.is_current(&legacy));
    let mut original = Box::pin(r.check());
    assert!(poll!(original.as_mut()).is_pending());
    wait_until("withdrawal to fail and retry", || {
        ready(match failed.load(Ordering::Relaxed) {
            count if count >= 2 => Ok(()),
            count => Err(format!("{count} failed attempts")),
        })
    })
    .await;
    assert!(!held_on_disk(&disk_root));
    clock.advance(1_000);
    let mut concurrent = Box::pin(r.check());
    assert!(poll!(concurrent.as_mut()).is_pending());
    wait_until("live legacy observation with unsaved withdrawal", || {
        ready({
            let state = r.state.lock().unwrap();
            match state.recent.as_ref() {
                Some((_, TrustObservation::Legacy)) => Ok(()),
                _ => Err("no legacy observation yet".into()),
            }
        })
    })
    .await;
    assert!(poll!(concurrent.as_mut()).is_pending());
    clock.advance(3_000);
    r.changed.send_replace(());
    assert_eq!(concurrent.await.decision, TrustDecision::Withdrawn);
    assert_eq!(original.await.decision, TrustDecision::Withdrawn);
    *next.lock().unwrap() = TrustObservation::NoAnswer;
    assert_eq!(r.check().await.decision, TrustDecision::Unreadable);
    clock.advance(1_000);
    *next.lock().unwrap() =
        TrustObservation::Record(record(CatalogTrustState::FirstReleasePending, ID_B));
    assert_eq!(r.check().await.decision, TrustDecision::Pending);
    assert!(r
        .state
        .lock()
        .unwrap()
        .withdrawal_held(r.writer.durable_revision()));
    fail.store(false, Ordering::Relaxed);
    saved(&r).await;
    let persisted = DiskStore::new(disk_root.clone()).load().unwrap();
    assert!(persisted.remembered_withdrawal);
    assert_eq!(persisted.last_trust, LastTrust::WithdrawalRefusal);
    stop(r).await;
    let legacy = fixed(&disk_root, &clock, TrustObservation::Legacy);
    assert_eq!(legacy.check().await.decision, TrustDecision::Withdrawn);
}

#[tokio::test]
async fn failed_verified_b_preserves_the_saved_withdrawal_until_a_retry_lands() {
    let disk_root = root("trust-failed-verified");
    let clock = Clock::new();
    let withdrawal = fixed(
        &disk_root,
        &clock,
        TrustObservation::Record(record(CatalogTrustState::Withdrawn, ID_A)),
    );
    assert_eq!(withdrawal.check().await.decision, TrustDecision::Withdrawn);
    stop(withdrawal).await;
    let b = record(CatalogTrustState::Verified, ID_B);
    let mut disk = DiskStore::new(disk_root.clone());
    let failed = Arc::new(AtomicUsize::new(0));
    let allow_b = Arc::new(AtomicBool::new(false));
    disk.before_publish = Box::new({
        let (failed, allow_b) = (failed.clone(), allow_b.clone());
        move |_| {
            if allow_b.load(Ordering::Relaxed) {
                return Ok(());
            }
            failed.fetch_add(1, Ordering::Relaxed);
            Err(io::Error::other("injected verified write failure"))
        }
    });
    let (r, _) = scripted(disk, &clock, TrustObservation::Record(b.clone()));
    let mut check = Box::pin(r.check());
    assert!(poll!(check.as_mut()).is_pending());
    wait_until("verified B to fail and retry", || {
        ready(match failed.load(Ordering::Relaxed) {
            count if count >= 2 => Ok(()),
            count => Err(format!("{count} failed attempts")),
        })
    })
    .await;
    clock.advance(3_000);
    r.changed.send_replace(());
    assert_eq!(check.await.decision, TrustDecision::Withdrawn);
    assert!(held_on_disk(&disk_root));
    // This process can't record a clean stop, because its writes still fail.
    drop(r);
    let restarted = fixed(&disk_root, &clock, TrustObservation::Legacy);
    assert_eq!(restarted.check().await.decision, TrustDecision::Withdrawn);
    stop(restarted).await;

    let mut disk = DiskStore::new(disk_root.clone());
    disk.before_publish = Box::new(move |_| {
        if allow_b.swap(true, Ordering::Relaxed) {
            Ok(())
        } else {
            Err(io::Error::other("fail the first save after restart"))
        }
    });
    let r = reader(disk, &clock, move |_| {
        ready(TrustObservation::Record(record(
            CatalogTrustState::Verified,
            ID_B,
        )))
    });
    r.follow_saved_list(|| Some(Some(ID_B.into())));
    assert_eq!(r.check().await.decision, TrustDecision::Verified(b.clone()));
    stop(r).await;
    let persisted = DiskStore::new(disk_root.clone()).load().unwrap();
    assert_eq!(persisted.last_trust, LastTrust::Record(b));
    assert!(!persisted.remembered_withdrawal);
    let legacy = fixed(&disk_root, &clock, TrustObservation::Legacy);
    assert_eq!(legacy.check().await.decision, TrustDecision::Legacy);
}

/// A verified record that never reached the disk must not cost the saved withdrawal: "pending"
/// takes its place, and only a verified record ends the hold.
#[tokio::test]
async fn pending_after_an_unsaved_verified_record_keeps_the_saved_withdrawal() {
    let disk_root = root("trust-pending-after-unsaved-verified");
    let clock = Clock::new();
    let withdrawal = fixed(
        &disk_root,
        &clock,
        TrustObservation::Record(record(CatalogTrustState::Withdrawn, ID_A)),
    );
    assert_eq!(withdrawal.check().await.decision, TrustDecision::Withdrawn);
    stop(withdrawal).await;

    let mut disk = DiskStore::new(disk_root.clone());
    let (stall_b, b_staged, release_b) = stall();
    disk.before_publish = Box::new(move |save| {
        if matches!(&save.last_trust, LastTrust::Record(b) if b.id == ID_B
            && b.state == CatalogTrustState::Verified)
        {
            stall_b()?;
        }
        Ok(())
    });
    let (r, next) = scripted(
        disk,
        &clock,
        TrustObservation::Record(record(CatalogTrustState::Verified, ID_B)),
    );
    let mut check_b = Box::pin(r.check());
    assert!(poll!(check_b.as_mut()).is_pending());
    wait_for("verified B to stage", b_staged.notified(), String::new).await;
    *next.lock().unwrap() =
        TrustObservation::Record(record(CatalogTrustState::FirstReleasePending, ID_B));
    clock.advance(1_000);
    assert_eq!(r.check().await.decision, TrustDecision::Pending);
    saved(&r).await;
    assert!(held_on_disk(&disk_root));
    release_b.send(()).unwrap();
    wait_for_staged_files_to_be_removed(&disk_root).await;
    assert!(held_on_disk(&disk_root));
    *next.lock().unwrap() = TrustObservation::Legacy;
    clock.advance(1_000);
    assert_eq!(r.check().await.decision, TrustDecision::Withdrawn);
}

#[tokio::test]
async fn pending_overtakes_a_stalled_withdrawal_before_the_send_deadline() {
    use crate::catalog_trust::{FrozenListId, ListSource, SendList};
    use broca_core::RunError;
    use broca_module::executor::SendListCheck;
    use cortexkit_role_llm_runner::errors::causes::MODEL_LIST_REPLACED;

    struct Installed;

    #[async_trait::async_trait]
    impl ListSource for Installed {
        fn installed(&self) -> Option<Option<String>> {
            Some(Some(ID_A.into()))
        }

        async fn refresh(&self) -> Result<(), crate::catalog_refresh::PollError> {
            panic!("pending must not refresh the installed copy");
        }
    }

    let disk_root = root("trust-pending-during-withdrawal");
    let mut disk = DiskStore::new(disk_root.clone());
    let (stall_withdrawal, staged, release) = stall();
    disk.before_publish = Box::new(move |save| match &save.last_trust {
        LastTrust::WithdrawalRefusal if save.process_open => stall_withdrawal(),
        _ => Ok(()),
    });
    let source = Arc::new(Mutex::new(TrustObservation::Legacy));
    let reads = Arc::new(AtomicUsize::new(0));
    // The reader reads tokio's own clock, so `now` and `sleep_until` move together when a
    // paused clock advances on park. No real 1 s or 3 s passes.
    let reader = CatalogTrustReader::already_marked(
        disk,
        Instant::now,
        TestSource({
            let (source, reads) = (source.clone(), reads.clone());
            move || {
                reads.fetch_add(1, Ordering::SeqCst);
                source.lock().unwrap().clone()
            }
        }),
    );
    reader.note_withdrawal();
    wait_for("withdrawal write to stall", staged.notified(), String::new).await;

    let list = SendList::new(reader.clone(), Installed);
    let marked = reader.request_check(FrozenListId::known(Some(ID_A)));
    let unmarked = reader.request_check(FrozenListId::known(None));
    let mut work = Box::pin(async {
        tokio::join!(
            list.may_admit(SAVE_BUDGET),
            marked.check(),
            unmarked.check()
        )
    });
    assert!(poll!(work.as_mut()).is_pending());
    let reads_before_expiry = reads.load(Ordering::SeqCst);
    let earliest_deadline = Instant::now() + SAVE_BUDGET;
    *source.lock().unwrap() =
        TrustObservation::Record(record(CatalogTrustState::FirstReleasePending, ID_B));
    // Nothing but the timer may wake the waiting checks: no new observation, no save, and no
    // test wake. Parked with paused time, the runtime advances only to the nearest timer.
    tokio::time::pause();
    let (send, marked, unmarked) =
        wait_for("pending to decide the waiting work", work, String::new).await;
    assert!(
        Instant::now() < earliest_deadline,
        "the checks woke at their deadline rather than when what they saw expired"
    );
    tokio::time::resume();
    assert!(
        reads.load(Ordering::SeqCst) > reads_before_expiry,
        "the checks woke without reading the record again"
    );
    assert!(
        matches!(send, Err(RunError::WaitingCantHelp(_))),
        "{send:?}"
    );
    assert_eq!(
        marked.unwrap_err().cause.as_deref(),
        Some(MODEL_LIST_REPLACED)
    );
    assert_eq!(
        unmarked.unwrap_err(),
        broca_module::serve::admission_refusal::no_catalog_error()
    );
    assert!(
        !held_on_disk(&disk_root),
        "the withdrawal write is still stalled"
    );

    release.send(()).unwrap();
    saved(&reader).await;
    let persisted = on_disk(&disk_root);
    assert!(persisted.remembered_withdrawal);
    assert_eq!(persisted.last_trust, LastTrust::WithdrawalRefusal);
    *source.lock().unwrap() = TrustObservation::Legacy;
    reader.forget_result();
    assert_eq!(reader.check().await.decision, TrustDecision::Withdrawn);
    stop(reader).await;
    let reopened = fixed(&disk_root, &Clock::new(), TrustObservation::Legacy);
    assert_eq!(reopened.check().await.decision, TrustDecision::Withdrawn);
    stop(reopened).await;
}

/// A request's first permission is overtaken by a withdrawal after two seconds, and that
/// withdrawal can't be saved. The repeated check waits for the save only until three seconds
/// after the first check began, not for three seconds of its own.
#[tokio::test(start_paused = true)]
async fn a_repeated_request_check_shares_the_first_ones_wait_for_a_save() {
    let mut disk = DiskStore::new(root("trust-shared-wait"));
    disk.before_publish = Box::new(|save| match save.remembered_withdrawal {
        true => Err(io::Error::other("injected withdrawal write failure")),
        false => Ok(()),
    });
    let ahead = Arc::new(AtomicU64::new(0));
    let clock = ahead.clone();
    let r = CatalogTrustReader::already_marked(
        disk,
        move || Instant::now() + Duration::from_millis(clock.load(Ordering::Relaxed)),
        |_| {
            ready(TrustObservation::Record(record(
                CatalogTrustState::Verified,
                ID_A,
            )))
        },
    );
    *r.on_answer.lock().unwrap() = Some(Box::new(move |reader| {
        if ahead.swap(2_000, Ordering::Relaxed) == 0 {
            reader.note_withdrawal();
        }
    }));
    let started_at = Instant::now();
    let check = r.request_check(FrozenListId::known(Some(ID_A)));
    let error = check.check().await.unwrap_err();
    assert_eq!(error.provider_code.as_deref(), Some("catalog_withdrawn"));
    assert_eq!(error.cause, None);
    // The wait ends at a moment fixed before the clock was set ahead. A wait counted from the
    // repetition would end two seconds after it.
    let waited = started_at.elapsed();
    assert!(
        (SAVE_BUDGET..SAVE_BUDGET + Duration::from_secs(1)).contains(&waited),
        "{waited:?}"
    );
}

/// The clock never moves here, so an older read that ends after a refusal still ends in time.
/// Only the order of the two observations can discard it.
#[tokio::test]
async fn an_older_read_that_ends_in_time_cannot_replace_a_refusal() {
    let clock = Clock::new();
    let disk_root = root("trust-older-read-in-time");
    let (entered, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let r = reader(DiskStore::new(disk_root.clone()), &clock, {
        let (entered, release) = (entered.clone(), release.clone());
        move |_| {
            let (entered, release) = (entered.clone(), release.clone());
            async move {
                entered.notify_one();
                release.notified().await;
                TrustObservation::Record(record(CatalogTrustState::Verified, ID_A))
            }
        }
    });
    let mut first = Box::pin(r.check());
    assert!(poll!(first.as_mut()).is_pending());
    wait_for("verified read A to start", entered.notified(), String::new).await;
    r.note_withdrawal();
    assert_eq!(first.await.decision, TrustDecision::Withdrawn);
    release.notify_one();
    // The read's task holds the source until it hands its result over.
    wait_until("the older read to end", || {
        ready(match Arc::strong_count(r.source.get().unwrap()) {
            1 => Ok(()),
            count => Err(format!("{count} holders")),
        })
    })
    .await;
    assert_eq!(r.check().await.decision, TrustDecision::Withdrawn);
    assert!(held_on_disk(&disk_root));
}

/// Somebody else says that the list is withdrawn. The next check reads the record again, though the
/// last answer isn't a second old, and finds what it says. Nothing of this is saved.
#[tokio::test]
async fn a_dropped_result_is_read_again_and_nothing_is_remembered_of_it() {
    let disk_root = root("trust-dropped");
    let clock = Clock::new();
    let reads = Arc::new(AtomicUsize::new(0));
    let (counted, a) = (reads.clone(), record(CatalogTrustState::Verified, ID_A));
    let next = Arc::new(Mutex::new(TrustObservation::Record(a.clone())));
    let source = next.clone();
    let r = reader(DiskStore::new(disk_root.clone()), &clock, move |_| {
        counted.fetch_add(1, Ordering::SeqCst);
        ready(source.lock().unwrap().clone())
    });
    let check = r.check().await;
    assert_eq!(check.decision, TrustDecision::Verified(a.clone()));
    assert!(r.is_current(&check));
    saved(&r).await;
    let before = on_disk(&disk_root);

    r.forget_result();
    assert!(!r.is_current(&check));
    assert!(r.decision_now().is_none());
    assert_eq!(reads.load(Ordering::SeqCst), 1);
    assert_eq!(r.check().await.decision, TrustDecision::Verified(a));
    assert_eq!(reads.load(Ordering::SeqCst), 2);
    assert_eq!(on_disk(&disk_root), before);
    assert!(!before.remembered_withdrawal);

    // A withdrawal that this reader saw itself stays remembered.
    r.note_withdrawal();
    r.forget_result();
    *next.lock().unwrap() = TrustObservation::Legacy;
    assert_eq!(r.check().await.decision, TrustDecision::Withdrawn);
    assert!(held_on_disk(&disk_root));
    stop(r).await;
}

/// The result is dropped while a check waits for a withdrawal to be saved. That check reads again
/// and still answers for the withdrawal, not that the record can't be read.
#[tokio::test]
async fn a_check_that_waits_while_the_result_is_dropped_reads_again() {
    let disk_root = root("trust-dropped-waiting");
    let clock = Clock::new();
    let mut disk = DiskStore::new(disk_root.clone());
    let (stall, staged, release) = stall();
    disk.before_publish = Box::new(move |save| match save.remembered_withdrawal {
        true => stall(),
        false => Ok(()),
    });
    let withdrawn = TrustObservation::Record(record(CatalogTrustState::Withdrawn, ID_A));
    let (r, _next) = scripted(disk, &clock, withdrawn);
    let mut check = Box::pin(r.check());
    assert!(poll!(&mut check).is_pending());
    wait_for("the withdrawal's write", staged.notified(), String::new).await;
    assert!(poll!(&mut check).is_pending());
    r.forget_result();
    assert!(poll!(&mut check).is_pending());
    release.send(()).unwrap();
    assert_eq!(check.await.decision, TrustDecision::Withdrawn);
    assert!(held_on_disk(&disk_root));
}
