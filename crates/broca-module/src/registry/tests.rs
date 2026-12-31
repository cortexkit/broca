use std::time::Duration;

use super::*;

pub(super) struct NeverOpener;
#[async_trait]
impl LineageOpener for NeverOpener {
    /// A session store whose runtime never opens: this opener keeps no sessions.
    fn store_slot(&self) -> &std::sync::Arc<crate::store_open::StoreSlot> {
        static SLOT: std::sync::OnceLock<std::sync::Arc<crate::store_open::StoreSlot>> =
            std::sync::OnceLock::new();
        SLOT.get_or_init(|| {
            std::sync::Arc::new(crate::store_open::StoreSlot::awaiting_key(
                std::path::Path::new("/nonexistent-broca-test-store"),
                1,
            ))
        })
    }
    async fn open(
        &self,
        _key: &LineageKey,
        _gen: u64,
        _registry: RegistryHandle,
    ) -> Result<ActorHandle, OpenError> {
        unreachable!("not used in this test")
    }
}

#[derive(Default)]
struct TransportOpener {
    retired: Mutex<Vec<LineageKey>>,
    shutdowns: AtomicUsize,
    route_deletions: AtomicUsize,
    cache_saves: AtomicUsize,
    stall_cache_save: bool,
}

#[async_trait]
impl LineageOpener for TransportOpener {
    /// A session store whose runtime never opens: this opener keeps no sessions.
    fn store_slot(&self) -> &std::sync::Arc<crate::store_open::StoreSlot> {
        static SLOT: std::sync::OnceLock<std::sync::Arc<crate::store_open::StoreSlot>> =
            std::sync::OnceLock::new();
        SLOT.get_or_init(|| {
            std::sync::Arc::new(crate::store_open::StoreSlot::awaiting_key(
                std::path::Path::new("/nonexistent-broca-test-store"),
                1,
            ))
        })
    }
    fn on_session_deleted(&self, _: &LineageKey) {
        self.route_deletions.fetch_add(1, Ordering::SeqCst);
    }
    fn retire_session_transport(&self, session: &LineageKey) {
        self.retired.lock().unwrap().push(session.clone());
    }

    fn retire_idle_session_transport(&self, session: &LineageKey) {
        self.retired.lock().unwrap().push(session.clone());
    }

    fn retire_all_transports(&self) {
        self.shutdowns.fetch_add(1, Ordering::SeqCst);
    }

    async fn save_cache_evidence(&self, _: tokio::time::Instant) {
        self.cache_saves.fetch_add(1, Ordering::SeqCst);
        if self.stall_cache_save {
            std::future::pending::<()>().await;
        }
    }

    async fn open(
        &self,
        _key: &LineageKey,
        _gen: u64,
        _registry: RegistryHandle,
    ) -> Result<ActorHandle, OpenError> {
        unreachable!("transport invalidation must not open an actor")
    }
}

#[tokio::test]
async fn retained_transport_move_and_deletion_invalidate_without_opening_actors() {
    let opener = Arc::new(TransportOpener::default());
    let registry = LineageRegistry::new(opener.clone());
    let key = key();
    let _guard = registry
        .lock_move_sessions(std::slice::from_ref(&key), false)
        .await
        .unwrap();
    registry.evict_retention_caches(&key);
    assert_eq!(*opener.retired.lock().unwrap(), vec![key.clone(), key]);
    assert_eq!(
        opener.route_deletions.load(Ordering::SeqCst),
        0,
        "post-lease cache eviction cannot tear down a recreated actor's routes"
    );
}

#[tokio::test]
async fn retained_transport_shutdown_invalidates_even_without_open_actors() {
    let opener = Arc::new(TransportOpener::default());
    let registry = LineageRegistry::new(opener.clone());
    assert!(
        registry
            .stop_and_seal_with_budget(std::time::Duration::ZERO, std::time::Duration::from_secs(1))
            .await
    );
    assert_eq!(opener.shutdowns.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn a_stalled_cache_save_cannot_spend_the_rest_of_the_shutdown_budget() {
    use std::time::Duration;
    let opener = Arc::new(TransportOpener {
        stall_cache_save: true,
        ..Default::default()
    });
    let registry = LineageRegistry::new(opener.clone());
    let began = tokio::time::Instant::now();
    let stopped = tokio::time::timeout(
        Duration::from_secs(2),
        registry.stop_and_seal_with_budget(Duration::ZERO, Duration::from_secs(20)),
    )
    .await
    .expect("a stalled diagnostics save cannot delay shutdown");
    assert!(stopped);
    assert_eq!(opener.cache_saves.load(Ordering::SeqCst), 1);
    assert_eq!(began.elapsed(), Duration::from_secs(1));
}

/// An opener whose actors accept nothing: these tests only watch who opened them.
struct GaugeOpener;

#[tokio::test]
async fn request_actor_open_flag_marks_only_the_request_that_opens_it() {
    let registry = LineageRegistry::new(Arc::new(GaugeOpener));
    let key = BindIdentity::new("/tmp/request-open", "agent", "session");

    let (opened, actor_opened) = with_request_actor_opened(registry.actor_for(&key)).await;
    assert!(opened.is_ok());
    assert!(actor_opened, "the request that opens the actor is marked");

    let (existing, actor_opened) = with_request_actor_opened(registry.actor_for(&key)).await;
    assert!(existing.is_ok());
    assert!(!actor_opened, "a request reusing the actor is not marked");
}

#[async_trait]
impl LineageOpener for GaugeOpener {
    /// A session store whose runtime never opens: this opener keeps no sessions.
    fn store_slot(&self) -> &std::sync::Arc<crate::store_open::StoreSlot> {
        static SLOT: std::sync::OnceLock<std::sync::Arc<crate::store_open::StoreSlot>> =
            std::sync::OnceLock::new();
        SLOT.get_or_init(|| {
            std::sync::Arc::new(crate::store_open::StoreSlot::awaiting_key(
                std::path::Path::new("/nonexistent-broca-test-store"),
                1,
            ))
        })
    }
    async fn open(
        &self,
        _key: &LineageKey,
        gen: u64,
        _registry: RegistryHandle,
    ) -> Result<ActorHandle, OpenError> {
        Ok(ActorHandle {
            gen,
            tx: live_channel(),
            session_id: None,
            run_in_flight: Arc::new(AtomicU64::new(0)),
            first_episode: Arc::new(std::sync::OnceLock::new()),
        })
    }
}

/// A command channel whose actor stays alive, reading and ignoring every command, until the
/// last handle to it is gone.
fn live_channel() -> mpsc::Sender<crate::actor::LineageCmd> {
    let (tx, mut rx) = mpsc::channel(1);
    tokio::spawn(async move { while rx.recv().await.is_some() {} });
    tx
}

/// How an actor that ends before its opener publishes it leaves: clearing its slot, as at a
/// stop, or closing it, as at an idle close or its session's expiry.
#[derive(Clone, Copy, Debug)]
enum EarlyExit {
    Finalized,
    Closed,
}

/// Opens actors that end before the opener returns, the first time only; later actors live.
struct EndsBeforePublishOpener {
    exit: EarlyExit,
    opens: AtomicU64,
}

#[async_trait]
impl LineageOpener for EndsBeforePublishOpener {
    /// A session store whose runtime never opens: this opener keeps no sessions.
    fn store_slot(&self) -> &std::sync::Arc<crate::store_open::StoreSlot> {
        static SLOT: std::sync::OnceLock<std::sync::Arc<crate::store_open::StoreSlot>> =
            std::sync::OnceLock::new();
        SLOT.get_or_init(|| {
            std::sync::Arc::new(crate::store_open::StoreSlot::awaiting_key(
                std::path::Path::new("/nonexistent-broca-test-store"),
                1,
            ))
        })
    }
    async fn open(
        &self,
        key: &LineageKey,
        gen: u64,
        registry: RegistryHandle,
    ) -> Result<ActorHandle, OpenError> {
        if self.opens.fetch_add(1, Ordering::SeqCst) > 0 {
            return Ok(ActorHandle {
                gen,
                tx: live_channel(),
                session_id: None,
                run_in_flight: Arc::new(AtomicU64::new(0)),
                first_episode: Arc::new(std::sync::OnceLock::new()),
            });
        }
        // The actor's whole life, run to its end before the opener returns.
        let (tx, rx) = mpsc::channel(1);
        match self.exit {
            EarlyExit::Finalized => registry.finalize_exit(key, gen),
            EarlyExit::Closed => {
                if let Some(close) = registry.begin_close(key, gen) {
                    close.commit();
                }
            }
        }
        drop(rx);
        Ok(ActorHandle {
            gen,
            tx,
            session_id: None,
            run_in_flight: Arc::new(AtomicU64::new(0)),
            first_episode: Arc::new(std::sync::OnceLock::new()),
        })
    }
}

/// An actor that ends before its opener publishes it is never published: the session's
/// slot is left clear, and the next caller opens a live actor instead of retrying a closed
/// channel forever.
#[tokio::test]
async fn an_actor_ending_before_it_is_published_leaves_no_open_slot() {
    for exit in [EarlyExit::Finalized, EarlyExit::Closed] {
        let opener = Arc::new(EndsBeforePublishOpener {
            exit,
            opens: AtomicU64::new(0),
        });
        let registry = LineageRegistry::new(opener.clone());
        let session = key();
        let _ = registry.actor_for(&session).await;
        assert_eq!(registry.slot_state(&session), None, "{exit:?}");
        let handle = tokio::time::timeout(
            broca_test_support::EVENT_HANG_GUARD,
            registry.actor_for(&session),
        )
        .await
        .expect("the next open is bounded")
        .expect("the next open succeeds");
        assert!(!handle.tx.is_closed(), "{exit:?}: a live actor");
        assert_eq!(opener.opens.load(Ordering::SeqCst), 2, "{exit:?}");
    }
}

/// A slot left open on an actor that is gone is cleared by the next caller, which opens a
/// live actor in its place.
#[tokio::test]
async fn a_slot_open_on_a_gone_actor_is_opened_afresh() {
    let opener = Arc::new(EndsBeforePublishOpener {
        exit: EarlyExit::Finalized,
        opens: AtomicU64::new(1),
    });
    let registry = LineageRegistry::new(opener.clone());
    let session = key();
    let (dead, _) = mpsc::channel(1);
    registry.inner.slots.lock().unwrap().insert(
        session.clone(),
        Entry::Open {
            gen: 1,
            handle: ActorHandle {
                gen: 1,
                tx: dead,
                session_id: None,
                run_in_flight: Arc::new(AtomicU64::new(0)),
                first_episode: Arc::new(std::sync::OnceLock::new()),
            },
        },
    );
    let handle = registry.actor_for(&session).await.unwrap();
    assert!(!handle.tx.is_closed());
    assert_eq!(opener.opens.load(Ordering::SeqCst), 2);
}

fn key() -> LineageKey {
    BindIdentity::new("/tmp/x", "runner", "s1")
}

#[test]
fn slot_counts_report_each_slot_state() {
    let reg = LineageRegistry::new(Arc::new(NeverOpener));
    let open_key = BindIdentity::new("/tmp/x", "runner", "open");
    let opening_key = BindIdentity::new("/tmp/x", "runner", "opening");
    let closing_key = BindIdentity::new("/tmp/x", "runner", "closing");
    let open_gen = reg.inner.next_gen.fetch_add(1, Ordering::SeqCst);
    let (ready, _ready_rx) = broadcast::channel(1);
    let (done, _done_rx) = broadcast::channel(1);
    let (dummy_tx, _rx) = mpsc::channel(1);

    let mut slots = reg.inner.slots.lock().unwrap();
    slots.insert(
        opening_key,
        Entry::Opening {
            gen: 1,
            creates: false,
            ready,
        },
    );
    slots.insert(
        open_key,
        Entry::Open {
            gen: open_gen,
            handle: ActorHandle {
                gen: open_gen,
                tx: dummy_tx,
                session_id: None,
                run_in_flight: Arc::new(AtomicU64::new(0)),
                first_episode: Arc::new(std::sync::OnceLock::new()),
            },
        },
    );
    slots.insert(closing_key, Entry::Closing { gen: 3, done });
    drop(slots);

    assert_eq!(
        reg.slot_counts(),
        SlotCounts {
            open: 1,
            opening: 1,
            closing: 1,
            runs_in_flight: 0,
            batches_in_flight: 0,
        }
    );
}

#[test]
fn dropping_an_unresolved_close_token_clears_the_closing_slot() {
    // A panic between begin_close and commit drops the CloseToken without commit/abort.
    // Its Drop must clear the `Closing` slot, or the session stays stuck Closing forever
    // (every future open of it would block on a Closing slot that never resolves).
    let reg = LineageRegistry::new(Arc::new(NeverOpener));
    let k = key();
    let gen = reg.inner.next_gen.fetch_add(1, Ordering::SeqCst);
    // Seed an Open slot at `gen`, then begin closing it.
    let (dummy_tx, _rx) = mpsc::channel(1);
    reg.inner.slots.lock().unwrap().insert(
        k.clone(),
        Entry::Open {
            gen,
            handle: ActorHandle {
                gen,
                tx: dummy_tx,
                session_id: None,
                run_in_flight: Arc::new(AtomicU64::new(0)),
                first_episode: Arc::new(std::sync::OnceLock::new()),
            },
        },
    );
    let token = reg.handle().begin_close(&k, gen).expect("began close");
    assert_eq!(reg.slot_state(&k), Some("closing"));
    // Drop WITHOUT commit/abort (simulates a panic mid-teardown).
    drop(token);
    assert_eq!(
        reg.slot_state(&k),
        None,
        "dropping an unresolved CloseToken clears the Closing slot (treated as commit)"
    );
}

/// A closed actor's report of what held its session open goes with its slot, so a registry
/// serving many short-lived sessions keeps nothing for those that closed.
#[test]
fn an_idle_close_forgets_what_held_the_session_open() {
    let reg = LineageRegistry::new(Arc::new(NeverOpener));
    for commit in [true, false] {
        let k = key();
        let gen = reg.inner.next_gen.fetch_add(1, Ordering::SeqCst);
        let (dummy_tx, _rx) = mpsc::channel(1);
        reg.inner.slots.lock().unwrap().insert(
            k.clone(),
            Entry::Open {
                gen,
                handle: ActorHandle {
                    gen,
                    tx: dummy_tx,
                    session_id: None,
                    run_in_flight: Arc::new(AtomicU64::new(0)),
                    first_episode: Arc::new(std::sync::OnceLock::new()),
                },
            },
        );
        assert!(reg.handle().note_idle_holds(&k, gen, Vec::new()));
        assert!(reg.inner.actor_idle_holds.lock().unwrap().contains_key(&k));
        let token = reg.handle().begin_close(&k, gen).expect("began close");
        if commit {
            token.commit();
        } else {
            drop(token);
        }
        assert_eq!(reg.slot_state(&k), None);
        assert!(
            reg.inner.actor_idle_holds.lock().unwrap().is_empty(),
            "commit={commit}: the closed actor's holds are forgotten"
        );
    }
}

struct LeaseHeldOpener {
    calls: Arc<std::sync::atomic::AtomicU64>,
}

#[async_trait]
impl LineageOpener for LeaseHeldOpener {
    /// A session store whose runtime never opens: this opener keeps no sessions.
    fn store_slot(&self) -> &std::sync::Arc<crate::store_open::StoreSlot> {
        static SLOT: std::sync::OnceLock<std::sync::Arc<crate::store_open::StoreSlot>> =
            std::sync::OnceLock::new();
        SLOT.get_or_init(|| {
            std::sync::Arc::new(crate::store_open::StoreSlot::awaiting_key(
                std::path::Path::new("/nonexistent-broca-test-store"),
                1,
            ))
        })
    }
    async fn open(
        &self,
        key: &LineageKey,
        _gen: u64,
        _registry: RegistryHandle,
    ) -> Result<ActorHandle, OpenError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Err(OpenError::LeaseHeld(key.session.clone()))
    }
}

#[test]
fn lease_held_open_error_is_returned_without_retrying() {
    let calls = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let registry = LineageRegistry::new(Arc::new(LeaseHeldOpener {
        calls: calls.clone(),
    }));
    let session = key();
    let registry_for_op = registry.clone();
    let session_for_op = session.clone();
    let (result_tx, result_rx) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("build test runtime");
        let result = runtime
            .block_on(registry_for_op.actor_for(&session_for_op))
            .map(|_| ());
        let _ = result_tx.send(result);
    });

    let error = result_rx
        .recv_timeout(Duration::from_millis(500))
        .expect("a permanent open error must return instead of hot-spinning")
        .expect_err("the held lease must be surfaced");
    worker.join().expect("open-error worker joins");

    assert!(matches!(error, OpenError::LeaseHeld(ref held) if held == "s1"));
    assert_eq!(calls.load(Ordering::SeqCst), 1, "open is not hot-retried");
    assert_eq!(registry.slot_state(&session), None);
}

struct GatedOpener {
    park: std::sync::Arc<std::sync::atomic::AtomicBool>,
    release: std::sync::Arc<tokio::sync::Notify>,
}

#[async_trait]
impl LineageOpener for GatedOpener {
    /// A session store whose runtime never opens: this opener keeps no sessions.
    fn store_slot(&self) -> &std::sync::Arc<crate::store_open::StoreSlot> {
        static SLOT: std::sync::OnceLock<std::sync::Arc<crate::store_open::StoreSlot>> =
            std::sync::OnceLock::new();
        SLOT.get_or_init(|| {
            std::sync::Arc::new(crate::store_open::StoreSlot::awaiting_key(
                std::path::Path::new("/nonexistent-broca-test-store"),
                1,
            ))
        })
    }
    async fn open(
        &self,
        _key: &LineageKey,
        gen: u64,
        _registry: RegistryHandle,
    ) -> Result<ActorHandle, OpenError> {
        while self.park.load(std::sync::atomic::Ordering::SeqCst) {
            self.release.notified().await;
        }
        Ok(ActorHandle {
            gen,
            tx: live_channel(),
            session_id: None,
            run_in_flight: Arc::new(AtomicU64::new(0)),
            first_episode: Arc::new(std::sync::OnceLock::new()),
        })
    }
}

#[tokio::test]
async fn closing_slot_retries_then_reopens() {
    let park = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let release = Arc::new(tokio::sync::Notify::new());
    let registry = LineageRegistry::new(Arc::new(GatedOpener { park, release }));
    let session = key();
    let (done, _done_rx) = broadcast::channel(1);
    registry.inner.slots.lock().unwrap().insert(
        session.clone(),
        Entry::Closing {
            gen: 1,
            done: done.clone(),
        },
    );

    let registry_for_open = registry.clone();
    let session_for_open = session.clone();
    let open = tokio::spawn(async move { registry_for_open.actor_for(&session_for_open).await });
    tokio::time::sleep(Duration::from_millis(10)).await;
    registry.inner.slots.lock().unwrap().remove(&session);
    let _ = done.send(());

    let handle = tokio::time::timeout(Duration::from_secs(1), open)
        .await
        .expect("close/reopen retry is bounded")
        .expect("actor_for task joins")
        .expect("transient Closing state recovers");
    assert!(handle.gen > 0);
    assert_eq!(registry.slot_state(&session), Some("open"));
}

/// If `actor_for` is aborted mid-open, `OpenGuard` must clear the `Opening` slot so a
/// later `actor_for` completes (not hang forever). Revert `OpenGuard` to reproduce the hang.
#[tokio::test]
async fn opening_abort_clears_slot_and_next_actor_for_completes() {
    let park = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
    let release = std::sync::Arc::new(tokio::sync::Notify::new());
    let reg = LineageRegistry::new(Arc::new(GatedOpener {
        park: park.clone(),
        release: release.clone(),
    }));
    let k = key();

    let reg2 = reg.clone();
    let k_open = k.clone();
    let open_task = tokio::spawn(async move { reg2.actor_for(&k_open).await });

    for _ in 0..100 {
        tokio::time::sleep(Duration::from_millis(5)).await;
        if reg.slot_state(&k) == Some("opening") {
            break;
        }
    }
    assert_eq!(reg.slot_state(&k), Some("opening"));

    open_task.abort();
    let _ = open_task.await;

    for _ in 0..100 {
        tokio::time::sleep(Duration::from_millis(5)).await;
        if reg.slot_state(&k).is_none() {
            break;
        }
    }
    assert_eq!(
        reg.slot_state(&k),
        None,
        "Opening slot must be cleared when opener task is aborted"
    );

    park.store(false, std::sync::atomic::Ordering::SeqCst);
    release.notify_waiters();

    let handle = tokio::time::timeout(Duration::from_secs(2), reg.actor_for(&k))
        .await
        .expect("second actor_for must not hang on a stranded Opening slot")
        .expect("second open succeeds");
    assert!(handle.gen > 0);
    assert_eq!(reg.slot_counts().opening, 0);
    assert_eq!(reg.slot_counts().open, 1);
}

/// The property an operator relies on: a session that EXISTS is not a session that is
/// WORKING. If these two ever report the same number the gauge has stopped answering its own
/// question, and the failure is silent because both readings look reasonable.
#[tokio::test]
async fn an_open_but_idle_session_counts_as_open_and_not_in_flight() {
    let registry = LineageRegistry::new(Arc::new(NeverOpener));
    let handle = ActorHandle {
        gen: 1,
        tx: mpsc::channel(1).0,
        session_id: None,
        run_in_flight: Arc::new(AtomicU64::new(0)),
        first_episode: Arc::new(std::sync::OnceLock::new()),
    };
    registry
        .inner
        .slots
        .lock()
        .unwrap()
        .insert(test_key("idle"), Entry::Open { gen: 1, handle });

    let counts = registry.slot_counts();
    assert_eq!(counts.open, 1, "the session exists");
    assert_eq!(
        counts.runs_in_flight, 0,
        "an idle session must not read as running -- that is the reading a restart decision \
         is made on"
    );
}

#[tokio::test]
async fn a_session_driving_a_run_counts_in_flight() {
    let registry = LineageRegistry::new(Arc::new(NeverOpener));
    let gauge = Arc::new(AtomicU64::new(0));
    let handle = ActorHandle {
        gen: 1,
        tx: mpsc::channel(1).0,
        session_id: None,
        run_in_flight: Arc::clone(&gauge),
        first_episode: Arc::new(std::sync::OnceLock::new()),
    };
    registry
        .inner
        .slots
        .lock()
        .unwrap()
        .insert(test_key("busy"), Entry::Open { gen: 1, handle });

    assert_eq!(registry.slot_counts().runs_in_flight, 0);
    // The actor owns this write; simulating it here keeps the test on the registry's read.
    gauge.store(1, Ordering::Relaxed);
    assert_eq!(
        registry.slot_counts().runs_in_flight,
        1,
        "the gauge is shared, so the registry sees the actor's transition without asking it"
    );
}

fn test_key(name: &str) -> LineageKey {
    BindIdentity::new(std::path::PathBuf::from("/tmp").join(name), "runner", name)
}
