use super::*;
use crate::registry::with_request_actor_opened;
use broca_core::{lease_key_for, LeaseStore};
use broca_test_support::{wait_until, EVENT_HANG_GUARD};
use std::sync::atomic::AtomicBool;
use std::sync::Mutex;
use tokio::sync::Notify;

/// Pause the winning open after send preflight and after claiming its registry slot. The real
/// opener still decides whether the head is present and whether it can create under its lease.
struct WinningOpen {
    opener: Arc<DefaultOpener<FileLeaseStore>>,
    pause: AtomicBool,
    entered: Notify,
    resume: Notify,
    checks: Mutex<Vec<(usize, usize)>>,
    reopen_once: Mutex<Option<FileLeaseStore>>,
}

impl WinningOpen {
    fn attach(rig: &mut Rig, pause: bool) -> Arc<Self> {
        let opener = Arc::new(Self {
            opener: rig.opener.clone(),
            pause: AtomicBool::new(pause),
            entered: Notify::new(),
            resume: Notify::new(),
            checks: Mutex::default(),
            reopen_once: Mutex::default(),
        });
        rig.registry = LineageRegistry::new(opener.clone());
        opener
    }

    async fn entered(&self) {
        tokio::time::timeout(EVENT_HANG_GUARD, self.entered.notified())
            .await
            .unwrap();
    }
}

#[async_trait::async_trait]
impl LineageOpener for WinningOpen {
    fn store_slot(&self) -> &Arc<StoreSlot> {
        self.opener.store_slot()
    }

    async fn open(
        &self,
        key: &BindIdentity,
        gen: u64,
        registry: RegistryHandle,
    ) -> Result<ActorHandle, OpenError> {
        self.opener.open(key, gen, registry).await
    }

    async fn open_for_status(
        &self,
        key: &BindIdentity,
        gen: u64,
        registry: RegistryHandle,
    ) -> Result<ActorHandle, OpenError> {
        self.opener.open_for_status(key, gen, registry).await
    }

    async fn open_with_creation_check(
        &self,
        key: &BindIdentity,
        gen: u64,
        registry: RegistryHandle,
        retention: Option<u64>,
        session_class: Option<String>,
        check: &CreationCheck<'_>,
    ) -> Result<Option<ActorHandle>, OpenError> {
        if self.pause.swap(false, Ordering::Relaxed) {
            self.entered.notify_one();
            tokio::time::timeout(EVENT_HANG_GUARD, self.resume.notified())
                .await
                .unwrap();
        }
        let observe = |store: &StoreRuntime| {
            let hit = check(store);
            self.checks
                .lock()
                .unwrap()
                .push(store.outgoing_receipt_counts());
            hit
        };
        let reopen = self.reopen_once.lock().unwrap().take();
        if let Some(leases) = reopen {
            // Exercise the real submission retry without writing a frame for the stand-in actor.
            // Its first decision sees no head and consumes this pass's creation eligibility.
            let lease = leases.acquire(&lease_key_for(key)).unwrap();
            let store = self.store_slot().creating_runtime().unwrap();
            assert!(!store.holds(key).unwrap());
            assert!(registry.take_store_eligible(key, gen).is_some());
            assert!(!observe(&store));
            let (tx, mut commands) = tokio::sync::mpsc::channel(1);
            let key = key.clone();
            tokio::spawn(async move {
                let command = commands.recv().await.unwrap();
                let closing = registry.begin_close(&key, gen).unwrap();
                drop(lease);
                closing.commit();
                crate::store_actor::reopen(command);
            });
            return Ok(Some(ActorHandle {
                session_id: None,
                gen,
                tx,
                run_in_flight: Arc::default(),
                first_episode: Arc::default(),
            }));
        }
        self.opener
            .open_with_creation_check(key, gen, registry, retention, session_class, &observe)
            .await
    }
}

fn displaced_internal(chat: &BindIdentity) -> SendRequest {
    let mut input = photo("displaced work", &[]);
    input.scope = SendScope::Internal;
    send(chat, "displaced", input)
}

fn launch(
    registry: &LineageRegistry,
    req: SendRequest,
) -> tokio::task::JoinHandle<(Result<crate::serve::SendResponse, ServeError>, bool)> {
    let registry = registry.clone();
    tokio::spawn(async move { with_request_actor_opened(ServeHandler::send(&registry, req)).await })
}

async fn waiting(rig: &Rig, count: usize) {
    wait_until("requests to coalesce on the winning open", || async {
        let waiters = rig.registry.opening_waiters(&rig.guarded);
        if waiters == count {
            Ok(())
        } else {
            Err(format!("{waiters} waiters"))
        }
    })
    .await;
}

fn assert_displaced((result, opened): (Result<crate::serve::SendResponse, ServeError>, bool)) {
    assert!(
        matches!(result, Err(ServeError::ReplacedChatOutcomeUnknown)),
        "{result:?}"
    );
    assert!(!opened);
}

#[tokio::test]
async fn displaced_lease_waiters_retry_with_their_own_creation_rights() {
    let mut rig = Rig::new(None).await;
    let gate = WinningOpen::attach(&mut rig, true);
    let key = &rig.guarded;
    let retry = launch(&rig.registry, displaced_internal(key));
    gate.entered().await;

    // Both wait on the same Opening slot. Drive the status waiter first after release so it
    // observes the missing chat, not a chat the fresh waiter has since created.
    let mut read = Box::pin(rig.registry.actor_for_mode(key, None, None, true, None));
    assert!(futures::poll!(&mut read).is_pending());
    let fresh = send(key, "distinct", photo("distinct work", &[]));
    let mut create = Box::pin(with_request_actor_opened(ServeHandler::send(
        &rig.registry,
        fresh,
    )));
    assert!(futures::poll!(&mut create).is_pending());
    assert_eq!(rig.registry.opening_waiters(key), 2);

    gate.resume.notify_one();
    assert_displaced(retry.await.unwrap());
    assert!(matches!(
        tokio::time::timeout(EVENT_HANG_GUARD, read).await.unwrap(),
        Err(OpenError::UnknownSession)
    ));
    assert!(!rig.runtime.holds(key).unwrap());
    assert!(rig.provider.calls().is_empty());
    let (fresh, opened) = tokio::time::timeout(EVENT_HANG_GUARD, create)
        .await
        .unwrap();
    let crate::serve::SendResponse::Active { run_id, .. } = fresh.unwrap() else {
        panic!("the distinct request should start an idle chat");
    };
    assert!(opened);
    idle(&rig.registry, key).await;
    assert_eq!(rig.provider.calls().len(), 1);
    // Both creation decisions and the fresh actor check fingerprint; only attaching the
    // fresh actor adds a selection that does not fingerprint.
    assert_eq!(rig.runtime.outgoing_receipt_counts(), (3, 3));
    let operations = rig.runtime.current_view(key).await.unwrap().unwrap();
    let runs: Vec<_> = operations
        .records_from(0)
        .await
        .unwrap()
        .into_iter()
        .filter_map(|(_, record)| match record {
            broca_session_store::record::Record::RunStart(start) => Some(start.run_id),
            _ => None,
        })
        .collect();
    assert_eq!(runs, [run_id]);
    drop(operations);
    drop(gate);
    rig.close().await;
}

#[tokio::test]
async fn displaced_lease_two_hits_do_not_create_even_with_a_shared_open() {
    let mut rig = Rig::new(None).await;
    let gate = WinningOpen::attach(&mut rig, true);
    let first = launch(&rig.registry, displaced_internal(&rig.guarded));
    gate.entered().await;
    let second = launch(&rig.registry, displaced_internal(&rig.guarded));
    waiting(&rig, 1).await;
    gate.resume.notify_one();
    assert_displaced(first.await.unwrap());
    assert_displaced(second.await.unwrap());
    assert_eq!(*gate.checks.lock().unwrap(), [(1, 1), (2, 2)]);
    rig.assert_absent(&rig.guarded);
    drop(gate);
    rig.close().await;
}

#[tokio::test]
async fn displaced_lease_cancelled_winner_releases_its_slot_and_creation_rights() {
    let mut rig = Rig::new(None).await;
    let gate = WinningOpen::attach(&mut rig, true);
    let key = &rig.guarded;
    let first = launch(&rig.registry, displaced_internal(key));
    gate.entered().await;
    let fresh = send(key, "distinct", photo("distinct work", &[]));
    let waiting_send = launch(&rig.registry, fresh.clone());
    waiting(&rig, 1).await;
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());
    let (cancelled_open, opened) = waiting_send.await.unwrap();
    assert!(
        matches!(cancelled_open, Err(ServeError::Open(ref msg, _)) if msg.contains("open cancelled")),
        "{cancelled_open:?}"
    );
    assert!(!opened);
    rig.assert_absent(key);
    assert!(gate.checks.lock().unwrap().is_empty());
    let (created, opened) = launch(&rig.registry, fresh).await.unwrap();
    created.unwrap();
    assert!(opened);
    idle(&rig.registry, key).await;
    assert_eq!(rig.provider.calls().len(), 1);
    drop(gate);
    rig.close().await;
}

#[tokio::test]
async fn displaced_lease_counts_one_selection_per_absent_submission_pass() {
    for passes in [1, 2] {
        let mut rig = Rig::new(None).await;
        let opener = WinningOpen::attach(&mut rig, false);
        if passes == 2 {
            *opener.reopen_once.lock().unwrap() = Some(FileLeaseStore::new(rig.dir.join("leases")));
        }
        let key = &rig.unrelated;
        assert_eq!(rig.runtime.outgoing_receipt_counts(), (0, 0));
        let (created, opened) = launch(&rig.registry, send(key, "new", photo("new work", &[])))
            .await
            .unwrap();
        created.unwrap();
        assert!(opened);
        idle(&rig.registry, key).await;
        let checks: Vec<_> = (1..=passes).map(|pass| (pass, 0)).collect();
        assert_eq!(*opener.checks.lock().unwrap(), checks);
        assert_eq!(
            rig.runtime.outgoing_receipt_counts(),
            (passes + 1, 0),
            "one extra selection attaches the new actor"
        );
        assert_eq!(rig.provider.calls().len(), 1);
        drop(opener);
        rig.close().await;
    }
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn displaced_lease_checks_after_expiry_without_creating_a_frame() {
    use broca_core::scope_admission::ScopeRefusal;

    const NOW: u64 = 1_700_000_000_000;
    const RETENTION: u64 = 60;
    for (reserved, wrong_owner) in [(false, false), (true, false), (false, true)] {
        let mut rig = Rig::with_runs(None, 2).await;
        let clock_file = rig.dir.join("test-clock");
        std::fs::write(&clock_file, json!({"now_ms": NOW}).to_string()).unwrap();
        let service = Arc::new(
            crate::retention::RetentionService::new(
                &rig.dir,
                Arc::new(FileLeaseStore::new(rig.dir.join("leases"))),
            )
            .unwrap(),
        );
        rig.registry.set_retention_service(service.clone());
        let mut seed = send(&rig.guarded, "old", photo("before expiry", &[]));
        // A bind reserves only a new address, so reserve the seed's own scope before it runs.
        let inventory = Inventory::open(&rig.dir, &rig.dir);
        let reservation = reserved.then(|| {
            let SendScope::Stamped(stamp) = &seed.request.scope else {
                unreachable!("the seed is scoped");
            };
            ScopeReservation {
                owner: stamp.scope.owner.clone(),
                scope_ref: stamp.scope.scope_ref.clone(),
            }
        });
        if let Some(reservation) = &reservation {
            inventory.reserve(&rig.guarded, Some(reservation));
            rig.registry
                .set_session_address_inventory(inventory.store.clone());
        }
        seed.retention = Some(RETENTION);
        ServeHandler::send(&rig.registry, seed).await.unwrap();
        idle(&rig.registry, &rig.guarded).await;
        assert!(rig.registry.stop_and_seal().await);

        let gate = WinningOpen::attach(&mut rig, true);
        rig.registry.set_retention_service(service.clone());
        if reserved {
            rig.registry
                .set_session_address_inventory(inventory.store.clone());
        }
        let key = &rig.guarded;
        assert_eq!(
            rig.registry.scope_reservation(key).await.unwrap(),
            reservation
        );
        let upload = rig.upload(key);
        let mut req = send(key, "displaced", photo("retry after expiry", &[&upload]));
        if reserved {
            let SendScope::Stamped(stamp) = &mut req.request.scope else {
                unreachable!("the retry is scoped");
            };
            stamp.scope.scope_ref = "another-scope".into();
        }
        if wrong_owner {
            req.request.scope = head_scope(principal("another-owner"));
            req.request.tools = request("").tools;
        }
        let before = rig.runtime.outgoing_receipt_counts();
        let trying = launch(&rig.registry, req);
        gate.entered().await;
        assert!(rig.runtime.holds(key).unwrap());
        assert_eq!(rig.runtime.outgoing_receipt_counts(), before);
        let deadline = NOW + RETENTION * 1000;
        std::fs::write(clock_file, json!({"now_ms": deadline}).to_string()).unwrap();
        assert!(service.clock.refresh().unwrap());
        gate.resume.notify_one();

        let (error, opened) = trying.await.unwrap();
        assert_eq!(
            rig.registry.scope_reservation(key).await.unwrap(),
            reservation
        );
        match (reserved, wrong_owner) {
            (true, _) => assert!(
                matches!(error, Err(ServeError::ScopeRefused(ScopeRefusal::OwnerMismatch(ref mismatch))) if matches!(**mismatch, OwnerMismatch::Reserved { .. })),
                "{error:?}"
            ),
            (_, true) => assert!(
                matches!(error, Err(ServeError::ScopeRefused(ScopeRefusal::OwnerMismatch(ref mismatch))) if matches!(**mismatch, OwnerMismatch::NotTheOwner { .. })),
                "{error:?}"
            ),
            _ => assert!(
                matches!(error, Err(ServeError::ReplacedChatOutcomeUnknown)),
                "{error:?}"
            ),
        }
        assert!(!opened);
        assert_eq!(
            rig.runtime.outgoing_receipt_counts(),
            (before.0 + 1, before.1 + 1)
        );
        assert_eq!(
            rig.runtime.expiry_markers(key).unwrap()[0].expired_at_ms,
            deadline
        );
        rig.assert_no_chat(key);
        rig.assert_upload_unspent(&upload);
        assert_eq!(rig.provider.calls().len(), 1, "only the old chat ran");
        drop(inventory);
        drop(gate);
        drop(service);
        rig.close().await;
    }
}
