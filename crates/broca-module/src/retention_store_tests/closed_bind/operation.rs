use std::io;
use std::sync::atomic::AtomicUsize;

use broca_core::payer_observation::{
    ObservedPayer, OrdinaryPayer, PayerObservation, PayerObservationKind,
};
use broca_session_store::backend::before_next_log_sync_for_test;
use broca_test_support::EVENT_HANG_GUARD;
use cortexkit_role_llm_runner::BillingOwner;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::*;
use crate::registry::ClosedBindPublication;
use crate::session_cmd::{OwnerPayerObservation, OwnerPayerReply};
use crate::store_open::closed_payer::Probe;

#[path = "operation/admission_races.rs"]
mod admission_races;
#[path = "operation/contention.rs"]
mod contention;
#[path = "operation/cost.rs"]
mod cost;
#[path = "operation/cuts.rs"]
mod cuts;
#[path = "operation/incomplete.rs"]
mod incomplete;
#[path = "operation/io_stalls.rs"]
mod io_stalls;
#[path = "operation/policy.rs"]
mod policy;
#[path = "operation/publication.rs"]
mod publication;
#[path = "operation/recheck.rs"]
mod recheck;
#[path = "operation/retry_sync.rs"]
mod retry_sync;
#[path = "operation/shutdown_races.rs"]
mod shutdown_races;
#[path = "operation/torn_append.rs"]
mod torn_append;
#[path = "operation/vetoes.rs"]
mod vetoes;

const CLASS: StorageClass = StorageClass::Ordinary;

fn linked(id: &str) -> PayerObservationKind {
    PayerObservationKind::Live {
        epoch: 1,
        payer: ObservedPayer::Linked(BillingOwner::from_stamp(
            Some(id),
            None,
            Some("project"),
            true,
        )),
    }
}

fn ordinary() -> PayerObservationKind {
    PayerObservationKind::Live {
        epoch: 1,
        payer: ObservedPayer::Ordinary(OrdinaryPayer::Comparable(BillingOwner::from_stamp(
            Some("presented"),
            None,
            Some("another-project"),
            false,
        ))),
    }
}

fn old(linked: bool) -> BillingBinding {
    BillingBinding::initial(linked, Some("stored".into()), Some("project".into()), 0).unwrap()
}

async fn seed(
    rig: &Rig,
    class: StorageClass,
    key: &BindIdentity,
    stamp: &BindScope,
    binding: Option<BillingBinding>,
    extra: Option<Record>,
) {
    let records: Vec<_> = binding
        .map(Record::BillingBinding)
        .into_iter()
        .chain(episode("first", Some(stamp), Some(SECONDS), ENDED_MS))
        .chain(extra)
        .collect();
    rig.seed_in(class, key, &records, false).await;
}

async fn seed_kept(rig: &Rig, key: &BindIdentity, stamp: &BindScope, binding: &BillingBinding) {
    // The real actor honors legacy retention seconds even in this root. Keep the fixture
    // independent of expiry so stopping the actor leaves its log available to inspect.
    let records: Vec<_> = std::iter::once(Record::BillingBinding(binding.clone()))
        .chain(episode("first", Some(stamp), None, ENDED_MS))
        .collect();
    rig.seed_in(CLASS, key, &records, false).await;
}

fn request(
    auth: &ClosedBindAuthorization,
    stamp: &BindScope,
    kind: PayerObservationKind,
    window: Duration,
) -> OwnerPayerObservation {
    OwnerPayerObservation {
        identity: auth.target().key().clone(),
        session_id: auth
            .stored()
            .map_or(Id128([0; 16]), |stored| stored.session_id()),
        principal: stamp.scope.owner.clone(),
        presented: stamp.clone(),
        observation: PayerObservation::from_service(
            stamp.scope.clone(),
            Instant::now() + window,
            kind,
        ),
    }
}

async fn submit(
    registry: &LineageRegistry,
    auth: ClosedBindAuthorization,
    stamp: &BindScope,
    kind: PayerObservationKind,
) -> Result<ClosedBindPublication, OwnerPayerReply> {
    let cmd = request(&auth, stamp, kind, EVENT_HANG_GUARD);
    registry
        .observe_closed_owner_payer(auth, cmd, None, CancellationToken::new())
        .await
}

async fn publish(
    registry: &LineageRegistry,
    ready: ClosedBindPublication,
    status: OwnerPayerReply,
) {
    assert_eq!(ready.payer_status(), Some(status));
    let (replaced, release) = registry.publish_closed_bind(ready, || 23).unwrap();
    assert_eq!(replaced, 23);
    release.wait().await.unwrap();
}

fn assert_held(registry: &LineageRegistry, key: &BindIdentity) {
    assert!(registry.closed_payer_gate_held_for_test(key));
    assert!(registry.try_recovery_lease(key).is_none());
    assert!(registry.slot_state(key).is_none());
}

fn assert_released(registry: &LineageRegistry, key: &BindIdentity) {
    assert!(!registry.closed_payer_gate_held_for_test(key));
    assert!(registry.try_recovery_lease(key).is_some());
}

fn reads(rig: &Rig) -> (usize, usize) {
    (
        rig.runtime.head_reads.load(Ordering::Relaxed),
        rig.runtime.log_reads.load(Ordering::Relaxed),
    )
}

fn delta(before: (usize, usize), after: (usize, usize)) -> (usize, usize) {
    (after.0 - before.0, after.1 - before.1)
}

fn log_file(rig: &Rig, class: StorageClass, key: &BindIdentity, log: Id128) -> PathBuf {
    class
        .store_root(&rig.root)
        .join("logs")
        .join(addr(key).0)
        .join(broca_session_store::codec::hex(&log.0))
}

fn sync_counter(rig: &Rig, class: StorageClass) -> Arc<AtomicUsize> {
    let root = class.store_root(&rig.root);
    let count = Arc::new(AtomicUsize::new(0));
    arm_counter(root, count.clone());
    count
}

fn arm_counter(root: PathBuf, count: Arc<AtomicUsize>) {
    before_next_log_sync_for_test(root.clone(), move || {
        count.fetch_add(1, Ordering::Relaxed);
        arm_counter(root, count);
        Ok(())
    });
}

#[tokio::test]
async fn closed_bind_operation_ordinary_match_confirms_once_with_no_writer_or_load() {
    let rig = Rig::new("closed-match-cost", Duration::from_secs(600)).await;
    let key = rig.key("ordinary");
    let scope = stamped("owner");
    seed(&rig, CLASS, &key, &scope, Some(old(false)), None).await;
    let position_before = position(&rig, CLASS, &key).await;
    let head_before = std::fs::read(head_file(&rig, CLASS, &key)).unwrap();
    let syncs = sync_counter(&rig, CLASS);
    for (cold, step1_reads) in [(true, (3, 1)), (false, (1, 0))] {
        rig.runtime.closed_payer_test.take_probes();
        let before = reads(&rig);
        let auth = bind(&rig.registry, &key, &scope).await;
        let after = reads(&rig);
        let probes = rig.runtime.closed_payer_test.take_probes();
        assert_eq!(auth.read(), ClosedOwnerRead::SameOwner);
        assert_eq!(delta(before, after), step1_reads, "step 1, cold={cold}");
        assert_eq!(
            probes
                .iter()
                .filter(|&&e| e == Probe::ProjectionSlot)
                .count(),
            usize::from(cold)
        );
        assert!(!probes.contains(&Probe::ExpirySlot));
        assert_eq!(
            probes
                .iter()
                .filter(|&&e| e == Probe::AuthorizationLogEnd)
                .count(),
            if cold { 2 } else { 1 }
        );
        let prev_syncs = syncs.load(Ordering::Relaxed);
        let ready = submit(&rig.registry, auth, &scope, ordinary())
            .await
            .unwrap();
        assert_held(&rig.registry, &key);
        publish(&rig.registry, ready, OwnerPayerReply::Matched).await;
        assert_eq!(syncs.load(Ordering::Relaxed) - prev_syncs, 1);
        assert_eq!(delta(after, reads(&rig)), (1, 0));
        assert_eq!(
            rig.runtime.closed_payer_test.take_probes(),
            [
                Probe::OwnedTask,
                Probe::LeftMark,
                Probe::Decision,
                Probe::Gate,
                Probe::Lease,
                Probe::LeftMark,
                Probe::MovementHead,
                Probe::BeforeHeadRead,
                Probe::LogEnd,
                Probe::EmptyAppend,
                Probe::ReleaseLease,
            ]
        );
        assert_released(&rig.registry, &key);
        assert_eq!(position(&rig, CLASS, &key).await, position_before);
        assert_eq!(
            std::fs::read(head_file(&rig, CLASS, &key)).unwrap(),
            head_before
        );
    }
}

#[tokio::test]
async fn closed_bind_operation_head_only_lock_requires_directory_sync() {
    let rig = Rig::new("closed-lock-directory", Duration::from_secs(600)).await;
    let scope = stamped("owner");
    let key = rig.key("head-locked");
    seed(&rig, CLASS, &key, &scope, Some(old(false)), None).await;
    alter_head(&rig, CLASS, &key, |head| {
        head.billing_uncertain = Some(true)
    })
    .await;
    let at = position(&rig, CLASS, &key).await;
    let unmarked = rig.key("payer-locked");
    seed(
        &rig,
        CLASS,
        &unmarked,
        &scope,
        Some(old(true)),
        Some(Record::BillingBinding(old(true).locked_copy().unwrap())),
    )
    .await;
    let unmarked_at = position(&rig, CLASS, &unmarked).await;
    let syncs = sync_counter(&rig, CLASS);
    for (attempt, directory_result) in [
        Some(Err(io::Error::other("test directory sync fault"))),
        Some(Ok(false)),
        None,
    ]
    .into_iter()
    .enumerate()
    {
        let auth = bind(&rig.registry, &key, &scope).await;
        rig.runtime.closed_payer_test.take_probes();
        let injected = directory_result.is_some();
        if let Some(result) = directory_result {
            rig.runtime.closed_payer_test.set_directory_result(result);
        }
        let result = submit(
            &rig.registry,
            auth,
            &scope,
            PayerObservationKind::Unverified,
        )
        .await;
        if injected {
            assert_eq!(result.err(), Some(OwnerPayerReply::LocalFailure));
        } else {
            publish(&rig.registry, result.unwrap(), OwnerPayerReply::Locked).await;
        }
        assert_eq!(syncs.load(Ordering::Relaxed), attempt + 1);
        let probes = rig.runtime.closed_payer_test.take_probes();
        assert_eq!(
            probes
                .iter()
                .filter(|&&e| e == Probe::DirectorySync)
                .count(),
            1
        );
        assert!(!probes.contains(&Probe::LoadWriter));
        assert_released(&rig.registry, &key);
        assert_eq!(position(&rig, CLASS, &key).await, at);
    }

    let auth = bind(&rig.registry, &unmarked, &scope).await;
    rig.runtime.closed_payer_test.take_probes();
    let ready = submit(
        &rig.registry,
        auth,
        &scope,
        PayerObservationKind::Unverified,
    )
    .await
    .unwrap();
    publish(&rig.registry, ready, OwnerPayerReply::Locked).await;
    assert_eq!(syncs.load(Ordering::Relaxed), 4);
    assert!(!rig
        .runtime
        .closed_payer_test
        .take_probes()
        .contains(&Probe::DirectorySync));
    assert_eq!(position(&rig, CLASS, &unmarked).await, unmarked_at);
}

fn held_cut(
    rig: &Rig,
    probe: Probe,
) -> (
    tokio::sync::oneshot::Receiver<()>,
    std::sync::mpsc::Sender<()>,
) {
    let (arrive, arrived) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::channel();
    rig.runtime.closed_payer_test.cut(probe, move || {
        arrive.send(()).unwrap();
        released.recv_timeout(EVENT_HANG_GUARD).unwrap();
    });
    (arrived, release)
}

async fn bounded<T>(future: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(EVENT_HANG_GUARD, future)
        .await
        .unwrap()
}

async fn open_and_stop(registry: &LineageRegistry, key: &BindIdentity) {
    bounded(registry.actor_for(key)).await.unwrap();
    assert!(
        registry
            .stop_and_seal_with_budget(Duration::ZERO, EVENT_HANG_GUARD)
            .await
    );
}

async fn wait_for_guards(rig: &Rig, key: &BindIdentity) {
    broca_test_support::wait_until("the closed payer attempt to release the gate", || async {
        if rig.registry.closed_payer_gate_held_for_test(key) {
            Err("the cut gate is held".into())
        } else {
            Ok(())
        }
    })
    .await;
    assert_released(&rig.registry, key);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn closed_bind_operation_directory_stall_holds_guards_but_not_runtime_or_stop() {
    let rig = Rig::new("closed-bind-stalled-directory", Duration::from_secs(600)).await;
    let key = rig.key("head-locked");
    let stamp = stamped("owner");
    seed(&rig, CLASS, &key, &stamp, Some(old(false)), None).await;
    alter_head(&rig, CLASS, &key, |head| {
        head.billing_uncertain = Some(true)
    })
    .await;
    let before = position(&rig, CLASS, &key).await;
    let syncs = sync_counter(&rig, CLASS);
    let auth = bind(&rig.registry, &key, &stamp).await;
    let (at_sync, release) = held_cut(&rig, Probe::DirectorySync);
    let (dropping, finish_drop) = held_cut(&rig, Probe::ReleaseLease);
    let registry = rig.registry.clone();
    let waiter = tokio::spawn(async move {
        let cmd = request(
            &auth,
            &stamp,
            PayerObservationKind::Unverified,
            Duration::from_secs(1),
        );
        registry
            .observe_closed_owner_payer(auth, cmd, None, CancellationToken::new())
            .await
    });
    tokio::time::timeout(EVENT_HANG_GUARD, at_sync)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(syncs.load(Ordering::Relaxed), 1);
    tokio::time::timeout(EVENT_HANG_GUARD, tokio::spawn(async { 1 }))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        tokio::time::timeout(EVENT_HANG_GUARD, waiter)
            .await
            .unwrap()
            .unwrap()
            .err(),
        Some(OwnerPayerReply::NotAccepted)
    );
    assert_held(&rig.registry, &key);
    let registry = rig.registry.clone();
    let stopping = tokio::spawn(async move {
        registry
            .stop_and_seal_with_budget(Duration::ZERO, Duration::from_millis(25))
            .await
    });
    assert!(!tokio::time::timeout(EVENT_HANG_GUARD, stopping)
        .await
        .unwrap()
        .unwrap());
    assert_held(&rig.registry, &key);
    release.send(()).unwrap();
    tokio::time::timeout(EVENT_HANG_GUARD, dropping)
        .await
        .unwrap()
        .unwrap();
    assert_held(&rig.registry, &key);
    finish_drop.send(()).unwrap();
    assert!(
        rig.registry
            .stop_and_seal_with_budget(Duration::ZERO, EVENT_HANG_GUARD)
            .await
    );
    assert_released(&rig.registry, &key);
    assert_eq!(position(&rig, CLASS, &key).await, before);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn closed_bind_operation_publication_receipt_waits_for_actual_lease_drop() {
    let rig = Rig::new("closed-bind-release-receipt", Duration::from_secs(600)).await;
    let key = rig.key("match");
    let stamp = stamped("owner");
    seed(&rig, CLASS, &key, &stamp, Some(old(false)), None).await;
    let auth = bind(&rig.registry, &key, &stamp).await;
    let ready = submit(&rig.registry, auth, &stamp, ordinary())
        .await
        .unwrap();
    let (dropping, finish_drop) = held_cut(&rig, Probe::ReleaseLease);
    let (replaced, receipt) = rig.registry.publish_closed_bind(ready, || 23).unwrap();
    assert_eq!(replaced, 23);
    tokio::time::timeout(EVENT_HANG_GUARD, dropping)
        .await
        .unwrap()
        .unwrap();
    let wait = receipt.wait();
    tokio::pin!(wait);
    assert!(futures::poll!(&mut wait).is_pending());
    assert_held(&rig.registry, &key);
    finish_drop.send(()).unwrap();
    tokio::time::timeout(EVENT_HANG_GUARD, wait)
        .await
        .unwrap()
        .unwrap();
    assert_released(&rig.registry, &key);
}
