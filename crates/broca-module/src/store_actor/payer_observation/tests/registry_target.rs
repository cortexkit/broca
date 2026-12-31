use std::path::PathBuf;

use broca_core::{AdoptionRefusal, FileLeaseStore};
use broca_records::session_storage::StorageClass;

use super::*;
use crate::executor::RunExecutor;
use crate::opener::DefaultOpener;
use crate::registry::{
    CutLockMode, LineageKey, LineageRegistry, OwnerPayerTarget, OwnerPayerTargetSlot,
    StoredScopeOwner,
};
use crate::serve::ServeHandler;
use crate::store_open::{self, StoreRuntime, StoreSlot};

struct NoRuns;

#[async_trait::async_trait]
impl RunExecutor for NoRuns {}

struct Rig {
    root: PathBuf,
    registry: LineageRegistry,
}

impl Rig {
    async fn new(name: &str) -> Self {
        let root = broca_test_support::scratch_root().join(name);
        let executor: Arc<dyn RunExecutor> = Arc::new(NoRuns);
        let runtime = StoreRuntime::open(&root, fixtures::deployment(), executor.clone(), WINDOW)
            .await
            .unwrap();
        let registry = LineageRegistry::new(Arc::new(DefaultOpener::new(
            Arc::new(FileLeaseStore::new(root.join("leases"))),
            executor,
            Arc::new(StoreSlot::loaded(Arc::new(runtime))),
        )));
        Self { root, registry }
    }

    fn key(&self, name: &str) -> LineageKey {
        LineageKey::new(self.root.join("project"), "runner", name)
    }

    fn backend(&self) -> LocalBackend {
        LocalBackend::for_state_root(StorageClass::Ordinary.store_root(&self.root), &self.root)
    }

    async fn create(&self, key: &LineageKey) -> Session<LocalBackend> {
        Session::create(
            self.backend(),
            SessionAddr(broca_core::session_addr(key)),
            store_open::triple(key),
            &fixtures::deployment(),
            false,
        )
        .await
        .unwrap()
    }

    async fn retire(&self, key: &LineageKey) {
        let cut = guarded(self.registry.lock_move_sessions_with_mode(
            std::slice::from_ref(key),
            false,
            CutLockMode::Mutate,
        ))
        .await
        .unwrap();
        assert!(
            cut.holds_tenure(key),
            "actor did not hand over its lease: {:?}",
            cut.busy
        );
        drop(cut);
        assert_eq!(self.registry.slot_state(key), None);
    }

    fn remove(self) {
        drop(self.registry);
        broca_test_support::remove_rig_dir(self.root);
    }
}

fn reserved(module_id: &str) -> BindPrincipal {
    BindPrincipal::Reserved {
        module_id: module_id.into(),
    }
}

fn observation(scope: &SessionScope, payer: &str) -> PayerObservation {
    PayerObservation::from_service(
        scope.clone(),
        Instant::now() + WINDOW,
        live(scope.scope_epoch, payer, true),
    )
}

fn target(registry: &LineageRegistry, key: &LineageKey) -> OwnerPayerTarget {
    let OwnerPayerTargetSlot::Open(target) = registry.capture_owner_payer_target(key) else {
        panic!("the opened session has no owner payer target");
    };
    target
}

fn submit(
    registry: &LineageRegistry,
    target: &OwnerPayerTarget,
    stamp: &BindScope,
    payer: &str,
) -> Result<oneshot::Receiver<OwnerPayerReply>, OwnerPayerReply> {
    target.try_observe_owner_payer(
        registry,
        stamp.scope.owner.clone(),
        stamp.clone(),
        observation(&stamp.scope, payer),
    )
}

#[tokio::test]
async fn real_registry_target_matches_owner_locks_once_and_never_follows_a_reopen() {
    let rig = Rig::new("payer-target-lifetime").await;
    let key = rig.key("scoped");
    let mut stored = rig.create(&key).await;
    let physical = stored.head().session_id;
    seed(&mut stored, Seed::Bound).await;
    drop(stored);

    let registry = &rig.registry;
    let handle = guarded(registry.actor_for(&key)).await.unwrap();
    assert_eq!(handle.session_id, Some(physical));
    let target_at_bind = target(registry, &key);
    let mut stamp = presented(scope());
    stamp.scope.owner = reserved("prefrontal");
    let principal = Some(&stamp.scope.owner);
    assert_eq!(
        registry
            .bind_adoption_refusal_with_owner(&key, principal, &stamp)
            .await
            .unwrap(),
        (None, StoredScopeOwner::Same)
    );
    assert_eq!(
        registry
            .bind_adoption_refusal(&key, principal, &stamp)
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        guarded(submit(registry, &target_at_bind, &stamp, "a").unwrap())
            .await
            .unwrap(),
        OwnerPayerReply::Matched
    );

    let mut wrong_id = physical;
    wrong_id.0[0] ^= 1;
    let wrong = OwnerPayerObservation {
        principal: stamp.scope.owner.clone(),
        presented: stamp.clone(),
        observation: observation(&stamp.scope, "b"),
        session_id: wrong_id,
        identity: key.clone(),
    };
    assert_eq!(
        guarded(handle.observe_owner_payer(wrong)).await,
        OwnerPayerReply::Refused
    );
    assert_eq!(
        guarded(submit(registry, &target_at_bind, &stamp, "a").unwrap())
            .await
            .unwrap(),
        OwnerPayerReply::Matched
    );

    drop(submit(registry, &target_at_bind, &stamp, "b").unwrap());
    // The original payer would still match if dropping the waiter erased the decision.
    assert_eq!(
        guarded(submit(registry, &target_at_bind, &stamp, "a").unwrap())
            .await
            .unwrap(),
        OwnerPayerReply::Locked
    );

    rig.retire(&key).await;
    assert!(matches!(
        registry.capture_owner_payer_target(&key),
        OwnerPayerTargetSlot::Missing
    ));
    assert!(matches!(
        submit(registry, &target_at_bind, &stamp, "b"),
        Err(OwnerPayerReply::NotAccepted)
    ));
    assert_eq!(registry.slot_state(&key), None);
    let reopened = guarded(registry.actor_for(&key)).await.unwrap();
    assert_eq!(reopened.session_id, Some(physical));
    assert_ne!(reopened.gen, handle.gen);
    assert!(!target_at_bind.is_current(registry));
    assert!(matches!(
        submit(registry, &target_at_bind, &stamp, "b"),
        Err(OwnerPayerReply::NotAccepted)
    ));
    let new_target = target(registry, &key);
    assert_eq!(
        guarded(submit(registry, &new_target, &stamp, "a").unwrap())
            .await
            .unwrap(),
        OwnerPayerReply::Locked
    );
    rig.retire(&key).await;
    let stored = Session::load(
        rig.backend(),
        SessionAddr(broca_core::session_addr(&key)),
        &store_open::triple(&key),
        &fixtures::deployment(),
    )
    .await
    .unwrap();
    let mut records = vec![];
    stored
        .visit_records(|_, record| {
            if let Record::BillingBinding(binding) = record {
                records.push(binding.clone());
            }
        })
        .await
        .unwrap();
    assert_eq!(records, [incumbent(), incumbent().locked_copy().unwrap()]);
    drop(stored);
    rig.remove();
}

#[tokio::test]
async fn real_registry_reports_other_owner_and_no_scope_without_changing_refusals() {
    let rig = Rig::new("payer-target-adoption").await;
    let scoped = rig.key("scoped");
    let mut stored = rig.create(&scoped).await;
    seed(&mut stored, Seed::Used).await;
    drop(stored);

    let unscoped = rig.key("unscoped");
    let mut stored = rig.create(&unscoped).await;
    let mut episode = run_start(false);
    let Record::RunStart(start) = &mut episode else {
        unreachable!()
    };
    start.scope = None;
    stored.append(&[episode, run_end()], true).await.unwrap();
    drop(stored);

    let mut stamp = presented(scope());
    stamp.scope.owner = reserved("fixture-app");
    let principal = Some(&stamp.scope.owner);
    for (key, expected, owner) in [
        (&scoped, None, StoredScopeOwner::Different),
        (
            &unscoped,
            Some(AdoptionRefusal::PrincipalMismatch {
                recorded: scope().owner,
            }),
            StoredScopeOwner::NoScope,
        ),
    ] {
        let ordinary = rig
            .registry
            .bind_adoption_refusal(key, principal, &stamp)
            .await
            .unwrap();
        let with_owner = rig
            .registry
            .bind_adoption_refusal_with_owner(key, principal, &stamp)
            .await
            .unwrap();
        assert_eq!(ordinary, expected);
        assert_eq!(with_owner, (expected, owner));
        assert_eq!(rig.registry.slot_state(key), None);
    }
    rig.remove();
}
