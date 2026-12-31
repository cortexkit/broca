//! The default lineage opener: acquire the session lease, then open the session's actor in the
//! session storage, which keeps the lease for the actor's lifetime.
//!
//! The opener is the seam between the writer-agnostic registry and the concrete lease, storage
//! and executor. The race harness supplies a fake opener (in-process lease + fake executor) so
//! the admission concurrency is deterministically testable; this is the real one.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use broca_core::{lease_key_for, LeaseError, LeaseStore};
use broca_session_store::session::SessionError;

use crate::actor::IDLE_TTL;
use crate::executor::RunExecutor;
use crate::registry::repair::{self, NotRepaired};
use crate::registry::{
    ActorHandle, CreationCheck, LineageKey, LineageOpener, OpenError, RegistryHandle, StoreCreation,
};
use crate::store_open::view_error;

/// Opens a lineage with a real lease, the session storage and the configured executor.
pub struct DefaultOpener<L: LeaseStore> {
    lease_store: Arc<L>,
    /// The session classes whose sessions start in the backed-up root.
    backup_classes: Vec<String>,
    executor: Arc<dyn RunExecutor>,
    idle_ttl: Duration,
    /// Serves sessions kept in the session store, and starts new ones there.
    store: Arc<crate::store_open::StoreSlot>,
    step_events: Option<Arc<crate::step_events::StepEvents>>,
}

impl<L: LeaseStore> DefaultOpener<L> {
    /// Serves sessions through `store`, whose runtime opens without the deployment key and is
    /// given the key once it loads; until then an encrypted session is refused `key_unavailable`.
    pub fn new(
        lease_store: Arc<L>,
        executor: Arc<dyn RunExecutor>,
        store: Arc<crate::store_open::StoreSlot>,
    ) -> Self {
        Self {
            lease_store,
            backup_classes: vec!["head".into()],
            executor,
            idle_ttl: IDLE_TTL,
            store,
            step_events: None,
        }
    }

    /// The session classes whose new sessions start in the backed-up root.
    pub fn with_backup_classes(mut self, classes: Vec<String>) -> Self {
        self.backup_classes = classes;
        self
    }

    /// Install the independent, lossy attempt publisher on both storage paths.
    pub fn with_step_events(mut self, events: Arc<crate::step_events::StepEvents>) -> Self {
        self.step_events = Some(events);
        self
    }

    /// Override the idle-close TTL (tests use a short one to exercise the close races).
    pub fn with_idle_ttl(mut self, ttl: Duration) -> Self {
        self.idle_ttl = ttl;
        self
    }
}

#[async_trait]
impl<L: LeaseStore + 'static> LineageOpener for DefaultOpener<L> {
    fn send_list_check(&self) -> Option<Arc<dyn crate::executor::SendListCheck>> {
        self.executor.send_list_check()
    }

    async fn check_creating_plan_selection(
        &self,
        plan: &serde_json::Value,
    ) -> crate::executor::CreatingPlanSelection {
        self.executor.check_creating_plan_selection(plan).await
    }

    async fn check_plan_selection(
        &self,
        plan: &serde_json::Value,
    ) -> Result<
        Option<cortexkit_role_llm_runner::head_selection::PlanModel>,
        cortexkit_role_llm_runner::head_selection::PlanModelProblem,
    > {
        self.executor.check_plan_selection(plan).await
    }
    async fn compaction_context_limit(
        &self,
        model: &cortexkit_role_llm_runner::head_selection::PlanModel,
    ) -> Result<Option<u64>, String> {
        self.executor.compaction_context_limit(model).await
    }
    fn on_session_deleted(&self, session: &LineageKey) {
        self.executor.on_session_deleted(session);
    }
    fn store_slot(&self) -> &Arc<crate::store_open::StoreSlot> {
        &self.store
    }
    fn try_recovery_lease(&self, key: &LineageKey) -> Option<Box<dyn broca_core::LeaseHandle>> {
        self.lease_store.acquire(&lease_key_for(key)).ok()
    }
    fn step_events(&self) -> Option<Arc<crate::step_events::StepEvents>> {
        self.step_events.clone()
    }
    fn retire_session_transport(&self, session: &LineageKey) {
        self.executor.retire_session_transport(session);
    }

    fn retire_idle_session_transport(&self, session: &LineageKey) {
        self.executor.retire_idle_session_transport(session);
    }

    fn retire_all_transports(&self) {
        self.executor.retire_all_transports();
    }

    async fn save_cache_evidence(&self, deadline: tokio::time::Instant) {
        self.executor.save_cache_evidence(deadline).await;
    }
    async fn media_profile(
        &self,
        request: &broca_protocol::request::SubmissionRequest,
    ) -> Result<Option<Box<broca_provider::media_profile::MediaProfile>>, broca_core::RunError>
    {
        self.executor.media_profile(request).await
    }
    fn hook_plane_available(&self) -> bool {
        self.executor.hook_plane().is_some()
    }

    fn compaction_supported(&self) -> bool {
        self.executor.compaction_plane().is_some()
    }
    fn backup_classes(&self) -> Vec<String> {
        self.backup_classes.clone()
    }

    async fn open(
        &self,
        key: &LineageKey,
        gen: u64,
        registry: RegistryHandle,
    ) -> Result<ActorHandle, OpenError> {
        self.open_with_retention(key, gen, registry, None).await
    }

    async fn open_for_status(
        &self,
        key: &LineageKey,
        gen: u64,
        registry: RegistryHandle,
    ) -> Result<ActorHandle, OpenError> {
        self.open_mode(
            key,
            gen,
            registry,
            OpenMode {
                status: true,
                ..Default::default()
            },
        )
        .await
        .map(require_actor)
    }

    async fn open_with_retention(
        &self,
        key: &LineageKey,
        gen: u64,
        registry: RegistryHandle,
        retention: Option<u64>,
    ) -> Result<ActorHandle, OpenError> {
        self.open_mode(
            key,
            gen,
            registry,
            OpenMode {
                retention,
                ..Default::default()
            },
        )
        .await
        .map(require_actor)
    }

    async fn open_with_class(
        &self,
        key: &LineageKey,
        gen: u64,
        registry: RegistryHandle,
        retention: Option<u64>,
        session_class: Option<String>,
    ) -> Result<ActorHandle, OpenError> {
        self.open_mode(
            key,
            gen,
            registry,
            OpenMode {
                retention,
                session_class,
                ..Default::default()
            },
        )
        .await
        .map(require_actor)
    }

    async fn open_with_creation_check(
        &self,
        key: &LineageKey,
        gen: u64,
        registry: RegistryHandle,
        retention: Option<u64>,
        session_class: Option<String>,
        check: &CreationCheck<'_>,
    ) -> Result<Option<ActorHandle>, OpenError> {
        self.open_mode(
            key,
            gen,
            registry,
            OpenMode {
                retention,
                session_class,
                status: false,
                check: Some(check),
            },
        )
        .await
    }
}

#[derive(Default)]
struct OpenMode<'a> {
    retention: Option<u64>,
    session_class: Option<String>,
    status: bool,
    check: Option<&'a CreationCheck<'a>>,
}

fn require_actor(actor: Option<ActorHandle>) -> ActorHandle {
    actor.expect("an open without a creation check cannot suppress creation")
}

impl<L: LeaseStore + 'static> DefaultOpener<L> {
    async fn open_mode(
        &self,
        key: &LineageKey,
        gen: u64,
        registry: RegistryHandle,
        mode: OpenMode<'_>,
    ) -> Result<Option<ActorHandle>, OpenError> {
        self.open_mode_inner(key, gen, registry, &mode)
            .await
            .inspect_err(|error| {
                if crate::store_open::is_key_unavailable(error)
                    && self
                        .store
                        .runtime()
                        .is_some_and(|runtime| runtime.holds(key).unwrap_or(false))
                {
                    self.store.remember_refused(key);
                }
            })
    }

    /// Opens the session, its damaged log repaired first. The repair takes the session's lease, so
    /// the open that met the damage has given it back by then.
    async fn open_mode_inner(
        &self,
        key: &LineageKey,
        gen: u64,
        registry: RegistryHandle,
        mode: &OpenMode<'_>,
    ) -> Result<Option<ActorHandle>, OpenError> {
        let open = self.open_undamaged(key, gen, registry.clone(), mode);
        match Box::pin(open).await {
            Err(OpenError::NeedsRecovery) => {}
            opened => return opened,
        }
        registry
            .repair_damaged(key)
            .await
            .map_err(NotRepaired::opening)?;
        let open = self.open_undamaged(key, gen, registry, mode);
        Box::pin(open).await.map_err(|error| match error {
            OpenError::NeedsRecovery => {
                crate::store_open::open_error(key, SessionError::NeedsRecovery, false)
            }
            error => error,
        })
    }

    /// Opens the session, or refuses one whose log must be repaired first
    /// ([`OpenError::NeedsRecovery`]).
    async fn open_undamaged(
        &self,
        key: &LineageKey,
        gen: u64,
        registry: RegistryHandle,
        mode: &OpenMode<'_>,
    ) -> Result<Option<ActorHandle>, OpenError> {
        let OpenMode {
            retention,
            session_class,
            status,
            check,
        } = mode;
        let status = *status;
        let slot = &self.store;
        debug_assert!(
            key.validate_keyable().is_ok(),
            "DefaultOpener identity must be validated before durable key derivation"
        );
        // Acquire the session's lease, held for the actor's whole lifetime.
        let started = tokio::time::Instant::now();
        let authority = loop {
            match self.lease_store.acquire(&lease_key_for(key)) {
                Ok(authority) => break authority,
                Err(LeaseError::Held { .. }) => {
                    // Retention deleting this session's expired copy holds the lease; an open
                    // waits for the deletion, except a status read's. Every open waits while the
                    // session's damaged log is repaired, since the session is mostly still there
                    // afterwards. Another live writer is refused.
                    if registry.repair_in_flight(key) {
                        registry.wait_for_repair(key).await?;
                        continue;
                    }
                    let retention = registry.retention_service();
                    let retention = retention.as_ref();
                    if retention.is_some_and(|service| service.store_repair_in_flight(key)) {
                        // Only an open a caller waits for gives up.
                        if started.elapsed() >= repair::WAIT
                            && crate::closed_view_load::startup_scope().is_none()
                        {
                            return Err(repair::still_repairing());
                        }
                    } else if status
                        || !retention.is_some_and(|service| service.store_deletion_in_flight(key))
                    {
                        return Err(OpenError::LeaseHeld(key.session.clone()));
                    }
                    let stop = registry.stopping_signal();
                    tokio::select! {
                        _ = stop.cancelled() => return Err(OpenError::ModuleStopping),
                        _ = tokio::time::sleep(Duration::from_millis(50)) => {}
                    }
                }
                Err(error) => return Err(OpenError::Open(error.to_string())),
            }
        };
        if let Some(runtime) = slot.runtime() {
            // Deletion leaves an encrypted identity even after the last head is gone. A missing
            // key cannot turn that identity into a new session.
            runtime.expiry_markers(key)?;
        }
        // Decided under the lease, so no other open of this session decides beside it. A
        // session in the session store is served from there, and refused while it is encrypted and
        // its key hasn't loaded. One that exists nowhere starts there when the registry marked its
        // creating send or import; while the storage's key hasn't loaded (the first seconds after
        // a start), that send is refused as retryable. It starts in the root of the class its
        // send's label selects for backup; an import, which only brings an agent head onto broca,
        // always is. The actor keeps the lease until its session is closed.
        let mut held = slot.holding(key)?;
        if let (Some(store), Some(service)) = (&held, registry.retention_service()) {
            let now_ms = service.clock.now_ms();
            let service = service.as_ref();
            let read = store
                .expiry_with_position(key, None, now_ms, false, Some(service), None)
                .await?;
            if read.needs_repair {
                // Repaired before the session's actor exists: once open, a session that was due
                // could start its queued send before its actor looks at the deadline.
                return Err(view_error(key, SessionError::NeedsRecovery));
            }
            let crate::store_open::ExpiryRead { deadline, view, .. } = read;
            if let Some(expired_at_ms) = deadline {
                if status {
                    return Err(crate::store_open::StoreRuntime::expired_refusal(
                        expired_at_ms,
                        view.as_deref(),
                    ));
                }
                drop(view);
                if service
                    .delete_store_under_lease(store, key, now_ms)
                    .await
                    .map_err(OpenError::Open)?
                {
                    held = None;
                }
            }
        }
        let creating = if held.is_none() && !status {
            registry.take_store_eligible(key, gen)
        } else {
            None
        };
        let store = match (held, &creating) {
            (Some(store), _) => store,
            (None, Some(_)) => match slot.creating_runtime() {
                Some(runtime) => runtime,
                None => return Err(crate::store_open::key_unavailable(slot.key_id())),
            },
            (None, None) => return Err(OpenError::UnknownSession),
        };
        // A session a policy may delete needs the service that deletes it.
        let deletes = retention.is_some()
            || matches!(
                creating.as_ref().map(|creating| creating.how),
                Some(StoreCreation::Placed(class))
                    if class != broca_records::session_storage::StorageClass::Ordinary
            );
        if deletes && registry.retention_service().is_none() {
            return Err(OpenError::Open(
                "retention service is not configured".into(),
            ));
        }
        // Expiry can remove the head during the open. Decide against the creating runtime
        // with the lease still held, before the first frame or actor can exist.
        if creating.is_some() && check.is_some_and(|check| check(&store)) {
            return Ok(None);
        }
        let class = creating.as_ref().map(|creating| {
            let durable = match creating.how {
                StoreCreation::Placed(class) => return class,
                StoreCreation::Send | StoreCreation::Head => {
                    broca_records::session_storage::selected_for_backup(
                        session_class.as_deref(),
                        &self.backup_classes,
                    )
                }
                StoreCreation::Import => true,
            };
            broca_records::session_storage::placement(retention.is_some(), durable)
        });
        if let Some(creating) = creating {
            registry.reserve_address_for_creation(key, creating.reservation.as_ref())?;
        }
        store
            .open_actor(
                key,
                gen,
                registry,
                Box::new(authority),
                class,
                self.step_events.as_deref(),
            )
            .await
            .map(Some)
    }
}
