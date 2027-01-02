//! Opening a session kept in the session store (`broca_session_store`) as the module's actor for
//! it.
//!
//! The opener takes the session lease, then hands the session here when its head exists. For a
//! session that exists in neither store, it does so when the registry marked the creating send
//! as one the session store serves.
//!
//! A session here is encrypted or plain, as its head says (see `broca_session_store::keys`). A
//! plain session is served from the module's start; an encrypted one once the deployment key has
//! loaded from the vault. `session_storage.encryption` in `broca.jsonc` chooses the mode of the
//! sessions created here.
//!
//! The session store is three complete stores, one per backup class (`broca_records::session_storage::StorageClass`):
//! each root has its own heads, logs, objects and setup parts, and all share the deployment key.
//! A session is created in the root its creating send's class places it in
//! (`broca_records::session_storage::placement`), and from then on the root holding its head is where it is opened,
//! read and written. A head found in two roots is refused by name, never served from either.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use broca_protocol::BindIdentity;
use broca_records::floor::{
    self, FEATURE_FLOOR_FILENAME, RECORD_FIELDS_FEATURE_V1, SESSION_STORAGE_FEATURE,
    WRITTEN_RECORD_FIELDS_FEATURES,
};
use broca_records::session_storage::StorageClass;
use broca_session_loop::parts::{
    DecodedParts, DeploymentParts, Parts, PartsUsage, SetupSource, SharedParts, StoredParts,
};
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::{Cipher, DeploymentKey};
use broca_session_store::metrics::{accounted, step, Step};
use broca_session_store::record::{PartKind, PartRef};
use broca_session_store::session::{Position, Recovery, Session, SessionError};
use broca_store::SqliteStore;
use tokio::sync::mpsc;

use crate::closed_view_load;
use crate::executor::RunExecutor;
use crate::registry::{ActorHandle, OpenError, RegistryHandle};
use crate::store_actor::{Lifecycle, StoreActor};
use crate::store_head::folder_claim::retirement::{RetirementError, RetirementGuard};
use crate::store_status::outgoing::Snapshot;

/// The capacity of a store session's command channel.
const COMMANDS: usize = 64;

mod authorization;
#[cfg(all(test, feature = "test-clock"))]
pub(crate) use authorization::closed_position_test_hook;
pub(crate) use authorization::OwnershipProbe;
pub(crate) mod blocking;
pub(crate) mod closed_payer;
#[path = "store_expiry.rs"]
mod expiry;
#[path = "store_expiry_repair.rs"]
mod expiry_repair;
pub mod first_keys;
mod parked_status;
pub use crate::closed_view_load::view as load_stored_view;
mod held_calls;
pub(crate) mod left;
pub use left::{names_in_moves, ref_of_part, MoveAccess, NotCarried, PartsNamed, PART_STORE};
mod plan_reads;
pub mod replacement;
pub(crate) use expiry::ExpiryRead;
pub(crate) use expiry::{without_retention, DeadlineDecision};

/// The pinned log length sizes the buffer freed while replaying the log. Wait until the
/// projected ledger is also gone so the tick can reclaim both allocations.
struct ClosedProjection<B> {
    ledger: broca_session_store::session::ProjectedLedger<B>,
    _relief: crate::memory_relief::AfterFree,
}

impl<B: broca_session_store::backend::SessionBackend> ClosedProjection<B> {
    fn new(ledger: broca_session_store::session::ProjectedLedger<B>) -> Self {
        let relief = crate::memory_relief::AfterFree::new(ledger.position().len);
        Self {
            ledger,
            _relief: relief,
        }
    }
}

impl<B> std::ops::Deref for ClosedProjection<B> {
    type Target = broca_session_store::session::ProjectedLedger<B>;

    fn deref(&self) -> &Self::Target {
        &self.ledger
    }
}

#[cfg(all(test, feature = "test-clock"))]
type RecoveryHeadReadHook = Box<dyn Fn(&SessionAddr) + Send + Sync>;
#[cfg(all(test, feature = "test-clock"))]
type RecoveryInventoryReadHook = Box<dyn Fn(StorageClass) -> std::io::Result<()> + Send + Sync>;

/// How long a session stays at the position a view of it is loaded at.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Stay {
    /// Until something is sent to it: no run is going on.
    UntilWritten,
    /// Only until the next append of the run that goes on in it.
    Passing,
}

/// What [`StoreRuntime::read_checked`] returns for a question whose answer is `A`: an outer `Err`
/// is a refusal of the read itself (never a reply mismatch), `Ok(None)` is a session the store
/// doesn't hold, and inside `Ok(Some(..))` is the result of checking the reply, whose `Err` is
/// only a `Query::check_reply` mismatch and whose `Ok` holds `A` (including `A`'s own inner error).
pub(crate) type CheckedRead<A> =
    Result<Option<Result<A, crate::serve::ServeError>>, crate::serve::ServeError>;

/// What the module needs to serve sessions kept in the session store. Keys are installed into
/// the shared runtime as they arrive, so already-open sessions see new setup name spaces too.
pub struct StoreRuntime {
    state_root: PathBuf,
    outgoing_receipts: Option<Arc<Snapshot>>,
    run_index: Option<Arc<SqliteStore>>,
    folder_kernel: Option<crate::store_head::folder_observation::Kernel>,
    /// The mode of the sessions this runtime creates.
    new_sessions: Cipher,
    deployment: Arc<DeploymentKey>,
    /// Changes each time a deployment key is installed ([`StoreRuntime::install_key`]).
    keys_loaded: tokio::sync::watch::Sender<()>,
    /// Each class root's setup parts, by [`StorageClass::index`]. A root keeps its own, so a
    /// part stored in one root never counts as stored in another: a session's root holds every
    /// part its runs name.
    roots: [RootParts; 3],
    executor: Arc<dyn RunExecutor>,
    cache: Arc<crate::cache::CacheTable>,
    idle_ttl: Duration,
    /// Where the spend facts of a session's runs are written. Without it, runs that end stay
    /// owed, and are billed when a module that has it opens their session.
    billing: Option<crate::store_billing::StoreBilling>,
    /// Where a head's file-source import may read from. Broca's own import folder under the
    /// state root unless the operator configured other roots (`with_import_roots`).
    import_roots: Arc<crate::store_import::ImportRoots>,
    /// The facts of runs that have ended, which `run.status` and `run.result` serve again
    /// without reading the runs' records. Shared with each store actor, which serves them too.
    settled: Arc<crate::store_status::SettledRuns>,
    /// Cut validation facts retained while sessions are parked without actors, and on disk for
    /// the next start.
    sealed_view_summaries: Arc<crate::store_actor::SealedSummaryCache>,
    /// Views of sessions no actor holds, kept by position (see `store_reads`).
    views: crate::store_reads::ViewCache<crate::store_read::StoredView<LocalBackend>>,
    /// Heads of sessions no actor holds, kept by position (see `store_head::KeptHeads`).
    heads: crate::store_head::KeptHeads,
    authorization: crate::store_authorization::AuthorizationCache,
    plan_reads: plan_reads::PlanReads,
    held_calls: held_calls::KeptHeldCalls,
    parked_pages: crate::store_read::parked_page::ParkedPages,
    parked_status: parked_status::ParkedStatus,
    /// Where chats' earlier parts are, and those that are open.
    pub(crate) chat_parts: crate::chat_parts::ChatParts,
    startup_shapes: recovery::StartupShapes,
    /// Held shared while a session that names other sessions' parts comes into being, and alone
    /// while such a part is deleted (see [`StoreRuntime::name_parts`]).
    part_names: Arc<tokio::sync::RwLock<()>>,
    pub(crate) restart_shapes: Arc<crate::store_actor::restart_shapes::RestartShapes>,
    /// Where each session's run events go once their records are durable; none in tests and
    /// while run events are off.
    run_events: Option<Arc<dyn crate::store_run_events::RunEventSink>>,
    /// Where each session's send state notices go once their records are durable; none in
    /// tests and while run events are off.
    send_states: Option<Arc<dyn crate::store_send_states::SendStateSink>>,
    /// Reads of a log's file, but for those of only its checkpoint frame, in tests.
    #[cfg(all(test, feature = "test-clock"))]
    pub(crate) log_reads: Arc<std::sync::atomic::AtomicUsize>,
    /// Reads of only a log's checkpoint frame, which a view's stream head takes, in tests.
    #[cfg(all(test, feature = "test-clock"))]
    pub(crate) checkpoint_frame_reads: Arc<std::sync::atomic::AtomicUsize>,
    /// Session heads read through the backend, which every position probe reads, in tests.
    #[cfg(all(test, feature = "test-clock"))]
    pub(crate) head_reads: Arc<std::sync::atomic::AtomicUsize>,
    #[cfg(all(test, feature = "test-clock"))]
    pub(crate) closed_payer_test: closed_payer::TestHooks,
    #[cfg(all(test, feature = "test-clock"))]
    pub(crate) recovery_head_read_hook: OnceLock<RecoveryHeadReadHook>,
    #[cfg(all(test, feature = "test-clock"))]
    pub(crate) recovery_inventory_read_hook: OnceLock<RecoveryInventoryReadHook>,
    /// Looks for the root a session's head is kept in, in tests.
    #[cfg(all(test, feature = "test-clock"))]
    pub(crate) class_probes: Arc<std::sync::atomic::AtomicUsize>,
    /// Whole objects read, as a medium's bytes are, in tests.
    #[cfg(all(test, feature = "test-clock"))]
    pub(crate) object_reads: Arc<std::sync::atomic::AtomicUsize>,
    /// Ranges read from stored objects, including sealed history blocks, in tests.
    #[cfg(all(test, feature = "test-clock"))]
    pub(crate) object_range_reads: Arc<std::sync::atomic::AtomicUsize>,
    #[cfg(test)]
    held_reopen_projection: Option<(Arc<tokio::sync::Notify>, PathBuf)>,
    /// Where the chats of the sessions this runtime creates begin. No operation creates a
    /// session that begins after message 1.
    #[cfg(test)]
    chat_start: crate::chat_start::Start,
    #[cfg(test)]
    summary_build_gate: Option<Arc<tokio::sync::Notify>>,
}

/// One class root's setup parts.
struct RootParts {
    /// The encrypted sessions' setup parts, loaded from the root's setup store when the key
    /// loaded. Each mode keeps its own parts, so a part stored in one mode's name space never
    /// counts as stored in the other's.
    parts: SharedParts,
    /// The plain sessions' setup parts, loaded from the root's setup store when the runtime
    /// opened.
    plain_parts: SharedParts,
}

impl RootParts {
    /// Builds both setup readers for one class without running store startup work.
    fn new(class_root: &Path, state_root: &Path, deployment: Arc<DeploymentKey>) -> Self {
        Self {
            parts: SharedParts::new(Box::new(EncryptedParts {
                parts: DeploymentParts::stored(Arc::new(EncryptedSetupSource {
                    backend: LocalBackend::for_state_root(class_root, state_root),
                    deployment: Arc::clone(&deployment),
                })),
                deployment,
            })),
            plain_parts: SharedParts::new(Box::new(DeploymentParts::stored(Arc::new(
                SetupSource {
                    backend: LocalBackend::for_state_root(class_root, state_root),
                    key: broca_session_store::setup::SetupKey::plain(),
                },
            )))),
        }
    }

    fn for_cipher(&self, cipher: Cipher) -> &SharedParts {
        match cipher {
            Cipher::XChaCha20Poly1305 => &self.parts,
            Cipher::None => &self.plain_parts,
        }
    }
}

struct EncryptedSetupSource {
    backend: LocalBackend,
    deployment: Arc<DeploymentKey>,
}

impl StoredParts for EncryptedSetupSource {
    fn read(
        &self,
        digest: &broca_session_store::codec::Digest,
    ) -> Result<Option<Arc<[u8]>>, String> {
        use broca_session_store::setup::{LookupError, SetupReader};
        use futures::FutureExt as _;
        match SetupReader::new(&self.backend, &self.deployment, Cipher::XChaCha20Poly1305)
            .read(digest)
            .now_or_never()
            .ok_or("the setup store's backend can't be read inline")?
        {
            Ok(bytes) => Ok(bytes),
            // `DeploymentParts::put` also probes storage before staging new bytes. A key
            // waiting to load must not block writing a known value with the configured key.
            Err(LookupError::KeyUnavailable) => Ok(None),
            Err(LookupError::Store(error)) => {
                Err(format!("a stored setup part can't be read: {error:?}"))
            }
        }
    }

    fn read_checked(
        &self,
        digest: &broca_session_store::codec::Digest,
    ) -> Result<Option<Arc<[u8]>>, broca_session_loop::parts::PartReadError> {
        use broca_session_loop::parts::PartReadError;
        use broca_session_store::setup::{LookupError, SetupReader};
        use futures::FutureExt as _;
        SetupReader::new(&self.backend, &self.deployment, Cipher::XChaCha20Poly1305)
            .read(digest)
            .now_or_never()
            .ok_or_else(|| {
                PartReadError::Transient("the setup store's backend can't be read inline".into())
            })?
            .map_err(|error| match error {
                LookupError::KeyUnavailable => {
                    PartReadError::Transient(SETUP_KEY_UNAVAILABLE.into())
                }
                LookupError::Store(error) => PartReadError::setup(error),
            })
    }
}

pub(crate) const SETUP_KEY_UNAVAILABLE: &str =
    "key_unavailable: a granted setup part deployment key has not loaded yet";

struct EncryptedParts {
    parts: DeploymentParts,
    deployment: Arc<DeploymentKey>,
}

impl Parts for EncryptedParts {
    fn put(&mut self, kind: PartKind, value: &serde_json::Value) -> Result<PartRef, String> {
        self.parts.put(kind, value)
    }

    fn put_checked(
        &mut self,
        kind: PartKind,
        value: &serde_json::Value,
    ) -> Result<PartRef, broca_session_loop::parts::PartReadError> {
        self.parts.put_checked(kind, value)
    }

    fn get(&self, part: &PartRef) -> Result<serde_json::Value, String> {
        let pending = self.deployment.has_pending_keys();
        self.parts.get(part).map_err(|error| {
            if error == "setup part missing" && pending {
                SETUP_KEY_UNAVAILABLE.into()
            } else {
                error
            }
        })
    }

    fn get_checked(
        &self,
        part: &PartRef,
    ) -> Result<serde_json::Value, broca_session_loop::parts::PartReadError> {
        self.parts.get_checked(part)
    }

    fn unstored(&self) -> Vec<(PartRef, Vec<u8>)> {
        self.parts.unstored()
    }

    fn mark_stored(&mut self, parts: &[PartRef]) {
        self.parts.mark_stored(parts);
    }

    fn decoded(&self) -> Option<DecodedParts> {
        self.parts.decoded()
    }

    fn usage(&self) -> Option<PartsUsage> {
        self.parts.usage()
    }
}

impl StoreRuntime {
    /// The runtime for the session store under `state_root`, its three class roots (see
    /// [`StorageClass::store_dir`]), with its deployment key loaded. Loads every setup part each
    /// root holds, in both modes, so a run started before the module did reads its parts back.
    /// It creates sessions in the mode `deployment` creates them in.
    pub async fn open(
        state_root: &Path,
        deployment: DeploymentKey,
        executor: Arc<dyn RunExecutor>,
        idle_ttl: Duration,
    ) -> Result<Self, String> {
        let runtime = Self::open_without_key(
            state_root,
            deployment.configured_id(),
            deployment.new_sessions(),
            executor,
            idle_ttl,
        )
        .await?;
        if !runtime.install_key(deployment) {
            return Err("the deployment key offered has not loaded".into());
        }
        Ok(runtime)
    }

    /// The runtime for the session store under `state_root` before any deployment keys load.
    /// `None` follows the read grants instead of pinning a key for encrypted writes. The runtime
    /// serves plain sessions immediately and creates sessions in mode `new_sessions`.
    pub async fn open_without_key(
        state_root: &Path,
        configured_id: impl Into<Option<u16>>,
        new_sessions: Cipher,
        executor: Arc<dyn RunExecutor>,
        idle_ttl: Duration,
    ) -> Result<Self, String> {
        // Fence rollback before opening existing sessions, without fencing empty roots. A root
        // whose sessions all arrived by move may have only the record-fields floor.
        let floor_path = state_root.join(FEATURE_FLOOR_FILENAME);
        let features = floor::read_floor(&floor_path)
            .map_err(|error| format!("could not read the session store feature floor: {error}"))?;
        if features.contains(SESSION_STORAGE_FEATURE) || features.contains(RECORD_FIELDS_FEATURE_V1)
        {
            floor::raise_floor(&floor_path, WRITTEN_RECORD_FIELDS_FEATURES).map_err(|error| {
                format!("could not raise the session store record fields feature floor: {error}")
            })?;
        }
        // What an import crashed while staging is never published; nothing is staging yet.
        crate::store_import_stage::clear_import_staging(state_root).map_err(|error| {
            format!("the new storage's import staging could not be cleared: {error}")
        })?;
        let deployment = Arc::new(DeploymentKey::unloaded(configured_id).creating(new_sessions));
        let mut roots = Vec::with_capacity(StorageClass::ALL.len());
        for class in StorageClass::ALL {
            let class_root = class.store_root(state_root);
            recovery_index::prepare(&class_root)
                .map_err(|error| format!("prepare {class} recovery candidates: {error}"))?;
            roots.push(RootParts::new(
                &class_root,
                state_root,
                Arc::clone(&deployment),
            ));
        }
        let roots: [RootParts; 3] = roots
            .try_into()
            .unwrap_or_else(|_| unreachable!("one entry per class"));
        let roots_for_cache =
            StorageClass::ALL.map(|class| LocalBackend::new(class.store_root(state_root)));
        if let Err(error) = broca_provider::transport::cache_evidence_files::sweep(
            state_root,
            std::time::SystemTime::now(),
            |name| {
                let addr = SessionAddr(name.to_owned());
                // An unreadable head is not evidence that the session is gone.
                roots_for_cache
                    .iter()
                    .any(|root| !matches!(root.head_stamp(&addr), Ok(None)))
            },
        ) {
            tracing::debug!(target: "lifecycle", %error, "could not sweep restart cache");
        }
        Ok(Self {
            state_root: state_root.to_path_buf(),
            outgoing_receipts: None,
            run_index: None,
            folder_kernel: None,
            new_sessions,
            deployment,
            keys_loaded: tokio::sync::watch::Sender::new(()),
            roots,
            executor,
            cache: Arc::default(),
            idle_ttl,
            billing: None,
            run_events: None,
            send_states: None,
            import_roots: Arc::new(
                crate::store_import::ImportRoots::with_default(
                    None,
                    Some(&crate::store_import::default_import_folder(state_root)),
                )
                .with_scratch(crate::store_import_stage::import_staging_root(state_root)),
            ),
            settled: Arc::default(),
            sealed_view_summaries: Arc::new(crate::store_actor::SealedSummaryCache::kept_under(
                state_root,
            )),
            views: crate::store_reads::ViewCache::new(
                crate::store_reads::ViewCache::MAX_ENTRIES,
                crate::store_reads::ViewCache::MAX_BYTES,
            ),
            heads: Default::default(),
            authorization: Default::default(),
            plan_reads: Default::default(),
            held_calls: Default::default(),
            parked_pages: Default::default(),
            parked_status: Default::default(),
            chat_parts: Default::default(),
            startup_shapes: Default::default(),
            part_names: Default::default(),
            restart_shapes: Arc::new(crate::store_actor::restart_shapes::RestartShapes::new(
                state_root,
            )),
            #[cfg(all(test, feature = "test-clock"))]
            log_reads: Arc::default(),
            #[cfg(all(test, feature = "test-clock"))]
            checkpoint_frame_reads: Arc::default(),
            #[cfg(all(test, feature = "test-clock"))]
            head_reads: Arc::default(),
            #[cfg(all(test, feature = "test-clock"))]
            closed_payer_test: closed_payer::TestHooks::default(),
            #[cfg(all(test, feature = "test-clock"))]
            recovery_head_read_hook: OnceLock::new(),
            #[cfg(all(test, feature = "test-clock"))]
            recovery_inventory_read_hook: OnceLock::new(),
            #[cfg(all(test, feature = "test-clock"))]
            class_probes: Arc::default(),
            #[cfg(all(test, feature = "test-clock"))]
            object_reads: Arc::default(),
            #[cfg(all(test, feature = "test-clock"))]
            object_range_reads: Arc::default(),
            #[cfg(test)]
            held_reopen_projection: None,
            #[cfg(test)]
            chat_start: crate::chat_start::current(),
            #[cfg(test)]
            summary_build_gate: None,
        })
    }

    /// Attach verified evidence before sharing the runtime. The caller must ensure each
    /// history came from a chat copy that was replaced in this state root.
    pub fn with_outgoing_receipts(mut self, snapshot: Snapshot) -> Self {
        assert!(
            self.outgoing_receipts.is_none(),
            "outgoing receipts already attached"
        );
        self.outgoing_receipts = Some(Arc::new(snapshot));
        self
    }

    pub(crate) fn has_outgoing_receipts(&self) -> bool {
        self.outgoing_receipts().is_some()
    }

    pub(crate) fn outgoing_receipts(&self) -> Option<&Arc<Snapshot>> {
        self.outgoing_receipts
            .as_ref()
            .filter(|snapshot| !snapshot.is_empty())
    }

    pub(crate) fn unknown_outgoing_address(&self, key: &BindIdentity) -> bool {
        self.outgoing_receipts
            .as_ref()
            .is_some_and(|snapshot| snapshot.unknown_address(|| broca_core::session_addr(key)))
    }

    #[cfg(test)]
    pub(crate) fn outgoing_receipt_counts(&self) -> (usize, usize) {
        self.outgoing_receipts
            .as_ref()
            .map_or((0, 0), |snapshot| snapshot.counts())
    }

    /// Holds each summary of sealed history an opened session builds until `gate` is notified
    /// (see `StoreActor::with_summary_build_gate`).
    #[cfg(test)]
    pub(crate) fn with_summary_build_gate(mut self, gate: Arc<tokio::sync::Notify>) -> Self {
        self.summary_build_gate = Some(gate);
        self
    }

    /// Holds background seeding on reopened actors and lets the test choose where their
    /// projection readers look. The actor's session and closed reads still use the real root.
    #[cfg(test)]
    pub(crate) fn with_held_reopen_projection(
        mut self,
        gate: Arc<tokio::sync::Notify>,
        readers_root: PathBuf,
    ) -> Self {
        self.held_reopen_projection = Some((gate, readers_root));
        self
    }

    /// Whether a deployment key is available for new encrypted data.
    pub fn key_loaded(&self) -> bool {
        self.deployment.is_loaded()
    }

    /// Installs `key` and tells the open sessions, whose queued sends may wait for what it opens.
    /// `false` when it was installed before.
    fn install_key(&self, key: DeploymentKey) -> bool {
        let installed = self.deployment.install(key);
        if installed {
            self.keys_loaded.send_replace(());
        }
        installed
    }

    /// Installs `deployment` into a runtime opened without it, as the module's key loader does
    /// once the vault answers.
    #[cfg(test)]
    pub(crate) fn load_key_for_test(&self, deployment: DeploymentKey) -> Result<(), String> {
        self.install_key(deployment);
        Ok(())
    }

    /// The mode of the sessions this runtime creates.
    pub fn new_sessions(&self) -> Cipher {
        self.new_sessions
    }

    /// Whether this runtime can create a session now: a plain one always, an encrypted one once
    /// the deployment key has loaded.
    pub fn can_create(&self) -> bool {
        self.new_sessions == Cipher::None || self.key_loaded()
    }

    /// The live deployment keys for opening and creating sessions.
    pub fn deployment(&self) -> &DeploymentKey {
        &self.deployment
    }

    /// The deployment key as [`StoreRuntime::deployment`] gives it, shared, for what outlives a
    /// borrow of the runtime (an import's staging loads the session it publishes with it).
    pub fn deployment_shared(&self) -> Arc<DeploymentKey> {
        Arc::clone(&self.deployment)
    }

    /// Reads file-source imports from `roots` (`import.roots` in `broca.jsonc`, loaded at
    /// boot) instead of broca's own import folder alone. That folder stays the only place an
    /// import deletes its source from.
    pub fn with_import_roots(mut self, roots: Option<Vec<PathBuf>>) -> Self {
        self.import_roots = Arc::new(
            crate::store_import::ImportRoots::with_default(
                roots,
                Some(&crate::store_import::default_import_folder(
                    &self.state_root,
                )),
            )
            // An SQLite source is copied where import staging lives: private to broca, and
            // cleared of what a crash left whenever the session store opens.
            .with_scratch(crate::store_import_stage::import_staging_root(
                &self.state_root,
            ))
            .with_omp_agent_folders(self.import_roots.omp_agent_folders().clone()),
        );
        self
    }

    pub fn with_omp_agent_folders(mut self, folders: crate::store_import::OmpAgentFolders) -> Self {
        self.import_roots = Arc::new((*self.import_roots).clone().with_omp_agent_folders(folders));
        self
    }

    /// Where a file-source import may read from.
    pub fn import_roots(&self) -> Arc<crate::store_import::ImportRoots> {
        Arc::clone(&self.import_roots)
    }

    /// The setup parts of the sessions in mode `cipher` in the root of `class`. A run start names
    /// its tools and plan by part, and a read or a head resolves them through these. The
    /// encrypted sessions' parts are empty until the deployment key loads, and no encrypted
    /// session is served before then.
    pub fn parts_for(&self, class: StorageClass, cipher: Cipher) -> &SharedParts {
        self.roots[class.index()].for_cipher(cipher)
    }

    /// Each class root's setup-part stores, encrypted and plain, with what they hold and how
    /// they have been read, for `memory.report`.
    pub fn setup_store_usage(&self) -> Vec<broca_wire::MemorySetupStore> {
        use broca_session_loop::parts::Parts as _;
        let mut stores = Vec::new();
        for class in StorageClass::ALL {
            for (mode, cipher) in [
                ("encrypted", Cipher::XChaCha20Poly1305),
                ("plain", Cipher::None),
            ] {
                let Some(usage) = self.parts_for(class, cipher).usage() else {
                    continue;
                };
                stores.push(broca_wire::MemorySetupStore {
                    class: class.to_string(),
                    mode: mode.to_owned(),
                    held_parts: usage.held_parts,
                    held_bytes: usage.held_bytes,
                    unstored_bytes: usage.unstored_bytes,
                    store_reads: usage.store_reads,
                    store_read_bytes: usage.store_read_bytes,
                    reads_after_eviction: usage.reads_after_eviction,
                    decodes: usage.decodes,
                    decoded_bytes: usage.decoded_bytes,
                });
            }
        }
        stores
    }

    /// The facts of runs that have ended, kept for `run.status` and `run.result`.
    pub fn settled_runs(&self) -> &crate::store_status::SettledRuns {
        &self.settled
    }

    /// Forgets what the checks of the session at `address` kept of its sealed history, on disk
    /// too: it was deleted, moved away or archived.
    pub(crate) fn forget_sealed_view_summary(&self, address: &SessionAddr) {
        self.sealed_view_summaries.forget(address);
    }

    #[cfg(test)]
    pub(crate) fn sealed_view_summaries_for_test(
        &self,
    ) -> &Arc<crate::store_actor::SealedSummaryCache> {
        &self.sealed_view_summaries
    }

    /// The state root whose new storage this runtime serves.
    pub fn state_root(&self) -> &Path {
        &self.state_root
    }

    fn run_index_path(&self) -> PathBuf {
        // The claim key uses the opening path's spelling, not a canonicalized path.
        self.state_root.join("run-index.db")
    }

    pub(crate) fn folder_kernel(&self) -> Option<&crate::store_head::folder_observation::Kernel> {
        self.folder_kernel.as_ref()
    }

    /// Give a rig the run index that the program always has. Its chats then follow their folders,
    /// so its plan admitter has to answer about them.
    #[cfg(any(test, feature = "test-clock"))]
    #[doc(hidden)]
    pub fn with_run_index_for_test(mut self) -> Self {
        let path = self.run_index_path();
        let index = Arc::new(SqliteStore::open(&path).unwrap());
        self.folder_kernel = Some(crate::store_head::folder_observation::Kernel::new(
            path,
            index.clone(),
        ));
        self.run_index = Some(index);
        self
    }

    #[cfg(test)]
    pub(crate) fn with_folder_observation_for_test(
        self,
        count: Arc<std::sync::atomic::AtomicUsize>,
    ) -> Self {
        let mut runtime = self.with_run_index_for_test();
        runtime.folder_kernel = runtime
            .folder_kernel
            .map(|kernel| kernel.count_probes(count));
        runtime
    }

    /// Retire the local folder permission before changing the session head.
    /// The caller must keep its session lease or move cut exclusion until the guard drops.
    pub(crate) fn retire_folder_evidence(
        &self,
        bind: &BindIdentity,
    ) -> Result<RetirementGuard<'_>, RetirementError> {
        RetirementGuard::retire(
            self.run_index.as_deref(),
            &self.run_index_path(),
            bind,
            self.folder_kernel.is_some(),
        )
    }

    #[cfg(feature = "test-clock")]
    #[doc(hidden)]
    pub fn run_index_for_test(&self) -> Option<(&Arc<SqliteStore>, PathBuf)> {
        Some((self.run_index.as_ref()?, self.run_index_path()))
    }

    /// Sample SQLite's version on a separate connection to detect commits by the actor.
    #[cfg(feature = "test-clock")]
    #[doc(hidden)]
    pub fn fixture_index_version(&self) -> impl Fn() -> i64 {
        let reader = rusqlite::Connection::open_with_flags(
            self.run_index_path(),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        move || {
            reader
                .query_row("PRAGMA data_version", [], |row| row.get(0))
                .unwrap()
        }
    }

    /// The views kept of sessions no actor holds.
    pub fn views(
        &self,
    ) -> &crate::store_reads::ViewCache<crate::store_read::StoredView<LocalBackend>> {
        &self.views
    }

    /// Writes the spend facts of every run in the session store to `billing`, the deployment's
    /// usage export.
    pub fn with_billing(mut self, billing: crate::store_billing::StoreBilling) -> Self {
        self.billing = Some(billing);
        self
    }

    /// Reads chats' earlier parts from `folders`, beside the store's own.
    pub fn with_part_folders(mut self, folders: Vec<crate::chat_parts::PartFolder>) -> Self {
        self.chat_parts.folders = folders;
        self
    }

    /// Sessions opened from now on hand their run events to `sink`.
    pub fn with_run_events(mut self, sink: Arc<dyn crate::store_run_events::RunEventSink>) -> Self {
        self.run_events = Some(sink);
        self
    }

    /// Sessions opened from now on hand their send state notices to `sink`.
    pub fn with_send_states(
        mut self,
        sink: Arc<dyn crate::store_send_states::SendStateSink>,
    ) -> Self {
        self.send_states = Some(sink);
        self
    }

    /// Whether the session `key` is kept in the session store: whether its head exists in one of
    /// its roots. A head that can't be checked, or one found in two roots, is an error, never
    /// read as absent.
    pub fn holds(&self, key: &BindIdentity) -> Result<bool, OpenError> {
        Ok(self.class_of(key)?.is_some())
    }

    pub fn check_move(&self, key: &BindIdentity, write: bool) -> Result<(), OpenError> {
        self.check_move_for(
            key,
            if write {
                MoveAccess::Write
            } else {
                MoveAccess::Read
            },
        )
    }

    /// Refuses the session `key` when it was left, is moving or has moved away, as far as
    /// `access` is affected by that. A session that was left refuses first: nothing lifts that,
    /// while the freeze it still carries would answer that it moves.
    pub fn check_move_for(&self, key: &BindIdentity, access: MoveAccess) -> Result<(), OpenError> {
        if access != MoveAccess::Fate {
            self.refuse_left(&SessionAddr(broca_core::session_addr(key)))?;
        }
        let write = access == MoveAccess::Write;
        // The session's head, when a root keeps it.
        let head = || -> Result<Option<broca_session_store::head::Head>, OpenError> {
            let Some(class) = self.class_of(key)? else {
                return Ok(None);
            };
            #[cfg(all(test, feature = "test-clock"))]
            self.closed_payer_test
                .probe(closed_payer::Probe::MovementHead);
            let Some((stored, _)) = self.backend(class)
                .read_stored_head(&SessionAddr(broca_core::session_addr(key)))
                .map_err(|error| {
                    tracing::warn!(session = ?key, ?error, "read the session's stored head to check its move");
                    OpenError::Open("broca could not check whether this session has moved. Try again.".into())
                })?
            else {
                return Ok(None);
            };
            let (head, _) = broca_session_store::head::open(&stored, self.deployment())
                .map_err(|error| open_error(key, SessionError::Head(error), false))?;
            Ok(Some(head))
        };
        use broca_records::move_fence::Tombstone;
        if let Some(tombstone) = self.move_tombstone(key)? {
            if let Tombstone::Archived(archived) = tombstone {
                return Err(OpenError::SessionArchived {
                    archive: archived.archive,
                });
            }
            // The fence names the new computer by its backup author id, which a caller is never
            // told. The head names its box id when the release gave one, and the fence does
            // once the head is deleted. A head that can't be read yet still leaves the session
            // refused, naming no computer.
            let holder = match (tombstone, head()) {
                (Tombstone::Moved(moved), _) if moved.holder_box.is_some() => moved.holder_box,
                (_, Ok(Some(head))) => match head.residence {
                    broca_session_store::head::Residence::Moved(moved) => moved.holder_box,
                    _ => None,
                },
                _ => None,
            };
            return Err(OpenError::SessionMoved { holder });
        }
        if write {
            self.refuse_unfinished_move(key)?;
        }
        let Some(head) = head()? else {
            return Ok(());
        };
        match head.residence {
            broca_session_store::head::Residence::Moving(cut_id) if write => {
                Err(OpenError::SessionMoving { cut_id })
            }
            broca_session_store::head::Residence::Moved(moved) => Err(OpenError::SessionMoved {
                holder: moved.holder_box,
            }),
            broca_session_store::head::Residence::Archived(archived) => {
                Err(OpenError::SessionArchived {
                    archive: archived.archive,
                })
            }
            _ => Ok(()),
        }
    }

    /// Refuses the session `key` while a move takes it away or brings it here, whatever its head
    /// says. A release that is being finished has already written that the session moved, and an
    /// arrival leaves that in place until its last step.
    pub(crate) fn refuse_unfinished_move(&self, key: &BindIdentity) -> Result<(), OpenError> {
        use broca_records::move_fence::{read_json, Freeze};
        let moving = broca_records::move_fence::moving_path(
            &self.state_root,
            &broca_core::session_addr(key),
        );
        match read_json::<Freeze>(&moving).map_err(|error| fence_unread(key, &error))? {
            Some(freeze) => Err(OpenError::SessionMoving {
                cut_id: freeze.cut_id,
            }),
            None => self.check_arrives(key),
        }
    }

    /// Refuses the session `key`, which no root holds, when it moved away and its copy here was
    /// deleted since: its name stays held until it comes back. With `write`, also while a move
    /// brings it here.
    pub(crate) fn check_absent(&self, key: &BindIdentity, write: bool) -> Result<(), OpenError> {
        match self.move_tombstone(key)? {
            Some(_) => self.check_move(key, write),
            None if write => self.check_arrives(key),
            None => Ok(()),
        }
    }

    /// The legacy fence filename used by test fixtures.
    #[cfg(test)]
    pub(crate) fn moved_file(&self, key: &BindIdentity) -> PathBuf {
        broca_records::move_fence::moved_path(
            &self.state_root,
            &broca_core::session_addr(key),
            None,
        )
    }

    /// Whether the session left a terminal fence. A fence that can't be read counts as still here.
    pub(crate) fn has_left(&self, key: &BindIdentity) -> bool {
        self.move_tombstone(key)
            .is_ok_and(|tombstone| tombstone.is_some())
    }

    pub(crate) fn move_tombstone(
        &self,
        key: &BindIdentity,
    ) -> Result<Option<broca_records::move_fence::Tombstone>, OpenError> {
        use broca_records::move_fence;
        use broca_session_store::{codec::hex, head};
        let addr = SessionAddr(broca_core::session_addr(key));
        let unread = |error| fence_unread(key, &error);
        let legacy = || move_fence::read_moved(&self.state_root, &addr.0, None).map_err(unread);
        let bytes = self.stored_head_bytes(&addr);
        if let Ok(Some(bytes)) = &bytes {
            if let Ok((incarnation, history)) = head::stored_history(bytes) {
                return move_fence::matching_moved(
                    &self.state_root,
                    &addr.0,
                    &hex(&incarnation.0),
                    history.map(|id| hex(&id.0)).as_deref(),
                )
                .map_err(unread);
            }
        }
        // A legacy mark already reserved a headless address before scoped marks existed.
        if let Some(mark) = legacy()? {
            return Ok(Some(mark));
        }
        for (name, history) in move_fence::moved_names(&self.state_root).map_err(unread)? {
            if name != addr.0 || history.is_none() {
                continue;
            }
            if !matches!(bytes, Ok(None)) {
                return Err(unread(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "cannot identify the move fence without the stored head",
                )));
            }
            if let Some(mark) =
                move_fence::read_moved(&self.state_root, &addr.0, history.as_deref())
                    .map_err(unread)?
            {
                return Ok(Some(mark));
            }
        }
        Ok(None)
    }

    /// The class of the root holding the session `key`'s head, `None` when no root holds it.
    /// Errors as [`holds`](Self::holds).
    pub fn class_of(&self, key: &BindIdentity) -> Result<Option<StorageClass>, OpenError> {
        #[cfg(all(test, feature = "test-clock"))]
        self.class_probes
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        head_class(&self.state_root, key)
    }

    /// Whether the session `key`, kept here, can be read now: every session once the deployment
    /// key has loaded, and a plain one before. `false` for a session no root holds.
    pub fn readable_now(&self, key: &BindIdentity) -> Result<bool, OpenError> {
        if self.key_loaded() {
            return Ok(true);
        }
        match self.class_of(key)? {
            Some(class) => Ok(stored_cipher(&self.state_root, class, key)? == Cipher::None),
            None => Ok(false),
        }
    }

    /// The store of the root of `class`. Its writes don't hold up the runtime's other tasks while
    /// they wait for the disk (see [`blocking::section`]).
    pub(crate) fn backend(&self, class: StorageClass) -> LocalBackend {
        let backend =
            LocalBackend::for_state_root(class.store_root(&self.state_root), &self.state_root)
                .with_blocking_section(blocking::section);
        #[cfg(all(test, feature = "test-clock"))]
        let backend = backend
            .with_log_reads_for_test(
                Arc::clone(&self.log_reads),
                Arc::clone(&self.checkpoint_frame_reads),
            )
            .with_head_reads_for_test(Arc::clone(&self.head_reads))
            .with_object_reads_for_test(Arc::clone(&self.object_reads))
            .with_range_reads_for_test(Arc::clone(&self.object_range_reads));
        backend
    }

    /// Only lower the cache cap, so a small fixture can exercise an uncached read.
    #[cfg(all(test, feature = "test-clock"))]
    pub(crate) fn with_view_bytes_for_test(mut self, max_bytes: u64) -> Self {
        assert!(max_bytes <= crate::store_reads::ViewCache::MAX_BYTES);
        self.views = crate::store_reads::ViewCache::new(
            crate::store_reads::ViewCache::MAX_ENTRIES,
            max_bytes,
        );
        self
    }

    /// The store of the root of `class`, for a reader or writer that holds no actor: a fork's
    /// own session (`crate::fork_answer`).
    pub(crate) fn class_backend(&self, class: StorageClass) -> LocalBackend {
        self.backend(class)
    }

    /// The executor this runtime's sessions run on.
    pub(crate) fn executor(&self) -> &Arc<dyn RunExecutor> {
        &self.executor
    }

    /// Where spend facts are written, when this runtime writes them.
    pub fn billing(&self) -> Option<&crate::store_billing::StoreBilling> {
        self.billing.as_ref()
    }

    /// The session `key` as it stands now, read-only: writing nothing and taking no lease (see
    /// `Session::view`). The view is kept, and served again while the session stays where it
    /// was read (see `store_reads::ViewCache`). A session whose creation never committed holds no
    /// record, so it reads as having none (`None`). A log that needs a recovery refuses,
    /// transiently ([`OpenError::NeedsRecovery`]): a request has it repaired and reads it again
    /// (`LineageRegistry::repaired_view`).
    pub async fn current_view(
        &self,
        key: &BindIdentity,
    ) -> Result<Option<Arc<crate::store_read::StoredView<LocalBackend>>>, OpenError> {
        self.current_view_for(key, "unnamed").await
    }

    /// [`current_view`](Self::current_view), counting a load under `reason` in the memory
    /// report (see `store_reads::ViewCache::view`).
    pub async fn current_view_for(
        &self,
        key: &BindIdentity,
        reason: &'static str,
    ) -> Result<Option<Arc<crate::store_read::StoredView<LocalBackend>>>, OpenError> {
        match self.class_of(key)? {
            Some(class) => self
                .current_view_in(key, class, reason)
                .await
                .map_err(|error| view_error(key, error)),
            None => Ok(None),
        }
    }

    /// [`current_view`](Self::current_view) of the session `key`, kept in the root of `class`.
    pub(crate) async fn current_view_in(
        &self,
        key: &BindIdentity,
        class: StorageClass,
        reason: &'static str,
    ) -> Result<Option<Arc<crate::store_read::StoredView<LocalBackend>>>, SessionError> {
        self.current_view_in_tracked(key, class, reason, &mut false)
            .await
    }

    async fn current_view_in_tracked(
        &self,
        key: &BindIdentity,
        class: StorageClass,
        reason: &'static str,
        raced: &mut bool,
    ) -> Result<Option<Arc<crate::store_read::StoredView<LocalBackend>>>, SessionError> {
        let addr = SessionAddr(broca_core::session_addr(key));
        let backend = self.backend(class);
        for _ in 0..POSITION_TRIES {
            let position = match Session::stored_position(&backend, &addr, self.deployment()).await
            {
                Ok(Some(position)) => position,
                Ok(None) => return Ok(None),
                Err(error) => return Err(error),
            };
            match self.view_at(key, class, position, reason).await {
                // A writer moved the head between the probe and the load: probe again.
                Err(SessionError::Moved) => {
                    *raced = true;
                    continue;
                }
                Err(SessionError::Missing) => {
                    *raced = true;
                    return Ok(None);
                }
                other => return other.map(Some),
            }
        }
        // Still moving: read it as it is, without keeping the view.
        match Box::pin(load_stored_view(
            backend,
            &addr,
            &triple(key),
            self.deployment(),
            reason,
        ))
        .await
        .map(Box::new)
        {
            Ok(view) => {
                let position = view.position();
                Box::pin(self.learn_plan_reads(key, class, &view, false)).await;
                Box::pin(self.learn_parked_status(key, class, &view, None)).await;
                let view = crate::store_read::StoredView::lazy(view, position, None);
                self.views.count_unkept(&view.address().0, reason, &view);
                Ok(Some(Arc::new(view)))
            }
            Err(SessionError::Missing) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// The heads kept for sessions no actor holds.
    pub(crate) fn heads(&self) -> &crate::store_head::KeptHeads {
        &self.heads
    }

    pub(crate) fn authorization(&self) -> &crate::store_authorization::AuthorizationCache {
        &self.authorization
    }

    pub(crate) fn plan_reads(&self) -> &plan_reads::PlanReads {
        &self.plan_reads
    }

    pub(crate) async fn learn_plan_reads<B: broca_session_store::backend::SessionBackend>(
        &self,
        key: &BindIdentity,
        class: StorageClass,
        session: &Session<B>,
        closing: bool,
    ) {
        self.plan_reads
            .learn(
                key,
                class,
                session,
                self.parts_for(class, session.head().cipher()),
                closing,
            )
            .await;
    }

    pub(crate) fn parked_pages(&self) -> &crate::store_read::parked_page::ParkedPages {
        &self.parked_pages
    }

    /// Where the session `key` stands now, when no actor holds it: the root it is kept in, and
    /// the position a kept head is matched against, read from the session's head and its open
    /// log's length alone. `None` otherwise, and for anything this cheap read can't settle (a
    /// session moving, moved or needing a recovery), which the full read answers. A kept head
    /// skips the expiry check every other read makes, so a session in the ephemeral root, which
    /// can expire while it stays put, is left out once its deadline at this position has come.
    /// That deadline is read from its ledger once per position (see [`Self::deadline_at`]).
    pub(crate) async fn closed_position(
        &self,
        registry: &crate::LineageRegistry,
        key: &BindIdentity,
    ) -> Option<(StorageClass, Position)> {
        if registry.open_handle(key).is_some() {
            return None;
        }
        let _let_go = LetGoIfOpened::watch(self, registry, key);
        let class = self.class_of(key).ok()??;
        let addr = SessionAddr(broca_core::session_addr(key));
        // Left to the full read, which refuses it.
        if self.keeps_off(&addr) {
            return None;
        }
        let position = Session::stored_position(&self.backend(class), &addr, self.deployment())
            .await
            .ok()??;
        // Without retention nothing expires, as the expiry check finds.
        let retention = registry.handle().retention_service();
        if let (StorageClass::Ephemeral, Some(retention)) = (class, retention) {
            let known = Box::pin(self.deadline_at(key, class, position, &retention)).await;
            let deadline = match known {
                Some(deadline) => deadline,
                None => {
                    let view = self.view_at(key, class, position, "expiry").await.ok()?;
                    self.deadline_of(key, &view, Some(&retention)).await.ok()?
                }
            };
            if deadline.is_some_and(|deadline| deadline <= retention.clock.now_ms()) {
                return None;
            }
        }
        Some((class, position))
    }

    /// The session `key`, kept in the root of `class`, as it stood at `position`: the kept view,
    /// or one loaded there and kept.
    pub async fn view_at(
        &self,
        key: &BindIdentity,
        class: StorageClass,
        position: Position,
        reason: &'static str,
    ) -> Result<Arc<crate::store_read::StoredView<LocalBackend>>, SessionError> {
        let addr = broca_core::session_addr(key);
        let load = self.load_view(key, class, position, None, Stay::UntilWritten);
        self.views.view(&addr, position, reason, load).await
    }

    /// The session `key`, kept in the root of `class`, loaded as it stood at `position`, with
    /// its control stream's head there when `stream_head` gives it, else projected.
    async fn load_view(
        &self,
        key: &BindIdentity,
        class: StorageClass,
        position: Position,
        stream_head: Option<Option<broca_core::Cursor>>,
        stay: Stay,
    ) -> Result<crate::store_read::StoredView<LocalBackend>, SessionError> {
        // Only a cache miss runs the large future that rebuilds session state from the log.
        let view = Box::pin(Session::view_at(
            self.backend(class),
            SessionAddr(broca_core::session_addr(key)),
            &triple(key),
            self.deployment(),
            &position,
        ))
        .await
        .map(Box::new)?;
        if view.position() == position {
            // Hold the view on the heap before reading any ledger or setup data it needs.
            self.authorization.learn_view(
                key,
                class,
                &view,
                self.parts_for(class, view.head().cipher()),
            );
            // What a later read at this position is answered from. A running session has left the
            // position before one comes.
            if stay == Stay::UntilWritten {
                Box::pin(self.learn_plan_reads(key, class, &view, false)).await;
                Box::pin(self.learn_parked_status(key, class, &view, None)).await;
            }
        }
        Ok(crate::store_read::StoredView::lazy(
            view,
            position,
            stream_head,
        ))
    }

    /// The session `key`, kept in the root of `class`, as it stands now: at `position` when the
    /// caller just probed it there, else probed here.
    async fn view_from(
        &self,
        key: &BindIdentity,
        class: StorageClass,
        position: Option<Position>,
        reason: &'static str,
        raced: &mut bool,
    ) -> Result<Option<Arc<crate::store_read::StoredView<LocalBackend>>>, SessionError> {
        if let Some(position) = position {
            match self.view_at(key, class, position, reason).await {
                // A writer moved the head since the caller's probe: probe again.
                Err(SessionError::Moved) => *raced = true,
                Err(SessionError::Missing) => {
                    *raced = true;
                    return Ok(None);
                }
                other => return other.map(Some),
            }
        }
        self.current_view_in_tracked(key, class, reason, raced)
            .await
    }

    /// Serves a read that accepts more than one reply variant, without checking its reply.
    pub(crate) async fn read_raw(
        &self,
        registry: &crate::LineageRegistry,
        key: &BindIdentity,
        request: crate::store_reads::StoreReadRequest,
    ) -> Result<Option<crate::store_reads::StoreReadReply>, crate::serve::ServeError> {
        // Recovery can open an actor. Keep that large future off every caller's stack,
        // including callers that compose several reads into one request future.
        Box::pin(self.read_inner(registry, key, request, None, None, (false, None)))
            .await
            .map(|served| served.map(|(reply, _)| reply))
    }

    /// Serves the typed `question` on the session `key` through the shared read core.
    /// The outer `None` means the session holds no records and an outer `Err` is a
    /// refusal or a reply mismatch; a matching reply's own payload, including its inner result,
    /// is inside `Some`. Flattens [`read_checked`](Self::read_checked).
    pub(crate) async fn read<Q: crate::store_reads::query::Query>(
        &self,
        registry: &crate::LineageRegistry,
        key: &BindIdentity,
        question: Q,
    ) -> Result<Option<Q::Answer>, crate::serve::ServeError> {
        self.read_checked(registry, key, question)
            .await?
            .transpose()
    }

    /// Serves `question` like [`read`](Self::read), keeping a reply mismatch apart
    /// from the read's own outer errors: an outer `Err` is only a refusal from the read itself
    /// (never a reply mismatch), `Ok(None)` is a session the store doesn't hold, and inside
    /// `Ok(Some(..))` is the result of `Q::check_reply` whose `Err` is only a reply mismatch
    /// (`Q::Answer` itself, inside `Ok`, keeps any inner error the matching reply carried).
    /// Callers that treat a mismatch differently from an ordinary refusal use this directly.
    pub(crate) async fn read_checked<Q: crate::store_reads::query::Query>(
        &self,
        registry: &crate::LineageRegistry,
        key: &BindIdentity,
        question: Q,
    ) -> CheckedRead<Q::Answer> {
        let served = Box::pin(self.read_inner(
            registry,
            key,
            question.into_request(),
            None,
            None,
            (false, None),
        ))
        .await?
        .map(|(reply, _)| reply);
        Ok(served.map(Q::check_reply))
    }

    /// [`read`](Self::read), starting from `probe`, the root and position
    /// [`closed_position`](Self::closed_position) just read, rather than probing the session
    /// again. With the answer comes the position of the session as stored it was served from,
    /// when no actor held the session or a slot for it.
    pub(crate) async fn read_probed<Q: crate::store_reads::query::Query>(
        &self,
        registry: &crate::LineageRegistry,
        key: &BindIdentity,
        question: Q,
        probe: Option<(StorageClass, Position)>,
        probing: (bool, Option<&mut OwnershipProbe>),
    ) -> Result<Option<(Q::Answer, Option<Position>)>, crate::serve::ServeError> {
        let served =
            Box::pin(self.read_inner(registry, key, question.into_request(), probe, None, probing))
                .await?;
        served
            .map(|(reply, at)| Q::check_reply(reply).map(|answer| (answer, at)))
            .transpose()
    }

    /// The session `key` as stored up to its durable end, for a read that runs its own code over
    /// the session rather than one [`execute`](crate::store_reads::execute) runs. It passes the
    /// same checks as [`read`](Self::read): the expiry check, a recovery before a
    /// closed session that needs one is read, and an open actor making its records durable first,
    /// so the view never holds records a power loss could still take back. `reason` counts a load
    /// in the memory report. `None` for a session whose creation never committed.
    pub(crate) async fn durable_view(
        &self,
        registry: &crate::LineageRegistry,
        key: &BindIdentity,
        reason: &'static str,
    ) -> Result<Option<Arc<crate::store_read::StoredView<LocalBackend>>>, crate::serve::ServeError>
    {
        use crate::store_reads::query::{self, Query as _};
        let Some(class) = self.class_of(key)? else {
            return Ok(None);
        };
        for _ in 0..POSITION_TRIES {
            let mut served = None;
            let read = self.read_inner(
                registry,
                key,
                query::DurableView(reason).into_request(),
                None,
                Some(&mut served),
                (false, None),
            );
            let position = match Box::pin(read).await? {
                Some((reply, _)) => query::DurableView::check_reply(reply)?,
                None => return Ok(None),
            };
            // A closed session was read from a view loaded at that position: serve it again
            // rather than load it twice when it was too large to keep.
            if let Some(view) = served.filter(|view| view.position() == position) {
                return Ok(Some(view));
            }
            match self.view_at(key, class, position, reason).await {
                Ok(view) => return Ok(Some(view)),
                // The actor sealed after naming its position: ask it again.
                Err(SessionError::Moved) => continue,
                Err(SessionError::Missing) => return Ok(None),
                Err(error) => return Err(view_error(key, error).into()),
            }
        }
        Err(view_error(key, SessionError::Moved).into())
    }

    /// [`read`](Self::read), keeping in `served` the view a closed session's read was
    /// served from, when it was served from one.
    async fn read_inner(
        &self,
        registry: &crate::LineageRegistry,
        key: &BindIdentity,
        request: crate::store_reads::StoreReadRequest,
        probe: Option<(StorageClass, Position)>,
        served: Option<&mut Option<Arc<crate::store_read::StoredView<LocalBackend>>>>,
        (mut head_close_race, mut ownership_probe): (bool, Option<&mut OwnershipProbe>),
    ) -> Result<
        Option<(crate::store_reads::StoreReadReply, Option<Position>)>,
        crate::serve::ServeError,
    > {
        use crate::store_reads::media_timing::Phase;
        use crate::store_reads::StoreReadRequest;
        let _let_go = LetGoIfOpened::watch(self, registry, key);
        if !request.answers_when_left() {
            self.refuse_left(&SessionAddr(broca_core::session_addr(key)))?;
        }
        let head = matches!(&request, StoreReadRequest::Head);
        let upload_link = matches!(&request, StoreReadRequest::UploadLink(_));
        let status_poll = matches!(
            &request,
            StoreReadRequest::SendStatus { .. }
                | StoreReadRequest::RunStatus(_)
                | StoreReadRequest::RunStatusReply(_)
        );
        let run = match &request {
            crate::store_reads::StoreReadRequest::RunAdmission(run)
            | crate::store_reads::StoreReadRequest::RunStatus(run)
            | crate::store_reads::StoreReadRequest::RunStatusReply(run)
            | crate::store_reads::StoreReadRequest::RunResult(run) => Some(run.0.as_str()),
            _ => None,
        };
        // The root the session is kept in, found once and passed down: every probe is a few file
        // checks, and this is the floor of every poll of a closed session. A session never
        // changes roots, so a read that finds none finds no session.
        let class = match probe {
            Some((class, _)) => Some(class),
            None => self.class_of(key)?,
        };
        if let Some(proof) = &mut ownership_probe {
            proof.note_class(class);
        }
        let mut position = probe.map(|(_, position)| position);
        if !request.is_authorization() && registry.open_handle(key).is_none() {
            // No actor holds the session: from here the read loads it as stored, on its own.
            crate::store_reads::turn::place_taken().await;
        }
        let expiry_timing = Phase::Expiry.start();
        let expiry = if ownership_probe.is_some() {
            Box::pin(registry.probe_bind_expiry(self, key, Some(class))).await?
        } else {
            // On the heap: it holds everything that deleting a due session needs, which few reads do.
            Box::pin(registry.check_expired_on(
                self,
                key,
                run,
                Some(class),
                !upload_link && !request.is_model_costs(),
            ))
            .await?
        };
        drop(expiry_timing);
        if let Some(proof) = &mut ownership_probe {
            proof.note_expiry(&expiry);
            // This read was preceded by an expiry probe. A newly due session is a change
            // during authorization, not evidence that the earlier position was terminal.
            proof.raced |= expiry.deadline.is_some();
            if expiry.needs_repair || expiry.deadline.is_some() {
                return Ok(None);
            }
        }
        let mut probed = expiry.view;
        let Some(class) = class else {
            return Ok(None);
        };
        if probed.is_none() {
            if matches!(
                request,
                StoreReadRequest::PlanView | StoreReadRequest::Baseline
            ) {
                if let Some((reply, at)) = Box::pin(self.read_parked_plan(
                    registry,
                    key,
                    class,
                    expiry.unexpired_position.or(position),
                    &request,
                ))
                .await
                {
                    return Ok(Some((reply, Some(at))));
                }
            }
            if let Some((reply, at)) = self
                .read_parked_status(
                    registry,
                    key,
                    class,
                    expiry.unexpired_position,
                    &request,
                    expiry.deletion_generation,
                )
                .await
            {
                return Ok(Some((reply, Some(at))));
            }
            if let Some((reply, at)) = Box::pin(self.read_cold_status(
                registry,
                key,
                class,
                expiry.unexpired_position.or(position),
                &request,
                expiry.deletion_generation,
            ))
            .await
            {
                return Ok(Some((reply, Some(at))));
            }
        }
        if let crate::store_reads::StoreReadRequest::Page(page) = &request {
            if probed.is_none() && registry.slot_state(key).is_none() {
                if let Some((answer, at)) = Box::pin(self.parked_pages.read(
                    self,
                    registry,
                    key,
                    class,
                    expiry.unexpired_position,
                    page,
                ))
                .await
                {
                    return Ok(Some((
                        crate::store_reads::StoreReadReply::Page(Ok(answer)),
                        Some(at),
                    )));
                }
            }
        }
        let no_actor = registry.open_handle(key).is_none();
        if head && no_actor && (head_close_race || registry.slot_state(key) == Some("closing")) {
            head_close_race = true;
            if let Some(reply) = self.head_after_close(registry, key).await {
                return Ok(Some((reply, None)));
            }
            position = None;
        }
        if !request.is_authorization()
            && !request.is_model_costs()
            && (!head || no_actor)
            && registry.open_handle(key).is_none()
        {
            let view_timing = Phase::View.start();
            let current = match probed.take() {
                Some(view) => Ok(Some(view)),
                None => {
                    self.view_from(
                        key,
                        class,
                        position,
                        stored_view_reason(&request, head_close_race),
                        &mut false,
                    )
                    .await
                }
            };
            drop(view_timing);
            let needs_actor = match current {
                Ok(Some(view)) => {
                    // Acceptance and the stored media don't depend on recovering an interrupted
                    // run or draining a queued send. A link read must not start either one.
                    let needs_actor = !upload_link && recovery_changes_reads(&view);
                    if !needs_actor {
                        probed = Some(view);
                    }
                    needs_actor
                }
                Ok(None) => {
                    // A cold status probe can meet the log removal, then the ordinary read
                    // finds no head. Preserve the deletion refusal rather than an unknown ID.
                    if status_poll && self.policy_deleted_without_head(key) {
                        return Err(crate::serve::ServeError::UnknownSession);
                    }
                    return Ok(None);
                }
                Err(SessionError::NeedsRecovery) => true,
                Err(error) => return Err(view_error(key, error).into()),
            };
            if needs_actor {
                if upload_link {
                    return Err(OpenError::NeedsRecovery.into());
                }
                // The background inventory is only a liveness aid. This session's actor
                // must recover before any read can observe state that recovery would change.
                let _actor = Phase::Actor.start();
                Box::pin(registry.recover_for_store_read(key)).await?;
            }
        }
        let reached_actor = match self
            .read_by_actor(registry, key, class, &request, probed.as_ref())
            .await
        {
            ByActor::Answered(answer) => return answer.map(|reply| Some((*reply, None))),
            ByActor::NoActor => false,
            ByActor::Closed => true,
        };
        if head && (reached_actor || !no_actor) {
            head_close_race = true;
            if let Some(reply) = self.head_after_close(registry, key).await {
                return Ok(Some((reply, None)));
            }
        }
        // The recovery probe already loaded this immutable position. An actor that held the
        // session meanwhile may have moved it: recheck its position then, not its contents, so a
        // view too large to cache is still loaded only once per read. With no actor met, the
        // view is the session where this read found it.
        let probed = match probed {
            Some(view) if reached_actor => {
                let position = Session::stored_position(
                    &self.backend(class),
                    &SessionAddr(broca_core::session_addr(key)),
                    self.deployment(),
                )
                .await
                .map_err(|error| view_error(key, error))?;
                position
                    .filter(|position| *position == view.position())
                    .map(|_| view)
            }
            probed => probed,
        };
        if request.keeps_authorization()
            && probed.is_none()
            && !reached_actor
            && registry.slot_state(key).is_none()
        {
            let current = Session::stored_position(
                &self.backend(class),
                &SessionAddr(broca_core::session_addr(key)),
                self.deployment(),
            )
            .await;
            #[cfg(all(test, feature = "test-clock"))]
            if let Ok(at) = current {
                closed_position_test_hook::observed(at);
                if at.is_some() {
                    self.closed_payer_test
                        .probe(closed_payer::Probe::AuthorizationLogEnd);
                }
            }
            if let Some(proof) = &mut ownership_probe {
                proof.note_position_result(class, &current);
            }
            let current = current.ok().flatten();
            position = expiry.unexpired_position.or(current);
            if let Some(at) = current.filter(|at| {
                registry.slot_state(key).is_none()
                    && (class != StorageClass::Ephemeral || expiry.unexpired_position == Some(*at))
            }) {
                if let Some(reply) = Box::pin(self.read_closed_authorization(
                    registry,
                    key,
                    class,
                    at,
                    &request,
                    (expiry.deletion_generation, ownership_probe.as_deref_mut()),
                ))
                .await
                {
                    return Ok(Some((reply, Some(at))));
                }
            }
        }
        let view_timing = Phase::View.start();
        let mut repinned = false;
        let current = match probed {
            Some(view) => Some(view),
            None => {
                let reason = stored_view_reason(&request, head_close_race);
                #[cfg(all(test, feature = "test-clock"))]
                if request.keeps_authorization() {
                    self.closed_payer_test
                        .probe(closed_payer::Probe::AuthorizationFallback);
                }
                let position = position.filter(|_| !reached_actor);
                let read = match self
                    .view_from(key, class, position, reason, &mut repinned)
                    .await
                {
                    // Who may ask is decided from the repaired records. The expiry check has the
                    // log repaired for a session that can expire, so one that still needs it
                    // after that can't be repaired.
                    Err(error @ SessionError::NeedsRecovery)
                        if request.is_authorization() && !expiry.needs_repair =>
                    {
                        if let Some(proof) = &mut ownership_probe {
                            proof.repair_dependent = true;
                            return Ok(None);
                        }
                        Box::pin(registry.repair_damaged(key))
                            .await
                            .map_err(|failed| failed.or(view_error(key, error)))?;
                        self.view_from(key, class, None, reason, &mut repinned)
                            .await
                    }
                    read => read,
                };
                read.map_err(|error| view_error(key, error))?
            }
        };
        drop(view_timing);
        if let Some(proof) = &mut ownership_probe {
            proof.raced |= repinned;
        }
        let Some(view) = current else {
            if let Some(proof) = &mut ownership_probe {
                proof.note_position(None);
            }
            if request.keeps_authorization() && position.is_some() {
                // A pinned session can disappear during the projection. Do not treat it
                // as an address that never had an owner.
                if self.policy_deleted_without_head(key) {
                    return Err(crate::serve::ServeError::UnknownSession);
                }
                return Err(view_error(key, SessionError::Missing).into());
            }
            return Ok(None);
        };
        // The head may have changed since retention checked it for expiry. Authorize only at the
        // position that check saw, never at a newer one it didn't check.
        if request.keeps_authorization()
            && expiry
                .unexpired_position
                .is_some_and(|at| at != view.position())
        {
            return Err(view_error(key, SessionError::Moved).into());
        }
        if !upload_link
            && !request.is_authorization()
            && !request.is_model_costs()
            && recovery_changes_reads(&view)
        {
            // The actor closed before answering. Refuse rather than serve a pre-recovery
            // snapshot; a later read will reopen it through the same barrier.
            return Err(view_error(key, SessionError::NeedsRecovery).into());
        }
        let slot = registry.slot_state(key);
        let served_at = slot.is_none().then(|| view.position());
        if served_at.is_some()
            && (request.parked_run().is_some()
                || matches!(
                    &request,
                    crate::store_reads::StoreReadRequest::SendStatus { .. }
                ))
        {
            self.keep_parked_status(key, class, &view);
        }
        // The largest stored reply should not enlarge every read's future.
        let reply = Box::pin(self.read_stored(
            key,
            class,
            &view,
            slot,
            &request,
            expiry.deletion_generation,
        ))
        .await;
        if let Some(proof) = ownership_probe {
            proof.note_view(self, key, class, &view, registry).await;
        }
        if let Some(served) = served {
            *served = Some(view);
        }
        Ok(Some((reply, served_at)))
    }

    async fn head_after_close(
        &self,
        registry: &crate::LineageRegistry,
        key: &BindIdentity,
    ) -> Option<crate::store_reads::StoreReadReply> {
        use crate::store_reads::StoreReadReply;
        registry.wait_for_session_close(key).await;
        let (_, at) = self.closed_position(registry, key).await?;
        let head = crate::store_head::kept_head(self, &broca_core::session_addr(key), at)?;
        Some(StoreReadReply::Head(Ok(Box::new(head))))
    }

    /// Serves `question`, the held-calls read broca makes for itself (see
    /// `StoreReadRequest::is_internal`), on the session `key`: by its store actor, from memory,
    /// when the `registry` holds one open, else from the session as stored. Unlike
    /// [`read`](Self::read) it checks no expiry and opens no actor for a recovery: a
    /// session that needs one refuses, and the caller reads it again later. Only held calls may
    /// take this path. An actor that refuses the read leaves it to the session as stored. `None`
    /// for a session the store doesn't hold.
    pub(crate) async fn read_own(
        &self,
        registry: Option<&crate::LineageRegistry>,
        key: &BindIdentity,
        question: crate::store_reads::query::HeldCalls,
    ) -> Result<
        Option<<crate::store_reads::query::HeldCalls as crate::store_reads::query::Query>::Answer>,
        crate::serve::ServeError,
    > {
        use crate::store_reads::query::{self, Query as _};
        use crate::store_reads::StoreReadRequest;
        let Some(class) = self.class_of(key)? else {
            return Ok(None);
        };
        let request = question.into_request();
        if let Some(registry) = registry {
            if let ByActor::Answered(Ok(reply)) = self
                .read_by_actor(registry, key, class, &request, None)
                .await
            {
                return query::HeldCalls::check_reply(*reply).map(Some);
            }
        }
        let StoreReadRequest::HeldCalls { call_keys } = &request else {
            unreachable!("a held-calls question always becomes a held-calls request");
        };
        let stored: Result<Option<crate::store_reads::StoreReadReply>, crate::serve::ServeError> =
            self.read_held_calls(key, class, call_keys, None)
                .await
                .map_err(|error| view_error(key, error).into());
        stored?.map(query::HeldCalls::check_reply).transpose()
    }

    /// The held calls `call_keys` as the session `key` stands at `position`, or now when no actor
    /// names one. Read once for as long as the session stays there (see `held_calls`).
    async fn read_held_calls(
        &self,
        key: &BindIdentity,
        class: StorageClass,
        call_keys: &[String],
        position: Option<Position>,
    ) -> Result<Option<crate::store_reads::StoreReadReply>, SessionError> {
        use crate::store_reads::StoreReadReply;
        let addr = SessionAddr(broca_core::session_addr(key));
        // A position that can't be told, as of a session being moved, is the read's to report.
        let at = match position {
            Some(at) => Some(at),
            None => Session::stored_position(&self.backend(class), &addr, self.deployment())
                .await
                .ok()
                .flatten(),
        };
        let call_keys = match at.map(|at| self.held_calls.get(&addr.0, at, call_keys)) {
            Some(Ok(held)) => return Ok(Some(StoreReadReply::HeldCalls(Ok(held)))),
            Some(Err(with_kept)) => with_kept,
            None => call_keys.to_vec(),
        };
        let Some(ledger) = broca_session_store::session::StoredLedger::replay_at(
            self.backend(class),
            SessionAddr(broca_core::session_addr(key)),
            &triple(key),
            self.deployment(),
            position,
        )
        .await?
        else {
            return Ok(None);
        };
        let at = ledger.position();
        let held = crate::late_results_puller::held_call_records_replayed(ledger, &call_keys)
            .await
            .map(Arc::new)
            .map_err(|error| format!("{error:?}"));
        if let Ok(held) = &held {
            self.held_calls.keep(addr.0, at, &call_keys, held);
        }
        Ok(Some(StoreReadReply::HeldCalls(held)))
    }

    /// Asks the store actor of the session `key`, kept in the root of `class`, to serve
    /// `request`: from memory, or from the session as stored at the position the actor names
    /// when the read needs history it doesn't hold (`probed` when that is where it was loaded).
    /// Otherwise says whether no actor held the session or one closed before answering: either
    /// way the session is read as no actor holds it.
    async fn read_by_actor(
        &self,
        registry: &crate::LineageRegistry,
        key: &BindIdentity,
        class: StorageClass,
        request: &crate::store_reads::StoreReadRequest,
        probed: Option<&crate::store_read::StoredLocalView>,
    ) -> ByActor {
        use crate::store_reads::{execute, StoreReadOutcome};
        let addr = broca_core::session_addr(key);
        let mut copy_failed = false;
        for tried in 0..POSITION_TRIES {
            let Some(handle) = registry.open_handle(key) else {
                return if tried == 0 {
                    ByActor::NoActor
                } else {
                    ByActor::Closed
                };
            };
            let (reply, answer) = tokio::sync::oneshot::channel();
            let command = crate::actor::LineageCmd::StoreRead {
                request: Box::new(request.clone()),
                reply,
            };
            let wait = crate::store_timing::read_operation(request)
                .map(|operation| (operation, tokio::time::Instant::now()));
            let actor_timing = crate::store_reads::media_timing::Phase::Actor.start();
            let outcome = match handle.send(command).await {
                Ok(()) => {
                    if !request.is_authorization() {
                        crate::store_reads::turn::place_taken().await;
                    }
                    answer.await.ok()
                }
                Err(_) => None,
            };
            drop(actor_timing);
            if let (
                Some(
                    StoreReadOutcome::Served(_)
                    | StoreReadOutcome::Stored { .. }
                    | StoreReadOutcome::Refused(_),
                ),
                Some((operation, sent)),
            ) = (&outcome, wait)
            {
                crate::store_timing::reply_wait(key, operation, sent);
            }
            match outcome {
                Some(StoreReadOutcome::Served(reply)) => return ByActor::Answered(Ok(reply)),
                Some(StoreReadOutcome::Refused(error)) => return ByActor::Answered(Err(error)),
                Some(StoreReadOutcome::Stored {
                    position,
                    deletion_generation,
                    live_step,
                    entry_speaks_for,
                    stream_head,
                    compaction,
                    copy,
                }) => {
                    if let crate::store_reads::StoreReadRequest::HeldCalls { call_keys } = request {
                        match Box::pin(self.read_held_calls(key, class, call_keys, Some(position)))
                            .await
                        {
                            Ok(Some(reply)) => return ByActor::Answered(Ok(Box::new(reply))),
                            Ok(None) => return ByActor::Closed,
                            Err(SessionError::Moved) => continue,
                            Err(error) => {
                                return ByActor::Answered(Err(view_error(key, error).into()))
                            }
                        }
                    }
                    // A view already loaded at the position costs nothing more.
                    let loaded = probed.is_some_and(|view| view.position() == position);
                    if !loaded {
                        if let Some(reply) = self
                            .read_open_send_status(
                                key,
                                class,
                                position,
                                request,
                                deletion_generation,
                            )
                            .await
                        {
                            return ByActor::Answered(Ok(Box::new(reply)));
                        }
                    }
                    let reason = match request {
                        crate::store_reads::StoreReadRequest::Head => "session.head.actor_stored",
                        _ => request.name(),
                    };
                    let view_timing = crate::store_reads::media_timing::Phase::View.start();
                    let mut copied = false;
                    let view = if let Some(view) = probed.filter(|view| view.position() == position)
                    {
                        Ok(Arc::clone(view))
                    } else if let Some(copy) = copy.filter(|_| !copy_failed) {
                        // What the actor held, without a byte read from the disk. Nothing keeps it:
                        // the next read gets another one as cheaply.
                        copied = true;
                        Ok(Arc::new(crate::store_read::StoredView::copied(
                            copy,
                            position,
                            stream_head,
                        )))
                    } else if live_step.is_none() {
                        // No run is running, so the session stays at this position until its
                        // next write, and the view serves the reads that follow, as a closed
                        // session's view does.
                        let stay = Stay::UntilWritten;
                        let load = self.load_view(key, class, position, stream_head, stay);
                        self.views.view(&addr, position, reason, load).await
                    } else {
                        // A running session moves past this position with its next append, so
                        // a view loaded here serves this read alone: keeping it would only push
                        // closed sessions' views out of the cache. One already kept at this
                        // position still serves.
                        match self.views.kept(&addr, position, reason) {
                            Some(view) => Ok(view),
                            None => closed_view_load::load(
                                &addr,
                                reason,
                                self.load_view(key, class, position, stream_head, Stay::Passing),
                            )
                            .await
                            .map(|view| {
                                self.views.count_unkept(&addr, reason, &view);
                                Arc::new(view)
                            }),
                        }
                    };
                    drop(view_timing);
                    #[cfg(test)]
                    if copied {
                        use crate::store_reads::media_read_pause::{at, Phase};
                        at(Phase::Copy).await;
                    }
                    match view {
                        Ok(view) => {
                            let kept_counts = self.views.token_counts(&addr);
                            let counts = match &compaction {
                                Some(compaction) => &compaction.runtime.tokens,
                                None => &*kept_counts,
                            };
                            let mut context = self
                                .read_context(
                                    key,
                                    &addr,
                                    class,
                                    &view,
                                    request,
                                    deletion_generation,
                                )
                                .await;
                            context.held = true;
                            context.open = true;
                            context.live_step = live_step.as_deref();
                            context.entry_speaks_for = entry_speaks_for;
                            context.token_counts = Some(counts);
                            let reply = Box::pin(execute(&view, &context, request)).await;
                            if copied && reply.failed() != Some(false) {
                                // The actor can have replaced a file that the copy still named.
                                // Read the session from the disk, which notices that.
                                copy_failed = true;
                                #[cfg(test)]
                                {
                                    use crate::store_reads::media_read_pause::{at, Phase};
                                    at(Phase::Copy).await;
                                }
                                continue;
                            }
                            return ByActor::Answered(Ok(Box::new(reply)));
                        }
                        // The actor sealed since it answered: ask it again.
                        Err(SessionError::Moved) => continue,
                        Err(error) => return ByActor::Answered(Err(view_error(key, error).into())),
                    }
                }
                // The actor closed under the read: read the session as no actor holds it.
                Some(StoreReadOutcome::Reopen) | None => return ByActor::Closed,
            }
        }
        ByActor::Closed
    }

    /// Serves `request` from `view`, the session `key` as stored in the root of `class`, whose
    /// registry `slot` (`registry.slot_state`) tells a live run from one a crash cut off.
    async fn read_stored(
        &self,
        key: &BindIdentity,
        class: StorageClass,
        view: &crate::store_read::StoredView<LocalBackend>,
        slot: Option<&'static str>,
        request: &crate::store_reads::StoreReadRequest,
        deletion_generation: u64,
    ) -> crate::store_reads::StoreReadReply {
        if slot.is_none()
            && matches!(
                request,
                crate::store_reads::StoreReadRequest::PlanView
                    | crate::store_reads::StoreReadRequest::Baseline
            )
        {
            if let Some(reply) = self.plan_reads.reply(key, class, view.position(), request) {
                return reply;
            }
        }
        let addr = broca_core::session_addr(key);
        let counts = self.views.token_counts(&addr);
        let mut context = self
            .read_context(key, &addr, class, view, request, deletion_generation)
            .await;
        context.held = slot.is_some();
        context.open = slot == Some("open");
        context.token_counts = Some(&counts);
        let reply = crate::store_reads::execute(view, &context, request).await;
        if slot.is_none() {
            self.plan_reads.observe(key, class, view, &reply);
        }
        reply
    }

    /// What a read of `view`, the session `key` at address `addr` in the root of `class`, needs
    /// besides the session, as no actor holds it: the caller sets what an actor knows.
    async fn read_context<'a>(
        &'a self,
        key: &'a BindIdentity,
        addr: &'a str,
        class: StorageClass,
        view: &crate::store_read::StoredView<LocalBackend>,
        request: &crate::store_reads::StoreReadRequest,
        deletion_generation: u64,
    ) -> crate::store_reads::ReadContext<'a> {
        use crate::store_reads::StoreReadRequest;
        let stream_head = match request {
            StoreReadRequest::Head | StoreReadRequest::Page(_) => view.stream_head().await.ok(),
            _ => None,
        };
        crate::store_reads::ReadContext {
            labels: crate::store_awaits::Labels(Some(self.executor.clone()), None),
            token_counts: None,
            // A read resolves setup parts in the root and mode of the session it reads.
            parts: self.parts_for(class, view.head().cipher()),
            deletion_generation,
            held: false,
            open: false,
            settled: Some((self.settled_runs(), addr)),
            heads: Some(self.heads()),
            session_name: &key.session,
            live_step: None,
            // A stream head the view couldn't project is left for the page to project again, so
            // that failure refuses the page, after its request and facts checks.
            stream_head,
            // No actor answered, so none holds a Setup: a compaction read asks the catalog.
            entry_speaks_for: crate::store_entries::EntryAttribution::Catalog(
                self.executor.compaction_plane(),
            ),
            class: Some(class),
            store: Some(self),
            cache: Some(&self.cache),
        }
    }

    /// Creates the session a first send opens, whose served history starts at `history_version`.
    async fn create_session(
        &self,
        backend: LocalBackend,
        addr: SessionAddr,
        triple: SessionTriple,
        history_version: u64,
    ) -> Result<Session<LocalBackend>, SessionError> {
        #[cfg(test)]
        if self.chat_start.first != 1 {
            let crate::chat_start::Start { first, tag_before } = self.chat_start;
            let deployment = self.deployment();
            return Box::pin(Session::create_at_ordinal(
                backend, addr, triple, deployment, false, first, tag_before,
            ))
            .await;
        }
        // A stamped opening name can look up displaced sends without being written in a new
        // chat. Keep ordinary heads and opening records on the existing write format.
        Session::create_with_history_version(
            backend,
            addr,
            triple,
            self.deployment(),
            false,
            history_version,
        )
        .await
    }

    /// Opens the session `key` as the actor for registry slot `gen`: creating it in the root of
    /// class `create` when that is given, else loading it from the root holding its head. The
    /// caller holds the session `lease`, which the actor keeps for its whole life.
    pub async fn open_actor(
        &self,
        key: &BindIdentity,
        gen: u64,
        registry: RegistryHandle,
        lease: Box<dyn std::any::Any + Send>,
        create: Option<StorageClass>,
        step_events: Option<&crate::step_events::StepEvents>,
    ) -> Result<ActorHandle, OpenError> {
        let timing = broca_session_store::metrics::Phase::Open
            .start()
            .with_session(|| Some(broca_core::session_addr(key)));
        let addr = SessionAddr(broca_core::session_addr(key));
        let probe_addr = (cfg!(feature = "test-clock") && create.is_some()).then(|| addr.0.clone());
        let startup_address =
            crate::closed_view_load::startup_writer_pass().map(|pass| (pass, addr.0.clone()));
        let mut startup_memory = startup_address
            .as_ref()
            .map(|(pass, addr)| pass.session(addr));
        let probe = broca_session_store::metrics::OpenProbe::optional(probe_addr.as_deref(), None);
        let open_probe = probe.start("actor_open_storage");
        let triple = triple(key);
        let class = match create {
            Some(class) => class,
            None => step(Step::Lookup, || self.class_of(key))?
                .ok_or_else(|| open_error(key, SessionError::Missing, false))?,
        };
        let backend = self.backend(class);
        let (floors, forgotten) = probe.time("expiry_markers", || {
            step(Step::ExpiryMarkers, || {
                Ok::<_, OpenError>((self.expiry_markers(key)?, self.forgotten_generation()?))
            })
        })?;
        let mut session = if create.is_some() {
            // Before the head exists, fence rollback to builds that cannot read the store
            // format or its must-understand records.
            let mut features = vec![SESSION_STORAGE_FEATURE];
            features.extend_from_slice(WRITTEN_RECORD_FIELDS_FEATURES);
            probe.time("feature_floor", || {
                step(Step::FeatureFloor, || {
                    floor::raise_floor(&self.state_root.join(FEATURE_FLOOR_FILENAME), &features)
                })
            })
            .map_err(|error| {
                tracing::warn!(session = ?key, ?error, "raise the feature floor for new storage");
                OpenError::Open("broca could not create this session. Try again. If it keeps failing, broca's log has the cause.".into())
            })?;
            // A session on the current compaction contract keeps text delivered with a tool
            // result apart from the result, as every new session is. It is created in the mode
            // `session_storage.encryption` chose.
            // A session created where an expired one was deleted continues past the deleted
            // one's history version, so a reader holding that version sees a new history.
            let history_version = floors
                .iter()
                .map(broca_session_store::expired::Marker::next_history_version)
                .max()
                .unwrap_or(0);
            // The short pointer has no send receipts but still gives new chats a history ID.
            match self.outgoing_receipts.as_ref().filter(|snapshot| snapshot.renews_history(&triple)) {
                Some(snapshot) => {
                    // A released or forgotten local chat does not erase the displaced store's
                    // accepted sends. It must still give a new chat a distinct history after the
                    // per-address marker is gone and only the store-wide forget counter remains.
                    let generation = expiry::deletion_generation(&floors).max(forgotten.unwrap_or(0));
                    let history = snapshot.history_for_creation(&triple, generation);
                    Box::pin(Session::create_after_replacement(
                        backend,
                        addr,
                        triple,
                        self.deployment(),
                        history_version,
                        history,
                    ))
                    .await
                }
                None => Box::pin(self.create_session(backend, addr, triple, history_version)).await,
            }
        } else {
            let load_addr = addr.clone();
            let load = Box::pin(Session::load(backend, addr, &triple, self.deployment()));
            crate::closed_view_load::writer_load(&load_addr.0, load).await
        }
        .map_err(|error| match error {
            // The opener gives the lease back, has the log repaired and opens the session again.
            SessionError::NeedsRecovery if create.is_none() => view_error(key, error),
            error => open_error(key, error, create.is_some()),
        })?;
        if let Some(memory) = startup_memory.as_mut() {
            memory.open_log_bytes(session.open_log().1);
        }
        session.raise_retired_tag_floor(
            floors
                .iter()
                .map(|marker| marker.next_tag)
                .max()
                .unwrap_or(1),
        );
        drop(open_probe);
        drop(timing);
        // The session reads and stores its setup parts in its own root and mode.
        let cipher = session.head().cipher();
        let session_id = session.head().session_id;
        self.check_recovery_setup(class, cipher, &session.operations)?;
        let mut actor = StoreActor::new(
            key.clone(),
            session,
            Arc::clone(&self.executor),
            Box::new(self.parts_for(class, cipher).clone()),
        )
        .with_outgoing_receipts(self.outgoing_receipts().cloned())
        .with_deletion_generation(expiry::deletion_generation(&floors), forgotten)
        .with_recovery_index(class.store_root(&self.state_root))
        .with_restart_cache(&self.state_root, self.restart_shapes.clone())
        .with_deployment_storage(self.backend(class), self.deployment_shared(), cipher)
        .with_key_arrivals(self.keys_loaded.subscribe())
        .with_class_placement(class, registry.backup_classes())
        .with_settled(Arc::clone(&self.settled))
        .with_sealed_view_summaries(Arc::clone(&self.sealed_view_summaries))
        .with_earlier_messages(Arc::new(crate::chat_parts::ActorsParts(registry.clone())))
        // A send's attachments are uploaded beside the session, under the state root, whichever
        // storage keeps it.
        .with_uploads(broca_core::media_uploads::Uploads::at(&self.state_root));
        if let Some(kernel) = self.folder_kernel() {
            actor = actor.with_folder_observation(kernel.clone());
        }
        #[cfg(feature = "test-clock")]
        if self
            .state_root
            .join("test-no-mid-run-declaration")
            .is_file()
        {
            actor.disable_new_mid_run_declarations_for_test();
        }
        if let Some(events) = step_events {
            actor = actor.with_step_events(events);
        }
        if let Some(service) = registry.retention_service() {
            actor = actor.with_retention_clock(service.clock.clone());
        }
        if create.is_some() {
            actor = actor.created_here();
        }
        actor =
            actor.with_import_staging(Arc::new(crate::store_import_stage::FsImportStaging::new(
                &self.state_root,
                class.store_root(&self.state_root),
                self.deployment_shared(),
            )));
        let readers_root = class.store_root(&self.state_root);
        let readers = Arc::new(move || LocalBackend::new(readers_root.clone()));
        #[cfg(not(test))]
        let mut actor = actor.with_readers(readers);
        #[cfg(test)]
        let mut actor = match &self.held_reopen_projection {
            Some((gate, root)) if create.is_none() => {
                let root = root.clone();
                actor.with_readers_held(
                    Arc::new(move || LocalBackend::new(root.clone())),
                    Arc::clone(gate),
                )
            }
            _ => actor.with_readers(readers),
        };
        #[cfg(test)]
        if let Some(gate) = &self.summary_build_gate {
            actor = actor.with_summary_build_gate(Arc::clone(gate));
        }
        if let Some(billing) = &self.billing {
            actor = actor.with_billing(billing.clone());
        }
        if let Some(sink) = &self.run_events {
            actor = actor.with_run_events(Arc::clone(sink));
        }
        if let Some(sink) = &self.send_states {
            actor = Box::pin(actor.with_send_states(Arc::clone(sink))).await;
        }
        actor = actor.with_run_outcomes();
        let first_episode = actor
            .first_episode_handle(&registry)
            .map_err(|error| {
                tracing::warn!(session = ?key, ?error, "read the first episode while opening a session");
                OpenError::Open("broca could not read this session's history. Retrying won't help.".into())
            })?;
        let actor = actor.with_parked(registry.take_parked_subscribers(key));
        let (tx, commands) = mpsc::channel(COMMANDS);
        let run_in_flight = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let life = Lifecycle {
            registry: registry.clone(),
            gen,
            lease,
            idle_ttl: self.idle_ttl,
            run_in_flight: Arc::clone(&run_in_flight),
        };
        let handle = ActorHandle {
            gen,
            tx,
            session_id: Some(session_id),
            run_in_flight,
            first_episode,
        };
        let exit_key = key.clone();
        let served = tokio::spawn(accounted(actor.serve_in_registry(commands, life)));
        tokio::spawn(async move {
            // The actor gives its slot up itself; a panic doesn't, so its slot is cleared here
            // and the session reopens.
            if served.await.is_err() {
                registry.finalize_exit(&exit_key, gen);
            }
        });
        Ok(handle)
    }

    /// Repairs the damaged log of the session `key`, kept in the root of `class`. The caller
    /// holds the session's lease.
    async fn repair_log(
        &self,
        key: &BindIdentity,
        class: StorageClass,
    ) -> Result<Recovery, SessionError> {
        Session::recover_with_display_facts(
            self.backend(class),
            SessionAddr(broca_core::session_addr(key)),
            &triple(key),
            self.deployment(),
            crate::store_awaits::now_ms(),
        )
        .await
    }

    fn check_recovery_setup(
        &self,
        class: StorageClass,
        cipher: Cipher,
        operations: &broca_session_store::fold::operations::Operations,
    ) -> Result<(), OpenError> {
        if cipher == Cipher::XChaCha20Poly1305 && self.deployment.has_pending_keys() {
            if let Some(start) = operations
                .run
                .as_ref()
                .filter(|run| run.finished.is_none())
                .and_then(|run| run.start.as_ref())
            {
                // Don't start recovery of an unfinished run if a granted key may still unlock
                // the setup it froze. Once every key has loaded, the usual damage path applies.
                for part in &start.setup {
                    if self
                        .parts_for(class, cipher)
                        .get(part)
                        .is_err_and(|error| error == SETUP_KEY_UNAVAILABLE)
                    {
                        return Err(stored_key_unavailable());
                    }
                }
            }
        }
        Ok(())
    }
}

/// What the module opens its new storage's runtime with, besides the deployment key. The key
/// comes from the vault and may load after the module has started, so the runtime is opened from
/// this once it has (see [`StoreSlot::load`]).
#[derive(Clone)]
pub struct StoreRuntimeSetup {
    pub state_root: PathBuf,
    /// Verified send evidence from the most recent store replacement, if any.
    pub outgoing_receipts: Option<Arc<Snapshot>>,
    /// The already-open `run-index.db` under `state_root`. Only a standalone test can omit it.
    pub run_index: Option<Arc<SqliteStore>>,
    pub executor: Arc<dyn RunExecutor>,
    pub idle_ttl: Duration,
    /// `import.roots` from `broca.jsonc` (see [`StoreRuntime::with_import_roots`]).
    pub import_roots: Option<Vec<PathBuf>>,
    /// The Oh My Pi agent folders found at daemon startup, independent of `import_roots`.
    pub omp_agent_folders: crate::store_import::OmpAgentFolders,
    /// Where spend facts are written (see [`StoreRuntime::with_billing`]).
    pub billing: Option<crate::store_billing::StoreBilling>,
    /// Where run events go (see [`StoreRuntime::with_run_events`]).
    pub run_events: Option<Arc<dyn crate::store_run_events::RunEventSink>>,
    /// Where send state notices go (see [`StoreRuntime::with_send_states`]).
    pub send_states: Option<Arc<dyn crate::store_send_states::SendStateSink>>,
    /// Where other modules keep parts of chats (see [`StoreRuntime::with_part_folders`]).
    pub part_folders: Vec<crate::chat_parts::PartFolder>,
}

impl StoreRuntimeSetup {
    /// The runtime this setup describes, opened under `deployment`.
    pub async fn open(&self, deployment: DeploymentKey) -> Result<StoreRuntime, String> {
        let runtime = StoreRuntime::open(
            &self.state_root,
            deployment,
            Arc::clone(&self.executor),
            self.idle_ttl,
        )
        .await?;
        Ok(self.configured(runtime))
    }

    /// The runtime this setup describes before any keys load (see
    /// [`StoreRuntime::open_without_key`]).
    pub async fn open_without_key(
        &self,
        configured_id: Option<u16>,
        new_sessions: Cipher,
    ) -> Result<StoreRuntime, String> {
        let runtime = StoreRuntime::open_without_key(
            &self.state_root,
            configured_id,
            new_sessions,
            Arc::clone(&self.executor),
            self.idle_ttl,
        )
        .await?;
        Ok(self.configured(runtime))
    }

    fn configured(&self, runtime: StoreRuntime) -> StoreRuntime {
        let mut runtime = runtime
            .with_import_roots(self.import_roots.clone())
            .with_part_folders(self.part_folders.clone())
            .with_omp_agent_folders(self.omp_agent_folders.clone());
        runtime.run_index = self.run_index.clone();
        if crate::store_head::folder_observation::enabled() {
            runtime.folder_kernel = self.run_index.as_ref().map(|store| {
                crate::store_head::folder_observation::Kernel::new(
                    runtime.run_index_path(),
                    store.clone(),
                )
            });
        }
        if let Some(billing) = &self.billing {
            runtime = runtime.with_billing(billing.clone());
        }
        if let Some(sink) = &self.run_events {
            runtime = runtime.with_run_events(Arc::clone(sink));
        }
        if let Some(sink) = &self.send_states {
            runtime = runtime.with_send_states(Arc::clone(sink));
        }
        runtime.outgoing_receipts = self.outgoing_receipts.clone();
        runtime
    }
}

/// The state root alone tells the opener whether a session is kept in the session store, from
/// the first open. Its runtime is opened at the start without the deployment key
/// ([`StoreSlot::open_without_key`]) and serves plain sessions from then on. Serving an encrypted
/// session needs the deployment key, which comes from the vault and may load after the module has
/// started; it is installed into the runtime once it has. Until then an encrypted session kept
/// here is refused `key_unavailable`, a transient refusal.
pub struct StoreSlot {
    state_root: PathBuf,
    configured_id: Option<u16>,
    /// The mode of the sessions created here (`session_storage.encryption`).
    new_sessions: Cipher,
    runtime: OnceLock<Arc<StoreRuntime>>,
    // The registry can install the declarer before a runtime has opened.
    pub(crate) cache: Arc<crate::cache::CacheTable>,
    /// The sessions refused while no key was loaded. Opening a session runs the recovery its
    /// store actor performs on open (a crashed run sealed, an owed run billed, a queued send
    /// drained), which the refusal put off; the module opens these once the key loads.
    refused: Mutex<HashSet<BindIdentity>>,
    /// Whether the vault said that it is locked when it was last asked for the key.
    vault_locked: std::sync::atomic::AtomicBool,
    first_keys: first_keys::FirstKeys,
}

impl StoreSlot {
    /// The session store under `state_root`, before its deployment keys load. With no configured
    /// id, it follows the read grants. It creates encrypted sessions unless told otherwise.
    pub fn awaiting_key(state_root: &Path, configured_id: impl Into<Option<u16>>) -> Self {
        Self {
            state_root: state_root.to_path_buf(),
            configured_id: configured_id.into(),
            new_sessions: Cipher::XChaCha20Poly1305,
            runtime: OnceLock::new(),
            cache: Arc::default(),
            refused: Mutex::default(),
            vault_locked: std::sync::atomic::AtomicBool::new(false),
            first_keys: Default::default(),
        }
    }

    /// Records whether the vault is locked, as its last answer about the key said.
    pub fn set_vault_locked(&self, locked: bool) {
        let ordering = std::sync::atomic::Ordering::Relaxed;
        self.vault_locked.store(locked, ordering);
    }

    /// Whether the vault said that it is locked when it was last asked for the key.
    pub fn vault_locked(&self) -> bool {
        let ordering = std::sync::atomic::Ordering::Relaxed;
        self.vault_locked.load(ordering)
    }

    /// This slot, creating sessions in mode `cipher`. Sessions kept here keep their own mode.
    pub fn creating(mut self, cipher: Cipher) -> Self {
        self.new_sessions = cipher;
        self
    }

    /// The session store served by `runtime`, its key already loaded.
    pub fn loaded(runtime: Arc<StoreRuntime>) -> Self {
        let mut slot = Self::awaiting_key(&runtime.state_root, runtime.deployment.configured_id())
            .creating(runtime.new_sessions());
        slot.cache = Arc::clone(&runtime.cache);
        let _ = slot.runtime.set(runtime);
        slot
    }

    /// The deployment key id for new encrypted data, if one is configured or selected.
    pub fn key_id(&self) -> Option<u16> {
        self.write_key_state().0
    }

    /// The write key's id and whether it is loaded, from the same snapshot.
    pub fn write_key_state(&self) -> (Option<u16>, bool) {
        self.runtime
            .get()
            .map_or((self.configured_id, false), |runtime| {
                runtime.deployment().write_key_state()
            })
    }

    /// The mode of the sessions created here.
    pub fn new_sessions(&self) -> Cipher {
        self.new_sessions
    }

    /// Whether a deployment key is available for new encrypted data.
    pub fn key_loaded(&self) -> bool {
        self.write_key_state().1
    }

    /// The runtime, once it is open: from the module's start, serving plain sessions, and every
    /// session once the key has loaded.
    pub fn runtime(&self) -> Option<Arc<StoreRuntime>> {
        self.runtime.get().cloned()
    }

    /// The runtime used to create a session that exists in neither store, when creation is
    /// possible: a plain session from the module's start, an encrypted one once the key has
    /// loaded. `None` means this runtime does not create the session.
    pub fn creating_runtime(&self) -> Option<Arc<StoreRuntime>> {
        self.runtime
            .get()
            .filter(|runtime| runtime.can_create())
            .cloned()
    }

    /// Opens the runtime `setup` describes without the deployment key, so plain sessions kept
    /// here are served from now on. A runtime already open stays.
    pub async fn open_without_key(&self, setup: &StoreRuntimeSetup) -> Result<(), String> {
        if self.runtime.get().is_some() {
            return Ok(());
        }
        let mut runtime = setup
            .open_without_key(self.configured_id, self.new_sessions)
            .await?;
        runtime.cache = Arc::clone(&self.cache);
        let _ = self.runtime.set(Arc::new(runtime));
        Ok(())
    }

    /// Installs the configured key, opening the runtime first when necessary.
    pub async fn load(
        &self,
        setup: &StoreRuntimeSetup,
        deployment: DeploymentKey,
    ) -> Result<(), String> {
        let offered = deployment.id();
        if let Some(key_id) = self.configured_id.filter(|&key_id| offered != key_id) {
            return Err(format!(
                "deployment key {offered} was offered for the new storage, which is opened with key {key_id}"
            ));
        }
        self.load_read_key(setup, deployment).await
    }

    /// Installs a readable deployment key. The first value for an id stays.
    pub async fn load_read_key(
        &self,
        setup: &StoreRuntimeSetup,
        deployment: DeploymentKey,
    ) -> Result<(), String> {
        self.open_without_key(setup).await?;
        let runtime = self.runtime().expect("the runtime was just opened");
        // Installed under the lock `holding` records refusals under, so a session refused just
        // before the key arrived is in the set `take_refused` returns afterwards.
        let _refused = self.refused.lock().unwrap_or_else(|e| e.into_inner());
        runtime.install_key(deployment);
        Ok(())
    }

    /// The runtime when the session store keeps the session `key`; `None` for a session it
    /// doesn't keep. Once the key has loaded every session kept here is served. Before then the
    /// session's head names its mode: a plain session is served, and an encrypted one is refused
    /// `key_unavailable` and remembered, so the module opens it once the key loads
    /// (`take_refused`). The mode is read from the head without checking it, only to route the
    /// session: the open that serves it checks the head in that mode, and refuses a head that
    /// fails as damage, never reading it in the other mode.
    pub fn holding(&self, key: &BindIdentity) -> Result<Option<Arc<StoreRuntime>>, OpenError> {
        let Some(class) = head_class(&self.state_root, key)? else {
            return Ok(None);
        };
        if let Some(runtime) = self.runtime.get() {
            if runtime.deployment.has_loaded_keys()
                || stored_cipher(&self.state_root, class, key)? == Cipher::None
            {
                return Ok(Some(Arc::clone(runtime)));
            }
        }
        let mut refused = self.refused.lock().unwrap_or_else(|e| e.into_inner());
        // The key may have loaded since the check above; `load` installs it under this lock.
        if let Some(runtime) = self
            .runtime
            .get()
            .filter(|runtime| runtime.deployment.has_loaded_keys())
        {
            return Ok(Some(Arc::clone(runtime)));
        }
        refused.insert(key.clone());
        Err(key_unavailable(self.configured_id))
    }

    /// The sessions refused since the last call because no key had loaded.
    pub fn take_refused(&self) -> Vec<BindIdentity> {
        let mut refused = self.refused.lock().unwrap_or_else(|e| e.into_inner());
        refused.drain().collect()
    }

    pub fn remember_refused(&self, key: &BindIdentity) {
        self.refused
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(key.clone());
    }
}

/// A read that found no actor for its session can come to keep a view after one has opened it,
/// when the open already let go of what was kept. Such a read lets go of its own view when it
/// ends. The registry publishes the actor before it lets go, so one of the two always does.
struct LetGoIfOpened<'a> {
    runtime: &'a StoreRuntime,
    registry: &'a crate::LineageRegistry,
    key: &'a BindIdentity,
    found_none: bool,
}

impl<'a> LetGoIfOpened<'a> {
    fn watch(
        runtime: &'a StoreRuntime,
        registry: &'a crate::LineageRegistry,
        key: &'a BindIdentity,
    ) -> Self {
        Self {
            runtime,
            registry,
            key,
            found_none: registry.open_handle(key).is_none(),
        }
    }
}

impl Drop for LetGoIfOpened<'_> {
    fn drop(&mut self) {
        if self.found_none && self.registry.open_handle(self.key).is_some() {
            self.runtime
                .views
                .let_go(&broca_core::session_addr(self.key));
        }
    }
}

/// How the store actor of a session answered a read (see `StoreRuntime::read_by_actor`).
enum ByActor {
    Answered(Result<Box<crate::store_reads::StoreReadReply>, crate::serve::ServeError>),
    /// No actor held the session when the read asked.
    NoActor,
    /// An actor held it, and closed before answering.
    Closed,
}

fn stored_view_reason(
    request: &crate::store_reads::StoreReadRequest,
    head_close_race: bool,
) -> &'static str {
    match request {
        crate::store_reads::StoreReadRequest::Head if head_close_race => "session.head.close_race",
        crate::store_reads::StoreReadRequest::Head => "session.head.cold",
        _ => request.name(),
    }
}

/// The refusal of a session kept in the session store while its deployment key `key_id` hasn't
/// loaded. Transient: the key loads without a restart, and the session is served then.
pub fn key_unavailable(key_id: impl Into<Option<u16>>) -> OpenError {
    OpenError::Classified {
        reason: match key_id.into() {
            Some(key_id) => format!(
                "key_unavailable: the new storage's deployment key {key_id} has not loaded yet; \
                 retry once it has"
            ),
            None => "key_unavailable: no deployment key is available for the new storage yet; \
                     retry once one has loaded"
                .into(),
        },
        class: broca_protocol::ErrorClass::Transient,
    }
}

pub(crate) fn stored_key_unavailable() -> OpenError {
    OpenError::Classified {
        reason: "key_unavailable: the deployment key that locked the stored data has not loaded yet; retry once it has".into(),
        class: broca_protocol::ErrorClass::Transient,
    }
}

pub(crate) fn needs_deployment_key(error: &SessionError) -> bool {
    use broca_session_store::head::HeadError;
    matches!(
        error,
        SessionError::Head(HeadError::NotLoaded | HeadError::NoKey)
    )
}

/// Whether `error` is the [`key_unavailable`] refusal. [`StoreSlot::holding`] records every
/// session it refuses this way, and the key loader opens them all once the key loads
/// ([`StoreSlot::take_refused`]), so a caller that opens sessions early (boot recovery) can
/// treat it as deferred rather than failed.
pub fn is_key_unavailable(error: &OpenError) -> bool {
    matches!(
        error,
        OpenError::Classified { reason, class: broca_protocol::ErrorClass::Transient }
            if reason.starts_with("key_unavailable:")
    )
}

/// What a request that can't have a session's damaged log repaired is told, a transient refusal.
pub(crate) const NEEDS_RECOVERY: &str = "session_needs_recovery: the session's log must be \
                                         repaired before it can be read; its next send repairs it";

/// The refusal of a session whose head is in two of the session store's roots: damage, which an
/// operator must look at, so it is permanent and never served from either root.
fn session_in_two_classes(
    key: &BindIdentity,
    refusal: &broca_records::session_storage::SessionInTwoClasses,
) -> OpenError {
    tracing::error!(session = ?key, error = ?refusal.to_string(), "session exists in two storage classes");
    OpenError::Classified {
        reason:
            "broca found conflicting copies of this session. Retrying won't help. broca's log has the cause."
                .into(),
        class: broca_protocol::ErrorClass::Permanent,
    }
}

/// The class of the root under `state_root` holding the session `key`'s head: one
/// `symlink_metadata` of its head in each root. A head that can't be checked is an error, never
/// read as absent, and a head in two roots is refused `session_in_two_classes`.
fn head_class(state_root: &Path, key: &BindIdentity) -> Result<Option<StorageClass>, OpenError> {
    let address = SessionAddr(broca_core::session_addr(key));
    let durable = LocalBackend::new(StorageClass::Durable.store_root(state_root));
    if durable.restore_key_absent(&address).map_err(|error| {
        open_error(
            key,
            SessionError::from(broca_session_store::backend::BackendError::from(error)),
            false,
        )
    })? {
        return Err(stored_key_unavailable());
    }
    broca_records::session_storage::session_storage_class_by(
        state_root,
        &address.0,
        head_present,
    )
    .map_err(
        |error| match broca_records::session_storage::SessionInTwoClasses::of(&error) {
            Some(refusal) => session_in_two_classes(key, refusal),
            None => {
                tracing::warn!(session = ?key, ?error, "check which storage root contains the session's head");
                OpenError::Open("broca could not locate this session. Try again.".into())
            }
        },
    )
}

fn head_present(head: &Path) -> std::io::Result<bool> {
    #[cfg(feature = "test-clock")]
    if let Some((_, probe)) = HEAD_PROBE.with(|pending| {
        let mut pending = pending.borrow_mut();
        if pending.as_ref().is_some_and(|(path, _)| path == head) {
            pending.take()
        } else {
            None
        }
    }) {
        return probe();
    }
    match std::fs::symlink_metadata(head) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

#[cfg(feature = "test-clock")]
type HeadProbe = (
    std::path::PathBuf,
    Box<dyn FnOnce() -> std::io::Result<bool>>,
);

#[cfg(feature = "test-clock")]
thread_local! {
    static HEAD_PROBE: std::cell::RefCell<Option<HeadProbe>> = const { std::cell::RefCell::new(None) };
}

/// Overrides one head lookup on the current thread, including in an in-process wire test.
#[cfg(feature = "test-clock")]
#[doc(hidden)]
pub fn next_head_probe_for_test(
    path: std::path::PathBuf,
    probe: impl FnOnce() -> std::io::Result<bool> + 'static,
) {
    HEAD_PROBE.with(|pending| {
        assert!(pending
            .borrow_mut()
            .replace((path, Box::new(probe)))
            .is_none());
    });
}

/// How many times a read probes the session's position again after a writer moved its head
/// between the probe and the load. A head moves on a writer's open, a seal or a revert, never on
/// an append, so a second probe nearly always holds.
const POSITION_TRIES: usize = 3;

fn recovery_changes_reads(view: &Session<LocalBackend>) -> bool {
    crate::store_actor::recovery_changes_reads(&view.operations)
}

/// The refusal when a file that says where the session `key` is can't be read.
fn fence_unread(key: &BindIdentity, error: &std::io::Error) -> OpenError {
    tracing::warn!(session = ?key, ?error, "read the session's move fence");
    OpenError::Open("broca could not check whether this session has moved. Try again.".into())
}

/// A view that couldn't be loaded, as the opener reports it.
pub(crate) fn view_error(key: &BindIdentity, error: SessionError) -> OpenError {
    if needs_deployment_key(&error) {
        return stored_key_unavailable();
    }
    match error {
        SessionError::SessionMoving { cut_id } => OpenError::SessionMoving { cut_id },
        SessionError::SessionMoved { holder } => OpenError::SessionMoved { holder },
        SessionError::SessionArchived { archive } => OpenError::SessionArchived { archive },
        SessionError::NeedsRecovery => OpenError::NeedsRecovery,
        error => {
            tracing::warn!(session = ?key, ?error, "load the session's stored view");
            OpenError::Open(
                if matches!(
                    error,
                    SessionError::Head(broca_session_store::head::HeadError::Authentication)
                ) {
                    "broca could not verify this session's saved data. Retrying won't help."
                } else {
                    "broca could not read this session. Try again. If it keeps failing, broca's log has the cause."
                }
                .into(),
            )
        }
    }
}

/// The cipher mode the head of the session `key`, kept in the root of `class`, names, read
/// without checking the head: only to route the session before the deployment key has loaded. A
/// head that can't be read or decoded is an error, so the session is never served on a guess.
fn stored_cipher(
    state_root: &Path,
    class: StorageClass,
    key: &BindIdentity,
) -> Result<Cipher, OpenError> {
    let unreadable = |error: &dyn std::fmt::Debug| {
        tracing::warn!(session = ?key, ?error, "read the session's stored cipher");
        OpenError::Open(
            "broca could not open this session. Try again. If it keeps failing, broca's log has the cause.".into(),
        )
    };
    let (stored, _) = LocalBackend::for_state_root(class.store_root(state_root), state_root)
        .read_stored_head(&SessionAddr(broca_core::session_addr(key)))
        .map_err(|error| unreadable(&error))?
        .ok_or_else(|| unreadable(&"the session's head no longer exists"))?;
    broca_session_store::head::stored_cipher(&stored).map_err(|error| unreadable(&error))
}

/// The triple a session is created and loaded under: the bind identity's, spelled as
/// `broca_core::session_addr` spells it, so the triple and the address name one session.
/// The session triple a stored session's log names, from its bind identity.
pub fn triple(key: &BindIdentity) -> SessionTriple {
    SessionTriple {
        project_root: key.project_root.display().to_string(),
        harness: key.harness.clone(),
        session: key.session.clone(),
    }
}

pub(crate) fn open_error(key: &BindIdentity, error: SessionError, create: bool) -> OpenError {
    if needs_deployment_key(&error) {
        return stored_key_unavailable();
    }
    match error {
        SessionError::SessionMoving { cut_id } => return OpenError::SessionMoving { cut_id },
        SessionError::SessionMoved { holder } => return OpenError::SessionMoved { holder },
        SessionError::SessionArchived { archive } => return OpenError::SessionArchived { archive },
        _ => {}
    }
    tracing::warn!(session = ?key, create, ?error, "open a session in the session store");
    if matches!(
        error,
        SessionError::Head(broca_session_store::head::HeadError::Authentication)
    ) {
        return OpenError::Open(
            "broca could not verify this session's saved data. Retrying won't help.".into(),
        );
    }
    let action = if create { "create" } else { "open" };
    OpenError::Open(format!(
        "broca could not {action} this session. Try again. If it keeps failing, broca's log has the cause."
    ))
}

pub(crate) mod awaited_parts;
pub(crate) mod moved_here;
pub mod recovery;
pub(crate) mod recovery_index;
pub use recovery_index::complete_marker;

#[cfg(test)]
#[path = "store_open_tests.rs"]
pub(crate) mod tests;
