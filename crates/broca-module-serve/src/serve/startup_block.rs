//! An incomplete startup still needs the ordinary control connection, including settings,
//! periodic probes, upgrades and orderly restarts. No task here can load a session store.

use std::path::Path;

use broca_module::registry::{ActorHandle, LineageKey, LineageOpener, OpenError, RegistryHandle};
use broca_module::store_open::StoreSlot;

use super::*;

/// A stopped startup has no services. Use one fixed reason for both health and refused binds.
#[derive(Clone, Copy)]
pub struct StartupBlock {
    pub(super) code: &'static str,
    pub(super) summary: &'static str,
}

impl StartupBlock {
    pub const RESTORE: Self = Self {
        code: "restore_unfinished",
        summary: "The chat restore or Undo did not finish. Run `ck restore`.",
    };
}

struct Closed(Arc<StoreSlot>, StartupBlock);

#[async_trait::async_trait]
impl LineageOpener for Closed {
    fn store_slot(&self) -> &Arc<StoreSlot> {
        &self.0
    }

    async fn open(
        &self,
        _: &LineageKey,
        _: u64,
        _: RegistryHandle,
    ) -> Result<ActorHandle, OpenError> {
        Err(OpenError::Open(self.1.code.into()))
    }
}

/// Keep the failure visible until a restart checks the files under the state root lock.
pub async fn serve_blocked(
    connection_file: &Path,
    connection: Arc<crate::module_connection::ModuleConnection>,
    registered: GatedRegistration,
    module_id: &str,
    consumer_routes: crate::consumer_routes::ConsumerRoutes,
    root: &Path,
    reason: StartupBlock,
) -> Result<ServeEnd, ServeIoError> {
    let unopened = Closed(Arc::new(StoreSlot::awaiting_key(root, None)), reason);
    let registry = Arc::new(LineageRegistry::new(Arc::new(unopened)));
    let services = connection::Services {
        database_faults: Vec::new(),
        startup_block: Some(reason),
        module_id: module_id.to_owned(),
        handler: registry.clone(),
        health_registry: registry,
        vault_gauge: VaultGauge::not_in_use(),
        bus_connector: None,
        serves: Default::default(),
        consumer_routes,
        vault_auditor: None,
        scope_describer: None,
        agent_data: None,
        system_one: None,
        llm_tools: None,
    };
    live_upgrade::supervise(connection_file, connection, registered, services, None).await
}
