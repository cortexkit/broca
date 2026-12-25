//! The one model list an admission reads all of its settings from.

use std::sync::{Arc, OnceLock};

use broca_catalog::{CatalogSnapshot, CatalogUnavailable};

use super::send_start::SendStart;

/// Pins the first model list an admission reads. Routing and the vault can hold an admission for
/// seconds, and a refresh can replace the process's list meanwhile. A run freezes its settings
/// together with the trust id of their list, so all of them must come from one list. An admission
/// that is tried again starts with a new one of these.
///
/// While no list is loaded, every reader still finds none, and the first list that one of them
/// finds is pinned.
#[derive(Default)]
pub(super) struct AdmissionList {
    list: OnceLock<CatalogSnapshot>,
    /// The new or queued send whose own run is admitted, if it is one that checks its list again.
    send: Option<Arc<SendStart>>,
}

impl AdmissionList {
    pub(super) fn for_send(send: Option<Arc<SendStart>>) -> Self {
        Self {
            list: OnceLock::new(),
            send,
        }
    }

    pub(super) fn send(&self) -> Option<&Arc<SendStart>> {
        self.send.as_ref()
    }

    pub(super) fn read(&self) -> Result<&CatalogSnapshot, CatalogUnavailable> {
        if let Some(list) = self.list.get() {
            return Ok(list);
        }
        let loaded = broca_catalog::catalog()?;
        Ok(self.list.get_or_init(|| loaded))
    }

    /// The list if one was read already.
    pub(super) fn pinned(&self) -> Option<&CatalogSnapshot> {
        self.list.get()
    }

    /// The list, if the already admitted `run` may still take a setting from it. A run frozen
    /// with a trust id takes none from another list.
    pub(super) fn for_run(
        &self,
        run: &broca_records::record::RunConfig,
    ) -> Option<&CatalogSnapshot> {
        self.read()
            .ok()
            .filter(|list| run.trust_id.is_none() || run.trust_id.as_deref() == list.trust_id())
    }
}
