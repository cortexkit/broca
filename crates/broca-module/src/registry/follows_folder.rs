use super::RegistryHandle;
use std::sync::Arc;

impl RegistryHandle {
    pub(crate) fn folder_admitter(&self) -> Option<Arc<dyn broca_fetch_plan::PlanAdmitter>> {
        self.inner.plan_admitter.get().cloned()
    }
}
