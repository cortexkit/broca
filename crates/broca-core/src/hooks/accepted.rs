//! The newest plan a session accepted, as the hook calls of a run that is going on see it.
//!
//! A person who takes back what a module may do with a chat expects it to stop seeing the chat now,
//! not when the run ends, which can take hours. So a run asks a hook only while the newest accepted
//! plan still has it, too.

use super::*;
use std::sync::RwLock;

/// Shared by the session's owner, which sets it when a refresh is durable, and by the hook calls of
/// the session's run.
#[derive(Default)]
pub struct AcceptedPlan(RwLock<Option<Arc<Map<String, Value>>>>);

impl AcceptedPlan {
    /// `None` for a session that never took a refresh: its runs' own plans are all there is.
    pub fn set(&self, manifest: Option<&PlanManifest>) -> Result<(), String> {
        let plan = manifest
            .map(|manifest| plan_object(manifest).map(Arc::new))
            .transpose()?;
        *self.0.write().unwrap_or_else(|poison| poison.into_inner()) = plan;
        Ok(())
    }

    fn get(&self) -> Option<Arc<Map<String, Value>>> {
        let plan = self.0.read().unwrap_or_else(|poison| poison.into_inner());
        plan.clone()
    }
}

/// `plane`, whose calls go by the session's newest accepted plan as well.
pub struct SessionHooks {
    pub plane: Arc<dyn HookPlane>,
    pub accepted: Arc<AcceptedPlan>,
}

#[async_trait]
impl HookPlane for SessionHooks {
    async fn hook(
        &self,
        provider: &str,
        bind: &BindIdentity,
        scope: Option<&broca_protocol::SessionScope>,
        call: HookCall,
    ) -> Result<HookAnswer, HookUnavailable> {
        self.plane.hook(provider, bind, scope, call).await
    }

    fn accepted_plan(&self) -> Option<Arc<Map<String, Value>>> {
        self.accepted.get()
    }
}
