//! Which of the session's plans its hooks go by. The newest accepted plan says which hooks there are
//! and what the person allowed them, also while the rest of it waits; the plan in force says
//! everything else.

use super::*;
use broca_session_loop::plan;

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// The plan whose hooks a message accepted now goes through, and the plan in force.
    pub(super) fn message_plans(
        &self,
        starting: Option<&broca_records::record::PlanManifest>,
    ) -> Result<Option<crate::actor::pre_user::MessagePlans>, PartReadError> {
        let operations = self.session.operations();
        let applied = match starting {
            Some(starting) => Some(Arc::new(starting.clone())),
            None => read_checked(&self.parts, |parts| {
                plan::applied_manifest(operations, parts)
            })?,
        };
        let Some(applied) = applied else {
            return Ok(None);
        };
        let hooks = read_checked(&self.parts, |parts| {
            plan::newer_hooks_manifest(operations, parts, Some(&applied))
        })?;
        Ok(Some(crate::actor::pre_user::MessagePlans {
            hooks: hooks.unwrap_or_else(|| applied.clone()),
            applied,
        }))
    }

    /// The hook plane for the hooks of a run or of a late result, which also go by the newest plan
    /// the session accepted.
    pub(super) fn session_hook_plane(
        &self,
    ) -> Result<Option<Arc<dyn broca_core::HookPlane>>, PartReadError> {
        let Some(plane) = self.executor.hook_plane() else {
            return Ok(None);
        };
        let operations = self.session.operations();
        let accepted = if plan::refreshed(operations) {
            read_checked(&self.parts, |parts| {
                plan::sender_manifest(operations, parts)
            })?
        } else {
            None
        };
        self.accepted_plan
            .set(accepted.as_deref())
            .map_err(PartReadError::Damaged)?;
        Ok(Some(Arc::new(broca_core::hooks::SessionHooks {
            plane,
            accepted: self.accepted_plan.clone(),
        })))
    }
}
