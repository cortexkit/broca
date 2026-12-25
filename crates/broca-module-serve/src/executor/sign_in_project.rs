//! The Google Cloud project that a Code Assist request names, which only the Antigravity sign-in
//! knows.

use broca_core::run::RunError;
use broca_provider::wire::FrozenRenderConfig;

use super::{AuthResolution, WireFamilyId};

/// Gives a run that paused before its sign-in was there the project of the sign-in it now has. A
/// config without a project has never been sent, because no request can be written from it. One
/// that names a project keeps it, whatever sign-in comes later.
pub(super) fn take_project(
    recorded: &mut FrozenRenderConfig,
    resolution: &AuthResolution,
    model_id: &str,
) -> Result<(), RunError> {
    let waits = recorded.family_id == WireFamilyId::GoogleCodeAssist
        && recorded.project_id.is_none()
        && resolution.pause.is_none();
    if !waits {
        return Ok(());
    }
    match &resolution.project_id {
        Some(project) => {
            recorded.project_id = Some(project.clone());
            Ok(())
        }
        None => Err(missing_project(model_id)),
    }
}

pub(super) fn missing_project(model_id: &str) -> RunError {
    RunError::Config(format!(
        "the Antigravity sign-in for model '{model_id}' came without a Google Cloud project, and \
         Code Assist requests name one; sign in to Antigravity again"
    ))
}
