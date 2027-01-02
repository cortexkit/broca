use broca_fetch_plan::{
    probe_folder, select_folder, FolderDecision, FolderHistory, FolderObservation, FolderProbe,
    PlanAdmitter, Refusal,
};
use broca_protocol::SessionScope;
use cortexkit_role_llm_runner::errors::WorkdirMissingDetail;

use super::SendPlanRefusal;

/// A session without a first episode cannot use saved folder evidence. Keep only the
/// verified epoch, so the actor can reject a fetched plan from an earlier folder.
pub(super) async fn first_plan_scope(
    admitter: &dyn PlanAdmitter,
    scope: &SessionScope,
    _session: &str,
) -> Result<Option<SessionScope>, SendPlanRefusal> {
    let observation = admitter.observe_folder(scope).await;
    #[cfg(all(debug_assertions, feature = "test-hooks"))]
    let observation =
        if broca_module::store_actor::folder_test_hooks::observes_unavailable(_session).await {
            FolderObservation::Unavailable { ended_epoch: None }
        } else {
            observation
        };
    let stamp = match &observation {
        FolderObservation::Live(stamp) => stamp,
        FolderObservation::Ended { .. } => return Ok(None),
        _ => return Err(SendPlanRefusal::FolderUnavailable),
    };
    let epoch = stamp.epoch;
    match select_folder(
        observation,
        None,
        scope.scope_epoch,
        FolderHistory::NeverHadFolder,
        true,
    )
    .decision
    {
        FolderDecision::Check(path) => match probe_folder(&path).await {
            FolderProbe::Usable => {}
            FolderProbe::Missing => {
                let path = path.to_str().ok_or(SendPlanRefusal::FolderUnavailable)?;
                return Err(Refusal::InvalidParams {
                    detail: serde_json::to_value(WorkdirMissingDetail::new(path))
                        .expect("folder detail serializes"),
                }
                .into());
            }
            FolderProbe::Unchecked => return Err(SendPlanRefusal::FolderUnavailable),
        },
        FolderDecision::NoFolderRequired => (),
        _ => return Err(SendPlanRefusal::FolderUnavailable),
    }
    Ok(Some(SessionScope {
        scope_epoch: epoch,
        ..scope.clone()
    }))
}
