use super::*;
use broca_records::floor::RESTORE_BOUNDARY_FEATURE;
use broca_session_store::{backend::Version, keys::DeploymentKey};

/// A local session normally has to match the cut byte for byte. Restoring a backup adds a
/// record marking where the backed-up history ends. Only an otherwise unused copy can be
/// compared by its messages instead.
/// The preliminary answer is not permission to install: import and activation repeat the
/// comparison while holding the session lease.
pub async fn accepts_return(
    incoming: &Export,
    backend: &LocalBackend,
    addr: &SessionAddr,
    version: Version,
    deployment: &DeploymentKey,
) -> Result<bool, moves::Error> {
    if incoming
        .matches_pinned(backend, addr, version, deployment)
        .await?
    {
        return Ok(true);
    }
    let Some((bytes, current)) = backend.read_stored_head(addr)? else {
        return Ok(false);
    };
    if current != version || incoming.header.left.is_some() {
        return Ok(false);
    }
    let (head, _) = broca_session_store::head::open(&bytes, deployment)
        .map_err(|error| moves::Error::Invalid(format!("local head: {error:?}")))?;
    if !matches!(head.residence, Residence::Local(()))
        || !head
            .features
            .iter()
            .any(|name| name == RESTORE_BOUNDARY_FEATURE)
        || !head.earlier().is_empty()
        || head.triple != incoming.header.triple
    {
        return Ok(false);
    }
    let local = Export::pinned(backend, addr, current, &incoming.header.class, deployment).await?;
    let memory = local.memory(addr, deployment).await?;
    let view = Session::view(&memory, addr.clone(), &head.triple, deployment)
        .await
        .map_err(|error| moves::Error::Invalid(format!("local history: {error:?}")))?;
    if store_busy(&view).is_some()
        || view.operations.harness_freeze.is_some()
        || !crate::registry::leaving::unused_since_restore(&view)
            .await
            .map_err(|error| moves::Error::Invalid(format!("restore boundary: {error:?}")))?
    {
        return Ok(false);
    }
    drop(view);
    drop(memory);
    incoming
        .preserves_restored_history(&local, addr, deployment)
        .await
}
