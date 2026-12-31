use broca_session_store::backend::{LocalBackend, SessionAddr, Version};
use broca_session_store::head::{self, Head, Residence};
use broca_session_store::keys::DeploymentKey;
use broca_session_store::session::restore::trial_for_replacement;
use broca_session_store::session::{moves, Session};

pub(super) use broca_session_store::session::restore::MoveTrialEvidence;

use super::{classify_head_error, repair, settlement, Outcome, PrepareError, RootParts};

pub(super) async fn trial(
    source: &LocalBackend,
    addr: &SessionAddr,
    inventoried: &Head,
    version: Version,
    deployment: &DeploymentKey,
    parts: &RootParts,
    at_ms: u64,
) -> Option<MoveTrialEvidence> {
    // The chat heads and the earlier history stored by Broca are readable.
    // If this chat cannot safely return to local use, leave it locked for the move
    // coordinator and restore the other chats.
    let (trial, evidence) = trial_for_replacement(source, addr, inventoried, version, deployment)
        .await
        .ok()??;
    let view = Session::view(&trial, addr.clone(), &inventoried.triple, deployment)
        .await
        .ok()?;
    let ops = &view.operations;
    if ops.released_at_ms.is_some()
        || ops.owner.awaiting_import_admission()
        || repair::has_unfinished_seed(view.head(), ops)
    {
        return None;
    }
    drop(view);
    settlement::settle(&trial, addr, inventoried, deployment, parts, at_ms)
        .await
        .ok()?;
    Some(evidence)
}

pub(super) async fn abort(
    backend: &LocalBackend,
    addr: &SessionAddr,
    inventoried: &Head,
    version: Version,
    deployment: &DeploymentKey,
    evidence: &MoveTrialEvidence,
) -> Result<Head, PrepareError> {
    let (current, published) = read_head(backend, addr, deployment)?;
    if &evidence.addr != addr
        || published != version
        || version != evidence.inventoried_version
        || &current != inventoried
        || !matches!(&current.residence, Residence::Moving(cut) if cut == &evidence.cut)
        || version.checked_add(1) != Some(evidence.abort_version)
        || backend
            .head_versions(addr)?
            .contains(&evidence.abort_version)
    {
        return Err(PrepareError::UnrestorableChat);
    }

    moves::abort(backend, addr, &evidence.cut, deployment)
        .await
        .map_err(|error| match error {
            moves::Error::Backend(error) => error.into(),
            _ => PrepareError::UnrestorableChat,
        })?;
    let (aborted, published) = read_head(backend, addr, deployment)?;
    let mut expected = current;
    expected.residence = Residence::Local(());
    if published != evidence.abort_version || aborted != expected {
        return Err(PrepareError::UnrestorableChat);
    }
    Ok(aborted)
}

pub(super) fn check_writer(
    backend: &LocalBackend,
    addr: &SessionAddr,
    local: &Head,
    deployment: &DeploymentKey,
    evidence: &MoveTrialEvidence,
    outcome: Outcome,
) -> Result<Version, PrepareError> {
    if !matches!(outcome, Outcome::Kept { .. }) {
        return Err(PrepareError::UnrestorableChat);
    }
    let (published, version) = read_head(backend, addr, deployment)?;
    let mut expected = local.clone();
    let added = evidence.added_formats.iter().copied().map(str::to_owned);
    expected.features.extend(added);
    expected.features.sort_unstable();
    if version != evidence.effective_version || published != expected {
        return Err(PrepareError::UnrestorableChat);
    }
    Ok(version)
}

fn read_head(
    backend: &LocalBackend,
    addr: &SessionAddr,
    deployment: &DeploymentKey,
) -> Result<(Head, Version), PrepareError> {
    let (bytes, version) = backend
        .read_stored_head(addr)?
        .ok_or(PrepareError::UnrestorableChat)?;
    let (head, _) = head::open(&bytes, deployment).map_err(classify_head_error)?;
    Ok((head, version))
}
