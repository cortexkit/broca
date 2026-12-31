//! Read-only selection of setup files for the durable replacement candidate.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;

use broca_module::store_open::replacement::{Prepared, PreparedChat};
use broca_records::session_storage::StorageClass;
use broca_session_store::backend::{BackendError, LocalBackend, SessionAddr};
use broca_session_store::codec::Digest;
use broca_session_store::directory::DirectoryError;
use broca_session_store::head::{HeadError, Residence};
use broca_session_store::idindex::IndexError;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::log::LogError;
use broca_session_store::record::SetupParts;
use broca_session_store::session::moves::{Error as ExportError, Export};
use broca_session_store::session::{Session, SessionError};
use broca_session_store::setup::{
    compare_payloads, LookupError, SetupComparison, SetupError as ReaderError, SetupReader,
    PLAIN_PREFIX,
};
use cortexkit_restore::answer::codes;

use super::{CheckError, CheckResult};

#[cfg(test)]
mod tests;

/// No local error text, data or paths leave the setup check.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SetupError {
    /// The caller decides whether the grants have settled before assigning a refusal code.
    KeyUnavailable,
    Check(CheckError),
}

const DAMAGED: SetupError = SetupError::Check(CheckError::Refused(codes::FOLDER_UNREADABLE));
const STOPPED: SetupError = SetupError::Check(CheckError::NotFinished);

/// Select portable paths relative to the durable class in the checked, link-free working copy.
/// The metadata must be from preparation of that copy. Visits one chat at a time and publishes
/// only names whose entire chat check succeeds. Counts each such chat on the work hook.
pub async fn collect(
    working_root: &Path,
    prepared: &Prepared,
    deployment: Arc<DeploymentKey>,
    worked: impl FnMut(u64) -> CheckResult<()>,
) -> Result<BTreeSet<String>, SetupError> {
    collect_with_view_error(working_root, prepared, deployment, worked, view_error).await
}

pub(super) async fn collect_with_view_error(
    working_root: &Path,
    prepared: &Prepared,
    deployment: Arc<DeploymentKey>,
    mut worked: impl FnMut(u64) -> CheckResult<()>,
    view_error: impl Fn(SessionError) -> SetupError,
) -> Result<BTreeSet<String>, SetupError> {
    let class = StorageClass::Durable;
    let root = working_root.join(class.store_dir());
    let mut files = BTreeSet::new();
    for (addr, chat) in &prepared.chats {
        let store = LocalBackend::for_state_root(&root, working_root);
        match chat.residence {
            Residence::Local(()) | Residence::Moving(_) => {
                files.extend(live_setup(&store, addr, chat, &deployment, &view_error).await?);
            }
            Residence::Moved(_) | Residence::Archived(_) => {
                // These copies cannot run here. A damaged copy stays fenced, without importing
                // any of its setup, even if part of the walk succeeded before the damage.
                match Export::held(&store, addr, class.name(), &deployment).await {
                    Ok(Some(held)) => files.extend(
                        held.files
                            .into_keys()
                            .filter(|path| setup_component(path).is_some()),
                    ),
                    Err(
                        ExportError::SetupKeyUnavailable | ExportError::DeploymentKeyMissing(_),
                    ) => {
                        return Err(SetupError::KeyUnavailable);
                    }
                    Err(ExportError::Backend(BackendError::Io(_))) => return Err(STOPPED),
                    Ok(None) | Err(_) => continue,
                }
            }
            Residence::Creating(_) | Residence::Recovering(_) => return Err(DAMAGED),
        }
        worked(1).map_err(|_| STOPPED)?;
    }
    Ok(files)
}

/// Keep the local payload only if it matches the incoming payload collected for this path.
/// The caller must use these exact bytes for the candidate and source check, not compare one read
/// and then trust the contents of a later read. Equal stored bytes need no second authentication
/// because the incoming payload has already been checked by collection.
pub fn check_duplicate(
    deployment: &DeploymentKey,
    relative_path: &str,
    local_bytes: &[u8],
    incoming_bytes: &[u8],
    mut worked: impl FnMut(u64) -> CheckResult<()>,
) -> Result<(), SetupError> {
    let (plain, file) = setup_component(relative_path).ok_or(DAMAGED)?;
    if local_bytes == incoming_bytes {
        return Ok(());
    }
    let name;
    let stored_name = if plain {
        name = format!("{PLAIN_PREFIX}{file}");
        &name
    } else {
        file
    };
    let comparison = compare_payloads(deployment, stored_name, local_bytes, incoming_bytes);
    worked(1).map_err(|_| STOPPED)?;
    match comparison {
        SetupComparison::Equal => Ok(()),
        SetupComparison::NotEqual => Err(DAMAGED),
        SetupComparison::KeyUnavailable => Err(SetupError::KeyUnavailable),
    }
}

fn setup_component(path: &str) -> Option<(bool, &str)> {
    let (directory, file) = path.split_once('/')?;
    let plain = match directory {
        "setup" => false,
        "setup-plain" => true,
        _ => return None,
    };
    (file.len() == 64 && file.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')))
        .then_some((plain, file))
}

async fn live_setup(
    store: &LocalBackend,
    addr: &SessionAddr,
    chat: &PreparedChat,
    deployment: &DeploymentKey,
    view_error: &impl Fn(SessionError) -> SetupError,
) -> Result<BTreeSet<String>, SetupError> {
    let view = Session::view(store, addr.clone(), &chat.triple, deployment)
        .await
        .map_err(view_error)?;
    let operations = &view.operations;
    let waiting: BTreeSet<_> = operations
        .queue
        .iter()
        .map(|send| send.submission_id.as_str())
        .collect();
    // Collect distinct digests before opening parts. A kept reference makes a digest required
    // even if a waiting send also names it.
    let mut parts = BTreeMap::<Digest, bool>::new();
    view.visit_records(|_, record| match record.setup_parts() {
        SetupParts::Kept(kept) => parts.extend(kept.iter().map(|part| (part.digest, true))),
        SetupParts::WhileQueued {
            submission_id,
            parts: queued,
        } if waiting.contains(submission_id) => {
            for part in queued {
                parts.entry(part.digest).or_insert(false);
            }
        }
        SetupParts::WhileQueued { .. } => {}
    })
    .await
    .map_err(view_error)?;
    if let Some(plan) = &operations.owner.opened_plan {
        parts.extend(plan.parts.iter().map(|part| (part.digest, true)));
    }

    let reader = SetupReader::new(store, deployment, view.head().cipher());
    let mut files = BTreeSet::new();
    for (digest, required) in parts {
        match reader.verified_name(&digest).await.map_err(lookup_error)? {
            Some(name) => {
                let path = match name.strip_prefix(PLAIN_PREFIX) {
                    Some(file) => format!("setup-plain/{file}"),
                    None => format!("setup/{name}"),
                };
                setup_component(&path).ok_or(DAMAGED)?;
                files.insert(path);
            }
            None if required => return Err(DAMAGED),
            None => {}
        }
    }
    Ok(files)
}

fn lookup_error(error: LookupError) -> SetupError {
    match error {
        LookupError::KeyUnavailable => SetupError::KeyUnavailable,
        LookupError::Store(ReaderError::Backend(BackendError::Io(_))) => STOPPED,
        LookupError::Store(_) => DAMAGED,
    }
}

fn view_error(error: SessionError) -> SetupError {
    match error {
        SessionError::Head(HeadError::NotLoaded | HeadError::NoKey) => SetupError::KeyUnavailable,
        SessionError::Backend(BackendError::Io(_))
        | SessionError::Directory(DirectoryError::Backend(BackendError::Io(_)))
        | SessionError::Index(IndexError::Backend(BackendError::Io(_)))
        | SessionError::Log(LogError::Io(_)) => STOPPED,
        _ => DAMAGED,
    }
}
