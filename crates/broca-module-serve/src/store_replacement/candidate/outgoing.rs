use std::collections::BTreeMap;
use std::path::Path;

use broca_module::store_status::{outgoing::Fingerprints, StatusError};
use broca_session_store::backend::{BackendError, LocalBackend, SessionAddr};
use broca_session_store::directory::DirectoryError;
use broca_session_store::frame::FrameError;
use broca_session_store::head::HeadError;
use broca_session_store::idindex::IndexError;
use broca_session_store::keys::UnwrapError;
use broca_session_store::log::LogError;
use broca_session_store::segment::SegmentError;
use broca_session_store::session::{Session, SessionError, SessionView};
use cortexkit_restore::answer::codes;

use super::super::checks::{self, decode_refusal, IncomingHead, IncomingHeads};
use super::{missing_key, CheckError, CheckResult, KeyStatus, PreparationKeys, DAMAGED, STOPPED};

mod inventory;

pub(super) use inventory::{check_keys, inventory, recheck_inventory, undo_inventory};

#[derive(Default)]
pub(super) struct OutgoingRead {
    pub(super) batches: BTreeMap<SessionAddr, Fingerprints>,
    pub(super) versions: BTreeMap<SessionAddr, u64>,
}

pub(super) async fn read(
    class: &Path,
    heads: &IncomingHeads,
    keys: &PreparationKeys,
    closed: impl Fn(&SessionAddr, &broca_session_store::head::Residence) -> bool,
) -> CheckResult<OutgoingRead> {
    let mut outgoing = OutgoingRead::default();
    for chat in &heads.published {
        if chat.key_absent {
            continue;
        }
        let (batch, history_version) = read_chat(class, chat, keys, &closed).await?;
        #[cfg(test)]
        crate::store_replacement::transaction_tests::at(
            crate::store_replacement::transaction_tests::READ_OUTGOING_LEDGER,
        )?;
        outgoing.batches.insert(chat.addr.clone(), batch);
        outgoing.versions.insert(chat.addr.clone(), history_version);
    }
    Ok(outgoing)
}

async fn read_chat(
    class: &Path,
    chat: &IncomingHead,
    keys: &PreparationKeys,
    closed: &impl Fn(&SessionAddr, &broca_session_store::head::Residence) -> bool,
) -> CheckResult<(Fingerprints, u64)> {
    let view = match Session::view(
        LocalBackend::new(class),
        chat.addr.clone(),
        &chat.triple,
        &keys.deployment,
    )
    .await
    {
        Ok(view) => view,
        Err(SessionError::SessionMoved { .. } | SessionError::SessionArchived { .. }) => {
            let backend = LocalBackend::new(class);
            let bytes = checks::read_current_head(&backend, &chat.addr, DAMAGED)?;
            let (head, _) = broca_session_store::head::open(&bytes, &keys.deployment)
                .map_err(|error| head_open_refusal(error, keys.status))?;
            if !matches!(
                head.residence,
                broca_session_store::head::Residence::Moved(_)
                    | broca_session_store::head::Residence::Archived(_)
            ) || !closed(&chat.addr, &head.residence)
            {
                return Err(DAMAGED);
            }
            Session::view_closed_for_restore(
                backend,
                chat.addr.clone(),
                &chat.triple,
                &keys.deployment,
            )
            .await
            .map_err(|error| session_refusal(error, keys.status))?
        }
        Err(error) => return Err(session_refusal(error, keys.status)),
    };
    // Collect complete batches and refuse any recovery that cannot account for lost sends.
    Fingerprints::collect(&view)
        .await
        .map(|batch| (batch, view.head().history_version))
        .map_err(|error| match error {
            StatusError::Session(error) => session_refusal(error, keys.status),
            _ => DAMAGED,
        })
}

pub(super) async fn view_chat(
    backend: LocalBackend,
    chat: &IncomingHead,
    keys: &PreparationKeys,
) -> CheckResult<SessionView<LocalBackend>> {
    Session::view(backend, chat.addr.clone(), &chat.triple, &keys.deployment)
        .await
        .map_err(|error| session_refusal(error, keys.status))
}

pub(super) fn session_refusal(error: SessionError, status: KeyStatus) -> CheckError {
    match error {
        SessionError::Head(error) => head_open_refusal(error, status),
        SessionError::Backend(BackendError::Io(_))
        | SessionError::Directory(DirectoryError::Backend(BackendError::Io(_)))
        | SessionError::Index(IndexError::Backend(BackendError::Io(_)))
        | SessionError::Log(LogError::Io(_)) => STOPPED,
        SessionError::Checkpoint(error)
        | SessionError::Log(LogError::Undecodable { error, .. })
        | SessionError::Segment(SegmentError::Decode(error)) => decode_refusal(error.kind, DAMAGED),
        SessionError::Log(LogError::Frame(FrameError::UnknownVersion(_))) => {
            CheckError::Refused(codes::UPDATE_REQUIRED)
        }
        _ => DAMAGED,
    }
}

pub(super) fn head_open_refusal(error: HeadError, status: KeyStatus) -> CheckError {
    match error {
        HeadError::NoKey | HeadError::NotLoaded | HeadError::Unwrap(UnwrapError::NotLoaded) => {
            missing_key(status)
        }
        error => checks::head_refusal(error, DAMAGED),
    }
}
