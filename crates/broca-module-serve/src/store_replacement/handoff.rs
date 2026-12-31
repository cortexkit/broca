//! Preflight for a stopped runner in a service-coordinated restore. The command
//! names a run and a folder. Only the service can say which step is current and
//! which local store and backup document belong to it.

use std::path::{Component, Path, PathBuf};
use std::time::Duration;
use std::{fs, io};

use broca_records::{floor::SESSIONS_FORMAT_NAME, session_storage::SESSION_STORAGE_DURABLE_DIR};
use cortexkit_restore::{
    answer::codes,
    call::{Call, CallKind},
    folder::{Destination, FolderError, Handoff, Restored, REFUSED_NAME},
    manifest::How,
    run::{Phase, RestoreRunReply, RestoreRunRequest, Step},
};
use cortexkit_store_types::{StorageBackend, StorageDescriptor};
use sha2::{Digest, Sha256};
use subc_client_rs::{CallError, SubcConsumer};

use super::evidence::return_record::refuse_pending_return;
use super::{
    check_entry_typed, check_restore_run, CheckError, CheckResult, Checked, StateRootLock,
};

pub(super) const MODULE: &str = "broca";
pub(super) const ENTRY: &str = "broca/session-store-durable";

/// A lost connection and a service refusal both block the restore. Only the
/// refusal is a decision. A folder or marker cannot substitute for a reply.
#[derive(Debug, PartialEq, Eq)]
pub enum ConfirmationError {
    NoAnswer,
    Refused(&'static str),
}

impl From<CheckError> for ConfirmationError {
    fn from(error: CheckError) -> Self {
        match error {
            CheckError::NotFinished => Self::NoAnswer,
            CheckError::Refused(code) => Self::Refused(code),
        }
    }
}

/// The stopped command has no module connection. Open the service's local
/// socket or pipe, without falling back to a network endpoint.
pub async fn check_local(call: &Call, timeout: Duration) -> Result<Preflight, ConfirmationError> {
    call_run(call)?;
    let service = SubcConsumer::connect_default_local(Default::default())
        .await
        .map_err(|_| ConfirmationError::NoAnswer)?;
    check_with_service(call, &service, timeout).await
}

/// Ask for a new answer even if an earlier check of this folder succeeded.
pub(super) async fn check_with_service(
    call: &Call,
    service: &SubcConsumer,
    timeout: Duration,
) -> Result<Preflight, ConfirmationError> {
    let run = call_run(call)?;
    let reply = request_place_answer(service, run, timeout).await?;
    preflight_typed(call, &reply).map_err(ConfirmationError::from)
}

pub(super) async fn request_place_answer(
    service: &SubcConsumer,
    run: &str,
    timeout: Duration,
) -> CheckResult<RestoreRunReply> {
    let answer = service
        .restore_run(run, timeout)
        .await
        .map_err(|error| match error {
            CallError::Module(_) => CheckError::Refused(codes::RUN_UNKNOWN),
            _ => CheckError::NotFinished,
        })?;
    RestoreRunReply::from_value(answer).map_err(|error| CheckError::Refused(error.code()))
}

pub(super) fn call_run(call: &Call) -> CheckResult<&str> {
    let run = call
        .run
        .as_deref()
        .ok_or(CheckError::Refused(codes::RUN_UNKNOWN))?;
    check_restore_run(run)?;
    Ok(run)
}

/// A stopped or interrupted restore must not turn into ordinary recovery on restart.
#[derive(Debug, PartialEq, Eq)]
pub enum StartBlocked {
    AlreadyRefused,
    Unreadable,
    Refused(&'static str),
}

/// Inspect the marker before opening chats. A pending marker still needs confirmation
/// from the service. It does not authorize opening an entry or using the undo folder.
pub fn pending(lock: &StateRootLock) -> Result<Option<Restored>, StartBlocked> {
    write_pending_refusal(lock, pending_typed(lock))
}

pub(super) fn write_pending_refusal(
    lock: &StateRootLock,
    result: Result<Option<Restored>, StartBlocked>,
) -> Result<Option<Restored>, StartBlocked> {
    if let Err(StartBlocked::Refused(code)) = result {
        let root = lock.path().parent().ok_or(StartBlocked::Unreadable)?;
        Restored::refuse_in(root, code).map_err(|_| StartBlocked::Unreadable)?;
    }
    result
}

/// Inspect the pending marker without writing a refusal. `Unreadable` means the read
/// did not finish; `AlreadyRefused` preserves a prior decision without reading the marker.
pub fn pending_typed(lock: &StateRootLock) -> Result<Option<Restored>, StartBlocked> {
    pending_with(lock, |root| Restored::take(root))
}

pub(super) fn pending_with(
    lock: &StateRootLock,
    take: impl FnOnce(&Path) -> Result<Option<Restored>, FolderError>,
) -> Result<Option<Restored>, StartBlocked> {
    let root = lock.path().parent().ok_or(StartBlocked::Unreadable)?;
    // A previous refusal wins even when the marker is damaged or missing. Do not
    // replace the refusal: the service may already have started undoing this step.
    match fs::symlink_metadata(root.join(REFUSED_NAME)) {
        Ok(_) => return Err(StartBlocked::AlreadyRefused),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(_) => return Err(StartBlocked::Unreadable),
    }
    match take(root) {
        Ok(Some(marker)) if marker.handoff.module != MODULE => {
            Err(StartBlocked::Refused(codes::OTHER_MODULE))
        }
        Ok(marker) => Ok(marker),
        Err(FolderError::Io { .. }) => Err(StartBlocked::Unreadable),
        Err(error) => Err(StartBlocked::Refused(error.code())),
    }
}

/// A checked source and the local store lock. This does not install any data or
/// authorize a later invocation: placement must ask the service and check again.
#[derive(Debug)]
pub struct Preflight {
    pub checked: Checked,
    pub source: PathBuf,
    pub format: Option<u64>,
    /// Only placement supplies the facts needed to confirm this restore at first start.
    pub placement: Option<Placement>,
    pub(super) place: Option<super::place::BoundPlace>,
}

/// Facts to save with the original `restore.json` bytes in the runner's state folder
/// when placing the backup. The service omits the prepared folder and its digest at
/// first start. The destination is part of the current step, not the plan digest.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct Placement {
    pub(super) run: String,
    pub(super) destination: PathBuf,
    pub(super) plan_sha256: String,
    pub(super) document_sha256: String,
}

impl Placement {
    /// Ask before readiness on the existing registration. A timeout blocks
    /// this start, without turning a missed reply into a durable refusal.
    pub async fn check_at_start(
        &self,
        connection: &crate::module_connection::ModuleConnection,
        lock: &StateRootLock,
        original: &[u8],
        timeout: Duration,
    ) -> Result<Restored, ConfirmationError> {
        let reply = self.request_start(connection, timeout).await?;
        self.confirm_start(lock, original, &reply)
            .map_err(ConfirmationError::Refused)
    }

    /// Ask the service for a current Start step, then inspect the marker without writes.
    pub async fn check_at_start_typed(
        &self,
        connection: &crate::module_connection::ModuleConnection,
        lock: &StateRootLock,
        original: &[u8],
        timeout: Duration,
    ) -> CheckResult<Restored> {
        let reply = self.request_start(connection, timeout).await?;
        self.confirm_start_typed(lock, original, &reply)
    }

    async fn request_start(
        &self,
        connection: &crate::module_connection::ModuleConnection,
        timeout: Duration,
    ) -> CheckResult<RestoreRunReply> {
        use crate::settings::gate::Reply;
        check_restore_run(&self.run)?;
        let request = RestoreRunRequest::new(&self.run);
        let answer = tokio::time::timeout(timeout, connection.restore_run(&request))
            .await
            .map_err(|_| CheckError::NotFinished)?
            .map_err(|_| CheckError::NotFinished)?;
        let Reply::Done(body) = answer else {
            return Err(CheckError::Refused(codes::RUN_UNKNOWN));
        };
        RestoreRunReply::decode(&body).map_err(|error| CheckError::Refused(error.code()))
    }

    /// Verify the service's current step against this placement under the startup lock.
    /// `original` is the saved document, never read from a path in the marker.
    /// A match still requires the separate inventory and session checks.
    pub(super) fn confirm_start(
        &self,
        lock: &StateRootLock,
        original: &[u8],
        reply: &RestoreRunReply,
    ) -> Result<Restored, &'static str> {
        self.confirm_start_with(lock, original, reply, pending)
            .map_err(|error| match error {
                CheckError::Refused(code) => code,
                CheckError::NotFinished => codes::HERE_UNREADABLE,
            })
    }

    /// Verify a fresh Start reply against this placement and the pending marker, without writes.
    pub fn confirm_start_typed(
        &self,
        lock: &StateRootLock,
        original: &[u8],
        reply: &RestoreRunReply,
    ) -> CheckResult<Restored> {
        self.confirm_start_with(lock, original, reply, pending_typed)
    }

    pub(super) fn confirm_start_with(
        &self,
        lock: &StateRootLock,
        original: &[u8],
        reply: &RestoreRunReply,
        marker: impl FnOnce(&StateRootLock) -> Result<Option<Restored>, StartBlocked>,
    ) -> CheckResult<Restored> {
        let refused = CheckError::Refused;
        check_restore_run(&self.run)?;
        let (plan, step) = reply
            .verify_step_for(&self.run, MODULE)
            .map_err(|error| refused(error.code()))?;
        if step.phase != Phase::Start {
            return Err(refused(codes::RUN_UNKNOWN));
        }
        if lock.path().parent() != Some(self.destination.as_path())
            || destination(step).map_err(refused)? != self.destination
        {
            return Err(refused(codes::NO_DESTINATION));
        }
        if reply.plan_sha256.as_ref() != Some(&self.plan_sha256)
            || original.len() > cortexkit_restore::folder::MAX_DOCUMENT_BYTES
            || format!("{:x}", Sha256::digest(original)) != self.document_sha256
        {
            return Err(refused(codes::PLAN_CHANGED));
        }
        let value =
            serde_json::from_slice(original).map_err(|_| refused(codes::FOLDER_UNREADABLE))?;
        let approved = Handoff::from_value(value, MODULE).map_err(folder_check_error)?;
        check_source(&approved, source_id(plan), plan.this_computer)?;
        let marker = marker(lock)
            .map_err(|error| match error {
                StartBlocked::Refused(code) => refused(code),
                StartBlocked::AlreadyRefused => refused(codes::HERE_UNREADABLE),
                StartBlocked::Unreadable => CheckError::NotFinished,
            })?
            .ok_or(refused(codes::PLAN_CHANGED))?;
        // The marker adds restored_at_ms and may use different whitespace or field order.
        // Compare all handoff fields, including unrecognized ones, not the marker's hash.
        let fields = |handoff: &Handoff| {
            serde_json::to_value(handoff).map_err(|_| refused(codes::FOLDER_UNREADABLE))
        };
        if approved.restore_run.as_ref() != Some(&self.run)
            || fields(&approved)? != fields(&marker.handoff)?
        {
            return Err(refused(codes::PLAN_CHANGED));
        }
        Ok(marker)
    }
}

#[cfg(test)]
pub(super) fn preflight(call: &Call, reply: &RestoreRunReply) -> Result<Preflight, &'static str> {
    preflight_typed(call, reply).map_err(|error| match error {
        CheckError::Refused(code) => code,
        CheckError::NotFinished => codes::HERE_UNREADABLE,
    })
}

/// Verify a Check or Place against a fresh `restore.run` answer. Only Place can
/// recheck a root that already holds matching transaction evidence.
pub fn preflight_typed(call: &Call, reply: &RestoreRunReply) -> CheckResult<Preflight> {
    if matches!(call.kind, CallKind::TakeOver { .. }) {
        return super::place::preflight(call, reply, &mut |_| Ok(()));
    }
    let refused = CheckError::Refused;
    let run = call_run(call)?;
    let (plan, step) = reply
        .verify_step_for(run, MODULE)
        .map_err(|error| refused(error.code()))?;
    let folder = match (&call.kind, step.phase) {
        (CallKind::Check { folder }, Phase::Check) => folder,
        _ => return Err(refused(codes::RUN_UNKNOWN)),
    };
    if !absolute(folder) || step.folder.as_ref() != Some(folder) {
        return Err(refused(codes::RUN_UNKNOWN));
    }
    check_plan(plan)?;
    let state = destination(step).map_err(refused)?;
    let undo = step
        .undo
        .as_deref()
        .filter(|p| absolute(p))
        .ok_or(refused(codes::RUN_UNKNOWN))?;
    if overlaps(folder, undo) || overlaps(folder, &state) || overlaps(undo, &state) {
        return Err(refused(codes::NO_DESTINATION));
    }
    require_handoff_directory(folder)?;
    let handoff = Handoff::open(folder, MODULE).map_err(folder_check_error)?;
    // A backup ID alone does not identify the files the service approved.
    // Check the exact document and every input file against this restore step.
    let document = handoff.document_sha256().map_err(folder_check_error)?;
    if handoff.restore_run.as_deref() != Some(run)
        || handoff.undo.as_deref().map(Path::new) != Some(undo)
        || step.document_sha256.as_deref() != Some(document.as_str())
    {
        return Err(refused(codes::PLAN_CHANGED));
    }
    check_source(&handoff, source_id(plan), plan.this_computer)?;
    let format = check_entry(&handoff)?;
    let source = handoff.entry(ENTRY).map_err(folder_check_error)?;
    require_handoff_directory(&source)?;
    handoff.verify().map_err(folder_check_error)?;
    let source = handoff.entry(ENTRY).map_err(folder_check_error)?;
    refuse_pending_return(&state)?;
    let checked = check_entry_typed(&state, &source, format, Some(plan.this_computer))?;
    Ok(Preflight {
        checked,
        source,
        format,
        placement: None,
        place: None,
    })
}

pub(super) fn source_id(plan: &cortexkit_restore::plan::Plan) -> Option<&str> {
    plan.lost.as_ref().map(|lost| lost.machine_id.as_str())
}

/// On this computer the folder can name the source even when the account has no
/// second entry for it, so the plan has no `lost` ID to compare. For another
/// computer, both documents must name the same source or both must omit the ID.
pub(super) fn check_source(
    handoff: &Handoff,
    source: Option<&str>,
    this_computer: bool,
) -> CheckResult<()> {
    if handoff.this_computer != this_computer {
        return Err(CheckError::Refused(codes::FOLDER_UNREADABLE));
    }
    if this_computer {
        return Ok(());
    }
    let recorded = handoff
        .computer
        .as_ref()
        .and_then(|c| c.machine_id.as_deref());
    if recorded != source || source.is_some_and(|id| id.trim().is_empty()) {
        return Err(CheckError::Refused(codes::FOLDER_UNREADABLE));
    }
    Ok(())
}

pub(super) fn check_plan(plan: &cortexkit_restore::plan::Plan) -> CheckResult<()> {
    let changed = CheckError::Refused(codes::PLAN_CHANGED);
    let mut selected = plan.modules.iter().filter(|row| row.module == MODULE);
    let row = selected.next().ok_or(changed)?;
    if selected.next().is_some()
        || row.how != How::Command
        || row.entries.as_slice() != [ENTRY]
        || !row.lost_here.is_empty()
    {
        return Err(changed);
    }
    Ok(())
}

pub(super) fn check_entry(handoff: &Handoff) -> CheckResult<Option<u64>> {
    let refused = CheckError::Refused;
    let [entry] = handoff.entries.as_slice() else {
        return Err(refused(codes::PLAN_CHANGED));
    };
    if entry.id != ENTRY {
        return Err(refused(codes::PLAN_CHANGED));
    }
    // Older backups omit the destination. Only the durable chat folder travels;
    // reject a different folder or a single file in its place.
    if (entry.to.is_some() || entry.to_is.is_some())
        && entry.destination() != Some(Destination::Folder(SESSION_STORAGE_DURABLE_DIR))
    {
        return Err(refused(codes::NO_DESTINATION));
    }
    if entry.digest.is_none() {
        return Err(refused(codes::FOLDER_UNREADABLE));
    }
    let format = entry.formats.get(SESSIONS_FORMAT_NAME).copied();
    super::check_format(format).map_err(|error| refused(error.code()))?;
    Ok(format)
}

fn require_handoff_directory(path: &Path) -> CheckResult<()> {
    // Handoff::open and Handoff::verify can report a missing directory as I/O.
    // A missing input is a folder refusal, unlike a read that cannot determine its state.
    let unreadable = CheckError::Refused(codes::FOLDER_UNREADABLE);
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.is_dir() && !broca_owner_only::is_reparse(&meta) => Ok(()),
        Ok(_) => Err(unreadable),
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            ) =>
        {
            Err(unreadable)
        }
        Err(error) => Err(error.into()),
    }
}

pub(super) fn folder_check_error(error: FolderError) -> CheckError {
    match error {
        FolderError::Io { .. } => CheckError::NotFinished,
        _ => CheckError::Refused(error.code()),
    }
}

pub(super) fn absolute(path: &Path) -> bool {
    path.is_absolute() && !path.components().any(|c| c == Component::ParentDir)
}

fn overlaps(a: &Path, b: &Path) -> bool {
    a.starts_with(b) || b.starts_with(a)
}

pub(super) fn destination(step: &Step) -> Result<PathBuf, &'static str> {
    destination_path(step).map(crate::state_root::follow_link)
}

pub(super) fn destination_path(step: &Step) -> Result<PathBuf, &'static str> {
    let Some(storage) = step.storage.as_ref() else {
        return crate::state_root::resolve_state_root_with(|key| std::env::var_os(key))
            .ok()
            .filter(|p| absolute(p))
            .ok_or(codes::NO_DESTINATION);
    };
    let descriptor: StorageDescriptor =
        serde_json::from_value(storage.clone()).map_err(|_| codes::NO_DESTINATION)?;
    if descriptor.module_id != MODULE {
        return Err(codes::NO_DESTINATION);
    }
    let StorageBackend::Sqlite { path } = descriptor.backend else {
        return Err(codes::NO_DESTINATION);
    };
    // The service names a database even when the module stores files. Only its
    // parent is the state root. Never create or open the named database here.
    let file = Path::new(&path);
    if file.file_name().is_none() {
        return Err(codes::NO_DESTINATION);
    }
    let root = file
        .parent()
        .filter(|p| absolute(p) && p.parent().is_some())
        .ok_or(codes::NO_DESTINATION)?;
    Ok(root.to_path_buf())
}
