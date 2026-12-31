//! Stage the service-approved backup while the runner is stopped. The local
//! classes stay in place; only a confirmed first start can install the stage.

use std::fmt;
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::time::Duration;

use broca_records::session_storage::StorageClass;
use broca_session_store::durable::sync_dir;
use cortexkit_restore::{
    answer::{codes, ProgressStatus},
    call::{Call, CallKind},
    folder::{Handoff, Restored},
    run::{Phase, RestoreRunReply},
};
use serde_json::Value;
use subc_client_rs::SubcConsumer;

use super::evidence::return_record::refuse_pending_return;
use super::evidence::{
    active_transaction, validate_pair, Evidence, ExchangeState, Journal, JournalPhase, Receipt,
    TransactionBinding, TreeKind, UndoEvidence, UndoState, WorkProgress,
};
use super::handoff::{
    absolute, call_run, check_plan, destination_path, folder_check_error, request_place_answer,
    source_id, Placement, Preflight, MODULE,
};
use super::paths::{check_paths, real_dir, require_same_volume, ResolvedPaths, UNSAFE_PATH};
use super::tree::tree_bytes;
use super::{
    acquire_transaction_lock, checks::checked_set, CheckError, CheckResult, Checked, IndexScope,
    StateRootLock,
};

mod stage;
pub use stage::{verify_stage, Staged, STAGE_DIR};

const DAMAGED: CheckError = CheckError::Refused(codes::HERE_UNREADABLE);
const CHANGED: CheckError = CheckError::Refused(codes::PLAN_CHANGED);
const UNKNOWN: CheckError = CheckError::Refused(codes::RUN_UNKNOWN);

pub(super) struct BoundPlace {
    step: PlaceStep,
    paths: ResolvedPaths,
    original: Vec<u8>,
    handoff: Handoff,
    already_placed: bool,
}

impl fmt::Debug for BoundPlace {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("BoundPlace").finish_non_exhaustive()
    }
}

#[derive(PartialEq)]
struct PlaceStep {
    run: String,
    plan: String,
    document: String,
    requested_destination: PathBuf,
    destination: PathBuf,
    undo: PathBuf,
    folder: PathBuf,
    storage: Option<Value>,
    source_id: Option<String>,
    this_computer: bool,
}

impl PlaceStep {
    fn from_reply(run: &str, reply: &RestoreRunReply) -> CheckResult<Self> {
        let (plan, step) = reply
            .verify_step_for(run, MODULE)
            .map_err(|error| CheckError::Refused(error.code()))?;
        if step.phase != Phase::Place {
            return Err(UNKNOWN);
        }
        check_plan(plan)?;
        let folder = step
            .folder
            .as_ref()
            .filter(|p| absolute(p))
            .ok_or(UNKNOWN)?;
        let undo = step
            .undo
            .as_ref()
            .filter(|p| absolute(p))
            .ok_or(UNSAFE_PATH)?;
        let requested_destination = destination_path(step).map_err(CheckError::Refused)?;
        let destination = lock_destination(&requested_destination)?;
        Ok(Self {
            run: run.to_owned(),
            plan: reply.plan_sha256.clone().ok_or(UNKNOWN)?,
            document: step.document_sha256.clone().ok_or(CHANGED)?,
            requested_destination,
            destination,
            undo: undo.clone(),
            folder: folder.clone(),
            storage: step.storage.clone(),
            source_id: source_id(plan).map(str::to_owned),
            this_computer: plan.this_computer,
        })
    }

    fn placement(&self) -> Placement {
        Placement {
            run: self.run.clone(),
            destination: self.destination.clone(),
            plan_sha256: self.plan.clone(),
            document_sha256: self.document.clone(),
        }
    }

    fn resolve(&self) -> CheckResult<ResolvedPaths> {
        let paths = check_paths(&self.requested_destination, &self.undo, Some(&self.folder))?;
        if lock_destination(&self.requested_destination)? != self.destination {
            return Err(UNSAFE_PATH);
        }
        Ok(paths)
    }

    fn check_receipt(&self, receipt: &Receipt) -> CheckResult<()> {
        if receipt.undo_state != UndoState::None {
            return Err(DAMAGED);
        }
        if receipt.binding.plan_sha256 != self.plan
            || receipt.binding.document_sha256 != self.document
            || receipt.storage != self.storage
            || receipt.handoff_folder != self.folder
        {
            return Err(CHANGED);
        }
        Ok(())
    }

    fn confirm_again(&self, answer: &RestoreRunReply) -> CheckResult<()> {
        // Check the running step before comparing its immutable placement fields.
        let (_, step) = answer
            .verify_step_for(&self.run, MODULE)
            .map_err(|error| CheckError::Refused(error.code()))?;
        if step.phase != Phase::Place {
            return Err(UNKNOWN);
        }
        if step.storage != self.storage
            || step.folder.as_ref() != Some(&self.folder)
            || step.undo.as_ref() != Some(&self.undo)
            || step.document_sha256.as_ref() != Some(&self.document)
            || answer.plan_sha256.as_ref() != Some(&self.plan)
        {
            return Err(CHANGED);
        }
        if Self::from_reply(&self.run, answer)? != *self {
            return Err(CHANGED);
        }
        Ok(())
    }
}

fn lock_destination(requested: &Path) -> CheckResult<PathBuf> {
    if !absolute(requested) {
        return Err(UNSAFE_PATH);
    }
    // On Windows a missing root beyond a junction is created via its resolved
    // path. Once it exists, ordinary startup uses the logical spelling unless
    // the root itself is a link. Bind that same spelling before creating it.
    #[cfg(windows)]
    if super::paths::metadata(requested)?.is_some() {
        return Ok(crate::state_root::follow_link(requested.to_path_buf()));
    }
    Ok(requested.to_path_buf())
}

#[cfg(windows)]
fn create_resolved_root(step: &PlaceStep, paths: &ResolvedPaths) -> CheckResult<()> {
    if !real_dir(&paths.destination)? {
        use crate::state_root_lock::{create_root_if_missing, drive_is_open_to_all};
        // Recursive owner-only creation won't walk through a reparse point.
        create_root_if_missing(&paths.destination).map_err(|_| {
            if drive_is_open_to_all(&paths.destination) {
                UNSAFE_PATH
            } else {
                CheckError::NotFinished
            }
        })?;
        if step.resolve()? != *paths {
            return Err(UNSAFE_PATH);
        }
    }
    Ok(())
}

fn command_folder(call: &Call) -> CheckResult<&Path> {
    match &call.kind {
        CallKind::TakeOver {
            folder,
            replace: false,
        } if absolute(folder) => Ok(folder),
        _ => Err(UNKNOWN),
    }
}

/// Stage a confirmed Place using the stopped service's local socket or pipe.
/// The byte estimate excludes journal and filesystem overhead and bytes added
/// while preparing the restore. The caller must decline with `no_room` if it cannot fit.
pub async fn place_local(
    call: &Call,
    timeout: Duration,
    at_ms: u64,
    space: impl FnOnce(u64) -> CheckResult<()>,
    progress: &mut (dyn FnMut(&ProgressStatus) -> io::Result<()> + Send),
) -> CheckResult<()> {
    let run = call_run(call)?;
    command_folder(call)?;
    let service = SubcConsumer::connect_default_local(Default::default())
        .await
        .map_err(|_| CheckError::NotFinished)?;
    place_with_answers(call, at_ms, space, progress, || {
        request_place_answer(&service, run, timeout)
    })
    .await
}

async fn place_with_answers<F: Future<Output = CheckResult<RestoreRunReply>>>(
    call: &Call,
    at_ms: u64,
    space: impl FnOnce(u64) -> CheckResult<()>,
    progress: &mut (dyn FnMut(&ProgressStatus) -> io::Result<()> + Send),
    mut answer: impl FnMut() -> F,
) -> CheckResult<()> {
    call_run(call)?;
    command_folder(call)?;
    let reply = answer().await?;
    let mut progress = WorkProgress::new("placing the restore", progress);
    let checked = preflight(call, &reply, &mut |n| progress.advance(n))?;
    commit_place(checked, at_ms, space, &mut |n| progress.advance(n), answer).await
}

pub(super) fn preflight(
    call: &Call,
    reply: &RestoreRunReply,
    worked: &mut impl FnMut(u64) -> CheckResult<()>,
) -> CheckResult<Preflight> {
    let run = call_run(call)?;
    let step = PlaceStep::from_reply(run, reply)?;
    if command_folder(call)? != step.folder {
        return Err(CHANGED);
    }
    let paths = step.resolve()?;
    #[cfg(windows)]
    create_resolved_root(&step, &paths)?;
    let lock = acquire_transaction_lock(&step.destination)?;
    let evidence = Evidence::new(&lock, run)?;
    refuse_pending_return(evidence.root())?;
    evidence.refuse_return_names()?;
    if step.resolve()? != paths {
        return Err(UNSAFE_PATH);
    }
    let undo = evidence.undo(&step.undo)?;
    let previous = inspect_place(&step, &lock, &evidence, &undo, worked)?;

    let folder = paths.handoff.as_deref().ok_or(UNSAFE_PATH)?;
    let (handoff, original) = stage::bind_input(folder, &step)?;
    let (source, format) = if let Some((_, stage)) = &previous {
        (stage.entry.clone(), stage.format)
    } else {
        stage::verify_input(&handoff)?
    };
    let scope = if previous.is_some() {
        IndexScope::MatchedRun(run)
    } else {
        // Preview checks the SQLite header and sidecar types before opening the index.
        IndexScope::Preview
    };
    let checked = checked_set(&lock, &source, format, scope, Some(step.this_computer))?;
    if previous.is_some_and(|(journal, _)| !checked.matches(&journal.binding)) {
        return Err(DAMAGED);
    }
    let placement = step.placement();
    let already_placed = matches!(scope, IndexScope::MatchedRun(_));
    Ok(Preflight {
        checked: Checked::new(lock, checked),
        source,
        format,
        placement: Some(placement),
        place: Some(BoundPlace {
            step,
            paths,
            original,
            handoff,
            already_placed,
        }),
    })
}

fn inspect_place(
    step: &PlaceStep,
    lock: &StateRootLock,
    evidence: &Evidence<'_>,
    undo: &UndoEvidence<'_, '_>,
    worked: &mut impl FnMut(u64) -> CheckResult<()>,
) -> CheckResult<Option<(Box<Journal>, Staged)>> {
    let layout = undo.inspect()?;
    evidence.check_private_folder()?;
    let private = evidence.private_dir();
    if real_dir(&private)? {
        require_same_volume(evidence.root(), &private)?;
    }
    let sentinel = evidence.sentinel()?;
    let Some(receipt) = layout.receipt else {
        if layout.temporary || sentinel || active_transaction(lock)?.is_some() {
            return Err(DAMAGED);
        }
        evidence.check_new_markers()?;
        return Ok(None);
    };
    step.check_receipt(&receipt)?;
    let journal = evidence.read_journal()?.ok_or(DAMAGED)?;
    validate_pair(&receipt, Some(&journal))?;
    if !sentinel
        || journal.phase != JournalPhase::Placed
        || !matches!(receipt.exchange, ExchangeState::NotStarted { floors: None })
    {
        return Err(DAMAGED);
    }
    let markers = undo.inspect_markers()?;
    if !markers.restored || markers.refused {
        return Err(DAMAGED);
    }
    let stage = verify_stage(evidence, &journal, worked)?;
    let marker = Restored::take(evidence.root())
        .map_err(stage::stage_error)?
        .ok_or(DAMAGED)?;
    if !stage::same_handoff(&stage.handoff, &marker.handoff) {
        return Err(DAMAGED);
    }
    stage::check_placed_layout(evidence)?;
    Ok(Some((journal, stage)))
}

pub(super) fn space_needed(input: &Path, document_size: u64, local: &Path) -> CheckResult<u64> {
    let entry_size = tree_bytes(input, TreeKind::Entry)?;
    let local_size = if real_dir(local)? {
        class_bytes(local)?
    } else {
        0
    };
    let mut part_sources = 0u64;
    for group in ["heads", "logs", "objects"] {
        let dir = local.join(group);
        if real_dir(&dir)? {
            part_sources = part_sources
                .checked_add(class_bytes(&dir)?)
                .ok_or(CheckError::Refused(codes::NO_ROOM))?;
        }
    }
    entry_size
        .checked_mul(2)
        .and_then(|bytes| bytes.checked_add(document_size))
        .and_then(|bytes| bytes.checked_add(part_sources))
        .and_then(|bytes| bytes.checked_add(local_size))
        .ok_or(CheckError::Refused(codes::NO_ROOM))
}

pub(super) fn class_bytes(class: &Path) -> CheckResult<u64> {
    tree_bytes(class, TreeKind::Class)
}

pub(super) async fn commit_place<F: Future<Output = CheckResult<RestoreRunReply>>>(
    preflight: Preflight,
    at_ms: u64,
    space: impl FnOnce(u64) -> CheckResult<()>,
    worked: &mut impl FnMut(u64) -> CheckResult<()>,
    answer: impl FnOnce() -> F,
) -> CheckResult<()> {
    let BoundPlace {
        step,
        paths,
        original,
        handoff,
        already_placed,
    } = preflight.place.ok_or(UNKNOWN)?;
    if already_placed {
        return Ok(());
    }
    let evidence = Evidence::new(&preflight.checked._lock, &step.run)?;
    let undo = evidence.undo(&step.undo)?;
    let local = StorageClass::Durable.store_root(evidence.root());
    let original_present = real_dir(&local)?;
    let input = stage::entry_path(&handoff)?;
    let extra = space_needed(&input, original.len() as u64, &local)?;
    space(extra)?;
    if step.resolve()? != paths {
        return Err(UNSAFE_PATH);
    }
    if real_dir(&local)? != original_present {
        return Err(DAMAGED);
    }

    let binding = TransactionBinding {
        run: step.run.clone(),
        plan_sha256: step.plan.clone(),
        document_sha256: step.document.clone(),
        destination: step.destination.clone(),
        resolved_destination: paths.destination.clone(),
        undo: step.undo.clone(),
        resolved_undo: paths.undo.clone(),
        addresses: preflight.checked.addresses,
        kept: preflight.checked.kept,
        replaced: preflight.checked.replaced,
        reserved: preflight.checked.reserved,
        original_present,
    };
    let receipt = Receipt {
        binding: binding.clone(),
        storage: step.storage.clone(),
        handoff_folder: step.folder.clone(),
        exchange: ExchangeState::NotStarted { floors: None },
        undo_state: UndoState::None,
    };
    let mut journal = Journal {
        binding,
        placement: step.placement(),
        original,
        phase: JournalPhase::Placing,
    };

    undo.write_receipt(&receipt)?;
    undo.write_journal(&journal)?;
    evidence.ensure_sentinel()?;
    stage::write_stage(&evidence, &journal.original, &handoff, worked)?;
    let staged = verify_stage(&evidence, &journal, worked)?;
    step.confirm_again(&answer().await?)?;
    if step.resolve()? != paths {
        return Err(UNSAFE_PATH);
    }
    // The marker is the first-start signal. Never overwrite one that appeared
    // after preflight or publish it without this run's committed evidence.
    stage::check_before_marker(&evidence, &undo, &receipt)?;
    #[cfg(test)]
    super::transaction_tests::at("before marker write")?;
    Restored::write(evidence.root(), &staged.handoff, at_ms).map_err(folder_check_error)?;
    #[cfg(test)]
    super::transaction_tests::at("after marker write")?;
    sync_dir(evidence.root())?;
    #[cfg(test)]
    super::transaction_tests::at("after marker sync")?;
    journal.phase = JournalPhase::Placed;
    undo.write_journal(&journal)
}

#[cfg(test)]
mod tests;

#[cfg(test)]
#[path = "transaction_tests/place_driver.rs"]
pub(super) mod transaction_driver;
