use std::io::{self, Read};
use std::path::{Path, PathBuf};

use broca_records::session_storage::StorageClass;

use super::super::{checks::check_lock_path, intent, paths, tree};
use super::files;
use super::return_record::{exact_name, ReturnEvidence, ReturnPhase};
use super::{active_transaction, lock_root, CheckResult, Evidence, Receipt, StateRootLock};
use super::{TransactionBinding, TreeKind, DAMAGED, JOURNAL_NAME, SENTINEL_NAME, SENTINEL_PREFIX};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReturnDirection {
    TakeBack,
    TakeBackAndReturn,
}

/// Local class endpoints and their expected digests, checked under the borrowed lock.
/// The service paths in the binding are historical, not permission to open them.
pub struct StagedReturn<'lock> {
    _lock: &'lock StateRootLock,
    receipt: Receipt,
    live: (PathBuf, String),
    previous: Option<(PathBuf, String)>,
}

impl StagedReturn<'_> {
    pub fn direction(&self) -> ReturnDirection {
        if self.previous.is_some() {
            ReturnDirection::TakeBackAndReturn
        } else {
            ReturnDirection::TakeBack
        }
    }

    pub fn binding(&self) -> &TransactionBinding {
        &self.receipt.binding
    }

    pub fn receipt(&self) -> &Receipt {
        &self.receipt
    }

    pub fn live(&self) -> (&Path, &str) {
        (&self.live.0, &self.live.1)
    }

    pub fn original(&self) -> Option<(&Path, &str)> {
        self.previous
            .as_ref()
            .map(|(path, digest)| (path.as_path(), digest.as_str()))
    }
}

/// Read a staged return at registered startup without consulting the service or
/// changing any file. Incomplete or contradictory evidence blocks startup.
pub fn read_staged_return(lock: &StateRootLock) -> CheckResult<Option<StagedReturn<'_>>> {
    let root = lock_root(lock)?;
    check_lock_path(root)?;
    let Some(run) = active_transaction(lock)? else {
        return if has_restore_sentinel(root)? {
            Err(DAMAGED)
        } else {
            Ok(None)
        };
    };
    let evidence = Evidence::new(lock, &run)?;
    let record = match evidence.inspect_return()? {
        ReturnEvidence::Absent => {
            // Ordinary startup handles the backup-installation journal, even if damaged.
            if files::metadata(&evidence.private_dir().join(JOURNAL_NAME))?.is_none()
                && has_restore_sentinel(evidence.root())?
            {
                return Err(DAMAGED);
            }
            return Ok(None);
        }
        ReturnEvidence::LoneTemp => return Err(DAMAGED),
        ReturnEvidence::Present(record) if record.phase == ReturnPhase::Staged => *record,
        ReturnEvidence::Present(_) => return Err(DAMAGED),
    };
    if !evidence.sentinel()? {
        return Err(DAMAGED);
    }
    exact_name(&evidence.root().join(SENTINEL_NAME))?;
    evidence.check_return_journal(&record.receipt)?;
    evidence.inspect_marker_files(Some(&record.receipt))?;
    intent::verify_floors(&evidence, &record.intent()?.floors)?;

    let live = StorageClass::Durable.store_root(evidence.root());
    let previous = evidence.return_previous();
    let root_id = paths::identity(evidence.root())?;
    let private_id = checked_dir(&evidence.private_dir(), root_id.0)?;
    let live_id = checked_dir(&live, root_id.0)?;
    if private_id == root_id || live_id == root_id || live_id == private_id {
        return Err(DAMAGED);
    }
    if record.previous_digest.is_some() {
        let previous_id = checked_dir(&previous, root_id.0)?;
        if [root_id, private_id, live_id].contains(&previous_id) {
            return Err(DAMAGED);
        }
    }
    intent::compare_class(&live, Some(&record.live_digest), |_| Ok(()))?;
    intent::compare_class(&previous, record.previous_digest.as_deref(), |_| Ok(()))?;
    Ok(Some(StagedReturn {
        _lock: lock,
        receipt: record.receipt,
        live: (live, record.live_digest),
        previous: record.previous_digest.map(|digest| (previous, digest)),
    }))
}

fn checked_dir(path: &Path, volume: u64) -> CheckResult<(u64, u64)> {
    if !files::metadata(path)?.is_some_and(|meta| files::is_real_dir(&meta)) {
        return Err(DAMAGED);
    }
    exact_name(path)?;
    let id = paths::identity(path)?;
    if id.0 != volume {
        return Err(paths::UNSAFE_PATH);
    }
    Ok(id)
}

/// Only the restore sentinel belongs to this reader; the retired state format
/// uses the same filename but is handled by the ordinary startup format check.
pub(in crate::store_replacement) fn has_restore_sentinel(root: &Path) -> CheckResult<bool> {
    let path = root.join(SENTINEL_NAME);
    if !files::regular(&path)? {
        return Ok(false);
    }
    let mut prefix = [0; SENTINEL_PREFIX.len()];
    match tree::open_regular(&path, TreeKind::Class)?.read_exact(&mut prefix) {
        Ok(()) => Ok(prefix == SENTINEL_PREFIX.as_bytes()),
        Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => Ok(false),
        Err(error) => Err(error.into()),
    }
}
