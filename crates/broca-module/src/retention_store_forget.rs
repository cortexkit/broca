use super::{described, machine_residence_blocks_deletion, Deleting, RetentionService};
use crate::store_open::StoreRuntime;
use broca_protocol::BindIdentity;
use broca_records::session_storage::StorageClass;
use broca_session_store::{
    backend::SessionAddr,
    expired::{self, ForgetMarkers},
};
use broca_store::SessionInventory;
use std::{io, path::Path, time::Duration};
use tokio_util::sync::CancellationToken;

const FORGET_AFTER_MS: u64 = 30 * 24 * 60 * 60 * 1000;
/// A pass starts once an hour and pauses between addresses while runs are active, so a window this
/// size takes a few minutes of the hour at most. A computer with 270,000 expired addresses gets
/// through one round in under six days.
pub(super) const ADDRESSES_PER_PASS: usize = 2000;
const BUSY_PAUSE: Duration = Duration::from_millis(100);

struct Batch {
    index: SessionInventory,
    cutoff: Option<u64>,
    floor: u64,
    candidates: Vec<(SessionAddr, Option<BindIdentity>)>,
}

impl RetentionService {
    /// Picks one window of marker addresses. During runs, leave room for their I/O between
    /// addresses. A release of a single session doesn't use this cursor or wait for the pass.
    pub(crate) async fn forget_expired(
        &self,
        runtime: &StoreRuntime,
        now_ms: u64,
        stopping: &CancellationToken,
        busy: impl Fn() -> bool,
    ) -> Result<(), String> {
        if stopping.is_cancelled() {
            return Ok(());
        }
        let Ok(mut after) = self.store.forget_after.try_lock() else {
            return Ok(());
        };
        let mut batch = Ok(None);
        crate::store_open::blocking::section(&mut || {
            batch = self.forget_batch(runtime, now_ms, &mut after, stopping);
        });
        let Some(Batch {
            index,
            cutoff,
            floor,
            candidates,
        }) = batch?
        else {
            return Ok(());
        };
        let mut candidates = candidates.into_iter().peekable();
        while let Some((addr, key)) = candidates.next() {
            if stopping.is_cancelled() {
                break;
            }
            if let Some(key) = key {
                crate::store_open::blocking::section(&mut || {
                    if let Err(error) =
                        self.forget_candidate(runtime, &index, &addr, &key, (cutoff, floor))
                    {
                        tracing::warn!(target: "retention", session = %addr.0, %error,
                            "forgetting an expired session is deferred");
                    }
                });
            }
            *after = addr.0;
            // The address lease, SQLite transaction and part-name guard are all gone before
            // waiting. Only the cursor stays locked to exclude another pass.
            if candidates.peek().is_some() && busy() {
                tokio::select! {
                    _ = stopping.cancelled() => break,
                    _ = tokio::time::sleep(BUSY_PAUSE) => {}
                }
            }
        }
        Ok(())
    }

    fn forget_batch(
        &self,
        runtime: &StoreRuntime,
        now_ms: u64,
        after: &mut String,
        stopping: &CancellationToken,
    ) -> Result<Option<Batch>, String> {
        let root = StorageClass::Ephemeral.store_root(runtime.state_root());
        let candidates = expired::forget_candidates(&root, after, ADDRESSES_PER_PASS, || {
            stopping.is_cancelled()
        })
        .map_err(|error| error.to_string())?;
        if stopping.is_cancelled() {
            return Ok(None);
        }
        if candidates.is_empty() {
            after.clear();
            return Ok(None);
        }
        let Some(index) = inventory(runtime.state_root())? else {
            return Ok(None);
        };
        let cutoff = now_ms
            .checked_sub(FORGET_AFTER_MS)
            .filter(|_| self.clock_believed(now_ms));
        let mut batch = Vec::with_capacity(candidates.len());
        let mut highest = 0;
        let mut unreadable = 0;
        for address in candidates {
            if stopping.is_cancelled() {
                return Ok(None);
            }
            let addr = SessionAddr(address);
            let key = match ForgetMarkers::read(&root, &addr, runtime.deployment()) {
                Ok(markers) if markers.due(cutoff) => {
                    highest = highest.max(markers.sequence());
                    markers.triple.map(|triple| {
                        BindIdentity::new(triple.project_root, triple.harness, triple.session)
                    })
                }
                Ok(_) => None,
                Err(_) => {
                    unreadable += 1;
                    None
                }
            };
            batch.push((addr, key));
        }
        if unreadable != 0 {
            tracing::warn!(target: "retention", unreadable, "expired addresses with unreadable markers were kept");
        }
        if stopping.is_cancelled() {
            return Ok(None);
        }
        // Publish the window's upper bound once. A candidate may still be held, or a run may
        // start before we finish the window; keeping a higher counter is safe in either case.
        let floor = if highest == 0 {
            expired::forgotten(&root).map_err(described)?.unwrap_or(0)
        } else {
            expired::raise_forgotten(&root, highest).map_err(described)?
        };
        Ok(Some(Batch {
            index,
            cutoff,
            floor,
            candidates: batch,
        }))
    }

    fn forget_candidate(
        &self,
        runtime: &StoreRuntime,
        index: &SessionInventory,
        addr: &SessionAddr,
        key: &BindIdentity,
        (cutoff, floor): (Option<u64>, u64),
    ) -> Result<(), String> {
        if broca_core::session_addr(key) != addr.0 {
            return Err("the expiry marker names a session filed under another address".into());
        }
        let Ok(_lease) = self.lease(key) else {
            return Ok(());
        };
        let _deleting = Deleting::start(&self.store.deleting, key);
        forget_under_lease(runtime, key, addr, index, Some((cutoff, floor)))
    }

    /// Called by the opener, actor or deletion recovery before it gives back the session lease.
    pub(super) fn forget_released(
        &self,
        runtime: &StoreRuntime,
        key: &BindIdentity,
        addr: &SessionAddr,
    ) -> Result<(), String> {
        let mut result = Ok(());
        crate::store_open::blocking::section(&mut || {
            result = inventory(runtime.state_root()).and_then(|index| match index {
                Some(index) => forget_under_lease(runtime, key, addr, &index, None),
                None => Ok(()),
            });
        });
        result
    }
}

fn forget_under_lease(
    runtime: &StoreRuntime,
    key: &BindIdentity,
    addr: &SessionAddr,
    index: &SessionInventory,
    batch: Option<(Option<u64>, u64)>,
) -> Result<(), String> {
    let state_root = runtime.state_root();
    let root = StorageClass::Ephemeral.store_root(state_root);
    let markers = ForgetMarkers::read(&root, addr, runtime.deployment()).map_err(described)?;
    if !markers.due(batch.and_then(|(cutoff, _)| cutoff)) {
        return Ok(());
    }
    if markers
        .triple
        .as_ref()
        .is_some_and(|triple| triple != &crate::store_open::triple(key))
    {
        return Err("expiry marker and leased session have different identities".into());
    }
    if files_remain(runtime, addr)?
        || machine_residence_blocks_deletion(runtime, key)?.is_some()
        || runtime.check_waits(key).is_err()
        || broca_records::move_fence::left::read_left(state_root, &addr.0)
            .map_err(|error| error.to_string())?
            .is_some()
        || runtime
            .part_held_by(addr)
            .map_err(|error| error.to_string())?
            .is_some()
        || crate::late_results_store::retention_block_reason(state_root, &addr.0)?.is_some()
    {
        return Ok(());
    }
    let Some(_parts) = runtime.try_part_names_exclusively() else {
        return Ok(());
    };
    if runtime
        .part_is_named(addr)
        .map_err(|error| error.to_string())?
    {
        return Ok(());
    }
    let floor = if let Some((_, floor)) = batch {
        // A release may have put a newer marker here after the pass picked its batch.
        if markers.sequence() > floor {
            return Ok(());
        }
        floor
    } else {
        expired::raise_forgotten(&root, markers.sequence()).map_err(described)?
    };
    if !index
        .forget_address(&addr.0, key, Some(markers.runs()))
        .map_err(|error| error.to_string())?
    {
        return Ok(());
    }
    markers.remove(floor).map_err(described)
}

fn files_remain(runtime: &StoreRuntime, addr: &SessionAddr) -> Result<bool, String> {
    for class in StorageClass::ALL {
        let root = class.store_root(runtime.state_root());
        if runtime
            .backend(class)
            .session_head_files_present(addr)
            .map_err(|error| format!("{}: {error}", root.display()))?
        {
            return Ok(true);
        }
        for path in [
            root.join("logs").join(&addr.0),
            root.join("objects").join(&addr.0),
        ] {
            if exists(&path)? {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

fn inventory(root: &Path) -> Result<Option<SessionInventory>, String> {
    let path = root.join("run-index.db");
    // A missing database cannot prove that nobody still owes a publication for this chat.
    exists(&path)?
        .then(|| SessionInventory::open(path))
        .transpose()
        .map_err(|error| error.to_string())
}

fn exists(path: &Path) -> Result<bool, String> {
    match std::fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(format!("{}: {error}", path.display())),
    }
}
