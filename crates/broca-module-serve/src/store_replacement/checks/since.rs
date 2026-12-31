use std::fs::Metadata;
use std::path::Path;
use std::time::UNIX_EPOCH;

use broca_records::session_storage::StorageClass;
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::{expired, head};
use cortexkit_restore::answer::{codes, HereNow};

use super::super::evidence::has_restore_sentinel;
use super::{check_here_access, checked_type, matches::closed_here, metadata, scan_heads};
use super::{CheckError, CheckResult};

const DAMAGED: CheckError = CheckError::Refused(codes::HERE_UNREADABLE);

/// A point-in-time warning, not a reservation. The exchange must still verify its own plan.
pub(crate) fn here_since(state: &Path, since_ms: u64, now_ms: u64) -> CheckResult<Vec<HereNow>> {
    check_access(state)?;
    let cutoff = (now_ms >= since_ms).then_some(since_ms);
    // Retention records deletions for all classes in the ephemeral store.
    let expiry_store = StorageClass::Ephemeral.store_root(state);
    let mut count = 0;
    let scan = scan_heads(state, [StorageClass::Durable], |backend, _, heads, addr| {
        if changed(state, backend, &expiry_store, heads, addr, cutoff).unwrap_or(true) {
            count += 1;
        }
        Ok(false)
    });
    check_access(state)?;
    Ok(match (scan, count) {
        (Err(_), _) => vec![HereNow::unreadable_store()],
        (_, 0) => vec![],
        (_, count) => vec![HereNow::counted("chats", count)],
    })
}

fn check_access(state: &Path) -> CheckResult<()> {
    check_here_access(state).map_err(inventory_error)?;
    if has_restore_sentinel(state).map_err(inventory_error)? {
        return Err(DAMAGED);
    }
    Ok(())
}

fn inventory_error(error: CheckError) -> CheckError {
    match error {
        CheckError::NotFinished => DAMAGED,
        refused => refused,
    }
}

fn changed(
    state: &Path,
    backend: &LocalBackend,
    expiry_store: &Path,
    heads: &Path,
    addr: &SessionAddr,
    cutoff: Option<u64>,
) -> CheckResult<bool> {
    let dir = heads.join(&addr.0);
    if !checked_type(&dir, Metadata::is_dir, DAMAGED)? {
        return Ok(false);
    }
    let Some(head_file) = metadata(&dir.join("head"))? else {
        // A leftover directory without a published head does not establish a chat.
        return Ok(false);
    };
    if !head_file.is_file() || broca_owner_only::is_reparse(&head_file) {
        return Err(DAMAGED);
    }
    let bytes = super::read_current_head(backend, addr, DAMAGED)?;
    let preview = head::preview_stopped(&bytes).map_err(|_| DAMAGED)?;
    if broca_core::session_addr(&super::triple_bind(&preview.triple)) != addr.0 {
        return Err(DAMAGED);
    }
    if closed_here(state, addr, &preview)?
        || expired::has_marker(expiry_store, addr, &preview.session_id).map_err(|_| DAMAGED)?
    {
        return Ok(false);
    }
    let Some(cutoff) = cutoff else {
        return Ok(true);
    };
    // An older head version cannot name today's log or tell when today's head last changed.
    // An unreadable current head, log, or modification time counts rather than hiding a loss.
    Ok(changed_at(&head_file, cutoff)
        || preview.open_log_id.is_none_or(|log| {
            metadata(&backend.log_path(addr, &log))
                .ok()
                .flatten()
                .filter(|file| file.is_file() && !broca_owner_only::is_reparse(file))
                .is_none_or(|file| changed_at(&file, cutoff))
        }))
}

fn changed_at(file: &Metadata, cutoff: u64) -> bool {
    file.modified().map_or(true, |time| {
        time.duration_since(UNIX_EPOCH)
            .is_ok_and(|age| age.as_millis() >= u128::from(cutoff))
    })
}
