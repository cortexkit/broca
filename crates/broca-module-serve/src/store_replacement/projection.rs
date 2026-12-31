//! Rebuild references under the restore lock and sentinel. Neither a session actor nor
//! the startup census may run until the installed (or returned) files are accounted for.

use std::path::Path;

use broca_module::store_open::PART_STORE;
use broca_records::{
    part_names,
    session_storage::{session_storage_class, StorageClass},
};
use broca_session_store::{backend::LocalBackend, head, session::PartSession};
use broca_store::{
    replacement_index::{self, IndexError},
    SqliteStore,
};

use super::checks::{move_pending, stored_head};
use super::evidence::{Receipt, UndoDisposition, UndoState};
use super::paths::{metadata, real_dir};
use super::{CheckError::NotFinished, CheckResult};

const BATCH: usize = 128;

/// If the process stops partway through this work, the next attempt uses the same
/// committed receipt and opens the index again under the same restore marker.
/// The service may be undoing with the vault stopped. Head identities can name chats
/// and protect older parts without keys; they never authorize opening a session.
pub(super) fn rebuild(
    state: &Path,
    index: Option<&SqliteStore>,
    receipt: &Receipt,
    worked: &mut dyn FnMut(u64) -> CheckResult<()>,
) -> CheckResult<()> {
    if state != receipt.binding.resolved_destination {
        return Err(NotFinished);
    }
    let run = &receipt.binding.run;
    let class = StorageClass::Durable.store_root(state);
    let heads = class.join("heads");
    let mut batch = Vec::with_capacity(BATCH);
    let write = |batch: &mut Vec<_>| -> CheckResult<()> {
        if let Some(index) = index {
            replacement_index::project_chats(index, run, batch, &[], |_, _| Err(IndexError::Io))
                .map_err(|_| NotFinished)?;
        }
        batch.clear();
        Ok(())
    };
    // Only the durable folder changes. Enumerate what is there now, not merely the
    // addresses brought by the backup: the old class may itself need new references.
    if real_dir(&class)? && real_dir(&heads)? {
        let backend = LocalBackend::for_state_root(&class, state);
        for addr in backend.session_folders().map_err(|_| NotFinished)? {
            let Some((bind, bytes)) = stored_head(&backend, &class, &heads, &addr)? else {
                continue;
            };
            if !backend.restore_key_absent(&addr)? {
                for earlier in head::stored_earlier(&bytes).map_err(|_| NotFinished)? {
                    if earlier.store == PART_STORE {
                        let part =
                            PartSession::of(&earlier.part.locator, &earlier.part.incarnation)
                                .map_err(|_| NotFinished)?;
                        protect(state, &part.addr().0, &addr.0)?;
                    }
                }
            }
            batch.push(bind);
            if batch.len() == BATCH {
                write(&mut batch)?;
            }
            worked(bytes.len() as u64)?;
        }
    }
    if !batch.is_empty() {
        write(&mut batch)?;
    }

    // Only the names newly installed by Place were proven free. An absent local chat may
    // still hold its name, including a chat deleted by a move since Place.
    if let (
        Some(index),
        UndoState::Undoing(UndoDisposition::TakeBack | UndoDisposition::TakeBackAndReturn),
    ) = (index, receipt.undo_state)
    {
        for addresses in receipt.binding.addresses.chunks(BATCH) {
            replacement_index::project_chats(index, run, &[], addresses, |addr, bind| {
                if receipt.binding.kept.binary_search(addr).is_ok()
                    || receipt.binding.replaced.binary_search(addr).is_ok()
                    || receipt.binding.reserved.binary_search(addr).is_ok()
                    || session_storage_class(state, &addr.0)
                        .map_err(|_| IndexError::Io)?
                        .is_some()
                {
                    return Ok(true);
                }
                if broca_records::move_fence::has_moved(state, &addr.0)
                    .map_err(|_| IndexError::Io)?
                {
                    return Ok(true);
                }
                move_pending(state, addr, bind).map_err(|_| IndexError::Io)
            })
            .map_err(|_| NotFinished)?;
            worked(addresses.len() as u64)?;
        }
    }
    Ok(())
}

/// Only add names. The normal part collector verifies a name against the current
/// authenticated head before removing it. An unfinished census stays unfinished.
fn protect(state: &Path, part: &str, naming: &str) -> CheckResult<()> {
    let complete = state.join("part-names");
    let names = if real_dir(&complete)? {
        complete
    } else {
        let partial = state.join("part-names.partial");
        real_dir(&partial)?;
        partial
    };
    let folder = names.join(part);
    if real_dir(&folder)? {
        if let Some(meta) = metadata(&folder.join(naming))? {
            if !meta.is_file() || meta.len() != 0 || broca_owner_only::is_reparse(&meta) {
                return Err(NotFinished);
            }
        }
    }
    part_names::add(state, part, naming)?;
    Ok(())
}
