//! Terminal closures that a forward exchange already carried, so Undo can reject a later move.

use std::path::Path;

use broca_records::move_fence;
use broca_session_store::backend::LocalBackend;
use broca_session_store::head::{self, Residence};
use broca_session_store::keys::DeploymentKey;
use cortexkit_restore::answer::codes;

use super::checks::{head_refusal, read_current_head, walk_stopped_heads};
use super::evidence::{digest_file, ClosedHead, MovedFile, TerminalResidence};
use super::{CheckError, CheckResult};

const DAMAGED: CheckError = CheckError::Refused(codes::HERE_UNREADABLE);

fn terminal(residence: Residence) -> Option<TerminalResidence> {
    match residence {
        Residence::Moved(moved) => Some(TerminalResidence::Moved {
            cut: moved.cut_id,
            holder: moved.holder,
            holder_box: moved.holder_box,
        }),
        Residence::Archived(archived) => Some(TerminalResidence::Archived {
            cut: archived.cut_id,
            archive: archived.archive,
        }),
        _ => None,
    }
}

pub(super) fn same_closure(before: &[ClosedHead], address: &str, residence: &Residence) -> bool {
    before
        .binary_search_by(|before| before.address.as_str().cmp(address))
        .is_ok_and(|index| terminal(residence.clone()).as_ref() == Some(&before[index].residence))
}

pub(super) fn heads(
    class: &Path,
    deployment: Option<&DeploymentKey>,
) -> CheckResult<Vec<ClosedHead>> {
    let candidates = walk_stopped_heads(
        class,
        DAMAGED,
        |_| Ok(()),
        |addr, preview| (addr, preview.residence),
    )?;
    let source = LocalBackend::new(class);
    let mut closed = Vec::new();
    for (addr, residence) in candidates.published {
        if source.restore_key_absent(&addr)? {
            continue;
        }
        let Some(residence) = terminal(residence) else {
            continue;
        };
        if let Some(deployment) = deployment {
            let bytes = read_current_head(&source, &addr, DAMAGED)?;
            let (head, _) =
                head::open(&bytes, deployment).map_err(|error| head_refusal(error, DAMAGED))?;
            if terminal(head.residence).as_ref() != Some(&residence) {
                return Err(DAMAGED);
            }
        }
        closed.push(ClosedHead {
            address: addr.0,
            residence,
        });
    }
    closed.sort_by(|a, b| a.address.cmp(&b.address));
    Ok(closed)
}

pub(super) fn marks(
    root: &Path,
    mut include: impl FnMut(&str) -> bool,
) -> CheckResult<Vec<MovedFile>> {
    let mut marks = Vec::new();
    for (address, history) in move_fence::moved_names(root)? {
        if !include(&address) {
            continue;
        }
        let path = move_fence::moved_path(root, &address, history.as_deref());
        let name = path
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or(DAMAGED)?
            .into();
        marks.push(MovedFile {
            name,
            sha256: digest_file(&path, |_| Ok(()))?,
        });
    }
    marks.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(marks)
}
