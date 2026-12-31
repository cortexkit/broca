use std::fs::Metadata;
use std::path::Path;

use broca_session_store::backend::LocalBackend;

use super::super::checks::{checked_type, walk_stopped_heads};
use super::super::evidence::ExchangeIntent;
use super::super::{closed, paths, place, CHAT_DELETION_UNFINISHED, CHAT_MOVED_SINCE};
use super::{CheckError, CheckResult, Evidence, DAMAGED};

pub(super) fn check(
    evidence: &Evidence<'_>,
    live: &Path,
    original: Option<&Path>,
    forward: &ExchangeIntent,
    room: impl FnOnce(&Path, u64) -> CheckResult<()>,
) -> CheckResult<()> {
    // An encrypted head's residence is an unchecked claim. It can stop staging,
    // but startup still authenticates the head before exchanging the chats.
    let heads = walk_stopped_heads(
        live,
        DAMAGED,
        |path| paths::require_same_volume(evidence.root(), path),
        |_, _| (),
    )
    .map_err(|error| match error {
        CheckError::NotFinished => DAMAGED,
        other => other,
    })?;
    let moved_since = CheckError::Refused(CHAT_MOVED_SINCE);
    if closed::heads(live, None)?.into_iter().any(|current| {
        forward
            .closed_at_place
            .binary_search_by(|before| before.address.cmp(&current.address))
            .map_or(true, |index| forward.closed_at_place[index] != current)
    }) {
        return Err(moved_since);
    }
    let backend = LocalBackend::new(live);
    let mut deletion_pending = false;
    for addr in heads.headless.unwrap_or_default() {
        let marked = live.join("heads").join(&addr.0).join("head.deleting");
        if checked_type(&marked, Metadata::is_file, DAMAGED)? {
            deletion_pending = true;
        } else if !backend.restore_key_absent(&addr)? {
            // A permanent closed address need not hold a head; other headless folders are not
            // accounted for unless a deletion is waiting to finish.
            return Err(DAMAGED);
        }
    }
    if deletion_pending {
        return Err(CheckError::Refused(CHAT_DELETION_UNFINISHED));
    }
    evidence.check_unstaged_return_pointer(&forward.send_checkpoint)?;
    if let Some(original) = original {
        let returning: std::collections::BTreeSet<_> =
            walk_stopped_heads(original, DAMAGED, |_| Ok(()), |addr, _| addr.0)?
                .published
                .into_iter()
                .collect();
        let current = closed::marks(evidence.root(), |addr| returning.contains(addr))
            .map_err(|_| moved_since)?;
        if current.into_iter().any(|current| {
            forward
                .moved_at_place
                .binary_search_by(|before| before.name.cmp(&current.name))
                .map_or(true, |index| forward.moved_at_place[index] != current)
        }) {
            return Err(moved_since);
        }
        room(evidence.root(), place::class_bytes(original)?)?;
    }
    Ok(())
}
