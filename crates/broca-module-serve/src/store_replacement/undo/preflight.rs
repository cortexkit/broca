use std::fs::Metadata;
use std::path::Path;

use broca_session_store::head::Residence;

use super::super::checks::{checked_type, walk_stopped_heads};
use super::super::evidence::SendCheckpointSeal;
use super::super::{paths, place, CHAT_DELETION_UNFINISHED, CHAT_MOVED_SINCE};
use super::{CheckError, CheckResult, Evidence, DAMAGED};

pub(super) fn check(
    evidence: &Evidence<'_>,
    live: &Path,
    original: Option<&Path>,
    forward: &SendCheckpointSeal,
    room: impl FnOnce(&Path, u64) -> CheckResult<()>,
) -> CheckResult<()> {
    // An encrypted head's residence is an unchecked claim. It can stop staging,
    // but startup still authenticates the head before exchanging the chats.
    let heads = walk_stopped_heads(
        live,
        DAMAGED,
        |path| paths::require_same_volume(evidence.root(), path),
        |_, head| matches!(head.residence, Residence::Moved(_) | Residence::Archived(_)),
    )
    .map_err(|error| match error {
        CheckError::NotFinished => DAMAGED,
        other => other,
    })?;
    if heads.published.into_iter().any(|moved| moved) {
        return Err(CheckError::Refused(CHAT_MOVED_SINCE));
    }
    let headless = heads.headless.unwrap_or_default();
    for addr in &headless {
        // Only a marked deletion is finished by the next start. Anything else without a head
        // may be damage, and starting again wouldn't help.
        let marked = live.join("heads").join(&addr.0).join("head.deleting");
        if !checked_type(&marked, Metadata::is_file, DAMAGED)? {
            return Err(DAMAGED);
        }
    }
    if !headless.is_empty() {
        return Err(CheckError::Refused(CHAT_DELETION_UNFINISHED));
    }
    evidence.check_unstaged_return_pointer(forward)?;
    if let Some(original) = original {
        room(evidence.root(), place::class_bytes(original)?)?;
    }
    Ok(())
}
