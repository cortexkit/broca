//! Parts of chats that a move may still be bringing here.
//!
//! A chat's parts can lie with several modules, and a move activates them in any order. So for a
//! while after a chat was activated here, a part that isn't there may only be on its way, and
//! nobody may be told that it is gone. A move writes a file for each part that an arriving chat
//! needs, before the chat's head is in place, with the time of day in it. It is looked for only
//! once a part is missing, so a chat that never moved pays nothing for it.

use broca_records::move_fence::{atomic_json, digest, read_json, unlink};
use broca_session_store::head::EarlierPart;
use std::{
    io,
    path::{Path, PathBuf},
};

/// How long after the activation of its chat a missing part counts as on its way.
pub(crate) const WAIT_MS: u64 = 10 * 60 * 1_000;

fn folder(state_root: &Path) -> PathBuf {
    state_root.join("session-store-moves/parts-awaited")
}

/// Another module's locator can be any text, so the file is named by a digest.
fn note(state_root: &Path, part: &EarlierPart) -> PathBuf {
    let name = format!("{}\0{}", part.store, part.part.locator);
    folder(state_root).join(digest(name.as_bytes()))
}

fn now_ms(state_root: &Path) -> u64 {
    broca_core::Clock::for_state_root(state_root)
        .unwrap_or_default()
        .now_ms()
}

/// Whether a chat that needs a part noted at `noted_ms` was activated less than [`WAIT_MS`] ago. A
/// clock that was set back since makes the time look like one to come; that ends after as long.
fn waits(noted_ms: u64, now_ms: u64) -> bool {
    now_ms.abs_diff(noted_ms) < WAIT_MS
}

/// Notes that a chat which is being activated needs `parts`. Durable when this returns. Notes from
/// earlier moves whose time is over are removed.
pub(crate) fn expect<'a>(
    state_root: &Path,
    parts: impl IntoIterator<Item = &'a EarlierPart>,
) -> io::Result<()> {
    let now = now_ms(state_root);
    let notes = match std::fs::read_dir(folder(state_root)) {
        Ok(notes) => notes.collect::<io::Result<Vec<_>>>()?,
        Err(error) if error.kind() == io::ErrorKind::NotFound => Vec::new(),
        Err(error) => return Err(error),
    };
    for old in notes {
        let noted = read_json::<u64>(&old.path());
        if !noted.is_ok_and(|noted| noted.is_some_and(|noted| waits(noted, now))) {
            unlink(&old.path())?;
        }
    }
    for part in parts {
        atomic_json(state_root, &note(state_root, part), &now)?;
    }
    Ok(())
}

/// Whether `part`, which isn't here, may still be on its way. A note that can't be read says yes:
/// that the part is gone would be the wrong answer to give on a guess.
pub(crate) fn may_come(state_root: &Path, part: &EarlierPart) -> bool {
    match read_json::<u64>(&note(state_root, part)) {
        Ok(None) => false,
        Ok(Some(noted)) => waits(noted, now_ms(state_root)),
        Err(error) => {
            tracing::warn!(%error, "read when a chat that needs a part was activated here");
            true
        }
    }
}
