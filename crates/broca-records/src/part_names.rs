//! Which sessions name a part of a chat that is stored here.
//!
//! A session that continues a chat names the parts holding its older messages. Such a part may
//! be deleted only when no session names it any more. Each name is an empty file,
//! `part-names/<address of the part's session>/<address of the naming session>`. It is written
//! before the session that needs the part exists, so there is no moment at which a needed part
//! has no name. A name whose session never came to exist, or is gone, is only a leftover, which
//! whoever wants to delete the part removes after looking.
//!
//! The names are files and not rows of the index database, because that database is rebuilt from
//! the sessions: a row missing from it would delete somebody's history.
//!
//! What a session needs is in its head; the names are only an index of that. A state root that was
//! restored from a backup has the sessions and no names, so a missing name must not read as
//! "nobody". The folder `part-names` therefore exists only once every name is in it. Until then
//! names collect in `part-names.partial`, which [`finish`] renames after the sessions were read.

use std::io;
use std::path::{Path, PathBuf};

use crate::fs_ops as fs;
use crate::move_fence::{durable_dir, sync_dir, unlink};

const NAMES: &str = "part-names";
const PARTIAL: &str = "part-names.partial";

/// Whether every name is known, so that a part without one can be deleted.
pub fn complete(state_root: &Path) -> io::Result<bool> {
    fs::try_exists(&state_root.join(NAMES))
}

/// Declares the names written so far to be all of them, durably. The caller has read every
/// session that may have been here before the names were kept, and keeps [`add`] from running
/// meanwhile.
pub fn finish(state_root: &Path) -> io::Result<()> {
    let partial = state_root.join(PARTIAL);
    durable_dir(state_root, &partial)?;
    fs::rename(&partial, state_root.join(NAMES))?;
    sync_dir(state_root)
}

/// Makes missing names inconclusive before exchanging the heads. Keep the existing names as
/// candidates for the rebuild. Repeat the directory barrier even if a prior attempt renamed it.
/// The caller excludes name writers and readers until the exchange has finished.
pub fn invalidate(state_root: &Path) -> io::Result<()> {
    match fs::rename(state_root.join(NAMES), state_root.join(PARTIAL)) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    sync_dir(state_root)
}

fn folder(state_root: &Path, part: &str) -> PathBuf {
    state_root.join(NAMES).join(part)
}

/// A session's address: 16 lowercase hex digits. An address becomes a file name here, so nothing
/// else gets that far.
pub fn is_address(text: &str) -> bool {
    text.len() == 16
        && text
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

fn check(part: &str, naming: &str) -> io::Result<()> {
    if !is_address(part) || !is_address(naming) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "a part's name isn't made of session addresses",
        ));
    }
    Ok(())
}

/// Records that the session at `naming` names the part in the session at `part`. Durable when
/// this returns; repeating it changes nothing. It never creates the folder that says the names are
/// complete.
pub fn add(state_root: &Path, part: &str, naming: &str) -> io::Result<()> {
    check(part, naming)?;
    let names = if complete(state_root)? {
        NAMES
    } else {
        PARTIAL
    };
    let parent = state_root.join(names).join(part);
    durable_dir(state_root, &parent)?;
    let file = fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(parent.join(naming))?;
    file.sync_all()?;
    sync_dir(&parent)
}

/// The sessions that name the part in the session at `part`, sorted, including the ones that are
/// gone; `None` while the names aren't complete, when the part may be named without one.
pub fn list(state_root: &Path, part: &str) -> io::Result<Option<Vec<String>>> {
    if !complete(state_root)? {
        return Ok(None);
    }
    if !is_address(part) {
        return Ok(Some(Vec::new()));
    }
    let entries = match fs::read_dir(folder(state_root, part)) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Some(Vec::new())),
        Err(error) => return Err(error),
    };
    let mut names = Vec::new();
    for entry in entries {
        // Other files, such as the ones a file manager leaves, name nobody.
        names.extend(
            entry?
                .file_name()
                .to_str()
                .filter(|name| is_address(name))
                .map(str::to_owned),
        );
    }
    names.sort();
    Ok(Some(names))
}

/// Removes one name, durably. Only for a session that was looked for and is gone.
pub fn remove(state_root: &Path, part: &str, naming: &str) -> io::Result<()> {
    check(part, naming)?;
    unlink(&folder(state_root, part).join(naming))
}

#[cfg(test)]
mod tests;
