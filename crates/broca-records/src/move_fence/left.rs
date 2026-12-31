//! The mark that a session's chat runs in another session now, for good.
//!
//! A chat can go on in another harness while its closed messages stay in the files of the
//! session it ran in. That session is then left: nobody writes it again, and its files are read
//! only as a part of the chat's history. The mark is a file beside the move fences rather than a
//! record in the session, because whoever continues the chat holds a reference to the session's
//! exact bytes, which a record would change.
//!
//! Marks aren't backed up. A session that comes back from a backup without its mark is still
//! frozen by its move, so it runs nothing, and its part isn't released; leaving it again marks it
//! again.
use super::*;
use std::collections::BTreeSet;

const LEGACY_VERSION: u64 = 1;
const HISTORY_VERSION: u64 = 2;

/// The session a mark is about. The file's name holds only a digest of this.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LeftSession {
    pub project_root: String,
    pub harness: String,
    pub session: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Left {
    version: u64,
    pub triple: LeftSession,
    /// The move that ended the session: the one that had frozen it.
    pub move_id: String,
    /// The request that wrote the mark.
    pub request_key: String,
    pub left_at_ms: u64,
    /// The session's incarnation in lowercase hex. A mark says nothing about a session that was
    /// created at the same address after the one it names was deleted.
    pub incarnation: String,
    /// Whether the session holds messages that a reference can name, so that only the release
    /// of that part may delete it.
    pub own_part: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    history: Option<String>,
}

impl Left {
    pub fn new(
        triple: LeftSession,
        move_id: impl Into<String>,
        request_key: impl Into<String>,
        left_at_ms: u64,
        incarnation: impl Into<String>,
        own_part: bool,
    ) -> Self {
        Self {
            version: LEGACY_VERSION,
            triple,
            move_id: move_id.into(),
            request_key: request_key.into(),
            left_at_ms,
            incarnation: incarnation.into(),
            own_part,
            history: None,
        }
    }

    /// Carries the leave over to another history of the same physical session.
    pub fn with_history(mut self, history: Option<&str>) -> Self {
        self.version = version(history);
        self.history = history.map(str::to_owned);
        self
    }

    pub fn history(&self) -> Option<&str> {
        self.history.as_deref()
    }
}

fn folder(state_root: &Path) -> PathBuf {
    state_root.join("session-store-moves/fences")
}

/// Where the mark of the session at `address` is, whether or not there is one.
pub fn left_path(state_root: &Path, address: &str) -> PathBuf {
    history_path(state_root, address, None)
}

/// The mark of exactly this history, never a mark left by another copy at the same address.
pub fn history_path(state_root: &Path, address: &str, history: Option<&str>) -> PathBuf {
    folder(state_root).join(match history {
        Some(history) => format!("{address}.{history}.left"),
        None => format!("{address}.left"),
    })
}

fn version(history: Option<&str>) -> u64 {
    if history.is_some() {
        HISTORY_VERSION
    } else {
        LEGACY_VERSION
    }
}

fn is_history(text: &str) -> bool {
    text.len() == 32
        && text
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

/// The mark of the session at `address`, or `None` when it has none.
///
/// A mark this build can't read, because it is damaged or a later build wrote it, is an error:
/// the caller must not take the session for one that still runs.
pub fn read_left(state_root: &Path, address: &str) -> io::Result<Option<Left>> {
    read_history(state_root, address, None)
}

/// Reads only the file for this history. A malformed file at that name must not let the session run.
pub fn read_history(
    state_root: &Path,
    address: &str,
    history: Option<&str>,
) -> io::Result<Option<Left>> {
    let Some(mark) = read_json::<Value>(&history_path(state_root, address, history))? else {
        return Ok(None);
    };
    decode(mark, history).map(Some)
}

fn decode(mark: Value, history: Option<&str>) -> io::Result<Left> {
    let stored_version = mark.get("version").and_then(Value::as_u64);
    if stored_version != Some(version(history)) {
        return Err(invalid(format!(
            "the mark that the session was left has unexpected version {stored_version:?}"
        )));
    }
    let matches_name = match (history, mark.get("history")) {
        (None, None) => true,
        (Some(history), Some(Value::String(stored))) => stored == history && is_history(history),
        _ => false,
    };
    if !matches_name {
        return Err(invalid(
            "the history of the leave mark does not match its name",
        ));
    }
    serde_json::from_value(mark).map_err(invalid)
}

/// The mark of this specific physical incarnation and history.
pub fn matching(
    state_root: &Path,
    address: &str,
    incarnation: &str,
    history: Option<&str>,
) -> io::Result<Option<Left>> {
    Ok(read_history(state_root, address, history)?.filter(|mark| mark.incarnation == incarnation))
}

/// Restore the leave of the old history under the new history's name. If the mark is damaged,
/// carry the damage, not an open session. This runs before the new head can become live.
pub fn carry_history(
    state_root: &Path,
    address: &str,
    incarnation: &str,
    old: Option<&str>,
    new: &str,
) -> io::Result<()> {
    if !is_history(new) {
        return Err(invalid(
            "the history of the leave mark is not a lowercase hex identity",
        ));
    }
    let source = history_path(state_root, address, old);
    let mut bytes = match fs::read(&source) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        // Something that is no file has no bytes to copy, and never will. Publish a mark that
        // keeps the session closed.
        Err(_) if fs::metadata(&source).is_ok_and(|entry| !entry.is_file()) => Vec::new(),
        // A disk that fails once may answer the next start. An empty mark would close the
        // session for good, so the exchange stops here and is tried again.
        Err(error) => return Err(error),
    };
    if let Ok(mark) = serde_json::from_slice(&bytes)
        .map_err(invalid)
        .and_then(|mark| decode(mark, old))
    {
        if mark.incarnation != incarnation {
            return Ok(());
        }
        bytes = serde_json::to_vec(&mark.with_history(Some(new))).map_err(invalid)?;
    }
    let parent = folder(state_root);
    durable_dir(state_root, &parent)?;
    // Undo runs alone under the state lock. Reuse one temporary name even when a retry draws
    // a different history identity, so repeated cuts do not accumulate temporary files.
    publish_bytes_from(
        state_root,
        &history_path(state_root, address, Some(new)),
        &parent,
        &parent.join("restore-leave.tmp"),
        &bytes,
    )
}

/// Writes the mark of the session at `address`. It is durable, whole, when this returns. The
/// caller holds the session's lease, so no two writers meet.
pub fn write_left(state_root: &Path, address: &str, mark: &Left) -> io::Result<()> {
    if mark.history().is_some_and(|history| !is_history(history)) {
        return Err(invalid(
            "the history of the leave mark is not a lowercase hex identity",
        ));
    }
    atomic_json(
        state_root,
        &history_path(state_root, address, mark.history()),
        mark,
    )
}

/// Makes a mark that was read back durable. The process that wrote it may have ended after the
/// file was in place but before its folder was synced.
pub fn settle_left(state_root: &Path) -> io::Result<()> {
    durable_dir(state_root, &folder(state_root))
}

/// Removes the mark of the session at `address`, durably. Only for a session that is gone.
pub fn remove_left(state_root: &Path, address: &str) -> io::Result<()> {
    remove_history(state_root, address, None)
}

/// Unlinks only the mark at the exact name for this history.
pub fn remove_history(state_root: &Path, address: &str, history: Option<&str>) -> io::Result<()> {
    unlink(&history_path(state_root, address, history))
}

/// The addresses and optional histories named by mark files. Reads no mark contents.
pub fn left_names(state_root: &Path) -> io::Result<Vec<(String, Option<String>)>> {
    let entries = match fs::read_dir(folder(state_root)) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error),
    };
    let mut names = Vec::new();
    for entry in entries {
        let name = entry?.file_name();
        let Some(stem) = name.to_str().and_then(|name| name.strip_suffix(".left")) else {
            continue;
        };
        let (address, history) = match stem.split_once('.') {
            Some((address, history)) if is_history(history) => (address, Some(history.to_owned())),
            None => (stem, None),
            _ => continue,
        };
        if crate::part_names::is_address(address) {
            names.push((address.to_owned(), history));
        }
    }
    Ok(names)
}

/// The addresses with a mark, each once even when several histories were left. Reads no mark.
pub fn left_addresses(state_root: &Path) -> io::Result<Vec<String>> {
    Ok(left_names(state_root)?
        .into_iter()
        .map(|(address, _)| address)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect())
}

#[cfg(test)]
mod tests;
