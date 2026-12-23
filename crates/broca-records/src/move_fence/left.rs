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

/// The mark format this build writes, and the only one it reads.
const VERSION: u64 = 1;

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
            version: VERSION,
            triple,
            move_id: move_id.into(),
            request_key: request_key.into(),
            left_at_ms,
            incarnation: incarnation.into(),
            own_part,
        }
    }
}

fn folder(state_root: &Path) -> PathBuf {
    state_root.join("session-store-moves/fences")
}

/// Where the mark of the session at `address` is, whether or not there is one.
pub fn left_path(state_root: &Path, address: &str) -> PathBuf {
    folder(state_root).join(address).with_extension("left")
}

/// The mark of the session at `address`, or `None` when it has none.
///
/// A mark this build can't read, because it is damaged or a later build wrote it, is an error:
/// the caller must not take the session for one that still runs.
pub fn read_left(state_root: &Path, address: &str) -> io::Result<Option<Left>> {
    let Some(mark) = read_json::<Value>(&left_path(state_root, address))? else {
        return Ok(None);
    };
    match mark.get("version").and_then(Value::as_u64) {
        Some(VERSION) => serde_json::from_value(mark).map(Some).map_err(invalid),
        version => Err(invalid(format!(
            "the mark that the session was left has version {version:?}, which this build doesn't know"
        ))),
    }
}

/// Writes the mark of the session at `address`. It is durable, whole, when this returns. The
/// caller holds the session's lease, so no two writers meet.
pub fn write_left(state_root: &Path, address: &str, mark: &Left) -> io::Result<()> {
    atomic_json(state_root, &left_path(state_root, address), mark)
}

/// Makes a mark that was read back durable. The process that wrote it may have ended after the
/// file was in place but before its folder was synced.
pub fn settle_left(state_root: &Path) -> io::Result<()> {
    durable_dir(state_root, &folder(state_root))
}

/// Removes the mark of the session at `address`, durably. Only for a session that is gone.
pub fn remove_left(state_root: &Path, address: &str) -> io::Result<()> {
    unlink(&left_path(state_root, address))
}

/// The addresses with a mark, in no order. Reads no mark.
pub fn left_addresses(state_root: &Path) -> io::Result<Vec<String>> {
    let entries = match fs::read_dir(folder(state_root)) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error),
    };
    let mut addresses = Vec::new();
    for entry in entries {
        let path = entry?.path();
        if path
            .extension()
            .is_some_and(|extension| extension == "left")
        {
            addresses.extend(
                path.file_stem()
                    .and_then(|stem| stem.to_str())
                    .map(str::to_owned),
            );
        }
    }
    Ok(addresses)
}

#[cfg(test)]
mod tests;
