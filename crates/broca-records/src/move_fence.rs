//! Content-free files that stop writes to a session while it moves to another computer, and
//! the small durable-file helpers they are written with.
//! A cut id identifies one move batch. `.moving` names the batch freezing writes; `.moved`
//! names the destination computer or archive and hides the session from reads as
//! well. Unfinished release or activate operations recorded in a cut's JSON under
//! `agent-data/cuts/` also freeze writes, including to a session with no fence file yet, and so
//! does an import there until it is activated or aborted ([`waiting_imports`]). Older
//! builds that only enforce these protections inspect the files without completing or undoing
//! the move, so downgrading cannot resume a partly installed session. `.left` says that a session's
//! chat runs in another session on this computer for good (see [`left`]). What a move does with such a
//! session is a hold on its files (see [`hold`]).
//! History-scoped tombstones need no separate minimum reader version: restore stays disabled until after a release that understands these names.
use serde::{Deserialize, Serialize};
use serde_json::Value;
mod fence_index;
pub mod hold;
pub mod left;
mod moved;
use crate::fs_ops as fs;
pub use fence_index::{
    rebuild as rebuild_fence_index, rebuild_for_boot as rebuild_fence_index_for_boot,
    remove_finished_cut,
};
pub use moved::{
    carry_moved, has_moved, matching_moved, moved_name, moved_names, moved_path, read_moved,
    remove_moved, MovedHistory,
};
use std::{
    io,
    io::Write,
    path::{Path, PathBuf},
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Freeze {
    #[serde(rename = "cutId")]
    pub cut_id: String,
    #[serde(rename = "endOffset")]
    pub end_offset: u64,
    pub lineage_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub store_head_version: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Moved {
    #[serde(rename = "cutId")]
    pub cut_id: String,
    pub holder: String,
    pub lineage_id: String,
    /// The receiving computer's box id, which a refused caller may be told, unlike `holder`. The
    /// session's head has it for as long as the copy here exists, so it is written here only
    /// when that copy is deleted ([`keep_moved`]).
    #[serde(rename = "holderBox", default, skip_serializing_if = "Option::is_none")]
    pub holder_box: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Archived {
    #[serde(rename = "cutId")]
    pub cut_id: String,
    pub archive: String,
    pub lineage_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Tombstone {
    Moved(Moved),
    // Omit `holder` entirely: readers that require it must refuse the archive fence.
    Archived(Archived),
}

impl Tombstone {
    fn refusal(&self) -> MoveRefusal {
        match self {
            Self::Moved(moved) => MoveRefusal::Moved {
                holder: moved.holder.clone(),
            },
            Self::Archived(archived) => MoveRefusal::Archived {
                archive: archived.archive.clone(),
            },
        }
    }
}

fn fence_folder(state_root: &Path) -> PathBuf {
    state_root.join("session-store-moves/fences")
}

pub fn moving_path(state_root: &Path, address: &str) -> PathBuf {
    fence_folder(state_root).join(format!("{address}.moving"))
}

fn history_path(folder: &Path, address: &str, history: Option<&str>, kind: &str) -> PathBuf {
    folder.join(match history {
        Some(history) => format!("{address}.{history}.{kind}"),
        None => format!("{address}.{kind}"),
    })
}

fn is_history(text: &str) -> bool {
    text.len() == 32
        && text
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

fn fence_names(state_root: &Path, kind: &str) -> io::Result<Vec<(String, Option<String>)>> {
    let entries = match fs::read_dir(fence_folder(state_root)) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error),
    };
    let mut names = Vec::new();
    for entry in entries {
        let name = entry?.file_name();
        if let Some((address, history)) = name.to_str().and_then(|name| fence_name(name, kind)) {
            names.push((address.to_owned(), history.map(str::to_owned)));
        }
    }
    names.sort();
    Ok(names)
}

fn fence_name<'a>(name: &'a str, kind: &str) -> Option<(&'a str, Option<&'a str>)> {
    let (stem, suffix) = name.rsplit_once('.')?;
    if suffix != kind {
        return None;
    }
    let (address, history) = match stem.split_once('.') {
        Some((addr, history)) if is_history(history) => (addr, Some(history)),
        None => (stem, None),
        _ => return None,
    };
    crate::part_names::is_address(address).then_some((address, history))
}

fn read_to_carry(source: &Path) -> io::Result<Option<Vec<u8>>> {
    match fs::read(source) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        // A non-file has no bytes to copy. Publish a mark that keeps the chat closed.
        Err(_) if fs::metadata(source).is_ok_and(|entry| !entry.is_file()) => Ok(Some(Vec::new())),
        // A transient read error must not turn into a permanent damaged mark.
        Err(error) => Err(error),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MoveRefusal {
    Moving { cut_id: String },
    Moved { holder: String },
    Archived { archive: String },
}
impl std::fmt::Display for MoveRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Moving { cut_id } => write!(f, "session_moving {{cutId: {cut_id}}}"),
            Self::Moved { holder } => write!(f, "session_moved {{holder: {holder}}}"),
            Self::Archived { archive } => write!(f, "session_archived {{archive: {archive}}}"),
        }
    }
}
impl std::error::Error for MoveRefusal {}

/// Makes a rename, create or unlink inside `path` durable on Unix and Windows NTFS.
#[cfg(any(unix, windows))]
pub fn sync_dir(path: &Path) -> io::Result<()> {
    #[cfg(any(test, feature = "test-io-trace"))]
    {
        io_trace::sync_dir(path)
    }
    #[cfg(not(any(test, feature = "test-io-trace")))]
    {
        fs::sync_dir(path)
    }
}

#[cfg(not(any(unix, windows)))]
pub fn sync_dir(_path: &Path) -> io::Result<()> {
    Ok(())
}

fn sync_file(file: &fs::File) -> io::Result<()> {
    #[cfg(any(test, feature = "test-io-trace"))]
    let file = io_trace::SyncFile::new(file, io_trace::Event::FileSync);
    file.sync_all()
}

/// The state root and the directory `path` in it, which may not exist yet, each named by `name`.
fn resolve_directory(
    name: broca_owner_only::NamePath<'_>,
    state_root: &Path,
    path: &Path,
) -> io::Result<(PathBuf, PathBuf)> {
    let root = name(state_root).map_err(|error| match error.kind() {
        io::ErrorKind::NotFound => io::Error::new(
            error.kind(),
            format!(
                "move state root {} must already exist: {error}",
                state_root.display()
            ),
        ),
        _ => error,
    })?;
    if !fs::is_dir(&root) {
        return Err(invalid(format!(
            "move state root {} is not a directory",
            state_root.display()
        )));
    }
    let mut target = std::path::absolute(path)?;
    let mut missing = Vec::new();
    loop {
        match name(&target) {
            Ok(existing) => {
                target = existing;
                break;
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                missing.push(
                    target
                        .components()
                        .next_back()
                        .ok_or_else(|| invalid("move directory has no existing ancestor"))?
                        .as_os_str()
                        .to_owned(),
                );
                if !target.pop() {
                    return Err(invalid("move directory has no existing ancestor"));
                }
            }
            Err(error) => return Err(error),
        }
    }
    // Resolve existing symlinks before normalizing the missing suffix: a parent
    // component is relative to that physical ancestor, not its original spelling.
    for name in missing.into_iter().rev() {
        if name == std::ffi::OsStr::new("..") {
            target.pop();
        } else {
            target.push(name);
        }
    }
    Ok((root, target))
}

/// Establish a directory and repeat every publication barrier up to the supplied
/// state root. Existing directories may be remnants of an interrupted creation;
/// their existence does not prove that their parent entries were synced.
/// The state root must already exist. No directory above it is created or synced.
/// Directory barriers are implemented on Unix and Windows NTFS; see `sync_dir`.
pub fn durable_dir(state_root: &Path, path: &Path) -> io::Result<()> {
    let (root, target) = broca_owner_only::by_real_path(&|path| fs::canonicalize(path), |name| {
        resolve_directory(name, state_root, path)
    })?;
    let relative = target.strip_prefix(&root).map_err(|_| {
        invalid(format!(
            "move directory {} is outside state root {}",
            path.display(),
            state_root.display()
        ))
    })?;
    let mut directory = root.clone();
    for part in relative.components() {
        directory.push(part);
        match fs::create_dir(&directory) {
            Ok(()) => {}
            Err(error)
                if error.kind() == io::ErrorKind::AlreadyExists && fs::is_dir(&directory) => {}
            Err(error) => return Err(error),
        }
    }
    for directory in target.ancestors() {
        sync_dir(directory)?;
        if directory == root {
            break;
        }
    }
    Ok(())
}

pub fn read_json<T: serde::de::DeserializeOwned>(path: &Path) -> io::Result<Option<T>> {
    match fs::read(path) {
        Ok(bytes) => serde_json::from_slice(&bytes).map(Some).map_err(invalid),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}
fn invalid(e: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, e.to_string())
}

/// The caller serializes writes to this destination. The cut-fence scan checks
/// only completed `.json` files, never a temporary with a partially written intent.
pub fn atomic_json(state_root: &Path, path: &Path, value: &impl Serialize) -> io::Result<()> {
    let parent = path
        .parent()
        .ok_or_else(|| invalid("cut path has no parent"))?;
    durable_dir(state_root, parent)?;
    let bytes = serde_json::to_vec(value).map_err(invalid)?;
    publish_json_bytes(state_root, path, parent, &bytes)
}

/// Atomically publish pre-serialized JSON without changing its source bytes.
pub fn atomic_json_bytes(state_root: &Path, path: &Path, bytes: &[u8]) -> io::Result<()> {
    let parent = path
        .parent()
        .ok_or_else(|| invalid("cut path has no parent"))?;
    durable_dir(state_root, parent)?;
    let _: Value = serde_json::from_slice(bytes).map_err(invalid)?;
    publish_json_bytes(state_root, path, parent, bytes)
}

fn publish_json_bytes(
    state_root: &Path,
    path: &Path,
    parent: &Path,
    bytes: &[u8],
) -> io::Result<()> {
    publish_bytes_from(
        state_root,
        path,
        parent,
        &path.with_extension("json.tmp"),
        bytes,
    )
}

fn publish_bytes_from(
    state_root: &Path,
    path: &Path,
    parent: &Path,
    temp: &Path,
    bytes: &[u8],
) -> io::Result<()> {
    let publication = fence_index::before(state_root, path, bytes)?;
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(temp)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    publication_ready(path)?;
    fs::rename(temp, path)?;
    sync_dir(parent)?;
    if let Some(publication) = publication {
        publication.finish()?;
    }
    Ok(())
}

pub fn unlink(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    // A prior removal may have reached cache but failed its directory barrier.
    // If the parent itself is absent, make that absence durable at its nearest
    // existing ancestor instead of treating missing staging directories as errors.
    let mut parent = path.parent().unwrap_or(Path::new("."));
    loop {
        match sync_dir(parent) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                match parent.parent().filter(|p| !p.as_os_str().is_empty()) {
                    Some(ancestor) => parent = ancestor,
                    None => return Err(error),
                }
            }
            result => return result,
        }
    }
}

fn existing_freeze(
    path: &Path,
    wanted: &Freeze,
) -> io::Result<Option<Result<Freeze, MoveRefusal>>> {
    let mut file = match fs::OpenOptions::new().read(true).write(true).open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    let owner: Freeze = serde_json::from_reader(&mut file).map_err(invalid)?;
    if owner.cut_id != wanted.cut_id {
        return Ok(Some(Err(MoveRefusal::Moving {
            cut_id: owner.cut_id,
        })));
    }
    // A prior process may have published the entry but died before its directory
    // barrier. Complete both barriers even when the cached JSON is readable.
    sync_file(&file)?;
    sync_dir(path.parent().unwrap_or(Path::new(".")))?;
    Ok(Some(Ok(owner)))
}

struct FreezeTemp(PathBuf);
impl Drop for FreezeTemp {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}
fn freeze_temp(path: &Path) -> io::Result<(fs::File, FreezeTemp)> {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    loop {
        let id = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let temp = path.with_extension(format!("moving.{}.{id}.tmp", std::process::id()));
        match fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temp)
        {
            Ok(file) => return Ok((file, FreezeTemp(temp))),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error),
        }
    }
}

fn publication_ready(_destination: &Path) -> io::Result<()> {
    #[cfg(any(test, feature = "test-io-trace"))]
    io_trace::observe(io_trace::Event::BeforePublish(_destination.to_owned()))?;
    Ok(())
}

fn exclusive_link(temp: &Path, destination: &Path) -> io::Result<()> {
    let result = publication_ready(destination).and_then(|()| fs::hard_link(temp, destination));
    result.map_err(|error: io::Error| {
        io::Error::new(
            error.kind(),
            format!(
                "cannot publish freeze {} with an exclusive hard link: {error}",
                destination.display()
            ),
        )
    })
}

/// Freezes writes to the session whose fence files sit beside `sidecar` for the cut `wanted`
/// names: the `.moving` file, published whole with an exclusive link, so only one cut owns it.
/// A session already moved away refuses; a freeze another cut owns is returned as its refusal.
pub fn freeze(
    state_root: &Path,
    sidecar: &Path,
    wanted: &Freeze,
) -> io::Result<Result<Freeze, MoveRefusal>> {
    freeze_history(state_root, sidecar, wanted, None)
}

pub fn freeze_history(
    state_root: &Path,
    sidecar: &Path,
    wanted: &Freeze,
    history: Option<MovedHistory<'_>>,
) -> io::Result<Result<Freeze, MoveRefusal>> {
    let path = moved::beside(sidecar, history.map(|history| history.identity));
    if let Some(tombstone) = moved::read_at(
        &path,
        history.map(|history| history.identity),
        history.map(|history| history.incarnation),
    )? {
        return Ok(Err(tombstone.refusal()));
    }
    let path = sidecar.with_extension("moving");
    let parent = path.parent().unwrap_or(Path::new("."));
    durable_dir(state_root, parent)?;
    let bytes = serde_json::to_vec(wanted).map_err(invalid)?;
    loop {
        if let Some(owner) = existing_freeze(&path, wanted)? {
            return Ok(owner);
        }
        let (mut file, temp) = freeze_temp(&path)?;
        file.write_all(&bytes)?;
        sync_file(&file)?;
        // A same-directory hard link publishes the complete, synced inode and
        // fails exclusively if another cut already owns the destination.
        match exclusive_link(&temp.0, &path) {
            Ok(()) => {
                #[cfg(test)]
                io_trace::observe(io_trace::Event::Published(path.clone()))?;
                drop(file);
                match fs::remove_file(&temp.0) {
                    Ok(()) => {}
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                    Err(error) => return Err(error),
                }
                sync_dir(parent)?;
                return Ok(Ok(wanted.clone()));
            }
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error),
        }
    }
}

pub fn abort_freeze(sidecar: &Path, cut_id: &str) -> io::Result<()> {
    if let Some(owner) = read_json::<Freeze>(&sidecar.with_extension("moving"))? {
        if owner.cut_id == cut_id {
            unlink(&sidecar.with_extension("moving"))?;
        }
    } else {
        unlink(&sidecar.with_extension("moving"))?;
    }
    Ok(())
}

pub fn release(
    state_root: &Path,
    sidecar: &Path,
    cut_id: &str,
    holder: &str,
) -> io::Result<Result<(), MoveRefusal>> {
    release_history(state_root, sidecar, cut_id, holder, None)
}

pub fn release_history(
    state_root: &Path,
    sidecar: &Path,
    cut_id: &str,
    holder: &str,
    history: Option<MovedHistory<'_>>,
) -> io::Result<Result<(), MoveRefusal>> {
    release_to(state_root, sidecar, cut_id, history, |lineage_id| {
        Tombstone::Moved(Moved {
            cut_id: cut_id.to_owned(),
            holder: holder.to_owned(),
            lineage_id,
            holder_box: None,
        })
    })
}

pub fn release_to_archive(
    state_root: &Path,
    sidecar: &Path,
    cut_id: &str,
    archive: &str,
) -> io::Result<Result<(), MoveRefusal>> {
    release_history_to_archive(state_root, sidecar, cut_id, archive, None)
}

pub fn release_history_to_archive(
    state_root: &Path,
    sidecar: &Path,
    cut_id: &str,
    archive: &str,
    history: Option<MovedHistory<'_>>,
) -> io::Result<Result<(), MoveRefusal>> {
    release_to(state_root, sidecar, cut_id, history, |lineage_id| {
        Tombstone::Archived(Archived {
            cut_id: cut_id.to_owned(),
            archive: archive.to_owned(),
            lineage_id,
        })
    })
}

fn release_to(
    state_root: &Path,
    sidecar: &Path,
    cut_id: &str,
    history: Option<MovedHistory<'_>>,
    tombstone: impl FnOnce(String) -> Tombstone,
) -> io::Result<Result<(), MoveRefusal>> {
    let moved_path = moved::beside(sidecar, history.map(|history| history.identity));
    if let Some(mut existing) = moved::read_at(
        &moved_path,
        history.map(|history| history.identity),
        history.map(|history| history.incarnation),
    )? {
        // Added when the copy here was deleted. The move is the same one.
        if let Tombstone::Moved(moved) = &mut existing {
            moved.holder_box = None;
        }
        let lineage_id = match &existing {
            Tombstone::Moved(moved) => &moved.lineage_id,
            Tombstone::Archived(archived) => &archived.lineage_id,
        };
        if existing == tombstone(lineage_id.clone()) {
            if let Some(owner) = read_json::<Freeze>(&sidecar.with_extension("moving"))? {
                if owner.cut_id != cut_id {
                    return Ok(Err(MoveRefusal::Moving {
                        cut_id: owner.cut_id,
                    }));
                }
            }
            unlink(&sidecar.with_extension("moving"))?;
            return Ok(Ok(()));
        }
        return Ok(Err(existing.refusal()));
    }
    let owner = read_json::<Freeze>(&sidecar.with_extension("moving"))?
        .ok_or_else(|| invalid("release has no owned freeze"))?;
    if owner.cut_id != cut_id {
        return Ok(Err(MoveRefusal::Moving {
            cut_id: owner.cut_id,
        }));
    }
    // Publish the tombstone first. A crash before unlink still refuses both reads
    // and writes; tombstone precedence keeps the moved session hidden.
    moved::write_at(
        state_root,
        &moved_path,
        history,
        &tombstone(owner.lineage_id),
    )?;
    unlink(&sidecar.with_extension("moving"))?;
    Ok(Ok(()))
}

/// Makes the `.moved` file beside `sidecar` hold the session's name without the session's head,
/// which is about to be deleted: `head` is what the head says of the finished move. The file is
/// durable when this returns. A file that names another move is an error, and is left as it is.
pub fn keep_moved(state_root: &Path, sidecar: &Path, head: &Tombstone) -> io::Result<()> {
    keep_moved_history(state_root, sidecar, head, None)
}

pub fn keep_moved_history(
    state_root: &Path,
    sidecar: &Path,
    head: &Tombstone,
    history: Option<MovedHistory<'_>>,
) -> io::Result<()> {
    let path = moved::beside(sidecar, history.map(|history| history.identity));
    let kept = match (
        moved::read_at(
            &path,
            history.map(|history| history.identity),
            history.map(|history| history.incarnation),
        )?,
        head,
    ) {
        // The roots of sessions can be restored from a backup, and this file can't.
        (None, head) => head.clone(),
        (Some(Tombstone::Moved(kept)), Tombstone::Moved(head))
            if kept.cut_id == head.cut_id && kept.holder == head.holder =>
        {
            if kept.holder_box == head.holder_box {
                return sync_dir(path.parent().unwrap_or(Path::new(".")));
            }
            Tombstone::Moved(Moved {
                holder_box: head.holder_box.clone(),
                ..kept
            })
        }
        (Some(Tombstone::Archived(kept)), Tombstone::Archived(head))
            if kept.cut_id == head.cut_id && kept.archive == head.archive =>
        {
            return sync_dir(path.parent().unwrap_or(Path::new(".")));
        }
        _ => return Err(invalid("the move fence names another move than the head")),
    };
    moved::write_at(state_root, &path, history, &kept)
}

/// Whether a cut's ref of `kind` names data of a session here: the session itself, or the part of
/// a chat that the session holds.
fn names_a_session(kind: &str) -> bool {
    matches!(kind, "broca-session" | "broca-sealed-part")
}

/// Find a pending release or activation naming this session's shared contract
/// ref. Refuse on unreadable cut JSON: otherwise a writer could append to an
/// installed session before the move's completion is durably recorded.
/// `reference` is the session's agent-data ref (`cortexkit_role_llm_runner::session_ref`), never
/// the session's address, or the locator of the part it holds: the two never look alike. A session
/// that arrives as a part is named by the locator alone. `state_root`
/// is broca's state root, which keeps the cuts under `agent-data/`.
pub fn cut_fence(state_root: &Path, reference: &str) -> io::Result<Option<String>> {
    if let Some(fence) = fence_index::check(state_root, reference)? {
        return Ok(fence);
    }
    scan_cut_fences(state_root, reference, |path| fs::read_dir(path))
}

fn scan_cut_fences(
    state_root: &Path,
    reference: &str,
    read_dir: impl FnOnce(&Path) -> io::Result<fs::ReadDir>,
) -> io::Result<Option<String>> {
    let cuts = state_root.join("agent-data/cuts");
    let entries = match read_dir(&cuts) {
        Ok(entries) => entries,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    for entry in entries {
        let Some(entry) = fence_index::listed_boot_entry(&cuts, entry)? else {
            continue;
        };
        let path = entry.path();
        if path.extension().is_none_or(|e| e != "json") {
            continue;
        }
        let Some(state) = read_json::<Value>(&path)? else {
            // Retention can remove a finished cut between enumeration and this read.
            continue;
        };
        let Some(intent) = state.get("intent").filter(|v| !v.is_null()) else {
            continue;
        };
        let op = intent
            .get("op")
            .and_then(Value::as_str)
            .ok_or_else(|| invalid("cut intent has no op"))?;
        if !matches!(op, "release" | "activate") {
            continue;
        }
        let refs = state
            .get("refs")
            .or_else(|| state.get("ref_set"))
            .or_else(|| intent.get("request").and_then(|r| r.get("refs")))
            .and_then(Value::as_array)
            .ok_or_else(|| invalid("cut fence has no refs"))?;
        for named in refs {
            let kind = named
                .get("ref_kind")
                .and_then(Value::as_str)
                .ok_or_else(|| invalid("cut ref has no kind"))?;
            let value = named
                .get("ref")
                .and_then(Value::as_str)
                .ok_or_else(|| invalid("cut ref has no value"))?;
            if names_a_session(kind) && value == reference {
                let cut_id = path
                    .file_stem()
                    .and_then(|s| s.to_str())
                    .ok_or_else(|| invalid("cut filename"))?;
                return Ok(Some(cut_id.to_owned()));
            }
        }
    }
    Ok(None)
}

/// The cuts that bring a session here which one of `references` names, and whose import waits for
/// its activation. `references` are the session's names as [`cut_fence`] takes them.
///
/// Nothing may write such a session: the activation would replace what was written, or refuse to
/// go on because of it. To the mover it isn't owned by the cut, as [`cut_fence`] would say. An
/// import that a later cut of the same session has overtaken holds nothing any more.
pub fn waiting_imports(state_root: &Path, references: &[&str]) -> io::Result<Vec<String>> {
    fence_index::waiting_imports(state_root, references)
}

pub fn digest(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    format!("{:x}", Sha256::digest(bytes))
}

#[cfg(all(feature = "test-io-trace", not(debug_assertions)))]
compile_error!("test-io-trace is a test-only feature and must not ship");
#[cfg(any(test, feature = "test-io-trace"))]
#[doc(hidden)]
pub mod io_trace;
#[cfg(test)]
mod tests;
