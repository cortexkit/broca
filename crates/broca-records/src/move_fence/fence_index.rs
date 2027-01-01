//! A durable per-ref shortcut for pending cut intents. Cut JSON remains the
//! downgrade authority; an uninitialized reader falls back to scanning it.
//!
//! A file named by a ref alone says which cut has a pending release or activation of it. An import
//! that waits for its activation has a file of its own, `<ref>.<cut id>`, because it only keeps
//! the session from being written here: another cut may still take the session. Versions that
//! don't know these files never look them up, and remove them like every other at their next boot.
use super::*;
use std::sync::{Mutex, MutexGuard};
use std::time::SystemTime;

static WRITE: Mutex<()> = Mutex::new(());
fn root(state_root: &Path) -> PathBuf {
    state_root.join("agent-data/write-fences")
}

/// Exclusive right to change the fence index, held across processes. Several broca
/// processes may share one state root, and the process-local mutex alone let one
/// process's boot rebuild unlink another's in-flight temporary file (failing its
/// rename with NotFound) or sweep a fence a concurrent cut write had just published.
/// Readers in `check` never take it.
pub(super) struct WriteLock {
    // Closing the file releases the OS lock; the mutex keeps threads of this process
    // from contending for it through separate file descriptions.
    _file: fs::File,
    _process: MutexGuard<'static, ()>,
}

/// Lives beside the fence root, not inside it, so the rebuild sweep never lists it.
fn lock_path(state_root: &Path) -> PathBuf {
    state_root.join("agent-data/write-fences.lock")
}

fn write_lock(state_root: &Path) -> io::Result<WriteLock> {
    let process = WRITE.lock().unwrap_or_else(|error| error.into_inner());
    let file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .open(lock_path(state_root))?;
    file.lock()?;
    Ok(WriteLock {
        _file: file,
        _process: process,
    })
}
fn ready(state_root: &Path) -> PathBuf {
    root(state_root).join("ready")
}
fn refs(state: &Value) -> io::Result<Vec<&str>> {
    let Some(intent) = state.get("intent").filter(|value| !value.is_null()) else {
        return Ok(Vec::new());
    };
    let op = intent
        .get("op")
        .and_then(Value::as_str)
        .ok_or_else(|| invalid("cut intent has no op"))?;
    if !matches!(op, "release" | "activate") {
        return Ok(Vec::new());
    }
    let named = named_sessions(state)?;
    if named.iter().any(|reference| !is_indexed(reference)) {
        return Err(invalid("invalid cut session ref"));
    }
    Ok(named)
}

/// The refs of sessions that the cut in `state` names.
fn named_sessions(state: &Value) -> io::Result<Vec<&str>> {
    let refs = state
        .get("refs")
        .or_else(|| state.get("ref_set"))
        .or_else(|| state.pointer("/intent/request/refs"))
        .and_then(Value::as_array)
        .ok_or_else(|| invalid("cut fence has no refs"))?;
    let mut result = Vec::new();
    for reference in refs {
        let kind = reference
            .get("ref_kind")
            .and_then(Value::as_str)
            .ok_or_else(|| invalid("cut ref has no kind"))?;
        let value = reference
            .get("ref")
            .and_then(Value::as_str)
            .ok_or_else(|| invalid("cut ref has no value"))?;
        if names_a_session(kind) {
            result.push(value);
        }
    }
    Ok(result)
}

/// The sessions that the cut in `state` is bringing here and that wait for their activation: its
/// import is under way or done, and neither its activation has begun nor its abort is done. A
/// record that names no session holds none.
fn waiting(state: &Value) -> Vec<&str> {
    let op = state.pointer("/intent/op").and_then(Value::as_str);
    if op == Some("import") || (op != Some("activate") && step(state) == Some("imported")) {
        indexed_sessions(state)
    } else {
        Vec::new()
    }
}

/// The sessions that the cut in `state` has put in place here.
fn activated(state: &Value) -> Vec<&str> {
    if step(state) == Some("activated") {
        indexed_sessions(state)
    } else {
        Vec::new()
    }
}

fn step(state: &Value) -> Option<&str> {
    state.get("step").and_then(Value::as_str)
}

fn indexed_sessions(state: &Value) -> Vec<&str> {
    let mut named = named_sessions(state).unwrap_or_default();
    named.retain(|reference| is_indexed(reference));
    named
}

/// The imports among a computer's cuts that wait for their activation.
///
/// A later cut of the same session can be activated while an earlier one still waits, for example
/// because the earlier was held for an operator. The session lives here since then, so the
/// earlier import holds it no longer. Which of two cuts is later shows in when their records were
/// saved last.
#[derive(Default)]
struct Arrivals {
    /// The ref, the cut, and when the cut's record was saved.
    waiting: Vec<(String, String, SystemTime)>,
    activated: Vec<(String, SystemTime)>,
}

impl Arrivals {
    fn add(&mut self, cut_id: &str, state: &Value, saved: SystemTime) {
        for reference in waiting(state) {
            self.waiting
                .push((reference.to_owned(), cut_id.to_owned(), saved));
        }
        for reference in activated(state) {
            self.activated.push((reference.to_owned(), saved));
        }
    }

    /// Each import that still holds its session, as the session's ref and the cut.
    fn holding(self) -> Vec<(String, String)> {
        let Self { waiting, activated } = self;
        waiting
            .into_iter()
            .filter(|(reference, _, saved)| {
                !activated
                    .iter()
                    .any(|(lives, since)| lives == reference && since >= saved)
            })
            .map(|(reference, cut_id, _)| (reference, cut_id))
            .collect()
    }
}

/// When the record at `cut` was saved last.
fn saved_at(cut: &Path) -> io::Result<SystemTime> {
    fs::metadata(cut)?.modified()
}

fn waiting_name(reference: &str, cut_id: &str) -> String {
    format!("{reference}.{cut_id}")
}

/// Whether `reference` can name a fence file: a session's ref, 32 hex digits, or a part's locator,
/// a version, the session's address and the digest of its identity (`p1.<16 hex>.<64 hex>`).
fn is_indexed(reference: &str) -> bool {
    let hex = |text: &str, len: usize| {
        text.len() == len && text.bytes().all(|byte| byte.is_ascii_hexdigit())
    };
    match reference.split('.').collect::<Vec<_>>()[..] {
        [session] => hex(session, 32),
        ["p1", address, identity] => hex(address, 16) && hex(identity, 64),
        _ => false,
    }
}

fn publish(state_root: &Path, cut_id: &str, refs: &[&str]) -> io::Result<()> {
    for reference in refs {
        atomic_json(state_root, &root(state_root).join(reference), &cut_id)?;
    }
    Ok(())
}

/// Held from before a cut write until after it, so no rebuild runs in between.
pub(super) struct Publication<'a> {
    _lock: WriteLock,
    state_root: &'a Path,
    /// What the cut writes into the index, when the index is initialized.
    indexed: Option<Indexed>,
}

struct Indexed {
    cut_id: String,
    /// The names of its files.
    keep: Vec<String>,
    /// The sessions it has put in place, which no other cut's import holds any more.
    activated: Vec<String>,
}

impl Publication<'_> {
    pub(super) fn finish(self) -> io::Result<()> {
        let Some(Indexed {
            cut_id,
            keep,
            activated,
        }) = &self.indexed
        else {
            return Ok(());
        };
        for entry in fs::read_dir(root(self.state_root))? {
            let path = entry?.path();
            let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
                continue;
            };
            if name == "ready"
                || name.ends_with(".tmp")
                || keep.iter().any(|reference| reference == name)
            {
                continue;
            }
            let overtaken = name.rsplit_once('.').is_some_and(|(reference, _)| {
                activated.iter().any(|activated| activated == reference)
            });
            if overtaken || read_json::<String>(&path)?.as_deref() == Some(cut_id) {
                unlink(&path)?;
            }
        }
        Ok(())
    }
}

pub(super) fn before<'a>(
    state_root: &'a Path,
    path: &Path,
    bytes: &[u8],
) -> io::Result<Option<Publication<'a>>> {
    if path.parent() != Some(state_root.join("agent-data/cuts").as_path()) {
        return Ok(None);
    }
    // Check `ready` under the lock and keep the lock through the cut write even when
    // the index is uninitialized: otherwise a peer's rebuild could scan cuts before
    // this write lands and then publish `ready` without this cut's fences.
    let lock = write_lock(state_root)?;
    if !fs::try_exists(&ready(state_root))? {
        return Ok(Some(Publication {
            _lock: lock,
            state_root,
            indexed: None,
        }));
    }
    let state: Value = serde_json::from_slice(bytes).map_err(invalid)?;
    let cut_id = path
        .file_stem()
        .and_then(|name| name.to_str())
        .ok_or_else(|| invalid("invalid cut path"))?
        .to_owned();
    let refs = refs(&state)?;
    // Fence first, intent second. A crash may over-fence, never expose bytes
    // whose activation/release intent is durable but whose fence is missing.
    publish(state_root, &cut_id, &refs)?;
    let waiting: Vec<_> = waiting(&state)
        .into_iter()
        .map(|reference| waiting_name(reference, &cut_id))
        .collect();
    for name in &waiting {
        publish(state_root, &cut_id, &[name.as_str()])?;
    }
    let mut keep = waiting;
    keep.extend(refs.into_iter().map(str::to_owned));
    let activated = activated(&state).into_iter().map(str::to_owned).collect();
    Ok(Some(Publication {
        _lock: lock,
        state_root,
        indexed: Some(Indexed {
            cut_id,
            keep,
            activated,
        }),
    }))
}

pub fn rebuild(state_root: &Path) -> io::Result<()> {
    if let Some((path, error)) = rebuild_for_boot(state_root)? {
        return Err(io::Error::new(
            error.kind(),
            format!("{}: {error}", path.display()),
        ));
    }
    Ok(())
}

/// Returns the cut that could not be read or understood, leaving the index unready so
/// write checks scan the cuts instead. Errors operating on the index itself are fatal.
pub fn rebuild_for_boot(state_root: &Path) -> io::Result<Option<(PathBuf, io::Error)>> {
    rebuild_with_read_dir(state_root, |path| fs::read_dir(path))
}

fn rebuild_with_read_dir(
    state_root: &Path,
    mut read_dir: impl FnMut(&Path) -> io::Result<fs::ReadDir>,
) -> io::Result<Option<(PathBuf, io::Error)>> {
    // The lock file's directory must exist before the lock can be taken.
    durable_dir(state_root, &root(state_root))?;
    let _lock = write_lock(state_root)?;
    if fs::try_exists(&ready(state_root))? {
        unlink(&ready(state_root))?;
    }
    let fences = root(state_root);
    for entry in read_dir(&fences)? {
        let Some(entry) = listed_boot_entry(&fences, entry)? else {
            continue;
        };
        unlink(&entry.path())?;
    }
    let cuts = state_root.join("agent-data/cuts");
    let mut arrivals = Arrivals::default();
    match read_dir(&cuts) {
        Ok(entries) => {
            for entry in entries {
                let Some(entry) = listed_boot_entry(&cuts, entry)? else {
                    continue;
                };
                let path = entry.path();
                if path.extension().is_none_or(|extension| extension != "json") {
                    continue;
                }
                // Retention takes the index lock before unlinking, so a listed cut lost
                // here still indicates a broken scan. Do not publish an incomplete index.
                let state: Value = match read_json(&path) {
                    Ok(Some(state)) => state,
                    Ok(None) => {
                        return Ok(Some((
                            path,
                            invalid("cut disappeared during fence initialization"),
                        )))
                    }
                    Err(error) => return Ok(Some((path, error))),
                };
                let Some(cut_id) = path.file_stem().and_then(|name| name.to_str()) else {
                    return Ok(Some((path, invalid("invalid cut path"))));
                };
                let refs = match refs(&state) {
                    Ok(refs) => refs,
                    Err(error) => return Ok(Some((path, error))),
                };
                publish(state_root, cut_id, &refs)?;
                let saved = match saved_at(&path) {
                    Ok(saved) => saved,
                    Err(error) => return Ok(Some((path, error))),
                };
                arrivals.add(cut_id, &state, saved);
            }
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    for (reference, cut_id) in arrivals.holding() {
        publish(
            state_root,
            &cut_id,
            &[waiting_name(&reference, &cut_id).as_str()],
        )?;
    }
    atomic_json(state_root, &ready(state_root), &true)?;
    Ok(None)
}

pub(super) fn listed_boot_entry(
    directory: &Path,
    entry: io::Result<fs::DirEntry>,
) -> io::Result<Option<fs::DirEntry>> {
    match entry {
        Ok(entry) => Ok(Some(entry)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            // An entry lost during enumeration contributes no path to scan, unlike a known
            // cut lost during reading, so skip it only while the scan root remains readable.
            fs::read_dir(directory)?;
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

pub(super) fn check(state_root: &Path, reference: &str) -> io::Result<Option<Option<String>>> {
    if !fs::try_exists(&ready(state_root))? {
        return Ok(None);
    }
    if !is_indexed(reference) {
        return Ok(None);
    }
    Ok(Some(read_json(&root(state_root).join(reference))?))
}

/// The cuts whose import holds one of the sessions that `references` name. A file in the index
/// only says where to look: whether the import still waits, the cut's own record decides.
pub(super) fn waiting_imports(state_root: &Path, references: &[&str]) -> io::Result<Vec<String>> {
    if !fs::try_exists(&ready(state_root))? {
        let mut holding = scan_arrivals(state_root)?.holding();
        holding.retain(|(reference, _)| references.contains(&reference.as_str()));
        return Ok(holding.into_iter().map(|(_, cut_id)| cut_id).collect());
    }
    let mut cuts = Vec::new();
    let fences = root(state_root);
    for entry in fs::read_dir(&fences)? {
        // Another cut's file can go while they are listed.
        let Some(entry) = listed_boot_entry(&fences, entry)? else {
            continue;
        };
        let name = entry.file_name();
        let Some((reference, cut_id)) = name.to_str().and_then(|name| name.rsplit_once('.')) else {
            continue;
        };
        if !references.contains(&reference) {
            continue;
        }
        let state: Option<Value> = read_json(&cut_path(state_root, cut_id))?;
        if state.is_some_and(|state| waiting(&state).contains(&reference)) {
            cuts.push(cut_id.to_owned());
        }
    }
    Ok(cuts)
}

fn cut_path(state_root: &Path, cut_id: &str) -> PathBuf {
    state_root
        .join("agent-data/cuts")
        .join(format!("{cut_id}.json"))
}

/// Remove a cut proved terminal under its cut lease. An activation can still be needed to
/// suppress a waiting import of the same session, including when boot rebuilds the index.
pub fn remove_finished_cut(
    state_root: &Path,
    cut_path: &Path,
    activated_refs: &[&str],
) -> io::Result<bool> {
    let cuts = state_root.join("agent-data/cuts");
    if cut_path.parent() != Some(cuts.as_path()) {
        return Err(invalid("cut is not in the cuts directory"));
    }
    let _lock = write_lock(state_root)?;
    if !activated_refs.is_empty() {
        for entry in fs::read_dir(cuts)? {
            let path = entry?.path();
            if path == cut_path || path.extension().is_none_or(|ext| ext != "json") {
                continue;
            }
            let state: Value = read_json(&path)?.ok_or_else(|| invalid("cut state disappeared"))?;
            if waiting(&state)
                .iter()
                .any(|name| activated_refs.contains(name))
            {
                return Ok(false);
            }
            // Unlike a normal lookup, forgetting cannot use a malformed import to prove absence.
            if state.pointer("/intent/op").and_then(Value::as_str) == Some("import")
                || step(&state) == Some("imported")
            {
                named_sessions(&state)?;
            }
        }
    }
    unlink(cut_path)?;
    Ok(true)
}

fn scan_arrivals(state_root: &Path) -> io::Result<Arrivals> {
    scan_arrivals_with_read_dir(state_root, |path| fs::read_dir(path))
}

fn scan_arrivals_with_read_dir(
    state_root: &Path,
    read_dir: impl FnOnce(&Path) -> io::Result<fs::ReadDir>,
) -> io::Result<Arrivals> {
    let mut arrivals = Arrivals::default();
    let directory = state_root.join("agent-data/cuts");
    let entries = match read_dir(&directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(arrivals),
        Err(error) => return Err(error),
    };
    for entry in entries {
        let Some(entry) = listed_boot_entry(&directory, entry)? else {
            continue;
        };
        let path = entry.path();
        if path.extension().is_none_or(|extension| extension != "json") {
            continue;
        }
        let file = match fs::File::open(&path) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        // The timestamp and the state must come from the same file, even if a writer
        // replaces it or retention removes its directory entry during the read.
        let saved = file.metadata()?.modified()?;
        let state = serde_json::from_reader(io::BufReader::new(file)).map_err(invalid)?;
        let cut_id = path
            .file_stem()
            .and_then(|name| name.to_str())
            .ok_or_else(|| invalid("invalid cut path"))?;
        arrivals.add(cut_id, &state, saved);
    }
    Ok(arrivals)
}

#[cfg(test)]
mod tests;
