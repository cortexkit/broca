use super::*;
use crate::backend::MemoryBackend;
use crate::codec::Id128;
use broca_records::floor::{
    self, FEATURE_FLOOR_FILENAME, KNOWN_FEATURES, WRITTEN_RECORD_FIELDS_FEATURES,
};
use std::io::Write as _;

impl Export {
    /// Opens the entire graph in memory before staging. In particular an authenticated head
    /// cannot be used to smuggle unrelated files into the receiver's class root.
    pub async fn validate(
        &self,
        addr: &SessionAddr,
        deployment: &DeploymentKey,
    ) -> Result<(), Error> {
        self.validate_with_setup(addr, deployment, &BTreeMap::new())
            .await
    }

    /// As [`Export::validate`], reading each setup file named in `setup` from the bytes given
    /// there instead of the export's own. A setup part can be stored under the same name with
    /// different valid ciphertext; this proves such a copy holds the same part, authenticated
    /// under that name, as the export's copy does. Only setup files of this export may be named.
    pub async fn validate_with_setup(
        &self,
        addr: &SessionAddr,
        deployment: &DeploymentKey,
        setup: &BTreeMap<String, Vec<u8>>,
    ) -> Result<(), Error> {
        if setup
            .keys()
            .any(|path| !is_setup(path) || !self.files.contains_key(path))
        {
            return Err(invalid("replacement is not a setup file of the export"));
        }
        let memory = self.memory_with_setup(addr, deployment, setup).await?;
        let (_, version) = self.head(addr, deployment)?;
        let head_path = format!("heads/{}/head", addr.0);
        let stored = &self.files[&head_path];
        let (mut reached, finding) = super::super::restore::reachable(
            &memory,
            addr,
            deployment,
            &stored[8..],
            version,
            None,
        )
        .await
        .map_err(restore_failure)?;
        if let Some(finding) = finding {
            return Err(invalid(finding));
        }
        reached.insert(head_path, stored.clone());
        reached.insert(format!("heads/{}/v/{version}", addr.0), stored.clone());
        let expected = |path: &String| setup.get(path).or_else(|| self.files.get(path));
        if reached.len() != self.files.len()
            || reached
                .iter()
                .any(|(path, bytes)| expected(path) != Some(bytes))
        {
            return Err(invalid("export has unreachable files"));
        }
        Ok(())
    }

    pub async fn memory(
        &self,
        addr: &SessionAddr,
        deployment: &DeploymentKey,
    ) -> Result<MemoryBackend, Error> {
        self.memory_with_setup(addr, deployment, &BTreeMap::new())
            .await
    }

    async fn memory_with_setup(
        &self,
        addr: &SessionAddr,
        deployment: &DeploymentKey,
        setup: &BTreeMap<String, Vec<u8>>,
    ) -> Result<MemoryBackend, Error> {
        self.check(addr, deployment)?;
        let memory = MemoryBackend::default();
        let (_, version) = self.head(addr, deployment)?;
        let head_path = format!("heads/{}/head", addr.0);
        let stored = &self.files[&head_path];
        memory.write_head(addr, &stored[8..], None, version).await?;
        for (path, bytes) in &self.files {
            if let Some(log) = path.strip_prefix(&format!("logs/{}/", addr.0)) {
                let id = parse_id(log)?;
                memory.set_log(addr, &id, bytes.clone());
            } else if let Some(name) = path.strip_prefix(&format!("objects/{}/", addr.0)) {
                memory.set_object(addr, name, bytes.clone());
            } else if let Some(name) = path.strip_prefix("setup/") {
                memory.set_setup(name, setup.get(path).unwrap_or(bytes).clone());
            } else if let Some(name) = path.strip_prefix("setup-plain/") {
                memory.set_setup(
                    &format!("plain/{name}"),
                    setup.get(path).unwrap_or(bytes).clone(),
                );
            }
        }
        Ok(memory)
    }

    /// Writes only authenticated stored bytes, under owner-only directories. The caller keeps
    /// this folder private to its cut and holds the session lease until activation or abort.
    pub async fn stage(
        &self,
        root: &Path,
        addr: &SessionAddr,
        deployment: &DeploymentKey,
    ) -> Result<(), Error> {
        self.validate(addr, deployment).await?;
        for (path, bytes) in &self.files {
            publish(root, path, bytes)?;
        }
        let staged = LocalBackend::new(root);
        if let Some(finding) = super::super::restore::check_staged(&staged, addr, deployment)
            .await
            .map_err(restore_failure)?
        {
            return Err(invalid(finding));
        }
        Ok(())
    }

    /// Publishes setup first, then session data, and the authoritative head last. Repeating
    /// after a crash accepts an already-renamed file only when its bytes match the cut.
    pub fn activate(
        &self,
        staged: &Path,
        root: &Path,
        addr: &SessionAddr,
        deployment: &DeploymentKey,
        state_root: &Path,
    ) -> Result<(), Error> {
        self.activate_with_features(staged, root, addr, deployment, state_root, KNOWN_FEATURES)
    }

    pub(in crate::session) fn activate_with_features(
        &self,
        staged: &Path,
        root: &Path,
        addr: &SessionAddr,
        deployment: &DeploymentKey,
        state_root: &Path,
        supported: &[&str],
    ) -> Result<(), Error> {
        let (incoming, _) = self.head(addr, deployment)?;
        let mut features: Vec<_> = incoming.features.iter().map(String::as_str).collect();
        for feature in &features {
            if !supported.contains(feature) {
                return Err(invalid(format!(
                    "unsupported reader feature in store format: {feature}"
                )));
            }
        }
        // A move can be the receiver's first session. A sender's head need not name the
        // record fields its state root's floor already covers.
        features.extend_from_slice(WRITTEN_RECORD_FIELDS_FEATURES);
        floor::raise_floor(&state_root.join(FEATURE_FLOOR_FILENAME), &features)?;
        let head = format!("heads/{}/head", addr.0);
        let paths = self
            .files
            .keys()
            .filter(|path| path.starts_with("setup/") || path.starts_with("setup-plain/"))
            .chain(self.files.keys().filter(|path| {
                !path.starts_with("setup/") && !path.starts_with("setup-plain/") && **path != head
            }))
            .chain(std::iter::once(&head));
        for path in paths {
            let bytes = &self.files[path];
            let destination = checked_path(root, path)?;
            let source = checked_path(staged, path)?;
            let setup = path.starts_with("setup/") || path.starts_with("setup-plain/");
            if setup && destination.exists() {
                continue;
            }
            activation_step(state_root)?;
            match std::fs::read(&source) {
                Ok(actual) if actual == *bytes => {
                    let parent = destination.parent().unwrap();
                    create_dirs(parent)?;
                    std::fs::rename(&source, &destination)?;
                    #[cfg(any(test, feature = "fs-override"))]
                    if path == &head {
                        stops::before_head_sync(state_root)?;
                    }
                    sync(parent)?;
                    sync(source.parent().unwrap())?;
                }
                Ok(_) => return Err(invalid(format!("staged file changed: {path}"))),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    if std::fs::read(&destination)? != *bytes {
                        return Err(invalid(format!("activated file changed: {path}")));
                    }
                    sync(destination.parent().unwrap())?;
                }
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }
}

/// Called before each durable step of an activation, and of what a move does with a part where it
/// leaves. It does nothing, except in a test that ends the operation there (see `stops`), which
/// leaves on disk what a crash would.
pub fn activation_step(state_root: &Path) -> std::io::Result<()> {
    #[cfg(any(test, feature = "fs-override"))]
    stops::reached(state_root)?;
    #[cfg(not(any(test, feature = "fs-override")))]
    let _ = state_root;
    Ok(())
}

/// Ends such an operation before a chosen step, for tests of what a crash there leaves behind.
#[cfg(any(test, feature = "fs-override"))]
pub mod stops {
    use std::collections::{BTreeMap, BTreeSet};
    use std::path::{Path, PathBuf};
    use std::sync::Mutex;

    /// By state root, since other tests may run in the same process.
    static LEFT: Mutex<BTreeMap<PathBuf, usize>> = Mutex::new(BTreeMap::new());
    static HEAD_SYNC: Mutex<BTreeSet<PathBuf>> = Mutex::new(BTreeSet::new());

    /// Fails the next activation after its head rename, at the destination directory sync.
    pub fn fail_next_head_sync(state_root: &Path) {
        HEAD_SYNC.lock().unwrap().insert(state_root.to_path_buf());
    }

    pub(super) fn before_head_sync(state_root: &Path) -> std::io::Result<()> {
        if HEAD_SYNC.lock().unwrap().remove(state_root) {
            return Err(std::io::Error::other(
                "the activated head directory sync failed",
            ));
        }
        Ok(())
    }

    /// Lets `steps` more steps of the operations under `state_root` happen and fails every one
    /// after them; with `None`, all of them happen again.
    pub fn after(state_root: &Path, steps: Option<usize>) {
        let mut left = LEFT.lock().unwrap();
        match steps {
            Some(steps) => left.insert(state_root.to_path_buf(), steps),
            None => left.remove(state_root),
        };
    }

    pub(super) fn reached(state_root: &Path) -> std::io::Result<()> {
        match LEFT.lock().unwrap().get_mut(state_root) {
            Some(0) => Err(std::io::Error::other(
                "the activation was stopped by a test",
            )),
            Some(left) => {
                *left -= 1;
                Ok(())
            }
            None => Ok(()),
        }
    }
}

/// What [`Export::check_staged`] found before an activation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StagedFiles {
    /// Activation would publish exactly this export's bytes, once every setup copy in
    /// [`StagedCheck::other_setup`] is proved to hold the same part.
    Ready,
    /// A staged file is missing, differs from the export or is not a plain file, so activation
    /// would install something other than the cut that was imported.
    Damaged,
    /// Something other than a plain file stands where activation publishes a file, or a setup
    /// copy already there can't hold the export's part, so staging can't repair it.
    DestinationInvalid,
}

/// The outcome of [`Export::check_staged`].
#[derive(Debug)]
pub struct StagedCheck {
    pub found: StagedFiles,
    /// Setup files the destination already holds under the export's names, with the same length
    /// but other bytes than the export's, by path. Activation keeps such a copy instead of the
    /// staged one, so it is sound only if the copy is another valid encryption of the same
    /// part: prove that with [`Export::validate_with_setup`] before activating.
    pub other_setup: BTreeMap<String, Vec<u8>>,
}

/// How much of one file a staged-file check holds in memory at a time.
const CHECK_CHUNK: usize = 64 * 1024;

fn is_setup(path: &str) -> bool {
    path.starts_with("setup/") || path.starts_with("setup-plain/")
}

impl Export {
    /// Checks, without writing anything, that [`Export::activate`] would publish exactly this
    /// export's bytes from `staged` into `root`. Every staged file must be a plain file holding
    /// the export's bytes, setup included, even where `root` already holds a copy. Every place
    /// in `root` a file goes must be free or hold a plain file. With `resuming`, an activation
    /// that may already have renamed some files is being finished: a file gone from staging is
    /// accepted only when `root` holds exactly the export's bytes for it, or for setup another
    /// copy listed in [`StagedCheck::other_setup`]. Files are compared in bounded chunks; only
    /// such a setup copy, no longer than the export's own, is read whole. An I/O failure other
    /// than a missing file is an error, not a finding, so the caller can retry it.
    pub fn check_staged(
        &self,
        staged: &Path,
        root: &Path,
        resuming: bool,
    ) -> Result<StagedCheck, Error> {
        let mut buffer = vec![0; CHECK_CHUNK];
        let mut check = StagedCheck {
            found: StagedFiles::Ready,
            other_setup: BTreeMap::new(),
        };
        for (path, bytes) in &self.files {
            let (destination, at_destination) = leaf(root, path)?;
            if at_destination == Leaf::Invalid {
                check.found = StagedFiles::DestinationInvalid;
                return Ok(check);
            }
            if check.found == StagedFiles::Damaged {
                // Only a destination's shape can still change the finding.
                continue;
            }
            let (source, at_source) = leaf(staged, path)?;
            let staged_held = match at_source {
                Leaf::File(len) => {
                    len == bytes.len() as u64 && same_bytes(&source, bytes, &mut buffer)?
                }
                Leaf::Missing | Leaf::Invalid => false,
            };
            if !staged_held && !(resuming && at_source == Leaf::Missing) {
                check.found = StagedFiles::Damaged;
                continue;
            }
            let Leaf::File(len) = at_destination else {
                if !staged_held {
                    // Resuming, and the file is neither staged nor published.
                    check.found = StagedFiles::Damaged;
                }
                continue;
            };
            // A published file is kept as it is when it is setup, or when staging no longer
            // has it; otherwise the staged copy replaces it.
            if !is_setup(path) && staged_held {
                continue;
            }
            if len == bytes.len() as u64 && same_bytes(&destination, bytes, &mut buffer)? {
                continue;
            }
            if !is_setup(path) {
                check.found = StagedFiles::Damaged;
            } else if len == bytes.len() as u64 {
                check
                    .other_setup
                    .insert(path.clone(), std::fs::read(&destination)?);
            } else {
                check.found = StagedFiles::DestinationInvalid;
                return Ok(check);
            }
        }
        if check.found != StagedFiles::Ready {
            check.other_setup.clear();
        }
        Ok(check)
    }
}

/// What stands at one of an export's paths under a root.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Leaf {
    Missing,
    /// A plain file of this length.
    File(u64),
    /// A symlink, a directory or another non-file at the path, or a non-directory where one of
    /// its folders belongs.
    Invalid,
}

/// The path of `path` under `root` and what stands there, decided from file metadata alone,
/// before anything is opened: a directory can't always be opened, so opening it would report a
/// passing failure instead of a wrong shape. Symlinks are refused as [`checked_path`] refuses
/// them before every rename.
fn leaf(root: &Path, path: &str) -> Result<(std::path::PathBuf, Leaf), Error> {
    let full = match checked_path(root, path) {
        Ok(full) => full,
        Err(Error::Invalid(_)) => return Ok((root.join(path), Leaf::Invalid)),
        Err(error) => {
            let full = root.join(path);
            return if blocked(root, &full)? {
                Ok((full, Leaf::Invalid))
            } else {
                Err(error)
            };
        }
    };
    let leaf = match full.symlink_metadata() {
        Ok(metadata) if metadata.is_file() => Leaf::File(metadata.len()),
        Ok(_) => Leaf::Invalid,
        Err(error) => {
            if blocked(root, &full)? {
                Leaf::Invalid
            } else if error.kind() == std::io::ErrorKind::NotFound {
                Leaf::Missing
            } else {
                return Err(error.into());
            }
        }
    };
    Ok((full, leaf))
}

/// Whether something other than a directory stands where one of the folders above `full`, up to
/// and including `root`, belongs. That is a wrong shape, never a passing failure.
fn blocked(root: &Path, full: &Path) -> Result<bool, Error> {
    let mut failed = None;
    for folder in full.ancestors().skip(1) {
        match folder.symlink_metadata() {
            Ok(metadata) => return Ok(!metadata.is_dir()),
            // A folder below a file can't be looked at; the walk goes on up to the file.
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                failed.get_or_insert(error);
            }
            Err(_) => {}
        }
        if folder == root {
            break;
        }
    }
    match failed {
        Some(error) => Err(error.into()),
        None => Ok(false),
    }
}

/// Whether the plain file at `path` holds exactly `expected`, read in `buffer`-sized chunks.
fn same_bytes(path: &Path, expected: &[u8], buffer: &mut [u8]) -> Result<bool, Error> {
    use std::io::Read as _;
    let mut file = std::fs::File::open(path)?;
    let mut rest = expected;
    loop {
        let read = file.read(buffer)?;
        if read == 0 {
            return Ok(rest.is_empty());
        }
        if read > rest.len() || buffer[..read] != rest[..read] {
            return Ok(false);
        }
        rest = &rest[read..];
    }
}

pub(super) fn parse_id(value: &str) -> Result<Id128, Error> {
    if value.len() != 32 {
        return Err(invalid("log id length"));
    }
    let mut bytes = [0; 16];
    for (i, byte) in bytes.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&value[i * 2..i * 2 + 2], 16).map_err(invalid)?;
    }
    Ok(Id128(bytes))
}

fn checked_path(root: &Path, path: &str) -> Result<std::path::PathBuf, Error> {
    let mut full = root.to_path_buf();
    // Check existing ancestors as well as leaves; create_dir_all follows links otherwise.
    if root
        .symlink_metadata()
        .is_ok_and(|metadata| metadata.is_symlink())
    {
        return Err(invalid("staging root is a symlink"));
    }
    for component in path.split('/') {
        full.push(component);
        match full.symlink_metadata() {
            Ok(metadata) if metadata.is_symlink() => return Err(invalid("move path is a symlink")),
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(full)
}

pub(super) fn sync(path: &Path) -> Result<(), Error> {
    #[cfg(unix)]
    crate::durable::sync(&std::fs::File::open(path)?)?;
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

pub(super) fn create_dirs(path: &Path) -> Result<(), Error> {
    let mut directories = Vec::new();
    let mut at = Some(path);
    while let Some(path) = at {
        directories.push(path);
        if path.exists() {
            break;
        }
        at = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty());
    }
    broca_owner_only::create_dir_all(path)?;
    for directory in directories {
        sync(directory)?;
    }
    Ok(())
}

fn publish(root: &Path, path: &str, bytes: &[u8]) -> Result<(), Error> {
    let path = checked_path(root, path)?;
    let parent = path.parent().unwrap();
    create_dirs(parent)?;
    let temp = path.with_file_name(format!(".move-{}", hex(&crate::keys::random_id().0)));
    let mut file = broca_owner_only::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temp)?;
    file.write_all(bytes)?;
    crate::durable::sync(&file)?;
    drop(file);
    std::fs::rename(&temp, &path)?;
    sync(parent)?;
    Ok(())
}

pub fn save_stream(state_root: &Path, addr: &SessionAddr, bytes: &[u8]) -> Result<(), Error> {
    publish(
        state_root,
        &format!("session-store-moves/streams/{}", addr.0),
        bytes,
    )
}

/// Fences the live source while preserving the immutable head version exported by the cut.
pub async fn freeze(
    store: &LocalBackend,
    addr: &SessionAddr,
    version: Version,
    cut_id: &str,
    deployment: &DeploymentKey,
) -> Result<(), Error> {
    let (bytes, at) = store
        .read_head(addr)
        .await?
        .ok_or_else(|| invalid("source head missing"))?;
    let (mut head, key) = head::open(&bytes, deployment).map_err(invalid)?;
    match &head.residence {
        Residence::Moving(held) if held == cut_id => return Ok(()),
        Residence::Local(()) if at == version => {}
        _ => return Err(invalid("source head is not the pinned local head")),
    }
    head.residence = Residence::Moving(cut_id.into());
    store
        .write_head(addr, &head::seal(&head, &key), Some(at), at + 1)
        .await?;
    Ok(())
}

pub async fn release(
    store: &LocalBackend,
    addr: &SessionAddr,
    cut_id: &str,
    holder: &str,
    holder_box: Option<&str>,
    deployment: &DeploymentKey,
) -> Result<(), Error> {
    release_to(
        store,
        addr,
        cut_id,
        Residence::Moved(MoveResidence {
            cut_id: cut_id.into(),
            holder: holder.into(),
            holder_box: holder_box.map(str::to_owned),
        }),
        deployment,
    )
    .await
}

pub async fn release_to_archive(
    store: &LocalBackend,
    addr: &SessionAddr,
    cut_id: &str,
    archive: &str,
    deployment: &DeploymentKey,
) -> Result<(), Error> {
    release_to(
        store,
        addr,
        cut_id,
        Residence::Archived(head::ArchiveResidence {
            archive: archive.into(),
            cut_id: cut_id.into(),
        }),
        deployment,
    )
    .await
}

async fn release_to(
    store: &LocalBackend,
    addr: &SessionAddr,
    cut_id: &str,
    residence: Residence,
    deployment: &DeploymentKey,
) -> Result<(), Error> {
    let (bytes, at) = store
        .read_head(addr)
        .await?
        .ok_or_else(|| invalid("source head missing"))?;
    let (mut head, key) = head::open(&bytes, deployment).map_err(invalid)?;
    match &head.residence {
        existing if *existing == residence => return Ok(()),
        Residence::Moving(held) if held == cut_id => {}
        _ => return Err(invalid("release does not own the freeze")),
    }
    head.residence = residence;
    store
        .write_head(addr, &head::seal(&head, &key), Some(at), at + 1)
        .await?;
    Ok(())
}

pub async fn abort(
    store: &LocalBackend,
    addr: &SessionAddr,
    cut_id: &str,
    deployment: &DeploymentKey,
) -> Result<(), Error> {
    let Some((bytes, at)) = store.read_head(addr).await? else {
        return Ok(());
    };
    let (mut head, key) = head::open(&bytes, deployment).map_err(invalid)?;
    if matches!(&head.residence, Residence::Moving(held) if held == cut_id) {
        head.residence = Residence::Local(());
        store
            .write_head(addr, &head::seal(&head, &key), Some(at), at + 1)
            .await?;
    }
    Ok(())
}
