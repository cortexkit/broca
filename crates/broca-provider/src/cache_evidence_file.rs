//! Disposable files, one per session and kind, that spare a restarted broca some work; neither
//! session history nor recovery depends on them.

use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use broca_core::provider::{CacheEvidencePosition, CacheEvidenceSource};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::time::Instant;

use super::Previous;

const VERSION: &[u8] = b"broca-restart-cache\x01";
const MAX_BYTES: usize = 32 * 1024 * 1024;
const MAX_AGE: Duration = Duration::from_secs(7 * 24 * 60 * 60);

#[derive(Deserialize, Serialize)]
pub struct Header {
    pub lineage: String,
    pub incarnation: String,
    pub history_version: u64,
    pub stop_next_seq: u64,
    pub seq: u64,
    pub locator: String,
    pub request_body_sha256: [u8; 32],
}

impl Header {
    /// Validate the saved stop against the current tail without reading any sealed records.
    pub fn matches_stop(
        &self,
        lineage: &str,
        incarnation: &str,
        pos: CacheEvidencePosition,
    ) -> bool {
        self.lineage == lineage
            && self.incarnation == incarnation
            && self.history_version == pos.history_version
            && self.locator == format!("{}:{}", lineage, self.seq)
            && self.seq < self.stop_next_seq
            && self.stop_next_seq <= pos.next_seq
            && pos.tail_start <= self.stop_next_seq
            && pos.last_cut.is_none_or(|(seq, _)| seq < self.stop_next_seq)
    }
}

#[derive(Clone, Copy)]
pub enum Kind {
    Evidence,
    Shapes,
    /// What a view's check needs of a long sealed history (`broca_module`'s `summary_files`).
    SealedSummaries,
}

impl Kind {
    const ALL: [Self; 3] = [Self::Evidence, Self::Shapes, Self::SealedSummaries];

    /// How old a file may get before a start removes it, for a kind that is of no use later. A
    /// sealed summary stands for as long as its session does.
    fn max_age(self) -> Option<Duration> {
        match self {
            Self::Evidence | Self::Shapes => Some(MAX_AGE),
            Self::SealedSummaries => None,
        }
    }

    fn dir(self, root: &Path) -> PathBuf {
        root.join("restart-cache").join(match self {
            Self::Evidence => "evidence",
            Self::Shapes => "shapes",
            Self::SealedSummaries => "sealed-summaries",
        })
    }

    pub fn path(self, root: &Path, address: &str) -> PathBuf {
        self.dir(root).join(address)
    }

    pub fn remove(self, root: &Path, address: &str) {
        let path = self.path(root, address);
        if private_parents(&path).is_ok() {
            unlink(&path);
            unlink(&path.with_extension("pending"));
        }
    }
}

pub fn remove(root: &Path, address: &str) {
    for kind in Kind::ALL {
        kind.remove(root, address);
    }
}

fn private_parents(path: &Path) -> io::Result<()> {
    let parent = path
        .parent()
        .ok_or_else(|| io::Error::other("missing cache directory"))?;
    private_dir(
        parent
            .parent()
            .ok_or_else(|| io::Error::other("missing restart cache root"))?,
    )?;
    private_dir(parent)
}

fn private_dir(path: &Path) -> io::Result<()> {
    let metadata = std::fs::symlink_metadata(path)?;
    if !metadata.is_dir() || broca_owner_only::is_reparse(&metadata) {
        return Err(io::Error::other(
            "restart cache directory is not a plain directory",
        ));
    }
    broca_owner_only::validate(path)
}

fn unlink(path: &Path) {
    if let Err(error) = std::fs::remove_file(path) {
        if error.kind() != io::ErrorKind::NotFound {
            tracing::debug!(target: "provider", %error, "could not discard restart cache file");
        }
    }
}

/// Visit only addresses with cache files, not the full session inventory on every boot.
pub fn sweep(root: &Path, now: SystemTime, exists: impl Fn(&str) -> bool) -> io::Result<()> {
    match private_dir(&root.join("restart-cache")) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    }
    // An unreadable directory shouldn't keep the other kind from being swept.
    let results = Kind::ALL.map(|kind| sweep_dir(&kind.dir(root), now, kind.max_age(), &exists));
    results.into_iter().collect()
}

fn sweep_dir(
    dir: &Path,
    now: SystemTime,
    max_age: Option<Duration>,
    exists: &impl Fn(&str) -> bool,
) -> io::Result<()> {
    match private_dir(dir) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    }
    let entries = std::fs::read_dir(dir)?;
    for entry in entries {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            continue;
        }
        let stale = entry
            .metadata()?
            .modified()
            .ok()
            .and_then(|modified| now.duration_since(modified).ok())
            .is_some_and(|age| max_age.is_some_and(|max| age >= max));
        if stale || !entry.file_name().to_str().is_some_and(exists) {
            unlink(&entry.path());
        }
    }
    Ok(())
}

pub(super) fn take(source: &CacheEvidenceSource) -> Option<(String, Previous)> {
    let (header, previous) = take_file(&source.file)?;
    let pos = *source.position.lock().unwrap();
    if !header.matches_stop(&source.lineage, &source.incarnation, pos) {
        return None;
    }
    if let Some((seq, digest)) = pos.last_cut.filter(|(seq, _)| *seq >= pos.tail_start) {
        // The current tail may still hold the old cut. If so, verify the recorded digest too.
        if seq != header.seq || digest != header.request_body_sha256 {
            return None;
        }
    } else if header.seq >= pos.tail_start {
        return None;
    }
    Some((header.locator, previous))
}

pub fn take_file<T: DeserializeOwned>(path: &Path) -> Option<(Header, T)> {
    private_parents(path).ok()?;
    let result = read(path);
    unlink(path);
    result
}

/// What [`save`] wrote at `path`, header and payload, leaving the file; `None` when there is
/// none, or it isn't whole.
pub fn read_file<H: DeserializeOwned, T: DeserializeOwned>(path: &Path) -> Option<(H, T)> {
    private_parents(path).ok()?;
    read(path)
}

fn read<H: DeserializeOwned, T: DeserializeOwned>(path: &Path) -> Option<(H, T)> {
    let metadata = std::fs::symlink_metadata(path).ok()?;
    if !metadata.is_file()
        || broca_owner_only::is_reparse(&metadata)
        || metadata.len() > MAX_BYTES as u64
    {
        return None;
    }
    let file = broca_owner_only::OpenOptions::new()
        .read(true)
        .open(path)
        .ok()?;
    let mut bytes = Vec::with_capacity(metadata.len() as usize);
    file.take(MAX_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .ok()?;
    let payload = bytes.strip_prefix(VERSION)?;
    let (check, json) = payload.split_at_checked(32)?;
    if bytes.len() > MAX_BYTES || *check != Sha256::digest(json)[..] {
        return None;
    }
    serde_json::from_slice(json).ok()
}

pub fn save<H: Serialize, T: Serialize>(
    path: &Path,
    header: &H,
    payload: &T,
    deadline: Instant,
    publish: impl FnOnce(&Path) -> io::Result<()>,
) -> io::Result<()> {
    if Instant::now() >= deadline {
        return Ok(());
    }
    let json = serde_json::to_vec(&(header, payload))?;
    if json.len() > MAX_BYTES - VERSION.len() - 32 || Instant::now() >= deadline {
        return Ok(());
    }
    let parent = path.parent().expect("cache file has a directory");
    let cache = parent.parent().expect("cache directory has a root");
    broca_owner_only::create_dir_all(cache)?;
    private_dir(cache)?;
    broca_owner_only::create_dir_all(parent)?;
    private_dir(parent)?;
    let temporary = path.with_extension("pending");
    let mut file = broca_owner_only::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temporary)?;
    let result = (|| {
        file.write_all(VERSION)?;
        file.write_all(&Sha256::digest(&json))?;
        file.write_all(&json)?;
        drop(file);
        if Instant::now() < deadline {
            publish(&temporary)?;
        }
        Ok(())
    })();
    unlink(&temporary);
    result
}
