//! Disposable diagnostics; neither session history nor recovery depends on these files.

use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use broca_core::provider::CacheEvidenceSource;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::time::Instant;

use super::Previous;

const VERSION: &[u8] = b"broca-cache-evidence\x01";
const MAX_BYTES: usize = 32 * 1024 * 1024;
const MAX_AGE: Duration = Duration::from_secs(7 * 24 * 60 * 60);

#[derive(Deserialize, Serialize)]
pub(super) struct Header {
    pub lineage: String,
    pub incarnation: String,
    pub history_version: u64,
    pub stop_next_seq: u64,
    pub seq: u64,
    pub locator: String,
    pub request_body_sha256: [u8; 32],
}

pub fn path(state_root: &Path, address: &str) -> PathBuf {
    state_root.join("cache-evidence").join(address)
}

pub fn remove(state_root: &Path, address: &str) {
    let path = path(state_root, address);
    if private_dir(path.parent().expect("cache file has a directory")).is_ok() {
        unlink(&path);
    }
}

fn private_dir(path: &Path) -> io::Result<()> {
    let metadata = std::fs::symlink_metadata(path)?;
    if !metadata.is_dir() || broca_owner_only::is_reparse(&metadata) {
        return Err(io::Error::other(
            "cache evidence directory is not a plain directory",
        ));
    }
    broca_owner_only::validate(path)
}

fn unlink(path: &Path) {
    if let Err(error) = std::fs::remove_file(path) {
        if error.kind() != io::ErrorKind::NotFound {
            tracing::debug!(target: "provider", %error, "could not discard cache evidence");
        }
    }
}

/// Visit only addresses with cache files, not the full session inventory on every boot.
pub fn sweep(root: &Path, now: SystemTime, exists: impl Fn(&str) -> bool) -> io::Result<()> {
    let dir = root.join("cache-evidence");
    match private_dir(&dir) {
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
            .is_some_and(|age| age >= MAX_AGE);
        if stale || !entry.file_name().to_str().is_some_and(&exists) {
            unlink(&entry.path());
        }
    }
    Ok(())
}

pub(super) fn take(source: &CacheEvidenceSource) -> Option<(String, Previous)> {
    private_dir(source.file.parent()?).ok()?;
    let result = read(source);
    unlink(&source.file);
    result
}

fn read(source: &CacheEvidenceSource) -> Option<(String, Previous)> {
    let metadata = std::fs::symlink_metadata(&source.file).ok()?;
    if !metadata.is_file()
        || broca_owner_only::is_reparse(&metadata)
        || metadata.len() > MAX_BYTES as u64
    {
        return None;
    }
    let file = broca_owner_only::OpenOptions::new()
        .read(true)
        .open(&source.file)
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
    let (header, previous): (Header, Previous) = serde_json::from_slice(json).ok()?;
    let pos = *source.position.lock().unwrap();
    if header.lineage != source.lineage
        || header.incarnation != source.incarnation
        || header.history_version != pos.history_version
        || header.locator != format!("{}:{}", source.lineage, header.seq)
        || header.seq >= header.stop_next_seq
        || header.stop_next_seq > pos.next_seq
        || pos.tail_start > header.stop_next_seq
    {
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

pub(super) fn save(
    path: &Path,
    header: &Header,
    previous: &Previous,
    deadline: Instant,
    publish: impl FnOnce(&Path) -> io::Result<()>,
) -> io::Result<()> {
    let json = serde_json::to_vec(&(header, previous))?;
    if json.len() > MAX_BYTES - VERSION.len() - 32 || Instant::now() >= deadline {
        return Ok(());
    }
    let parent = path.parent().expect("cache file has a directory");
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
