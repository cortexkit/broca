//! Content-free retention markers, outside the heads, logs and objects deletion removes.
//!
//! A marker is published under the session lease before its content is deleted. It remains
//! after the address is reused, both to answer reads of deleted runs and to prevent tag reuse.

use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

use broca_owner_only::OpenOptions;

use crate::backend::{sync_dir, SessionAddr};
use crate::codec::{hex, Id128, Message as _};
use crate::head::SessionTriple;
use crate::keys::{Cipher, DeploymentKey};

mod forget;
pub use forget::{forget_candidates, ForgetMarkers};
mod forgotten;
pub use forgotten::{forgotten, raise_forgotten};

const FORMAT: u32 = 1;
// Bound decoding and allocation even when the stored file is damaged. Exceeding either limit
// refuses deletion rather than losing the ability to recognize an expired run.
pub const MAX_RUNS: usize = 1_048_576;
const MAX_BYTES: u64 = 64 * 1024 * 1024;

crate::message! {
    /// Version 1 of a deleted session's content-free expiry marker.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct Marker {
        1 req format: u32,
        2 req triple: SessionTriple,
        3 req expired_at_ms: u64,
        4 req seq: u64,
        5 req next_tag: u64,
        6 req next_notice_seq: u64,
        7 rep runs: String,
        /// The deleted session's served-history counter, so a session created later at the same
        /// address starts past it: a reader that kept the old history's version must not mistake
        /// the new history for it. Absent on markers written before it was kept; an older build
        /// skips it.
        8 opt history_version: u64,
        /// True when a storage policy or its owner's release deleted the session (llm-runner
        /// `session_retention`): its head and reads then refuse `unknown_session` rather than
        /// read `expired`, and its runs are no longer known. Absent on markers of sessions the
        /// older retention seconds deleted, and on every marker written before it was kept; an
        /// older build skips it and reads such a session as expired.
        9 opt policy_deleted: bool,
        /// When the session was deleted, which can be long after `expired_at_ms`: a computer that
        /// was off, or spend that wasn't exported yet, delays it. Its name is kept for 30 days
        /// from here. Absent on markers written before it was kept, whose `expired_at_ms` counts.
        10 opt deleted_at_ms: u64,
    }
}

impl Marker {
    /// The served-history counter a session created after this deletion starts at: one past
    /// the deleted session's. A marker that doesn't keep that counter uses its own sequence
    /// instead, which is one past it whenever every session at the address was created this way.
    pub fn next_history_version(&self) -> u64 {
        self.history_version
            .map_or(self.seq, |version| version.saturating_add(1))
    }
}

#[derive(Debug)]
pub enum Error {
    Io(io::Error),
    KeyUnavailable,
    Damaged(String),
    TooLarge,
}

impl From<io::Error> for Error {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

fn folder(root: &Path, addr: &SessionAddr) -> Result<PathBuf, Error> {
    if addr.0.is_empty() || !addr.0.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(Error::Damaged("expiry address is not hex".into()));
    }
    Ok(root.join("expired").join(&addr.0))
}

/// A completed marker for this exact session means deletion has begun, even when its head
/// still exists. Checking the marker's name does not require the key for its contents.
pub fn has_marker(root: &Path, addr: &SessionAddr, session_id: &Id128) -> Result<bool, Error> {
    match std::fs::symlink_metadata(folder(root, addr)?.join(hex(&session_id.0))) {
        Ok(meta) if meta.is_file() && !broca_owner_only::is_reparse(&meta) => Ok(true),
        Ok(_) => Err(Error::Damaged("expiry marker is not a regular file".into())),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

fn aad(addr: &SessionAddr, name: &str, prefix: &[u8]) -> Vec<u8> {
    let mut out = format!("broca-expired-v1/{}/{name}", addr.0).into_bytes();
    out.extend_from_slice(prefix);
    out
}

/// Reads every completed marker at the address, checking its mode, identity and filename.
/// A missing deployment key is never treated as an absent marker.
pub fn read(
    root: &Path,
    addr: &SessionAddr,
    triple: &SessionTriple,
    deployment: &DeploymentKey,
) -> Result<Vec<Marker>, Error> {
    read_markers(root, addr, Some(triple), deployment)
}

/// Reads completed markers at an address whose head no longer supplies an identity. All
/// markers must agree on the identity; the caller must check that it maps to `addr`.
pub fn read_at_address(
    root: &Path,
    addr: &SessionAddr,
    deployment: &DeploymentKey,
) -> Result<Vec<Marker>, Error> {
    read_markers(root, addr, None, deployment)
}

fn read_markers(
    root: &Path,
    addr: &SessionAddr,
    triple: Option<&SessionTriple>,
    deployment: &DeploymentKey,
) -> Result<Vec<Marker>, Error> {
    let entries = match std::fs::read_dir(folder(root, addr)?) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };
    let mut markers = Vec::<Marker>::new();
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        let name = name
            .to_str()
            .ok_or_else(|| Error::Damaged("expiry name".into()))?;
        if name.starts_with('.') {
            continue;
        }
        if name.len() != 32 || !name.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
            return Err(Error::Damaged("expiry name is not a session id".into()));
        }
        let (marker, _) = read_marker(&entry.path(), addr, name, deployment)?;
        let expected = triple.or_else(|| markers.first().map(|first| &first.triple));
        if expected.is_some_and(|expected| &marker.triple != expected) {
            return Err(Error::Damaged("expiry session identity".into()));
        }
        markers.push(marker);
    }
    Ok(markers)
}

fn read_marker(
    path: &Path,
    addr: &SessionAddr,
    name: &str,
    deployment: &DeploymentKey,
) -> Result<(Marker, Cipher), Error> {
    let mut bytes = Vec::new();
    std::fs::File::open(path)?
        .take(MAX_BYTES + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX_BYTES {
        return Err(Error::TooLarge);
    }
    let prefix = bytes
        .get(..3)
        .ok_or_else(|| Error::Damaged("expiry prefix".into()))?;
    let cipher = match prefix[0] {
        0 => Cipher::None,
        1 => Cipher::XChaCha20Poly1305,
        _ => return Err(Error::Damaged("expiry cipher".into())),
    };
    let id = u16::from_le_bytes([prefix[1], prefix[2]]);
    let key = deployment
        .expiry_key_for(cipher, id)
        .ok_or(Error::KeyUnavailable)?;
    let body = key
        .open_unit(&aad(addr, name, prefix), &bytes[3..])
        .ok_or_else(|| Error::Damaged("expiry authentication".into()))?;
    let mut runs = 0;
    for field in crate::codec::Fields::new(&body, "expiry marker") {
        let field = field.map_err(|error| Error::Damaged(format!("{error:?}")))?;
        if field.number == 7 {
            runs += 1;
            if runs > MAX_RUNS {
                return Err(Error::TooLarge);
            }
        }
    }
    let marker = Marker::decode(&body).map_err(|error| Error::Damaged(format!("{error:?}")))?;
    if marker.format != FORMAT {
        return Err(Error::Damaged("expiry version".into()));
    }
    if marker.runs.len() > MAX_RUNS {
        return Err(Error::TooLarge);
    }
    Ok((marker, cipher))
}

/// Writes and syncs a marker before its session is deleted. The caller holds the lease.
/// Repeating a deletion that was cut short keeps what its marker says and only moves the time of
/// the deletion to this one.
pub fn write(
    root: &Path,
    addr: &SessionAddr,
    session_id: &Id128,
    mut marker: Marker,
    cipher: Cipher,
    deployment: &DeploymentKey,
) -> Result<(), Error> {
    let previous = read(root, addr, &marker.triple, deployment)?;
    let dir = folder(root, addr)?;
    let name = hex(&session_id.0);
    marker.format = FORMAT;
    let path = dir.join(&name);
    if path.try_exists()? {
        return deleted_at(root, addr, session_id, marker.deleted_at_ms, deployment);
    }
    marker.seq = previous
        .iter()
        .map(|marker| marker.seq)
        .max()
        .unwrap_or(0)
        .max(forgotten(root)?.unwrap_or(0))
        .checked_add(1)
        .ok_or(Error::TooLarge)?;
    marker.next_tag = marker
        .next_tag
        .max(previous.iter().map(|m| m.next_tag).max().unwrap_or(1));
    marker.next_notice_seq = marker.next_notice_seq.max(
        previous
            .iter()
            .map(|m| m.next_notice_seq)
            .max()
            .unwrap_or(1),
    );
    store(root, addr, &name, &marker, cipher, deployment)
}

/// Moves the time of a deletion on to `deleted_at_ms`, when a crash cut it short before and only
/// now it is finished. Nothing when the session has no marker. The caller holds the lease.
pub fn deleted_at(
    root: &Path,
    addr: &SessionAddr,
    session_id: &Id128,
    deleted_at_ms: Option<u64>,
    deployment: &DeploymentKey,
) -> Result<(), Error> {
    let name = hex(&session_id.0);
    let path = folder(root, addr)?.join(&name);
    if !path.try_exists()? {
        return Ok(());
    }
    let (mut marker, cipher) = read_marker(&path, addr, &name, deployment)?;
    if marker.deleted_at_ms >= deleted_at_ms {
        return Ok(());
    }
    marker.deleted_at_ms = deleted_at_ms;
    store(root, addr, &name, &marker, cipher, deployment)
}

fn store(
    root: &Path,
    addr: &SessionAddr,
    name: &str,
    marker: &Marker,
    cipher: Cipher,
    deployment: &DeploymentKey,
) -> Result<(), Error> {
    if marker.runs.len() > MAX_RUNS {
        return Err(Error::TooLarge);
    }
    let body = marker.encode();
    if body.len() as u64 > MAX_BYTES - 64 {
        return Err(Error::TooLarge);
    }
    let (key_id, key) = deployment.expiry_key(cipher).ok_or(Error::KeyUnavailable)?;
    let mut bytes = vec![u8::from(cipher != Cipher::None)];
    bytes.extend_from_slice(&key_id.to_le_bytes());
    let sealed = key.seal_unit(&aad(addr, name, &bytes), &body);
    bytes.extend_from_slice(&sealed);
    let dir = folder(root, addr)?;
    broca_owner_only::create_dir_all(&dir)?;
    // Sync each newly introduced parent as well as the marker's own directory.
    sync_dir(root)?;
    sync_dir(&root.join("expired"))?;
    let temp = dir.join(format!(".{name}.tmp"));
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&temp)?;
    file.write_all(&bytes)?;
    crate::durable::sync(&file)?;
    drop(file);
    std::fs::rename(temp, dir.join(name))?;
    sync_dir(&dir)?;
    Ok(())
}

#[cfg(test)]
mod tests;
