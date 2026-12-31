//! Byte-preserving exports of a pinned session. A move holds the session lease; no writer,
//! collector or restore may change the graph until the move releases or aborts its fence.

use std::{collections::BTreeMap, path::Path};

use sha2::{Digest as _, Sha256};

use crate::{
    backend::{BackendError, LocalBackend, SessionAddr, SessionBackend, Version},
    codec::{hex, Id128, Message as _},
    head::{self, Head, MoveResidence, Residence, SessionTriple},
    keys::{Cipher, DataKey, DeploymentKey},
};

pub const FORMAT: &str = "broca-store-export/1";
const MAGIC: &[u8] = b"broca-store-export/1\0";
pub const STREAM: &[u8] = b"broca-store-export/1\n";

crate::message! {
    /// The mark that a session was left (`broca_records::move_fence::left`), as an export carries
    /// it. The mark is a file outside the session, so the session's own files don't say it.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct LeftMark {
        1 req move_id: String,
        2 req request_key: String,
        3 req left_at_ms: u64,
        /// The incarnation the mark is about: the exported head's own.
        4 req incarnation: Id128,
        5 req own_part: bool,
    }
}

crate::message! {
    /// Catalog information needed before a receiver writes any files.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct Header {
        1 req triple: SessionTriple,
        2 req class: String,
        3 req cipher: Cipher,
        4 opt deployment_key: u16,
        /// Set when the session's chat went on in another session: the files are then only a part
        /// of a chat's history. A reader that skipped it would install a session that runs again.
        5 opt [must] left: LeftMark,
    }
}

#[derive(Debug)]
pub enum Error {
    Backend(BackendError),
    Invalid(String),
    DeploymentKeyMissing(u16),
    SetupKeyUnavailable,
    /// The session here is in the middle of a move, a creation or a recovery, which passes.
    Unsettled,
}

impl From<BackendError> for Error {
    fn from(error: BackendError) -> Self {
        Self::Backend(error)
    }
}
impl From<std::io::Error> for Error {
    fn from(error: std::io::Error) -> Self {
        Self::Backend(error.into())
    }
}
fn invalid(reason: impl std::fmt::Debug) -> Error {
    Error::Invalid(format!("{reason:?}"))
}

fn restore_failure(error: super::restore::RestoreError) -> Error {
    match error {
        super::restore::RestoreError::KeyUnavailable => Error::SetupKeyUnavailable,
        error => invalid(error),
    }
}

/// A fully checked framing; the values are stored bytes, never decrypted payloads.
pub struct Export {
    pub header: Header,
    pub checks: BTreeMap<String, String>,
    pub files: BTreeMap<String, Vec<u8>>,
}

impl Export {
    /// Walks exactly what `version` reaches, including setup, media and import objects. The
    /// frozen version is kept by the backend, so retries rebuild identical bytes without an
    /// extra copy of the stream on disk.
    pub async fn pinned(
        store: &LocalBackend,
        addr: &SessionAddr,
        version: Version,
        class: &str,
        deployment: &DeploymentKey,
    ) -> Result<Self, Error> {
        Self::pinned_using(store, addr, version, class, deployment, None).await
    }

    /// Compares a pinned version with this cut, even when a setup digest now has a second
    /// encrypted copy. The cut's original file names and bytes must still match exactly.
    pub async fn matches_pinned(
        &self,
        store: &LocalBackend,
        addr: &SessionAddr,
        version: Version,
        deployment: &DeploymentKey,
    ) -> Result<bool, Error> {
        let actual = Self::pinned_using(
            store,
            addr,
            version,
            &self.header.class,
            deployment,
            Some(&self.files),
        )
        .await?;
        Ok(actual.files == self.files)
    }

    async fn pinned_using(
        store: &LocalBackend,
        addr: &SessionAddr,
        version: Version,
        class: &str,
        deployment: &DeploymentKey,
        setup_from: Option<&BTreeMap<String, Vec<u8>>>,
    ) -> Result<Self, Error> {
        let bytes = store
            .read_head_version(addr, version)?
            .ok_or_else(|| invalid("pinned head is missing"))?;
        let (head, _, deployment_key) =
            head::open_with_deployment_id(&bytes, deployment).map_err(invalid)?;
        if !matches!(head.residence, Residence::Local(())) {
            return Err(invalid("export head is not local"));
        }
        let (mut files, finding) =
            super::restore::reachable(store, addr, deployment, &bytes, version, setup_from)
                .await
                .map_err(restore_failure)?;
        if let Some(finding) = finding {
            return Err(invalid(finding));
        }
        let mut stored = version.to_le_bytes().to_vec();
        stored.extend_from_slice(&bytes);
        files.insert(format!("heads/{}/head", addr.0), stored.clone());
        files.insert(format!("heads/{}/v/{version}", addr.0), stored);
        let header = Header {
            triple: head.triple,
            class: class.into(),
            cipher: head.cipher.unwrap_or(Cipher::XChaCha20Poly1305),
            deployment_key,
            left: None,
        };
        let export = Self {
            header,
            checks: BTreeMap::new(),
            files,
        };
        export.check(addr, deployment)?;
        Ok(export)
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut out = MAGIC.to_vec();
        put_string(&mut out, &self.header.encode());
        put_string(
            &mut out,
            &serde_json::to_vec(&self.checks).expect("digests encode"),
        );
        out.extend_from_slice(&(self.files.len() as u32).to_le_bytes());
        for (path, bytes) in &self.files {
            put_string(&mut out, path.as_bytes());
            out.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
            out.extend_from_slice(&Sha256::digest(bytes));
            out.extend_from_slice(bytes);
        }
        out
    }

    /// Checks every file's SHA before staging and requires the receiver's key before any
    /// file is written. Bounds come from the actual input slice, never declared lengths.
    pub fn decode(
        mut bytes: &[u8],
        addr: &SessionAddr,
        deployment: &DeploymentKey,
    ) -> Result<Self, Error> {
        if take(&mut bytes, MAGIC.len())? != MAGIC {
            return Err(invalid("export format"));
        }
        let header = Header::decode(string(&mut bytes)?).map_err(invalid)?;
        preflight(&header, deployment)?;
        let checks = serde_json::from_slice(string(&mut bytes)?).map_err(invalid)?;
        let count = u32::from_le_bytes(take(&mut bytes, 4)?.try_into().unwrap());
        let mut files = BTreeMap::new();
        for _ in 0..count {
            let path = std::str::from_utf8(string(&mut bytes)?)
                .map_err(invalid)?
                .to_owned();
            let len = u64::from_le_bytes(take(&mut bytes, 8)?.try_into().unwrap());
            let expected = take(&mut bytes, 32)?;
            let data = take(&mut bytes, usize::try_from(len).map_err(invalid)?)?;
            if Sha256::digest(data).as_slice() != expected {
                return Err(invalid(format!("SHA-256 mismatch: {path}")));
            }
            if files.insert(path, data.to_vec()).is_some() {
                return Err(invalid("duplicate export path"));
            }
        }
        if !bytes.is_empty() {
            return Err(invalid("trailing export bytes"));
        }
        let export = Self {
            header,
            checks,
            files,
        };
        export.check(addr, deployment)?;
        Ok(export)
    }

    pub fn head(
        &self,
        addr: &SessionAddr,
        deployment: &DeploymentKey,
    ) -> Result<(Head, Version), Error> {
        let (head, _, version) = self.open_head(addr, deployment)?;
        Ok((head, version))
    }

    /// [`Export::head`], with the session's data key.
    fn open_head(
        &self,
        addr: &SessionAddr,
        deployment: &DeploymentKey,
    ) -> Result<(Head, DataKey, Version), Error> {
        let stored = self
            .files
            .get(&format!("heads/{}/head", addr.0))
            .ok_or_else(|| invalid("missing export head"))?;
        let mut bytes = stored.as_slice();
        let version = u64::from_le_bytes(take(&mut bytes, 8)?.try_into().unwrap());
        let (head, key) = head::open(bytes, deployment).map_err(invalid)?;
        Ok((head, key, version))
    }

    fn check(&self, addr: &SessionAddr, deployment: &DeploymentKey) -> Result<(), Error> {
        preflight(&self.header, deployment)?;
        if !matches!(
            self.header.class.as_str(),
            "durable" | "ordinary" | "ephemeral"
        ) {
            return Err(invalid("unknown storage class"));
        }
        let (head, version) = self.head(addr, deployment)?;
        if head.triple != self.header.triple
            || head.cipher() != self.header.cipher
            || !matches!(head.residence, Residence::Local(()))
            || self
                .header
                .deployment_key
                .is_some_and(|id| !head.keys.iter().any(|wrap| wrap.deployment == id))
        {
            return Err(invalid("export header differs from local head"));
        }
        if self
            .header
            .left
            .as_ref()
            .is_some_and(|left| left.incarnation != head.incarnation)
        {
            return Err(invalid(
                "the mark that the session was left names another one",
            ));
        }
        let current = format!("heads/{}/head", addr.0);
        let pinned = format!("heads/{}/v/{version}", addr.0);
        if self.files.get(&pinned) != self.files.get(&current) {
            return Err(invalid("pinned head differs"));
        }
        for path in self.files.keys() {
            let safe = path.split('/').all(|part| {
                !part.is_empty()
                    && part != "."
                    && part != ".."
                    && part
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
            });
            let owned = path == &current
                || path == &pinned
                || path.starts_with(&format!("objects/{}/", addr.0))
                || path.starts_with(&format!("logs/{}/", addr.0))
                || path.starts_with("setup/")
                || path.starts_with("setup-plain/");
            if !safe || !owned {
                return Err(invalid(format!("export path outside session: {path}")));
            }
        }
        Ok(())
    }
}

pub fn header(bytes: &[u8]) -> Result<Header, Error> {
    let mut bytes = bytes;
    if take(&mut bytes, MAGIC.len())? != MAGIC {
        return Err(invalid("export format"));
    }
    Header::decode(string(&mut bytes)?).map_err(invalid)
}

/// Append one complete ciphertext snapshot to the session's append-only door stream.
pub fn append_stream(prefix: &[u8], export: &Export) -> Vec<u8> {
    let mut bytes = if prefix.is_empty() {
        STREAM.to_vec()
    } else {
        prefix.to_vec()
    };
    let frame = export.encode();
    bytes.extend_from_slice(&(frame.len() as u64).to_le_bytes());
    bytes.extend_from_slice(&Sha256::digest(&frame));
    bytes.extend_from_slice(&frame);
    bytes
}

/// Check frame boundaries and digests; only the last complete export is imported.
pub fn last_export(bytes: &[u8]) -> Result<&[u8], Error> {
    if !bytes.starts_with(STREAM) {
        return Err(invalid("export stream format"));
    }
    let mut cursor = &bytes[STREAM.len()..];
    let mut last = None;
    while !cursor.is_empty() {
        let len = u64::from_le_bytes(take(&mut cursor, 8)?.try_into().unwrap());
        let digest = take(&mut cursor, 32)?;
        let frame = take(&mut cursor, usize::try_from(len).map_err(invalid)?)?;
        if Sha256::digest(frame).as_slice() != digest {
            return Err(invalid("export stream frame SHA-256 mismatch"));
        }
        last = Some(frame);
    }
    last.ok_or_else(|| invalid("empty export stream"))
}

/// The cached prefix to keep for an observed door end. A partially admitted frame keeps its
/// authenticated tail so it can finish before another snapshot is appended.
pub fn covered_stream(bytes: &[u8], covered: u64) -> Result<&[u8], Error> {
    let covered = usize::try_from(covered).map_err(invalid)?;
    if covered == 0 {
        return Ok(&[]);
    }
    if covered > bytes.len() || !bytes.starts_with(STREAM) {
        return Err(invalid("move stream cached prefix missing"));
    }
    let mut cursor = &bytes[STREAM.len()..];
    let mut end = STREAM.len();
    while end < covered {
        let len = u64::from_le_bytes(take(&mut cursor, 8)?.try_into().unwrap());
        let digest = take(&mut cursor, 32)?;
        let frame = take(&mut cursor, usize::try_from(len).map_err(invalid)?)?;
        if Sha256::digest(frame).as_slice() != digest {
            return Err(invalid("move stream cached frame digest"));
        }
        end = bytes.len() - cursor.len();
    }
    Ok(&bytes[..end])
}

fn preflight(header: &Header, deployment: &DeploymentKey) -> Result<(), Error> {
    match (header.cipher, header.deployment_key) {
        (Cipher::None, None) => Ok(()),
        (Cipher::XChaCha20Poly1305, Some(id)) if deployment.has_key(id) => Ok(()),
        (Cipher::XChaCha20Poly1305, Some(id)) => Err(Error::DeploymentKeyMissing(id)),
        _ => Err(invalid("cipher and deployment key disagree")),
    }
}
fn put_string(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
    out.extend_from_slice(bytes);
}
fn take<'a>(bytes: &mut &'a [u8], len: usize) -> Result<&'a [u8], Error> {
    if len > bytes.len() {
        return Err(invalid("truncated export"));
    }
    let (part, rest) = bytes.split_at(len);
    *bytes = rest;
    Ok(part)
}
fn string<'a>(bytes: &mut &'a [u8]) -> Result<&'a [u8], Error> {
    let len = u32::from_le_bytes(take(bytes, 4)?.try_into().unwrap());
    take(bytes, len as usize)
}

mod files;
mod held;
mod history;
#[cfg(any(test, feature = "fs-override"))]
pub use files::stops;
pub use files::{
    abort, activation_step, freeze, release, release_to_archive, save_stream, StagedCheck,
    StagedFiles,
};
mod stream;
pub use stream::{
    append_stream_file, frame_fault, planned_stream, prefix_digest, stream_file, stream_prefix,
};

#[cfg(test)]
mod tests;
