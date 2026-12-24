//! Session-owned staging. Uploads never publish objects or write the session's log.

use broca_protocol::BindIdentity;
use cortexkit_role_llm_runner::{attachments as wire, errors as wire_errors};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fs::{self, File};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

// The upload maximum is derived from the largest media-store maximum (video).
// Session bytes, upload count and global bytes are operator safety bounds, not
// limits imposed by cortexkit_role_llm_runner::attachments. Begin prunes expired
// staging across all sessions before checking either quota. An upload an accepted send
// named no longer counts against them, though it stays readable until it expires.
pub const UPLOAD_MAX: u64 = largest_store_maximum();
pub const SESSION_MAX: u64 = 512 * 1024 * 1024;
pub const SESSION_UPLOAD_MAX: u64 = 128;
pub const GLOBAL_MAX: u64 = 4 * 1024 * 1024 * 1024;
// A fixed hour from begin bounds reservation lifetime without metadata writes
// on retries. Even the largest upload needs only 32 of the 2 MiB chunks.
pub const OPEN_TTL_SECONDS: u64 = 3_600;
pub const RETENTION_SECONDS: u64 = wire::UNREFERENCED_RETENTION_SECONDS;

const fn largest_store_maximum() -> u64 {
    use broca_protocol::MediaKind;
    let kinds = [
        MediaKind::Image,
        MediaKind::Document,
        MediaKind::Audio,
        MediaKind::Video,
    ];
    let mut maximum = 0;
    let mut i = 0;
    while i < kinds.len() {
        let limit = crate::media_validation::store_max_bytes(kinds[i]);
        if limit > maximum {
            maximum = limit;
        }
        i += 1;
    }
    maximum
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadError {
    pub code: &'static str,
    pub subject: String,
    pub field: Option<&'static str>,
    pub received: Option<u64>,
    pub reservation_retry: Option<ReservationRetry>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReservationRetry {
    pub cause: &'static str,
    pub retry_after_ms: u64,
}

impl std::fmt::Display for UploadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.subject)
    }
}
impl std::error::Error for UploadError {}
impl From<io::Error> for UploadError {
    fn from(error: io::Error) -> Self {
        Self::new("upload_store_failed", error.to_string())
    }
}
impl UploadError {
    pub fn error_class(&self) -> broca_protocol::ErrorClass {
        match self.code {
            wire_errors::TRANSIENT | "upload_store_failed" => broca_protocol::ErrorClass::Transient,
            _ => broca_protocol::ErrorClass::Permanent,
        }
    }
    pub fn new(code: &'static str, subject: impl Into<String>) -> Self {
        Self {
            code,
            subject: subject.into(),
            field: None,
            received: None,
            reservation_retry: None,
        }
    }
    pub fn invalid(field: &'static str, subject: impl Into<String>) -> Self {
        Self {
            field: Some(field),
            ..Self::new("invalid_params", subject)
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Metadata {
    identity: BindIdentity,
    mime: String,
    bytes: u64,
    sha256: String,
    expires: u64,
    committed: bool,
    gone: bool,
}

/// Creates the upload tree before the backup catalog is published, because the catalog names
/// it and engram refuses a capture whose declared path is missing. The parent folders are
/// synced to disk on every start, not only when created: an existing folder may be left from
/// a create that crashed before its sync.
pub fn create_upload_directories(state_root: &Path) -> io::Result<()> {
    for child in ["objects", "refs", SENT] {
        let path = state_root.join("media-uploads").join(child);
        broca_records::move_fence::durable_dir(state_root, &path).map_err(|error| {
            io::Error::new(
                error.kind(),
                format!("create media directory {}: {error}", path.display()),
            )
        })?;
    }
    let lock = broca_owner_only::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .open(state_root.join("media-uploads/uploads.lock"))?;
    lock.sync_all()?;
    broca_records::move_fence::sync_dir(&state_root.join("media-uploads"))?;
    Ok(())
}

/// The folder that holds one empty file for each upload named by an accepted send. The file's name is
/// the upload's id. It lies beside the metadata instead of being a member of it, because an older
/// broca refuses metadata with a member it doesn't know, and with it every new upload.
const SENT: &str = "sent";

pub struct Uploads {
    root: PathBuf,
}

impl Uploads {
    pub fn append(
        &self,
        identity: &BindIdentity,
        id: &str,
        offset: u64,
        bytes: &[u8],
        now: u64,
    ) -> Result<wire::UploadAppendReply, UploadError> {
        self.append_inner(identity, id, offset, bytes, now, true)
    }

    /// Read a committed upload without changing staging, stores or WALs. Ownership,
    /// expiry and the committed hash are checked again at the send boundary.
    pub fn read_committed(
        &self,
        identity: &BindIdentity,
        id: &str,
        now: u64,
    ) -> Result<(String, Vec<u8>), UploadError> {
        let _lock = self.lock()?;
        let meta = self.load(identity, id, now)?;
        if !meta.committed {
            return Err(UploadError::new("upload_not_committed", id));
        }
        let bytes = fs::read(self.data_path(id))?;
        wire::verify_commit(meta.bytes, &meta.sha256, &bytes)
            .map_err(|code| UploadError::new(code, id))?;
        Ok((meta.mime, bytes))
    }

    /// Startup creates the lock and directories. Opening for a refused operation
    /// must not create even an empty staging file.
    pub fn at(state_root: &Path) -> Self {
        Self {
            root: state_root.join("media-uploads"),
        }
    }

    fn lock(&self) -> Result<File, UploadError> {
        let file = File::open(self.root.join("uploads.lock"))?;
        file.lock()?;
        Ok(file)
    }

    fn metadata_path(&self, id: &str) -> PathBuf {
        self.root.join("refs").join(id)
    }
    fn data_path(&self, id: &str) -> PathBuf {
        self.root.join("objects").join(id)
    }

    fn sent_path(&self, id: &str) -> PathBuf {
        self.root.join(SENT).join(id)
    }

    /// Notes that an accepted send named the uploads `ids` of `identity`, so they stop counting
    /// against the session's and the shared limit. A note a crash loses only makes its upload
    /// count until it expires, so nothing is synced.
    pub fn mark_sent(
        &self,
        identity: &BindIdentity,
        ids: &[String],
        now: u64,
    ) -> Result<(), UploadError> {
        let _lock = self.lock()?;
        for id in ids {
            match self.load(identity, id, now) {
                Ok(meta) if meta.committed => {}
                Ok(_) => continue,
                Err(error) if matches!(error.code, "unknown_upload" | "upload_gone") => continue,
                Err(error) => return Err(error),
            }
            broca_owner_only::OpenOptions::new()
                .write(true)
                .create(true)
                .open(self.sent_path(id))?;
        }
        Ok(())
    }

    /// The uploads that count against the limits: neither expired nor sent. Expired ones are
    /// deleted on the way.
    fn live_inventory(
        &self,
        now: u64,
        mut read_ref: impl FnMut(&Path) -> io::Result<Vec<u8>>,
    ) -> Result<Vec<Metadata>, UploadError> {
        let mut entries = Vec::new();
        let mut expired = Vec::new();
        for entry in fs::read_dir(self.root.join("refs"))? {
            let entry = entry?;
            let id = entry
                .file_name()
                .into_string()
                .map_err(|_| io::Error::other("invalid upload filename"))?;
            // Metadata saves rename <id>.json.tmp into place under the same uploads.lock
            // held by this scan. A temp here is from an interrupted save, not a reservation.
            if is_metadata_temp(&id) && entry.file_type()?.is_file() {
                continue;
            }
            // Broca names no ref with a leading dot. macOS leaves a .DS_Store in every folder
            // the Finder has shown, which must not refuse every later upload.
            if id.starts_with('.') {
                continue;
            }
            if !valid_id(&id) {
                return Err(io::Error::other("invalid upload filename").into());
            }
            let bytes = match read_ref(&entry.path()) {
                Ok(bytes) => bytes,
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error.into()),
            };
            let meta: Metadata = serde_json::from_slice(&bytes).map_err(io::Error::other)?;
            if meta.bytes > UPLOAD_MAX || meta.sha256.len() != 64 {
                return Err(io::Error::other(format!("invalid upload metadata {id}")).into());
            }
            if now >= meta.expires {
                expired.push(id);
            } else if self.data_path(&id).try_exists()? && !self.sent_path(&id).try_exists()? {
                entries.push(meta);
            }
        }
        self.prune_expired(&expired)?;
        Ok(entries)
    }

    /// Deletes the uploads whose time is up. A new upload does the same before it takes room, but
    /// without one, the last files a person attached would stay here unencrypted for good, even
    /// after the chat they were for is deleted.
    pub fn remove_expired(&self, now: u64) -> Result<(), UploadError> {
        let _lock = match File::open(self.root.join("uploads.lock")) {
            Ok(lock) => {
                lock.lock()?;
                lock
            }
            // Nothing was ever uploaded under a root without the lock.
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        self.live_inventory(now, |path| fs::read(path)).map(|_| ())
    }

    fn prune_expired(&self, expired: &[String]) -> io::Result<()> {
        if expired.is_empty() {
            return Ok(());
        }
        // Make the data unlinks durable first. If interrupted, the refs still
        // name the expired uploads, so the next begin can finish removing them.
        for id in expired {
            remove_if_present(&self.data_path(id))?;
            remove_if_present(&self.sent_path(id))?;
        }
        broca_records::move_fence::sync_dir(&self.root.join("objects"))?;
        for id in expired {
            remove_if_present(&self.metadata_path(id))?;
        }
        broca_records::move_fence::sync_dir(&self.root.join("refs"))
    }

    fn load(&self, identity: &BindIdentity, id: &str, now: u64) -> Result<Metadata, UploadError> {
        let unknown = || UploadError::new("unknown_upload", id);
        if !valid_id(id) {
            return Err(unknown());
        }
        let bytes = match fs::read(self.metadata_path(id)) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Err(unknown()),
            Err(error) => return Err(error.into()),
        };
        let meta: Metadata = serde_json::from_slice(&bytes).map_err(io::Error::other)?;
        if &meta.identity != identity {
            return Err(unknown());
        }
        if meta.gone || now >= meta.expires {
            return Err(UploadError::new("upload_gone", id));
        }
        if !self.data_path(id).try_exists()? {
            return Err(UploadError::new("upload_gone", id));
        }
        Ok(meta)
    }

    fn save(&self, id: &str, meta: &Metadata) -> Result<(), UploadError> {
        broca_records::move_fence::atomic_json(
            self.root.parent().unwrap(),
            &self.metadata_path(id),
            meta,
        )?;
        Ok(())
    }

    pub fn begin(
        &self,
        identity: &BindIdentity,
        request: &wire::UploadBeginRequest,
        now: u64,
    ) -> Result<wire::UploadBeginReply, UploadError> {
        self.begin_with_ref_reader(identity, request, now, |path| fs::read(path))
    }

    fn begin_with_ref_reader(
        &self,
        identity: &BindIdentity,
        request: &wire::UploadBeginRequest,
        now: u64,
        read_ref: impl FnMut(&Path) -> io::Result<Vec<u8>>,
    ) -> Result<wire::UploadBeginReply, UploadError> {
        request.check().map_err(|field| {
            UploadError::invalid(field, format!("upload for {}", identity.session))
        })?;
        if request.bytes > UPLOAD_MAX {
            return Err(UploadError::new(
                "upload_size_mismatch",
                format!("upload for {} exceeds {UPLOAD_MAX} bytes", identity.session),
            ));
        }
        let _lock = self.lock()?;
        let inventory = self.live_inventory(now, read_ref)?;
        let mut session_bytes = 0u64;
        let mut session_count = 0u64;
        let mut global = 0u64;
        let mut session_expires = u64::MAX;
        let mut global_expires = u64::MAX;
        for meta in inventory {
            global = global.saturating_add(meta.bytes);
            global_expires = global_expires.min(meta.expires);
            if meta.identity == *identity {
                session_bytes = session_bytes.saturating_add(meta.bytes);
                session_count += 1;
                session_expires = session_expires.min(meta.expires);
            }
        }
        check_reservation(request.bytes, session_bytes, session_count, global).map_err(
            |cause| {
                let subject = format!("upload staging for {}", identity.session);
                let expires = match cause {
                    "upload_session_full" => session_expires,
                    "upload_staging_full" => global_expires,
                    _ => return UploadError::new(cause, subject),
                };
                UploadError {
                    reservation_retry: Some(ReservationRetry {
                        cause,
                        retry_after_ms: (expires - now).saturating_mul(1000),
                    }),
                    ..UploadError::new(wire_errors::TRANSIENT, subject)
                }
            },
        )?;
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let nonce = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let id = format!(
            "{:x}",
            Sha256::digest(format!(
                "{}:{:?}:{nonce}",
                std::process::id(),
                std::time::SystemTime::now()
            ))
        );
        let meta = Metadata {
            identity: identity.clone(),
            mime: request.mime.clone(),
            bytes: request.bytes,
            sha256: request.sha256.clone(),
            expires: now.saturating_add(OPEN_TTL_SECONDS),
            committed: false,
            gone: false,
        };
        let file = broca_owner_only::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(self.data_path(&id))?;
        file.sync_all()?;
        broca_records::move_fence::sync_dir(&self.root.join("objects"))?;
        self.save(&id, &meta)?;
        Ok(wire::UploadBeginReply::new(id))
    }

    /// Unlike `append`, reject an earlier chunk even if its bytes match. The refusal returns
    /// the current byte count so the caller can resume from that offset.
    pub fn append_strict(
        &self,
        identity: &BindIdentity,
        id: &str,
        offset: u64,
        bytes: &[u8],
        now: u64,
    ) -> Result<wire::UploadAppendReply, UploadError> {
        self.append_inner(identity, id, offset, bytes, now, false)
    }

    fn append_inner(
        &self,
        identity: &BindIdentity,
        id: &str,
        offset: u64,
        bytes: &[u8],
        now: u64,
        replay_identical: bool,
    ) -> Result<wire::UploadAppendReply, UploadError> {
        wire::check_chunk_size(bytes.len()).map_err(|code| UploadError::new(code, id))?;
        let _lock = self.lock()?;
        let meta = self.load(identity, id, now)?;
        if meta.committed {
            return Err(UploadError::invalid("upload_id", id));
        }
        let mut file = broca_owner_only::OpenOptions::new()
            .read(true)
            .write(true)
            .open(self.data_path(id))?;
        let received = file.metadata()?.len();
        let end = offset.checked_add(bytes.len() as u64);
        if replay_identical && offset < received && end.is_some_and(|end| end <= received) {
            file.seek(SeekFrom::Start(offset))?;
            let mut previous = vec![0; bytes.len()];
            file.read_exact(&mut previous)?;
            if previous == bytes {
                return Ok(wire::UploadAppendReply::new(received));
            }
        }
        if offset != received {
            return Err(UploadError {
                received: Some(received),
                ..UploadError::new("upload_offset_mismatch", id)
            });
        }
        if end.is_none_or(|end| end > meta.bytes || end > UPLOAD_MAX) {
            return Err(UploadError::new("upload_size_mismatch", id));
        }
        file.seek(SeekFrom::End(0))?;
        file.write_all(bytes)?;
        file.sync_all()?;
        Ok(wire::UploadAppendReply::new(end.unwrap()))
    }

    pub fn commit(
        &self,
        identity: &BindIdentity,
        id: &str,
        now: u64,
    ) -> Result<wire::UploadCommitReply, UploadError> {
        let _lock = self.lock()?;
        let mut meta = self.load(identity, id, now)?;
        let bytes = fs::read(self.data_path(id))?;
        wire::verify_commit(meta.bytes, &meta.sha256, &bytes)
            .map_err(|code| UploadError::new(code, id))?;
        if !meta.committed {
            meta.committed = true;
            meta.expires = now.saturating_add(RETENTION_SECONDS);
            self.save(id, &meta)?;
        }
        Ok(wire::UploadCommitReply::new(
            wire::states::COMMITTED,
            meta.sha256,
            meta.mime,
            meta.bytes,
        ))
    }

    pub fn status(
        &self,
        identity: &BindIdentity,
        id: &str,
        now: u64,
    ) -> Result<wire::UploadStatusReply, UploadError> {
        let _lock = self.lock()?;
        match self.load(identity, id, now) {
            Ok(meta) => Ok(wire::UploadStatusReply::new(
                if meta.committed {
                    wire::states::COMMITTED
                } else {
                    wire::states::OPEN
                },
                fs::metadata(self.data_path(id))?.len(),
            )),
            Err(error) if matches!(error.code, "unknown_upload" | "upload_gone") => {
                Ok(wire::UploadStatusReply::new(wire::states::GONE, 0))
            }
            Err(error) => Err(error),
        }
    }
}

fn remove_if_present(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

fn valid_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= 128 && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

fn is_metadata_temp(name: &str) -> bool {
    name.strip_suffix(".json.tmp").is_some_and(|id| {
        id.len() == 64
            && id
                .bytes()
                .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
    })
}

fn check_reservation(
    bytes: u64,
    session: u64,
    count: u64,
    global: u64,
) -> Result<(), &'static str> {
    if bytes > UPLOAD_MAX {
        return Err("upload_size_mismatch");
    }
    if session.saturating_add(bytes) > SESSION_MAX || count >= SESSION_UPLOAD_MAX {
        return Err("upload_session_full");
    }
    if global.saturating_add(bytes) > GLOBAL_MAX {
        return Err("upload_staging_full");
    }
    Ok(())
}

#[cfg(test)]
mod tests;
