//! Read-only discovery of the files admitted by the Oh My Pi importer.

use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File, Metadata};
use std::io::{self, BufReader, Read, Seek};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};
use std::time::SystemTime;

use broca_wire::import_list_sources::{Chat, ListSourcesReply, Subagent, Unsupported};
use ck_session_import::head::omp;
use sha2::{Digest, Sha256};

use crate::store_import::{OmpAgentFolders, OmpAgentSnapshot};

#[derive(Clone, Copy, PartialEq, Eq)]
struct Stamp {
    bytes: u64,
    modified: SystemTime,
}

impl Stamp {
    fn of(metadata: &Metadata) -> Option<Self> {
        Some(Self {
            bytes: metadata.len(),
            modified: metadata.modified().ok()?,
        })
    }
}

type Cache = Mutex<HashMap<String, (Stamp, Chat)>>;

/// Cache the hash and survey by journal path, size and mtime. The listing is advisory:
/// deleting a content-addressed blob need not change its journal, and the import is
/// authoritative because it checks the journal and its blobs again.
fn cache() -> &'static Cache {
    static CACHE: OnceLock<Cache> = OnceLock::new();
    CACHE.get_or_init(Mutex::default)
}

/// Page the canonical paths in byte order. The extra matching row tells us whether the
/// cursor is useful even when unreadable files or non-matching headers follow the page.
pub fn list_sources(
    folders: &OmpAgentFolders,
    after: Option<&str>,
    limit: usize,
    session: Option<&str>,
) -> ListSourcesReply {
    let snapshot = folders.snapshot();
    let mut chats: Vec<Chat> = Vec::new();
    for (path, blobs) in candidates(&snapshot, after, session) {
        let row = match inspect(&path, &blobs, session) {
            Ok(Some(row)) => row,
            Ok(None) => continue,
            Err(error) => {
                tracing::warn!(
                    target: "import.list_sources",
                    %path,
                    %error,
                    "skipped an unreadable Oh My Pi journal",
                );
                continue;
            }
        };
        if chats.len() == limit {
            return ListSourcesReply {
                next_after: chats.last().map(|row| row.path.clone()),
                chats,
            };
        }
        chats.push(row);
    }
    ListSourcesReply {
        chats,
        next_after: None,
    }
}

fn candidates(
    snapshot: &OmpAgentSnapshot,
    after: Option<&str>,
    session: Option<&str>,
) -> BTreeMap<String, PathBuf> {
    let mut paths = BTreeMap::new();
    for folder in snapshot.paths() {
        let sessions = folder.join("sessions");
        if !fs::symlink_metadata(&sessions).is_ok_and(|metadata| metadata.is_dir()) {
            continue;
        }
        for bucket in entries(&sessions) {
            if !bucket.file_type().is_ok_and(|kind| kind.is_dir()) {
                continue;
            }
            for entry in entries(&bucket.path()) {
                let path = entry.path();
                if path.extension().is_none_or(|ext| ext != "jsonl")
                    || session.is_some_and(|id| {
                        !path
                            .file_stem()
                            .and_then(|name| name.to_str())
                            .is_some_and(|name| name.contains(id))
                    })
                {
                    continue;
                }
                let (canonical, agent) = match snapshot.admit_session(&path) {
                    Ok(admitted) => admitted,
                    Err(error) => {
                        tracing::debug!(
                            target: "import.list_sources",
                            path = %path.display(),
                            code = error.code,
                            "skipped an inadmissible Oh My Pi journal",
                        );
                        continue;
                    }
                };
                if let Some(path) = canonical
                    .to_str()
                    .filter(|path| after.is_none_or(|cursor| path.as_bytes() > cursor.as_bytes()))
                {
                    paths
                        .entry(path.to_owned())
                        .or_insert_with(|| agent.join("blobs"));
                }
            }
        }
    }
    paths
}

fn entries(path: &Path) -> impl Iterator<Item = fs::DirEntry> {
    let directory = fs::read_dir(path).inspect_err(|error| {
        tracing::warn!(
            target: "import.list_sources",
            path = %path.display(),
            %error,
            "could not read an Oh My Pi session directory",
        )
    });
    directory.into_iter().flatten().filter_map(|entry| {
        entry
            .inspect_err(|error| {
                tracing::warn!(
                    target: "import.list_sources",
                    %error,
                    "could not read an Oh My Pi directory entry",
                )
            })
            .ok()
    })
}

fn inspect(path: &str, blobs: &Path, session: Option<&str>) -> io::Result<Option<Chat>> {
    let file = File::open(path)?;
    let metadata = file.metadata()?;
    if !metadata.is_file() {
        return Err(io::Error::other("the journal is no longer a regular file"));
    }
    let stamp = Stamp::of(&metadata);
    if let Some((_, row)) = cache()
        .lock()
        .unwrap()
        .get(path)
        .filter(|(key, _)| Some(*key) == stamp)
    {
        return Ok(matches_session(row.session.as_deref(), session).then(|| row.clone()));
    }

    let mut reader = BufReader::new(&file);
    let mut header = None;
    let size = metadata.len();
    if session.is_some() || size > omp::MAX_JOURNAL_BYTES {
        header = omp::read_header(&mut reader)?;
        if !matches_session(
            header.as_ref().map(|header| header.session.as_str()),
            session,
        ) {
            return Ok(None);
        }
    }
    let row = if size > omp::MAX_JOURNAL_BYTES {
        too_large(path, size, header)
    } else {
        if session.is_some() {
            reader.rewind()?;
        }
        let mut bytes = Vec::new();
        reader
            .take(omp::MAX_JOURNAL_BYTES + 1)
            .read_to_end(&mut bytes)?;
        if bytes.len() as u64 > omp::MAX_JOURNAL_BYTES {
            let header = omp::read_header(bytes.as_slice())?;
            too_large(path, file.metadata()?.len().max(bytes.len() as u64), header)
        } else {
            survey(path, &bytes, blobs)
        }
    };
    let final_stamp = Stamp::of(&file.metadata()?);
    if let Some(stamp) =
        stamp.filter(|stamp| Some(*stamp) == final_stamp && stamp.bytes == row.bytes)
    {
        let mut cache = cache().lock().unwrap();
        // The process may see an unbounded stream of new paths. Bound retained metadata
        // without ever keeping journal bodies or holding the mutex while reading a file.
        if cache.len() >= 8_192 && !cache.contains_key(path) {
            cache.clear();
        }
        cache.insert(path.to_owned(), (stamp, row.clone()));
    }
    // The header can change between the cheap probe and the full read. Only return the
    // header from the same snapshot as the digest, not a row selected by the old id.
    Ok(matches_session(row.session.as_deref(), session).then_some(row))
}

fn matches_session(actual: Option<&str>, requested: Option<&str>) -> bool {
    requested.is_none() || requested == actual
}

fn survey(path: &str, bytes: &[u8], blobs: &Path) -> Chat {
    let result = omp::survey(
        bytes,
        blobs,
        broca_core::media_validation::store_max_bytes(broca_protocol::MediaKind::Image),
        &mut |bytes, mime| {
            broca_core::media_validation::validate_media(bytes, mime)
                .map_err(|reason| format!("{reason:?}"))
        },
    );
    if result.malformed_lines != 0 {
        tracing::info!(
            target: "import.list_sources",
            malformed_lines = result.malformed_lines,
            "Oh My Pi survey skipped malformed journal lines",
        )
    }

    let mut row = chat(path, bytes.len() as u64, result.metadata);
    row.supported = result.supported;
    row.message_count = result.message_count;
    row.unsupported = result.unsupported.map(|refusal| Unsupported {
        code: refusal.code.to_owned(),
        entry: refusal.entry,
    });
    if !row
        .unsupported
        .as_ref()
        .is_some_and(|why| why.code == "too_large")
    {
        row.sha256 = Some(format!("{:x}", Sha256::digest(bytes)));
    }
    row
}

fn too_large(path: &str, bytes: u64, header: Option<omp::Metadata>) -> Chat {
    let mut row = chat(path, bytes, header);
    row.unsupported = Some(Unsupported {
        code: "too_large".into(),
        entry: None,
    });
    row
}

fn chat(path: &str, bytes: u64, metadata: Option<omp::Metadata>) -> Chat {
    let mut row = Chat {
        path: path.to_owned(),
        bytes,
        session: None,
        sha256: None,
        title: None,
        folder: None,
        created_at_ms: None,
        updated_at_ms: None,
        message_count: None,
        subagent: Subagent::No,
        writer_version: None,
        supported: false,
        unsupported: None,
    };
    if let Some(metadata) = metadata {
        row.session = Some(metadata.session);
        row.title = metadata.title;
        row.folder = metadata.folder;
        row.created_at_ms = metadata.created_at_ms;
        row.updated_at_ms = metadata.updated_at_ms;
        row.writer_version = metadata.writer_version;
        if metadata.parent_session.is_some() {
            row.subagent = Subagent::Maybe;
        }
    }
    row
}
