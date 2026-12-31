//! Access to an existing run index during a replacement preview or a fenced replacement.

use std::{
    fmt,
    fs::{self, File},
    io::{self, Read},
    path::{Path, PathBuf},
};

use broca_protocol::BindIdentity;
use broca_session_store::backend::SessionAddr;
use rusqlite::ErrorCode;

use crate::{SqliteStore, StoreError, STATE_FORMAT_MARKER};

mod classify;
pub use classify::{BindClassification, ClassifyError};

const RUN_INDEX: &str = "run-index.db";
const WAL: &str = "run-index.db-wal";
const SHM: &str = "run-index.db-shm";
const JOURNAL: &str = "run-index.db-journal";
const SENTINEL_PREFIX: &str = "broca-restore-pending/v1:";
const MAX_RUN_LEN: usize = 64;

/// A checked open or lookup failed. These errors contain no paths or store contents.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IndexError {
    InvalidRun,
    SentinelMismatch,
    UnsafeIndexFile,
    UnreadableIndex,
    Io,
}

impl fmt::Display for IndexError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InvalidRun => "invalid restore run",
            Self::SentinelMismatch => "state format does not match the restore run",
            Self::UnsafeIndexFile => "run index or sidecar is not a regular file",
            Self::UnreadableIndex => "run index is unreadable",
            Self::Io => "I/O failed while accessing the run index",
        })
    }
}

impl std::error::Error for IndexError {}

impl From<StoreError> for IndexError {
    fn from(error: StoreError) -> Self {
        match error {
            StoreError::PrivateAccess { .. } => Self::Io,
            StoreError::MarkedStateRoot(_) => Self::SentinelMismatch,
            StoreError::Sqlite(rusqlite::Error::SqliteFailure(error, _))
                if matches!(
                    error.code,
                    ErrorCode::DatabaseBusy
                        | ErrorCode::DatabaseLocked
                        | ErrorCode::SystemIoFailure
                        | ErrorCode::DiskFull
                        | ErrorCode::CannotOpen
                        | ErrorCode::PermissionDenied
                        | ErrorCode::ReadOnly
                        | ErrorCode::FileLockingProtocolFailed
                ) =>
            {
                Self::Io
            }
            _ => Self::UnreadableIndex,
        }
    }
}

/// An existing index opened only to check which names are reserved.
pub struct ReadOnlyIndex(SqliteStore);

impl ReadOnlyIndex {
    /// True if the index lists any of the references, even at multiple addresses.
    /// A negative answer does not rule out a name held by a stored head.
    pub fn holds_any_ref<'a>(
        &self,
        references: impl IntoIterator<Item = &'a str>,
    ) -> Result<bool, IndexError> {
        holds_any_ref(&self.0, references)
    }
}

/// Read the reservations in an already opened index, without repairing ambiguous entries.
/// This also works with an ordinary read-only store outside a replacement.
pub fn holds_any_ref<'a>(
    store: &SqliteStore,
    references: impl IntoIterator<Item = &'a str>,
) -> Result<bool, IndexError> {
    let read = || -> Result<bool, StoreError> {
        let mut conn = crate::lock_connection(&store.conn)?;
        let tx = conn.transaction()?;
        let found = {
            // Match both the exact reference and aliases of rows still in the inventory.
            // Each match reserves the name; there is no need to choose the right address.
            let mut query = tx.prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM agent_data_session_ref WHERE session_ref=?1)
                 OR EXISTS(SELECT 1 FROM agent_data_session_ref_v2 alias
                   JOIN agent_data_session_ref entry ON entry.address=alias.address
                   WHERE alias.session_ref=?1)",
            )?;
            let mut found = false;
            for reference in references {
                if query.query_row([reference], |row| row.get::<_, bool>(0))? {
                    found = true;
                    break;
                }
            }
            found
        };
        tx.commit()?;
        Ok(found)
    };
    read().map_err(IndexError::from)
}

/// Open the fenced run index for reservation checks, without migrating or writing it.
/// A missing index returns `None`. A WAL index missing either sidecar is refused.
///
/// The caller must hold the `StateRootLock` for this root and validate the on-disk restore
/// evidence (the journal and receipt) for this run. Keep the lock held while using the index.
pub fn open_read_only(
    state_root: &Path,
    restore_run: &str,
) -> Result<Option<ReadOnlyIndex>, IndexError> {
    check_sentinel(state_root, restore_run)?;
    read_reservations(state_root)
}

/// Inspect reservations before placing a restore marker. The caller must hold the state
/// root lock. This path never opens a marked root, not even our own pending restore.
pub fn open_preview(state_root: &Path) -> Result<Option<ReadOnlyIndex>, IndexError> {
    crate::refuse_marked_state_root(state_root).map_err(|error| match error.unreadable {
        Some(_) => IndexError::Io,
        None => IndexError::SentinelMismatch,
    })?;
    read_reservations(state_root)
}

fn read_reservations(state_root: &Path) -> Result<Option<ReadOnlyIndex>, IndexError> {
    let Some(files) = index_files(state_root)? else {
        return Ok(None);
    };
    if wal_mode(&files.path)? && !(files.wal && files.shm) {
        return Err(IndexError::UnreadableIndex);
    }
    // READ_ONLY alone still lets SQLite rebuild the shared-memory WAL index on disk.
    // Reconstruct it privately if needed, without ignoring committed frames in the WAL.
    let uri = read_only_uri(&files.path)?;
    Ok(Some(ReadOnlyIndex(SqliteStore::open_read_only_decided(
        &files.path,
        Some(&uri),
    )?)))
}

/// Open the fenced run index to reconcile projections with the session files now in the root.
/// A missing index returns `None` and is not created.
///
/// The caller must hold the `StateRootLock` for this root and validate the on-disk restore
/// evidence for this run before opening the writer. Keep the lock held while using the store.
pub fn open_writer(
    state_root: &Path,
    restore_run: &str,
) -> Result<Option<SqliteStore>, IndexError> {
    check_sentinel(state_root, restore_run)?;
    let Some(files) = index_files(state_root)? else {
        return Ok(None);
    };
    wal_mode(&files.path)?;
    Ok(Some(SqliteStore::open_decided(&files.path)?))
}

fn check_sentinel(state_root: &Path, restore_run: &str) -> Result<(), IndexError> {
    if restore_run.is_empty()
        || restore_run.len() > MAX_RUN_LEN
        || !restore_run
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    {
        return Err(IndexError::InvalidRun);
    }
    let path = state_root.join(STATE_FORMAT_MARKER);
    if !regular_file(&path, IndexError::SentinelMismatch)? {
        return Err(IndexError::SentinelMismatch);
    }
    let expected = format!("{SENTINEL_PREFIX}{restore_run}");
    let mut contents = Vec::new();
    File::open(path)
        .and_then(|file| {
            file.take((SENTINEL_PREFIX.len() + MAX_RUN_LEN + 1) as u64)
                .read_to_end(&mut contents)
        })
        .map_err(|_| IndexError::Io)?;
    if contents != expected.as_bytes() {
        return Err(IndexError::SentinelMismatch);
    }
    Ok(())
}

/// Reconcile a batch under the replacement lock. Only the restore's own addresses can
/// be taken back, and even those stay reserved if another operation now needs them.
/// Never clear the inventory: a bind can reserve a name before the first head exists.
pub fn project_chats(
    store: &SqliteStore,
    run: &str,
    current: &[BindIdentity],
    taken_back: &[SessionAddr],
    mut still_needed: impl FnMut(&SessionAddr, &BindIdentity) -> Result<bool, IndexError>,
) -> Result<(), IndexError> {
    let mut conn = crate::lock_connection(&store.conn)?;
    let path = conn
        .path()
        .map(Path::new)
        .ok_or(IndexError::UnsafeIndexFile)?;
    if path.file_name() != Some(RUN_INDEX.as_ref()) {
        return Err(IndexError::UnsafeIndexFile);
    }
    check_sentinel(path.parent().ok_or(IndexError::UnsafeIndexFile)?, run)?;
    let tx = conn.transaction().map_err(StoreError::from)?;
    {
        let mut read = tx.prepare_cached(
            "SELECT project_root,harness,session FROM agent_data_session_ref WHERE address=?1 LIMIT 2",
        ).map_err(StoreError::from)?;
        let mut named = |address: &str| -> Result<Option<BindIdentity>, StoreError> {
            let mut rows = read.query_map([address], |row| {
                Ok(BindIdentity::new(
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                ))
            })?;
            let name = rows.next().transpose()?;
            if rows.next().is_some()
                || name
                    .as_ref()
                    .is_some_and(|id| broca_core::session_addr(id) != address)
            {
                return Err(StoreError::InconsistentSnapshot(
                    "inconsistent session address during restore",
                ));
            }
            Ok(name)
        };
        for bind in current {
            let address = broca_core::session_addr(bind);
            crate::session_refs::insert(&tx, &address, bind)?;
            if named(&address)?.as_ref() != Some(bind) {
                return Err(IndexError::UnreadableIndex);
            }
        }
        for address in taken_back {
            let Some(bind) = named(&address.0)? else {
                continue;
            };
            if crate::session_address::read_scope_reservation(&tx, &address.0)
                .map_err(|_| IndexError::UnreadableIndex)?
                .is_none()
                && !still_needed(address, &bind)?
            {
                crate::session_refs::remove(
                    &tx,
                    &address.0,
                    &broca_core::agent_session_ref(&bind),
                )?;
            }
        }
    }
    tx.commit().map_err(StoreError::from)?;
    Ok(())
}

fn regular_file(path: &Path, wrong_type: IndexError) -> Result<bool, IndexError> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.is_file() && !broca_owner_only::is_reparse(&meta) => Ok(true),
        Ok(_) => Err(wrong_type),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(_) => Err(IndexError::Io),
    }
}

struct IndexFiles {
    path: PathBuf,
    wal: bool,
    shm: bool,
}

fn index_files(root: &Path) -> Result<Option<IndexFiles>, IndexError> {
    let path = root.join(RUN_INDEX);
    let present = regular_file(&path, IndexError::UnsafeIndexFile)?;
    let wal = regular_file(&root.join(WAL), IndexError::UnsafeIndexFile)?;
    let shm = regular_file(&root.join(SHM), IndexError::UnsafeIndexFile)?;
    regular_file(&root.join(JOURNAL), IndexError::UnsafeIndexFile)?;
    Ok(present.then_some(IndexFiles { path, wal, shm }))
}

fn wal_mode(path: &Path) -> Result<bool, IndexError> {
    let mut header = [0; 100];
    File::open(path)
        .map_err(|_| IndexError::Io)?
        .read_exact(&mut header)
        .map_err(|error| match error.kind() {
            io::ErrorKind::UnexpectedEof => IndexError::UnreadableIndex,
            _ => IndexError::Io,
        })?;
    if &header[..16] != b"SQLite format 3\0" {
        return Err(IndexError::UnreadableIndex);
    }
    // SQLite's database header stores its write and read format versions at bytes 18 and 19.
    match (header[18], header[19]) {
        (1, 1) => Ok(false),
        (2, 2) => Ok(true),
        _ => Err(IndexError::UnreadableIndex),
    }
}

fn read_only_uri(path: &Path) -> Result<String, IndexError> {
    let path = std::path::absolute(path).map_err(|_| IndexError::Io)?;
    #[cfg(unix)]
    let bytes = std::os::unix::ffi::OsStrExt::as_bytes(path.as_os_str());
    #[cfg(not(unix))]
    let bytes = path.to_str().ok_or(IndexError::Io)?.as_bytes();

    // Encode separators and drive punctuation as well: SQLite must decode them as path
    // bytes, not interpret the path's prefix as a URI authority or its suffix as parameters.
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut uri = String::from("file:");
    for &byte in bytes {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            uri.push(char::from(byte));
        } else {
            uri.push('%');
            uri.push(char::from(HEX[usize::from(byte >> 4)]));
            uri.push(char::from(HEX[usize::from(byte & 0x0f)]));
        }
    }
    uri.push_str("?mode=ro&readonly_shm=1");
    Ok(uri)
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, ffi::OsString};

    use broca_core::{agent_session_ref, session_addr, SessionRefIndex};
    use broca_protocol::BindIdentity;

    use super::*;

    const RUN: &str = "Marker-Run_90";

    struct Scratch(PathBuf);

    impl Scratch {
        fn new(name: &str) -> Self {
            let path = broca_test_support::scratch_root().join(name);
            fs::create_dir(&path).unwrap();
            Self(path)
        }

        fn write_sentinel(&self, run: &str) {
            fs::write(
                self.0.join(STATE_FORMAT_MARKER),
                format!("{SENTINEL_PREFIX}{run}"),
            )
            .unwrap();
        }

        fn initial_writer(&self) -> SqliteStore {
            SqliteStore::open(self.0.join(RUN_INDEX)).unwrap()
        }

        fn entries(&self) -> Vec<OsString> {
            let mut entries: Vec<_> = fs::read_dir(&self.0)
                .unwrap()
                .map(|entry| entry.unwrap().file_name())
                .collect();
            entries.sort();
            entries
        }

        fn contents(&self) -> BTreeMap<OsString, Vec<u8>> {
            self.entries()
                .into_iter()
                .map(|name| {
                    let bytes = fs::read(self.0.join(&name)).unwrap();
                    (name, bytes)
                })
                .collect()
        }

        fn both_refuse(&self, run: &str, error: IndexError) {
            assert_eq!(open_read_only(&self.0, run).err(), Some(error));
            assert_eq!(open_writer(&self.0, run).err(), Some(error));
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn both_openers_require_the_exact_sentinel() {
        let dir = Scratch::new("replacement-sentinels");
        dir.both_refuse(RUN, IndexError::SentinelMismatch);
        assert!(dir.entries().is_empty());

        for contents in [
            String::new(),
            format!("{SENTINEL_PREFIX}{RUN}\n"),
            format!("{SENTINEL_PREFIX}another_run"),
            format!("{SENTINEL_PREFIX}{RUN}\0"),
            "broca-state/2".into(),
        ] {
            fs::write(dir.0.join(STATE_FORMAT_MARKER), contents).unwrap();
            let before = dir.contents();
            dir.both_refuse(RUN, IndexError::SentinelMismatch);
            assert_eq!(dir.contents(), before);
        }

        // A 64-byte run is valid; its marker plus one byte is not.
        let longest = "Z".repeat(64);
        dir.write_sentinel(&format!("{longest}Z"));
        dir.both_refuse(&longest, IndexError::SentinelMismatch);
        dir.write_sentinel(&longest);
        let before = dir.contents();
        assert!(open_read_only(&dir.0, &longest).unwrap().is_none());
        assert!(open_writer(&dir.0, &longest).unwrap().is_none());
        assert_eq!(dir.contents(), before);
    }

    #[test]
    fn invalid_run_has_no_effect_even_with_matching_bytes() {
        let dir = Scratch::new("replacement-invalid-run");
        for run in ["", "../run", "run.with.dots", "rún", &"Z".repeat(65)] {
            dir.write_sentinel(run);
            let before = dir.contents();
            dir.both_refuse(run, IndexError::InvalidRun);
            assert_eq!(dir.contents(), before);
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_link_to_the_exact_sentinel_does_not_authorize_an_open() {
        let dir = Scratch::new("replacement-sentinel-link");
        let target = dir.0.join("foreign-marker");
        fs::write(&target, format!("{SENTINEL_PREFIX}{RUN}")).unwrap();
        std::os::unix::fs::symlink(&target, dir.0.join(STATE_FORMAT_MARKER)).unwrap();
        let before = dir.contents();
        dir.both_refuse(RUN, IndexError::SentinelMismatch);
        assert_eq!(dir.contents(), before);
        assert!(fs::symlink_metadata(dir.0.join(STATE_FORMAT_MARKER))
            .unwrap()
            .is_symlink());
    }

    #[cfg(unix)]
    #[test]
    fn both_openers_refuse_linked_index_files_before_changing_permissions() {
        use std::os::unix::fs::{symlink, PermissionsExt};

        for name in [RUN_INDEX, WAL, SHM, JOURNAL] {
            let dir = Scratch::new(name);
            drop(dir.initial_writer());
            let path = dir.0.join(name);
            let target = dir.0.join("foreign-target");
            if name == RUN_INDEX {
                fs::rename(&path, &target).unwrap();
            } else {
                if name != JOURNAL {
                    fs::remove_file(&path).unwrap();
                }
                fs::write(&target, b"not an index file").unwrap();
            }
            symlink(&target, &path).unwrap();
            dir.write_sentinel(RUN);
            fs::set_permissions(&target, fs::Permissions::from_mode(0o644)).unwrap();
            fs::set_permissions(dir.0.join(RUN_INDEX), fs::Permissions::from_mode(0o644)).unwrap();
            let before = dir.contents();
            dir.both_refuse(RUN, IndexError::UnsafeIndexFile);
            assert_eq!(dir.contents(), before);
            for path in [&target, &dir.0.join(RUN_INDEX)] {
                assert_eq!(
                    fs::metadata(path).unwrap().permissions().mode() & 0o777,
                    0o644
                );
            }
        }
    }

    #[test]
    fn both_openers_refuse_nonregular_index_files() {
        let dir = Scratch::new("replacement-nonregular-index-files");
        dir.write_sentinel(RUN);
        for name in [RUN_INDEX, WAL, SHM, JOURNAL] {
            let path = dir.0.join(name);
            fs::create_dir(&path).unwrap();
            let before = dir.entries();
            dir.both_refuse(RUN, IndexError::UnsafeIndexFile);
            assert_eq!(dir.entries(), before);
            assert!(path.is_dir());
            fs::remove_dir(path).unwrap();
        }
    }

    #[test]
    fn read_only_refuses_each_missing_wal_sidecar_without_creating_anything() {
        for (case, missing) in [&[WAL][..], &[SHM][..], &[WAL, SHM][..]]
            .into_iter()
            .enumerate()
        {
            let dir = Scratch::new(&format!("replacement-missing-sidecar-{case}"));
            let writer = dir.initial_writer();
            let session = BindIdentity::new("/imagined/project", "runner", "reserved");
            writer
                .record_session(&session_addr(&session), &session)
                .unwrap();
            drop(writer);
            dir.write_sentinel(RUN);
            for name in missing {
                fs::remove_file(dir.0.join(name)).unwrap();
            }
            let before = dir.contents();
            assert_eq!(
                open_read_only(&dir.0, RUN).err(),
                Some(IndexError::UnreadableIndex)
            );
            assert_eq!(dir.contents(), before);
        }
    }

    #[test]
    fn read_only_finds_a_wal_only_reservation_without_writing_any_file() {
        #[cfg(unix)]
        let name = "replacement stopped WAL %3F ?# ü";
        #[cfg(not(unix))]
        let name = "replacement stopped WAL %3F # ü";
        let dir = Scratch::new(name);
        let path = dir.0.join(RUN_INDEX);
        let writer = dir.initial_writer();
        writer
            .conn
            .lock()
            .unwrap()
            .execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")
            .unwrap();
        let checkpointed = fs::read(&path).unwrap();

        let session = BindIdentity::new("/imagined/project", "runner", "wal-only");
        writer
            .record_session(&session_addr(&session), &session)
            .unwrap();
        drop(writer);
        assert_eq!(
            fs::read(&path).unwrap(),
            checkpointed,
            "row must be only in the WAL"
        );
        let unmarked = dir.contents();
        let preview = open_preview(&dir.0).unwrap().unwrap();
        assert!(preview
            .holds_any_ref([agent_session_ref(&session).as_str()])
            .unwrap());
        drop(preview);
        assert_eq!(dir.contents(), unmarked);
        dir.write_sentinel(RUN);
        let before = dir.contents();
        assert!(!before[&OsString::from(WAL)].is_empty());
        assert!(!before[&OsString::from(SHM)].is_empty());

        assert!(matches!(
            SqliteStore::open(&path),
            Err(StoreError::MarkedStateRoot(_))
        ));
        assert!(matches!(
            SqliteStore::open_read_only(&path),
            Err(StoreError::MarkedStateRoot(_))
        ));
        assert_eq!(
            open_preview(&dir.0).err(),
            Some(IndexError::SentinelMismatch)
        );
        assert_eq!(dir.contents(), before);

        let index = open_read_only(&dir.0, RUN).unwrap().unwrap();
        let legacy = broca_core::session_refs::legacy_session_ref(
            &session.harness,
            session.project_root.to_str().unwrap(),
            &session.session,
        );
        assert!(index
            .holds_any_ref([agent_session_ref(&session).as_str()])
            .unwrap());
        assert!(index.holds_any_ref([legacy.as_str()]).unwrap());
        assert!(!index.holds_any_ref(["unreserved"]).unwrap());
        drop(index);
        assert_eq!(dir.contents(), before);
    }

    #[test]
    fn an_ambiguous_reference_is_reserved_without_attempting_repair() {
        use broca_records::session_storage::{session_storage_head, StorageClass};

        let dir = Scratch::new("replacement-ambiguous-refs");
        let first = BindIdentity::new("/imagined/one", "runner", "ambiguous");
        let second = BindIdentity::new("/imagined/two", "runner", "ambiguous");
        let writer = dir.initial_writer();
        assert_ne!(session_addr(&first), session_addr(&second));
        for session in [&first, &second] {
            writer
                .record_session(&session_addr(session), session)
                .unwrap();
        }
        drop(writer);

        // The ordinary repair would choose the only address with a stored head and write.
        let head = session_storage_head(&dir.0, StorageClass::Durable, &session_addr(&first));
        fs::create_dir_all(head.parent().unwrap()).unwrap();
        fs::write(head, b"a head only one address holds").unwrap();
        dir.write_sentinel(RUN);

        let index = open_read_only(&dir.0, RUN).unwrap().unwrap();
        let reference = agent_session_ref(&first);
        assert_eq!(reference, agent_session_ref(&second));
        assert!(index.holds_any_ref([reference.as_str()]).unwrap());
        let retained: i64 = index
            .0
            .conn
            .lock()
            .unwrap()
            .query_row(
                "SELECT count(*) FROM agent_data_session_ref_v2 WHERE session_ref=?1",
                [&reference],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(retained, 2);
    }

    #[test]
    fn writer_opens_an_existing_index_and_keeps_the_sentinel() {
        let dir = Scratch::new("replacement-writer");
        let writer = dir.initial_writer();
        let existing = BindIdentity::new("/imagined/one", "runner", "reserved-before");
        writer
            .record_session(&session_addr(&existing), &existing)
            .unwrap();
        drop(writer);
        dir.write_sentinel(RUN);

        let writer = open_writer(&dir.0, RUN).unwrap().unwrap();
        assert!(holds_any_ref(&writer, [agent_session_ref(&existing).as_str()]).unwrap());
        let added = BindIdentity::new("/imagined/two", "runner", "reserved-after");
        writer
            .record_session(&session_addr(&added), &added)
            .unwrap();
        drop(writer);

        assert_eq!(
            fs::read_to_string(dir.0.join(STATE_FORMAT_MARKER)).unwrap(),
            format!("{SENTINEL_PREFIX}{RUN}")
        );
        let index = open_read_only(&dir.0, RUN).unwrap().unwrap();
        assert!(index
            .holds_any_ref([agent_session_ref(&added).as_str()])
            .unwrap());
    }

    #[test]
    fn damaged_index_is_a_refusal_not_an_io_failure() {
        let dir = Scratch::new("replacement-damaged-index");
        dir.write_sentinel(RUN);
        fs::write(dir.0.join(RUN_INDEX), b"not a SQLite database").unwrap();
        let before = dir.contents();
        dir.both_refuse(RUN, IndexError::UnreadableIndex);
        assert_eq!(dir.contents(), before);
    }

    #[test]
    fn locked_index_is_an_io_failure_not_a_refusal() {
        let dir = Scratch::new("replacement-locked-index");
        let writer = dir.initial_writer();
        dir.write_sentinel(RUN);
        let conn = writer.conn.lock().unwrap();
        // A rollback-mode exclusive lock prevents even a read of the metadata row.
        conn.execute_batch("PRAGMA journal_mode=DELETE; BEGIN EXCLUSIVE")
            .unwrap();
        let before = dir.contents();
        assert_eq!(open_read_only(&dir.0, RUN).err(), Some(IndexError::Io));
        conn.execute_batch("ROLLBACK").unwrap();
        assert!(open_read_only(&dir.0, RUN).unwrap().is_some());
        assert_eq!(dir.contents(), before);
    }
}
