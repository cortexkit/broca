use std::path::PathBuf;
use std::time::{Duration, SystemTime};

use futures::executor::block_on;

use super::{
    prune_versions, BackendError, LocalBackend, SessionAddr, SessionBackend, HEAD_VERSION_KEEP_MS,
};
use crate::codec::hex;

fn root() -> PathBuf {
    std::env::temp_dir().join(format!(
        "broca-backend-{}",
        hex(&crate::keys::random_id().0)
    ))
}

fn addr() -> SessionAddr {
    SessionAddr("0123456789abcdef".into())
}

#[test]
fn absent_restore_key_fence_reserves_a_headless_address_and_leaves_with_deleted_files() {
    let root = root();
    let address = addr();
    let backend = LocalBackend::new(&root);
    block_on(async {
        backend
            .write_head(&address, b"test head", None, 1)
            .await
            .unwrap();
        backend.mark_restore_key_absent(&address).unwrap();
        assert!(backend.restore_key_absent(&address).unwrap());
        backend.delete_session(&address, 1).await.unwrap();
        assert!(!backend.restore_key_absent(&address).unwrap());

        let heads = root.join("heads").join(&address.0);
        std::fs::create_dir_all(&heads).unwrap();
        backend.mark_restore_key_absent(&address).unwrap();
        assert!(!heads.join("head").exists());
        assert!(matches!(
            backend.read_head(&address).await,
            Err(error) if error.restore_key_absent()
        ));
        assert!(matches!(
            backend.write_head(&address, b"new chat", None, 1).await,
            Err(error) if error.restore_key_absent()
        ));
        assert!(!heads.join("head").exists());
    });
    drop(backend);
    broca_test_support::remove_rig_dir(root);
}

#[cfg(feature = "fs-override")]
#[test]
fn a_partial_recursive_removal_leaves_the_deleting_head_for_the_next_pass() {
    use std::io;
    let root = root();
    let address = addr();
    let backend = LocalBackend::new(&root);
    let heads = root.join("heads").join(&address.0);
    let deleting = heads.join("head.deleting");
    let versions = heads.join("v");
    std::fs::create_dir_all(&versions).unwrap();
    std::fs::write(&deleting, b"deletion witness").unwrap();
    std::fs::write(versions.join("lost"), b"prior version").unwrap();
    std::fs::write(versions.join("saved"), b"other prior version").unwrap();
    super::folders::BEFORE_REMOVE.with(|hook| {
        let (heads, deleting, versions) = (heads.clone(), deleting.clone(), versions.clone());
        *hook.borrow_mut() = Some(Box::new(move |path| {
            let first = if path == heads {
                // A recursive delete is allowed to visit the witness before its siblings.
                deleting.clone()
            } else if path == versions {
                versions.join("lost")
            } else {
                return Ok(());
            };
            std::fs::remove_file(first)?;
            Err(io::Error::other("interrupted recursive removal"))
        }));
    });
    let result = backend.finish_deletion(&address);
    super::folders::BEFORE_REMOVE.with(|hook| hook.borrow_mut().take());
    assert!(
        matches!(result, Err(BackendError::Io(error)) if error.to_string() == "interrupted recursive removal")
    );
    assert_eq!(std::fs::read(&deleting).unwrap(), b"deletion witness");
    assert!(!versions.join("lost").exists());
    assert!(versions.join("saved").exists());
    assert!(backend.finish_deletion(&address).unwrap());
    assert!(!heads.exists());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn cold_log_reads_need_no_write_access_and_do_not_block_later_writes() {
    use std::io::Write;
    let root = root();
    let s = addr();
    let log = crate::keys::random_id();
    block_on(async {
        let writer = LocalBackend::new(&root);
        writer.write_head(&s, b"head", None, 1).await.unwrap();
        writer.create_log(&s, &log, 1).await.unwrap();
        writer
            .append_log(&s, &log, b"abc", 0, 1, true)
            .await
            .unwrap();
        drop(writer);

        for inspect_length_first in [true, false] {
            let backend = LocalBackend::new(&root);
            if inspect_length_first {
                assert_eq!(backend.log_end(&s, &log).await.unwrap(), 3);
            }
            assert_eq!(backend.read_log(&s, &log, 0..3).await.unwrap(), b"abc");
            // Check the actual descriptor even when the test runs as the file owner or root.
            backend
                .with_log(&s, &log, |file| {
                    assert!(file.write_all(b"unexpected").is_err());
                    Ok(())
                })
                .unwrap();
            if inspect_length_first {
                backend
                    .append_log(&s, &log, b"d", 3, 1, true)
                    .await
                    .unwrap();
                backend.truncate_log(&s, &log, 3, 4, 1).await.unwrap();
            } else {
                backend.truncate_log(&s, &log, 2, 3, 1).await.unwrap();
                backend
                    .append_log(&s, &log, b"c", 2, 1, true)
                    .await
                    .unwrap();
            }
            assert_eq!(backend.read_log(&s, &log, 0..3).await.unwrap(), b"abc");
        }
    });
    std::fs::remove_dir_all(root).unwrap();
}

/// Every open of a session makes a backend of its own (`StoreRuntime::backend`), so the locks one
/// chat's backend holds over its disk work can't keep another chat waiting.
#[test]
fn a_backend_busy_with_one_chat_does_not_hold_up_another_backend_of_the_root() {
    let root = root();
    let s = addr();
    let log = crate::keys::random_id();
    let busy = LocalBackend::new(&root);
    block_on(async {
        busy.write_head(&s, b"head", None, 1).await.unwrap();
        busy.create_log(&s, &log, 1).await.unwrap();
    });
    let _fences = busy.fences.lock().unwrap();
    busy.with_log(&s, &log, |_| {
        assert!(busy.open_logs.try_lock().is_err());
        let other = SessionAddr("fedcba9876543210".into());
        let backend = LocalBackend::new(&root);
        block_on(async {
            backend.write_head(&other, b"head", None, 1).await.unwrap();
            backend.create_log(&other, &log, 1).await.unwrap();
            backend
                .append_log(&other, &log, b"abc", 0, 1, true)
                .await
                .unwrap();
            assert_eq!(backend.read_log(&other, &log, 0..3).await.unwrap(), b"abc");
        });
        Ok(())
    })
    .unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

thread_local! {
    static SECTIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Every change that waits for the disk runs in one section of the host's, however many files and
/// folders it flushes. A read and an append without a barrier enter none.
#[test]
fn a_change_that_waits_for_the_disk_is_one_blocking_section() {
    use crate::codec::Id128;

    fn counted(work: &mut dyn FnMut()) {
        SECTIONS.set(SECTIONS.get() + 1);
        work();
    }
    let root = root();
    let backend = LocalBackend::new(&root).with_blocking_section(counted);
    let (s, log, change) = (addr(), Id128([1; 16]), Id128([7; 16]));
    let object = format!("{}/pages/00", hex(&change.0));
    SECTIONS.set(0);
    block_on(async {
        backend.write_head(&s, b"head", None, 1).await.unwrap();
        assert_eq!(SECTIONS.take(), 1, "a head commit");
        backend.create_log(&s, &log, 1).await.unwrap();
        assert_eq!(SECTIONS.take(), 1, "a new log");
        let end = backend.append_log(&s, &log, b"abc", 0, 1, true).await;
        assert_eq!(end.unwrap(), 3);
        assert_eq!(SECTIONS.take(), 1, "an append with a barrier");
        let end = backend.append_log(&s, &log, b"def", 3, 1, false).await;
        assert_eq!(end.unwrap(), 6);
        assert_eq!(SECTIONS.take(), 0, "an append without a barrier");
        assert!(backend.read_head(&s).await.unwrap().is_some());
        assert_eq!(backend.read_log(&s, &log, 0..6).await.unwrap(), b"abcdef");
        assert_eq!(SECTIONS.take(), 0, "reads of the head and the log");
        backend.truncate_log(&s, &log, 3, 6, 1).await.unwrap();
        assert_eq!(SECTIONS.take(), 1, "a cut of the log");
        backend.put_object(&s, &object, b"page", 1).await.unwrap();
        assert_eq!(SECTIONS.take(), 1, "an object");
        backend.sync_objects(&s, &change, 1).await.unwrap();
        assert_eq!(SECTIONS.take(), 1, "the names of a change's objects");
        backend.delete_object(&s, &object, 1).await.unwrap();
        assert_eq!(SECTIONS.take(), 1, "the deletion of an object");
        backend.delete_change(&s, &change, 1).await.unwrap();
        assert_eq!(SECTIONS.take(), 1, "the deletion of a change's objects");
        backend.delete_log(&s, &log, 1).await.unwrap();
        assert_eq!(SECTIONS.take(), 1, "the deletion of a log");
        backend.put_setup("aa", b"part").await.unwrap();
        assert_eq!(SECTIONS.take(), 1, "a setup part");
        assert!(backend.get_setup("aa").await.unwrap().is_some());
        assert_eq!(SECTIONS.take(), 0, "a read of a setup part");
        // Refused inside its section, a change reports the refusal as it does without one.
        assert!(matches!(
            backend.write_head(&s, b"late", Some(4), 5).await,
            Err(BackendError::Fenced)
        ));
        assert_eq!(SECTIONS.take(), 1, "a refused head commit");
        backend.delete_session(&s, 1).await.unwrap();
        assert_eq!(SECTIONS.take(), 1, "the deletion of a session");
    });
    std::fs::remove_dir_all(root).unwrap();
}

fn versions_dir(root: &std::path::Path) -> PathBuf {
    root.join("heads").join(&addr().0).join("v")
}

#[test]
fn finishing_a_deletion_never_treats_an_unreadable_head_as_absent() {
    let root = root();
    let backend = LocalBackend::new(&root);
    let address = addr();
    block_on(backend.write_head(&address, b"old head", None, 1)).unwrap();
    let heads = backend.head_dir(&address);
    let head = heads.join("head");
    let witness = heads.join(super::DELETING);
    std::fs::rename(&head, &witness).unwrap();
    std::fs::create_dir(&head).unwrap();
    assert!(!backend.finish_deletion(&address).unwrap());
    assert!(versions_dir(&root).join("1").exists());
    assert!(witness.exists());
    std::fs::remove_dir(head).unwrap();
    assert!(backend.finish_deletion(&address).unwrap());
    assert!(!heads.exists());
    std::fs::remove_dir_all(root).unwrap();
}

/// Sets the time version `version`'s file was written to `age` before now.
fn written_ago(root: &std::path::Path, version: u64, age: Duration) {
    std::fs::File::options()
        .write(true)
        .open(versions_dir(root).join(version.to_string()))
        .unwrap()
        .set_modified(SystemTime::now() - age)
        .unwrap();
}

/// Every head write also leaves that version as its own file, read back byte for byte, while
/// `head` holds only the newest.
#[test]
fn every_head_written_is_kept_as_its_own_version() {
    let root = root();
    let backend = LocalBackend::new(&root);
    block_on(async {
        backend.write_head(&addr(), b"one", None, 1).await.unwrap();
        backend
            .write_head(&addr(), b"two", Some(1), 2)
            .await
            .unwrap();
        backend
            .write_head(&addr(), b"five", Some(2), 5)
            .await
            .unwrap();
        assert_eq!(backend.head_versions(&addr()).unwrap(), [1, 2, 5]);
        assert_eq!(
            backend.read_head_version(&addr(), 1).unwrap().unwrap(),
            b"one"
        );
        assert_eq!(
            backend.read_head_version(&addr(), 2).unwrap().unwrap(),
            b"two"
        );
        assert_eq!(backend.read_head_version(&addr(), 3).unwrap(), None);
        assert_eq!(
            backend.read_head(&addr()).await.unwrap(),
            Some((b"five".to_vec(), 5))
        );
        // A refused write leaves no version behind.
        assert!(matches!(
            backend.write_head(&addr(), b"late", Some(2), 3).await,
            Err(BackendError::Fenced)
        ));
        assert_eq!(backend.head_versions(&addr()).unwrap(), [1, 2, 5]);
    });
    // A version file holding another version than its name says is damage.
    std::fs::copy(versions_dir(&root).join("1"), versions_dir(&root).join("4")).unwrap();
    assert!(matches!(
        backend.read_head_version(&addr(), 4),
        Err(BackendError::Corrupt(_))
    ));
    std::fs::remove_dir_all(&root).unwrap();
}

/// A version goes once the version after it has existed for a day; younger ones stay, and the
/// newest two stay however old they are.
#[test]
fn a_version_goes_a_day_after_the_next_and_the_newest_two_stay() {
    let root = root();
    let backend = LocalBackend::new(&root);
    let day = Duration::from_millis(HEAD_VERSION_KEEP_MS);
    let hour = Duration::from_secs(3600);
    block_on(async {
        for version in 1..=4 {
            let expected = (version > 1).then(|| version - 1);
            backend
                .write_head(&addr(), b"h", expected, version)
                .await
                .unwrap();
        }
        // Version 2 was written over a day ago, so version 1 is due; version 3 is an hour old,
        // so version 2 isn't yet.
        written_ago(&root, 2, day + hour);
        written_ago(&root, 3, hour);
        backend.write_head(&addr(), b"h", Some(4), 5).await.unwrap();
        assert_eq!(backend.head_versions(&addr()).unwrap(), [2, 3, 4, 5]);
        // A version whose next one is a day old is due.
        for version in [3, 4, 5] {
            written_ago(&root, version, day);
        }
        backend.write_head(&addr(), b"h", Some(5), 6).await.unwrap();
        assert_eq!(backend.head_versions(&addr()).unwrap(), [5, 6]);
    });
    // However old, the newest two stay.
    let years = SystemTime::now() + 1000 * day;
    assert_eq!(prune_versions(&versions_dir(&root), years).unwrap(), 0);
    assert_eq!(backend.head_versions(&addr()).unwrap(), [5, 6]);
    std::fs::remove_dir_all(&root).unwrap();
}

#[cfg(unix)]
fn assert_mode(path: &std::path::Path, expected: u32) {
    use std::os::unix::fs::PermissionsExt;

    assert_eq!(
        std::fs::metadata(path).unwrap().permissions().mode() & 0o777,
        expected,
        "unexpected mode for {}",
        path.display()
    );
}

#[cfg(unix)]
#[test]
fn local_backend_creates_owner_only_files_and_folders() {
    use std::os::unix::fs::PermissionsExt;

    let parent = root();
    std::fs::create_dir_all(&parent).unwrap();
    std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o755)).unwrap();
    // A move stages a session in its own backend root, with the same layout as a live store.
    for relative in ["session-store", "session-store-moves/staging/move"] {
        let root = parent.join(relative);
        let backend = LocalBackend::new(&root);
        let log = crate::codec::Id128([7; 16]);
        let object = format!("{}/pages/00", hex(&log.0));
        block_on(async {
            backend.write_head(&addr(), b"one", None, 1).await.unwrap();
            backend
                .write_head(&addr(), b"two", Some(1), 2)
                .await
                .unwrap();
            backend.create_log(&addr(), &log, 2).await.unwrap();
            backend
                .append_log(&addr(), &log, b"log tail", 0, 2, true)
                .await
                .unwrap();
            backend
                .put_object(&addr(), &object, b"object", 2)
                .await
                .unwrap();
            backend.put_setup("aa", b"encrypted setup").await.unwrap();
            backend.put_setup("plain/bb", b"plain setup").await.unwrap();
        });
        let cut = backend.cut_log(&addr(), &log, 3, 123).unwrap();
        assert_eq!(std::fs::read(&cut).unwrap(), b" tail");
        let head = backend.head_dir(&addr());
        let objects = backend.object_dir(&addr());
        for dir in [
            root.clone(),
            root.join("heads"),
            head.clone(),
            head.join("v"),
            root.join("logs"),
            backend.log_dir(&addr()),
            root.join("objects"),
            objects.clone(),
            objects.join(hex(&log.0)),
            objects.join(hex(&log.0)).join("pages"),
            root.join("setup"),
            root.join("setup-plain"),
        ] {
            assert_mode(&dir, 0o700);
        }
        for file in [
            head.join("head"),
            head.join("v/1"),
            head.join("v/2"),
            backend.log_path(&addr(), &log),
            objects.join(&object),
            root.join("setup/aa"),
            root.join("setup-plain/bb"),
            cut,
        ] {
            assert_mode(&file, 0o600);
        }
    }
    assert_mode(&parent.join("session-store-moves"), 0o700);
    assert_mode(&parent.join("session-store-moves/staging"), 0o700);
    // Creation must not narrow a shared ancestor that the backend did not create.
    assert_mode(&parent, 0o755);
    std::fs::remove_dir_all(&parent).unwrap();
}

#[cfg(unix)]
#[test]
fn local_backend_temporary_files_are_owner_only_before_rename() {
    let root = root();
    for (folder, temp, name, is_head) in [
        ("heads/session", "head.tmp", "head", true),
        ("heads/session/v", ".1.tmp", "1", true),
        ("setup", ".aa.123.tmp", "aa", false),
        ("setup-plain", ".bb.456.tmp", "bb", false),
    ] {
        let dir = root.join(folder);
        // A directory at the destination makes rename fail, leaving the temporary file intact.
        std::fs::create_dir_all(dir.join(name)).unwrap();
        let result = if is_head {
            super::write_head_file(&addr(), &dir, temp, name, 1, b"private")
        } else {
            super::write_file(&dir, temp, name, &[b"private"], None)
        };
        assert!(result.is_err(), "rename onto a directory must fail");
        let path = dir.join(temp);
        assert_mode(&path, 0o600);
        let expected = if is_head {
            [1_u64.to_le_bytes().as_slice(), b"private"].concat()
        } else {
            b"private".to_vec()
        };
        assert_eq!(std::fs::read(path).unwrap(), expected);
    }
    std::fs::remove_dir_all(&root).unwrap();
}

/// Folders are created whole, and a retry keeps the same directory tree.
#[test]
fn new_folders_are_created_with_their_parents() {
    let root = broca_test_support::scratch_root()
        .join(format!("create-dir-durably-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let backend = LocalBackend::new(&root);
    let dir = root.join("heads/addr/v");
    backend.create_dir_durably(&dir).unwrap();
    assert!(dir.is_dir());
    backend.create_dir_durably(&dir).unwrap();
    backend
        .create_dir_durably(&root.join("heads/other"))
        .unwrap();
    assert!(root.join("heads/other").is_dir());
    std::fs::remove_dir_all(&root).unwrap();
}

#[cfg(any(unix, windows))]
mod namespace_barriers {
    use super::*;
    use std::cell::RefCell;
    use std::path::Path;

    struct DirectorySyncs {
        entry: PathBuf,
        // Whether the watched entry exists when each directory barrier completes.
        calls: Vec<(PathBuf, bool)>,
    }

    thread_local! {
        static DIR_SYNCS: RefCell<Option<DirectorySyncs>> = const { RefCell::new(None) };
    }

    pub(in super::super) fn observe_dir_sync(dir: &Path) {
        DIR_SYNCS.with_borrow_mut(|trace| {
            if let Some(trace) = trace {
                trace.calls.push((dir.to_owned(), trace.entry.exists()));
            }
        });
    }

    fn trace_dir_syncs(entry: PathBuf, operation: impl FnOnce()) -> Vec<(PathBuf, bool)> {
        DIR_SYNCS.set(Some(DirectorySyncs {
            entry,
            calls: Vec::new(),
        }));
        operation();
        DIR_SYNCS.take().unwrap().calls
    }

    #[cfg(feature = "fs-override")]
    #[test]
    fn older_head_versions_are_gone_and_synced_before_the_deleting_head_is_unlinked() {
        use std::io;
        for unlink_witness in [false, true] {
            let root = root();
            let address = addr();
            let backend = LocalBackend::new(&root);
            block_on(backend.write_head(&address, b"older head", None, 1)).unwrap();
            block_on(backend.write_head(&address, b"current head", Some(1), 2)).unwrap();
            let heads = root.join("heads").join(&address.0);
            let versions = heads.join("v");
            assert!(versions.join("1").is_file());

            super::super::folders::BEFORE_REMOVE.with(|hook| {
                let heads = heads.clone();
                *hook.borrow_mut() = Some(Box::new(move |path| {
                    if path != heads {
                        return Ok(());
                    }
                    if unlink_witness {
                        // The recursive removal can unlink the deleting head and then fail.
                        std::fs::remove_file(heads.join("head.deleting"))?;
                    }
                    Err(io::Error::other("interrupted at the deleting head"))
                }));
            });
            let syncs = trace_dir_syncs(versions.clone(), || {
                let result = block_on(backend.delete_session(&address, 2));
                assert!(
                    matches!(result, Err(BackendError::Io(error)) if error.to_string() == "interrupted at the deleting head")
                );
            });
            super::super::folders::BEFORE_REMOVE.with(|hook| hook.borrow_mut().take());
            drop(backend);

            let reopened = LocalBackend::new(&root);
            let (live, interrupted) = reopened.stored_sessions_and_deletions().unwrap();
            assert!(live.is_empty());
            if unlink_witness {
                assert!(interrupted.is_empty());
                assert!(!reopened.finish_deletion(&address).unwrap());
            } else {
                assert_eq!(interrupted.as_slice(), std::slice::from_ref(&address));
                assert!(reopened.finish_deletion(&interrupted[0]).unwrap());
                assert!(!heads.exists());
            }
            assert!(
                !versions.exists(),
                "no previous version can be left without a deleting head"
            );
            assert!(
                syncs.contains(&(heads, false)),
                "the head directory was not synced after removing the old versions"
            );
            assert_eq!(
                reopened.stored_sessions_and_deletions().unwrap(),
                (vec![], vec![])
            );
            std::fs::remove_dir_all(root).unwrap();
        }
    }

    #[test]
    fn first_setup_part_syncs_the_class_root_and_setup_folder() {
        let root = root();
        std::fs::create_dir(&root).unwrap();
        let backend = LocalBackend::new(&root);
        let setup = root.join("setup-plain");
        let calls = trace_dir_syncs(setup.join("aa"), || {
            block_on(backend.put_setup("plain/aa", b"part")).unwrap();
        });
        std::fs::remove_dir_all(&root).unwrap();
        let parent = root.parent().unwrap().to_owned();
        assert_eq!(calls, [(root, false), (parent, false), (setup, true)]);
    }

    #[test]
    fn already_renamed_setup_part_syncs_its_folder_before_returning() {
        let root = root();
        let setup = root.join("setup");
        std::fs::create_dir_all(&setup).unwrap();
        // Another writer has created the folder and renamed a synced file without paying the
        // directory barriers yet.
        let entry = setup.join("aa");
        let temporary = setup.join(".aa.tmp");
        std::fs::write(&temporary, b"part").unwrap();
        crate::durable::sync_file(&temporary).unwrap();
        std::fs::rename(&temporary, &entry).unwrap();
        let backend = LocalBackend::new(&root);
        let calls = trace_dir_syncs(entry.clone(), || {
            block_on(backend.put_setup("aa", b"part")).unwrap();
        });
        let repeat = trace_dir_syncs(entry, || {
            block_on(backend.put_setup("aa", b"part")).unwrap();
        });
        std::fs::remove_dir_all(&root).unwrap();
        let parent = root.parent().unwrap().to_owned();
        assert_eq!(calls, [(root, true), (parent, true), (setup.clone(), true)]);
        assert_eq!(repeat, [(setup, true)]);
    }

    fn synced_directories(fixture: &Path, operation: impl FnOnce()) -> Vec<PathBuf> {
        trace_dir_syncs(fixture.to_owned(), operation)
            .into_iter()
            .map(|(dir, _)| dir)
            .collect()
    }

    #[test]
    fn repeated_writes_sync_only_their_own_directory_entries() {
        use crate::codec::Id128;

        let root = root();
        let backend = LocalBackend::new(&root);
        let addr = addr();
        let change = Id128([7; 16]);
        let first_object = format!("{}/pages/00", hex(&change.0));
        let second_object = format!("{}/pages/01", hex(&change.0));
        block_on(async {
            backend.write_head(&addr, b"head", None, 1).await.unwrap();
            backend.create_log(&addr, &Id128([1; 16]), 1).await.unwrap();
            backend
                .put_object(&addr, &first_object, b"one", 1)
                .await
                .unwrap();
        });

        let head = synced_directories(&root, || {
            block_on(backend.write_head(&addr, b"updated", Some(1), 2)).unwrap();
        });
        let log = synced_directories(&root, || {
            block_on(backend.create_log(&addr, &Id128([2; 16]), 2)).unwrap();
        });
        let object = synced_directories(&root, || {
            block_on(backend.put_object(&addr, &second_object, b"two", 2)).unwrap();
        });
        let cold_head = synced_directories(&root, || {
            let reopened = LocalBackend::new(&root);
            block_on(reopened.write_head(&addr, b"reopened", Some(2), 3)).unwrap();
        });
        std::fs::remove_dir_all(&root).unwrap();

        // A head has two published names, a new log has one, and object names are synced
        // separately by sync_objects. None of these needs to re-sync an already durable folder.
        assert_eq!(head, [versions_dir(&root), backend.head_dir(&addr)]);
        assert_eq!(log, [backend.log_dir(&addr)]);
        assert!(
            object.is_empty(),
            "unexpected object directory syncs: {object:?}"
        );
        // Nor does another backend of the process, such as the chat's next open.
        assert_eq!(cold_head, [versions_dir(&root), backend.head_dir(&addr)]);
    }

    /// The chats of a root share its folders. A second chat's names need the sync of the two
    /// folders that got a new name, and of nothing above them.
    #[test]
    fn a_second_chat_syncs_only_the_folders_its_names_are_new_in() {
        use crate::codec::Id128;

        let root = root();
        let open = |s: &SessionAddr| {
            let backend = LocalBackend::new(&root);
            let calls = synced_directories(&root, || {
                block_on(async {
                    backend.write_head(s, b"head", None, 1).await.unwrap();
                    backend.create_log(s, &Id128([1; 16]), 1).await.unwrap();
                });
            });
            (backend, calls)
        };
        let (_, first) = open(&addr());
        let other = SessionAddr("fedcba9876543210".into());
        let (backend, second) = open(&other);
        let state_root = root.parent().unwrap().to_owned();
        assert!(first.contains(&root) && first.contains(&state_root));
        let heads = backend.head_dir(&other);
        assert_eq!(
            second,
            [
                heads.clone(),
                root.join("heads"),
                heads.join("v"),
                heads,
                root.join("logs"),
                backend.log_dir(&other),
            ]
        );
        std::fs::remove_dir_all(&root).unwrap();
    }

    /// A folder that someone else removed and made again under the same name has a new name to
    /// make durable, though this process synced the first one.
    #[test]
    fn a_folder_made_anew_outside_this_process_is_synced_again() {
        let root = root();
        let backend = LocalBackend::new(&root);
        block_on(backend.write_head(&addr(), b"head", None, 1)).unwrap();
        let heads = root.join("heads");
        // Kept, so that the new folder can't get the old one's inode.
        let kept = root.join("kept");
        std::fs::rename(&heads, &kept).unwrap();
        std::fs::create_dir(&heads).unwrap();
        let calls = synced_directories(&root, || {
            block_on(LocalBackend::new(&root).write_head(&addr(), b"head", None, 1)).unwrap();
        });
        std::fs::remove_dir_all(&root).unwrap();
        assert!(calls.contains(&heads) && calls.contains(&root), "{calls:?}");
    }

    /// A name counts as durable only once every sync it needs has succeeded: after a failed one the
    /// next writer syncs again, though the folder is there.
    #[cfg(unix)]
    #[test]
    fn a_folder_whose_sync_failed_is_synced_by_the_next_writer() {
        use super::super::folders;
        use std::os::unix::fs::PermissionsExt;

        let root = root();
        let shared = root.join("shared");
        std::fs::create_dir_all(&shared).unwrap();
        let allow = |mode| {
            std::fs::set_permissions(&shared, std::fs::Permissions::from_mode(mode)).unwrap();
        };
        // Names can be made in it, but it can't be opened to be synced.
        allow(0o300);
        let as_administrator = std::fs::File::open(&shared).is_ok();
        let chat = shared.join("chat");
        let failed = folders::create_durably(&root, &[&chat]);
        allow(0o700);
        assert!(chat.is_dir());
        let calls = synced_directories(&root, || {
            folders::create_durably(&root, &[&chat]).unwrap();
        });
        std::fs::remove_dir_all(&root).unwrap();
        // An administrator may open it all the same, so there the sync doesn't fail.
        if !as_administrator {
            assert!(failed.is_err());
            assert!(calls.contains(&shared), "{calls:?}");
        }
    }

    #[test]
    fn a_deleted_subtree_does_not_keep_its_directory_barriers() {
        use crate::codec::Id128;

        let root = root();
        let backend = LocalBackend::new(&root);
        let addr = addr();
        let change = Id128([7; 16]);
        let object = format!("{}/pages/00", hex(&change.0));
        let path = backend.object_path(&addr, &object).unwrap();
        let dir = path.parent().unwrap();
        block_on(async {
            backend.write_head(&addr, b"head", None, 1).await.unwrap();
            backend
                .put_object(&addr, &object, b"first", 1)
                .await
                .unwrap();
            backend.delete_change(&addr, &change, 1).await.unwrap();
        });
        // A retry can find the removed path visible again before its new entries are synced.
        std::fs::create_dir_all(dir).unwrap();
        let calls = synced_directories(&root, || {
            block_on(backend.put_object(&addr, &object, b"second", 1)).unwrap();
        });
        block_on(backend.delete_session(&addr, 1)).unwrap();
        let head = backend.head_dir(&addr);
        std::fs::create_dir_all(versions_dir(&root)).unwrap();
        let new_head = synced_directories(&root, || {
            block_on(backend.write_head(&addr, b"new", None, 1)).unwrap();
        });
        std::fs::remove_dir_all(&root).unwrap();

        assert!(calls.contains(&dir.parent().unwrap().to_owned()));
        assert!(new_head.contains(&head.parent().unwrap().to_owned()));
    }

    #[test]
    fn a_retried_creation_keeps_inherited_directories_after_namespace_loss() {
        use crate::head::SessionTriple;
        use crate::keys::DeploymentKey;
        use crate::session::Session;

        for interrupted_at in [
            "logs/0123456789abcdef",
            "heads/0123456789abcdef",
            "logs",
            "",
        ] {
            let fixture = root();
            let store = fixture.join("store");
            // These names are visible after the first process died in mkdir, but they have not
            // been synced in their parents. In the last case, only the store root was created.
            let visible = store.join(interrupted_at);
            std::fs::create_dir_all(&visible).unwrap();
            let at_risk: Vec<_> = if interrupted_at.is_empty() {
                vec![store.as_path()]
            } else {
                visible
                    .ancestors()
                    .take_while(|path| *path != store)
                    .collect()
            };
            let triple = SessionTriple {
                project_root: "project".into(),
                harness: "test".into(),
                session: "retry".into(),
            };
            let deployment = DeploymentKey::unloaded(None);
            let calls = trace_dir_syncs(visible.clone(), || {
                block_on(Session::create(
                    LocalBackend::new(&store),
                    addr(),
                    triple.clone(),
                    &deployment,
                    false,
                ))
                .unwrap();
            });
            // Model a subsequent power loss by discarding any of those directory entries whose
            // parent the successful retry did not sync. Start at the deepest entry so removing
            // a parent never hides an unchecked child.
            let mut lost = Vec::new();
            for entry in at_risk {
                let parent = entry.parent().unwrap();
                if !calls.iter().any(|(dir, _)| dir == parent) {
                    std::fs::remove_dir_all(entry).unwrap();
                    lost.push(entry);
                }
            }
            let reopen_error = block_on(Session::load(
                LocalBackend::new(&store),
                addr(),
                &triple,
                &deployment,
            ))
            .err();
            std::fs::remove_dir_all(&fixture).unwrap();
            assert!(
                lost.is_empty() && reopen_error.is_none(),
                "retry after mkdir of {visible:?} lost {lost:?}: {reopen_error:?}"
            );
        }
    }

    #[test]
    fn delete_object_syncs_its_own_folder_after_unlinking() {
        assert_delete_object_barrier(false);
    }

    #[test]
    fn delete_object_retry_syncs_the_parent_of_an_absent_object() {
        assert_delete_object_barrier(true);
    }

    fn assert_delete_object_barrier(unlinked_before_call: bool) {
        let root = root();
        let backend = LocalBackend::new(&root);
        let addr = addr();
        let name = format!("{}/pages/00", hex(&[7; 16]));
        let entry = backend.object_path(&addr, &name).unwrap();
        let dir = entry.parent().unwrap().to_owned();
        block_on(async {
            backend.write_head(&addr, b"head", None, 1).await.unwrap();
            backend
                .put_object(&addr, &name, b"object", 1)
                .await
                .unwrap();
        });
        if unlinked_before_call {
            // The earlier collection stopped after the unlink but before the directory barrier.
            std::fs::remove_file(&entry).unwrap();
        }
        let calls = trace_dir_syncs(entry, || {
            block_on(backend.delete_object(&addr, &name, 1)).unwrap();
        });
        std::fs::remove_dir_all(&root).unwrap();
        assert_eq!(calls, [(dir, false)]);
    }
}

#[cfg(any(unix, windows))]
pub(super) use namespace_barriers::observe_dir_sync;
