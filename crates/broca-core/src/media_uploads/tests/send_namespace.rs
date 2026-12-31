use super::*;
use crate::media_uploads::namespace::test_hooks::{with_hook, Point};
use std::cell::Cell;
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};

const PAYLOAD: &[u8] = b"private staged payload";

fn committed(uploads: &Uploads, owner: &BindIdentity) -> (String, wire::UploadCommitReply) {
    let id = uploads
        .begin(owner, &request(PAYLOAD), 0)
        .unwrap()
        .upload_id;
    uploads.append_strict(owner, &id, 0, PAYLOAD, 0).unwrap();
    let declaration = uploads.commit(owner, &id, 0).unwrap();
    (id, declaration)
}

fn answer(
    outcome: UploadStaging<CommittedUploadForSend>,
) -> Result<CommittedUploadForSend, UploadError> {
    match outcome {
        UploadStaging::Answer(answer) => answer,
        UploadStaging::Miss { .. } => panic!("expected a staging answer"),
    }
}

fn reader_tag(uploads: &Uploads, owner: &BindIdentity, id: &str) -> String {
    match uploads.read_committed_with_link(owner, id, RETENTION_SECONDS) {
        UploadStaging::Miss { tag: Some(tag), .. } => tag,
        _ => panic!("expected the reader to find the namespace"),
    }
}

fn assert_store_failed(outcome: UploadStaging<CommittedUploadForSend>) {
    let error = answer(outcome).unwrap_err();
    assert_eq!(error.code, "upload_store_failed");
    assert_eq!(error.error_class(), broca_protocol::ErrorClass::Transient);
}

#[test]
fn first_send_publishes_origin_and_returns_the_original_commit() {
    let (_, uploads) = fixture();
    let owner = identity();
    let (id, declaration) = committed(&uploads, &owner);
    let origin = uploads.root.join("origin");
    assert!(matches!(
        uploads.read_committed_with_link(&owner, &id, 0),
        UploadStaging::Answer(Ok(_))
    ));
    assert!(!origin.exists());

    let outcome = uploads.read_committed_for_send(&owner, &id, 0);
    let debug = format!("{outcome:?}");
    let sent = answer(outcome).unwrap();
    assert!(sent.declaration == declaration);
    assert!(sent.bytes == PAYLOAD);
    assert!(sent.tag == reader_tag(&uploads, &owner, &id));
    let namespace = fs::read(&origin).unwrap();
    assert_eq!(namespace.len(), 16);
    assert!(!uploads.root.join("origin.tmp").exists());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(&origin).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
    let miss = uploads.read_committed_for_send(&owner, &id, RETENTION_SECONDS);
    assert!(
        matches!(&miss, UploadStaging::Miss { kind: UploadMissKind::Eligible, tag: Some(tag), staging: Err(error) } if tag == &sent.tag && error.code == "upload_gone")
    );
    for debug in [debug, format!("{sent:?}"), format!("{miss:?}")] {
        for secret in [
            &id,
            &sent.tag,
            &format!("{PAYLOAD:?}"),
            &format!("{namespace:?}"),
        ] {
            assert!(!debug.contains(secret));
        }
    }
}

#[test]
fn existing_origin_is_reused_and_confirmed_once_per_root() {
    let (root, uploads) = fixture();
    let owner = identity();
    let (id, _) = committed(&uploads, &owner);
    let origin = uploads.root.join("origin");
    let original = [0x93; 16];
    broca_owner_only::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&origin)
        .unwrap()
        .write_all(&original)
        .unwrap();
    let tag = reader_tag(&uploads, &owner, &id);
    let syncs = Rc::new(Cell::new(0));
    let count = syncs.clone();
    with_hook(
        move |point| {
            if point == Point::DirectorySync {
                count.set(count.get() + 1);
            }
            Ok(())
        },
        || {
            for handle in [uploads, Uploads::at(&root.join("media-uploads/.."))] {
                let sent = answer(handle.read_committed_for_send(&owner, &id, 0)).unwrap();
                assert!(sent.tag == tag);
            }
        },
    );
    assert_eq!(syncs.get(), 1);
    assert!(fs::read(origin).unwrap() == original);
}

#[test]
fn simultaneous_send_readers_share_one_origin_and_one_sync() {
    let (root, uploads) = fixture();
    let owner = identity();
    let (id, _) = committed(&uploads, &owner);
    let barrier = Barrier::new(2);
    let syncs = Arc::new(AtomicUsize::new(0));
    let send = || {
        let count = syncs.clone();
        with_hook(
            move |point| {
                if point == Point::DirectorySync {
                    count.fetch_add(1, Ordering::Relaxed);
                }
                Ok(())
            },
            || {
                let handle = Uploads::at(&root);
                barrier.wait();
                answer(handle.read_committed_for_send(&owner, &id, 0)).unwrap()
            },
        )
    };
    let (first, second) = std::thread::scope(|scope| {
        let first = scope.spawn(send);
        let second = scope.spawn(send);
        (first.join().unwrap(), second.join().unwrap())
    });
    assert!(first.tag == second.tag && first.tag == reader_tag(&uploads, &owner, &id));
    assert_eq!(syncs.load(Ordering::Relaxed), 1);
}

fn fail_at(target: Point, run: impl FnOnce() -> UploadStaging<CommittedUploadForSend>) {
    let failed = with_hook(
        move |point| {
            if point == target {
                return Err(io::Error::other("injected upload namespace failure"));
            }
            Ok(())
        },
        run,
    );
    assert_store_failed(failed);
}

#[test]
fn failure_after_temp_creation_leaves_a_temp_that_the_retry_replaces() {
    let (root, uploads) = fixture();
    let owner = identity();
    let (id, _) = committed(&uploads, &owner);
    let origin = uploads.root.join("origin");
    let temp = uploads.root.join("origin.tmp");
    fail_at(Point::TempCreated, || {
        uploads.read_committed_for_send(&owner, &id, 0)
    });
    assert!(!origin.exists());
    assert_eq!(fs::metadata(&temp).unwrap().len(), 0);

    let read = answer(Uploads::at(&root).read_committed_for_send(&owner, &id, 0)).unwrap();
    assert!(!temp.exists());
    assert_eq!(fs::metadata(&origin).unwrap().len(), 16);
    assert!(read.tag == reader_tag(&uploads, &owner, &id));
}

fn retry_published_origin(failure: Point) {
    let (root, uploads) = fixture();
    let owner = identity();
    let (id, _) = committed(&uploads, &owner);
    let origin = uploads.root.join("origin");
    fail_at(failure, || uploads.read_committed_for_send(&owner, &id, 0));
    assert!(!uploads.root.join("origin.tmp").exists());
    let published = fs::read(&origin).unwrap();
    assert_eq!(published.len(), 16);
    let tag = reader_tag(&uploads, &owner, &id);

    let syncs = Rc::new(Cell::new(0));
    let count = syncs.clone();
    let path = origin.clone();
    let expected = published.clone();
    with_hook(
        move |point| {
            if point == Point::DirectorySync {
                assert!(fs::read(&path).unwrap() == expected);
                count.set(count.get() + 1);
            }
            Ok(())
        },
        || {
            let retry = answer(Uploads::at(&root).read_committed_for_send(&owner, &id, 0)).unwrap();
            assert_eq!(
                syncs.get(),
                1,
                "the retry must sync before returning the tag"
            );
            assert!(retry.tag == tag);
            let later = answer(Uploads::at(&root).read_committed_for_send(&owner, &id, 0)).unwrap();
            assert_eq!(syncs.get(), 1, "later sends must not sync the namespace");
            assert!(later.tag == tag);
        },
    );
    assert!(fs::read(origin).unwrap() == published);
}

#[test]
fn failure_after_rename_reuses_the_published_origin() {
    retry_published_origin(Point::Published);
}

#[test]
fn failed_directory_sync_is_retried_before_issuing_the_tag() {
    retry_published_origin(Point::DirectorySync);
}

#[test]
fn misses_and_staging_refusals_do_not_publish_origin() {
    let (_, uploads) = fixture();
    let owner = identity();
    let foreign = BindIdentity {
        session: "foreign".into(),
        ..owner.clone()
    };
    let (foreign_id, _) = committed(&uploads, &foreign);
    let (id, _) = committed(&uploads, &owner);
    let open = uploads
        .begin(&owner, &request(PAYLOAD), 0)
        .unwrap()
        .upload_id;

    for (id, now, expected_kind, code) in [
        (
            "a".repeat(64),
            0,
            UploadMissKind::Eligible,
            "unknown_upload",
        ),
        (
            id.clone(),
            RETENTION_SECONDS,
            UploadMissKind::Eligible,
            "upload_gone",
        ),
        (foreign_id, 0, UploadMissKind::LookupOnly, "unknown_upload"),
    ] {
        match uploads.read_committed_for_send(&owner, &id, now) {
            UploadStaging::Miss {
                kind,
                tag: None,
                staging: Err(error),
            } => {
                assert_eq!(kind, expected_kind);
                assert_eq!(error, UploadError::new(code, &id));
            }
            _ => panic!("expected a staging miss without a tag"),
        }
    }
    let error = answer(uploads.read_committed_for_send(&owner, &open, 0)).unwrap_err();
    assert_eq!(error, UploadError::new("upload_not_committed", open));
    fs::write(uploads.data_path(&id), vec![0; PAYLOAD.len()]).unwrap();
    let old = uploads.read_committed(&owner, &id, 0).unwrap_err();
    let new = answer(uploads.read_committed_for_send(&owner, &id, 0)).unwrap_err();
    assert_eq!(new, old);
    assert!(!uploads.root.join("origin").exists());
    assert!(!uploads.root.join("origin.tmp").exists());
}

#[test]
fn invalid_or_unreadable_origin_is_never_replaced_on_send() {
    let (_, uploads) = fixture();
    let owner = identity();
    let (id, _) = committed(&uploads, &owner);
    let origin = uploads.root.join("origin");
    answer(uploads.read_committed_for_send(&owner, &id, 0)).unwrap();
    let valid = fs::read(&origin).unwrap();

    for kind in [io::ErrorKind::PermissionDenied, io::ErrorKind::NotFound] {
        let outcome = with_hook(
            move |point| {
                if point == Point::Open {
                    return Err(io::Error::from(kind));
                }
                Ok(())
            },
            || uploads.read_committed_for_send(&owner, &id, 0),
        );
        assert_store_failed(outcome);
        assert!(fs::read(&origin).unwrap() == valid);
    }
    for invalid in [&valid[..15], &[0x55; 17]] {
        fs::write(&origin, invalid).unwrap();
        assert_store_failed(uploads.read_committed_for_send(&owner, &id, 0));
        assert!(fs::read(&origin).unwrap() == invalid);
    }
    fs::remove_file(&origin).unwrap();
    fs::create_dir(&origin).unwrap();
    assert_store_failed(uploads.read_committed_for_send(&owner, &id, 0));
    assert!(origin.is_dir());
    assert!(!uploads.root.join("origin.tmp").exists());
}

#[test]
fn unavailable_upload_storage_is_not_a_send_miss() {
    let (_, uploads) = fixture();
    let owner = identity();
    let (id, _) = committed(&uploads, &owner);
    fs::remove_file(uploads.root.join("uploads.lock")).unwrap();
    let old = uploads.read_committed(&owner, &id, 0).unwrap_err();
    let new = answer(uploads.read_committed_for_send(&owner, &id, 0)).unwrap_err();
    assert_eq!(new, old);
    assert_eq!(new.code, "upload_store_failed");
    assert!(!uploads.root.join("origin").exists());
}
