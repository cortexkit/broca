use super::*;

mod link_staging;
mod send_namespace;

fn identity() -> BindIdentity {
    BindIdentity {
        project_root: "/project/a".into(),
        harness: "harness".into(),
        session: "same".into(),
    }
}
fn fixture() -> (PathBuf, Uploads) {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let root = broca_test_support::scratch_root().join(format!(
        "uploads-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    broca_owner_only::create_dir_all(&root).unwrap();
    crate::media_uploads::create_upload_directories(&root).unwrap();
    let uploads = Uploads::at(&root);
    (root, uploads)
}
fn request(bytes: &[u8]) -> wire::UploadBeginRequest {
    wire::UploadBeginRequest::new(
        "application/pdf",
        bytes.len() as u64,
        format!("{:x}", Sha256::digest(bytes)),
    )
}
fn snapshot(root: &Path) -> Vec<(PathBuf, Vec<u8>)> {
    let mut files = Vec::new();
    for dir in ["objects", "refs"] {
        for entry in fs::read_dir(root.join("media-uploads").join(dir)).unwrap() {
            let path = entry.unwrap().path();
            files.push((path.clone(), fs::read(path).unwrap()));
        }
    }
    files.sort();
    files
}

#[test]
fn reservation_limits_include_global_capacity() {
    assert_eq!(UPLOAD_MAX, 67_108_864);
    assert_eq!(SESSION_MAX, 536_870_912);
    assert_eq!(SESSION_UPLOAD_MAX, 128);
    assert_eq!(GLOBAL_MAX, 4_294_967_296);
    assert_eq!(OPEN_TTL_SECONDS, 3_600);
    assert!(check_reservation(UPLOAD_MAX, 0, 0, 0).is_ok());
    assert_eq!(
        check_reservation(UPLOAD_MAX + 1, 0, 0, 0),
        Err("upload_size_mismatch")
    );
    assert!(check_reservation(1, SESSION_MAX - 1, 0, 0).is_ok());
    assert_eq!(
        check_reservation(1, SESSION_MAX, 0, 0),
        Err("upload_session_full")
    );
    assert!(check_reservation(0, 0, SESSION_UPLOAD_MAX - 1, 0).is_ok());
    assert_eq!(
        check_reservation(0, 0, SESSION_UPLOAD_MAX, 0),
        Err("upload_session_full")
    );
    assert!(check_reservation(1, 0, 0, GLOBAL_MAX - 1).is_ok());
    assert_eq!(
        check_reservation(1, 0, 0, GLOBAL_MAX),
        Err("upload_staging_full")
    );
    let (root, uploads) = fixture();
    let mut oldest = String::new();
    for n in 0..GLOBAL_MAX / UPLOAD_MAX {
        let owner = BindIdentity {
            session: n.to_string(),
            ..identity()
        };
        let mut req = request(b"");
        req.bytes = UPLOAD_MAX;
        let id = uploads.begin(&owner, &req, n).unwrap().upload_id;
        if n == 0 {
            oldest = id;
        }
    }
    let before = snapshot(&root);
    let req = request(b"x");
    let refusal = uploads.begin(&identity(), &req, 100).unwrap_err();
    assert_eq!(refusal.code, "transient");
    assert_eq!(
        refusal.reservation_retry,
        Some(ReservationRetry {
            cause: "upload_staging_full",
            retry_after_ms: 3_500_000,
        })
    );
    assert_eq!(snapshot(&root), before);

    uploads.begin(&identity(), &req, OPEN_TTL_SECONDS).unwrap();
    assert!(!uploads.data_path(&oldest).exists());
    assert!(!uploads.metadata_path(&oldest).exists());
    assert_eq!(snapshot(&root).len(), before.len());
}

#[test]
fn begin_reserves_session_bytes_before_creating_files() {
    let (root, uploads) = fixture();
    let mut req = request(b"");
    req.bytes = UPLOAD_MAX + 1;
    let before = snapshot(&root);
    assert_eq!(
        uploads.begin(&identity(), &req, 0).unwrap_err().code,
        "upload_size_mismatch"
    );
    assert_eq!(snapshot(&root), before);
    req.bytes = UPLOAD_MAX;
    for _ in 0..SESSION_MAX / UPLOAD_MAX {
        uploads.begin(&identity(), &req, 0).unwrap();
    }
    let before = snapshot(&root);
    assert_eq!(
        uploads
            .begin(&identity(), &request(b"x"), 0)
            .unwrap_err()
            .code,
        "transient"
    );
    assert_eq!(snapshot(&root), before);
}

#[test]
fn begin_refuses_a_session_with_128_live_uploads() {
    let (root, uploads) = fixture();
    let other = BindIdentity {
        session: "other".into(),
        ..identity()
    };
    uploads.begin(&other, &request(b""), 8).unwrap();
    for n in 0..128 {
        uploads.begin(&identity(), &request(b""), 10 + n).unwrap();
    }
    let before = snapshot(&root);
    let refusal = uploads
        .begin(&identity(), &request(b""), OPEN_TTL_SECONDS + 4)
        .unwrap_err();
    assert_eq!(refusal.code, "transient");
    assert_eq!(
        refusal.reservation_retry,
        Some(ReservationRetry {
            cause: "upload_session_full",
            retry_after_ms: 6000,
        })
    );
    assert_eq!(snapshot(&root), before);
}

/// An accepted send has its own copy of what it named, so the upload stops counting: a session can
/// send any number of attachments within an hour. It stays readable until then, as a send that is
/// repeated reads it again.
#[test]
fn a_sent_upload_no_longer_counts_against_the_session() {
    let (root, uploads) = fixture();
    let owner = identity();
    let mut last = String::new();
    for _ in 0..SESSION_UPLOAD_MAX {
        last = uploads
            .begin(&owner, &request(b"abc"), 10)
            .unwrap()
            .upload_id;
    }
    let sent = [last.clone()];
    // Not committed yet, so no send can have named it.
    uploads.mark_sent(&owner, &sent, 10).unwrap();
    uploads.append(&owner, &last, 0, b"abc", 10).unwrap();
    uploads.commit(&owner, &last, 10).unwrap();
    let full = |identity: &BindIdentity| uploads.begin(identity, &request(b"abc"), 11);
    assert_eq!(full(&owner).unwrap_err().code, "transient");
    let foreign = BindIdentity {
        session: "other".into(),
        ..identity()
    };
    uploads.mark_sent(&foreign, &sent, 11).unwrap();
    uploads.mark_sent(&owner, &["unknown".into()], 11).unwrap();
    assert_eq!(full(&owner).unwrap_err().code, "transient");

    uploads.mark_sent(&owner, &sent, 11).unwrap();
    uploads.mark_sent(&owner, &sent, 11).unwrap();
    full(&owner).expect("the sent upload made room for one more");
    assert_eq!(full(&owner).unwrap_err().code, "transient");
    let end = 10 + RETENTION_SECONDS;
    uploads.read_committed(&owner, &last, end - 1).unwrap();

    let marker = root.join("media-uploads/sent").join(&last);
    assert!(marker.exists());
    uploads.remove_expired(end).unwrap();
    assert!(!marker.exists(), "the marker goes with its upload");
    assert_eq!(
        uploads.read_committed(&owner, &last, end).unwrap_err().code,
        "unknown_upload"
    );
}

#[test]
fn a_sent_upload_no_longer_counts_against_all_sessions() {
    let (_root, uploads) = fixture();
    let session = |n: u64| BindIdentity {
        session: format!("session-{n}"),
        ..identity()
    };
    let whole = |n| wire::UploadBeginRequest::new("video/mp4", UPLOAD_MAX, format!("{n:064x}"));
    let mut last = String::new();
    let sessions = GLOBAL_MAX / UPLOAD_MAX;
    for n in 0..sessions {
        last = uploads.begin(&session(n), &whole(n), 10).unwrap().upload_id;
    }
    let more = session(sessions);
    let refused = uploads.begin(&more, &whole(0), 11).unwrap_err();
    assert_eq!(
        refused.reservation_retry.unwrap().cause,
        "upload_staging_full"
    );
    // Committed without its 64 MiB: only the reserved size counts.
    let owner = session(sessions - 1);
    let mut meta = uploads.load(&owner, &last, 11).unwrap();
    meta.committed = true;
    uploads.save(&last, &meta).unwrap();
    uploads.mark_sent(&owner, &[last], 11).unwrap();
    uploads.begin(&more, &whole(0), 11).unwrap();
}

#[test]
fn begin_reclaims_128_expired_committed_uploads() {
    let (root, uploads) = fixture();
    let owner = identity();
    let req = request(b"x");
    for _ in 0..128 {
        let id = uploads.begin(&owner, &req, 0).unwrap().upload_id;
        uploads.append(&owner, &id, 0, b"x", 1).unwrap();
        uploads.commit(&owner, &id, 2).unwrap();
    }
    let id = uploads
        .begin(&owner, &req, 2 + RETENTION_SECONDS)
        .unwrap()
        .upload_id;
    let remaining: Vec<_> = snapshot(&root).into_iter().map(|(path, _)| path).collect();
    assert_eq!(
        remaining,
        [uploads.data_path(&id), uploads.metadata_path(&id)]
    );
}

#[test]
fn begin_counts_only_live_uploads_in_a_mixed_session() {
    let (root, uploads) = fixture();
    let owner = identity();
    let req = request(b"");
    let expired = uploads.begin(&owner, &req, 0).unwrap().upload_id;
    fs::remove_file(uploads.data_path(&expired)).unwrap();
    for _ in 0..127 {
        uploads.begin(&owner, &req, 1).unwrap();
    }
    let mut before = snapshot(&root);
    let expired_ref = uploads.metadata_path(&expired);
    before.retain(|(path, _)| *path != expired_ref);

    let added = uploads
        .begin(&owner, &req, OPEN_TTL_SECONDS)
        .unwrap()
        .upload_id;
    let mut after = snapshot(&root);
    let new_paths = [uploads.data_path(&added), uploads.metadata_path(&added)];
    after.retain(|(path, _)| !new_paths.contains(path));
    assert_eq!(after, before);
    assert_eq!(
        uploads
            .begin(&owner, &req, OPEN_TTL_SECONDS)
            .unwrap_err()
            .code,
        "transient"
    );
}

#[test]
fn begin_ignores_a_ref_with_no_data() {
    let (root, uploads) = fixture();
    let owner = identity();
    let mut req = request(b"");
    req.bytes = UPLOAD_MAX;
    let missing = uploads.begin(&owner, &req, 0).unwrap().upload_id;
    for _ in 1..SESSION_MAX / UPLOAD_MAX {
        uploads.begin(&owner, &req, 0).unwrap();
    }
    fs::remove_file(uploads.data_path(&missing)).unwrap();
    Uploads::at(&root).begin(&owner, &req, 1).unwrap();
}

#[test]
fn begin_skips_a_ref_removed_after_listing() {
    let (root, uploads) = fixture();
    let owner = identity();
    let mut req = request(b"");
    req.bytes = UPLOAD_MAX;
    let vanished = uploads.begin(&owner, &req, 0).unwrap().upload_id;
    for _ in 1..SESSION_MAX / UPLOAD_MAX {
        uploads.begin(&owner, &req, 0).unwrap();
    }
    let vanished_ref = uploads.metadata_path(&vanished);
    let mut saw_vanished_ref = false;
    let result = uploads.begin_with_ref_reader(&owner, &req, 1, |path| {
        if path == vanished_ref {
            saw_vanished_ref = true;
            fs::remove_file(path).unwrap();
        }
        fs::read(path)
    });
    assert!(saw_vanished_ref);
    result.unwrap();
    Uploads::at(&root).begin(&owner, &request(b""), 2).unwrap();
}

#[test]
fn begin_after_reopen_ignores_an_interrupted_metadata_save() {
    let (root, uploads) = fixture();
    let owner = identity();
    let req = request(b"abc");
    let committed = uploads.begin(&owner, &req, 0).unwrap().upload_id;
    uploads.append(&owner, &committed, 0, b"abc", 1).unwrap();
    uploads.commit(&owner, &committed, 2).unwrap();
    let interrupted = uploads.begin(&owner, &req, 3).unwrap().upload_id;
    uploads.append(&owner, &interrupted, 0, b"abc", 3).unwrap();
    let temp = uploads
        .metadata_path(&interrupted)
        .with_extension("json.tmp");
    // A cut during commit can leave a partly written temp beside the open ref.
    fs::write(&temp, br#"{"identity": "#).unwrap();
    let before = snapshot(&root);
    drop(uploads);

    let reopened = Uploads::at(&root);
    let other = BindIdentity {
        session: "other".into(),
        ..identity()
    };
    for session in [&owner, &other] {
        let started = reopened.begin(session, &req, 4);
        assert!(
            started.is_ok(),
            "{} could not begin an upload after reopen: {started:?}",
            session.session
        );
    }
    for (path, bytes) in before {
        assert_eq!(fs::read(path).unwrap(), bytes);
    }
}

#[test]
fn begin_ignores_the_file_the_finder_leaves_in_a_folder() {
    let (root, uploads) = fixture();
    let left = root.join("media-uploads/refs/.DS_Store");
    fs::write(&left, b"Bud1").unwrap();
    uploads.begin(&identity(), &request(b"abc"), 0).unwrap();
    assert_eq!(fs::read(&left).unwrap(), b"Bud1");
}

#[test]
fn begin_still_refuses_other_invalid_ref_names() {
    let (root, uploads) = fixture();
    let refs = root.join("media-uploads/refs");
    for name in [
        format!("{}.json.tmp", "A".repeat(64)),
        format!("{}.json.tmp", "a".repeat(63)),
        format!("{}.tmp", "a".repeat(64)),
    ] {
        let path = refs.join(&name);
        fs::write(&path, b"unrecognized").unwrap();
        let before = snapshot(&root);
        let error = uploads.begin(&identity(), &request(b"abc"), 0).unwrap_err();
        assert_eq!(error.code, "upload_store_failed", "{name}");
        assert_eq!(error.subject, "invalid upload filename", "{name}");
        assert_eq!(snapshot(&root), before);
        fs::remove_file(path).unwrap();
    }
}

#[test]
fn identical_chunk_and_commit_retries_survive_reopen() {
    let (root, uploads) = fixture();
    let id = uploads
        .begin(&identity(), &request(b"abcdef"), 0)
        .unwrap()
        .upload_id;
    assert_eq!(
        uploads
            .append(&identity(), &id, 0, b"abc", 1)
            .unwrap()
            .received,
        3
    );
    assert_eq!(
        uploads
            .append(&identity(), &id, 0, b"abc", 2)
            .unwrap()
            .received,
        3
    );
    let before = snapshot(&root);
    assert_eq!(
        uploads
            .append(&identity(), &id, 0, b"abd", 3)
            .unwrap_err()
            .code,
        "upload_offset_mismatch"
    );
    assert_eq!(snapshot(&root), before);
    uploads.append(&identity(), &id, 3, b"def", 4).unwrap();
    let committed = uploads.commit(&identity(), &id, 5).unwrap();
    let before = snapshot(&root);
    let reopened = Uploads::at(&root);
    assert_eq!(reopened.commit(&identity(), &id, 6).unwrap(), committed);
    assert_eq!(snapshot(&root), before);
    assert_eq!(
        reopened
            .append(&identity(), &id, 6, b"", 7)
            .unwrap_err()
            .field,
        Some("upload_id")
    );
}

#[test]
fn foreign_unknown_and_expired_uploads_write_nothing() {
    let (root, uploads) = fixture();
    let id = uploads
        .begin(&identity(), &request(b"abc"), 0)
        .unwrap()
        .upload_id;
    for foreign in [
        BindIdentity {
            project_root: "/project/b".into(),
            ..identity()
        },
        BindIdentity {
            harness: "other".into(),
            ..identity()
        },
        BindIdentity {
            session: "other".into(),
            ..identity()
        },
    ] {
        let before = snapshot(&root);
        for error in [
            uploads.append(&foreign, &id, 0, b"abc", 1).unwrap_err(),
            uploads.commit(&foreign, &id, 1).unwrap_err(),
        ] {
            assert_eq!(error.code, "unknown_upload");
            assert!(error.subject.contains(&id));
        }
        assert_eq!(uploads.status(&foreign, &id, 1).unwrap().state, "gone");
        assert_eq!(snapshot(&root), before);
    }
    uploads
        .append(&identity(), &id, 0, b"abc", OPEN_TTL_SECONDS - 1)
        .unwrap();
    let before = snapshot(&root);
    let expired = uploads
        .append(&identity(), &id, 0, b"abc", OPEN_TTL_SECONDS)
        .unwrap_err();
    assert_eq!(expired.code, "upload_gone");
    assert!(expired.subject.contains(&id));
    assert_eq!(
        uploads
            .append(&identity(), "unknown", 0, b"abc", 1)
            .unwrap_err()
            .code,
        "unknown_upload"
    );
    assert_eq!(
        uploads
            .commit(&identity(), &id, RETENTION_SECONDS)
            .unwrap_err()
            .code,
        "upload_gone"
    );
    assert_eq!(snapshot(&root), before);
}

#[test]
fn chunk_caps_and_declared_size_are_checked_before_write() {
    let (root, uploads) = fixture();
    let bytes = vec![1; wire::CHUNK_MAX];
    let id = uploads
        .begin(&identity(), &request(&bytes), 0)
        .unwrap()
        .upload_id;
    let before = snapshot(&root);
    let out_of_order = uploads
        .append(&identity(), &id, u64::MAX, b"x", 1)
        .unwrap_err();
    assert_eq!(out_of_order.code, "upload_offset_mismatch");
    assert_eq!(out_of_order.received, Some(0));
    assert_eq!(snapshot(&root), before);
    assert_eq!(
        uploads
            .append(&identity(), &id, 0, &bytes, 1)
            .unwrap()
            .received,
        wire::CHUNK_MAX as u64
    );
    let before = snapshot(&root);
    assert_eq!(
        uploads
            .append(&identity(), &id, wire::CHUNK_MAX as u64, b"x", 2)
            .unwrap_err()
            .code,
        "upload_size_mismatch"
    );
    assert_eq!(
        uploads
            .append(&identity(), &id, 0, &vec![1; wire::CHUNK_MAX + 1], 2)
            .unwrap_err()
            .code,
        "upload_chunk_too_large"
    );
    assert_eq!(snapshot(&root), before);
}

#[test]
fn committed_reads_verify_identity_expiry_state_and_bytes_without_writes() {
    let (root, uploads) = fixture();
    let id = uploads
        .begin(&identity(), &request(b"abc"), 0)
        .unwrap()
        .upload_id;
    let before = snapshot(&root);
    assert_eq!(
        uploads
            .read_committed(&identity(), &id, 0)
            .unwrap_err()
            .code,
        "upload_not_committed"
    );
    assert_eq!(snapshot(&root), before);
    uploads.append(&identity(), &id, 0, b"abc", 1).unwrap();
    uploads.commit(&identity(), &id, 2).unwrap();
    let before = snapshot(&root);
    assert_eq!(
        uploads.read_committed(&identity(), &id, 3).unwrap(),
        ("application/pdf".into(), b"abc".to_vec())
    );
    let foreign = BindIdentity {
        harness: "foreign".into(),
        ..identity()
    };
    assert!(uploads
        .read_committed(&foreign, &id, 3)
        .unwrap_err()
        .subject
        .contains(&id));
    assert!(uploads
        .read_committed(&identity(), &id, 2 + RETENTION_SECONDS)
        .is_err());
    assert_eq!(snapshot(&root), before);
    std::fs::write(uploads.data_path(&id), b"abd").unwrap();
    let before = snapshot(&root);
    assert!(uploads.read_committed(&identity(), &id, 3).is_err());
    assert_eq!(snapshot(&root), before);
}
