use super::*;

const ORIGIN: [u8; 16] = [
    0x00, 0x80, 0xff, 0x0a, 0x7f, 0x22, 0x10, 0x41, 0x01, 0x02, 0x03, 0xfe, 0x55, 0xaa, 0x00, 0x1b,
];
const ID: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
// Calculated with Python hashlib over the domain, bytes.fromhex(origin), and the ASCII ID.
const TAG: &str = "0f09d280d32158288862efd081f013a9e8cae09ffe9af518feb25008dfed4780";

fn answer<T: std::fmt::Debug>(outcome: UploadStaging<T>) -> Result<T, UploadError> {
    match outcome {
        UploadStaging::Answer(result) => result,
        miss => panic!("expected a staging answer, got {miss:?}"),
    }
}

fn miss<T: std::fmt::Debug>(
    outcome: UploadStaging<T>,
    expected_kind: UploadMissKind,
    expected_tag: Option<&str>,
) -> Result<T, UploadError> {
    match outcome {
        UploadStaging::Miss { kind, tag, staging } => {
            assert_eq!(kind, expected_kind);
            assert_eq!(tag.as_deref(), expected_tag);
            staging
        }
        answer => panic!("expected a staging miss, got {answer:?}"),
    }
}

fn assert_misses(
    uploads: &Uploads,
    owner: &BindIdentity,
    id: &str,
    now: u64,
    kind: UploadMissKind,
    tag: Option<&str>,
    code: &'static str,
) {
    let status = miss(uploads.status_with_link(owner, id, now), kind, tag).unwrap();
    assert_eq!(status.state, "gone");
    assert_eq!(status.received, 0);
    for error in [
        miss(
            uploads.append_strict_with_link(owner, id, 0, b"a", now),
            kind,
            tag,
        )
        .unwrap_err(),
        miss(uploads.commit_with_link(owner, id, now), kind, tag).unwrap_err(),
        miss(uploads.read_committed_with_link(owner, id, now), kind, tag).unwrap_err(),
    ] {
        assert_eq!(error, UploadError::new(code, id));
    }
}

fn assert_namespace_failed(uploads: &Uploads, id: &str) {
    let owner = identity();
    let error = UploadError::new("upload_store_failed", id);
    assert_eq!(error.error_class(), broca_protocol::ErrorClass::Transient);
    for actual in [
        answer(uploads.status_with_link(&owner, id, 0)).unwrap_err(),
        answer(uploads.append_strict_with_link(&owner, id, 0, b"a", 0)).unwrap_err(),
        answer(uploads.commit_with_link(&owner, id, 0)).unwrap_err(),
        answer(uploads.read_committed_with_link(&owner, id, 0)).unwrap_err(),
    ] {
        assert_eq!(actual, error);
    }
}

#[test]
fn non_text_namespace_matches_fixed_vector_without_writes() {
    let (root, uploads) = fixture();
    let origin = uploads.root.join("origin");
    let owner = identity();
    let before = snapshot(&root);

    assert_misses(
        &uploads,
        &owner,
        ID,
        0,
        UploadMissKind::Eligible,
        None,
        "unknown_upload",
    );
    assert!(!origin.exists());

    fs::write(&origin, ORIGIN).unwrap();
    assert_misses(
        &uploads,
        &owner,
        ID,
        0,
        UploadMissKind::Eligible,
        Some(TAG),
        "unknown_upload",
    );
    assert_eq!(snapshot(&root), before);
    assert_eq!(fs::read(&origin).unwrap(), ORIGIN);
}

#[test]
fn non_issued_ids_ignore_missing_and_invalid_namespaces() {
    let (_, uploads) = fixture();
    let origin = uploads.root.join("origin");
    let owner = identity();
    let assert_ids = || {
        for id in [
            "upload-legacy",
            &ID[..63],
            &ID.to_uppercase(),
            &"g".repeat(64),
            "../bad",
        ] {
            assert_misses(
                &uploads,
                &owner,
                id,
                0,
                UploadMissKind::Eligible,
                None,
                "unknown_upload",
            );
        }
    };
    assert_ids();
    assert!(!origin.exists());
    fs::write(&origin, b"wrong size").unwrap();
    assert_ids();
    assert_namespace_failed(&uploads, ID);
    assert_eq!(fs::read(&origin).unwrap(), b"wrong size");
}

#[test]
fn wrong_size_and_wrong_type_are_namespace_errors_only_for_link_readers() {
    let (_, uploads) = fixture();
    let origin = uploads.root.join("origin");
    let owner = identity();
    for bytes in [&ORIGIN[..15], &[0x55; 17]] {
        fs::write(&origin, bytes).unwrap();
        assert_namespace_failed(&uploads, ID);
        assert_eq!(fs::read(&origin).unwrap(), bytes);
    }
    fs::remove_file(&origin).unwrap();
    fs::create_dir(&origin).unwrap();
    assert_namespace_failed(&uploads, ID);
    assert!(origin.is_dir());
    assert_eq!(uploads.status(&owner, ID, 0).unwrap().state, "gone");
    for error in [
        uploads.append_strict(&owner, ID, 0, b"a", 0).unwrap_err(),
        uploads.commit(&owner, ID, 0).unwrap_err(),
        uploads.read_committed(&owner, ID, 0).unwrap_err(),
    ] {
        assert_eq!(error, UploadError::new("unknown_upload", ID));
    }
}

#[cfg(unix)]
#[test]
fn both_live_and_dangling_namespace_symlinks_are_refused() {
    let (_, uploads) = fixture();
    let origin = uploads.root.join("origin");
    let target = uploads.root.join("target");
    fs::write(&target, ORIGIN).unwrap();
    std::os::unix::fs::symlink(&target, &origin).unwrap();
    assert_namespace_failed(&uploads, ID);
    assert_eq!(fs::read(&target).unwrap(), ORIGIN);
    fs::remove_file(&target).unwrap();
    assert_namespace_failed(&uploads, ID);
    assert_eq!(fs::read_link(&origin).unwrap(), target);
}

#[test]
fn namespace_open_failure_is_not_missing_after_the_path_was_seen() {
    let (_, uploads) = fixture();
    let origin = uploads.root.join("origin");
    fs::write(&origin, ORIGIN).unwrap();
    // Inject an open failure so the test also works for users who can bypass file permissions.
    for kind in [io::ErrorKind::PermissionDenied, io::ErrorKind::NotFound] {
        let error = link_tag(&uploads.root, ID, |path| {
            assert_eq!(path, origin);
            Err(io::Error::from(kind))
        })
        .unwrap_err();
        assert_eq!(error.kind(), kind);
    }
}

fn begin_file(uploads: &Uploads, owner: &BindIdentity) -> String {
    uploads.begin(owner, &request(b"abc"), 0).unwrap().upload_id
}

fn commit_file(uploads: &Uploads, owner: &BindIdentity) -> String {
    let id = begin_file(uploads, owner);
    uploads.append_strict(owner, &id, 0, b"abc", 0).unwrap();
    uploads.commit(owner, &id, 0).unwrap();
    id
}

fn tag_for_issued_id(uploads: &Uploads, id: &str) -> String {
    link_tag(&uploads.root, id, |path| File::open(path))
        .unwrap()
        .unwrap()
}

#[test]
fn own_expired_committed_staging_is_eligible_before_and_after_collection() {
    let (_, uploads) = fixture();
    let owner = identity();
    let id = commit_file(&uploads, &owner);
    fs::write(uploads.root.join("origin"), ORIGIN).unwrap();
    let tag = tag_for_issued_id(&uploads, &id);
    assert!(uploads.data_path(&id).is_file());
    assert!(uploads.metadata_path(&id).is_file());
    assert_misses(
        &uploads,
        &owner,
        &id,
        RETENTION_SECONDS,
        UploadMissKind::Eligible,
        Some(&tag),
        "upload_gone",
    );

    uploads.remove_expired(RETENTION_SECONDS).unwrap();
    assert!(!uploads.data_path(&id).exists());
    assert!(!uploads.metadata_path(&id).exists());
    assert_misses(
        &uploads,
        &owner,
        &id,
        RETENTION_SECONDS,
        UploadMissKind::Eligible,
        Some(&tag),
        "unknown_upload",
    );
}

#[test]
fn foreign_staging_is_lookup_only_with_the_same_namespace_outcome_as_absence() {
    let (_, uploads) = fixture();
    let owner = identity();
    let foreign = BindIdentity {
        session: "foreign".into(),
        ..owner.clone()
    };
    let id = commit_file(&uploads, &foreign);
    fs::remove_file(uploads.data_path(&id)).unwrap();

    let origin = uploads.root.join("origin");
    assert_misses(
        &uploads,
        &owner,
        &id,
        0,
        UploadMissKind::LookupOnly,
        None,
        "unknown_upload",
    );
    fs::write(&origin, ORIGIN).unwrap();
    let tag = tag_for_issued_id(&uploads, &id);
    for now in [0, RETENTION_SECONDS] {
        assert_misses(
            &uploads,
            &owner,
            &id,
            now,
            UploadMissKind::LookupOnly,
            Some(&tag),
            "unknown_upload",
        );
    }
    fs::write(&origin, b"invalid").unwrap();
    assert_namespace_failed(&uploads, &id);
    uploads.remove_expired(RETENTION_SECONDS).unwrap();
    assert_namespace_failed(&uploads, &id);
    fs::write(&origin, ORIGIN).unwrap();
    assert_misses(
        &uploads,
        &owner,
        &id,
        RETENTION_SECONDS,
        UploadMissKind::Eligible,
        Some(&tag),
        "unknown_upload",
    );
}

#[test]
fn collection_after_observation_does_not_change_the_result_or_miss_kind() {
    let (_, uploads) = fixture();
    let owner = identity();
    let foreign = BindIdentity {
        session: "foreign".into(),
        ..owner.clone()
    };
    let open = begin_file(&uploads, &owner);
    let foreign_open = begin_file(&uploads, &foreign);
    let now = OPEN_TTL_SECONDS;
    fs::write(uploads.root.join("origin"), ORIGIN).unwrap();

    let open_observation = uploads.stage_read_committed(&owner, &open, now);
    let foreign_observation = uploads.stage_read_committed(&owner, &foreign_open, now);
    // Collection takes the same lock. Check it is free without waiting, then collect
    // before deriving any tag, so a second staging probe would see a different answer.
    let lock = File::open(uploads.root.join("uploads.lock")).unwrap();
    lock.try_lock()
        .expect("observation released the upload lock");
    drop(lock);
    uploads.remove_expired(now).unwrap();
    assert_eq!(
        answer(uploads.with_link(&open, open_observation)),
        Err(UploadError::new("upload_gone", &open))
    );
    let tag = tag_for_issued_id(&uploads, &foreign_open);
    assert_eq!(
        miss(
            uploads.with_link(&foreign_open, foreign_observation),
            UploadMissKind::LookupOnly,
            Some(&tag)
        ),
        Err(UploadError::new("unknown_upload", &foreign_open))
    );

    for id in [&open, &foreign_open] {
        let tag = tag_for_issued_id(&uploads, id);
        assert_misses(
            &uploads,
            &owner,
            id,
            now,
            UploadMissKind::Eligible,
            Some(&tag),
            "unknown_upload",
        );
    }
}

#[test]
fn live_staging_wins_even_with_invalid_namespace_and_on_a_later_chat_part() {
    let (root, uploads) = fixture();
    let owner = identity();
    let id = begin_file(&uploads, &owner);
    fs::write(uploads.root.join("origin"), b"invalid").unwrap();

    let status = answer(uploads.status_with_link(&owner, &id, 0)).unwrap();
    assert_eq!(status.state, "open");
    assert_eq!(status.received, 0);
    assert_eq!(
        answer(uploads.read_committed_with_link(&owner, &id, 0))
            .unwrap_err()
            .code,
        "upload_not_committed"
    );
    assert_eq!(
        answer(uploads.append_strict_with_link(&owner, &id, 0, b"abc", 0))
            .unwrap()
            .received,
        3
    );
    let retry = answer(uploads.append_strict_with_link(&owner, &id, 0, b"abc", 0)).unwrap_err();
    assert_eq!(
        (retry.code, retry.received),
        ("upload_offset_mismatch", Some(3))
    );
    let commit = answer(uploads.commit_with_link(&owner, &id, 0)).unwrap();

    // At the staging boundary a later chat part with the same BindIdentity can use this upload.
    let reopened = Uploads::at(&root);
    let later_part = identity();
    let now = RETENTION_SECONDS - 1;
    let status = answer(reopened.status_with_link(&later_part, &id, now)).unwrap();
    assert_eq!(status.state, "committed");
    assert_eq!(status.received, 3);
    assert_eq!(
        answer(reopened.commit_with_link(&later_part, &id, now)).unwrap(),
        commit
    );
    assert_eq!(
        answer(reopened.read_committed_with_link(&later_part, &id, now)).unwrap(),
        ("application/pdf".into(), b"abc".to_vec())
    );
    assert_eq!(
        answer(reopened.append_strict_with_link(&later_part, &id, 3, b"a", now)),
        Err(UploadError::invalid("upload_id", &id))
    );
}

fn assert_no_link_gone(uploads: &Uploads, owner: &BindIdentity, id: &str, now: u64) {
    let status = answer(uploads.status_with_link(owner, id, now)).unwrap();
    assert_eq!(status.state, "gone");
    assert_eq!(status.received, 0);
    for error in [
        answer(uploads.append_strict_with_link(owner, id, 0, b"a", now)).unwrap_err(),
        answer(uploads.commit_with_link(owner, id, now)).unwrap_err(),
        answer(uploads.read_committed_with_link(owner, id, now)).unwrap_err(),
    ] {
        assert_eq!(error, UploadError::new("upload_gone", id));
    }
}

#[test]
fn expired_open_staging_and_unexpired_damage_keep_their_staging_results() {
    let (_, uploads) = fixture();
    let owner = identity();
    let open = begin_file(&uploads, &owner);
    let missing = commit_file(&uploads, &owner);
    let damaged = commit_file(&uploads, &owner);
    fs::write(uploads.root.join("origin"), b"invalid").unwrap();

    assert_no_link_gone(&uploads, &owner, &open, OPEN_TTL_SECONDS);
    fs::remove_file(uploads.data_path(&missing)).unwrap();
    assert_no_link_gone(&uploads, &owner, &missing, RETENTION_SECONDS - 1);

    fs::write(uploads.data_path(&damaged), b"abd").unwrap();
    assert_eq!(
        answer(uploads.status_with_link(&owner, &damaged, 0))
            .unwrap()
            .state,
        "committed"
    );
    assert_eq!(
        answer(uploads.append_strict_with_link(&owner, &damaged, 3, b"a", 0)),
        Err(UploadError::invalid("upload_id", &damaged))
    );
    assert_eq!(
        answer(uploads.commit_with_link(&owner, &damaged, 0)).unwrap_err(),
        uploads.commit(&owner, &damaged, 0).unwrap_err()
    );
    assert_eq!(
        answer(uploads.read_committed_with_link(&owner, &damaged, 0)).unwrap_err(),
        uploads.read_committed(&owner, &damaged, 0).unwrap_err()
    );
}

fn assert_staging_failures(uploads: &Uploads) {
    let owner = identity();
    for (observed, legacy) in [
        (
            answer(uploads.status_with_link(&owner, ID, 0)).unwrap_err(),
            uploads.status(&owner, ID, 0).unwrap_err(),
        ),
        (
            answer(uploads.append_strict_with_link(&owner, ID, 0, b"a", 0)).unwrap_err(),
            uploads.append_strict(&owner, ID, 0, b"a", 0).unwrap_err(),
        ),
        (
            answer(uploads.commit_with_link(&owner, ID, 0)).unwrap_err(),
            uploads.commit(&owner, ID, 0).unwrap_err(),
        ),
        (
            answer(uploads.read_committed_with_link(&owner, ID, 0)).unwrap_err(),
            uploads.read_committed(&owner, ID, 0).unwrap_err(),
        ),
    ] {
        assert_eq!(legacy.code, "upload_store_failed");
        assert_ne!(legacy.subject, ID);
        assert_eq!(observed, legacy);
    }
}

#[test]
fn staging_io_and_decode_failures_are_not_link_misses() {
    let (_, uploads) = fixture();
    fs::write(uploads.root.join("origin"), b"invalid").unwrap();
    let meta = uploads.metadata_path(ID);
    fs::create_dir(&meta).unwrap();
    assert_staging_failures(&uploads);
    fs::remove_dir(&meta).unwrap();
    fs::write(&meta, b"bad JSON").unwrap();
    assert_staging_failures(&uploads);
    fs::remove_file(uploads.root.join("uploads.lock")).unwrap();
    assert_staging_failures(&uploads);
}

#[test]
fn chunk_limit_refusal_precedes_staging_and_namespace_io() {
    let (_, uploads) = fixture();
    fs::write(uploads.root.join("origin"), b"invalid").unwrap();
    fs::remove_file(uploads.root.join("uploads.lock")).unwrap();
    assert_eq!(
        answer(uploads.append_strict_with_link(
            &identity(),
            ID,
            0,
            &vec![0; wire::CHUNK_MAX + 1],
            0
        )),
        Err(UploadError::new("upload_chunk_too_large", ID))
    );
}
