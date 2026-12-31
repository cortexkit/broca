use super::*;

fn marker() -> Marker {
    Marker {
        format: FORMAT,
        triple: SessionTriple {
            project_root: "/private/project".into(),
            harness: "harness".into(),
            session: "session".into(),
        },
        expired_at_ms: 1000,
        seq: 0,
        next_tag: 42,
        next_notice_seq: 77,
        runs: vec!["deleted-run".into()],
        history_version: None,
        policy_deleted: None,
        deleted_at_ms: None,
    }
}

fn root() -> PathBuf {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target/scratch")
        .join(format!("expiry-{}", hex(&crate::keys::random_id().0)));
    std::fs::create_dir_all(&root).unwrap();
    root
}

fn expiry_markers_are_sealed_and_preserve_floors(cipher: Cipher) {
    let root = root();
    let addr = SessionAddr("ab".repeat(32));
    let deployment = DeploymentKey::new(1, &[9; 32]);
    let id = crate::keys::random_id();
    let first = marker();
    write(&root, &addr, &id, first.clone(), cipher, &deployment).unwrap();
    let bytes = std::fs::read(folder(&root, &addr).unwrap().join(hex(&id.0))).unwrap();
    if cipher != Cipher::None {
        assert!(!bytes
            .windows(first.triple.project_root.len())
            .any(|bytes| bytes == first.triple.project_root.as_bytes()));
        assert!(matches!(
            read(&root, &addr, &first.triple, &DeploymentKey::unloaded(1)),
            Err(Error::KeyUnavailable)
        ));
    } else {
        assert_eq!(
            read(&root, &addr, &first.triple, &DeploymentKey::unloaded(1))
                .unwrap()
                .len(),
            1
        );
    }
    let mut second = first.clone();
    second.next_tag = 1;
    second.next_notice_seq = 1;
    let id2 = crate::keys::random_id();
    write(&root, &addr, &id2, second.clone(), cipher, &deployment).unwrap();
    // A replay never invents another deletion sequence or lowers a floor.
    write(&root, &addr, &id2, second, cipher, &deployment).unwrap();
    let markers = read(&root, &addr, &first.triple, &deployment).unwrap();
    assert_eq!(markers.len(), 2);
    let last = markers.iter().max_by_key(|marker| marker.seq).unwrap();
    assert_eq!((last.seq, last.next_tag, last.next_notice_seq), (2, 42, 77));
    std::fs::remove_dir_all(root).unwrap();
}

fn expiry_markers_refuse_damage_and_wrong_identity(cipher: Cipher) {
    let root = root();
    let addr = SessionAddr("ab".repeat(32));
    let deployment = DeploymentKey::new(1, &[9; 32]);
    let id = crate::keys::random_id();
    let first = marker();
    write(&root, &addr, &id, first.clone(), cipher, &deployment).unwrap();
    let mut wrong = first.triple.clone();
    wrong.session = "other".into();
    assert!(matches!(
        read(&root, &addr, &wrong, &deployment),
        Err(Error::Damaged(_))
    ));
    let path = folder(&root, &addr).unwrap().join(hex(&id.0));
    let mut bytes = std::fs::read(&path).unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    std::fs::write(path, bytes).unwrap();
    assert!(matches!(
        read(&root, &addr, &first.triple, &deployment),
        Err(Error::Damaged(_))
    ));
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn expiry_markers_bound_run_membership_without_losing_ids() {
    let root = root();
    let mut marker = marker();
    marker.runs = vec![String::new(); MAX_RUNS + 1];
    let body = marker.encode();
    let triple = marker.triple.clone();
    let addr = SessionAddr("ab".repeat(32));
    assert!(matches!(
        write(
            &root,
            &addr,
            &crate::keys::random_id(),
            marker,
            Cipher::None,
            &DeploymentKey::unloaded(1)
        ),
        Err(Error::TooLarge)
    ));
    assert!(!folder(&root, &addr).unwrap().exists());
    let id = crate::keys::random_id();
    let name = hex(&id.0);
    let prefix = [0, 0, 0];
    let mut bytes = prefix.to_vec();
    bytes.extend_from_slice(
        &crate::frame::FrameKey::plain().seal_unit(&aad(&addr, &name, &prefix), &body),
    );
    std::fs::create_dir_all(folder(&root, &addr).unwrap()).unwrap();
    std::fs::write(folder(&root, &addr).unwrap().join(name), bytes).unwrap();
    assert!(matches!(
        read(&root, &addr, &triple, &DeploymentKey::unloaded(1)),
        Err(Error::TooLarge)
    ));
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn forgetting_enumerates_only_a_window_of_addresses_in_name_order() {
    let root = root();
    let expired = root.join("expired");
    std::fs::create_dir(&expired).unwrap();
    for i in (0..503).rev() {
        std::fs::create_dir(expired.join(format!("{i:016x}"))).unwrap();
    }
    std::fs::write(expired.join(".DS_Store"), b"not an address").unwrap();
    let first = forget_candidates(&root, "", 500, || false).unwrap();
    assert_eq!(
        first,
        (0..500).map(|i| format!("{i:016x}")).collect::<Vec<_>>()
    );
    let next = forget_candidates(&root, first.last().unwrap(), 500, || false).unwrap();
    assert_eq!(
        next,
        (500..503).map(|i| format!("{i:016x}")).collect::<Vec<_>>()
    );
    assert!(
        forget_candidates(&root, next.last().unwrap(), 500, || false)
            .unwrap()
            .is_empty()
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn a_name_is_kept_from_when_its_last_chat_was_deleted_not_from_when_its_time_ran_out() {
    let root = root();
    let addr = SessionAddr("ab".repeat(8));
    let keys = DeploymentKey::new(1, &[9; 32]);
    let first = crate::keys::random_id();
    let mut before = marker();
    before.expired_at_ms = 1_000;
    before.deleted_at_ms = Some(2_000);
    write(&root, &addr, &first, before.clone(), Cipher::None, &keys).unwrap();
    let due = |cutoff| {
        ForgetMarkers::read(&root, &addr, &keys)
            .unwrap()
            .due(cutoff)
    };
    assert!(!due(None), "without a believed clock nothing is due");
    assert!(!due(Some(1_999)));
    assert!(due(Some(2_000)));

    // A deletion that a crash cut short is repeated later: only then is the chat really gone.
    let mut repeated = before.clone();
    repeated.expired_at_ms = 1_500;
    repeated.deleted_at_ms = Some(9_000);
    write(&root, &addr, &first, repeated, Cipher::None, &keys).unwrap();
    let stored = read(&root, &addr, &before.triple, &keys).unwrap();
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0].seq, 1);
    assert_eq!(stored[0].expired_at_ms, 1_000);
    assert_eq!(stored[0].deleted_at_ms, Some(9_000));
    assert!(!due(Some(8_999)));
    deleted_at(&root, &addr, &first, Some(5_000), &keys).unwrap();
    assert!(!due(Some(8_999)), "the time of a deletion never moves back");

    // A marker from before the deletion's own time was kept.
    let mut later = before;
    later.expired_at_ms = 30_000;
    later.deleted_at_ms = None;
    let later_id = crate::keys::random_id();
    write(&root, &addr, &later_id, later, Cipher::None, &keys).unwrap();
    let candidates = ForgetMarkers::read(&root, &addr, &keys).unwrap();
    assert!(!candidates.due(Some(29_999)));
    assert!(candidates.due(Some(30_000)));
    let folder = root.join("expired").join(&addr.0);
    let latest = folder.join(hex(&later_id.0));
    assert_eq!(candidates.last_for_test(), Some(latest.as_path()));
    let unreadable = folder.join(hex(&first.0));
    std::fs::write(&unreadable, b"unreadable").unwrap();
    assert!(matches!(
        ForgetMarkers::read(&root, &addr, &keys),
        Err(Error::Damaged(_))
    ));
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn forgetting_keeps_the_newest_marker_if_an_earlier_unlink_fails() {
    let root = root();
    let address = SessionAddr("ab".repeat(8));
    let keys = DeploymentKey::new(1, &[9; 32]);
    let [older, newest] = [crate::keys::random_id(), crate::keys::random_id()];
    for id in [&older, &newest] {
        write(&root, &address, id, marker(), Cipher::None, &keys).unwrap();
    }
    let folder = root.join("expired").join(&address.0);
    let older = folder.join(hex(&older.0));
    let newest = folder.join(hex(&newest.0));
    let candidates = ForgetMarkers::read(&root, &address, &keys).unwrap();
    let floor = raise_forgotten(&root, candidates.sequence()).unwrap();
    let witness = std::fs::read(&newest).unwrap();
    // Let enumeration see a valid marker, then make its unlink fail everywhere, including as root.
    let previous = std::fs::read(&older).unwrap();
    std::fs::remove_file(&older).unwrap();
    std::fs::create_dir(&older).unwrap();
    assert!(candidates.remove(floor).is_err());
    assert_eq!(std::fs::read(&newest).unwrap(), witness);
    std::fs::remove_dir(&older).unwrap();
    std::fs::write(&older, previous).unwrap();
    ForgetMarkers::read(&root, &address, &keys)
        .unwrap()
        .remove(floor)
        .unwrap();
    assert!(!folder.exists());
    std::fs::remove_dir_all(root).unwrap();
}

cipher_tests!(
    expiry_markers_are_sealed_and_preserve_floors,
    expiry_markers_refuse_damage_and_wrong_identity
);
