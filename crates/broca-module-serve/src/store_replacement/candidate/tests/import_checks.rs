use broca_session_store::head::{self, EarlierPart, EarlierParts};
use broca_session_store::session::{PartRef as HistoryPart, PartThrough};

use super::*;

#[tokio::test]
async fn external_history_part_cannot_enter_the_candidate() {
    let rig = Rig::new();
    let key = plain();
    let store = rig.store();
    let project_root = "/synthetic/candidate/project";
    let bind = BindIdentity::new(project_root, "fixture", "external-part");
    let addr = SessionAddr(broca_core::session_addr(&bind));
    Session::create_at_ordinal(
        &store,
        addr.clone(),
        SessionTriple {
            project_root: project_root.into(),
            harness: "fixture".into(),
            session: "external-part".into(),
        },
        &key,
        false,
        2,
        0,
    )
    .await
    .unwrap()
    .close()
    .await
    .unwrap();
    let (bytes, version) = store.read_stored_head(&addr).unwrap().unwrap();
    let (mut head, data) = head::open(&bytes, &key).unwrap();
    head.residence = Residence::Moving("fixture-cut".into());
    head.earlier = Some(EarlierParts {
        parts: vec![EarlierPart {
            store: "other-store".into(),
            part: HistoryPart {
                locator: "fixture-locator".into(),
                incarnation: "fixture-incarnation".into(),
                position: "fixture-position".into(),
                first: 1,
                tag_before: 0,
                through: PartThrough {
                    ordinal: 1,
                    mid: "fixture-message".into(),
                    tag_checkpoint: 0,
                },
            },
        }],
    });
    let mut wire = version.to_le_bytes().to_vec();
    wire.extend(head::seal(&head, &data));
    write(&rig.entry().join("heads").join(&addr.0).join("head"), &wire);

    let lock = rig.lock();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    let journal = rig.placed(&evidence, vec![addr]);
    assert_eq!(run(&lock, &evidence, &journal).await.err(), Some(BAD_INPUT));
    assert!(!rig.live().exists());
    assert!(fs::read_dir(evidence.private_dir()).unwrap().any(|entry| {
        entry
            .unwrap()
            .path()
            .join("preparing-replacement.used")
            .is_file()
    }));
    assert!(fs::read_dir(evidence.private_dir()).unwrap().all(|entry| {
        !entry
            .unwrap()
            .file_name()
            .to_str()
            .unwrap()
            .starts_with("candidate-")
    }));
}

#[tokio::test]
async fn equal_randomized_setup_keeps_local_bytes_but_a_damaged_duplicate_refuses() {
    let rig = Rig::new();
    let key = || DeploymentKey::new(7, &[42; 32]);
    let (part, relative) = rig.part(&key(), b"same setup bytes").await;
    let address = rig
        .chat(&key(), "duplicate-setup", vec![part.clone()])
        .await;
    rig.freeze(&address, &key()).await;
    let local_store = LocalBackend::for_state_root(rig.live(), &rig.state);
    let setup_key = key().setup_key_for(Cipher::XChaCha20Poly1305).unwrap();
    let (local_part, _) = SetupStore::new(&local_store, &setup_key)
        .put(PartKind::Plan, b"same setup bytes")
        .await
        .unwrap();
    assert_eq!(local_part, part);
    let local_file = rig.live().join(&relative);
    let local = fs::read(&local_file).unwrap();
    assert_ne!(local, fs::read(rig.entry().join(&relative)).unwrap());
    let mark = Path::new("retained").join(&address.0);
    write(&rig.entry().join(&mark), b"");
    write(&rig.live().join(&mark), b"");

    let lock = rig.lock();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    let journal = rig.placed(&evidence, vec![address]);
    let result = prepare_candidate(
        &lock,
        &evidence,
        &journal,
        1200,
        |_| ready(settled(key())),
        |_| Ok(()),
    )
    .await
    .unwrap();
    assert_eq!(fs::read(result.path().join(&relative)).unwrap(), local);
    assert!(fs::read(result.path().join(mark)).unwrap().is_empty());
    assert!(result.check_sources(|_| Ok(())).is_ok());

    write(&local_file, b"damaged setup");
    let result = prepare_candidate(
        &lock,
        &evidence,
        &journal,
        1200,
        |_| ready(settled(key())),
        |_| Ok(()),
    )
    .await;
    assert_eq!(result.err(), Some(BAD_INPUT));
    assert_eq!(fs::read(local_file).unwrap(), b"damaged setup");
}
