use super::super::original::copy;
use super::*;

fn assert_consumed(rig: &Rig) {
    assert!(!rig.root.join(MARKER).exists());
    assert_eq!(fs::read(rig.root.join(USED_MARKER)).unwrap(), MARKER_BODY);
}

#[tokio::test]
async fn recheck_refuses_changed_head_version_or_occupied_version_after_consumption() {
    for changed in ["head", "version", "occupied-next"] {
        let source = Rig::new();
        let key = plain();
        let addresses = plain_pair(&source).await;
        let [first, moving] = &addresses;
        freeze(&source, moving, &key, CUT).await;
        let before = snapshot(&source.root);
        let work = copy(&source);
        let (original, at) = current(&work, moving, &key);
        let mut events = Vec::new();
        let result = prepare(&work.root, &addresses, Arc::new(plain()), AT, |event| {
            if matches!(&event, Progress::Completed { addr } if addr == first) {
                assert_consumed(&work);
                match changed {
                    "head" => {
                        work.change_head(moving, &key, |head, _| head.cold_since_ms = Some(6))
                    }
                    "version" => {
                        let path = work.head_path(moving);
                        let mut bytes = fs::read(&path).unwrap();
                        bytes[..8].copy_from_slice(&(at + 2).to_le_bytes());
                        fs::write(path, bytes).unwrap();
                    }
                    _ => fs::write(
                        work.head_path(moving)
                            .with_file_name("v")
                            .join((at + 1).to_string()),
                        b"occupied after the trial",
                    )
                    .unwrap(),
                }
            }
            events.push(event);
            Ok::<_, Infallible>(())
        })
        .await;
        assert_eq!(result, Err(PrepareError::UnrestorableChat), "{changed}");
        let mut expected = sealed::checked_events(&addresses);
        expected.push(Progress::Completed {
            addr: first.clone(),
        });
        assert_eq!(events, expected);
        assert_eq!(current(&work, moving, &key).0.residence, original.residence);
        assert!(work
            .expect(&addresses, plain(), PrepareError::BadInput)
            .await
            .is_empty());
        assert_eq!(snapshot(&source.root), before);
        let fresh = copy(&source);
        let (result, _) = fresh.run(&addresses, plain()).await;
        assert!(matches!(
            result.unwrap().chats[moving].outcome,
            Outcome::Kept { .. }
        ));
    }
}

#[tokio::test]
async fn changed_head_or_version_after_kept_opens_no_writer() {
    for change_version in [false, true] {
        let source = Rig::new();
        let key = Arc::new(DeploymentKey::new(1, &[7; 32]));
        let addr = source
            .create(&bind(&source, "changed-after-check"), &key)
            .await;
        let addresses = std::slice::from_ref(&addr);
        freeze(&source, &addr, &key, CUT).await;
        let before = snapshot(&source.root);
        let work = copy(&source);
        let path = work.head_path(&addr);
        let key_at_check = Arc::clone(&key);
        let (_, inventory_version) = current(&work, &addr, &key);
        let logs = work.class.join("logs").join(&addr.0);
        let log_before = snapshot(&logs);
        observe_local_check(move |outcome| {
            assert_eq!(outcome, Outcome::Kept { repair: None });
            let mut bytes = fs::read(&path).unwrap();
            if change_version {
                bytes[..8].copy_from_slice(&(inventory_version + 2).to_le_bytes());
            } else {
                let (mut head, auth) = head::open(&bytes[8..], &key_at_check).unwrap();
                head.cold_since_ms = Some(6);
                bytes.truncate(8);
                bytes.extend(head::seal(&head, &auth));
            }
            fs::write(path, bytes).unwrap();
        });
        let (result, events) = work.run(addresses, key.duplicate_for_worker()).await;
        assert_eq!(result, Err(PrepareError::UnrestorableChat));
        assert_eq!(events, sealed::checked_events(addresses));
        assert_eq!(snapshot(&logs), log_before);
        let (head, version) = current(&work, &addr, &key);
        assert_eq!(
            version,
            inventory_version + if change_version { 2 } else { 1 }
        );
        assert_eq!(head.residence, Residence::Local(()));
        assert_consumed(&work);
        assert!(work
            .expect(
                addresses,
                key.duplicate_for_worker(),
                PrepareError::BadInput
            )
            .await
            .is_empty());
        assert_eq!(snapshot(&source.root), before);
        let fresh = copy(&source);
        let (result, _) = fresh.run(addresses, key.duplicate_for_worker()).await;
        assert!(matches!(
            result.unwrap().chats[&addr].outcome,
            Outcome::Kept { .. }
        ));
    }
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn interrupted_after_abort_refuses_used_copy_and_settles_a_fresh_copy() {
    use broca_session_store::backend::before_next_log_sync_for_test;

    let source = Rig::new();
    let addr = source.create(&bind(&source, "interrupted"), &plain()).await;
    freeze(&source, &addr, &plain(), CUT).await;
    let original = current(&source, &addr, &plain());
    let before = snapshot(&source.root);
    let working = copy(&source);
    before_next_log_sync_for_test(working.class.clone(), || {
        Err(io::Error::other("interrupted at log barrier"))
    });
    let addresses = std::slice::from_ref(&addr);
    let (result, events) = working.run(addresses, plain()).await;
    assert_eq!(result, Err(PrepareError::Io(io::ErrorKind::Other)));
    assert_eq!(events, sealed::checked_events(addresses));
    assert_consumed(&working);
    assert_eq!(
        current(&working, &addr, &plain()).0.residence,
        Residence::Local(())
    );
    assert!(working
        .expect(addresses, plain(), PrepareError::BadInput)
        .await
        .is_empty());
    assert_eq!(snapshot(&source.root), before);
    assert_eq!(current(&source, &addr, &plain()), original);
    let fresh = copy(&source);
    let (result, _) = fresh.run(addresses, plain()).await;
    assert_eq!(
        result.unwrap().chats[&addr].outcome,
        Outcome::Kept { repair: None }
    );
}
