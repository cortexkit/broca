use super::*;

#[tokio::test]
async fn a_headless_entry_with_no_local_class_has_an_empty_candidate() {
    let rig = Rig::new();
    write(
        &rig.entry().join(format!("logs/{}/log", "ee".repeat(16))),
        b"headless",
    );
    let lock = rig.lock();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    let journal = rig.placed(&evidence, Vec::new());
    let candidate = run(&lock, &evidence, &journal).await.unwrap();
    assert!(candidate.prepared().chats.is_empty());
    assert!(candidate.prepared().required_features.is_empty());
    assert!(candidate
        .check_sources(|_| Ok(()))
        .unwrap()
        .old_digest
        .is_none());
    assert_eq!(fs::read_dir(candidate.path()).unwrap().count(), 0);
    assert!(!rig.live().exists());
}

#[tokio::test]
async fn changing_source_bytes_or_adding_a_chat_requires_a_fresh_copy() {
    let rig = Rig::new();
    write(&rig.live().join("local"), b"old content");
    let addr = rig.chat(&plain(), "recheck sources", Vec::new()).await;
    let lock = rig.lock();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    let journal = rig.placed(&evidence, vec![addr.clone()]);

    let candidate = run(&lock, &evidence, &journal).await.unwrap();
    let head = candidate.path().join("heads").join(addr.0).join("head");
    write(&head, b"changed candidate head");
    assert_eq!(candidate.check_sources(|_| Ok(())).err(), Some(STOPPED));

    let again = run(&lock, &evidence, &journal).await.unwrap();
    assert_ne!(again.name(), candidate.name());
    assert!(!candidate.path().exists());
    write(&rig.live().join("local"), b"changed local content");
    assert_eq!(again.check_sources(|_| Ok(())).err(), Some(STOPPED));

    let again = run(&lock, &evidence, &journal).await.unwrap();
    let local_store = LocalBackend::for_state_root(rig.live(), &rig.state);
    let new = Rig::create_chat(&local_store, &plain(), "new local chat", Vec::new()).await;
    assert_eq!(again.check_sources(|_| Ok(())).err(), Some(STOPPED));
    let final_candidate = run(&lock, &evidence, &journal).await.unwrap();
    let new_head = Path::new("heads").join(new.0).join("head");
    assert_eq!(
        fs::read(final_candidate.path().join(&new_head)).unwrap(),
        fs::read(rig.live().join(new_head)).unwrap()
    );
    assert_eq!(
        fs::read(final_candidate.path().join("local")).unwrap(),
        b"changed local content"
    );
    assert!(final_candidate.check_sources(|_| Ok(())).is_ok());
    assert!(!rig.state.join(REFUSED_NAME).exists());
}

#[tokio::test]
async fn removing_a_prepared_head_during_local_copy_requires_a_fresh_attempt() {
    damage_during_local_copy(|working, address| {
        fs::remove_file(working.join("heads").join(&address.0).join("head")).unwrap();
    })
    .await;
}

#[tokio::test]
async fn changing_a_prepared_log_during_local_copy_requires_a_fresh_attempt() {
    damage_during_local_copy(|working, address| {
        let logs = working.join("logs").join(&address.0);
        let log = fs::read_dir(logs)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| path.is_file() && fs::metadata(path).unwrap().len() > 0)
            .unwrap();
        let mut bytes = fs::read(&log).unwrap();
        bytes[0] ^= 0x80;
        fs::write(log, bytes).unwrap();
    })
    .await;
}

async fn damage_during_local_copy(damage: impl FnOnce(&Path, &SessionAddr)) {
    let rig = Rig::new();
    write(&rig.live().join("local-only"), b"content to copy");
    let address = rig.chat(&plain(), "selected chat", Vec::new()).await;
    let local = snapshot(&rig.live());
    let lock = rig.lock();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    let journal = rig.placed(&evidence, vec![address.clone()]);
    let mut damage = Some(damage);
    let mut first_work = None;
    let result = prepare_candidate(
        &lock,
        &evidence,
        &journal,
        1200,
        |_| ready(settled(plain())),
        |delta| {
            if damage.is_none() || delta != b"content to copy".len() as u64 {
                return Ok(());
            }
            let children: Vec<_> = fs::read_dir(evidence.private_dir())
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .collect();
            if children.iter().any(|path| {
                path.file_name()
                    .unwrap()
                    .to_str()
                    .unwrap()
                    .starts_with("candidate-")
                    && path.join("local-only").is_file()
            }) {
                let work = children
                    .into_iter()
                    .find(|path| {
                        path.file_name()
                            .unwrap()
                            .to_str()
                            .unwrap()
                            .starts_with("work-")
                    })
                    .unwrap();
                damage.take().unwrap()(&StorageClass::Durable.store_root(&work), &address);
                first_work = Some(work);
            }
            Ok(())
        },
    )
    .await
    .and_then(|candidate| candidate.check_sources(|_| Ok(())));
    assert!(
        damage.is_none(),
        "the progress hook did not interrupt the local copy"
    );
    assert_eq!(result.err(), Some(STOPPED));
    assert!(!rig.state.join(REFUSED_NAME).exists());
    assert_eq!(snapshot(&rig.live()), local);

    let retry = run(&lock, &evidence, &journal).await.unwrap();
    assert!(!first_work.unwrap().exists());
    assert!(retry.check_sources(|_| Ok(())).is_ok());
    assert!(retry
        .path()
        .join("heads")
        .join(address.0)
        .join("head")
        .is_file());
    assert_eq!(snapshot(&rig.live()), local);
}

#[tokio::test]
async fn original_presence_before_prepare_and_intent_is_evidence() {
    for present in [true, false] {
        let rig = Rig::new();
        if present {
            fs::create_dir(rig.live()).unwrap();
        }
        let lock = rig.lock();
        let evidence = Evidence::new(&lock, RUN).unwrap();
        let journal = rig.placed(&evidence, Vec::new());
        let candidate = run(&lock, &evidence, &journal).await.unwrap();
        if present {
            fs::remove_dir(rig.live()).unwrap();
        } else {
            fs::create_dir(rig.live()).unwrap();
        }
        assert_eq!(candidate.check_sources(|_| Ok(())).err(), Some(DAMAGED));
        let asked = Cell::new(false);
        assert_eq!(
            prepare_candidate(
                &lock,
                &evidence,
                &journal,
                1200,
                |_| {
                    asked.set(true);
                    ready(settled(plain()))
                },
                |_| Ok(())
            )
            .await
            .err(),
            Some(DAMAGED)
        );
        assert!(!asked.get());
        assert!(candidate.path().is_dir());
    }
}

#[tokio::test]
async fn stage_damage_and_changed_checked_addresses_stop_before_preparation() {
    for damage in [false, true] {
        let rig = Rig::new();
        let addr = rig.chat(&plain(), "recheck", Vec::new()).await;
        let lock = rig.lock();
        let evidence = Evidence::new(&lock, RUN).unwrap();
        let addresses = if damage { vec![addr] } else { Vec::new() };
        let journal = rig.placed(&evidence, addresses);
        if damage {
            write(
                &evidence.private_dir().join(STAGE_DIR).join("entry/corrupt"),
                b"added",
            );
        }
        let asked = Cell::new(false);
        assert_eq!(
            prepare_candidate(
                &lock,
                &evidence,
                &journal,
                1200,
                |_| {
                    asked.set(true);
                    ready(settled(plain()))
                },
                |_| Ok(())
            )
            .await
            .err(),
            Some(DAMAGED)
        );
        assert!(!asked.get());
        assert!(!rig.live().exists());
    }
}

#[tokio::test]
async fn abandoned_cleanup_refuses_without_removing_foreign_children() {
    let rig = Rig::new();
    let lock = rig.lock();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    let journal = rig.placed(&evidence, Vec::new());
    let abandoned = run(&lock, &evidence, &journal).await.unwrap();
    let foreign = evidence.private_dir().join("work-other");
    write(&foreign.join("keep"), b"untouched");
    assert_eq!(run(&lock, &evidence, &journal).await.err(), Some(DAMAGED));
    assert!(abandoned.path().is_dir());
    assert_eq!(fs::read(foreign.join("keep")).unwrap(), b"untouched");
}
