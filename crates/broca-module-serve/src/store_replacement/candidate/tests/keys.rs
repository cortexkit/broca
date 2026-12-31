use super::*;

#[tokio::test]
async fn missing_head_key_retries_only_when_grants_have_not_settled() {
    missing_key_at(false).await;
}

#[tokio::test]
async fn missing_setup_key_retries_only_when_grants_have_not_settled() {
    missing_key_at(true).await;
}

async fn missing_key_at(during_collection: bool) {
    let rig = Rig::new();
    let head_key = || DeploymentKey::new(7, &[42; 32]);
    let other_key = || DeploymentKey::new(8, &[19; 32]);
    let address = if during_collection {
        let (part, _) = rig
            .part(&other_key(), b"required under another grant")
            .await;
        let address = rig
            .chat(&head_key(), "only setup key is missing", vec![part])
            .await;
        // A moving chat is checked but not settled by prepare. Its kept parts are read by collect.
        rig.freeze(&address, &head_key()).await;
        address
    } else {
        rig.chat(&other_key(), "head key is missing", Vec::new())
            .await
    };
    let lock = rig.lock();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    let journal = rig.placed(&evidence, vec![address]);
    let deployment = Arc::new(head_key());
    deployment.set_granted(BTreeSet::from([7, 8]));
    let provider_calls = Cell::new(0);
    let mut prior = None;
    for (status, error) in [
        (KeyStatus::NotSettled, STOPPED),
        (KeyStatus::Settled, NEEDS_RECOVERY_KEY),
    ] {
        let result = prepare_candidate(
            &lock,
            &evidence,
            &journal,
            1200,
            |_| {
                provider_calls.set(provider_calls.get() + 1);
                ready(Ok(PreparationKeys {
                    deployment: Arc::clone(&deployment),
                    status,
                    absent: Default::default(),
                }))
            },
            |_| Ok(()),
        )
        .await;
        assert_eq!(result.err(), Some(error));
        let work = work_dir(&evidence);
        assert_eq!(
            work.join("preparing-replacement.used").exists(),
            during_collection
        );
        if let Some(old) = prior.replace(work) {
            assert!(!old.exists());
        }
        assert!(!rig.state.join(REFUSED_NAME).exists());
        assert!(!rig.live().exists());
    }
    assert!(deployment.install(other_key()));
    let result = prepare_candidate(
        &lock,
        &evidence,
        &journal,
        1200,
        |_| {
            provider_calls.set(provider_calls.get() + 1);
            ready(Ok(PreparationKeys {
                deployment,
                status: KeyStatus::Settled,
                absent: Default::default(),
            }))
        },
        |_| Ok(()),
    )
    .await
    .unwrap();
    assert!(result.path().is_dir());
    assert!(!prior.unwrap().exists());
    assert_eq!(provider_calls.get(), 3);
    assert!(!rig.live().exists());
}

fn work_dir(evidence: &Evidence<'_>) -> PathBuf {
    let work: Vec<_> = fs::read_dir(evidence.private_dir())
        .unwrap()
        .map(|entry| entry.unwrap())
        .filter(|entry| entry.file_name().to_str().unwrap().starts_with("work-"))
        .map(|entry| entry.path())
        .collect();
    assert_eq!(work.len(), 1);
    work.into_iter().next().unwrap()
}

#[tokio::test]
async fn provider_error_and_interrupted_prepare_are_not_finished() {
    let rig = Rig::new();
    let address = rig.chat(&plain(), "prepare", Vec::new()).await;
    write(&rig.entry().join("large-control-file"), &vec![7; 160_000]);
    let lock = rig.lock();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    let journal = rig.placed(&evidence, vec![address]);
    let work = Cell::new(false);
    let chunks = Cell::new(0);
    let result = prepare_candidate(
        &lock,
        &evidence,
        &journal,
        1200,
        |_| {
            // The entry is hashed, copied and checked in chunks before the provider runs.
            assert!(chunks.get() >= 6);
            ready(Err(io::Error::from(io::ErrorKind::PermissionDenied)))
        },
        |delta| {
            if delta == 64 * 1024 {
                chunks.set(chunks.get() + 1);
            }
            Ok(())
        },
    )
    .await;
    assert_eq!(result.err(), Some(STOPPED));
    let result = prepare_candidate(
        &lock,
        &evidence,
        &journal,
        1200,
        |_| {
            work.set(true);
            ready(settled(plain()))
        },
        |delta| {
            if work.get() {
                assert_eq!(delta, 1);
                Err(DAMAGED)
            } else {
                Ok(())
            }
        },
    )
    .await;
    assert_eq!(result.err(), Some(STOPPED));
    assert!(work.get());
    assert!(!rig.state.join(REFUSED_NAME).exists());
    assert!(run(&lock, &evidence, &journal).await.is_ok());
    assert!(!rig.live().exists());
}
