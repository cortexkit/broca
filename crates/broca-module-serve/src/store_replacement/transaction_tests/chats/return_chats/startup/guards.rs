use broca_records::floor::{
    raise_floor, read_floor, FEATURE_FLOOR_FILENAME, FORMAT_FLOOR_FILENAME,
    RESTORE_BOUNDARY_FEATURE, TOOL_ROUTES_FEATURE,
};

use super::*;

#[tokio::test]
async fn startup_refuses_uncommitted_return_staging_without_asking_for_keys() {
    let store = EditedStore::new(Cipher::None, false).await;
    let rig = &store.rig;
    assert_eq!(repeat(rig).await, Ok(UndoOutcome::Staged));
    let path = rig.private().join(RETURN_NAME);
    let mut record = read_json(&path);
    record["data"]["phase"] = json!("preparing");
    fs::write(&path, serde_json::to_vec(&record).unwrap()).unwrap();
    let _guard = no_service();
    let run = Attempt::default();
    let before = snapshot(&rig.state);
    assert_eq!(rig.start_return(&run, AT + 1).await, Err(DAMAGED));
    assert_eq!(snapshot(&rig.state), before);
    fs::rename(&path, path.with_file_name("return.tmp")).unwrap();
    let before = snapshot(&rig.state);
    assert_eq!(rig.start_return(&run, AT + 1).await, Err(DAMAGED));
    assert_eq!(snapshot(&rig.state), before);
    assert_eq!(run.counts(), (0, 0, 0));
}

#[tokio::test]
async fn startup_never_resolves_service_folders_even_across_a_cut_and_replacement() {
    fn disposition(rig: &Rig, contents: u8) {
        if rig.undo.is_dir() {
            fs::remove_dir_all(&rig.undo).unwrap();
        }
        if contents != 0 {
            fs::create_dir(&rig.undo).unwrap();
        }
        if contents == 2 {
            fs::write(rig.undo.join("unrelated"), b"not this service receipt").unwrap();
        }
    }
    for service in 0..3 {
        let store = EditedStore::new(Cipher::XChaCha20Poly1305, true).await;
        let rig = &store.rig;
        assert_eq!(repeat(rig).await, Ok(UndoOutcome::Staged));
        let staged = record(rig).unwrap();
        disposition(rig, service);
        let run = Attempt {
            keys: Some(&|| Ok(keys(&store.key))),
            ..Attempt::default()
        };
        {
            let _guard = observe(|at, _| {
                assert_ne!(at, Boundary::Step(RESOLVE_SERVICE_FOLDER));
                assert_ne!(at, Boundary::Step(CONFIRM_RESTORE_STEP));
                if at == Boundary::Step("return live displaced") {
                    Err(STOP)
                } else {
                    Ok(())
                }
            });
            assert_eq!(rig.start_return(&run, AT + 1).await, Err(STOP));
        }
        assert_eq!(run.counts(), (0, 1, 0));
        disposition(rig, (service + 1) % 3);
        let service_before = snapshot(&rig.undo);
        let _guard = no_service();
        let run = Attempt::default();
        rig.start_return(&run, AT + 2).await.unwrap();
        assert_eq!(run.counts(), (0, 0, 1));
        assert_eq!(snapshot(&rig.undo), service_before);
        assert_completed(rig, &staged, AT + 2);
    }
}

#[tokio::test]
async fn startup_distinguishes_a_missing_key_from_a_loading_vault_without_moving_chats() {
    let store = EditedStore::new(Cipher::XChaCha20Poly1305, true).await;
    let rig = &store.rig;
    assert_eq!(repeat(rig).await, Ok(UndoOutcome::Staged));
    let state = snapshot(&rig.state);
    let service = snapshot(&rig.undo);
    let _guard = no_service();
    for (status, error) in [
        (
            KeyStatus::Settled,
            CheckError::Refused("needs_recovery_key"),
        ),
        (KeyStatus::NotSettled, STOP),
    ] {
        let run = Attempt {
            keys: Some(&|| {
                Ok(PreparationKeys {
                    deployment: Arc::new(DeploymentKey::unloaded(Some(9))),
                    status,
                    absent: Default::default(),
                })
            }),
            ..Attempt::default()
        };
        assert_eq!(rig.start_return(&run, AT + 1).await, Err(error));
        assert_eq!(run.counts(), (0, 1, 0));
        assert_eq!(snapshot(&rig.state), state);
        assert_eq!(snapshot(&rig.undo), service);
    }
}

#[tokio::test]
async fn return_records_the_raised_union_and_refuses_a_lowered_floor_before_installing() {
    let rig = Rig::new(true);
    let key = deployment(Cipher::None);
    // An empty backup leaves the original chat unmodified during forward placement.
    Chat::create(
        &rig.live(),
        "settled-only-at-return",
        &key,
        &delivered("before"),
    )
    .await;
    rig.seal();
    rig.place().await.unwrap();
    let run = Attempt {
        keys: Some(&|| Ok(keys(&key))),
        ..Attempt::default()
    };
    rig.start(&run).await.unwrap();
    let feature_path = rig.state.join(FEATURE_FLOOR_FILENAME);
    let format_path = rig.state.join(FORMAT_FLOOR_FILENAME);
    assert!(!read_floor(&feature_path)
        .unwrap()
        .contains(RESTORE_BOUNDARY_FEATURE));
    // Include a root-wide requirement not taken from the forward receipt.
    raise_floor(&feature_path, &[TOOL_ROUTES_FEATURE]).unwrap();
    assert_eq!(repeat(&rig).await, Ok(UndoOutcome::Staged));
    let run = Attempt {
        keys: Some(&|| Ok(keys(&key))),
        ..Attempt::default()
    };
    {
        let feature_path = feature_path.clone();
        let format_path = format_path.clone();
        let _cut = observe(move |at, path| {
            if at == Boundary::Record("temporary synced", RETURN_NAME) {
                let record = read_json(path.unwrap());
                let floors = &record["data"]["phase"]["exchanging"]["floors"];
                let raised = read_floor(&feature_path).unwrap();
                assert!(raised.contains(RESTORE_BOUNDARY_FEATURE));
                assert!(raised.contains(TOOL_ROUTES_FEATURE));
                assert_eq!(floors["features"], json!(raised));
                assert_eq!(floors["formats"], read_json(&format_path)["floors"]);
            }
            if at == Boundary::Step("return live displaced") {
                Err(STOP)
            } else {
                Ok(())
            }
        });
        assert_eq!(rig.start_return(&run, AT + 1).await, Err(STOP));
    }
    let features = fs::read(&feature_path).unwrap();
    fs::write(&feature_path, b"").unwrap();
    let before = snapshot(&rig.state);
    let run = Attempt::default();
    assert_eq!(rig.start_return(&run, AT + 2).await, Err(STOP));
    assert_eq!(run.counts(), (0, 0, 0));
    assert!(!rig.live().exists());
    assert_eq!(snapshot(&rig.state), before);
    fs::write(feature_path, features).unwrap();
    rig.start_return(&Attempt::default(), AT + 2).await.unwrap();
}

#[tokio::test]
async fn stopped_repeats_are_read_only_after_commit_and_need_this_runs_kept_proof() {
    let store = EditedStore::new(Cipher::None, true).await;
    let rig = &store.rig;
    assert_eq!(repeat(rig).await, Ok(UndoOutcome::Staged));
    let state = snapshot(&rig.state);
    assert_eq!(repeat(rig).await, Ok(UndoOutcome::Staged));
    assert_eq!(snapshot(&rig.state), state);
    let first = Attempt {
        keys: Some(&|| Ok(keys(&store.key))),
        ..Attempt::default()
    };
    {
        let _cut = cut_at("return live displaced");
        assert_eq!(rig.start_return(&first, AT + 1).await, Err(STOP));
    }
    let state = snapshot(&rig.state);
    let service = snapshot(&rig.undo);
    assert_eq!(repeat(rig).await, Ok(UndoOutcome::Staged));
    assert_eq!(snapshot(&rig.state), state);
    assert_eq!(snapshot(&rig.undo), service);
    {
        let _cut = cut_at("return original kept");
        assert_eq!(
            rig.start_return(&Attempt::default(), AT + 2).await,
            Err(STOP)
        );
    }
    let state = snapshot(&rig.state);
    assert_eq!(repeat(rig).await, Ok(UndoOutcome::Completed));
    assert_eq!(snapshot(&rig.state), state);
    assert_eq!(snapshot(&rig.undo), service);
    {
        let _cut = cut_at("completed return record removed");
        assert_eq!(
            rig.start_return(&Attempt::default(), AT + 3).await,
            Err(STOP)
        );
    }
    assert!(rig.private().read_dir().unwrap().next().is_none());
    rig.start(&Attempt::default()).await.unwrap();
    assert!(rig.private().read_dir().unwrap().next().is_none());
    let path = folder(rig, &pointer(rig)).join(kept_return::NAME);
    let mut kept = read_json(&path);
    assert_eq!(kept["data"]["exchanged_at_ms"], AT + 2);
    let state = snapshot(&rig.state);
    assert_eq!(repeat(rig).await, Ok(UndoOutcome::Completed));
    assert_eq!(snapshot(&rig.state), state);
    assert_eq!(snapshot(&rig.undo), service);
    kept["data"]["run"] = json!("some-other-run");
    fs::write(&path, serde_json::to_vec(&kept).unwrap()).unwrap();
    let state = snapshot(&rig.state);
    assert_eq!(repeat(rig).await, Err(DAMAGED));
    assert_eq!(snapshot(&rig.state), state);
    assert_eq!(snapshot(&rig.undo), service);
    kept["data"]["run"] = json!(rig.run);
    kept["data"]["plan_sha256"] = json!("1".repeat(64));
    fs::write(&path, serde_json::to_vec(&kept).unwrap()).unwrap();
    assert_eq!(repeat(rig).await, Err(DAMAGED));

    let mut later = Rig::at(rig.base.clone());
    later.run = "later-restore";
    later.undo = rig.base.join("later-undo");
    later.backup = rig.base.join("later-backup");
    fs::create_dir(&later.undo).unwrap();
    fs::create_dir_all(later.entry()).unwrap();
    Chat::create(&later.entry(), "later-restore-chat", &store.key, &[]).await;
    later.seal();
    later.place().await.unwrap();
}

#[tokio::test]
async fn return_accepts_the_unpublished_forward_seals_own_predecessor_but_no_other_pointer() {
    let store = EditedStore::new(Cipher::None, true).await;
    let mut rig = Rig::at(store.rig.base.clone());
    rig.run = "second-restore";
    rig.undo = rig.base.join("second-undo");
    rig.backup = rig.base.join("second-backup");
    fs::create_dir(&rig.undo).unwrap();
    fs::create_dir_all(rig.entry()).unwrap();
    Chat::create(&rig.entry(), "second-restore-chat", &store.key, &[]).await;
    rig.seal();
    rig.place().await.unwrap();
    let predecessor = pointer(&rig);
    let original = snapshot(&rig.live());
    {
        let _cut = cut_at("after installing candidate");
        let run = Attempt {
            keys: Some(&|| Ok(keys(&store.key))),
            ..Attempt::default()
        };
        assert_eq!(rig.start(&run).await, Err(STOP));
    }
    assert_eq!(pointer(&rig), predecessor);
    let path = rig.state.join(POINTER);
    let previous_bytes = fs::read(&path).unwrap();
    fs::remove_file(&path).unwrap();
    let before = [snapshot(&rig.state), snapshot(&rig.undo)];
    assert_eq!(
        repeat(&rig).await,
        Err(CheckError::Refused("newer_restore"))
    );
    assert_eq!([snapshot(&rig.state), snapshot(&rig.undo)], before);
    fs::write(&path, &previous_bytes).unwrap();
    assert_eq!(repeat(&rig).await, Ok(UndoOutcome::Staged));
    let before = record(&rig).unwrap();
    assert_eq!(
        before.intent().unwrap().send_checkpoint.previous_id(),
        Some(predecessor.exchange())
    );
    {
        let _cut = cut_at("return kept folder synced");
        let run = Attempt {
            keys: Some(&|| Ok(keys(&store.key))),
            ..Attempt::default()
        };
        assert_eq!(rig.start_return(&run, AT + 1).await, Err(STOP));
    }
    let mut invalid = read_json(&path);
    // Same exchange ID; not the same seal commitment.
    invalid["seal"]["sha256"] = json!("0".repeat(64));
    let invalid = serde_json::to_vec(&invalid).unwrap();
    fs::write(&path, &invalid).unwrap();
    let state = snapshot(&rig.state);
    let run = Attempt::default();
    assert_eq!(rig.start_return(&run, AT + 2).await, Err(DAMAGED));
    assert_eq!(run.counts(), (0, 0, 0));
    assert_eq!(snapshot(&rig.state), state);
    fs::write(&path, &previous_bytes).unwrap();

    let run = Attempt {
        project: Some(&|_| {
            fs::write(&path, &invalid).unwrap();
            Ok(())
        }),
        ..Attempt::default()
    };
    assert_eq!(rig.start_return(&run, AT + 2).await, Err(DAMAGED));
    assert_eq!(run.counts(), (0, 0, 1));
    assert_eq!(fs::read(&path).unwrap(), invalid);
    fs::write(&path, &previous_bytes).unwrap();
    rig.start_return(&Attempt::default(), AT + 3).await.unwrap();
    let kept = assert_completed(&rig, &before, AT + 3);
    assert_eq!(snapshot(&kept.join(ORIGINAL)), original);
}

#[tokio::test]
async fn return_requires_every_committed_field_and_binds_the_list_to_undo() {
    let store = EditedStore::new(Cipher::None, true).await;
    let rig = &store.rig;
    assert_eq!(repeat(rig).await, Ok(UndoOutcome::Staged));
    let run = Attempt {
        keys: Some(&|| Ok(keys(&store.key))),
        ..Attempt::default()
    };
    {
        let _cut = cut_at("return kept folder synced");
        assert_eq!(rig.start_return(&run, AT + 1).await, Err(STOP));
    }
    let path = rig.private().join(RETURN_NAME);
    let saved = fs::read(&path).unwrap();
    let committed = read_json(&path);
    for field in ["seal", "settled", "floors"] {
        let mut invalid = committed.clone();
        invalid["data"]["phase"]["exchanging"]
            .as_object_mut()
            .unwrap()
            .remove(field)
            .unwrap();
        fs::write(&path, serde_json::to_vec(&invalid).unwrap()).unwrap();
        assert_eq!(
            rig.start_return(&Attempt::default(), AT + 2).await,
            Err(DAMAGED),
            "{field}"
        );
    }
    // The modified class matches the modified digest, but the saved send list
    // still commits to the original settled copy.
    let mut invalid = committed;
    let settled = &mut invalid["data"]["phase"]["exchanging"]["settled"];
    let work = rig.private().join(settled["folder"].as_str().unwrap());
    let class = broca_records::session_storage::StorageClass::Durable.store_root(&work);
    let modified = class.join("unexpected-settled-chat");
    fs::write(&modified, b"other bytes").unwrap();
    settled["digest"] = json!(
        digest_tree(&class, TreeKind::Class, |_| Ok(()))
            .unwrap()
            .sha256
    );
    fs::write(&path, serde_json::to_vec(&invalid).unwrap()).unwrap();
    assert_eq!(
        rig.start_return(&Attempt::default(), AT + 2).await,
        Err(DAMAGED)
    );
    assert_eq!(snapshot(&rig.live()), store.edited);
    fs::remove_file(modified).unwrap();
    fs::write(&path, &saved).unwrap();

    {
        let _cut = cut_at("return original kept");
        assert_eq!(
            rig.start_return(&Attempt::default(), AT + 2).await,
            Err(STOP)
        );
    }
    let saved = fs::read(&path).unwrap();
    let committed = read_json(&path);
    for field in ["seal", "settled", "floors", "exchanged_at_ms"] {
        let mut invalid = committed.clone();
        invalid["data"]["phase"]["complete"]
            .as_object_mut()
            .unwrap()
            .remove(field)
            .unwrap();
        fs::write(&path, serde_json::to_vec(&invalid).unwrap()).unwrap();
        assert_eq!(
            rig.start_return(&Attempt::default(), AT + 3).await,
            Err(DAMAGED),
            "{field}"
        );
    }
    fs::write(&path, &saved).unwrap();
    let lock = acquire(&rig.state).unwrap();
    let evidence = Evidence::new(&lock, rig.run).unwrap();
    let ReturnEvidence::Present(record) = evidence.inspect_return().unwrap() else {
        panic!("expected completion")
    };
    let mut illegal = (*record).clone();
    let ReturnPhase::Complete {
        exchanged_at_ms, ..
    } = &mut illegal.phase
    else {
        panic!("expected completion")
    };
    *exchanged_at_ms += 1;
    assert_eq!(
        evidence.publish_return(Some(&record), &illegal),
        Err(DAMAGED)
    );
    assert_eq!(fs::read(path).unwrap(), saved);
}

#[tokio::test]
async fn return_checks_its_local_record_and_sentinel_on_both_sides_of_projection() {
    for target in [RETURN_NAME, "sentinel"] {
        for before in [true, false] {
            let store = EditedStore::new(Cipher::None, true).await;
            let rig = &store.rig;
            assert_eq!(repeat(rig).await, Ok(UndoOutcome::Staged));
            let path = if target == RETURN_NAME {
                rig.private().join(RETURN_NAME)
            } else {
                rig.sentinel()
            };
            let renamed = path.with_extension("held-for-test");
            let forward = pointer(rig);
            let project = |_| {
                assert!(!before);
                fs::rename(&path, &renamed).unwrap();
                Ok(())
            };
            let run = Attempt {
                keys: Some(&|| Ok(keys(&store.key))),
                project: Some(&project),
                ..Attempt::default()
            };
            {
                let path = path.clone();
                let renamed = renamed.clone();
                let _guard = observe(move |at, _| {
                    assert_ne!(at, Boundary::Step(RESOLVE_SERVICE_FOLDER));
                    if before && at == Boundary::Step("return installed parents synced") {
                        fs::rename(&path, &renamed).unwrap();
                    }
                    Ok(())
                });
                assert_eq!(rig.start_return(&run, AT + 1).await, Err(DAMAGED));
            }
            assert_eq!(run.counts(), (0, 1, usize::from(!before)));
            assert_eq!(pointer(rig), forward);
            fs::rename(renamed, path).unwrap();
            rig.start_return(&Attempt::default(), AT + 2).await.unwrap();
        }
    }
}
