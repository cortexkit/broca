//! Deleting a session that was left: by its release, or by the release of its part.

use super::*;

/// Closes and leaves the chat `key`, and returns the reference to its part.
async fn left_chat(rig: &Rig, key: &BindIdentity) -> PartRef {
    let part = seed_chat(rig, key, &[freeze()]).await;
    rig.leave(key).await.unwrap();
    part
}

#[tokio::test]
async fn a_release_deletes_a_left_session_only_when_no_part_holds_its_messages() {
    let rig = Rig::new("left-release", Duration::from_secs(600)).await;
    let (chat, short) = (rig.key("chat"), rig.key("short"));
    left_chat(&rig, &chat).await;
    let mut records = finished(None);
    records.push(freeze());
    rig.seed_in(CLASS, &short, &records, true).await;
    rig.leave(&short).await.unwrap();
    let before = rig.files();
    ServeHandler::check_release_migration(&rig.registry, &chat)
        .await
        .unwrap();
    assert_eq!(rig.release(&chat).await, Err("sealed_part_in_use"));
    for principal in [None, Some(&module("somebody-else"))] {
        for key in [&chat, &short] {
            assert_eq!(
                rig.release_as(key, principal, None).await,
                Err("scope_owner_mismatch")
            );
        }
    }
    let wrong = ReleaseExpect::new("another", 1);
    assert!(matches!(
        rig.registry
            .session_release(&short, Some(&owner()), &SendScope::Internal, Some(wrong))
            .await,
        Err(SessionChangeError::RevisionChanged(_))
    ));
    assert_eq!(rig.files(), before);

    let view = rig.runtime.current_view(&short).await.unwrap().unwrap();
    let expect = crate::store_head::revision(&view);
    drop(view);
    assert_eq!(
        rig.release_as(&short, Some(&owner()), Some(expect)).await,
        Ok(ReleaseState::deleted())
    );
    assert!(!rig.stored(&short) && rig.mark(&short).is_none());
    assert_eq!(rig.release(&short).await, Ok(ReleaseState::absent()));
    assert!(rig.stored(&chat) && rig.mark(&chat).is_some());
    // The released session reads as never there, and its name can be used again.
    assert!(matches!(
        ServeHandler::run_status_reply(&rig.registry, &short, RunId("r1".into())).await,
        Err(ServeError::UnknownSession)
    ));
    rig.seed_in(CLASS, &short, &finished(None), false).await;
    rig.registry.actor_for(&short).await.unwrap();
}

#[tokio::test]
async fn a_part_is_released_once_and_only_by_its_owner_after_the_session_was_left() {
    let rig = Rig::new("part-release", Duration::from_secs(600)).await;
    let key = rig.key("chat");
    let part = seed_chat(&rig, &key, &[freeze()]).await;
    let before = rig.files();
    assert_eq!(rig.release_part(&part).await, Err("sealed_part_in_use"));
    assert_eq!(rig.files(), before);
    rig.leave(&key).await.unwrap();
    let before = rig.files();
    for principal in [
        None,
        Some(&module("somebody-else")),
        Some(&BindPrincipal::Direct),
    ] {
        assert_eq!(
            rig.release_part_as(&part, principal).await,
            Err("harness_move_not_permitted")
        );
    }
    // Another incarnation, another session at the address, and a session that never was.
    let other_session = format!("{}{}", &part.locator[..20], "0".repeat(64));
    let nowhere = format!("p1.fedcba9876543210{}", &part.locator[19..]);
    for wrong in [
        PartRef {
            incarnation: "0".repeat(32),
            ..part.clone()
        },
        PartRef {
            locator: other_session,
            ..part.clone()
        },
        PartRef {
            locator: nowhere,
            ..part.clone()
        },
    ] {
        assert_eq!(rig.release_part(&wrong).await, Ok(false), "{wrong:?}");
    }
    // What this build can't read is no proof that the part is gone.
    for (locator, incarnation) in [
        ("p2.whatever", part.incarnation.as_str()),
        ("../../elsewhere", part.incarnation.as_str()),
        (part.locator.as_str(), "short"),
    ] {
        let wrong = PartRef {
            locator: locator.into(),
            incarnation: incarnation.into(),
            ..part.clone()
        };
        assert_eq!(rig.release_part(&wrong).await, Err("invalid_params"));
    }
    let mut foreign = release_request(&part);
    foreign.part.store = "thalamus-harness".into();
    let error = rig
        .registry
        .release_part(Some(&owner()), &SendScope::Internal, &foreign)
        .await
        .unwrap_err();
    assert_eq!(
        error.detail(),
        Some(serde_json::json!({"field": "part.store"}))
    );
    assert_eq!(rig.files(), before);

    assert_eq!(rig.release_part(&part).await, Ok(true));
    assert!(!rig.stored(&key) && rig.mark(&key).is_none());
    assert_eq!(rig.release_part(&part).await, Ok(false));
    assert_eq!(rig.restarted().await.release_part(&part).await, Ok(false));
}

#[tokio::test]
async fn a_part_stays_while_a_session_here_names_it() {
    let rig = Arc::new(Rig::new("part-named", Duration::from_secs(600)).await);
    let (first, second) = (rig.key("first"), rig.key("second"));
    let part = left_chat(&rig, &first).await;
    let earlier = [EarlierPart {
        store: crate::store_open::PART_STORE.into(),
        part: part.clone(),
    }];
    let named = rig
        .runtime
        .name_parts(&earlier, &addr(&second))
        .await
        .unwrap();
    // The session that will need the part doesn't exist yet, so only the guard protects it.
    let release = tokio::spawn({
        let (rig, part) = (rig.clone(), part.clone());
        async move { rig.release_part(&part).await }
    });
    for _ in 0..50 {
        tokio::task::yield_now().await;
    }
    assert!(!release.is_finished());
    seed_continuing(&rig, &second, &part).await;
    drop(named);
    assert_eq!(release.await.unwrap(), Err("sealed_part_in_use"));
    // Nothing of this depends on the index database.
    assert!(!rig.root.join("run-index.db").exists());
    let rig = rig.restarted().await;
    assert_eq!(rig.release_part(&part).await, Err("sealed_part_in_use"));
    assert_eq!(
        part_names::list(&rig.root, &addr(&first).0)
            .unwrap()
            .unwrap(),
        [addr(&second).0]
    );

    // Its head can't be read: a folder is in its place.
    let head =
        broca_records::session_storage::session_storage_head(&rig.root, CLASS, &addr(&second).0);
    let aside = head.with_extension("aside");
    std::fs::rename(&head, &aside).unwrap();
    std::fs::create_dir(&head).unwrap();
    let before = rig.files();
    assert_eq!(rig.release_part(&part).await, Err("sealed_part_in_use"));
    assert_eq!(rig.files(), before, "an unreadable head cost a name");
    std::fs::remove_dir(&head).unwrap();
    // Damaged, and the only one that could say it needs the part.
    std::fs::write(&head, b"not a head").unwrap();
    assert_eq!(rig.release_part(&part).await, Err("sealed_part_in_use"));
    std::fs::rename(&aside, &head).unwrap();

    // The second session goes; its name is a leftover then.
    assert!(matches!(
        rig.service
            .delete_store_session_for_operator(&rig.runtime, &second, DEADLINE_MS, false)
            .await
            .unwrap(),
        crate::retention::store::OperatorDeletion::Deleted
    ));
    assert_eq!(rig.release_part(&part).await, Ok(true));
    assert_eq!(
        part_names::list(&rig.root, &addr(&first).0).unwrap(),
        Some(Vec::new())
    );
    assert!(!rig.stored(&first) && rig.mark(&first).is_none());
}

/// Between the request's checks and the deletion another session may have taken the address. The
/// deletion looks again under the lease, and leaves any but the one that was named alone.
#[tokio::test]
async fn a_deletion_leaves_another_incarnation_alone() {
    let rig = Rig::new("part-other-incarnation", Duration::from_secs(600)).await;
    let key = rig.key("chat");
    let part = left_chat(&rig, &key).await;
    let before = rig.files();
    let delete = async |incarnation: &str| {
        rig.service
            .delete_left_session(&rig.runtime, &key, incarnation, DEADLINE_MS)
            .await
    };
    assert!(delete(&"0".repeat(32)).await.is_err());
    assert_eq!(rig.files(), before);
    delete(&part.incarnation).await.unwrap();
    assert!(!rig.stored(&key));
}

/// A session that was left itself still names its earlier parts while its files are here.
#[tokio::test]
async fn a_left_session_still_names_its_earlier_parts() {
    let rig = Rig::new("part-named-by-left", Duration::from_secs(600)).await;
    let (first, second) = (rig.key("first"), rig.key("second"));
    let part = left_chat(&rig, &first).await;
    let earlier = [EarlierPart {
        store: crate::store_open::PART_STORE.into(),
        part: part.clone(),
    }];
    drop(
        rig.runtime
            .name_parts(&earlier, &addr(&second))
            .await
            .unwrap(),
    );
    seed_continuing(&rig, &second, &part).await;
    mark_as_left(&rig, &second, false);
    assert_eq!(rig.release_part(&part).await, Err("sealed_part_in_use"));
    assert_eq!(rig.release(&second).await, Ok(ReleaseState::deleted()));
    assert_eq!(rig.release_part(&part).await, Ok(true));
}

/// Only parts of this store get names here.
#[tokio::test]
async fn parts_of_another_store_are_not_named() {
    let rig = Rig::new("part-foreign", Duration::from_secs(600)).await;
    let (first, second) = (rig.key("first"), rig.key("second"));
    let part = left_chat(&rig, &first).await;
    let earlier = [EarlierPart {
        store: "thalamus-harness".into(),
        part,
    }];
    drop(
        rig.runtime
            .name_parts(&earlier, &addr(&second))
            .await
            .unwrap(),
    );
    let names = std::fs::read_dir(rig.root.join("part-names")).unwrap();
    assert_eq!(names.count(), 0);
}

/// A backup brings back the sessions but not the names, and not the marks that a session was
/// left. What the sessions need is read from their heads before any part is released.
#[tokio::test]
async fn a_restored_store_knows_what_its_sessions_need() {
    let rig = Rig::new("part-restored", Duration::from_secs(600)).await;
    let (first, second) = (rig.key("first"), rig.key("second"));
    let part = left_chat(&rig, &first).await;
    seed_continuing(&rig, &second, &part).await;
    let mark = left::left_path(&rig.root, &addr(&first).0);
    std::fs::remove_file(&mark).unwrap();
    std::fs::remove_dir_all(rig.root.join("part-names")).unwrap();
    let head = |key: &BindIdentity| {
        broca_records::session_storage::session_storage_head(&rig.root, CLASS, &addr(key).0)
    };
    // A session whose head can't be read may need any part, whether it is damaged or can't even
    // be looked at. Nothing is released then.
    let other = rig.key("other");
    rig.seed_in(CLASS, &other, &finished(None), false).await;
    let kept = std::fs::read(head(&other)).unwrap();
    for damaged in [true, false] {
        std::fs::remove_file(head(&other)).unwrap();
        if damaged {
            std::fs::write(head(&other), b"not a head").unwrap();
        } else {
            std::fs::create_dir(head(&other)).unwrap();
        }
        let logs = broca_test_support::LogCapture::new();
        let rig = logs.scope_future(rig.restarted()).await;
        assert!(logs.events().iter().any(|event| {
            event.fields.get("session") == Some(&addr(&other).0)
                && event.message().contains("could not read which other")
        }));
        rig.leave(&first).await.unwrap();
        assert!(rig.mark(&first).is_some());
        assert_eq!(rig.release_part(&part).await, Err("sealed_part_in_use"));
        assert!(!rig.root.join("part-names").exists());
        if damaged {
            std::fs::remove_file(head(&other)).unwrap();
        } else {
            std::fs::remove_dir(head(&other)).unwrap();
        }
        std::fs::write(head(&other), &kept).unwrap();
    }

    let rig = rig.restarted().await;
    assert_eq!(rig.release_part(&part).await, Err("sealed_part_in_use"));
    assert_eq!(
        part_names::list(&rig.root, &addr(&first).0).unwrap(),
        Some(vec![addr(&second).0])
    );
    assert!(!rig.root.join("part-names.partial").exists());

    // The heads are read once: later starts don't even see that one is damaged.
    std::fs::write(head(&other), b"not a head").unwrap();
    let logs = broca_test_support::LogCapture::new();
    let rig = logs.scope_future(rig.restarted()).await;
    assert!(!logs
        .events()
        .iter()
        .any(|event| event.message().contains("could not read which other")));
    rig.service
        .delete_store_session_for_operator(&rig.runtime, &second, DEADLINE_MS, false)
        .await
        .unwrap();
    assert_eq!(rig.release_part(&part).await, Ok(true));
}

/// A session may begin to need a part while the names aren't complete, as when another session's
/// head can't be read. Its name is kept until they are.
#[tokio::test]
async fn a_name_written_before_the_names_are_complete_is_kept() {
    let rig = Rig::new("part-partial", Duration::from_secs(600)).await;
    let (first, second) = (rig.key("first"), rig.key("second"));
    let part = left_chat(&rig, &first).await;
    std::fs::remove_dir_all(rig.root.join("part-names")).unwrap();
    let earlier = [EarlierPart {
        store: crate::store_open::PART_STORE.into(),
        part: part.clone(),
    }];
    drop(
        rig.runtime
            .name_parts(&earlier, &addr(&second))
            .await
            .unwrap(),
    );
    assert!(!rig.root.join("part-names").exists());
    // The session itself was never created.
    let rig = rig.restarted().await;
    assert_eq!(
        part_names::list(&rig.root, &addr(&first).0).unwrap(),
        Some(vec![addr(&second).0])
    );
    assert_eq!(rig.release_part(&part).await, Ok(true));
}

/// A mark without a session is what a deletion leaves when it stops before its last step.
/// Retention finishes it when nobody asks again.
#[tokio::test]
async fn retention_removes_the_mark_of_a_session_that_is_gone() {
    let rig = Rig::new("left-orphan-mark", Duration::from_secs(600)).await;
    let (gone, kept) = (rig.key("gone"), rig.key("kept"));
    write_mark(&rig, &gone, &"0".repeat(32), true);
    left_chat(&rig, &kept).await;
    rig.service
        .sweep_store(&rig.runtime, DEADLINE_MS, true)
        .await;
    assert!(rig.mark(&gone).is_none());
    assert!(rig.mark(&kept).is_some());
}
