use super::*;

pub(super) fn plant_move_mark(rig: &Rig, chat: &Chat, key: &DeploymentKey, cut: &str) -> PathBuf {
    let head = chat.head(&rig.live(), key);
    let identity = hex(&head.history_identity.unwrap().0);
    let incarnation = hex(&head.incarnation.0);
    let scope = Some(move_fence::MovedHistory {
        incarnation: &incarnation,
        identity: &identity,
    });
    let sidecar = move_fence::moving_path(&rig.state, &chat.addr.0);
    let freeze = move_fence::Freeze {
        cut_id: cut.into(),
        end_offset: 1,
        lineage_id: "chat".into(),
        store_head_version: None,
    };
    move_fence::freeze_history(&rig.state, &sidecar, &freeze, scope)
        .unwrap()
        .unwrap();
    move_fence::release_history(&rig.state, &sidecar, cut, "other-box", scope)
        .unwrap()
        .unwrap();
    move_fence::moved_path(&rig.state, &chat.addr.0, Some(&identity))
}

pub(super) async fn rewrite_head(
    rig: &Rig,
    chat: &Chat,
    key: &DeploymentKey,
    edit: impl FnOnce(&mut head::Head),
) {
    use broca_session_store::backend::SessionBackend;
    let backend = LocalBackend::new(rig.live());
    let (bytes, version) = backend.read_stored_head(&chat.addr).unwrap().unwrap();
    let (mut value, data_key) = head::open(&bytes, key).unwrap();
    edit(&mut value);
    let updated = head::seal(&value, &data_key);
    assert_ne!(updated, bytes);
    backend
        .write_head(&chat.addr, &updated, Some(version), version + 1)
        .await
        .unwrap();
}

#[tokio::test]
async fn undo_refuses_a_new_cut_of_a_chat_that_was_closed_at_place() {
    for cipher in CIPHERS {
        let rig = Rig::new(false);
        let key = deployment(cipher);
        let chat = Chat::create(&rig.entry(), "archived-twice", &key, &delivered("saved")).await;
        close_head(&rig.entry(), &chat, &key, Fate::Archived).await;
        rig.seal();
        rig.place().await.unwrap();
        rig.start(&Attempt {
            keys: Some(&|| Ok(keys(&key))),
            ..Attempt::default()
        })
        .await
        .unwrap();
        rewrite_head(&rig, &chat, &key, |head| {
            let Residence::Archived(archived) = &mut head.residence else {
                panic!("the installed chat was already archived")
            };
            archived.cut_id = "another-cut".into();
        })
        .await;
        assert!(move_fence::moved_names(&rig.state).unwrap().is_empty());
        assert_eq!(
            rig.undo(&Attempt::default()).await,
            Err(CheckError::Refused(
                crate::store_replacement::CHAT_MOVED_SINCE
            ))
        );
    }
}

#[tokio::test]
async fn undo_refuses_a_different_move_in_the_same_recorded_mark_file() {
    for cipher in CIPHERS {
        let mut rig = Rig::new(false);
        rig.this_computer = true;
        let key = deployment(cipher);
        let chat = Chat::create(&rig.entry(), "moved-twice", &key, &delivered("saved")).await;
        fs::create_dir_all(&rig.state).unwrap();
        copy(&rig.entry(), &rig.live());
        close_local(&rig, &chat, &key, Fate::Moved).await;
        let mark = move_fence::moved_path(&rig.state, &chat.addr.0, None);
        let before = fs::read(&mark).unwrap();
        rig.seal();
        rig.place().await.unwrap();
        rig.start(&Attempt {
            keys: Some(&|| Ok(keys(&key))),
            ..Attempt::default()
        })
        .await
        .unwrap();
        assert!(matches!(
            chat.head(&rig.live(), &key).residence,
            Residence::Local(())
        ));
        assert_eq!(fs::read(&mark).unwrap(), before);
        let mut changed: Tombstone = serde_json::from_slice(&before).unwrap();
        let Tombstone::Moved(moved) = &mut changed else {
            panic!("expected a move mark")
        };
        moved.cut_id = "another-cut".into();
        fs::write(&mark, serde_json::to_vec(&changed).unwrap()).unwrap();
        assert_eq!(
            rig.undo(&Attempt::default()).await,
            Err(CheckError::Refused(
                crate::store_replacement::CHAT_MOVED_SINCE
            ))
        );
    }
}

#[tokio::test]
async fn later_terminal_move_of_an_original_chat_refuses_undo_even_after_deletion() {
    for cipher in CIPHERS {
        for deleted in [false, true] {
            let mut rig = Rig::new(false);
            rig.this_computer = true;
            let key = deployment(cipher);
            let chat = Chat::create(&rig.entry(), "goes-away", &key, &delivered("saved")).await;
            fs::create_dir_all(&rig.state).unwrap();
            copy(&rig.entry(), &rig.live());
            rig.seal();
            rig.place().await.unwrap();
            let provider = || Ok(keys(&key));
            rig.start(&Attempt {
                keys: Some(&provider),
                ..Attempt::default()
            })
            .await
            .unwrap();
            close_head(&rig.live(), &chat, &key, Fate::Moved).await;
            plant_move_mark(&rig, &chat, &key, "moved-cut");
            if deleted {
                for group in ["heads", "logs", "objects"] {
                    let path = rig.live().join(group).join(&chat.addr.0);
                    if path.exists() {
                        fs::remove_dir_all(path).unwrap();
                    }
                }
            }
            let live = snapshot(&rig.live());
            let old = snapshot(&rig.previous());
            assert_eq!(
                rig.undo(&Attempt::default()).await,
                Err(CheckError::Refused(
                    crate::store_replacement::CHAT_MOVED_SINCE
                ))
            );
            assert_eq!(snapshot(&rig.live()), live);
            assert_eq!(snapshot(&rig.previous()), old);
        }
    }
}

#[tokio::test]
async fn a_leave_accepted_after_place_does_not_close_the_matching_original_returned_by_undo() {
    for cipher in CIPHERS {
        let mut rig = Rig::new(false);
        rig.this_computer = true;
        let key = deployment(cipher);
        let chat = Chat::create(&rig.entry(), "leave-after-place", &key, &delivered("saved")).await;
        fs::create_dir_all(&rig.state).unwrap();
        copy(&rig.entry(), &rig.live());
        rig.seal();
        rig.place().await.unwrap();
        let provider = || Ok(keys(&key));
        let start = || Attempt {
            keys: Some(&provider),
            ..Attempt::default()
        };
        rig.start(&start()).await.unwrap();
        super::super::leaves::freeze(&chat, &rig, &key).await;
        let registry = reader(&rig.state, &key).await;
        super::super::leaves::leave(&registry, &chat).await;
        assert!(registry.stop_and_seal().await);
        drop(registry);
        check_fate(&rig, &chat, &key, Fate::Left).await;
        assert_eq!(rig.undo(&Attempt::default()).await, Ok(UndoOutcome::Staged));
        rig.start_return(&start(), AT + 1).await.unwrap();
        check_fate(&rig, &chat, &key, Fate::Open).await;
    }
}

#[tokio::test]
async fn changing_the_saved_original_to_archived_cannot_make_it_eligible_for_undo() {
    for cipher in CIPHERS {
        let mut rig = Rig::new(false);
        rig.this_computer = true;
        let key = deployment(cipher);
        let chat = Chat::create(&rig.entry(), "changed-original", &key, &delivered("saved")).await;
        fs::create_dir_all(&rig.state).unwrap();
        copy(&rig.entry(), &rig.live());
        rig.seal();
        rig.place().await.unwrap();
        rig.start(&Attempt {
            keys: Some(&|| Ok(keys(&key))),
            ..Attempt::default()
        })
        .await
        .unwrap();
        close_head(&rig.previous(), &chat, &key, Fate::Archived).await;
        let before = snapshot(&rig.live());
        assert_eq!(rig.undo(&Attempt::default()).await, Err(DAMAGED));
        assert_eq!(snapshot(&rig.live()), before);
    }
}

#[tokio::test]
async fn undo_takes_back_a_new_chat_that_arrived_closed_even_after_its_head_is_rewritten() {
    for cipher in CIPHERS {
        let rig = Rig::new(false);
        let key = deployment(cipher);
        let chat = Chat::create(&rig.entry(), "arrives-closed", &key, &delivered("saved")).await;
        close_head(&rig.entry(), &chat, &key, Fate::Archived).await;
        rig.seal();
        rig.place().await.unwrap();
        let provider = || Ok(keys(&key));
        let start = || Attempt {
            keys: Some(&provider),
            ..Attempt::default()
        };
        rig.start(&start()).await.unwrap();
        check_fate(&rig, &chat, &key, Fate::Archived).await;
        rewrite_head(&rig, &chat, &key, |head| head.history_version += 1).await;
        assert_eq!(rig.undo(&Attempt::default()).await, Ok(UndoOutcome::Staged));
        rig.start_return(&start(), AT + 1).await.unwrap();
        assert!(!rig.live().exists());
    }
}
