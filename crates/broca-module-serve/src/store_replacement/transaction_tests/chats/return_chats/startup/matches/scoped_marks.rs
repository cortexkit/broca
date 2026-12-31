use super::*;

#[tokio::test]
async fn a_move_mark_alone_makes_the_local_match_closed_in_either_mode() {
    for cipher in CIPHERS {
        for (this_computer, backup_fate) in [(false, Fate::Open), (true, Fate::Archived)] {
            let mut rig = Rig::new(false);
            rig.this_computer = this_computer;
            let key = deployment(cipher);
            let chat = Chat::create(&rig.entry(), "mark-only", &key, &[]).await;
            fs::create_dir_all(&rig.state).unwrap();
            copy(&rig.entry(), &rig.live());
            close_head(&rig.entry(), &chat, &key, backup_fate).await;
            let original = chat.head(&rig.live(), &key);
            assert!(matches!(original.residence, Residence::Local(())));
            // Write the terminal mark without updating the head, so only the mark closes it.
            move_fence::atomic_json(
                &rig.state,
                &move_fence::moved_path(&rig.state, &chat.addr.0, None),
                &Tombstone::Moved(Moved {
                    cut_id: "release-cut".into(),
                    holder: "elsewhere".into(),
                    lineage_id: "chat".into(),
                    holder_box: None,
                }),
            )
            .unwrap();

            rig.seal();
            assert_eq!(
                preview(&rig).await.unwrap()["comes_back"][0]["count"],
                json!(1)
            );
            rig.place().await.unwrap();
            assert_eq!(
                rig.receipt().binding.replaced,
                std::slice::from_ref(&chat.addr)
            );
        }
    }
}

#[tokio::test]
async fn undo_carries_the_original_move_mark_from_its_previous_history() {
    use broca_records::floor::{raise_floor, FEATURE_FLOOR_FILENAME, REPLACED_HISTORY_FEATURE};
    use broca_session_store::codec::Id128;

    for cipher in CIPHERS {
        let rig = Rig::new(false);
        let key = deployment(cipher);
        let chat = Chat::create(&rig.entry(), "scoped-original", &key, &[]).await;
        fs::create_dir_all(&rig.state).unwrap();
        copy(&rig.entry(), &rig.live());
        // Give the original an existing history without needing a separate restore transaction.
        let incarnation = chat.head(&rig.live(), &key).incarnation;
        let old = if incarnation == Id128([0x33; 16]) {
            Id128([0x44; 16])
        } else {
            Id128([0x33; 16])
        };
        raise_floor(
            &rig.state.join(FEATURE_FLOOR_FILENAME),
            &[REPLACED_HISTORY_FEATURE],
        )
        .unwrap();
        later::rewrite_head(&rig, &chat, &key, |head| {
            head.history_identity = Some(old);
            head.features.push(REPLACED_HISTORY_FEATURE.into());
            head.features.sort_unstable();
        })
        .await;
        later::plant_move_mark(&rig, &chat, &key, "earlier-cut");
        let Some(Tombstone::Moved(mark)) =
            move_fence::read_moved(&rig.state, &chat.addr.0, Some(&hex(&old.0))).unwrap()
        else {
            panic!("expected a move mark for the original history");
        };
        assert!(move_fence::read_moved(&rig.state, &chat.addr.0, None)
            .unwrap()
            .is_none());
        rig.seal();
        rig.place().await.unwrap();
        assert_eq!(
            rig.receipt().binding.replaced,
            std::slice::from_ref(&chat.addr)
        );
        let provider = || Ok(keys(&key));
        let start = || Attempt {
            keys: Some(&provider),
            ..Attempt::default()
        };
        rig.start(&start()).await.unwrap();
        check_fate(&rig, &chat, &key, Fate::Open).await;
        assert_eq!(rig.undo(&Attempt::default()).await, Ok(UndoOutcome::Staged));
        rig.start_return(&start(), AT + 1).await.unwrap();
        let returned = chat.head(&rig.live(), &key);
        let new = returned.history_identity.unwrap();
        assert_ne!(old, new);
        let Some(Tombstone::Moved(carried)) = move_fence::matching_moved(
            &rig.state,
            &chat.addr.0,
            &hex(&returned.incarnation.0),
            Some(&hex(&new.0)),
        )
        .unwrap() else {
            panic!("expected a move mark for the returned history");
        };
        assert_eq!(carried, mark);
        check_fate(&rig, &chat, &key, Fate::Moved).await;
    }
}
