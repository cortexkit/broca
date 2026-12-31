use broca_module::registry::OpenError;
use broca_module::serve::{ServeError, ServeHandler, SessionReadRequest};
use broca_module::LineageRegistry;
use broca_protocol::SendScope;
use broca_records::{move_fence::left, part_names};
use broca_session_store::codec::hex;
use broca_session_store::record::HarnessFrozen;
use cortexkit_role_llm_runner::sealed::LeaveRequest;

use super::history::{bind, readable_turn, reader};
use super::receipts::send;
use super::*;
use tokio_util::sync::CancellationToken;

const MOVE: &str = "switch-to-other-harness";

fn frozen() -> Record {
    Record::HarnessFrozen(HarnessFrozen {
        move_id: MOVE.into(),
        request_key: "freeze-one".into(),
    })
}

pub(super) async fn freeze(chat: &Chat, rig: &Rig, key: &DeploymentKey) {
    let mut writer = Session::load(
        LocalBackend::for_state_root(rig.live(), &rig.state),
        chat.addr.clone(),
        chat.triple(),
        key,
    )
    .await
    .unwrap();
    writer.append(&[frozen()], true).await.unwrap();
    writer.close().await.unwrap();
}

pub(super) async fn leave(registry: &LineageRegistry, chat: &Chat) {
    registry
        .leave_session(
            &bind(chat),
            Some(&sender("fixture-sender")),
            &SendScope::Unstamped,
            &LeaveRequest::new(MOVE, "leave-one"),
        )
        .await
        .unwrap();
}

async fn abort(registry: &LineageRegistry, chat: &Chat, move_id: &str) -> Value {
    broca_module::sealed_history::answer(
        registry,
        &bind(chat),
        Some(&sender("fixture-sender")),
        &SendScope::Unstamped,
        None,
        "harness_move.abort",
        &json!({"move_id":move_id,"request_key":"abort-one"}),
    )
    .await
    .unwrap()
    .unwrap()
}

fn mark_for(rig: &Rig, chat: &Chat, key: &DeploymentKey) -> Option<left::Left> {
    let head = chat.head(&rig.live(), key);
    left::matching(
        &rig.state,
        &chat.addr.0,
        &hex(&head.incarnation.0),
        head.history_identity.map(|id| hex(&id.0)).as_deref(),
    )
    .unwrap()
}

async fn staged_place(rig: &Rig) {
    rig.seal();
    rig.place().await.unwrap();
}

async fn place(rig: &Rig, key: &DeploymentKey) {
    staged_place(rig).await;
    rig.start(&Attempt {
        keys: Some(&|| Ok(keys(key))),
        ..Attempt::default()
    })
    .await
    .unwrap();
}

async fn undo(rig: &Rig, key: &DeploymentKey) {
    assert_eq!(repeat(rig).await, Ok(UndoOutcome::Staged));
    rig.start_return(
        &Attempt {
            keys: Some(&|| Ok(keys(key))),
            ..Attempt::default()
        },
        AT + 1,
    )
    .await
    .unwrap();
}

async fn backup_chat(rig: &Rig, name: &str, key: &DeploymentKey, was_frozen: bool) -> Chat {
    let mut records = readable_turn(name, 1).to_vec();
    if was_frozen {
        records.push(frozen());
    }
    Chat::create(&rig.entry(), name, key, &records).await
}

async fn local_frozen(rig: &Rig, name: &str, key: &DeploymentKey) -> Chat {
    let chat = Chat::create(&rig.live(), name, key, &delivered(name)).await;
    freeze(&chat, rig, key).await;
    chat
}

fn remove_left_copy(rig: &Rig, chat: &Chat) {
    for folder in ["heads", "logs", "objects"] {
        let path = rig.live().join(folder).join(&chat.addr.0);
        if path.exists() {
            broca_test_support::remove_rig_dir(path);
        }
    }
    assert!(left::left_path(&rig.state, &chat.addr.0).is_file());
}

#[tokio::test]
async fn same_computer_place_ignores_a_left_mark_whose_session_files_are_gone() {
    for cipher in CIPHERS {
        for move_id in [MOVE, "restore:the-coordinator-probed"] {
            let mut rig = Rig::new(false);
            rig.this_computer = true;
            let key = deployment(cipher);
            let saved_frozen = backup_chat(&rig, "frozen-before", &key, true).await;
            let leave_frozen = backup_chat(&rig, "leave-frozen-again", &key, true).await;
            let saved_live = backup_chat(&rig, "live-before", &key, false).await;
            let send_live = backup_chat(&rig, "can-send", &key, false).await;
            let before_backup = backup_chat(&rig, "left-before", &key, true).await;
            fs::create_dir_all(&rig.state).unwrap();
            crate::store_replacement::tree::copy_tree(
                &rig.entry(),
                &rig.live(),
                TreeKind::Entry,
                |_| Ok(()),
            )
            .unwrap();
            let local = local_frozen(&rig, "local-only", &key).await;
            let local_later = local_frozen(&rig, "local-left-after-place", &key).await;
            for chat in [&saved_live, &send_live] {
                freeze(chat, &rig, &key).await;
            }
            let registry = reader(&rig.state, &key).await;
            for chat in [
                &saved_frozen,
                &leave_frozen,
                &saved_live,
                &send_live,
                &before_backup,
                &local,
            ] {
                leave(&registry, chat).await;
            }
            assert!(registry.stop_and_seal().await);
            drop(registry);

            let local_mark = mark_for(&rig, &local, &key).unwrap();
            // A release can be interrupted after removing the session files but before removing
            // the leave. Other live addresses still participate in the ordinary Place and Undo.
            for chat in [
                &saved_frozen,
                &leave_frozen,
                &saved_live,
                &send_live,
                &before_backup,
            ] {
                remove_left_copy(&rig, chat);
            }
            place(&rig, &key).await;
            assert_eq!(mark_for(&rig, &local, &key), Some(local_mark));
            let registry = reader(&rig.state, &key).await;
            assert!(matches!(
                registry.check_move(&bind(&local), true),
                Err(OpenError::SessionLeft)
            ));
            for chat in [&saved_frozen, &before_backup] {
                assert!(matches!(
                    registry.send(send(chat, "blocked")).await,
                    Err(ServeError::HarnessFrozen)
                ));
            }
            let result = abort(&registry, &saved_frozen, move_id).await;
            assert_eq!(
                result,
                if move_id == MOVE {
                    json!({})
                } else {
                    json!({"lifted":"frozen"})
                }
            );
            assert!(saved_frozen
                .view(&rig.live(), &key)
                .await
                .operations
                .harness_freeze
                .is_none());
            leave(&registry, &leave_frozen).await;
            leave(&registry, &before_backup).await;
            registry
                .read(SessionReadRequest::new(bind(&saved_live), None, None))
                .await
                .unwrap();
            leave(&registry, &saved_live).await;
            leave(&registry, &local_later).await;
            // A queued send exercises admission without a model provider in this fixture.
            registry.begin_accepting_drain(u64::MAX);
            registry.send(send(&send_live, "a-new-send")).await.unwrap();
            for chat in [&leave_frozen, &before_backup, &saved_live] {
                assert!(matches!(
                    registry.check_move(&bind(chat), true),
                    Err(OpenError::SessionLeft)
                ));
                assert!(mark_for(&rig, chat, &key).unwrap().history().is_some());
            }
            assert!(registry.stop_and_seal().await);
            drop(registry);

            undo(&rig, &key).await;
            let registry = reader(&rig.state, &key).await;
            for chat in [&local, &local_later] {
                assert!(matches!(
                    registry.check_move(&bind(chat), false),
                    Err(OpenError::SessionLeft)
                ));
            }
            let carried = mark_for(&rig, &local, &key).unwrap();
            assert_eq!(
                carried.with_history(None),
                left::read_left(&rig.state, &local.addr.0).unwrap().unwrap()
            );
            assert!(registry.stop_and_seal().await);
        }
    }
}

#[tokio::test]
async fn undo_carries_only_the_original_history_including_an_unreadable_leave() {
    for cipher in CIPHERS {
        let rig = Rig::new(true);
        let key = deployment(cipher);
        let damaged = local_frozen(&rig, "damaged-leave", &key).await;
        let usable = Chat::create(
            &rig.live(),
            "undamaged",
            &key,
            &readable_turn("undamaged", 1),
        )
        .await;
        let later = backup_chat(&rig, "left-only-after-place", &key, true).await;
        let old = left::left_path(&rig.state, &damaged.addr.0);
        fs::create_dir_all(old.parent().unwrap()).unwrap();
        let torn = b"{\"version\":1,\"broken\":\xff";
        fs::write(&old, torn).unwrap();
        place(&rig, &key).await;

        let registry = reader(&rig.state, &key).await;
        assert!(registry.check_move(&bind(&damaged), false).is_err());
        leave(&registry, &later).await;
        assert!(registry.stop_and_seal().await);
        drop(registry);

        undo(&rig, &key).await;
        let history = hex(&damaged.head(&rig.live(), &key).history_identity.unwrap().0);
        let carried = left::history_path(&rig.state, &damaged.addr.0, Some(&history));
        assert_eq!(fs::read(carried).unwrap(), torn);
        let registry = reader(&rig.state, &key).await;
        assert!(registry.check_move(&bind(&damaged), false).is_err());
        registry
            .read(SessionReadRequest::new(bind(&usable), None, None))
            .await
            .unwrap();
        assert!(LocalBackend::new(rig.live())
            .read_stored_head(&later.addr)
            .unwrap()
            .is_none());
        assert_eq!(
            left::left_names(&rig.state)
                .unwrap()
                .into_iter()
                .filter(|(addr, _)| addr == &later.addr.0)
                .count(),
            1
        );
        assert!(registry.stop_and_seal().await);
    }
}

#[tokio::test]
async fn cutting_leave_carry_or_part_name_invalidation_resumes_with_safe_names() {
    for cipher in CIPHERS {
        let rig = Rig::new(true);
        let key = deployment(cipher);
        let chat = local_frozen(&rig, "left-then-resumed", &key).await;
        let incoming = backup_chat(&rig, "not-left", &key, false).await;
        let registry = reader(&rig.state, &key).await;
        leave(&registry, &chat).await;
        assert!(registry.stop_and_seal().await);
        drop(registry);
        let old = chat.head(&rig.live(), &key);
        let get_keys = || Ok(keys(&key));
        let run = || Attempt {
            keys: Some(&get_keys),
            ..Attempt::default()
        };

        part_names::finish(&rig.state).unwrap();
        staged_place(&rig).await;
        for (at, complete) in [
            ("before invalidating part names", true),
            ("part names invalidated", false),
        ] {
            let _cut = cut_at(at);
            assert_eq!(rig.start(&run()).await, Err(STOP), "{at}");
            assert_eq!(part_names::complete(&rig.state).unwrap(), complete, "{at}");
            assert!(LocalBackend::new(rig.live())
                .read_stored_head(&incoming.addr)
                .unwrap()
                .is_none());
            assert_eq!(
                chat.head(&rig.live(), &key).history_identity,
                old.history_identity
            );
        }
        rig.start(&run()).await.unwrap();
        assert_eq!(part_names::list(&rig.state, &chat.addr.0).unwrap(), None);
        part_names::finish(&rig.state).unwrap();
        let installed = chat.head(&rig.live(), &key);
        let live_mark = mark_for(&rig, &chat, &key);
        assert_eq!(repeat(&rig).await, Ok(UndoOutcome::Staged));
        for (at, count) in [
            ("before return leave mark", 1),
            ("return leave mark carried", 2),
        ] {
            let _cut = cut_at(at);
            assert_eq!(rig.start_return(&run(), AT + 1).await, Err(STOP), "{at}");
            assert_eq!(left::left_names(&rig.state).unwrap().len(), count, "{at}");
            assert!(part_names::complete(&rig.state).unwrap());
            assert_eq!(mark_for(&rig, &chat, &key), live_mark);
        }
        for (at, complete) in [
            ("before invalidating part names", true),
            ("part names invalidated", false),
        ] {
            let _cut = cut_at(at);
            assert_eq!(rig.start_return(&run(), AT + 1).await, Err(STOP), "{at}");
            assert_eq!(part_names::complete(&rig.state).unwrap(), complete, "{at}");
            assert_eq!(
                chat.head(&rig.live(), &key).history_identity,
                installed.history_identity
            );
        }
        rig.start_return(&run(), AT + 1).await.unwrap();
        assert_eq!(part_names::list(&rig.state, &chat.addr.0).unwrap(), None);
        assert_eq!(left::left_names(&rig.state).unwrap().len(), 3);
        assert!(mark_for(&rig, &chat, &key).is_some());
    }
}

#[tokio::test]
async fn two_places_of_the_same_frozen_chat_and_undo_preserve_which_history_was_left() {
    for cipher in CIPHERS {
        let mut first = Rig::new(false);
        first.this_computer = true;
        let key = deployment(cipher);
        let chat = backup_chat(&first, "same-address-twice", &key, true).await;
        fs::create_dir_all(&first.state).unwrap();
        crate::store_replacement::tree::copy_tree(
            &first.entry(),
            &first.live(),
            TreeKind::Entry,
            |_| Ok(()),
        )
        .unwrap();
        let original = reader(&first.state, &key).await;
        leave(&original, &chat).await;
        assert!(original.stop_and_seal().await);
        drop(original);
        assert!(mark_for(&first, &chat, &key).is_some());
        place(&first, &key).await;
        assert!(mark_for(&first, &chat, &key).is_none());
        assert!(chat
            .view(&first.live(), &key)
            .await
            .operations
            .harness_freeze
            .is_some());
        let first_history = chat.head(&first.live(), &key).history_identity;

        let registry = reader(&first.state, &key).await;
        leave(&registry, &chat).await;
        assert!(registry.stop_and_seal().await);
        drop(registry);
        let first_mark = mark_for(&first, &chat, &key).unwrap();

        let mut second = Rig::new(false);
        second.run = "place-matching-backup-again";
        second.this_computer = true;
        second.state.clone_from(&first.state);
        for (path, bytes) in snapshot(&first.entry()) {
            let target = second.entry().join(path);
            fs::create_dir_all(target.parent().unwrap()).unwrap();
            fs::write(target, bytes).unwrap();
        }
        place(&second, &key).await;
        assert_ne!(
            chat.head(&second.live(), &key).history_identity,
            first_history
        );
        assert!(mark_for(&second, &chat, &key).is_none());
        assert_eq!(
            repeat(&first).await,
            Err(CheckError::Refused(crate::store_replacement::NEWER_RESTORE))
        );
        undo(&second, &key).await;
        let returned_mark = mark_for(&second, &chat, &key).unwrap();
        assert_ne!(returned_mark.history(), first_mark.history());
        let registry = reader(&second.state, &key).await;
        assert!(matches!(
            registry.check_move(&bind(&chat), true),
            Err(OpenError::SessionLeft)
        ));
        assert!(registry.stop_and_seal().await);
    }
}

#[tokio::test]
async fn two_places_then_undo_ignore_other_histories_but_not_current_damage() {
    for cipher in CIPHERS {
        let first = Rig::new(false);
        let key = deployment(cipher);
        let chat = backup_chat(&first, "twice-placed", &key, true).await;
        place(&first, &key).await;
        let registry = reader(&first.state, &key).await;
        leave(&registry, &chat).await;
        assert!(registry.stop_and_seal().await);
        drop(registry);
        let first_history = hex(&chat.head(&first.live(), &key).history_identity.unwrap().0);
        let current = left::history_path(&first.state, &chat.addr.0, Some(&first_history));

        let mut second = Rig::new(false);
        second.run = "place-another-backup";
        second.state.clone_from(&first.state);
        backup_chat(&second, "another-address", &key, false).await;
        place(&second, &key).await;
        let second_history = hex(&chat.head(&second.live(), &key).history_identity.unwrap().0);
        assert_eq!(second_history, first_history);
        let old = left::history_path(&second.state, &chat.addr.0, Some(&"ef".repeat(16)));
        let saved = fs::read(&current).unwrap();
        fs::remove_file(&current).unwrap();
        let registry = reader(&second.state, &key).await;
        fs::write(&old, b"other history is unreadable").unwrap();
        assert!(registry.check_move(&bind(&chat), false).is_ok());
        fs::write(&current, b"current history is unreadable").unwrap();
        assert!(registry.check_move(&bind(&chat), false).is_err());
        fs::write(&current, saved).unwrap();
        assert!(registry.stop_and_seal().await);
        drop(registry);

        undo(&second, &key).await;
        let registry = reader(&second.state, &key).await;
        assert!(matches!(
            registry.check_move(&bind(&chat), true),
            Err(OpenError::SessionLeft)
        ));
        assert_ne!(
            mark_for(&second, &chat, &key).unwrap().history(),
            Some(first_history.as_str())
        );
        assert!(registry.stop_and_seal().await);
    }
}

#[tokio::test]
async fn stale_leave_cleanup_waits_for_expiry_and_keeps_unread_heads_and_waiting_imports() {
    use crate::store_replacement::{keeping::KEEP_MS, sweep_exchanges};

    for cipher in CIPHERS {
        let rig = Rig::new(true);
        let key = deployment(cipher);
        let chat = local_frozen(&rig, "interrupted-return", &key).await;
        backup_chat(&rig, "not-returned", &key, false).await;
        let registry = reader(&rig.state, &key).await;
        leave(&registry, &chat).await;
        assert!(registry.stop_and_seal().await);
        drop(registry);
        place(&rig, &key).await;
        assert_eq!(repeat(&rig).await, Ok(UndoOutcome::Staged));
        let staged = record(&rig).unwrap();
        let get_keys = || Ok(keys(&key));
        let run = || Attempt {
            keys: Some(&get_keys),
            ..Attempt::default()
        };
        {
            let _cut = cut_at("return leave mark carried");
            assert_eq!(rig.start_return(&run(), AT + 1).await, Err(STOP));
        }
        let stale = left::left_names(&rig.state)
            .unwrap()
            .into_iter()
            .find_map(|(_, history)| history)
            .unwrap();
        let stale_path = left::history_path(&rig.state, &chat.addr.0, Some(&stale));
        rig.start_return(&run(), AT + 1).await.unwrap();
        let kept = assert_completed(&rig, &staged, AT + 1);
        let kept_record = kept.join(kept_return::NAME);
        let record_bytes = fs::read(&kept_record).unwrap();
        let lock = acquire(&rig.state).unwrap();
        let stop = CancellationToken::new();
        let after = AT + KEEP_MS + 2;
        sweep_exchanges(&lock, &key, AT + KEEP_MS, &stop);
        assert!(stale_path.exists());
        fs::write(&kept_record, b"unreadable kept folder record").unwrap();
        sweep_exchanges(&lock, &key, after, &stop);
        assert!(stale_path.exists());
        fs::write(&kept_record, record_bytes).unwrap();

        let head = rig.live().join("heads").join(&chat.addr.0).join("head");
        let saved = fs::read(&head).unwrap();
        fs::write(&head, b"unreadable current head").unwrap();
        sweep_exchanges(&lock, &key, after, &stop);
        assert!(!kept.exists());
        assert!(stale_path.exists());
        fs::write(&head, saved).unwrap();

        let cuts = rig.state.join("agent-data/cuts");
        fs::create_dir_all(&cuts).unwrap();
        let cut = cuts.join(format!("{}.json", "c".repeat(32)));
        fs::write(&cut, json!({
            "step":"none", "intent":{"op":"import"},
            "refs":[{"ref_kind":"broca-session", "ref":broca_core::agent_session_ref(&bind(&chat))}]
        }).to_string()).unwrap();
        sweep_exchanges(&lock, &key, after, &stop);
        assert!(stale_path.exists());
        fs::remove_file(cut).unwrap();
        fs::write(&stale_path, b"discard only this exact history name").unwrap();
        // A kept folder that the clean-up doesn't know may still belong to an Undo.
        let unknown = kept.parent().unwrap().join("unknown");
        fs::create_dir(&unknown).unwrap();
        sweep_exchanges(&lock, &key, after, &stop);
        assert!(stale_path.exists());
        fs::remove_dir(&unknown).unwrap();
        sweep_exchanges(&lock, &key, after, &stop);
        assert!(!stale_path.exists());
        assert!(mark_for(&rig, &chat, &key).is_some());
    }
}

/// After a restore that nobody has undone there is no kept folder, so only the send checkpoint
/// says that the replaced histories can still come back.
#[tokio::test]
async fn a_restore_keeps_the_leave_mark_of_a_chat_without_files_while_it_can_be_undone() {
    use crate::store_replacement::{keeping::KEEP_MS, sweep_exchanges};

    for cipher in CIPHERS {
        let rig = Rig::new(true);
        let key = deployment(cipher);
        let chat = local_frozen(&rig, "left-before-the-restore", &key).await;
        backup_chat(&rig, "not-returned", &key, false).await;
        let registry = reader(&rig.state, &key).await;
        leave(&registry, &chat).await;
        assert!(registry.stop_and_seal().await);
        drop(registry);
        let marks = || {
            let mut names = left::left_names(&rig.state).unwrap();
            names.retain(|(address, _)| *address == chat.addr.0);
            names
        };
        let left = marks();
        assert_eq!(left.len(), 1);
        remove_left_copy(&rig, &chat);
        place(&rig, &key).await;
        assert_eq!(marks(), left);

        let lock = acquire(&rig.state).unwrap();
        let stop = CancellationToken::new();
        sweep_exchanges(&lock, &key, AT + KEEP_MS - 1, &stop);
        assert_eq!(marks(), left);
        // The first pass after the 30 days retires the checkpoint, and then the mark may go.
        sweep_exchanges(&lock, &key, AT + KEEP_MS + 2, &stop);
        assert!(marks().is_empty());
    }
}
