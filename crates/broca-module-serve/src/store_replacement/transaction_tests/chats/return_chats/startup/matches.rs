use broca_module::registry::OpenError;
use broca_records::move_fence::{self, Archived, Moved, Tombstone};
use broca_session_store::codec::hex;
use broca_session_store::codec::ByteBuf;
use broca_session_store::head::{self, Residence, WrappedKey};
use broca_session_store::keys::wrap;
use broca_session_store::session::moves;

use super::history::{bind, reader};
use super::*;

mod binding;
mod later;
mod mixed;
mod parts;
mod refusals;
mod requirements;
mod reservations;
mod scoped_marks;

#[tokio::test]
async fn two_headless_tombstones_reserve_an_address_but_do_not_close_a_restored_chat() {
    for cipher in CIPHERS {
        let rig = Rig::new(false);
        let key = deployment(cipher);
        let chat = Chat::create(&rig.entry(), "headless", &key, &delivered("saved")).await;
        let old_head = chat.head(&rig.entry(), &key);
        fs::create_dir_all(&rig.state).unwrap();
        let incarnation = hex(&old_head.incarnation.0);
        for (history, cut) in [("11".repeat(16), "first"), ("22".repeat(16), "second")] {
            let sidecar = move_fence::moving_path(&rig.state, &chat.addr.0);
            let scope = Some(move_fence::MovedHistory {
                incarnation: &incarnation,
                identity: &history,
            });
            move_fence::freeze_history(
                &rig.state,
                &sidecar,
                &move_fence::Freeze {
                    cut_id: cut.into(),
                    end_offset: 1,
                    lineage_id: "chat".into(),
                    store_head_version: None,
                },
                scope,
            )
            .unwrap()
            .unwrap();
            move_fence::release_history(&rig.state, &sidecar, cut, "other-box", scope)
                .unwrap()
                .unwrap();
        }
        assert!(matches!(
            crate::store_replacement::check_typed(&rig.state, &rig.entry(), None),
            Err(CheckError::Refused("chat_address_in_use"))
        ));
        check_fate(&rig, &chat, &key, Fate::Moved).await;
        rig.seal();
        assert_eq!(
            preview(&rig).await.unwrap()["comes_back"][0]["count"],
            json!(1)
        );
        rig.place().await.unwrap();
        let provider = || Ok(keys(&key));
        let start = || Attempt {
            keys: Some(&provider),
            ..Attempt::default()
        };
        rig.start(&start()).await.unwrap();
        check_fate(&rig, &chat, &key, Fate::Open).await;
        assert_eq!(move_fence::moved_names(&rig.state).unwrap().len(), 2);
        assert_eq!(rig.undo(&Attempt::default()).await, Ok(UndoOutcome::Staged));
        rig.start_return(&start(), AT + 1).await.unwrap();
        check_fate(&rig, &chat, &key, Fate::Moved).await;
        assert_eq!(move_fence::moved_names(&rig.state).unwrap().len(), 2);
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Fate {
    Open,
    Moved,
    Archived,
    Left,
}

async fn close_head(
    class: &Path,
    chat: &Chat,
    key: &DeploymentKey,
    fate: Fate,
) -> Option<Tombstone> {
    if fate == Fate::Open {
        return None;
    }
    let backend = LocalBackend::new(class);
    let (_, version) = backend.read_stored_head(&chat.addr).unwrap().unwrap();
    moves::freeze(&backend, &chat.addr, version, "moved-cut", key)
        .await
        .unwrap();
    Some(match fate {
        Fate::Moved => {
            moves::release(&backend, &chat.addr, "moved-cut", "elsewhere", None, key)
                .await
                .unwrap();
            Tombstone::Moved(Moved {
                cut_id: "moved-cut".into(),
                holder: "elsewhere".into(),
                lineage_id: "chat".into(),
                holder_box: None,
            })
        }
        Fate::Archived => {
            moves::release_to_archive(&backend, &chat.addr, "moved-cut", "archive", key)
                .await
                .unwrap();
            Tombstone::Archived(Archived {
                cut_id: "moved-cut".into(),
                archive: "archive".into(),
                lineage_id: "chat".into(),
            })
        }
        Fate::Open | Fate::Left => unreachable!(),
    })
}

pub(super) async fn close_local(rig: &Rig, chat: &Chat, key: &DeploymentKey, fate: Fate) {
    if fate == Fate::Left {
        super::leaves::freeze(chat, rig, key).await;
        let registry = reader(&rig.state, key).await;
        super::leaves::leave(&registry, chat).await;
        assert!(registry.stop_and_seal().await);
    } else if let Some(mark) = close_head(&rig.live(), chat, key, fate).await {
        move_fence::atomic_json(
            &rig.state,
            &move_fence::moved_path(&rig.state, &chat.addr.0, None),
            &mark,
        )
        .unwrap();
    }
}

async fn check_fate(rig: &Rig, chat: &Chat, key: &DeploymentKey, fate: Fate) {
    let registry = reader(&rig.state, key).await;
    let actual = match registry.check_move(&bind(chat), false) {
        Ok(()) => Fate::Open,
        Err(OpenError::SessionMoved { .. }) => Fate::Moved,
        Err(OpenError::SessionArchived { .. }) => Fate::Archived,
        Err(OpenError::SessionLeft) => Fate::Left,
        error => panic!("expected {fate:?}, got {error:?}"),
    };
    assert_eq!(actual, fate);
    assert!(registry.stop_and_seal().await);
}

fn copy(source: &Path, dest: &Path) {
    crate::store_replacement::tree::copy_tree(source, dest, TreeKind::Entry, |_| Ok(())).unwrap();
}

async fn preview(rig: &Rig) -> Result<Value, CheckError> {
    let call = Call::parse([
        rig.backup.to_str().unwrap(),
        "--check",
        "--run",
        rig.run,
        "--json",
    ])
    .unwrap();
    receive_reply(&call, AT, &mut |_| Ok(()), async || {
        Ok(decode(rig.reply(Phase::Check)))
    })
    .await
    .map(|answer| json!(answer))
}

#[tokio::test]
async fn the_two_restore_modes_respect_each_way_a_matching_local_chat_can_be_closed() {
    for cipher in CIPHERS {
        for this_computer in [true, false] {
            for local_fate in [Fate::Open, Fate::Moved, Fate::Archived, Fate::Left] {
                for backup_fate in [Fate::Open, Fate::Moved, Fate::Archived] {
                    let mut rig = Rig::new(false);
                    rig.this_computer = this_computer;
                    let key = deployment(cipher);
                    let chat =
                        Chat::create(&rig.entry(), "matching", &key, &delivered("saved")).await;
                    fs::create_dir_all(&rig.state).unwrap();
                    copy(&rig.entry(), &rig.live());
                    close_local(&rig, &chat, &key, local_fate).await;
                    close_head(&rig.entry(), &chat, &key, backup_fate).await;
                    let before = snapshot(&rig.live());
                    let marks = rig.state.join("session-store-moves/fences");
                    let before_marks = snapshot(&marks);
                    let replacing = match (this_computer, local_fate, backup_fate) {
                        (true, Fate::Open, Fate::Open) => true,
                        (true, Fate::Open, _) | (false, Fate::Open, _) => false,
                        (true, _, _) | (false, _, Fate::Open) => true,
                        _ => false,
                    };
                    rig.seal();
                    assert_eq!(
                        preview(&rig).await.unwrap()["comes_back"][0]["count"],
                        json!(u64::from(replacing))
                    );
                    rig.place().await.unwrap();
                    let binding = rig.receipt().binding;
                    assert_eq!(binding.replaced.contains(&chat.addr), replacing);
                    assert_eq!(binding.kept.contains(&chat.addr), !replacing);
                    let provider = || Ok(keys(&key));
                    let start = || Attempt {
                        keys: Some(&provider),
                        ..Attempt::default()
                    };
                    rig.start(&start()).await.unwrap();
                    assert_eq!(snapshot(&rig.previous()), before);
                    if replacing {
                        assert!(chat.head(&rig.live(), &key).history_identity.is_some());
                    } else {
                        assert_eq!(snapshot(&rig.live()), before);
                        assert_eq!(snapshot(&marks), before_marks);
                    }
                    check_fate(
                        &rig,
                        &chat,
                        &key,
                        if replacing { backup_fate } else { local_fate },
                    )
                    .await;
                    assert_eq!(rig.undo(&Attempt::default()).await, Ok(UndoOutcome::Staged));
                    rig.start_return(&start(), AT + 1).await.unwrap();
                    check_fate(&rig, &chat, &key, local_fate).await;
                    let returned = chat.head(&rig.live(), &key);
                    if matches!(
                        returned.residence,
                        Residence::Moved(_) | Residence::Archived(_)
                    ) {
                        let history = returned.history_identity.map(|id| hex(&id.0));
                        assert!(move_fence::matching_moved(
                            &rig.state,
                            &chat.addr.0,
                            &hex(&returned.incarnation.0),
                            history.as_deref()
                        )
                        .unwrap()
                        .is_some());
                    }
                }
            }
        }
    }
}

fn rewrap_backup_head(rig: &Rig, chat: &Chat, key: &DeploymentKey, other: &DeploymentKey) {
    let path = rig.entry().join("heads").join(&chat.addr.0).join("head");
    let bytes = fs::read(&path).unwrap();
    let (mut value, data_key) = head::open(&bytes[8..], key).unwrap();
    value.keys = vec![WrappedKey {
        id: data_key.id,
        deployment: other.id(),
        wrapped: ByteBuf(wrap(other, &value.session_id, &data_key).unwrap()),
    }];
    let mut sealed = bytes[..8].to_vec();
    sealed.extend(head::seal(&value, &data_key));
    fs::write(path, sealed).unwrap();
}

#[tokio::test]
async fn other_computers_backup_can_keep_every_matching_chat_without_opening_its_copy() {
    for cipher in CIPHERS {
        let rig = Rig::new(false);
        let key = deployment(cipher);
        let chat = Chat::create(&rig.entry(), "kept", &key, &delivered("saved")).await;
        fs::create_dir_all(&rig.state).unwrap();
        copy(&rig.entry(), &rig.live());
        let log = rig.entry().join("logs").join(&chat.addr.0);
        for entry in fs::read_dir(log).unwrap() {
            let file = entry.unwrap();
            if file.file_type().unwrap().is_file() {
                fs::write(file.path(), b"damaged backup log").unwrap();
            }
        }
        if cipher != Cipher::None {
            let unavailable = DeploymentKey::new(73, &[8; 32]);
            rewrap_backup_head(&rig, &chat, &key, &unavailable);
        }
        rig.seal();
        assert_eq!(
            preview(&rig).await.unwrap()["comes_back"][0]["count"],
            json!(0)
        );
        rig.place().await.unwrap();
        assert_eq!(rig.receipt().binding.kept, std::slice::from_ref(&chat.addr));
        let original = snapshot(&rig.live());
        let provider = || Ok(keys(&key));
        let start = || Attempt {
            keys: Some(&provider),
            ..Attempt::default()
        };
        let attempt = start();
        rig.start(&attempt).await.unwrap();
        assert_eq!(snapshot(&rig.live()), original);
        assert_eq!(chat.head(&rig.live(), &key).history_identity, None);
        assert_eq!(rig.undo(&Attempt::default()).await, Ok(UndoOutcome::Staged));
        rig.start_return(&start(), AT + 1).await.unwrap();
        check_fate(&rig, &chat, &key, Fate::Open).await;
    }
}

#[tokio::test]
async fn expired_move_marks_are_swept_only_where_a_different_history_is_readable() {
    use crate::store_replacement::{keeping::KEEP_MS, sweep_exchanges};
    use tokio_util::sync::CancellationToken;
    for cipher in CIPHERS {
        let mut rig = Rig::new(false);
        rig.this_computer = true;
        let key = deployment(cipher);
        let chat = Chat::create(&rig.entry(), "old-mark", &key, &delivered("saved")).await;
        fs::create_dir_all(&rig.state).unwrap();
        copy(&rig.entry(), &rig.live());
        close_local(&rig, &chat, &key, Fate::Moved).await;
        let stale = move_fence::moved_path(&rig.state, &chat.addr.0, None);
        let headless = move_fence::moved_path(&rig.state, "fedcba9876543210", None);
        fs::copy(&stale, &headless).unwrap();
        rig.seal();
        rig.place().await.unwrap();
        let provider = || Ok(keys(&key));
        rig.start(&Attempt {
            keys: Some(&provider),
            ..Attempt::default()
        })
        .await
        .unwrap();
        let current = later::plant_move_mark(&rig, &chat, &key, "current-cut");
        let current_bytes = fs::read(&current).unwrap();
        let lock = acquire(&rig.state).unwrap();
        let stop = CancellationToken::new();
        sweep_exchanges(&lock, &key, AT + KEEP_MS - 1, &stop);
        assert!(stale.is_file());
        assert!(headless.is_file());
        sweep_exchanges(&lock, &key, AT + KEEP_MS + 2, &stop);
        assert!(!stale.exists());
        assert!(headless.is_file());
        assert_eq!(fs::read(current).unwrap(), current_bytes);
    }
}

#[tokio::test]
async fn pending_move_refuses_own_backup_and_keeps_another_computers_copy_out() {
    for cipher in CIPHERS {
        let mut rig = Rig::new(false);
        let key = deployment(cipher);
        let chat = Chat::create(&rig.entry(), "moving", &key, &delivered("saved")).await;
        fs::create_dir_all(&rig.state).unwrap();
        copy(&rig.entry(), &rig.live());
        let moving = move_fence::moving_path(&rig.state, &chat.addr.0);
        move_fence::atomic_json(
            &rig.state,
            &moving,
            &move_fence::Freeze {
                cut_id: "cut-here".into(),
                end_offset: 1,
                lineage_id: "chat".into(),
                store_head_version: None,
            },
        )
        .unwrap();
        let moving_bytes = fs::read(&moving).unwrap();
        drop(acquire(&rig.state).unwrap());
        rig.this_computer = true;
        rig.seal();
        let before = snapshot(&rig.state);
        let collision = CheckError::Refused("chat_address_in_use");
        assert_eq!(preview(&rig).await, Err(collision));
        assert_eq!(rig.place().await, Err(collision));
        assert_eq!(snapshot(&rig.state), before);
        assert!(snapshot(&rig.undo).is_empty());

        rig.this_computer = false;
        rig.seal();
        assert_eq!(
            preview(&rig).await.unwrap()["comes_back"][0]["count"],
            json!(0)
        );
        rig.place().await.unwrap();
        assert_eq!(rig.receipt().binding.kept, std::slice::from_ref(&chat.addr));
        let provider = || Ok(keys(&key));
        let start = || Attempt {
            keys: Some(&provider),
            ..Attempt::default()
        };
        let original = snapshot(&rig.live());
        rig.start(&start()).await.unwrap();
        assert_eq!(snapshot(&rig.live()), original);
        assert_eq!(rig.undo(&Attempt::default()).await, Ok(UndoOutcome::Staged));
        rig.start_return(&start(), AT + 1).await.unwrap();
        assert_eq!(fs::read(&moving).unwrap(), moving_bytes);
    }
}

#[tokio::test]
async fn other_computers_backup_keeps_a_readable_moving_head_without_settling_it() {
    for cipher in CIPHERS {
        let mut rig = Rig::new(false);
        let key = deployment(cipher);
        let chat = Chat::create(&rig.entry(), "frozen-by-a-cut", &key, &delivered("saved")).await;
        fs::create_dir_all(&rig.state).unwrap();
        copy(&rig.entry(), &rig.live());
        let backend = LocalBackend::for_state_root(rig.live(), &rig.state);
        let (_, version) = backend.read_stored_head(&chat.addr).unwrap().unwrap();
        moves::freeze(&backend, &chat.addr, version, "current-cut", &key)
            .await
            .unwrap();
        drop(backend);
        drop(acquire(&rig.state).unwrap());
        rig.this_computer = true;
        rig.seal();
        let before = snapshot(&rig.state);
        let collision = CheckError::Refused("chat_address_in_use");
        assert_eq!(preview(&rig).await, Err(collision));
        assert_eq!(rig.place().await, Err(collision));
        assert_eq!(snapshot(&rig.state), before);

        rig.this_computer = false;
        rig.seal();
        rig.place().await.unwrap();
        assert_eq!(rig.receipt().binding.kept, std::slice::from_ref(&chat.addr));
        let original = snapshot(&rig.live());
        rig.start(&Attempt {
            keys: Some(&|| Ok(keys(&key))),
            ..Attempt::default()
        })
        .await
        .unwrap();
        assert_eq!(snapshot(&rig.live()), original);
        assert!(
            matches!(chat.head(&rig.live(), &key).residence, Residence::Moving(cut) if cut == "current-cut")
        );
        assert_eq!(rig.undo(&Attempt::default()).await, Ok(UndoOutcome::Staged));
        rig.start_return(
            &Attempt {
                keys: Some(&|| Ok(keys(&key))),
                ..Attempt::default()
            },
            AT + 1,
        )
        .await
        .unwrap();
    }
}
