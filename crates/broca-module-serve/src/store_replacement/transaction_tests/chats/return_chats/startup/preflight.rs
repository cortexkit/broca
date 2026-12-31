use std::io;

use cortexkit_causes::Causes;
use cortexkit_restore::answer::AnswerResult;

use super::super::super::outgoing_fixture::{edit_head, UNSUPPORTED_RESIDENCES};
use super::*;
use crate::store_replacement::command::{
    receive_with, UNDO_DELETION, UNDO_MOVED, UNDO_NEWER_RESTORE,
};

async fn answer(store: &EditedStore, free: impl FnOnce(&Path) -> io::Result<u64>) -> Answer {
    receive_with(
        &store.call(),
        None,
        AT,
        &mut |_| Ok(()),
        async { Ok(()) },
        async |_, run| {
            assert_eq!(run, store.rig.run);
            Ok(store.answer())
        },
        free,
    )
    .await
    .unwrap()
}

fn staged(answer: Answer) {
    assert_eq!(answer.result, AnswerResult::Undone);
    assert_eq!(answer.extra["pending_start"], true);
}

fn assert_cause(answer: &Answer, code: &'static str, sentence: &'static str) {
    assert_eq!(answer.code, code);
    let causes: Causes = serde_json::from_value(answer.extra["causes"].clone()).unwrap();
    assert_eq!(
        causes.as_slice(),
        [cortexkit_causes::Cause::new(code, "input")]
    );
    let expected = Answer::refused(code, sentence).with_causes(&causes);
    assert_eq!(
        serde_json::to_value(answer).unwrap(),
        serde_json::to_value(expected).unwrap()
    );
}

async fn assert_refusal_preserves_classes(
    store: &EditedStore,
    free: impl FnOnce(&Path) -> io::Result<u64>,
) -> Answer {
    let rig = &store.rig;
    let before = [snapshot(&rig.state), snapshot(&rig.undo)];
    let refusal = answer(store, free).await;
    assert_eq!(refusal.result, AnswerResult::Refused);
    assert!(!refusal.extra.contains_key("pending_start"));
    assert_eq!([snapshot(&rig.state), snapshot(&rig.undo)], before);
    assert!(!rig.sentinel().exists());
    assert!(!rig.private().join(RETURN_NAME).exists());
    for (chat, class) in [
        (&store.incoming, rig.live()),
        (&store.local, rig.previous()),
    ] {
        drop(chat.view(&class, &store.key).await);
    }
    refusal
}

fn head_path(store: &EditedStore, chat: &Chat) -> PathBuf {
    store
        .rig
        .live()
        .join("heads")
        .join(&chat.addr.0)
        .join("head")
}

#[tokio::test]
async fn staging_refuses_one_moved_or_archived_chat_among_healthy_chats() {
    for cipher in CIPHERS {
        for residence in UNSUPPORTED_RESIDENCES.into_iter().take(2) {
            let store = EditedStore::new(cipher, true).await;
            edit_head(
                &store.rig.live(),
                &store.later.addr,
                &store.key,
                |head, _| {
                    head.residence = residence(head);
                },
            );
            let refusal =
                assert_refusal_preserves_classes(&store, |_| panic!("checks room too early")).await;
            assert_cause(&refusal, "chat_moved_since", UNDO_MOVED.about);
            drop(store.local.view(&store.rig.live(), &store.key).await);
        }
    }
}

#[tokio::test]
async fn staging_names_an_unfinished_deletion_only_where_a_start_finishes_it() {
    for cipher in CIPHERS {
        let store = EditedStore::new(cipher, true).await;
        let head = head_path(&store, &store.later);
        let deleting = head.with_file_name("head.deleting");
        let bytes = fs::read(&head).unwrap();
        fs::remove_file(&head).unwrap();
        let refusal =
            assert_refusal_preserves_classes(&store, |_| panic!("checks room too early")).await;
        assert_eq!(
            refusal.code, "here_unreadable",
            "no start would finish this"
        );
        fs::write(&deleting, &bytes).unwrap();
        let refusal =
            assert_refusal_preserves_classes(&store, |_| panic!("checks room too early")).await;
        assert_cause(&refusal, "chat_deletion_unfinished", UNDO_DELETION.about);
        assert!(LocalBackend::new(store.rig.live())
            .finish_deletion(&store.later.addr)
            .unwrap());
        staged(answer(&store, |_| Ok(u64::MAX)).await);
        store
            .rig
            .start_return(
                &Attempt {
                    keys: Some(&|| Ok(keys(&store.key))),
                    ..Attempt::default()
                },
                AT + 1,
            )
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn staging_allows_moving_and_replay_skips_head_pointer_and_room_checks() {
    for cipher in CIPHERS {
        let store = EditedStore::new(cipher, true).await;
        let rig = &store.rig;
        edit_head(&rig.live(), &store.later.addr, &store.key, |head, _| {
            head.residence = broca_session_store::head::Residence::Moving("fixture-cut".into());
        });
        staged(answer(&store, |_| Ok(u64::MAX)).await);
        let probes = Cell::new(0);
        let full = |_: &Path| {
            probes.set(probes.get() + 1);
            Ok(0)
        };
        fs::write(rig.state.join(POINTER), b"unreadable pointer").unwrap();
        let before = [snapshot(&rig.state), snapshot(&rig.undo)];
        staged(answer(&store, full).await);
        assert_eq!([snapshot(&rig.state), snapshot(&rig.undo)], before);

        edit_head(&rig.live(), &store.later.addr, &store.key, |head, _| {
            head.residence = UNSUPPORTED_RESIDENCES[0](head);
        });
        let before = [snapshot(&rig.state), snapshot(&rig.undo)];
        // A replay still checks the committed digest of the class; it does not
        // reinterpret the new head or pointer as conditions on a fresh Undo.
        assert_eq!(answer(&store, full).await.code, "here_unreadable");
        assert_eq!([snapshot(&rig.state), snapshot(&rig.undo)], before);
        assert_eq!(probes.get(), 0);
    }
}

fn later_pointer(rig: &Rig) -> Vec<u8> {
    let mut later = read_json(&rig.state.join(POINTER));
    let forward = std::mem::replace(&mut later["seal"]["exchange"], json!("f".repeat(32)));
    assert_ne!(later["seal"]["exchange"], forward);
    serde_json::to_vec(&later).unwrap()
}

#[tokio::test]
async fn staging_accepts_forward_or_first_absence_but_refuses_a_later_or_unreadable_pointer() {
    for (with_pointer, cipher) in [(true, Cipher::None), (false, Cipher::XChaCha20Poly1305)] {
        let store = EditedStore::new(cipher, true).await;
        let path = store.rig.state.join(POINTER);
        let forward = fs::read(&path).unwrap();
        let later = later_pointer(&store.rig);
        fs::write(&path, &later).unwrap();
        let refusal =
            assert_refusal_preserves_classes(&store, |_| panic!("checks room too early")).await;
        assert_cause(&refusal, "newer_restore", UNDO_NEWER_RESTORE.about);

        fs::write(&path, b"unreadable pointer").unwrap();
        let refusal =
            assert_refusal_preserves_classes(&store, |_| panic!("checks room too early")).await;
        assert_eq!(refusal.code, "here_unreadable");
        if with_pointer {
            fs::write(&path, forward).unwrap();
        } else {
            fs::remove_file(&path).unwrap();
        }
        staged(answer(&store, |_| Ok(u64::MAX)).await);
    }
}

#[tokio::test]
async fn staging_reports_both_byte_counts_and_only_reserves_the_original_once() {
    let store = EditedStore::new(Cipher::None, true).await;
    let total: u64 = snapshot(&store.rig.previous())
        .values()
        .map(|bytes| bytes.len() as u64)
        .sum();
    assert!(total > 0);
    let room = assert_refusal_preserves_classes(&store, |root| {
        assert_eq!(root, store.rig.state);
        Ok(total - 1)
    })
    .await;
    assert_eq!(room.code, "no_room");
    assert_eq!(
        room.sentence,
        "There is not enough space to undo the chat restore."
    );
    assert_eq!(room.extra["values"]["needs_bytes"], total);
    assert_eq!(room.extra["values"]["free_bytes"], total - 1);
    staged(answer(&store, |_| Ok(total)).await);

    let store = EditedStore::new(Cipher::None, false).await;
    staged(
        answer(&store, |_| {
            panic!("a return with no original must not check free bytes")
        })
        .await,
    );
}

#[tokio::test]
async fn staging_checks_moved_then_deletion_then_pointer_then_room() {
    let store = EditedStore::new(Cipher::None, true).await;
    let rig = &store.rig;
    let moved = head_path(&store, &store.later);
    let original = fs::read(&moved).unwrap();
    edit_head(&rig.live(), &store.later.addr, &store.key, |head, _| {
        head.residence = UNSUPPORTED_RESIDENCES[0](head);
    });
    let deleted = head_path(&store, &store.local);
    let head = fs::read(&deleted).unwrap();
    fs::rename(&deleted, deleted.with_file_name("head.deleting")).unwrap();
    let pointer = rig.state.join(POINTER);
    let forward = fs::read(&pointer).unwrap();
    fs::write(&pointer, later_pointer(rig)).unwrap();
    assert_eq!(
        assert_refusal_preserves_classes(&store, |_| panic!("room ran before residence"))
            .await
            .code,
        "chat_moved_since"
    );

    fs::write(moved, original).unwrap();
    assert_eq!(
        assert_refusal_preserves_classes(&store, |_| panic!("room ran before deletion"))
            .await
            .code,
        "chat_deletion_unfinished"
    );

    fs::remove_file(deleted.with_file_name("head.deleting")).unwrap();
    fs::write(deleted, head).unwrap();
    assert_eq!(
        assert_refusal_preserves_classes(&store, |_| panic!("room ran before the pointer"))
            .await
            .code,
        "newer_restore"
    );

    fs::write(pointer, forward).unwrap();
    assert_eq!(
        assert_refusal_preserves_classes(&store, |_| Ok(0))
            .await
            .code,
        "no_room"
    );
}

#[tokio::test]
async fn staging_distinguishes_unreadable_heads_from_unknown_features() {
    fn no_room(_: &Path) -> io::Result<u64> {
        panic!("room ran before the head scan")
    }
    let store = EditedStore::new(Cipher::XChaCha20Poly1305, true).await;
    edit_head(
        &store.rig.live(),
        &store.later.addr,
        &store.key,
        |head, _| {
            head.features.push("future-feature".into());
        },
    );
    assert_eq!(
        assert_refusal_preserves_classes(&store, no_room).await.code,
        "update_required"
    );
    fs::write(head_path(&store, &store.later), b"unreadable head").unwrap();
    assert_eq!(
        assert_refusal_preserves_classes(&store, no_room).await.code,
        "here_unreadable"
    );
}
