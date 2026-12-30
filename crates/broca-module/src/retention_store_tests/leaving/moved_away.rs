//! Deleting the copy that stayed here of a session that moved to another computer.

use super::*;
use broca_records::move_fence::{self, io_trace, Freeze, Moved};
use broca_session_store::session::moves;
use std::cell::Cell;
use std::rc::Rc;

const BOX: &str = "the box";

/// Begins to move the session `key` away: its head and its fence say so. Returns the path that the
/// move's fences are named after.
pub(super) async fn begin_move(rig: &Rig, key: &BindIdentity) -> PathBuf {
    let (backend, deployment) = (rig.runtime.backend(CLASS), rig.runtime.deployment());
    let (_, version) = backend.read_stored_head(&addr(key)).unwrap().unwrap();
    let freeze = Freeze {
        cut_id: "cut".into(),
        end_offset: 1,
        lineage_id: "lineage".into(),
        store_head_version: Some(version),
    };
    let sidecar = rig.runtime.moved_file(key).with_extension("");
    move_fence::freeze(&rig.root, &sidecar, &freeze)
        .unwrap()
        .unwrap();
    moves::freeze(&backend, &addr(key), version, "cut", deployment)
        .await
        .unwrap();
    sidecar
}

/// Moves the session `key` away, as the last step of a move does it.
async fn move_away(rig: &Rig, key: &BindIdentity) {
    let sidecar = begin_move(rig, key).await;
    let (backend, deployment) = (rig.runtime.backend(CLASS), rig.runtime.deployment());
    moves::release(&backend, &addr(key), "cut", "holder", Some(BOX), deployment)
        .await
        .unwrap();
    move_fence::release(&rig.root, &sidecar, "cut", "holder")
        .unwrap()
        .unwrap();
}

fn assert_held(rig: &Rig, key: &BindIdentity, when: &str) {
    for write in [false, true] {
        match rig.registry.check_move(key, write) {
            Err(OpenError::SessionMoved { holder }) => {
                assert_eq!(holder.as_deref(), Some(BOX), "{when}")
            }
            other => panic!("{when}: {other:?}"),
        }
    }
}

/// Deletes the copy with every write of a fence, a mark or a cached file failing from step `stop`
/// on, which is what a process that ends there leaves behind. The module that starts again finds
/// the copy whole or its head gone, holds the name either way, and finishes when asked again.
#[tokio::test]
async fn a_deletion_stopped_at_any_write_holds_the_name_and_is_finished_by_the_next_release() {
    let mut outcomes = [0; 2];
    for stop in 0.. {
        let rig = Rig::new(&format!("moved-kill-{stop}"), Duration::from_secs(600)).await;
        let key = rig.key("chat");
        seed_chat(&rig, &key, &[]).await;
        move_away(&rig, &key).await;
        let before = rig.session_files(&key);
        let steps = Rc::new(Cell::new(0));
        let count = Rc::clone(&steps);
        let trace = io_trace::install(move |_| {
            count.set(count.get() + 1);
            if count.get() > stop {
                return Err(std::io::Error::other("the module ended"));
            }
            Ok(())
        });
        let answer = rig.release(&key).await;
        drop(trace);
        assert_held(&rig, &key, "before the restart");
        let restarted = rig.restarted().await;
        assert_held(&restarted, &key, "after the restart");
        let whole = restarted.stored(&key);
        outcomes[usize::from(whole)] += 1;
        if whole {
            assert!(answer.is_err());
            let mut files = restarted.session_files(&key);
            files.retain(|path, _| {
                !path.starts_with(CLASS.store_root(Path::new("")).join("retained"))
            });
            assert_eq!(files, before, "stopped at {stop}");
        }
        let finished = restarted.release(&key).await;
        if whole {
            assert_eq!(finished, Ok(ReleaseState::deleted()));
        } else {
            assert_eq!(finished, Ok(ReleaseState::absent()));
        }
        assert_eq!(restarted.release(&key).await, Ok(ReleaseState::absent()));
        assert_held(&restarted, &key, "after the repeat");
        let store = CLASS.store_root(Path::new(""));
        let mut files = restarted.files();
        files.retain(|path, _| {
            path.starts_with(&store) && path.to_string_lossy().contains(&addr(&key).0)
        });
        assert!(files.is_empty(), "stopped at {stop}: {files:?}");
        if answer.is_ok() {
            break;
        }
    }
    assert!(outcomes[0] > 0 && outcomes[1] > 1, "{outcomes:?}");
}

/// What a left session answers comes first, also when it moved away: the part that holds its
/// messages may be needed.
#[tokio::test]
async fn a_left_session_that_moved_away_is_kept_for_its_part() {
    let rig = Rig::new("moved-left", Duration::from_secs(600)).await;
    let (chat, short) = (rig.key("chat"), rig.key("short"));
    for (key, own_part) in [(&chat, true), (&short, false)] {
        seed_chat(&rig, key, &[freeze()]).await;
        move_away(&rig, key).await;
        mark_as_left(&rig, key, own_part);
    }
    let before = rig.session_files(&chat);
    assert_eq!(rig.release(&chat).await, Err("sealed_part_in_use"));
    assert_eq!(
        rig.release_as(&short, Some(&module("somebody-else")), None)
            .await,
        Err("scope_owner_mismatch")
    );
    assert_eq!(rig.session_files(&chat), before);
    assert_eq!(rig.release(&short).await, Ok(ReleaseState::deleted()));
    assert!(!rig.stored(&short) && rig.mark(&short).is_none());
    assert_held(&rig, &short, "after the deletion");
}

/// Magic Context and a caller with a side question hear that the session is held elsewhere, before
/// and after its copy is deleted, and not that they should try again.
#[tokio::test]
async fn the_copy_of_a_moved_session_answers_neither_entries_nor_side_questions() {
    let rig = Rig::new("moved-reads", Duration::from_secs(600)).await;
    let key = rig.key("chat");
    seed_chat(&rig, &key, &[]).await;
    move_away(&rig, &key).await;
    for method in ["session.entries", "session.apply_view"] {
        assert_eq!(
            rig.compaction(&key, method).await,
            "session_held_elsewhere",
            "{method}"
        );
    }
    let side_question = async || {
        ServeHandler::fork_prepare(&rig.registry, &key, Some(&owner()))
            .await
            .unwrap_err()
            .code()
    };
    assert_eq!(side_question().await, "session_held_elsewhere");
    assert_eq!(rig.release(&key).await, Ok(ReleaseState::deleted()));
    assert_eq!(side_question().await, "session_held_elsewhere");
}

/// Between the request's checks and the deletion the session may have come back, or gone on as a
/// part. The deletion looks again under the lease.
#[tokio::test]
async fn a_deletion_leaves_all_but_the_copy_of_that_session_alone() {
    let rig = Rig::new("moved-other", Duration::from_secs(600)).await;
    let key = rig.key("chat");
    let part = seed_chat(&rig, &key, &[]).await;
    let delete = async |incarnation: &str| {
        rig.service
            .delete_moved_session(&rig.runtime, &key, incarnation, DEADLINE_MS)
            .await
    };
    let here = rig.files();
    assert!(delete(&part.incarnation).await.is_err(), "it is here");
    assert_eq!(rig.files(), here);
    move_away(&rig, &key).await;
    let away = rig.files();
    assert!(delete(&"0".repeat(32)).await.is_err());
    assert_eq!(rig.files(), away);
    mark_as_left(&rig, &key, true);
    assert!(delete(&part.incarnation).await.is_err(), "it is a part");
    assert!(rig.stored(&key));
    left::remove_left(&rig.root, &addr(&key).0).unwrap();
    // A fence that names another move is no proof that this one is finished.
    let path = rig.runtime.moved_file(&key);
    let fence: Moved = move_fence::read_json(&path).unwrap().unwrap();
    let other = Moved {
        cut_id: "another".into(),
        ..fence.clone()
    };
    move_fence::atomic_json(&rig.root, &path, &other).unwrap();
    assert!(delete(&part.incarnation).await.is_err());
    assert!(rig.stored(&key));
    // A backup brings sessions back without their fences: then the head's words go there.
    std::fs::remove_file(&path).unwrap();
    delete(&part.incarnation).await.unwrap();
    assert!(!rig.stored(&key));
    assert_held(&rig, &key, "without a fence before");
}

/// Nothing but the head says whether a session is only the copy of one that moved. A release that
/// comes from inside broca, without the checks of a request, refuses such a session too, and
/// doesn't answer that it is gone.
#[tokio::test]
async fn a_release_from_inside_refuses_a_session_that_its_fence_alone_says_moved() {
    let rig = Rig::new("moved-fence-alone", Duration::from_secs(600)).await;
    let key = rig.key("chat");
    seed_chat(&rig, &key, &[]).await;
    let fence = Moved {
        cut_id: "cut".into(),
        holder: "holder".into(),
        lineage_id: "lineage".into(),
        holder_box: None,
    };
    move_fence::atomic_json(&rig.root, &rig.runtime.moved_file(&key), &fence).unwrap();
    let before = rig.files();
    assert_eq!(rig.release(&key).await, Err("session_held_elsewhere"));
    assert_eq!(rig.files(), before);
}
