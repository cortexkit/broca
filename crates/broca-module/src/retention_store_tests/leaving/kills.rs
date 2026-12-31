//! The module ends at any write of a leave or of a part's release, and starts again.

use super::*;
use broca_records::move_fence::io_trace;
use std::cell::Cell;
use std::rc::Rc;

/// Leaves the session with every step of the write failing from step `stop` on, which is what a
/// process that ends there leaves behind. Afterwards the restarted module either finds the
/// session frozen as before, and leaves it when asked again, or finds it left.
#[tokio::test]
async fn a_leave_stopped_at_any_write_leaves_the_session_frozen_or_left() {
    let mut outcomes = [0; 2];
    for stop in 0.. {
        let rig = Rig::new(&format!("leave-kill-{stop}"), Duration::from_secs(600)).await;
        let key = rig.key("chat");
        seed_chat(&rig, &key, &[freeze()]).await;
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
        let answer = rig.leave(&key).await;
        drop(trace);
        let restarted = rig.restarted().await;
        let left = restarted.mark(&key).is_some();
        outcomes[usize::from(left)] += 1;
        assert_eq!(rig.session_files(&key), before, "stopped at {stop}");
        match restarted.registry.check_move(&key, true) {
            Err(OpenError::SessionLeft) => assert!(left),
            Ok(()) => {
                assert!(!left && answer.is_err());
                let view = restarted.runtime.current_view(&key).await.unwrap().unwrap();
                assert!(view.operations.harness_freeze.is_some());
            }
            Err(error) => panic!("{error:?}"),
        }
        if answer.is_ok() {
            assert!(left);
            break;
        }
        restarted.leave(&key).await.unwrap();
        assert!(restarted.mark(&key).is_some());
    }
    assert!(outcomes[0] > 0 && outcomes[1] > 1, "{outcomes:?}");
}

/// Removes the file or folder `name` below `root`, if it is there.
fn remove(root: &Path, name: &Path) {
    let path = root.join(name);
    if path.is_dir() {
        std::fs::remove_dir_all(path).unwrap();
    } else {
        let _ = std::fs::remove_file(path);
    }
}

#[tokio::test]
async fn a_cut_release_unlinks_only_the_history_still_proved_by_its_deleting_head() {
    for deleting_head in [true, false] {
        let rig = Rig::new("history-release-cut", Duration::from_secs(600)).await;
        let key = rig.key("chat");
        let part = seed_chat(&rig, &key, &[freeze()]).await;
        let history = replace_identity(&rig, &key).await;
        rig.leave(&key).await.unwrap();
        let addr = addr(&key);
        let mark = left::read_history(&rig.root, &addr.0, Some(&history))
            .unwrap()
            .unwrap();
        left::write_left(&rig.root, &addr.0, &mark.with_history(None)).unwrap();
        std::fs::create_dir_all(rig.root.join("restore-kept").join("1".repeat(32))).unwrap();
        let head = CLASS
            .store_root(&rig.root)
            .join("heads")
            .join(&addr.0)
            .join("head");
        if deleting_head {
            std::fs::rename(&head, head.with_extension("deleting")).unwrap();
        } else {
            std::fs::remove_dir_all(head.parent().unwrap()).unwrap();
        }
        let restarted = rig.restarted().await;
        assert_eq!(restarted.release_part(&part).await, Ok(deleting_head));
        assert_eq!(restarted.release_part(&part).await, Ok(false));
        assert_eq!(
            left::history_path(&rig.root, &addr.0, Some(&history)).exists(),
            !deleting_head
        );
        assert!(left::left_path(&rig.root, &addr.0).exists());
    }
}

/// Every state the files of a left session go through while its part is released, each found by
/// a module that starts again. The part is there whole, and is released when asked again, or it
/// is gone; and in the end nothing of it is left.
#[tokio::test]
async fn a_part_release_stopped_at_any_write_is_finished_by_the_next_one() {
    let address = |rig: &Rig| addr(&rig.key("chat")).0;
    // What a release that isn't stopped writes.
    let done = Rig::new("part-kill-done", Duration::from_secs(600)).await;
    let part = seed_chat(&done, &done.key("chat"), &[freeze()]).await;
    done.leave(&done.key("chat")).await.unwrap();
    part_names::add(&done.root, &address(&done), &"1".repeat(16)).unwrap();
    assert_eq!(done.release_part(&part).await, Ok(true));

    let store = CLASS.store_root(Path::new(""));
    let steps = [
        "nothing",
        "a leftover name removed",
        "the expiry marker written",
        "retention's mark written",
        "the head gone",
        "the logs gone",
        "the objects gone",
        "the head folder gone",
        "retention's mark removed",
        "the left mark removed",
    ];
    for (reached, state) in steps.iter().enumerate() {
        for by_retention in [false, true] {
            let name = format!("part-kill-{reached}-{by_retention}");
            let rig = Rig::new(&name, Duration::from_secs(600)).await;
            let key = rig.key("chat");
            let part = seed_chat(&rig, &key, &[freeze()]).await;
            rig.leave(&key).await.unwrap();
            let address = address(&rig);
            part_names::add(&rig.root, &address, &"1".repeat(16)).unwrap();
            let heads = store.join("heads").join(&address);
            let mark = store.join("retained").join(&address);
            for step in 1..=reached {
                match step {
                    1 => remove(&rig.root, &Path::new("part-names").join(&address)),
                    // This session's own marker: written as the deletion would.
                    2 => {
                        let marker = broca_session_store::expired::Marker {
                            format: 1,
                            triple: triple(&key),
                            expired_at_ms: DEADLINE_MS,
                            seq: 0,
                            next_tag: 1,
                            next_notice_seq: 1,
                            runs: vec!["r1".into()],
                            history_version: Some(0),
                            policy_deleted: Some(true),
                            deleted_at_ms: None,
                        };
                        let head = rig.runtime.stored_head_at(&addr(&key)).unwrap().unwrap();
                        broca_session_store::expired::write(
                            &rig.ephemeral(),
                            &addr(&key),
                            &head.session_id,
                            marker,
                            head.cipher(),
                            &deployment(),
                        )
                        .unwrap();
                    }
                    3 => crate::retention::store::marks::mark(
                        &CLASS.store_root(&rig.root),
                        &addr(&key),
                    )
                    .unwrap(),
                    4 => {
                        let heads = rig.root.join(&heads);
                        std::fs::rename(heads.join("head"), heads.join("head.deleting")).unwrap();
                    }
                    5 => remove(&rig.root, &store.join("logs").join(&address)),
                    6 => remove(&rig.root, &store.join("objects").join(&address)),
                    7 => remove(&rig.root, &heads),
                    8 => remove(&rig.root, &mark),
                    9 => remove(
                        &rig.root,
                        left::left_path(Path::new(""), &address).as_path(),
                    ),
                    _ => unreachable!("one step for each state"),
                }
            }
            let restarted = rig.restarted().await;
            let there = reached < 4;
            assert_eq!(restarted.stored(&key), there, "{state}");
            if there {
                assert!(
                    SealedPart::open(
                        LocalBackend::new(CLASS.store_root(&rig.root)),
                        &deployment(),
                        &part
                    )
                    .await
                    .is_ok(),
                    "{state}"
                );
                assert!(matches!(
                    restarted.registry.check_move(&key, true),
                    Err(OpenError::SessionLeft)
                ));
            }
            if by_retention {
                // Nobody asks again. What was only begun stays whole; what was decided ends.
                restarted
                    .service
                    .sweep_store(&restarted.runtime, DEADLINE_MS, true)
                    .await;
                assert_eq!(restarted.stored(&key), there, "{state}");
                assert_eq!(restarted.mark(&key).is_some(), there, "{state}");
            } else {
                let released = restarted.release_part(&part).await.unwrap();
                assert_eq!(released, reached < 9, "{state}");
            }
            if there && by_retention {
                continue;
            }
            assert_eq!(restarted.release_part(&part).await, Ok(false), "{state}");
            assert!(restarted.mark(&key).is_none(), "{state}");
            let mut files = restarted.files();
            files.retain(|path, _| {
                path.starts_with(&store) && path.to_string_lossy().contains(&address)
            });
            assert!(files.is_empty(), "{state}: {files:?}");
        }
    }
}
