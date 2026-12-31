use broca_records::session_storage::StorageClass;

use super::*;

#[derive(Clone, Copy, Debug)]
struct Cut(Boundary, usize);

const fn step(step: &'static str) -> Cut {
    Cut(Boundary::Step(step), 1)
}

const CUTS: &[Cut] = &[
    step("return work before copy"),
    step("return work copying data"),
    step("send checkpoint temporary created"),
    step("send checkpoint partial write"),
    step("send checkpoint file synced"),
    step("send checkpoint linked"),
    step("send checkpoint link synced"),
    step("send checkpoint temporary unlinked"),
    step("send checkpoint unlink synced"),
    step("return floors raised"),
    step("return settled copy synced"),
    Cut(Boundary::Record("temporary synced", RETURN_NAME), 1),
    Cut(Boundary::Record("record renamed", RETURN_NAME), 1),
    Cut(Boundary::Record("record synced", RETURN_NAME), 1),
    step("return kept folder created"),
    step("return kept folder synced"),
    step("return live displaced"),
    step("return displaced parents synced"),
    step("return settled installed"),
    step("return installed parents synced"),
    step("return projections reconciled"),
    Cut(Boundary::Record("temporary synced", POINTER), 1),
    Cut(Boundary::Record("record renamed", POINTER), 1),
    Cut(Boundary::Record("record synced", POINTER), 1),
    step("return checkpoints cleaned"),
    Cut(Boundary::Record("temporary synced", RETURN_NAME), 2),
    Cut(Boundary::Record("record renamed", RETURN_NAME), 2),
    Cut(Boundary::Record("record synced", RETURN_NAME), 2),
    step("return original kept"),
    step("return original parents synced"),
    Cut(Boundary::Record("temporary synced", kept_return::NAME), 1),
    Cut(Boundary::Record("record renamed", kept_return::NAME), 1),
    Cut(Boundary::Record("record synced", kept_return::NAME), 1),
    step("return restored marker removed"),
    step("return markers removed"),
    step("return private entry removed"),
    step("after sentinel unlink"),
    step("return sentinel removal synced"),
    step("completed return record removed"),
];

fn stop_at(Cut(boundary, occurrence): Cut) -> ScopedObserver {
    let mut seen = 0;
    observe(move |at, _| {
        if at == boundary {
            seen += 1;
            if seen == occurrence {
                return Err(STOP);
            }
        }
        Ok(())
    })
}

#[cfg(windows)]
#[tokio::test]
async fn no_class_handles_are_open_at_the_stopped_handoff_or_startup_renames() {
    use std::os::windows::fs::OpenOptionsExt;
    use std::rc::Rc;

    let store = EditedStore::new(Cipher::None, true).await;
    let rig = &store.rig;
    let probes = Rc::new(Cell::new(0));
    let checked = probes.clone();
    let _observer = observe(move |at, source| {
        if matches!(
            at,
            Boundary::Step("before original handoff" | "before return rename")
        ) {
            let mut paths = vec![source.expect("rename source").to_path_buf()];
            while let Some(path) = paths.pop() {
                if path.is_dir() {
                    paths.extend(
                        fs::read_dir(&path)
                            .unwrap()
                            .map(|item| item.unwrap().path()),
                    );
                }
                // An outstanding class reader conflicts with this exclusive open.
                fs::OpenOptions::new()
                    .read(true)
                    .share_mode(0)
                    .custom_flags(0x0200_0000) // FILE_FLAG_BACKUP_SEMANTICS
                    .open(path)
                    .unwrap();
            }
            checked.set(checked.get() + 1);
        }
        Ok(())
    });
    assert_eq!(repeat(rig).await, Ok(UndoOutcome::Staged));
    assert_eq!(probes.get(), 1);
    rig.start_return(&Attempt::default(), AT + 1).await.unwrap();
    assert_eq!(probes.get(), 4);
    rig.acknowledged();
}

#[tokio::test]
async fn every_return_boundary_resumes_without_losing_or_recollecting_committed_classes() {
    for (index, &cut) in CUTS.iter().enumerate() {
        let store = EditedStore::new(CIPHERS[index % CIPHERS.len()], true).await;
        let rig = &store.rig;
        assert_eq!(repeat(rig).await, Ok(UndoOutcome::Staged));
        let staged = record(rig).unwrap();
        let forward = pointer(rig);
        let run = Attempt {
            keys: Some(&|| Ok(keys(&store.key))),
            ..Attempt::default()
        };
        {
            let _guard = stop_at(cut);
            assert_eq!(rig.start_return(&run, AT + 1).await, Err(STOP), "{cut:?}");
        }
        assert_eq!(run.counts().0, 0);
        assert_eq!(run.counts().1, 1);
        let pending = record(rig);
        let published = pointer(rig) != forward;
        let phase = pending.as_ref().map(|record| &record.phase);
        let staged_only = matches!(phase, Some(ReturnPhase::Staged));
        let complete = matches!(phase, None | Some(ReturnPhase::Complete { .. }));
        if staged_only {
            assert_eq!(snapshot(&rig.live()), store.edited, "{cut:?}");
            assert_eq!(
                Some(snapshot(&rig.private().join(RETURN_PREVIOUS))),
                store.original
            );
            assert_eq!(pointer(rig), forward);
        }

        if let Some(phase) = phase {
            reject_changed_classes(&store, &staged, phase).await;
        }

        let run = Attempt {
            keys: Some(&|| {
                assert!(staged_only, "keys requested again after {cut:?}");
                Ok(keys(&store.key))
            }),
            ..Attempt::default()
        };
        let saved_commit = match phase {
            Some(ReturnPhase::Exchanging(pending)) => Some(serde_json::to_value(pending).unwrap()),
            _ => None,
        };
        let _continued = observe(move |at, path| {
            if !staged_only {
                assert_ne!(at, Boundary::Step("return work before copy"));
                assert_ne!(at, Boundary::Step("send checkpoint temporary created"));
            }
            if let Some(expected) = &saved_commit {
                if at == Boundary::Record("record synced", RETURN_NAME) {
                    let value = read_json(path.unwrap());
                    let data = &value["data"]["phase"]["complete"];
                    for field in ["seal", "settled", "floors"] {
                        assert_eq!(data[field], expected[field], "{cut:?} {field}");
                    }
                }
            }
            Ok(())
        });
        rig.start_return(&run, AT + 9).await.unwrap();
        assert_eq!(
            run.counts(),
            (0, usize::from(staged_only), usize::from(!complete))
        );
        let at_ms = if published { AT + 1 } else { AT + 9 };
        let kept = assert_completed(rig, &staged, at_ms);
        assert_eq!(snapshot(&kept.join(DISPLACED)), store.edited);
        assert_eq!(Some(snapshot(&kept.join(ORIGINAL))), store.original);
        let surviving_lists: Vec<_> = fs::read_dir(rig.state.join("restore-sends"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(
            surviving_lists.len(),
            2,
            "unreferenced list after {cut:?}: {surviving_lists:?}"
        );
        if phase.is_some() {
            assert!(!rig.private().exists());
        } else {
            assert!(rig.private().read_dir().unwrap().next().is_none());
        }
    }
}

#[tokio::test]
async fn failed_return_projection_retries_without_renaming_either_class_again() {
    let store = EditedStore::new(Cipher::None, true).await;
    let rig = &store.rig;
    let forward = pointer(rig);
    assert_eq!(repeat(rig).await, Ok(UndoOutcome::Staged));
    let run = Attempt {
        project: Some(&|_| Err(STOP)),
        ..Attempt::default()
    };
    assert_eq!(rig.start_return(&run, AT + 1).await, Err(STOP));
    assert_eq!(run.counts(), (0, 1, 1));
    assert!(rig.sentinel().is_file());
    assert_eq!(pointer(rig), forward);
    let installed = identity(&rig.live()).unwrap();
    let _no_rename = observe(|at, _| {
        assert!(!matches!(
            at,
            Boundary::Step("return live displaced" | "return settled installed")
        ));
        Ok(())
    });
    let retry = Attempt::default();
    rig.start_return(&retry, AT + 2).await.unwrap();
    assert_eq!(retry.counts(), (0, 0, 1));
    assert_eq!(identity(&rig.live()).unwrap(), installed);
    rig.acknowledged();
}

#[tokio::test]
async fn take_back_resumes_with_a_null_settled_copy_after_displacing_the_only_class() {
    for cipher in CIPHERS {
        let store = EditedStore::new(cipher, false).await;
        let rig = &store.rig;
        assert_eq!(repeat(rig).await, Ok(UndoOutcome::Staged));
        let staged = record(rig).unwrap();
        let run = Attempt {
            keys: Some(&|| Ok(keys(&store.key))),
            ..Attempt::default()
        };
        {
            let _cut = cut_at("return live displaced");
            assert_eq!(rig.start_return(&run, AT + 1).await, Err(STOP));
        }
        let path = rig.private().join(RETURN_NAME);
        let value = read_json(&path);
        assert_eq!(
            value["data"]["phase"]["exchanging"].get("settled"),
            Some(&Value::Null)
        );
        assert!(!rig.live().exists());
        let run = Attempt::default();
        rig.start_return(&run, AT + 2).await.unwrap();
        let kept = assert_completed(rig, &staged, AT + 2);
        assert_eq!(run.counts(), (0, 0, 1));
        assert_eq!(snapshot(&kept.join(DISPLACED)), store.edited);
        rig.acknowledged();
    }
}

async fn reject_changed_classes(store: &EditedStore, staged: &ReturnRecord, phase: &ReturnPhase) {
    let rig = &store.rig;
    let staged_original = rig.private().join(RETURN_PREVIOUS);
    let live = rig.live();
    let classes = match phase {
        ReturnPhase::Staged => vec![staged_original, live],
        ReturnPhase::Exchanging(pending) => {
            let kept = folder(rig, &pending.seal);
            let settled = pending.settled.as_ref().unwrap();
            let copy = StorageClass::Durable.store_root(&rig.private().join(&settled.folder));
            vec![staged_original, live, kept.join(DISPLACED), copy]
        }
        ReturnPhase::Complete { seal, .. } => {
            let kept = folder(rig, seal);
            vec![
                staged_original,
                live,
                kept.join(DISPLACED),
                kept.join(ORIGINAL),
            ]
        }
        ReturnPhase::Preparing => unreachable!(),
    };
    for class in classes.into_iter().filter(|path| path.is_dir()) {
        let changed = class.join("unexpected-chat-bytes");
        fs::write(&changed, b"changed after cut").unwrap();
        let before = snapshot(&rig.state);
        let service = snapshot(&rig.undo);
        let run = Attempt {
            keys: Some(&|| panic!("a changed class must be rejected before requesting keys")),
            ..Attempt::default()
        };
        assert_eq!(
            rig.start_return(&run, AT + 9).await,
            Err(DAMAGED),
            "{class:?}"
        );
        assert_eq!(run.counts(), (0, 0, 0));
        assert_eq!(snapshot(&rig.state), before);
        assert_eq!(snapshot(&rig.undo), service);
        fs::remove_file(changed).unwrap();
        assert_eq!(record(rig).unwrap().live_digest, staged.live_digest);
    }
}
