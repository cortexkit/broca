use super::*;

#[test]
fn forgetting_a_listed_cut_does_not_break_fallback_move_checks() {
    let state_root = broca_test_support::scratch_root().join("fence-forgotten-cut");
    let cuts = state_root.join("agent-data/cuts");
    std::fs::create_dir_all(&cuts).unwrap();
    let gone = cuts.join("forgotten.json");
    let still_waiting = "0123456789abcdef0123456789abcdef";
    let still_fenced = "fedcba9876543210fedcba9876543210";
    std::fs::write(
        cuts.join("waiting.json"),
        serde_json::json!({
            "step": "imported", "refs": [{"ref_kind": "broca-session", "ref": still_waiting}]
        })
        .to_string(),
    )
    .unwrap();
    std::fs::write(cuts.join("fenced.json"), serde_json::json!({
        "intent": {"op": "release"}, "refs": [{"ref_kind": "broca-session", "ref": still_fenced}]
    }).to_string()).unwrap();
    let list_then_forget = |path: &Path| {
        std::fs::write(&gone, br#"{"step":"released"}"#)?;
        let entries = fs::read_dir(path)?;
        assert!(entries
            .as_slice()
            .iter()
            .any(|entry| entry.as_ref().is_ok_and(|entry| entry.path() == gone)));
        assert!(remove_finished_cut(&state_root, &gone, &[])?);
        Ok(entries)
    };
    assert_eq!(
        scan_arrivals_with_read_dir(&state_root, list_then_forget)
            .unwrap()
            .holding(),
        vec![(still_waiting.into(), "waiting".into())]
    );
    assert_eq!(
        scan_cut_fences(&state_root, still_fenced, list_then_forget).unwrap(),
        Some("fenced".into())
    );
    assert_eq!(
        scan_cut_fences(&state_root, still_waiting, list_then_forget).unwrap(),
        None
    );
}

#[cfg(unix)]
#[test]
fn forgetting_a_cut_excludes_a_peer_rebuild_until_the_unlink_is_synced() {
    use super::super::io_trace::{self, Event};
    use std::{cell::Cell, rc::Rc};
    let state_root = broca_test_support::scratch_root().join("fence-forgetting-rebuild");
    std::fs::create_dir_all(&state_root).unwrap();
    let cuts = state_root.join("agent-data/cuts");
    let cut = cuts.join("finished.json");
    atomic_json(&state_root, &cut, &serde_json::json!({"step": "released"})).unwrap();
    rebuild(&state_root).unwrap();
    let peer = Rc::new(Cell::new(None));
    let observed = peer.clone();
    let hook_root = state_root.clone();
    let _trace = io_trace::install(move |event| {
        if matches!(event, Event::BeforeDirectorySync(path) if path == cuts) {
            observed.set(Some(peer_rebuild(&hook_root)?));
        }
        Ok(())
    });
    assert!(remove_finished_cut(&state_root, &cut, &[]).unwrap());
    assert_eq!(peer.get(), Some(false));
}

/// The record of a chat that arrived goes only once no other import of that chat waits. An import
/// whose chats can't be read might be one.
#[test]
fn forgetting_an_activated_cut_stops_at_an_import_that_cannot_be_read() {
    let state_root = broca_test_support::scratch_root().join("fence-forget-unreadable");
    std::fs::create_dir_all(&state_root).unwrap();
    let cuts = state_root.join("agent-data/cuts");
    let arrived = "0123456789abcdef0123456789abcdef";
    let cut = cuts.join("arrived.json");
    let refs = serde_json::json!([{"ref_kind": "broca-session", "ref": arrived}]);
    atomic_json(
        &state_root,
        &cut,
        &serde_json::json!({"step": "activated", "refs": refs}),
    )
    .unwrap();
    let import = cuts.join("import.json");
    for unreadable in [
        serde_json::json!({"step": "imported"}),
        serde_json::json!({"step": "frozen", "intent": {"op": "import", "request": {"refs": [{"ref": arrived}]}}}),
    ] {
        atomic_json(&state_root, &import, &unreadable).unwrap();
        remove_finished_cut(&state_root, &cut, &[arrived]).unwrap_err();
        assert!(cut.exists());
    }

    let other = serde_json::json!([
        {"ref_kind": "broca-session", "ref": "fedcba9876543210fedcba9876543210"}
    ]);
    atomic_json(
        &state_root,
        &import,
        &serde_json::json!({"step": "imported", "refs": other}),
    )
    .unwrap();
    assert!(remove_finished_cut(&state_root, &cut, &[arrived]).unwrap());
    assert!(!cut.exists());
}

#[test]
fn boot_fence_rebuild_skips_a_vanished_directory_entry() {
    for directory in ["agent-data/write-fences", "agent-data/cuts"] {
        let state_root = broca_test_support::scratch_root().join(directory);
        let scanned = state_root.join(directory);
        std::fs::create_dir_all(&scanned).unwrap();
        let vanished = scanned.join("vanished.tmp");
        std::fs::write(&vanished, b"temporary").unwrap();
        let cuts = state_root.join("agent-data/cuts");
        std::fs::create_dir_all(&cuts).unwrap();
        let reference = "0123456789abcdef0123456789abcdef";
        std::fs::write(
            cuts.join("pending.json"),
            serde_json::to_vec(&serde_json::json!({
                "intent": {"op": "activate"},
                "refs": [{"ref_kind": "broca-session", "ref": reference}]
            }))
            .unwrap(),
        )
        .unwrap();
        let mut removed = false;
        let result = rebuild_with_read_dir(&state_root, |path| {
            let mut entries = fs::read_dir(path)?.collect::<io::Result<Vec<_>>>()?;
            entries.sort_by_key(|entry| entry.path() != vanished);
            Ok(entries
                .into_iter()
                .map(|entry| {
                    if entry.path() == vanished {
                        std::fs::remove_file(entry.path()).unwrap();
                        removed = true;
                        // Model the metadata lookup performed by RealFs::read_dir
                        // even on filesystems that cache the directory entry's type.
                        std::fs::symlink_metadata(entry.path())?;
                    }
                    Ok(entry)
                })
                .collect::<Vec<_>>()
                .into_iter())
        });
        assert!(removed);
        result.unwrap();
        assert_eq!(
            read_json::<String>(&root(&state_root).join(reference)).unwrap(),
            Some("pending".to_owned())
        );
        assert!(ready(&state_root).exists());
    }
}

#[test]
fn boot_fence_rebuild_preserves_permission_errors() {
    for directory_error in [true, false] {
        let state_root = broca_test_support::scratch_root().join("fence-permission-error");
        std::fs::create_dir_all(&state_root).unwrap();
        let mut injected = false;
        let result = rebuild_with_read_dir(&state_root, |_| {
            injected = true;
            if directory_error {
                Err(io::ErrorKind::PermissionDenied.into())
            } else {
                Ok(vec![Err(io::ErrorKind::PermissionDenied.into())].into_iter())
            }
        });
        assert!(injected);
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::PermissionDenied);
        assert!(!ready(&state_root).exists());
    }
}

#[test]
fn boot_fence_rebuild_rejects_a_missing_scan_root() {
    for vanished_after_listing in [true, false] {
        let state_root = broca_test_support::scratch_root().join("fence-missing-root");
        std::fs::create_dir_all(&state_root).unwrap();
        let mut removed = false;
        let result = rebuild_with_read_dir(&state_root, |path| {
            std::fs::remove_dir_all(path).unwrap();
            removed = true;
            if vanished_after_listing {
                Ok(vec![Err(io::ErrorKind::NotFound.into())].into_iter())
            } else {
                fs::read_dir(path)
            }
        });
        assert!(removed);
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::NotFound);
        assert!(!ready(&state_root).exists());
    }
}

#[test]
fn boot_fence_rebuild_fails_closed_when_a_listed_cut_vanishes() {
    let state_root = broca_test_support::scratch_root().join("fence-vanished-cut");
    let cuts = state_root.join("agent-data/cuts");
    std::fs::create_dir_all(&cuts).unwrap();
    let cut = cuts.join("pending.json");
    std::fs::write(&cut, br#"{"intent":null}"#).unwrap();
    let mut removed = false;
    let result = rebuild_with_read_dir(&state_root, |path| {
        let entries = fs::read_dir(path)?;
        if path == cuts {
            std::fs::remove_file(&cut).unwrap();
            removed = true;
        }
        Ok(entries)
    });
    assert!(removed);
    // Boot goes on serving, so the vanished cut is reported rather than raised; the index
    // stays unready, which keeps write checks scanning the cuts.
    let (path, error) = result
        .unwrap()
        .expect("a vanished cut must leave the index unready");
    assert_eq!(path, cut);
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert_eq!(
        error.to_string(),
        "cut disappeared during fence initialization"
    );
    assert!(!ready(&state_root).exists());
}

/// Models a second broca process rebuilding the same state root: its sweep removes
/// every fence entry this rebuild listed before this rebuild unlinks them.
#[test]
fn boot_fence_rebuild_tolerates_listed_entries_already_removed_by_a_peer() {
    let state_root = broca_test_support::scratch_root().join("fence-peer-unlinked");
    let fences = root(&state_root);
    std::fs::create_dir_all(&fences).unwrap();
    let stale = fences.join("0123456789abcdef0123456789abcdef");
    std::fs::write(&stale, br#""old-cut""#).unwrap();
    std::fs::write(fences.join("ready.json.tmp"), b"true").unwrap();
    let mut removed = 0;
    rebuild_with_read_dir(&state_root, |path| {
        let entries = fs::read_dir(path)?;
        if path == fences {
            for entry in std::fs::read_dir(path)? {
                std::fs::remove_file(entry?.path())?;
                removed += 1;
            }
        }
        Ok(entries)
    })
    .unwrap();
    assert_eq!(removed, 2);
    assert!(!stale.exists());
    assert!(ready(&state_root).exists());
}

/// Stands in for a second broca process starting its boot rebuild on the same state
/// root. It asks for the fence-index lock through its own file description, as a
/// separate process would, and runs only if the lock is free: it unlinks every entry
/// under the fence root (including other writers' temporary files), finds no cut to
/// republish, and publishes `ready`. Returns whether it ran.
fn peer_rebuild(state_root: &Path) -> io::Result<bool> {
    let lock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(lock_path(state_root))?;
    match lock.try_lock() {
        Ok(()) => {}
        Err(std::fs::TryLockError::WouldBlock) => return Ok(false),
        Err(std::fs::TryLockError::Error(error)) => return Err(error),
    }
    for entry in std::fs::read_dir(root(state_root))? {
        std::fs::remove_file(entry?.path())?;
    }
    std::fs::write(ready(state_root), b"true")?;
    Ok(true)
}

/// A peer's rebuild sweep running while this rebuild publishes `ready` used to unlink
/// `ready.json.tmp` before this rebuild renamed it, failing boot with NotFound.
#[test]
fn boot_fence_rebuild_excludes_a_peer_rebuild_during_ready_publication() {
    let state_root = broca_test_support::scratch_root().join("fence-peer-sweep");
    std::fs::create_dir_all(&state_root).unwrap();
    let target = ready(&state_root);
    let peer_ran = std::rc::Rc::new(std::cell::Cell::new(None));
    let observed = peer_ran.clone();
    let hook_root = state_root.clone();
    let _trace = super::super::io_trace::install(move |event| {
        if event == super::super::io_trace::Event::BeforePublish(target.clone()) {
            observed.set(Some(peer_rebuild(&hook_root)?));
        }
        Ok(())
    });
    let result = rebuild(&state_root);
    // Without the lock this is the boot failure: NotFound renaming `ready.json.tmp`.
    result.unwrap();
    assert_eq!(
        peer_ran.get(),
        Some(false),
        "a peer rebuild ran concurrently"
    );
    assert_eq!(read_json::<bool>(&ready(&state_root)).unwrap(), Some(true));
}

/// A peer's rebuild running between a cut write's fence publication and its cut JSON
/// landing would sweep the new fence, miss the not-yet-written cut in its scan, and
/// publish `ready`, leaving a pending activation that indexed readers do not see.
#[test]
fn cut_write_excludes_a_peer_rebuild_until_the_cut_lands() {
    let state_root = broca_test_support::scratch_root().join("fence-peer-cut-write");
    let cuts = state_root.join("agent-data/cuts");
    std::fs::create_dir_all(&cuts).unwrap();
    rebuild(&state_root).unwrap();
    let reference = "0123456789abcdef0123456789abcdef";
    let cut = cuts.join("pending.json");
    let peer_ran = std::rc::Rc::new(std::cell::Cell::new(None));
    let observed = peer_ran.clone();
    let hook_root = state_root.clone();
    let target = cut.clone();
    let _trace = super::super::io_trace::install(move |event| {
        if event == super::super::io_trace::Event::BeforePublish(target.clone()) {
            observed.set(Some(peer_rebuild(&hook_root)?));
        }
        Ok(())
    });
    atomic_json(
        &state_root,
        &cut,
        &serde_json::json!({
            "intent": {"op": "activate"},
            "refs": [{"ref_kind": "broca-session", "ref": reference}]
        }),
    )
    .unwrap();
    // Checked first: without the lock the peer ran and this read finds no fence.
    assert_eq!(
        super::super::cut_fence(&state_root, reference).unwrap(),
        Some("pending".to_owned())
    );
    assert_eq!(
        peer_ran.get(),
        Some(false),
        "a peer rebuild ran concurrently"
    );
}

/// What the versions before the files of waiting imports do with the index, when one of them starts
/// on a state root that has such files: a lookup reads the file named by the ref alone, the end of
/// a cut removes the files that hold the cut's id, and a boot removes every file.
#[test]
fn an_older_version_is_not_held_up_by_the_files_of_waiting_imports() {
    let state_root = broca_test_support::scratch_root().join("fence-older-version");
    let cuts = state_root.join("agent-data/cuts");
    std::fs::create_dir_all(&cuts).unwrap();
    rebuild(&state_root).unwrap();
    let session = "0123456789abcdef0123456789abcdef";
    // The longest name there is.
    let part = format!("p1.0123456789abcdef.{}", "a".repeat(64));
    let cut_id = "c".repeat(32);
    let imported = serde_json::json!({
        "step": "imported",
        "intent": null,
        "refs": [
            {"ref_kind": "broca-session", "ref": session},
            {"ref_kind": "broca-sealed-part", "ref": part},
        ],
    });
    atomic_json(&state_root, &cuts.join(format!("{cut_id}.json")), &imported).unwrap();
    let names = || {
        let mut names: Vec<_> = std::fs::read_dir(root(&state_root))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .filter(|name| name != "ready")
            .collect();
        names.sort();
        names
    };
    assert_eq!(
        names(),
        [format!("{session}.{cut_id}"), format!("{part}.{cut_id}")]
    );
    for reference in [session, part.as_str()] {
        assert_eq!(check(&state_root, reference).unwrap(), Some(None));
    }
    for name in names() {
        let named = read_json::<String>(&root(&state_root).join(name)).unwrap();
        assert_eq!(named.as_deref(), Some(cut_id.as_str()));
    }
    assert!(peer_rebuild(&state_root).unwrap());
    assert!(names().is_empty());
    // And this version finds the import again when it is back.
    rebuild(&state_root).unwrap();
    assert_eq!(names().len(), 2);
}
