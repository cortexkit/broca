use super::*;

fn stamp(epoch: u64, head: bool, path: Option<&Path>) -> FolderStamp {
    FolderStamp {
        epoch,
        head,
        workdir: path.map(Path::to_path_buf),
    }
}

fn assert_saved(selection: &FolderSelection, expected: &FolderStamp, usable: bool) {
    let saved = selection
        .save
        .as_ref()
        .expect("expected a saved observation");
    assert_eq!(saved.usable, usable);
    assert_eq!(saved.stamp.epoch, expected.epoch);
    assert_eq!(saved.stamp.head, expected.head);
    assert!(
        saved.stamp.workdir.as_deref().map(Path::as_os_str)
            == expected.workdir.as_deref().map(Path::as_os_str),
        "saved workdir differs from the expected spelling or presence"
    );
}

fn assert_check(selection: &FolderSelection, expected: &Path) {
    assert!(matches!(
        &selection.decision,
        FolderDecision::Check(path) if path.as_os_str() == expected.as_os_str()
    ));
}

fn assert_unverifiable(selection: &FolderSelection) {
    assert!(matches!(selection.decision, FolderDecision::Unverifiable));
    assert!(selection.save.is_none());
}

fn assert_wait_without_save(selection: &FolderSelection) {
    assert!(matches!(selection.decision, FolderDecision::Wait));
    assert!(selection.save.is_none());
}

#[test]
fn selection_saves_folderless_hold_between_two_live_paths() {
    let root = broca_test_support::scratch_root().join("folder-selection-outage");
    let (a, b) = (root.join("A"), root.join("B"));
    std::fs::create_dir(&root).unwrap();
    std::fs::create_dir(&a).unwrap();
    let at_a = stamp(1, true, Some(&a));
    let first = select_folder(
        FolderObservation::Live(at_a.clone()),
        None,
        1,
        FolderHistory::Unknown,
        true,
    );
    assert_check(&first, &a);
    assert_saved(&first, &at_a, true);

    let folderless = stamp(2, true, None);
    let held = select_folder(
        FolderObservation::Live(folderless.clone()),
        first.save.as_ref(),
        1,
        FolderHistory::HadFolder,
        false,
    );
    assert!(matches!(held.decision, FolderDecision::Wait));
    assert_saved(&held, &folderless, true);
    assert_unverifiable(&select_folder(
        FolderObservation::Live(at_a),
        held.save.as_ref(),
        1,
        FolderHistory::HadFolder,
        false,
    ));
    assert!(a.is_dir());
    assert_wait_without_save(&select_folder(
        FolderObservation::Unavailable { ended_epoch: None },
        held.save.as_ref(),
        2,
        FolderHistory::HadFolder,
        false,
    ));

    std::fs::create_dir(&b).unwrap();
    let at_b = stamp(3, false, Some(&b));
    let moved = select_folder(
        FolderObservation::Live(at_b.clone()),
        held.save.as_ref(),
        2,
        FolderHistory::HadFolder,
        false,
    );
    assert_check(&moved, &b);
    assert_saved(&moved, &at_b, true);
    broca_test_support::remove_rig_dir(&root);
}

#[test]
fn selection_rejects_stale_answers_against_each_epoch_bound() {
    let path = std::env::current_dir().unwrap().join("A");
    for (saved_epoch, minimum_epoch, answer_epoch) in [(1, 3, 2), (2, 1, 1)] {
        let saved = SavedFolder {
            stamp: stamp(saved_epoch, true, Some(&path)),
            usable: true,
        };
        let old = stamp(answer_epoch, true, Some(&path));
        for answer in [
            FolderObservation::Live(old.clone()),
            FolderObservation::ParentPending(old),
            FolderObservation::Ended {
                epoch: Some(answer_epoch),
            },
        ] {
            assert_unverifiable(&select_folder(
                answer,
                Some(&saved),
                minimum_epoch,
                FolderHistory::HadFolder,
                false,
            ));
        }
    }
}

#[test]
fn selection_rejects_malformed_and_same_epoch_conflicting_stamps() {
    let path = std::env::current_dir().unwrap().join("B");
    let dotted = path.join(".");
    assert!(path.as_os_str() != dotted.as_os_str());
    let saved = SavedFolder {
        stamp: stamp(1, true, Some(&path)),
        usable: true,
    };
    for rejected in [
        stamp(2, true, Some(Path::new(""))),
        stamp(2, true, Some(Path::new("relative"))),
        stamp(2, true, Some(&path.join("part\0folder"))),
        stamp(1, true, Some(&dotted)),
        stamp(1, true, None),
        stamp(1, false, Some(&path)),
    ] {
        for answer in [
            FolderObservation::Live(rejected.clone()),
            FolderObservation::ParentPending(rejected),
        ] {
            assert_unverifiable(&select_folder(
                answer,
                Some(&saved),
                1,
                FolderHistory::HadFolder,
                false,
            ));
        }
    }
}

#[test]
fn selection_saves_pending_only_at_a_new_epoch_and_live_restores_usability() {
    let root = std::env::current_dir().unwrap();
    let (a, path) = (root.join("A"), root.join("B"));
    let current = stamp(2, true, Some(&path));
    let older = SavedFolder {
        stamp: stamp(1, true, Some(&a)),
        usable: true,
    };
    for prior in [None, Some(&older)] {
        let pending = select_folder(
            FolderObservation::ParentPending(current.clone()),
            prior,
            1,
            FolderHistory::Unknown,
            false,
        );
        assert!(matches!(pending.decision, FolderDecision::ParentPending));
        assert_saved(&pending, &current, false);

        assert_wait_without_save(&select_folder(
            FolderObservation::Unavailable { ended_epoch: None },
            pending.save.as_ref(),
            1,
            FolderHistory::Unknown,
            false,
        ));
        let live = select_folder(
            FolderObservation::Live(current.clone()),
            pending.save.as_ref(),
            1,
            FolderHistory::Unknown,
            false,
        );
        assert_check(&live, &path);
        assert_saved(&live, &current, true);
    }

    for usable in [false, true] {
        let saved = SavedFolder {
            stamp: current.clone(),
            usable,
        };
        let pending = select_folder(
            FolderObservation::ParentPending(current.clone()),
            Some(&saved),
            2,
            FolderHistory::HadFolder,
            false,
        );
        assert!(matches!(pending.decision, FolderDecision::ParentPending));
        assert!(pending.save.is_none());

        let live = select_folder(
            FolderObservation::Live(current.clone()),
            Some(&saved),
            2,
            FolderHistory::HadFolder,
            false,
        );
        assert_check(&live, &path);
        if usable {
            assert!(live.save.is_none());
        } else {
            assert_saved(&live, &current, true);
        }
    }
}

#[test]
fn selection_ended_revokes_the_stamp_without_replacing_it() {
    let path = std::env::current_dir().unwrap().join("A");
    let local = stamp(1, true, Some(&path));
    let saved = SavedFolder {
        stamp: local.clone(),
        usable: true,
    };
    for epoch in [Some(1), Some(2), None] {
        let ended = select_folder(
            FolderObservation::Ended { epoch },
            Some(&saved),
            1,
            FolderHistory::HadFolder,
            false,
        );
        assert!(
            matches!(ended.decision, FolderDecision::Ended { epoch: actual } if actual == epoch)
        );
        assert_saved(&ended, &local, false);
        assert_wait_without_save(&select_folder(
            FolderObservation::Unavailable { ended_epoch: None },
            ended.save.as_ref(),
            epoch.unwrap_or(1),
            FolderHistory::HadFolder,
            false,
        ));

        for prior in [ended.save.as_ref(), None] {
            let repeat = select_folder(
                FolderObservation::Ended { epoch },
                prior,
                1,
                FolderHistory::Unknown,
                false,
            );
            assert!(
                matches!(repeat.decision, FolderDecision::Ended { epoch: actual } if actual == epoch)
            );
            assert!(repeat.save.is_none());
        }
    }
}

#[test]
fn selection_folderless_live_requires_non_head_and_no_prior_path() {
    for (head, history, no_folder_required) in [
        (true, FolderHistory::NeverHadFolder, false),
        (false, FolderHistory::NeverHadFolder, true),
        (false, FolderHistory::Unknown, false),
        (false, FolderHistory::HadFolder, false),
    ] {
        let current = stamp(2, head, None);
        let selected = select_folder(
            FolderObservation::Live(current.clone()),
            None,
            2,
            history,
            true,
        );
        if no_folder_required {
            assert!(matches!(
                selected.decision,
                FolderDecision::NoFolderRequired
            ));
        } else {
            assert!(matches!(selected.decision, FolderDecision::Wait));
        }
        assert_saved(&selected, &current, true);
    }

    let path = std::env::current_dir().unwrap().join("A");
    let current = stamp(2, false, None);
    for usable in [false, true] {
        let saved = SavedFolder {
            stamp: stamp(1, false, Some(&path)),
            usable,
        };
        let selected = select_folder(
            FolderObservation::Live(current.clone()),
            Some(&saved),
            2,
            FolderHistory::NeverHadFolder,
            false,
        );
        assert!(matches!(selected.decision, FolderDecision::Wait));
        assert_saved(&selected, &current, true);
    }
}

#[test]
fn selection_unavailable_waits_without_an_eligible_local_observation() {
    let path = std::env::current_dir().unwrap().join("A");
    let saved = SavedFolder {
        stamp: stamp(1, true, Some(&path)),
        usable: true,
    };
    let revoked = SavedFolder {
        stamp: saved.stamp.clone(),
        usable: false,
    };
    for (prior, minimum_epoch, first_start) in [
        (None, 1, false), // No local observation on a new computer, even with prior folder history.
        (Some(&revoked), 1, false),
        (Some(&saved), 3, false),
        (Some(&saved), 1, true),
    ] {
        assert_wait_without_save(&select_folder(
            FolderObservation::Unavailable { ended_epoch: None },
            prior,
            minimum_epoch,
            FolderHistory::HadFolder,
            first_start,
        ));
    }
}

#[test]
fn selection_unavailable_revokes_a_stamp_below_the_ended_epoch() {
    let path = std::env::current_dir().unwrap().join("A");
    let saved = SavedFolder {
        stamp: stamp(2, true, Some(&path)),
        usable: true,
    };
    let below_floor = select_folder(
        FolderObservation::Unavailable {
            ended_epoch: Some(3),
        },
        Some(&saved),
        2,
        FolderHistory::HadFolder,
        false,
    );
    assert!(matches!(below_floor.decision, FolderDecision::Wait));
    assert_saved(&below_floor, &saved.stamp, false);

    for ended_epoch in [None, Some(3)] {
        assert_wait_without_save(&select_folder(
            FolderObservation::Unavailable { ended_epoch },
            below_floor.save.as_ref(),
            2,
            FolderHistory::HadFolder,
            false,
        ));
    }
}

#[test]
fn selection_unavailable_checks_the_eligible_path_without_saving() {
    let path = std::env::current_dir().unwrap().join("A");
    let saved = SavedFolder {
        stamp: stamp(2, true, Some(&path)),
        usable: true,
    };
    for ended_epoch in [None, Some(2)] {
        let selected = select_folder(
            FolderObservation::Unavailable { ended_epoch },
            Some(&saved),
            2,
            FolderHistory::HadFolder,
            false,
        );
        assert_check(&selected, &path);
        assert!(selected.save.is_none());
    }
}

#[test]
fn selection_unavailable_rejects_malformed_eligible_saved_paths() {
    let absolute = std::env::current_dir().unwrap();
    let with_nul = absolute.join("part\0folder");
    for (path, valid) in [
        (absolute.as_path(), true),
        (Path::new(""), false),
        (Path::new("relative/folder"), false),
        (with_nul.as_path(), false),
    ] {
        let saved = SavedFolder {
            stamp: stamp(2, true, Some(path)),
            usable: true,
        };
        let selected = select_folder(
            FolderObservation::Unavailable { ended_epoch: None },
            Some(&saved),
            2,
            FolderHistory::HadFolder,
            false,
        );
        if valid {
            assert_check(&selected, path);
            assert!(selected.save.is_none());
        } else {
            assert_unverifiable(&selected);
        }
    }
}

#[test]
fn selection_unavailable_handles_floor_and_eligibility_before_saved_path_validation() {
    let saved = SavedFolder {
        stamp: stamp(2, true, Some(Path::new("relative/folder"))),
        usable: true,
    };
    let below_floor = select_folder(
        FolderObservation::Unavailable {
            ended_epoch: Some(3),
        },
        Some(&saved),
        2,
        FolderHistory::HadFolder,
        false,
    );
    assert!(matches!(below_floor.decision, FolderDecision::Wait));
    assert_saved(&below_floor, &saved.stamp, false);

    for (prior, minimum_epoch, first_start) in [
        (below_floor.save.as_ref(), 2, false),
        (Some(&saved), 3, false),
        (Some(&saved), 2, true),
    ] {
        assert_wait_without_save(&select_folder(
            FolderObservation::Unavailable { ended_epoch: None },
            prior,
            minimum_epoch,
            FolderHistory::HadFolder,
            first_start,
        ));
    }
}

#[test]
fn selection_unavailable_applies_live_rules_to_an_eligible_folderless_stamp() {
    for (head, history, no_folder_required) in [
        (true, FolderHistory::NeverHadFolder, false),
        (false, FolderHistory::NeverHadFolder, true),
        (false, FolderHistory::Unknown, false),
        (false, FolderHistory::HadFolder, false),
    ] {
        let saved = SavedFolder {
            stamp: stamp(2, head, None),
            usable: true,
        };
        let selected = select_folder(
            FolderObservation::Unavailable { ended_epoch: None },
            Some(&saved),
            2,
            history,
            false,
        );
        if no_folder_required {
            assert!(matches!(
                selected.decision,
                FolderDecision::NoFolderRequired
            ));
            assert!(selected.save.is_none());
        } else {
            assert_wait_without_save(&selected);
        }
    }
}

#[test]
fn selection_unverifiable_does_not_use_an_eligible_local_path() {
    let path = std::env::current_dir().unwrap().join("A");
    let saved = SavedFolder {
        stamp: stamp(1, true, Some(&path)),
        usable: true,
    };
    assert_unverifiable(&select_folder(
        FolderObservation::Unverifiable,
        Some(&saved),
        1,
        FolderHistory::HadFolder,
        false,
    ));
}

#[test]
fn selection_debug_hides_the_workdir_in_the_decision_and_output() {
    let name = "distinctive-private-folder-for-redaction-test";
    let path = std::env::current_dir().unwrap().join(name);
    let current = stamp(1, true, Some(&path));
    let selected = select_folder(
        FolderObservation::Live(current.clone()),
        None,
        1,
        FolderHistory::Unknown,
        true,
    );
    assert_check(&selected, &path);
    assert_saved(&selected, &current, true);
    assert!(!format!("{:?}", selected.decision).contains(name));
    assert!(!format!("{selected:?}").contains(name));
}

#[test]
fn malformed_workdir_uses_native_paths_and_rejects_nul() {
    assert!(is_malformed_workdir(Path::new("")));
    assert!(is_malformed_workdir(Path::new("relative/folder")));

    let absolute = std::env::current_dir().unwrap();
    assert!(!is_malformed_workdir(&absolute));

    let with_nul = absolute.join("part\0folder");
    assert!(with_nul.is_absolute());
    assert!(is_malformed_workdir(&with_nul));
}

#[test]
fn debug_hides_the_workdir_in_each_observation_type() {
    let name = "distinctive-private-folder-for-redaction-test";
    let stamp = FolderStamp {
        epoch: 7,
        head: true,
        workdir: Some(std::env::current_dir().unwrap().join(name)),
    };
    let saved = SavedFolder {
        stamp: stamp.clone(),
        usable: true,
    };
    let live = FolderObservation::Live(stamp.clone());
    let pending = FolderObservation::ParentPending(stamp.clone());

    for (label, debug) in [
        ("FolderStamp", format!("{stamp:?}")),
        ("SavedFolder", format!("{saved:?}")),
        ("Live", format!("{live:?}")),
        ("ParentPending", format!("{pending:?}")),
    ] {
        assert!(!debug.contains(name), "{label} Debug exposes the workdir");
    }
}

#[test]
fn probe_maps_path_errors_to_missing() {
    for kind in [
        ErrorKind::NotFound,
        ErrorKind::NotADirectory,
        ErrorKind::PermissionDenied,
        ErrorKind::InvalidFilename,
    ] {
        assert_eq!(
            map_probe_result(Some(Err(kind.into()))),
            FolderProbe::Missing,
            "probe classification for {kind:?}"
        );
    }
}

#[test]
fn probe_maps_non_path_failures_and_incomplete_tasks_to_unchecked() {
    assert_eq!(map_probe_result(None), FolderProbe::Unchecked);
    for kind in [ErrorKind::Other, ErrorKind::OutOfMemory] {
        assert_eq!(
            map_probe_result(Some(Err(kind.into()))),
            FolderProbe::Unchecked,
            "probe classification for {kind:?}"
        );
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn probe_only_recognizes_the_native_symlink_loop_errno() {
    #[cfg(target_os = "linux")]
    let (native, foreign) = (40, 62);
    #[cfg(target_os = "macos")]
    let (native, foreign) = (62, 40);

    assert_eq!(
        map_probe_result(Some(Err(io::Error::from_raw_os_error(native)))),
        FolderProbe::Missing
    );
    assert_eq!(
        map_probe_result(Some(Err(io::Error::from_raw_os_error(foreign)))),
        FolderProbe::Unchecked
    );
}

fn probe_fixture(case: &str) -> PathBuf {
    let root = broca_test_support::scratch_root().join(case);
    std::fs::create_dir(&root).unwrap();
    std::fs::create_dir(root.join("A")).unwrap();
    root
}

#[tokio::test]
async fn probe_does_not_create_or_fall_back_from_a_missing_folder() {
    let root = probe_fixture("folder-probe-missing");
    let b = root.join("B");

    assert_eq!(probe_folder(&b).await, FolderProbe::Missing);
    assert!(!b.exists());

    broca_test_support::remove_rig_dir(&root);
}

#[tokio::test]
async fn probe_does_not_accept_a_file_as_a_folder() {
    let root = probe_fixture("folder-probe-file");
    let b = root.join("B");
    std::fs::write(&b, b"regular file").unwrap();

    assert_eq!(probe_folder(&b).await, FolderProbe::Missing);

    broca_test_support::remove_rig_dir(&root);
}

#[tokio::test]
async fn probe_accepts_the_new_folder_when_the_old_one_is_gone() {
    let root = probe_fixture("folder-probe-old-gone");
    let b = root.join("B");
    std::fs::rename(root.join("A"), &b).unwrap();

    assert_eq!(probe_folder(&b).await, FolderProbe::Usable);

    broca_test_support::remove_rig_dir(&root);
}

#[tokio::test]
async fn probe_accepts_the_new_folder_when_the_old_one_still_exists() {
    let root = probe_fixture("folder-probe-old-present");
    let b = root.join("B");
    std::fs::create_dir(&b).unwrap();

    assert_eq!(probe_folder(&b).await, FolderProbe::Usable);

    broca_test_support::remove_rig_dir(&root);
}

#[cfg(unix)]
#[tokio::test]
async fn probe_reports_missing_when_directory_open_is_denied() {
    use std::os::unix::fs::PermissionsExt;

    let root = probe_fixture("folder-probe-unreadable");
    let b = root.join("B");
    std::fs::create_dir(&b).unwrap();
    let permissions = std::fs::metadata(&b).unwrap().permissions();
    std::fs::set_permissions(&b, std::fs::Permissions::from_mode(0o000)).unwrap();

    // A privileged process can still open the directory despite its mode bits.
    let direct = std::fs::read_dir(&b).map(drop);
    let probed = probe_folder(&b).await;
    std::fs::set_permissions(&b, permissions).unwrap();
    broca_test_support::remove_rig_dir(&root);

    match direct {
        Ok(()) => eprintln!("Unreadable directory not tested: this user could still open it."),
        Err(error) => {
            assert_eq!(error.kind(), ErrorKind::PermissionDenied);
            assert_eq!(probed, FolderProbe::Missing);
            eprintln!("Unreadable directory tested: directory open returned PermissionDenied.");
        }
    }
}
