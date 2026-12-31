use std::fs;

use broca_records::floor::{FEATURE_FLOOR_FILENAME, FORMAT_FLOOR_FILENAME};

use super::rig::{Forward, Original, Rig, Run, NEW};

#[cfg(windows)]
#[tokio::test]
async fn windows_undo_clears_the_nested_junction_but_keeps_its_target() {
    let rig = Rig::new(Original::Nonempty);
    rig.forward(Forward::Complete);
    let other = rig.base.join("other");
    fs::create_dir(&other).unwrap();
    fs::write(other.join("retained"), b"not part of the backup").unwrap();
    let nested = rig.private().join("stage").join("inner");
    fs::create_dir(&nested).unwrap();
    let link = nested.join("redirect");
    let result = std::process::Command::new("cmd.exe")
        .args(["/C", "mklink", "/J"])
        .arg(&link)
        .arg(&other)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert!(broca_owner_only::is_reparse(
        &fs::symlink_metadata(&link).unwrap()
    ));
    assert_eq!(
        fs::read(link.join("retained")).unwrap(),
        b"not part of the backup"
    );
    let run = Run::default();
    for _ in 0..2 {
        rig.undo(&run).await.unwrap();
        assert_eq!(run.callbacks.get(), 1);
        assert!(!rig.private().exists());
        assert_eq!(
            fs::read(other.join("retained")).unwrap(),
            b"not part of the backup"
        );
        assert_eq!(fs::read(rig.taken_back().join("new")).unwrap(), NEW);
        rig.original_restored();
        rig.clean();
    }
}

#[tokio::test]
async fn every_forward_layout_returns_originals_and_keeps_taken_back_data() {
    use Forward::*;
    use Original::*;
    for (original, phase, taken_back) in [
        (Nonempty, ReceiptOnly, false),
        (Nonempty, Unmoved, false),
        (Nonempty, Saved, false),
        (Nonempty, Installed, true),
        (Nonempty, Complete, true),
        (Nonempty, Acknowledged, true),
        (Empty, Installed, true),
        (Empty, Acknowledged, true),
        (Absent, ReceiptOnly, false),
        (Absent, Unmoved, false),
        (Absent, Installed, true),
        (Absent, Acknowledged, true),
    ] {
        let rig = Rig::new(original);
        rig.forward(phase);
        fs::remove_dir_all(&rig.backup).unwrap();
        fs::write(rig.undo.join(".DS_Store"), b"undo Finder file").unwrap();
        if original == Nonempty && rig.previous().exists() {
            fs::write(rig.previous().join(".DS_Store"), b"previous Finder file").unwrap();
        }
        if taken_back {
            fs::create_dir(rig.live().join("new-chat")).unwrap();
            fs::write(rig.live().join("new-chat/head"), b"new chat").unwrap();
        }
        let floors = [
            rig.state.join(FEATURE_FLOOR_FILENAME),
            rig.state.join(FORMAT_FLOOR_FILENAME),
        ];
        for path in &floors {
            fs::write(path, b"floor contents not consulted by Undo").unwrap();
        }
        let run = Run::default();
        rig.undo(&run).await.unwrap();
        assert_eq!((run.answers.get(), run.callbacks.get()), (1, 1));
        rig.clean();
        rig.original_restored();
        assert_eq!(rig.taken_back().exists(), taken_back);
        if taken_back {
            assert_eq!(fs::read(rig.taken_back().join("new")).unwrap(), NEW);
            assert_eq!(
                fs::read(rig.taken_back().join("new-chat/head")).unwrap(),
                b"new chat"
            );
        }
        assert_eq!(
            fs::read(rig.undo.join(".DS_Store")).unwrap(),
            b"undo Finder file"
        );
        for path in floors {
            assert_eq!(
                fs::read(path).unwrap(),
                b"floor contents not consulted by Undo"
            );
        }
        let unchanged = rig.snapshot();
        rig.undo(&run).await.unwrap();
        assert_eq!((run.answers.get(), run.callbacks.get()), (2, 1));
        assert_eq!(rig.snapshot(), unchanged);
        assert_eq!(rig.start_without_service().await, Ok(()));
    }
}

#[tokio::test]
async fn no_rename_proof_preserves_changed_live_data_without_hashing() {
    for (original, phase) in [
        (Original::Nonempty, Forward::ReceiptOnly),
        (Original::Absent, Forward::ReceiptOnly),
        (Original::Nonempty, Forward::Unmoved),
        (Original::Absent, Forward::Unmoved),
    ] {
        let rig = Rig::new(original);
        rig.forward(phase);
        if phase == Forward::ReceiptOnly {
            fs::remove_dir_all(rig.candidate()).unwrap();
        }
        fs::create_dir_all(rig.live()).unwrap();
        fs::write(rig.live().join("old"), b"changed local bytes").unwrap();
        let run = Run::default();
        let mut checkpoints = 0;
        rig.attempt(&run, &rig.call(), Ok(rig.answer()), &mut |status| {
            assert_eq!(status.done, 1, "only the callback reported work");
            checkpoints += 1;
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(
            fs::read(rig.live().join("old")).unwrap(),
            b"changed local bytes"
        );
        assert_eq!((run.callbacks.get(), checkpoints), (1, 1));
        assert!(!rig.taken_back().exists());
        rig.clean();
    }
}

#[tokio::test]
async fn damaged_or_absent_journal_stage_candidate_and_marker_do_not_stop_undo() {
    for original in [Original::Nonempty, Original::Absent] {
        let rig = Rig::new(original);
        rig.forward(Forward::Unmoved);
        fs::write(rig.journal(), b"broken").unwrap();
        fs::write(rig.marker(), b"broken").unwrap();
        fs::remove_dir_all(rig.candidate()).unwrap();
        fs::write(rig.candidate(), b"damaged candidate directory").unwrap();
        let stage = rig.private().join("stage");
        fs::remove_dir(stage.clone()).unwrap();
        fs::write(stage, b"damaged stage directory").unwrap();
        if original == Original::Absent {
            fs::create_dir(rig.live()).unwrap();
            fs::write(rig.live().join("new"), NEW).unwrap();
        }
        let run = Run::default();
        rig.undo(&run).await.unwrap();
        assert_eq!(run.callbacks.get(), 1);
        rig.original_restored();
        assert_eq!(rig.taken_back().exists(), original == Original::Absent);
        rig.clean();
    }
}

#[tokio::test]
async fn not_started_and_cancelled_intents_leave_the_class_and_skip_the_callback() {
    for cancel in [false, true] {
        let rig = Rig::new(Original::Nonempty);
        if cancel {
            rig.forward(Forward::ReceiptOnly);
            rig.cancel_intent();
        } else {
            rig.place();
        }
        fs::write(rig.live().join("old"), b"changed after place").unwrap();
        let run = Run::default();
        rig.undo(&run).await.unwrap();
        assert_eq!(
            fs::read(rig.live().join("old")).unwrap(),
            b"changed after place"
        );
        assert_eq!(run.callbacks.get(), 0);
        assert!(!rig.taken_back().exists());
        rig.clean();
    }
}

#[tokio::test]
async fn undo_of_the_first_receipt_needs_no_journal_or_marker() {
    let rig = Rig::new(Original::Nonempty);
    rig.place();
    fs::remove_dir_all(rig.private()).unwrap();
    fs::remove_file(rig.sentinel()).unwrap();
    fs::remove_file(rig.marker()).unwrap();
    let run = Run::default();
    rig.undo(&run).await.unwrap();
    assert_eq!(run.callbacks.get(), 0);
    rig.original_restored();
    rig.clean();
}

#[cfg(unix)]
#[tokio::test]
async fn complete_undo_never_descends_into_the_live_class() {
    use std::os::unix::fs::{symlink, PermissionsExt};
    let rig = Rig::new(Original::Nonempty);
    rig.forward(Forward::Acknowledged);
    let outside = rig.base.join("outside");
    fs::create_dir(&outside).unwrap();
    fs::write(outside.join("untouched"), b"untouched").unwrap();
    symlink(&outside, rig.live().join("opaque-link")).unwrap();
    fs::create_dir(rig.live().join("unreadable")).unwrap();
    fs::set_permissions(
        rig.live().join("unreadable"),
        fs::Permissions::from_mode(0o000),
    )
    .unwrap();
    let run = Run::default();
    let result = rig.undo(&run).await;
    // Restore permissions even if Undo failed before the rename.
    let unreadable = if rig.taken_back().exists() {
        rig.taken_back()
    } else {
        rig.live()
    }
    .join("unreadable");
    fs::set_permissions(unreadable, fs::Permissions::from_mode(0o700)).unwrap();
    result.unwrap();
    assert_eq!(run.callbacks.get(), 1);
    assert_eq!(
        fs::read_link(rig.taken_back().join("opaque-link")).unwrap(),
        outside
    );
    assert_eq!(fs::read(outside.join("untouched")).unwrap(), b"untouched");
    rig.original_restored();
}
