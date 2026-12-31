use std::fs;

use broca_records::floor::{FEATURE_FLOOR_FILENAME, FORMAT_FLOOR_FILENAME};

use super::rig::{Forward, Original, Rig, Run, NEW};
use super::UndoOutcome;
use crate::store_replacement::transaction_tests::{observe, Boundary};

#[cfg(windows)]
#[tokio::test]
async fn windows_undo_clears_the_nested_junction_but_keeps_its_target() {
    let rig = Rig::new(Original::Nonempty);
    rig.forward(Forward::Saved);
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
        assert!(!rig.private().exists());
        assert_eq!(
            fs::read(other.join("retained")).unwrap(),
            b"not part of the backup"
        );
        rig.original_restored();
        rig.clean();
    }
}

#[tokio::test]
async fn every_forward_layout_finishes_uninstalled_undo_or_stages_the_active_class() {
    use Forward::*;
    use Original::*;
    for (original, phase, staged) in [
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
        let floors = [
            rig.state.join(FEATURE_FLOOR_FILENAME),
            rig.state.join(FORMAT_FLOOR_FILENAME),
        ];
        if !staged {
            for path in &floors {
                fs::write(path, b"floor contents not consulted by Undo").unwrap();
            }
        }
        let run = Run::default();
        let expected = if staged {
            UndoOutcome::Staged
        } else {
            UndoOutcome::Completed
        };
        for i in 1..=2 {
            let before = rig.snapshot();
            assert_eq!(
                rig.outcome(&run, &rig.call(), Ok(rig.answer()), &mut |_| Ok(()))
                    .await,
                Ok(expected)
            );
            assert_eq!(run.answers.get(), i);
            if i == 2 {
                assert_eq!(rig.snapshot(), before);
            }
        }
        assert!(!rig.taken_back().exists());
        if staged {
            assert_eq!(fs::read(rig.live().join("new")).unwrap(), NEW);
            assert!(rig.sentinel().is_file());
        } else {
            rig.clean();
            rig.original_restored();
            for path in floors {
                assert_eq!(
                    fs::read(path).unwrap(),
                    b"floor contents not consulted by Undo"
                );
            }
            assert_eq!(rig.start_without_service().await, Ok(()));
        }
        assert_eq!(
            fs::read(rig.undo.join(".DS_Store")).unwrap(),
            b"undo Finder file"
        );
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
        rig.attempt(&run, &rig.call(), Ok(rig.answer()), &mut |_| {
            panic!("the unchanged class must not be hashed")
        })
        .await
        .unwrap();
        assert_eq!(
            fs::read(rig.live().join("old")).unwrap(),
            b"changed local bytes"
        );
        assert!(!rig.taken_back().exists());
        rig.clean();
    }
}

#[tokio::test]
async fn damaged_journal_stage_candidate_and_marker_do_not_stop_uninstalled_undo() {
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
        let run = Run::default();
        rig.undo(&run).await.unwrap();
        rig.original_restored();
        assert!(!rig.taken_back().exists());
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
        let _no_projection = observe(|cut, _| {
            assert_ne!(cut, Boundary::Step("reconcile restore projections"));
            Ok(())
        });
        rig.undo(&run).await.unwrap();
        assert_eq!(
            fs::read(rig.live().join("old")).unwrap(),
            b"changed after place"
        );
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
    rig.original_restored();
    rig.clean();
}

#[cfg(unix)]
#[tokio::test]
async fn undo_refuses_a_symbolic_link_in_the_live_class_before_staging() {
    use std::os::unix::fs::symlink;
    let rig = Rig::new(Original::Nonempty);
    rig.forward(Forward::Acknowledged);
    let outside = rig.base.join("outside");
    fs::create_dir(&outside).unwrap();
    fs::write(outside.join("untouched"), b"untouched").unwrap();
    symlink(&outside, rig.live().join("opaque-link")).unwrap();
    let receipt = fs::read(rig.receipt_path()).unwrap();
    assert_eq!(
        rig.undo(&Run::default()).await,
        Err(super::CheckError::Refused("no_destination"))
    );
    assert_eq!(
        fs::read_link(rig.live().join("opaque-link")).unwrap(),
        outside
    );
    assert_eq!(fs::read(rig.receipt_path()).unwrap(), receipt);
    assert_eq!(fs::read(outside.join("untouched")).unwrap(), b"untouched");
    assert!(rig.previous().is_dir());
    assert!(!rig.sentinel().exists());
    assert!(!rig.private().exists());
}
