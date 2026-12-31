use std::fs;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use broca_records::floor::FORMAT_FLOOR_FILENAME;

use super::super::super::evidence::UndoDisposition;
use super::*;

#[tokio::test]
async fn every_finish_gap_resumes_without_the_backup_and_skips_a_completed_callback() {
    use Cut::*;
    for (cut, pending) in [
        (ReceiptComplete, true),
        (JournalComplete, true),
        (SentinelRemoved, true),
        (Acknowledged, false),
        (ProgressRemoved, false),
        (RootSynced, false),
        (PrivateCleaned, false),
        (JournalRemoved, false),
    ] {
        let rig = Rig::placed().await;
        fs::remove_dir_all(&rig.backup).unwrap();
        {
            let _cut = observe(move |at| if at == cut { Err(STOPPED) } else { Ok(()) });
            let run = Run::default();
            assert_eq!(rig.start(&run).await, Err(STOPPED), "{cut:?}");
            assert_eq!(run.counts(), (2, 1, 1));
        }
        assert_eq!(rig.marker().is_file(), pending, "{cut:?}");
        assert_eq!(
            rig.sentinel().is_file(),
            matches!(cut, ReceiptComplete | JournalComplete)
        );
        assert!(rig.installed());
        assert!(rig.saved().is_file());
        assert!(!rig.refused().exists());
        assert_eq!(rig.journal().is_file(), cut != JournalRemoved);
        let run = if pending {
            Run::default()
        } else {
            fs::remove_dir_all(&rig.undo).unwrap();
            fs::write(
                rig.state.join(FORMAT_FLOOR_FILENAME),
                b"not read after acknowledgment",
            )
            .unwrap();
            Run {
                answers: vec![Answer::Stopped],
                ..Run::default()
            }
        };
        rig.start(&run).await.unwrap();
        assert_eq!(run.counts(), (usize::from(pending), 0, 0), "{cut:?}");
        assert!(!rig.marker().exists());
        assert!(!rig.sentinel().exists());
        assert!(!rig.refused().exists());
        assert!(!rig.progress().exists());
        assert!(rig.installed());
        assert_eq!(rig.private().exists(), cut == JournalRemoved);
    }
}

#[tokio::test]
async fn a_progress_cleanup_error_still_syncs_the_acknowledgment() {
    let rig = Rig::placed().await;
    let synced = Arc::new(AtomicBool::new(false));
    {
        let synced = Arc::clone(&synced);
        let progress = rig.progress();
        let _cut = observe(move |at| {
            if at == Cut::Acknowledged {
                fs::remove_file(&progress).unwrap();
                fs::create_dir(&progress).unwrap();
            }
            if at == Cut::RootSynced {
                synced.store(true, Ordering::Relaxed);
            }
            Ok(())
        });
        assert_eq!(rig.start(&Run::default()).await, Err(DAMAGED));
    }
    assert!(synced.load(Ordering::Relaxed));
    assert!(rig.journal().is_file());
    assert!(!rig.marker().exists());
    assert!(!rig.refused().exists());
    fs::remove_dir(rig.progress()).unwrap();
    // The receipt need not remain readable after acknowledgment.
    fs::write(rig.saved(), b"torn").unwrap();
    let run = Run {
        answers: vec![Answer::Stopped],
        ..Run::default()
    };
    rig.start(&run).await.unwrap();
    assert_eq!(run.counts(), (0, 0, 0));
    assert!(!rig.private().exists());
}

#[tokio::test]
async fn complete_journal_checks_floors_again_before_acknowledgment() {
    let rig = Rig::placed().await;
    {
        let _cut = observe(|at| {
            if at == Cut::JournalComplete {
                Err(STOPPED)
            } else {
                Ok(())
            }
        });
        assert_eq!(rig.start(&Run::default()).await, Err(STOPPED));
    }
    fs::write(rig.state.join(FORMAT_FLOOR_FILENAME), b"torn").unwrap();
    let run = Run::default();
    assert_eq!(rig.start(&run).await, Err(DAMAGED));
    assert_eq!(run.counts(), (1, 0, 0));
    assert!(rig.marker().is_file());
    assert!(rig.sentinel().is_file());
    assert!(rig.refused().is_file());
}

#[tokio::test]
async fn only_acknowledged_complete_journal_may_finish_without_a_marker() {
    let rig = Rig::placed().await;
    {
        let _cut = observe(|at| {
            if at == Cut::JournalComplete {
                Err(STOPPED)
            } else {
                Ok(())
            }
        });
        assert_eq!(rig.start(&Run::default()).await, Err(STOPPED));
    }
    fs::remove_file(rig.marker()).unwrap();
    let run = Run::default();
    assert_eq!(rig.start(&run).await, Err(DAMAGED));
    assert_eq!(run.counts(), (0, 0, 0));
    assert!(rig.sentinel().is_file());
    assert!(rig.journal().is_file());
    assert!(!rig.refused().exists());
}

#[tokio::test]
async fn finish_keeps_a_marker_that_became_foreign_after_confirmation() {
    let rig = Rig::placed().await;
    let mut foreign: serde_json::Value =
        serde_json::from_slice(&fs::read(rig.marker()).unwrap()).unwrap();
    foreign["restore_run"] = "different_run".into();
    let foreign = serde_json::to_vec(&foreign).unwrap();
    let _cut = observe({
        let marker = rig.marker();
        let foreign = foreign.clone();
        move |at| {
            if at == Cut::JournalComplete {
                fs::write(&marker, &foreign).unwrap();
            }
            Ok(())
        }
    });
    let run = Run::default();
    assert_eq!(rig.start(&run).await, Err(DAMAGED));
    assert_eq!(run.counts(), (2, 1, 1));
    assert_eq!(fs::read(rig.marker()).unwrap(), foreign);
    assert!(!rig.refused().exists());
    assert!(rig.sentinel().is_file());
}

#[tokio::test]
async fn undo_receipt_vetoes_complete_cleanup_with_or_without_the_marker() {
    for (cut, undone) in [
        (Cut::JournalComplete, false),
        (Cut::Acknowledged, false),
        (Cut::Acknowledged, true),
    ] {
        let rig = Rig::placed().await;
        {
            let _cut = observe(move |at| if at == cut { Err(STOPPED) } else { Ok(()) });
            assert_eq!(rig.start(&Run::default()).await, Err(STOPPED));
        }
        rig.set_undo_state(UndoState::Undoing(UndoDisposition::TakeBackAndReturn));
        if undone {
            rig.set_undo_state(UndoState::Undone(UndoDisposition::TakeBackAndReturn));
        }
        let saved = fs::read(rig.saved()).unwrap();
        let run = Run::default();
        assert_eq!(rig.start(&run).await, Err(DAMAGED));
        assert_eq!(run.counts(), (0, 0, 0));
        assert!(rig.journal().is_file());
        assert!(rig.progress().is_file());
        assert!(!rig.refused().exists());
        assert_eq!(fs::read(rig.saved()).unwrap(), saved);
    }
}

#[tokio::test]
async fn a_foreign_entry_in_the_journalless_leftover_is_kept() {
    let rig = Rig::placed().await;
    {
        let _cut = observe(|at| {
            if at == Cut::JournalRemoved {
                Err(STOPPED)
            } else {
                Ok(())
            }
        });
        assert_eq!(rig.start(&Run::default()).await, Err(STOPPED));
    }
    let foreign = rig.private().join("foreign");
    fs::write(&foreign, b"kept").unwrap();
    let run = Run::default();
    assert_eq!(rig.start(&run).await, Err(DAMAGED));
    assert_eq!(run.counts(), (0, 0, 0));
    assert_eq!(fs::read(foreign).unwrap(), b"kept");
    assert!(!rig.refused().exists());
}
