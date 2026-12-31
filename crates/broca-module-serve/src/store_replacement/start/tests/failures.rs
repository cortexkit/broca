use std::fs;
use std::sync::atomic::{AtomicU64, Ordering};

use cortexkit_restore::answer::{ProgressLine, PROGRESS_INTERVAL_MS};

use super::super::super::evidence::UndoDisposition;
use super::*;

#[tokio::test]
async fn last_gate_refusal_is_kept_and_reopened_start_does_not_retry() {
    let rig = Rig::placed().await;
    let run = Run {
        answers: vec![Answer::Start, Answer::Stopped],
        ..Run::default()
    };
    let refused = CheckError::Refused(codes::RUN_UNKNOWN);
    assert_eq!(rig.start(&run).await, Err(refused));
    assert_eq!(run.counts(), (2, 1, 0));
    let refusal = fs::read(rig.refused()).unwrap();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&refusal).unwrap()["code"],
        "run_unknown"
    );
    assert!(rig.marker().is_file());
    assert!(rig.sentinel().is_file());
    assert!(!rig.installed());
    assert!(!rig.previous().exists());
    let run = Run::default();
    assert_eq!(rig.start(&run).await, Err(DAMAGED));
    assert_eq!(run.counts(), (0, 0, 0));
    assert_eq!(fs::read(rig.refused()).unwrap(), refusal);
}

#[tokio::test]
async fn no_answer_at_last_gate_and_callback_error_both_resume_without_refusal() {
    for callback_error in [false, true] {
        let rig = Rig::placed().await;
        let run = Run {
            answers: if callback_error {
                vec![]
            } else {
                vec![Answer::Start, Answer::Silent]
            },
            callback_error,
            ..Run::default()
        };
        assert_eq!(rig.start(&run).await, Err(STOPPED));
        assert_eq!(run.counts(), (2, 1, usize::from(callback_error)));
        assert!(!rig.refused().exists());
        assert!(rig.marker().is_file());
        assert!(rig.sentinel().is_file());
        assert_eq!(rig.installed(), callback_error);
        let run = Run::default();
        rig.start(&run).await.unwrap();
        assert_eq!(run.counts(), (if callback_error { 1 } else { 2 }, 0, 1));
        rig.finished();
    }
}

#[tokio::test]
async fn a_missing_journal_with_a_matching_local_receipt_is_marked_refused() {
    let rig = Rig::placed().await;
    fs::remove_file(rig.journal()).unwrap();
    let run = Run::default();
    assert_eq!(rig.start(&run).await, Err(DAMAGED));
    assert_eq!(run.counts(), (0, 0, 0));
    assert!(rig.refused().is_file());
    assert!(rig.marker().is_file());
    assert!(rig.sentinel().is_file());
    assert!(!rig.installed());
}

#[tokio::test]
async fn an_undo_decision_or_uncertain_receipt_prevents_a_refusal_write() {
    for (undoing, damage_marker, damage_receipt) in [
        (true, false, false),
        (false, true, false),
        (false, false, true),
    ] {
        let rig = Rig::placed().await;
        if undoing {
            rig.set_undo_state(UndoState::Undoing(UndoDisposition::Leave));
        }
        fs::write(rig.journal(), b"torn").unwrap();
        if damage_marker {
            fs::write(rig.marker(), b"torn").unwrap();
        }
        if damage_receipt {
            fs::write(rig.saved(), b"torn").unwrap();
        }
        let saved = fs::read(rig.saved()).unwrap();
        let marker = fs::read(rig.marker()).unwrap();
        let run = Run::default();
        assert_eq!(rig.start(&run).await, Err(DAMAGED));
        assert_eq!(run.counts(), (0, 0, 0));
        assert!(!rig.refused().exists());
        assert_eq!(fs::read(rig.saved()).unwrap(), saved);
        assert_eq!(fs::read(rig.marker()).unwrap(), marker);
        assert_eq!(fs::read(rig.journal()).unwrap(), b"torn");
        assert!(rig.sentinel().is_file());
    }
}

#[tokio::test]
async fn start_progress_writes_changed_counters_at_the_injected_interval() {
    let rig = Rig::placed().await;
    let now = AtomicU64::new(0);
    let mut reports = Vec::new();
    rig.with_progress(
        &Run::default(),
        || now.fetch_add(1_000, Ordering::Relaxed),
        &mut |status| {
            let line: ProgressLine = serde_json::from_slice(&fs::read(rig.progress())?).unwrap();
            assert_eq!(line.progress, *status);
            reports.push((now.load(Ordering::Relaxed) - 1_000, status.done));
            Ok(())
        },
    )
    .await
    .unwrap();
    assert!(reports.len() > 1);
    assert_eq!(reports[0].0, 0);
    assert!(reports
        .windows(2)
        .all(|pair| { pair[1].1 > pair[0].1 && pair[1].0 - pair[0].0 == PROGRESS_INTERVAL_MS }));
    rig.finished();
}

#[tokio::test]
async fn failed_progress_write_stops_without_a_refused_marker() {
    let rig = Rig::placed().await;
    let now = AtomicU64::new(0);
    let mut hook_calls = 0;
    let run = Run::default();
    assert_eq!(
        rig.with_progress(
            &run,
            || now.fetch_add(PROGRESS_INTERVAL_MS, Ordering::Relaxed),
            &mut |_| {
                hook_calls += 1;
                fs::remove_file(rig.progress())?;
                fs::create_dir(rig.progress())
            }
        )
        .await,
        Err(STOPPED)
    );
    assert_eq!(hook_calls, 1);
    assert_eq!(run.counts(), (1, 0, 0));
    assert!(!rig.refused().exists());
    assert!(rig.sentinel().is_file());
    assert!(rig.marker().is_file());
    fs::remove_dir(rig.progress()).unwrap();
    rig.start(&Run::default()).await.unwrap();
    rig.finished();
}
