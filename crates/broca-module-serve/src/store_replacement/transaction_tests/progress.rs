use std::fs;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

use broca_session_store::keys::Cipher;
use cortexkit_restore::answer::{ProgressStatus, PROGRESS_INTERVAL_MS};
use serde_json::Value;

use super::super::candidate::KeyStatus;
use super::chats::{deployment, Chat};
use super::rig::{keys, Attempt, Rig};
use super::STOP;

#[tokio::test]
async fn progress_advances_during_a_large_file_and_reports_completed_preparation() {
    let rig = Rig::new(false);
    let size = 2 * 1024 * 1024;
    Chat::create(
        &rig.entry(),
        "progress-incoming",
        &deployment(Cipher::None),
        &[],
    )
    .await;
    fs::write(rig.entry().join("single-large-file"), vec![3; size]).unwrap();
    rig.seal();
    rig.place().await.unwrap();

    let half_interval = PROGRESS_INTERVAL_MS / 2;
    let clock = AtomicU64::new(0);
    let key_time = AtomicU64::new(u64::MAX);
    let run = Attempt {
        keys: Some(&|| {
            key_time.store(clock.load(Relaxed), Relaxed);
            Ok(keys(KeyStatus::Settled))
        }),
        ..Attempt::default()
    };
    let mut reports = Vec::new();
    rig.start_with_hook(
        &run,
        || clock.fetch_add(half_interval, Relaxed),
        &mut |progress: &ProgressStatus| {
            let persisted: Value =
                serde_json::from_slice(&fs::read(rig.progress()).unwrap()).unwrap();
            assert_eq!(persisted["progress"]["done"], progress.done);
            reports.push((clock.load(Relaxed) - half_interval, progress.done));
            Ok(())
        },
    )
    .await
    .unwrap();
    assert_eq!(run.counts(), (2, 1, 1));
    assert!(reports
        .windows(2)
        .all(|pair| pair[1].0 - pair[0].0 >= PROGRESS_INTERVAL_MS && pair[1].1 > pair[0].1));
    assert!(
        reports
            .iter()
            .filter(|(at, done)| *at < key_time.load(Relaxed) && *done < size as u64)
            .count()
            >= 3
    );
    assert!(reports
        .iter()
        .any(|(at, _)| *at == key_time.load(Relaxed)
            || *at == key_time.load(Relaxed) + half_interval));
    rig.acknowledged();
}

#[tokio::test]
async fn a_failed_progress_write_preserves_the_restore_for_retry_without_refusal() {
    let rig = Rig::new(true);
    fs::write(rig.entry().join("large"), vec![0; 320 * 1024]).unwrap();
    rig.seal();
    rig.place().await.unwrap();
    let run = Attempt::default();
    let mut reports = 0;
    let clock = AtomicU64::new(0);
    assert_eq!(
        rig.start_with_hook(
            &run,
            || clock.fetch_add(PROGRESS_INTERVAL_MS, Relaxed),
            &mut |_: &ProgressStatus| {
                reports += 1;
                assert_eq!(reports, 1);
                fs::remove_file(rig.progress()).unwrap();
                fs::create_dir(rig.progress()).unwrap();
                Ok(())
            }
        )
        .await,
        Err(STOP)
    );
    assert_eq!(reports, 1);
    assert_eq!(run.counts(), (1, 0, 0));
    rig.pending();
    assert!(!rig.previous().exists());
    fs::remove_dir(rig.progress()).unwrap();
    rig.start(&Attempt::default()).await.unwrap();
    rig.acknowledged();
}
