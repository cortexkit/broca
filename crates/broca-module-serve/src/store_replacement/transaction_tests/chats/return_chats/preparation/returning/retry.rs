use std::cell::Cell;
use std::path::PathBuf;

use broca_records::floor::FEATURE_FLOOR_FILENAME;
use tokio::sync::Notify;

use super::super::{
    assert_refused, prepare_return, stage, CheckError, EditedStore, PreparedReturn, StateRootLock,
    AT, STOPPED,
};
use super::*;
use crate::store_replacement::candidate::PAUSE_AFTER_PREPARE;

mod abandoned;

fn leftover(rig: &Rig) -> PathBuf {
    let path = rig
        .private()
        .join("return-work-00000000000000000000000000000000");
    fs::create_dir(&path).unwrap();
    fs::write(
        path.join("crashed"),
        b"old work is not owned by this attempt",
    )
    .unwrap();
    path
}

fn active_attempt(rig: &Rig, leftover: &Path) -> PathBuf {
    let mut paths = attempts(rig);
    assert_eq!(paths.len(), 2);
    paths.retain(|path| path != leftover);
    assert_eq!(paths.len(), 1);
    paths.pop().unwrap()
}

async fn prepare<'lock>(lock: &'lock StateRootLock, store: &EditedStore) -> PreparedReturn<'lock> {
    super::super::with_report(lock, [].into(), Ok(settled(&store.key)), Some((3, 3)))
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn prepare_return_retries_after_each_workspace_report_failure() {
    let store = EditedStore::new(Cipher::None, true).await;
    let rig = &store.rig;
    stage(&store).await;
    let old = leftover(rig);
    let lock = acquire(&rig.state).unwrap();
    let before = snapshot(&rig.base);
    for stop_at in [2, 3] {
        let mut reports = 0;
        let mut stopped_work = None;
        let result = prepare_return(
            &lock,
            AT,
            |_| ready(Ok(settled(&store.key))),
            |units| {
                reports += 1;
                if reports == 1 {
                    assert_eq!(units, 3);
                    assert_eq!(attempts(rig).as_slice(), std::slice::from_ref(&old));
                } else if reports == stop_at {
                    assert!(units > 0);
                    let work = active_attempt(rig, &old);
                    assert_eq!(work.join(USED).is_file(), stop_at == 3);
                    stopped_work = Some(work);
                    return Err(CheckError::Refused("fixture-work-failure"));
                }
                Ok(())
            },
        )
        .await;
        assert_refused(result, STOPPED);
        assert_eq!(reports, stop_at);
        let stopped_work = stopped_work.unwrap();
        assert!(!stopped_work.exists());
        assert_eq!(attempts(rig).as_slice(), std::slice::from_ref(&old));
        assert_eq!(snapshot(&rig.base), before);

        let retried = prepare(&lock, &store).await;
        assert_ne!(
            retried.working_path().unwrap().parent().unwrap(),
            stopped_work
        );
        retried.recheck().unwrap();
        drop(retried);
        assert_eq!(attempts(rig).as_slice(), std::slice::from_ref(&old));
        assert_eq!(snapshot(&rig.base), before);
    }
}

#[tokio::test]
async fn prepare_return_cancels_after_settlement_and_retries() {
    let store = EditedStore::new(Cipher::None, true).await;
    let rig = &store.rig;
    stage(&store).await;
    let old = leftover(rig);
    let lock = acquire(&rig.state).unwrap();
    let before = snapshot(&rig.base);
    let entered = Arc::new(Notify::new());
    let reports = Cell::new(0);
    let mut future = Box::pin(PAUSE_AFTER_PREPARE.scope(
        Arc::clone(&entered),
        prepare_return(
            &lock,
            AT,
            |_| ready(Ok(settled(&store.key))),
            |_| {
                reports.set(reports.get() + 1);
                assert!(reports.get() <= 2, "final report before cancellation");
                Ok(())
            },
        ),
    ));
    broca_test_support::event_timeout(
        "return settlement to reach the cancellation point",
        async {
            tokio::select! {
                _ = &mut future => panic!("preparation finished before the cancellation point"),
                _ = entered.notified() => (),
            }
        },
        || format!("{} work reports", reports.get()),
    )
    .await
    .unwrap();
    assert_eq!(reports.get(), 2);
    let work = active_attempt(rig, &old);
    assert!(work.join(USED).is_file());
    assert!(work.join(FEATURE_FLOOR_FILENAME).is_file());
    #[cfg(target_os = "linux")]
    super::super::assert_no_fixture_handles(rig, Some(&lock));
    drop(future);
    assert!(!work.exists());
    assert_eq!(attempts(rig).as_slice(), std::slice::from_ref(&old));
    assert_eq!(snapshot(&rig.base), before);

    let retried = prepare(&lock, &store).await;
    assert_ne!(retried.working_path().unwrap().parent().unwrap(), work);
    retried.recheck().unwrap();
    drop(retried);
    assert_eq!(attempts(rig), [old]);
    assert_eq!(snapshot(&rig.base), before);
}

#[tokio::test]
async fn prepare_return_owns_only_its_attempt() {
    let store = EditedStore::new(Cipher::None, true).await;
    let rig = &store.rig;
    stage(&store).await;
    let old = leftover(rig);
    let lock = acquire(&rig.state).unwrap();
    let before = snapshot(&rig.base);
    let first = prepare(&lock, &store).await;
    let second = prepare(&lock, &store).await;
    let first_path = first
        .working_path()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf();
    let second_path = second
        .working_path()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf();
    assert_ne!(first_path, second_path);
    assert_eq!(attempts(rig).len(), 3);
    let first_owner = abandoned::live_receipt(rig, &first_path);
    let second_owner = abandoned::live_receipt(rig, &second_path);
    assert!(first_owner.is_file() && second_owner.is_file());
    first.recheck().unwrap();
    second.recheck().unwrap();

    drop(first);
    assert!(!first_path.exists());
    assert!(!first_owner.exists() && second_owner.is_file());
    assert_eq!(active_attempt(rig, &old), second_path);
    second.recheck().unwrap();
    drop(second);
    assert!(!second_path.exists());
    assert!(!second_owner.exists());
    assert_eq!(attempts(rig), [old]);
    assert_eq!(snapshot(&rig.base), before);
}
