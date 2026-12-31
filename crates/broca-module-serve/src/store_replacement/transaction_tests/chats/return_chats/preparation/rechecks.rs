use std::cell::Cell;
use std::future::{pending, poll_fn, ready, Future};

use serde_json::{json, Value};

use super::returning::{attempts, USED};
use super::{
    acquire, assert_refused, fs, identity, prepare_return, read_staged_return, retire_service,
    settled, snapshot, stage, with_report, CheckResult, Cipher, EditedStore, PreparationKeys,
    PreparedReturn, StateRootLock, AT, DAMAGED,
};
use crate::store_replacement::evidence::return_record::{RETURN_NAME, RETURN_PREVIOUS};
use crate::store_replacement::evidence::{digest_tree, TreeKind};
use crate::store_replacement::tree::copy_tree;

async fn change_while_answering<'lock>(
    lock: &'lock StateRootLock,
    store: &EditedStore,
    change: impl FnOnce(),
) -> CheckResult<Option<PreparedReturn<'lock>>> {
    let mut calls = 0;
    let result = prepare_return(
        lock,
        AT,
        |required| {
            assert!(required.is_empty());
            calls += 1;
            change();
            ready(Ok(settled(store)))
        },
        |_| panic!("work report after the key callback changed staged evidence"),
    )
    .await;
    assert_eq!(calls, 1);
    result
}

#[tokio::test]
async fn prepare_return_rechecks_self_consistent_replacements_and_the_whole_receipt() {
    for change_files in [false, true] {
        let store = EditedStore::new(Cipher::None, true).await;
        stage(&store).await;
        retire_service(&store.rig, false);
        let lock = acquire(&store.rig.state).unwrap();
        let first = read_staged_return(&lock).unwrap().unwrap();
        let record_path = store.rig.private().join(RETURN_NAME);
        let result = change_while_answering(&lock, &store, || {
            let mut record: Value =
                serde_json::from_slice(&fs::read(&record_path).unwrap()).unwrap();
            if change_files {
                let live = store.rig.live();
                fs::write(live.join("changed-after-entry"), b"new staged bytes").unwrap();
                record["data"]["live_digest"] = json!(
                    digest_tree(&live, TreeKind::Class, |_| Ok(()))
                        .unwrap()
                        .sha256
                );
            } else {
                record["data"]["receipt"]["storage"] = json!({"receipt_only": "replacement"});
            }
            fs::write(&record_path, serde_json::to_vec(&record).unwrap()).unwrap();
            let current = read_staged_return(&lock).unwrap().unwrap();
            assert_eq!(first.binding().run, current.binding().run);
            assert_eq!(first.live().0, current.live().0);
            assert_eq!(first.original(), current.original());
            if change_files {
                assert_ne!(first.live().1, current.live().1);
            } else {
                assert_eq!(first.live(), current.live());
                assert!(first.receipt() != current.receipt());
            }
        })
        .await;
        assert_refused(result, DAMAGED);
        let changed = snapshot(&store.rig.state);
        with_report(&lock, [].into(), Ok(settled(&store)), Some((3, 3)))
            .await
            .unwrap()
            .unwrap()
            .recheck()
            .unwrap();
        assert_eq!(snapshot(&store.rig.state), changed);
    }
}

#[tokio::test]
async fn prepare_return_rechecks_byte_identical_source_directory_substitution() {
    for original in [false, true] {
        let store = EditedStore::new(Cipher::None, true).await;
        stage(&store).await;
        let lock = acquire(&store.rig.state).unwrap();
        let path = if original {
            store.rig.private().join(RETURN_PREVIOUS)
        } else {
            store.rig.live()
        };
        let saved = store.rig.base.join("saved-source");
        let id = identity(&path).unwrap();
        let before = snapshot(&store.rig.state);
        let result = change_while_answering(&lock, &store, || {
            fs::rename(&path, &saved).unwrap();
            copy_tree(&saved, &path, TreeKind::Class, &mut |_| Ok(())).unwrap();
            assert_ne!(identity(&path).unwrap(), id);
            assert!(read_staged_return(&lock).unwrap().is_some());
        })
        .await;
        assert_refused(result, DAMAGED);
        assert_eq!(snapshot(&store.rig.state), before);
    }
}

#[cfg(unix)]
#[tokio::test]
async fn prepare_return_rechecks_the_lock_path_identity() {
    let store = EditedStore::new(Cipher::None, false).await;
    stage(&store).await;
    let lock = acquire(&store.rig.state).unwrap();
    let before = snapshot(&store.rig.state);
    let path = lock.path();
    let saved = store.rig.base.join("held-lock");
    let id = identity(path).unwrap();
    let result = change_while_answering(&lock, &store, || {
        fs::rename(path, &saved).unwrap();
        fs::write(path, fs::read(&saved).unwrap()).unwrap();
        assert_ne!(identity(path).unwrap(), id);
        assert!(read_staged_return(&lock).unwrap().is_some());
    })
    .await;
    assert_refused(result, DAMAGED);
    assert_eq!(snapshot(&store.rig.state), before);
}

#[tokio::test]
async fn prepare_return_rechecks_staged_presence_after_keys() {
    let store = EditedStore::new(Cipher::None, false).await;
    stage(&store).await;
    let lock = acquire(&store.rig.state).unwrap();
    let result = change_while_answering(&lock, &store, || {
        fs::remove_dir_all(store.rig.private()).unwrap();
        fs::remove_file(store.rig.sentinel()).unwrap();
        assert!(matches!(read_staged_return(&lock), Ok(None)));
    })
    .await;
    assert_refused(result, DAMAGED);
}

#[tokio::test]
async fn prepare_return_key_cancellation_has_no_writes_and_allows_retry() {
    let store = EditedStore::new(Cipher::None, true).await;
    stage(&store).await;
    let retired = retire_service(&store.rig, true);
    let lock = acquire(&store.rig.state).unwrap();
    let before = (
        snapshot(&store.rig.state),
        snapshot(&store.rig.undo),
        snapshot(&retired),
    );
    let count = fs::read_dir(store.rig.private()).unwrap().count();
    let mut ran = false;
    let mut future = Box::pin(prepare_return(
        &lock,
        AT,
        |required| {
            assert!(required.is_empty());
            ran = true;
            pending::<std::io::Result<PreparationKeys>>()
        },
        |_| panic!("work report while waiting for keys"),
    ));
    poll_fn(|cx| {
        assert!(future.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    drop(future);
    assert!(ran);
    assert_eq!(fs::read_dir(store.rig.private()).unwrap().count(), count);
    assert_eq!(
        (
            snapshot(&store.rig.state),
            snapshot(&store.rig.undo),
            snapshot(&retired)
        ),
        before
    );
    with_report(&lock, [].into(), Ok(settled(&store)), Some((3, 3)))
        .await
        .unwrap()
        .unwrap()
        .recheck()
        .unwrap();
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Cut {
    Keys,
    Report(usize),
}

#[tokio::test]
async fn prepare_return_rechecks_sources_after_every_callback_in_both_directions() {
    for with_original in [false, true] {
        let report_count = if with_original { 3 } else { 1 };
        let cuts = std::iter::once(Cut::Keys).chain((1..=report_count).map(Cut::Report));
        for cut in cuts {
            let store = EditedStore::new(Cipher::None, with_original).await;
            let rig = &store.rig;
            stage(&store).await;
            let retired = retire_service(rig, true);
            let lock = acquire(&rig.state).unwrap();
            let staged = read_staged_return(&lock).unwrap().unwrap();
            let source = staged.original().unwrap_or_else(|| staged.live()).0;
            assert_eq!(staged.original().is_some(), with_original);
            let original_id = identity(source).unwrap();
            let source_before = snapshot(source);
            let before = (
                snapshot(&rig.state),
                snapshot(&rig.undo),
                snapshot(&retired),
            );
            let moved = rig.base.join("moved-source");
            let calls = Cell::new(0);
            let reports = Cell::new(0);
            let substitute = || {
                fs::rename(source, &moved).unwrap();
                copy_tree(&moved, source, TreeKind::Class, |_| Ok(())).unwrap();
                assert_ne!(identity(source).unwrap(), original_id);
                let current = read_staged_return(&lock).unwrap().unwrap();
                assert_eq!(staged.live(), current.live());
                assert_eq!(staged.original(), current.original());
                assert!(staged.receipt() == current.receipt());
            };
            let result = prepare_return(
                &lock,
                AT,
                |required| {
                    assert!(required.is_empty());
                    calls.set(calls.get() + 1);
                    assert!(attempts(rig).is_empty());
                    if cut == Cut::Keys {
                        substitute();
                    }
                    ready(Ok(settled(&store)))
                },
                |units| {
                    let report = reports.get() + 1;
                    reports.set(report);
                    if report == 1 {
                        assert_eq!(units, 3);
                        assert!(attempts(rig).is_empty());
                    } else {
                        assert!(units > 0);
                        let paths = attempts(rig);
                        assert_eq!(paths.len(), 1);
                        assert_eq!(paths[0].join(USED).is_file(), report == 3);
                    }
                    match cut {
                        Cut::Report(n) if n == report => substitute(),
                        Cut::Report(n) if report < n => (),
                        _ => panic!("report {report} ran after {cut:?} changed a source"),
                    }
                    Ok(())
                },
            )
            .await;
            assert_refused(result, DAMAGED);
            assert_eq!(calls.get(), 1);
            assert_eq!(
                reports.get(),
                match cut {
                    Cut::Keys => 0,
                    Cut::Report(n) => n,
                }
            );
            assert!(attempts(rig).is_empty());
            assert_eq!(identity(&moved).unwrap(), original_id);
            assert_eq!(snapshot(&moved), source_before);
            assert_eq!(
                (
                    snapshot(&rig.state),
                    snapshot(&rig.undo),
                    snapshot(&retired)
                ),
                before
            );

            let retried = with_report(
                &lock,
                [].into(),
                Ok(settled(&store)),
                Some((3, report_count)),
            )
            .await
            .unwrap()
            .unwrap();
            retried.recheck().unwrap();
            drop(retried);
            assert!(attempts(rig).is_empty());
            assert_eq!(
                (
                    snapshot(&rig.state),
                    snapshot(&rig.undo),
                    snapshot(&retired)
                ),
                before
            );
        }
    }
}
