use super::{tests::*, *};
use crate::store_head::folder_claim::{
    closed_slot,
    retirement::{test_hooks::before_next_write, RetirementError, RetirementGuard, Write},
};
use broca_test_support::{wait_for, EVENT_HANG_GUARD};
use rusqlite::{Connection, OpenFlags};
use std::sync::{atomic::AtomicBool, mpsc};
use tokio::sync::oneshot;

struct Unclaimed {
    path: PathBuf,
    identity: FolderIdentity,
    kernel: Kernel,
}

impl From<Rig> for Unclaimed {
    fn from(rig: Rig) -> Self {
        Self {
            path: rig.path,
            identity: rig.identity,
            kernel: rig.kernel,
        }
    }
}

impl Unclaimed {
    fn retire(&self) -> Result<RetirementGuard<'_>, RetirementError> {
        RetirementGuard::retire(
            Some(&self.kernel.store),
            &self.path,
            &self.identity.bind,
            false,
        )
    }

    fn slot(&self) -> Option<(u64, Option<bool>)> {
        closed_slot(self.path.as_os_str(), &self.identity.bind)
    }

    fn read(&self) -> FolderRead {
        self.kernel
            .store
            .read_folder_observation(&self.identity)
            .unwrap()
    }

    fn assert_retired(&self) {
        let FolderRead::Present(row) = self.read() else {
            panic!("expected a retired row");
        };
        assert_eq!(row.value.history, StoredHistory::Had);
        assert_eq!(row.value.minimum_epoch, 7);
        assert!(row.value.stamp.is_none());
    }

    fn writer(&self) -> Connection {
        broca_store::open_sqlite_writer(&self.path, OpenFlags::SQLITE_OPEN_READ_WRITE).unwrap()
    }
}

async fn seeded() -> (Unclaimed, PathBuf) {
    let rig = Rig::new().await;
    let folder = rig.dir("folder");
    rig.record_path(7, &folder).await;
    (rig.into(), folder)
}

#[tokio::test]
async fn absent_row_ticket_excludes_retirement_until_the_shared_claim_is_free() {
    let rig = Rig::new().await;
    let ticket = rig.begin().await;
    assert!(ticket.row.is_none());
    let rig = Unclaimed::from(rig);
    assert!(matches!(rig.retire(), Err(RetirementError::Temporary)));

    let standalone = RetirementGuard::retire(None, &rig.path, &rig.identity.bind, false).unwrap();
    standalone.invalidate();
    assert!(matches!(rig.retire(), Err(RetirementError::Temporary)));
    drop(ticket);

    let guard = rig.retire().unwrap();
    assert!(matches!(
        rig.kernel.claim(rig.identity.clone()).await,
        Err(Refusal::Retry)
    ));
    let alias = Kernel {
        write_floor: None,
        store_path: rig
            .path
            .parent()
            .unwrap()
            .join("./run-index.db")
            .into_os_string(),
        ..rig.kernel.clone()
    };
    assert!(alias.claim(rig.identity.clone()).await.is_ok());
    guard.invalidate();
    assert!(matches!(
        rig.kernel.claim(rig.identity.clone()).await,
        Err(Refusal::Retry)
    ));
    drop(guard);
    assert_eq!(rig.slot(), None);
    assert!(rig.kernel.claim(rig.identity.clone()).await.is_ok());
}

#[tokio::test]
async fn standalone_guard_does_not_claim_or_modify_a_present_row() {
    let (rig, _) = seeded().await;
    let before = rig.read();
    let standalone = RetirementGuard::retire(None, &rig.path, &rig.identity.bind, false).unwrap();
    assert!(rig.kernel.claim(rig.identity.clone()).await.is_ok());
    standalone.invalidate();
    assert_eq!(rig.read(), before);
    assert_eq!(rig.slot(), None);
}

fn fail_update(writer: &Connection) {
    writer
        .execute_batch(
            "CREATE TRIGGER fail_update BEFORE UPDATE ON session_folder_observations
         BEGIN SELECT RAISE(ABORT, 'synthetic rejected update'); END;",
        )
        .unwrap();
}

fn fail_delete(writer: &Connection) {
    writer
        .execute_batch(
            "CREATE TRIGGER fail_delete BEFORE DELETE ON session_folder_observations
         BEGIN SELECT RAISE(ABORT, 'synthetic rejected delete'); END;",
        )
        .unwrap();
}

fn replace_harness(writer: &Connection, value: &str) {
    writer
        .execute(
            "UPDATE session_folder_observations SET harness = ?1",
            [value],
        )
        .unwrap();
}

#[tokio::test]
async fn refusal_and_failed_operation_handoff_only_pending_failures() {
    for refuse_with_generation_only in [false, true] {
        let (rig, folder) = seeded().await;
        let writer = rig.writer();
        let before = rig.read();

        replace_harness(&writer, "other-harness");
        for _ in 0..2 {
            assert!(matches!(rig.retire(), Err(RetirementError::Lasting)));
            assert_eq!(rig.slot(), None);
        }
        replace_harness(&writer, &rig.identity.bind.harness);
        assert_eq!(rig.read(), before);
        drop(rig.retire().unwrap());
        assert_eq!(rig.slot(), None, "clean failed operations leave no slot");
        rig.assert_retired();

        let before = rig.read();
        fail_update(&writer);
        assert!(matches!(rig.retire(), Err(RetirementError::Storage)));
        assert_eq!(rig.read(), before);
        assert_eq!(rig.slot(), Some((1, Some(false))));
        writer.execute_batch("DROP TRIGGER fail_update").unwrap();

        replace_harness(&writer, "other-harness");
        for _ in 0..2 {
            assert!(matches!(rig.retire(), Err(RetirementError::Lasting)));
            assert_eq!(rig.slot(), Some((1, Some(false))));
        }
        replace_harness(&writer, &rig.identity.bind.harness);
        drop(rig.retire().unwrap());
        assert_eq!(rig.slot(), Some((1, Some(false))));
        rig.assert_retired();

        rig.retire().unwrap().invalidate();
        assert_eq!(rig.read(), FolderRead::Absent);
        assert_eq!(rig.slot(), Some((1, None)));
        rig.retire().unwrap().invalidate();
        assert_eq!(
            rig.slot(),
            Some((1, None)),
            "applied invalidation on absence keeps the generation"
        );

        if refuse_with_generation_only {
            // Seed damage out of band so the observation writer does not settle the generation.
            assert!(matches!(
                rig.kernel
                    .store
                    .compare_replace_folder_observation(
                        &rig.identity,
                        None,
                        FolderUpdate {
                            minimum_epoch: 7,
                            heard_folder: true,
                            stamp: Some(FolderStamp {
                                epoch: 7,
                                head: false,
                                workdir: Some(folder),
                                usable: true
                            }),
                        }
                    )
                    .unwrap(),
                FolderWrite::Applied(_)
            ));
            replace_harness(&writer, "other-harness");
            assert!(matches!(rig.retire(), Err(RetirementError::Lasting)));
            assert_eq!(rig.slot(), None, "a refusal drops a generation-only slot");
        } else {
            drop(rig.retire().unwrap());
            assert_eq!(
                rig.slot(),
                None,
                "a failed operation drops a generation-only slot"
            );
        }
    }
}

#[tokio::test]
async fn invalidation_storage_failure_advances_the_pending_generation_once() {
    let (rig, _) = seeded().await;
    let writer = rig.writer();
    fail_update(&writer);
    assert!(matches!(rig.retire(), Err(RetirementError::Storage)));
    assert_eq!(rig.slot(), Some((1, Some(false))));
    writer.execute_batch("DROP TRIGGER fail_update").unwrap();

    fail_delete(&writer);
    rig.retire().unwrap().invalidate();
    rig.assert_retired();
    assert_eq!(rig.slot(), Some((2, Some(false))));
    writer.execute_batch("DROP TRIGGER fail_delete").unwrap();

    rig.retire().unwrap().invalidate();
    assert_eq!(rig.read(), FolderRead::Absent);
    assert_eq!(rig.slot(), Some((2, None)));
}

#[tokio::test]
async fn panics_before_sql_do_not_poison_the_bind_or_the_store_on_current_thread() {
    for phase in [Write::Retire, Write::Invalidate] {
        let (rig, _) = seeded().await;
        let before = rig.read();
        let caller = std::thread::current().id();
        let (on_thread, observed) = mpsc::channel();
        before_next_write(phase, move || {
            on_thread.send(std::thread::current().id()).unwrap();
            panic!("synthetic panic before SQLite");
        });
        let mut operation_steps = Vec::new();
        let result = rig.retire().map(|guard| {
            operation_steps.push("head changed");
            guard.invalidate();
            operation_steps.push("normal cleanup");
        });
        assert_eq!(observed.try_recv(), Ok(caller));
        if phase == Write::Retire {
            assert_eq!(result, Err(RetirementError::Storage));
            assert!(operation_steps.is_empty());
            assert_eq!(rig.read(), before);
        } else {
            assert_eq!(result, Ok(()));
            assert_eq!(operation_steps, ["head changed", "normal cleanup"]);
            rig.assert_retired();
        }
        assert_eq!(rig.slot(), Some((1, Some(false))));
        rig.retire().unwrap().invalidate();
        assert_eq!(rig.read(), FolderRead::Absent);
        assert_eq!(rig.slot(), Some((1, None)));
    }
}

struct Barrier {
    arrived: oneshot::Receiver<()>,
    resume: mpsc::Sender<()>,
}

fn barrier() -> (Barrier, impl FnOnce()) {
    let (arrive, arrived) = oneshot::channel();
    let (resume, waiter) = mpsc::channel();
    (Barrier { arrived, resume }, move || {
        arrive.send(()).unwrap();
        waiter.recv_timeout(EVENT_HANG_GUARD).unwrap();
    })
}

#[test]
fn dropped_observation_waiter_does_not_free_the_claim_until_its_writer_finishes() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let mut rig = Rig::new().await;
        let folder = rig.dir("folder");
        let ticket = rig.begin().await;
        let (Barrier { arrived, resume }, pause) = barrier();
        let pause = std::sync::Mutex::new(Some(pause));
        rig.kernel.write_hook = Some(Arc::new(move |point| {
            if point == Point::Compare {
                if let Some(pause) = pause.lock().unwrap().take() {
                    pause();
                }
            }
            Ok(())
        }));
        let rig = Unclaimed::from(rig);
        let kernel = rig.kernel.clone();
        let writer = tokio::spawn(async move {
            kernel
                .finish(ticket, live(7, Some(&folder)), Start::Existing)
                .await
        });
        wait_for("observation writer", arrived, || {
            "compare not reached".into()
        })
        .await
        .unwrap();
        writer.abort();
        assert!(writer.await.unwrap_err().is_cancelled());
        assert!(matches!(rig.retire(), Err(RetirementError::Temporary)));
        resume.send(()).unwrap();
        // The only blocking thread cannot start this job until the observation writer drops its claim.
        wait_for("observation writer release", spawn_blocking(|| {}), || {
            "writer still in flight".into()
        })
        .await
        .unwrap();

        let guard = rig.retire().unwrap();
        rig.assert_retired();
        guard.invalidate();
        drop(guard);
        assert_eq!(rig.slot(), None);
        assert_eq!(rig.read(), FolderRead::Absent);
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn abort_during_each_lifetime_write_keeps_the_claim_and_leaves_the_worker_available() {
    for phase in [Write::Retire, Write::Invalidate] {
        let (rig, folder) = seeded().await;
        let rig = Arc::new(rig);
        let head_changed = Arc::new(AtomicBool::new(false));
        let (outside, pause_outside) = barrier();
        let (inside, pause_inside) = barrier();

        let protected = tokio::spawn({
            let rig = rig.clone();
            let head_changed = head_changed.clone();
            async move {
                let db = rig.path.clone();
                before_next_write(phase, move || {
                    pause_outside();
                    // This second connection holds the same SQLite write lock; the guard's
                    // own transaction is not paused. Unrelated claims need no SQLite access.
                    let mut connection = Connection::open(db).unwrap();
                    let transaction = connection
                        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                        .unwrap();
                    pause_inside();
                    transaction.rollback().unwrap();
                });
                let guard = rig.retire().unwrap();
                head_changed.store(true, Ordering::Release);
                guard.invalidate();
            }
        });
        wait_for("lifetime write before SQL", outside.arrived, || {
            "section not entered".into()
        })
        .await
        .unwrap();
        assert_eq!(
            head_changed.load(Ordering::Acquire),
            phase == Write::Invalidate
        );
        protected.abort();

        let mut unrelated = rig.identity.clone();
        unrelated.bind.session = "other-session".into();
        let progress = tokio::spawn({
            let rig = rig.clone();
            let unrelated = unrelated.clone();
            async move {
                assert!(matches!(rig.retire(), Err(RetirementError::Temporary)));
                // This shares the guard's store connection, which is not yet locked for its write.
                let other = RetirementGuard::retire(
                    Some(&rig.kernel.store),
                    &rig.path,
                    &unrelated.bind,
                    false,
                )
                .unwrap();
                other.invalidate();
            }
        });
        wait_for(
            "unrelated storage outside the connection lock",
            progress,
            || "worker still blocked".into(),
        )
        .await
        .unwrap();
        outside.resume.send(()).unwrap();

        wait_for("held SQLite write lock", inside.arrived, || {
            "transaction not entered".into()
        })
        .await
        .unwrap();
        let progress = tokio::spawn({
            let rig = rig.clone();
            async move {
                assert!(rig.kernel.claim(unrelated).await.is_ok());
                assert!(matches!(
                    rig.kernel.claim(rig.identity.clone()).await,
                    Err(Refusal::Retry)
                ));
            }
        });
        wait_for(
            "unrelated claim while the index is locked",
            progress,
            || "claim still blocked".into(),
        )
        .await
        .unwrap();
        inside.resume.send(()).unwrap();

        let completion = wait_for("protected task completion", protected, || {
            "section still blocked".into()
        })
        .await;
        assert!(completion.is_ok() || completion.unwrap_err().is_cancelled());
        assert!(head_changed.load(Ordering::Acquire));
        assert_eq!(rig.read(), FolderRead::Absent);
        assert_eq!(rig.slot(), None);

        let fresh = Rig::open(rig.path.clone(), rig.identity.clone()).await;
        fresh.record_path(8, &folder).await;
        let fresh = fresh.reopen().await;
        assert_eq!(fresh.offline().await, Ok(Selected::Path(folder)));
    }
}
