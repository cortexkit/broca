//! The marker that a running process leaves in the trust state, the verification that a start
//! requires after finding one, and the clean shutdown that clears it.

use super::super::super::tests as observations;
use super::*;

use broca_module::registry::{ActorHandle, LineageKey, LineageOpener, OpenError, RegistryHandle};
use broca_module::store_open::StoreSlot;

struct NeverOpen;

#[async_trait::async_trait]
impl LineageOpener for NeverOpen {
    fn store_slot(&self) -> &Arc<StoreSlot> {
        static SLOT: OnceLock<Arc<StoreSlot>> = OnceLock::new();
        SLOT.get_or_init(|| {
            Arc::new(StoreSlot::awaiting_key(
                Path::new("/nonexistent-broca-test-store"),
                1,
            ))
        })
    }

    async fn open(
        &self,
        _: &LineageKey,
        _: u64,
        _: RegistryHandle,
    ) -> Result<ActorHandle, OpenError> {
        panic!("these tests open no session")
    }
}

/// Start as the serving process does: the marker is still to be written.
fn starting(
    disk: DiskStore,
    clock: &Clock,
    source: impl Observe + 'static,
) -> Arc<CatalogTrustReader> {
    let loaded = disk.load();
    let hold = clock.hold.clone();
    let clock = clock.clone();
    let mut reader = CatalogTrustReader::new(Arc::new(disk), loaded, move || clock.now());
    reader.install_source(source);
    Arc::get_mut(&mut reader)
        .expect("a new reader is not shared yet")
        .clock_hold = hold;
    reader
}

/// Start on the saved state, check once and stop cleanly.
async fn boot(
    root: &Path,
    observation: TrustObservation,
    saved_list: Option<Option<&'static str>>,
) -> TrustDecision {
    let r = starting(DiskStore::new(root.to_owned()), &Clock::new(), move |_| {
        ready(observation.clone())
    });
    r.follow_saved_list(move || saved_list.map(|id| id.map(str::to_owned)));
    let decision = r.check().await.decision;
    stop(r).await;
    decision
}

/// Work with a Model Catalog that serves no trust, and stop cleanly with that confirmed.
async fn confirm_legacy(root: &Path) {
    assert_eq!(
        boot(root, TrustObservation::Legacy, Some(None)).await,
        TrustDecision::Legacy
    );
    let saved = on_disk(root);
    assert!(saved.legacy_confirmed && !saved.process_open && !saved.verification_required);
}

/// Confirm legacy use, then end a second process without a shutdown.
async fn confirm_legacy_and_crash(root: &Path) {
    confirm_legacy(root).await;
    let r = starting(DiskStore::new(root.to_owned()), &Clock::new(), |_| {
        ready(TrustObservation::Legacy)
    });
    assert_eq!(r.check().await.decision, TrustDecision::Legacy);
    drop(r);
    assert!(on_disk(root).process_open);
}

async fn at_least(count: &AtomicUsize, wanted: usize) {
    wait_until("failed trust writes", || {
        ready(match count.load(Ordering::Relaxed) {
            seen if seen >= wanted => Ok(()),
            seen => Err(format!("{seen} of {wanted}")),
        })
    })
    .await;
}

/// Let a shutdown that is waiting run out of time.
async fn time_out(closing: impl Future<Output = bool>) -> bool {
    let mut closing = std::pin::pin!(closing);
    assert!(poll!(closing.as_mut()).is_pending());
    tokio::time::pause();
    tokio::time::advance(SAVE_BUDGET).await;
    let closed = closing.await;
    tokio::time::resume();
    closed
}

#[tokio::test]
async fn no_source_is_read_and_nothing_decided_until_the_marker_is_durable() {
    for fails_at_sync in [false, true] {
        let disk_root = root(&format!("trust-marker-first-{fails_at_sync}"));
        let clock = Clock::new();
        let fail = Arc::new(AtomicBool::new(true));
        let failed = Arc::new(AtomicUsize::new(0));
        let hook = Box::new({
            let (fail, failed) = (fail.clone(), failed.clone());
            move |save: &SavedTrust| {
                assert!(save.process_open);
                if fail.load(Ordering::Relaxed) {
                    failed.fetch_add(1, Ordering::Relaxed);
                    return Err(io::Error::other("injected marker failure"));
                }
                Ok(())
            }
        });
        let mut disk = DiskStore::new(disk_root.clone());
        if fails_at_sync {
            disk.before_dir_sync = hook;
        } else {
            disk.before_publish = hook;
        }
        let reads = Arc::new(AtomicUsize::new(0));
        let r = starting(disk, &clock, {
            let (reads, disk_root) = (reads.clone(), disk_root.clone());
            move |_| {
                assert!(on_disk(&disk_root).process_open);
                reads.fetch_add(1, Ordering::Relaxed);
                ready(TrustObservation::Legacy)
            }
        });

        let mut check = Box::pin(r.check());
        assert!(poll!(check.as_mut()).is_pending());
        at_least(&failed, 2).await;
        assert!(poll!(check.as_mut()).is_pending());
        clock.advance(3_000);
        r.changed.send_replace(());
        let refused = check.await;
        assert_eq!(refused.decision, TrustDecision::Unreadable);
        assert!(!r.is_current(&refused));
        assert_eq!(reads.load(Ordering::Relaxed), 0, "trust was read too early");

        fail.store(false, Ordering::Relaxed);
        let permitted = r.check().await;
        assert_eq!(permitted.decision, TrustDecision::Legacy);
        assert!(r.is_current(&permitted));
        assert_eq!(reads.load(Ordering::Relaxed), 1);
    }
}

#[tokio::test]
async fn a_replaced_saved_list_reads_nothing_before_the_open_marker_is_durable() {
    let disk_root = root("trust-list-replaced-marker-held");
    confirm_legacy_and_crash(&disk_root).await;

    let (stall_marker, marker_staged, release_marker) = stall();
    let hold_marker = Arc::new(AtomicBool::new(true));
    let mut disk = DiskStore::new(disk_root.clone());
    disk.before_publish = Box::new({
        let hold_marker = hold_marker.clone();
        move |_| {
            if hold_marker.load(Ordering::SeqCst) {
                stall_marker()?;
            }
            Ok(())
        }
    });
    let reads = Arc::new(AtomicUsize::new(0));
    let clock = Clock::new();
    let r = starting(disk, &clock, {
        let reads = reads.clone();
        move |_| {
            reads.fetch_add(1, Ordering::SeqCst);
            ready(TrustObservation::Record(record(
                CatalogTrustState::Verified,
                ID_A,
            )))
        }
    });
    r.follow_saved_list(|| Some(Some(ID_A.to_owned())));
    wait_for(
        "the process-open write to stall",
        marker_staged.notified(),
        String::new,
    )
    .await;

    {
        let state = r.state.lock().unwrap();
        assert!(state.saved.verification_required);
        assert!(state
            .open_revision
            .is_some_and(|open| open > r.writer.durable_revision()));
    }
    let generation = r.state.lock().unwrap().generation;

    // A replaced saved list asks for a read directly, without `check_by`'s wait for the marker.
    r.saved_list_replaced();
    assert_eq!(
        r.state.lock().unwrap().generation,
        generation,
        "a read began"
    );
    assert!(r.state.lock().unwrap().flight.is_none());
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
    assert_eq!(
        reads.load(Ordering::SeqCst),
        0,
        "trust was read before the marker was durable"
    );

    // Once the marker is durable the same call does read and lifts the requirement.
    hold_marker.store(false, Ordering::SeqCst);
    release_marker.send(()).unwrap();
    saved(&r).await;
    r.saved_list_replaced();
    at_least(&reads, 1).await;
    wait_until("the requirement to be met on disk", || {
        ready(if on_disk(&disk_root).verification_required {
            Err("still required".to_owned())
        } else {
            Ok(())
        })
    })
    .await;
    stop(r).await;
}

#[tokio::test]
async fn a_crash_blocks_legacy_use_over_clean_restarts_until_a_verified_list_is_saved() {
    let disk_root = root("trust-crash-requirement");
    confirm_legacy_and_crash(&disk_root).await;
    for _ in 0..2 {
        for observation in [TrustObservation::Legacy, TrustObservation::NoAnswer] {
            assert_eq!(
                boot(&disk_root, observation, Some(None)).await,
                TrustDecision::Unreadable
            );
            let saved = on_disk(&disk_root);
            assert!(saved.verification_required && !saved.process_open);
        }
    }

    let clock = Clock::new();
    let b = record(CatalogTrustState::Verified, ID_B);
    let r = starting(DiskStore::new(disk_root.clone()), &clock, {
        let b = b.clone();
        move |_| ready(TrustObservation::Record(b.clone()))
    });
    r.follow_saved_list(|| Some(Some(ID_B.into())));
    assert_eq!(r.check().await.decision, TrustDecision::Verified(b));
    saved(&r).await;
    let recovered = on_disk(&disk_root);
    assert!(!recovered.verification_required);
    assert!(recovered.process_open, "this process is still running");

    // The same process crashes after all.
    drop(r);
    assert_eq!(
        boot(&disk_root, TrustObservation::Legacy, Some(None)).await,
        TrustDecision::Unreadable
    );
}

#[tokio::test]
async fn a_remembered_withdrawal_and_the_requirement_end_separately() {
    let disk_root = root("trust-requirement-and-withdrawal");
    let r = fixed(&disk_root, &Clock::new(), TrustObservation::NoAnswer);
    assert!(!r.list_withdrawn());
    r.note_withdrawal();
    assert!(r.list_withdrawn());
    saved(&r).await;
    drop(r);
    // The health answer reads this before anything was asked after the restart.
    let restarted = fixed(&disk_root, &Clock::new(), TrustObservation::NoAnswer);
    assert!(restarted.list_withdrawn());
    drop(restarted);
    assert_eq!(
        boot(&disk_root, TrustObservation::Legacy, Some(None)).await,
        TrustDecision::Withdrawn
    );

    // The record is verified, but the saved list is not the one it verifies.
    let b = CatalogTrust {
        since_ms: 1,
        ..record(CatalogTrustState::Verified, ID_B)
    };
    for saved_list in [None, Some(None), Some(Some(ID_A))] {
        assert_eq!(
            boot(&disk_root, TrustObservation::Record(b.clone()), saved_list).await,
            TrustDecision::Verified(b.clone())
        );
        let saved = on_disk(&disk_root);
        assert!(!saved.remembered_withdrawal && saved.verification_required);
        assert_eq!(
            boot(&disk_root, TrustObservation::Legacy, saved_list).await,
            TrustDecision::Unreadable
        );
    }
}

#[tokio::test]
async fn a_list_saved_after_the_record_expired_is_judged_by_a_new_read() {
    let disk_root = root("trust-requirement-late-list");
    confirm_legacy_and_crash(&disk_root).await;
    let clock = Clock::new();
    let (r, next) = scripted(
        DiskStore::new(disk_root.clone()),
        &clock,
        TrustObservation::Record(record(CatalogTrustState::Verified, ID_B)),
    );
    let list = Arc::new(Mutex::new(None));
    r.follow_saved_list({
        let list = list.clone();
        move || list.lock().unwrap().clone()
    });
    r.check().await;
    saved(&r).await;
    assert!(on_disk(&disk_root).verification_required);

    *list.lock().unwrap() = Some(Some(ID_B.to_owned()));
    *next.lock().unwrap() = TrustObservation::Legacy;
    clock.advance(1_000);
    r.saved_list_replaced();
    assert_eq!(r.check().await.decision, TrustDecision::Unreadable);
    assert!(r.state.lock().unwrap().saved.verification_required);

    *next.lock().unwrap() = TrustObservation::Record(record(CatalogTrustState::Verified, ID_B));
    clock.advance(1_000);
    r.saved_list_replaced();
    wait_until("the requirement to be met on disk", || {
        ready(if on_disk(&disk_root).verification_required {
            Err("still required".to_owned())
        } else {
            Ok(())
        })
    })
    .await;
}

#[tokio::test]
async fn a_clean_shutdown_clears_the_marker_while_an_abandoned_file_call_is_stuck() {
    let disk_root = root("trust-clean-stop-stuck-file");
    let (stuck, entered, release) = stall();
    let source = observations::source(
        Some("injected-file".into()),
        move |_| {
            stuck()?;
            Err(io::Error::other("the abandoned call ended"))
        },
        |_| ready(Some(observations::legacy_status())),
    );
    let file_slot = source.file_slot.clone();
    {
        // An earlier check started this call and gave up on it. Its 100 ms are not waited out
        // here, because a busy computer could use them up before the call even begins.
        let mut abandoned = Box::pin(source.read_file(Instant::now() + EVENT_HANG_GUARD));
        assert!(poll!(abandoned.as_mut()).is_pending());
        wait_for("the file call to start", entered.notified(), String::new).await;
    }
    let disk = DiskStore::new(disk_root.clone());
    let loaded = disk.load();
    let r = CatalogTrustReader::new(Arc::new(disk), loaded, Instant::now);
    r.install_source(source);
    assert_eq!(r.check().await.decision, TrustDecision::Legacy);

    let registry = LineageRegistry::new(Arc::new(NeverOpen));
    assert!(!r.close_after(&registry).await, "admission is still open");
    assert!(on_disk(&disk_root).process_open);
    assert!(registry.stop_and_seal().await);
    assert!(r.close_after(&registry).await);
    assert!(!on_disk(&disk_root).process_open);
    assert_eq!(file_slot.available_permits(), 0, "the call is still stuck");
    drop(release);

    for (observation, expected) in [
        (TrustObservation::Legacy, TrustDecision::Legacy),
        (TrustObservation::NoAnswer, TrustDecision::SavedLegacy),
    ] {
        assert_eq!(boot(&disk_root, observation, Some(None)).await, expected);
    }
}

/// Whether a shutdown has already handed over a cleared marker. The file alone cannot show that
/// it came too early, because the write that clears the marker may still be running.
fn asked_to_clear(reader: &CatalogTrustReader) -> bool {
    reader
        .writer
        .requested()
        .is_some_and(|save| !save.process_open)
}

async fn no_write_running(reader: &CatalogTrustReader) {
    let mut running = reader.writer.running();
    wait_for(
        "trust writes to end",
        running.wait_for(|running| *running == 0),
        String::new,
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn the_marker_outlasts_a_running_trust_read() {
    let disk_root = root("trust-stop-waits-for-read");
    let (entered, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    // The read must end within a second of its start by this clock. Starting ahead of real time
    // keeps a busy computer from using that second up.
    let clock = Clock::new();
    clock.advance(EVENT_HANG_GUARD.as_millis() as u64);
    let r = starting(DiskStore::new(disk_root.clone()), &clock, {
        let (entered, release) = (entered.clone(), release.clone());
        move |_| {
            let (entered, release) = (entered.clone(), release.clone());
            async move {
                entered.notify_one();
                release.notified().await;
                TrustObservation::Record(record(CatalogTrustState::Withdrawn, ID_A))
            }
        }
    });
    let check = tokio::spawn({
        let r = r.clone();
        async move { r.check().await.decision }
    });
    wait_for("the trust read to start", entered.notified(), String::new).await;
    saved(&r).await;
    no_write_running(&r).await;

    let mut closing = Box::pin(r.close());
    assert!(poll!(closing.as_mut()).is_pending());
    assert!(!asked_to_clear(&r), "the trust read is still running");
    assert_eq!(check.await.unwrap(), TrustDecision::Unreadable);

    release.notify_one();
    assert!(closing.await);
    let saved = on_disk(&disk_root);
    assert!(saved.remembered_withdrawal && !saved.process_open);
}

#[tokio::test]
async fn the_marker_outlasts_work_that_may_learn_of_a_withdrawal() {
    let disk_root = root("trust-stop-waits-for-work");
    let r = starting(DiskStore::new(disk_root.clone()), &Clock::new(), |_| {
        ready(TrustObservation::Legacy)
    });
    saved(&r).await;
    no_write_running(&r).await;
    let mut work = Box::pin(r.while_open(std::future::pending::<()>()));
    assert!(poll!(work.as_mut()).is_pending());

    let mut closing = Box::pin(r.close());
    assert!(poll!(closing.as_mut()).is_pending());
    assert!(!asked_to_clear(&r), "the work has not ended");

    assert_eq!(work.await, None);
    assert!(closing.await);
    assert!(!on_disk(&disk_root).process_open);
    assert_eq!(r.while_open(ready(())).await, None);
}

/// Between two attempts to save a withdrawal no write is running, so only the unsaved state
/// itself holds the marker. The failure comes after the file is in place: clearing the marker
/// then would show in the file although the withdrawal was never durable.
#[tokio::test]
async fn the_marker_outlasts_an_unsaved_withdrawal_between_two_attempts() {
    let disk_root = root("trust-stop-waits-for-retry");
    let mut disk = DiskStore::new(disk_root.clone());
    let fail = Arc::new(AtomicBool::new(true));
    let failed = Arc::new(AtomicUsize::new(0));
    disk.before_dir_sync = Box::new({
        let (fail, failed) = (fail.clone(), failed.clone());
        move |save| {
            if save.remembered_withdrawal && fail.load(Ordering::Relaxed) {
                failed.fetch_add(1, Ordering::Relaxed);
                return Err(io::Error::other("injected withdrawal sync failure"));
            }
            Ok(())
        }
    });
    let r = starting(disk, &Clock::new(), |_| ready(TrustObservation::Legacy));
    r.note_withdrawal();
    at_least(&failed, 1).await;
    no_write_running(&r).await;

    let mut closing = Box::pin(r.close());
    assert!(poll!(closing.as_mut()).is_pending());
    assert!(!asked_to_clear(&r), "the withdrawal is not durable");

    fail.store(false, Ordering::Relaxed);
    assert!(closing.await);
    let saved = on_disk(&disk_root);
    assert!(saved.remembered_withdrawal && !saved.process_open);
}

#[tokio::test]
async fn a_result_taken_before_the_shutdown_is_not_current_once_it_has_begun() {
    let disk_root = root("trust-stop-ends-permission");
    let r = starting(DiskStore::new(disk_root), &Clock::new(), |_| {
        ready(TrustObservation::Legacy)
    });
    let permitted = r.check().await;
    assert_eq!(permitted.decision, TrustDecision::Legacy);
    assert!(r.is_current(&permitted));

    let mut closing = Box::pin(r.close());
    assert!(poll!(closing.as_mut()).is_pending());
    assert!(!r.is_current(&permitted));
    assert!(closing.await);
    assert!(!r.is_current(&permitted));
}

#[tokio::test]
async fn the_marker_outlasts_unsaved_and_overtaken_writes() {
    let disk_root = root("trust-stop-waits-for-writes");
    let mut disk = DiskStore::new(disk_root.clone());
    let (stall_pending, pending_staged, release_pending) = stall();
    let (stall_refusal, refusal_staged, release_refusal) = stall();
    disk.before_publish = Box::new(move |save| match &save.last_trust {
        LastTrust::Record(_) => stall_pending(),
        LastTrust::WithdrawalRefusal if save.process_open => stall_refusal(),
        _ => Ok(()),
    });
    let r = reader(disk, &Clock::new(), |_| {
        ready(TrustObservation::Record(record(
            CatalogTrustState::FirstReleasePending,
            ID_A,
        )))
    });
    assert_eq!(r.check().await.decision, TrustDecision::Pending);
    wait_for("pending to stage", pending_staged.notified(), String::new).await;
    r.note_withdrawal();
    wait_for("refusal to stage", refusal_staged.notified(), String::new).await;

    let mut closing = Box::pin(r.close());
    assert!(poll!(closing.as_mut()).is_pending());
    assert!(!held_on_disk(&disk_root));
    assert!(!asked_to_clear(&r));
    release_refusal.send(()).unwrap();
    saved(&r).await;
    // Everything observed is durable now. The older write of the pending record still runs.
    assert!(poll!(closing.as_mut()).is_pending());
    assert!(!asked_to_clear(&r), "an overtaken write is still running");
    let saved = on_disk(&disk_root);
    assert!(saved.remembered_withdrawal && saved.process_open);

    release_pending.send(()).unwrap();
    assert!(closing.await);
    let saved = on_disk(&disk_root);
    assert!(saved.remembered_withdrawal && !saved.process_open);
}

#[tokio::test]
async fn a_withdrawal_that_cannot_be_saved_leaves_the_marker_set() {
    let disk_root = root("trust-stop-unsaved-withdrawal");
    confirm_legacy(&disk_root).await;
    let mut disk = DiskStore::new(disk_root.clone());
    let failed = Arc::new(AtomicUsize::new(0));
    disk.before_publish = Box::new({
        let failed = failed.clone();
        move |save| {
            if save.remembered_withdrawal {
                failed.fetch_add(1, Ordering::Relaxed);
                return Err(io::Error::other("injected withdrawal write failure"));
            }
            Ok(())
        }
    });
    let r = starting(disk, &Clock::new(), |_| ready(TrustObservation::Legacy));
    assert_eq!(r.check().await.decision, TrustDecision::Legacy);
    r.note_withdrawal();
    at_least(&failed, 1).await;
    assert!(!time_out(r.close()).await);
    drop(r);
    let saved = on_disk(&disk_root);
    assert!(saved.process_open && !saved.remembered_withdrawal);
    assert_eq!(
        boot(&disk_root, TrustObservation::Legacy, Some(None)).await,
        TrustDecision::Unreadable
    );
}

#[tokio::test]
async fn a_first_record_that_was_never_saved_ends_offline_use_after_the_restart() {
    for state in [
        CatalogTrustState::FirstReleasePending,
        CatalogTrustState::Verified,
    ] {
        for fails_at_sync in [false, true] {
            let disk_root = root(&format!("trust-unsaved-{state:?}-{fails_at_sync}"));
            confirm_legacy(&disk_root).await;
            let mut disk = DiskStore::new(disk_root.clone());
            let failed = Arc::new(AtomicUsize::new(0));
            let hook = Box::new({
                let failed = failed.clone();
                move |save: &SavedTrust| {
                    if save.ever_observed {
                        failed.fetch_add(1, Ordering::Relaxed);
                        return Err(io::Error::other("injected first record failure"));
                    }
                    Ok(())
                }
            });
            if fails_at_sync {
                disk.before_dir_sync = hook;
            } else {
                disk.before_publish = hook;
            }
            let first = TrustObservation::Record(record(state, ID_A));
            let r = starting(disk, &Clock::new(), move |_| ready(first.clone()));
            r.check().await;
            at_least(&failed, 1).await;
            assert!(!time_out(r.close()).await);
            drop(r);
            assert!(on_disk(&disk_root).process_open);
            assert_eq!(
                boot(&disk_root, TrustObservation::NoAnswer, Some(None)).await,
                TrustDecision::Unreadable
            );
        }
    }
}

#[tokio::test]
async fn a_legacy_write_that_lands_after_the_failed_shutdown_restores_nothing() {
    for state in [
        CatalogTrustState::FirstReleasePending,
        CatalogTrustState::Verified,
    ] {
        let disk_root = root(&format!("trust-late-legacy-{state:?}"));
        let mut disk = DiskStore::new(disk_root.clone());
        let (stall_legacy, legacy_staged, release_legacy) = stall();
        let failed = Arc::new(AtomicUsize::new(0));
        disk.before_publish = Box::new({
            let failed = failed.clone();
            move |save| {
                if save.ever_observed {
                    failed.fetch_add(1, Ordering::Relaxed);
                    return Err(io::Error::other("injected first record failure"));
                }
                if save.legacy_confirmed {
                    return stall_legacy();
                }
                Ok(())
            }
        });
        let clock = Clock::new();
        let (r, next) = scripted(disk, &clock, TrustObservation::Legacy);
        assert_eq!(r.check().await.decision, TrustDecision::Legacy);
        wait_for(
            "the confirmation to stage",
            legacy_staged.notified(),
            String::new,
        )
        .await;
        *next.lock().unwrap() = TrustObservation::Record(record(state, ID_A));
        clock.advance(1_000);
        r.check().await;
        at_least(&failed, 1).await;
        assert!(!time_out(r.close()).await);
        release_legacy.send(()).unwrap();
        wait_for_staged_files_to_be_removed(&disk_root).await;
        drop(r);

        let saved = on_disk(&disk_root);
        assert!(saved.process_open && !saved.legacy_confirmed);
        for observation in [TrustObservation::NoAnswer, TrustObservation::Legacy] {
            assert_eq!(
                boot(&disk_root, observation, Some(None)).await,
                TrustDecision::Unreadable
            );
        }
    }
}

#[tokio::test]
async fn a_delayed_write_clears_neither_marker_requirement_nor_newer_withdrawal() {
    let disk_root = root("trust-delayed-write-keeps-all");
    confirm_legacy_and_crash(&disk_root).await;
    let mut disk = DiskStore::new(disk_root.clone());
    let (stall_a, a_staged, release_a) = stall();
    disk.before_publish = Box::new(move |save| {
        if matches!(save.last_trust, LastTrust::Record(_)) {
            stall_a()?;
        }
        Ok(())
    });
    let r = starting(disk, &Clock::new(), |_| {
        ready(TrustObservation::Record(record(
            CatalogTrustState::Verified,
            ID_A,
        )))
    });
    r.check().await;
    wait_for("verified A to stage", a_staged.notified(), String::new).await;
    r.note_withdrawal();
    saved(&r).await;
    release_a.send(()).unwrap();
    wait_for_staged_files_to_be_removed(&disk_root).await;
    let saved = on_disk(&disk_root);
    assert!(saved.process_open);
    assert!(saved.verification_required);
    assert!(saved.remembered_withdrawal);
}

#[tokio::test]
async fn a_withdrawal_seen_after_the_marker_was_cleared_sets_it_again() {
    let disk_root = root("trust-withdrawal-after-stop");
    let r = starting(DiskStore::new(disk_root.clone()), &Clock::new(), |_| {
        ready(TrustObservation::Legacy)
    });
    r.check().await;
    assert!(r.close().await);
    assert!(!on_disk(&disk_root).process_open);
    r.note_withdrawal();
    saved(&r).await;
    let saved = on_disk(&disk_root);
    assert!(saved.process_open && saved.remembered_withdrawal);
}
