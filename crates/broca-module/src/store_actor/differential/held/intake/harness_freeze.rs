use super::*;
use crate::late_results_store::Disposition;
use crate::store_actor::differential::held::harness_freeze::{freeze, load_at_crash, seed};
use broca_records::floor::{read_floor, FEATURE_FLOOR_FILENAME, HARNESS_FREEZE_FEATURE};
use broca_session_store::record::{HarnessHeldResult, Record};

#[path = "harness_freeze/cancellation.rs"]
mod cancellation;
#[path = "harness_freeze/interleavings.rs"]
mod interleavings;
#[path = "harness_freeze/recovery.rs"]
mod recovery;
#[path = "harness_freeze/sleeping.rs"]
mod sleeping;

async fn parked() -> Side {
    let side = Side::for_person(vec![crate::store_actor::tests::read_step("m1")]).await;
    side.send().await;
    side.idle().await;
    side
}

async fn frozen_from(original: &Side) -> Side {
    let frozen = original.restarted().await;
    seed(&frozen, &[freeze()]).await;
    frozen.registry.actor_for(&frozen.key).await.unwrap();
    frozen.idle().await;
    frozen
}

async fn ledger(side: &Side) -> Vec<(u64, Record)> {
    side.registry
        .store_runtime()
        .unwrap()
        .current_view(&side.key)
        .await
        .unwrap()
        .unwrap()
        .ledger_tail_until(|record| matches!(record, Record::RunStart(_)))
        .await
        .unwrap()
}

async fn all_records(side: &Side) -> Vec<(u64, Record)> {
    side.registry
        .store_runtime()
        .unwrap()
        .current_view(&side.key)
        .await
        .unwrap()
        .unwrap()
        .records_from(0)
        .await
        .unwrap()
}

async fn assert_saved_winner(side: &Side) {
    let records = ledger(side).await;
    let saved: Vec<&HarnessHeldResult> = records
        .iter()
        .filter_map(|(_, record)| match record {
            Record::HarnessHeldResult(saved) => Some(saved.as_ref()),
            _ => None,
        })
        .collect();
    assert_eq!(saved.len(), 1);
    assert_eq!(saved[0].event_id, "event-1");
    assert_eq!(
        saved[0].result.output,
        ToolOutput::Text {
            text: "late answer from event-1".into()
        }
    );
    assert!(records
        .iter()
        .all(|(_, record)| !matches!(record, Record::ToolOutcome(_))));
    assert!(side.executor.slots.is_empty());
    assert!(side.executor.provider.inner.calls().is_empty());
    assert_eq!(
        side.executor.saved_resume_attempts.load(Ordering::SeqCst),
        0
    );
    assert_eq!(side.executor.tools.0.load(Ordering::SeqCst), 1);
}

fn assert_replay_receipts(rig: &Intake, expected: &[Option<Disposition>]) {
    let entries = rig.feed.entries.lock().unwrap();
    assert_eq!(entries.len(), expected.len());
    for (entry, expected) in entries.iter().zip(expected) {
        assert_eq!(
            rig.store.receipt(&entry.intake_key("tools")).unwrap(),
            *expected
        );
    }
}

fn assert_unacked(rig: &Intake) {
    assert!(rig.feed.acks.lock().unwrap().is_empty());
    assert!(rig.store.feed("tools").unwrap().unwrap().position.is_none());
}

#[tokio::test]
async fn frozen_save_wins_same_pull_and_reopens_with_or_without_receipts() {
    let original = parked().await;
    let floor = original.dir.join(FEATURE_FLOOR_FILENAME);
    assert!(!read_floor(&floor).unwrap().contains(HARNESS_FREEZE_FEATURE));
    let frozen = frozen_from(&original).await;
    let floor = frozen.dir.join(FEATURE_FLOOR_FILENAME);
    let rig = Intake::new(&frozen).await;
    {
        let mut entries = rig.feed.entries.lock().unwrap();
        let same = entries[0].clone();
        entries.insert(1, same);
    }
    rig.feed.refuse_ack.store(true, Ordering::SeqCst);
    assert!(rig.intake.tick_for_test("tools").await.is_err());
    assert_unacked(&rig);
    let dispositions = [
        Some(Disposition::Delivered),
        Some(Disposition::Delivered),
        Some(Disposition::NoOp),
    ];
    assert_replay_receipts(&rig, &dispositions);
    assert_eq!(rig.delivery.calls.load(Ordering::SeqCst), 1);
    assert!(read_floor(&floor).unwrap().contains(HARNESS_FREEZE_FEATURE));
    assert_saved_winner(&frozen).await;
    assert!(frozen.registry.stop_and_seal().await);

    let reopened = frozen.restarted().await;
    let replay = Intake::with_feed(
        &reopened,
        rig.key.clone(),
        rig.store.clone(),
        rig.feed.clone(),
    );
    replay.feed.refuse_ack.store(false, Ordering::SeqCst);
    replay.tick().await;
    assert_eq!(
        replay.delivery.calls.load(Ordering::SeqCst),
        0,
        "receipts bypass delivery"
    );
    assert_eq!(replay.feed.acks.lock().unwrap()[0].seq, 1);
    assert_saved_winner(&reopened).await;
    assert!(reopened.registry.stop_and_seal().await);

    let receipt_free = reopened.restarted().await;
    // Leave an authenticated sync claim in the log so a read-only replay can prove the save
    // without opening another actor.
    load_at_crash(&receipt_free).await.close().await.unwrap();
    let replay = Intake::with_feed(
        &receipt_free,
        rig.key.clone(),
        rig.store.clone(),
        rig.feed.clone(),
    );
    replay.store.forget_cursor("tools").unwrap();
    replay.feed.acks.lock().unwrap().clear();
    replay.feed.refuse_ack.store(true, Ordering::SeqCst);
    assert_replay_receipts(&replay, &[None, None, None]);
    assert!(replay.intake.tick_for_test("tools").await.is_err());
    assert_replay_receipts(&replay, &dispositions);
    assert_eq!(replay.delivery.calls.load(Ordering::SeqCst), 0);
    assert!(receipt_free
        .registry
        .open_handle(&receipt_free.key)
        .is_none());
    replay.feed.refuse_ack.store(false, Ordering::SeqCst);
    replay.tick().await;
    assert_eq!(replay.feed.acks.lock().unwrap()[0].seq, 1);
    assert_saved_winner(&receipt_free).await;
    assert!(receipt_free.registry.stop_and_seal().await);
    assert!(original.registry.stop_and_seal().await);
}

#[cfg(feature = "test-clock")]
fn store_root(side: &Side) -> std::path::PathBuf {
    let runtime = side.registry.store_runtime().unwrap();
    runtime
        .class_of(&side.key)
        .unwrap()
        .unwrap()
        .store_root(&side.dir)
}

#[cfg(feature = "test-clock")]
fn fail_sync(side: &Side) {
    broca_session_store::backend::before_next_log_sync_for_test(store_root(side), || {
        Err(std::io::Error::other("synthetic WAL sync failure"))
    });
}

/// The write fails, and so does the sync of the next open. A chat whose write failed closes by
/// itself, so the next entry of the same pull already opens it again.
#[cfg(feature = "test-clock")]
fn fail_sync_and_the_next_open(side: &Side) {
    let root = store_root(side);
    broca_session_store::backend::before_next_log_sync_for_test(root.clone(), move || {
        broca_session_store::backend::before_next_log_sync_for_test(root, || {
            Err(std::io::Error::other(
                "synthetic WAL sync failure at the open",
            ))
        });
        Err(std::io::Error::other("synthetic WAL sync failure"))
    });
}

/// Runs `cut` at the first sync after a late result was deposited. A chat may close while idle
/// just before, and its next open syncs its log too.
#[cfg(feature = "test-clock")]
fn cut_after_the_deposit(
    root: std::path::PathBuf,
    slots: Arc<HeldSlots>,
    cut: impl FnOnce() -> std::io::Result<()> + Send + 'static,
) {
    broca_session_store::backend::before_next_log_sync_for_test(root.clone(), move || {
        if slots.is_empty() {
            cut_after_the_deposit(root, slots, cut);
            return Ok(());
        }
        cut()
    });
}

#[cfg(feature = "test-clock")]
async fn closed_confirmed_through(side: &Side) -> u64 {
    use broca_session_store::{backend::SessionAddr, session::StoredLedger};
    let runtime = side.registry.store_runtime().unwrap();
    let class = runtime.class_of(&side.key).unwrap().unwrap();
    StoredLedger::open_replayed(
        runtime.backend(class),
        SessionAddr(broca_core::session_addr(&side.key)),
        &crate::store_open::triple(&side.key),
        runtime.deployment(),
    )
    .await
    .unwrap()
    .unwrap()
    .confirmed_through()
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn failed_frozen_result_sync_pins_both_events_until_writer_reopen_confirms_one() {
    let original = parked().await;
    let frozen = frozen_from(&original).await;
    let live = keep_writer_open(&frozen).await;
    let rig = Intake::new(&frozen).await;
    fail_sync_and_the_next_open(&frozen);
    rig.tick().await;
    drop(live);
    assert_replay_receipts(&rig, &[None, None]);
    assert_unacked(&rig);
    assert_saved_winner(&frozen).await;
    let saved_seq = ledger(&frozen)
        .await
        .into_iter()
        .find_map(|(seq, record)| matches!(record, Record::HarnessHeldResult(_)).then_some(seq))
        .unwrap();
    assert!(closed_confirmed_through(&frozen).await < saved_seq);

    let reopened = frozen.restarted().await;
    assert!(reopened.registry.open_handle(&reopened.key).is_none());
    assert_saved_winner(&reopened).await;
    assert!(closed_confirmed_through(&reopened).await < saved_seq);
    let replay = Intake::with_feed(
        &reopened,
        rig.key.clone(),
        rig.store.clone(),
        rig.feed.clone(),
    );
    // The failed writer open also left bytes. Neither it nor the read-only view confirmed
    // the saved result's ledger sequence.
    fail_sync(&reopened);
    // Both entries may try to open the writer in the same round. Isolate the first failed open,
    // then restore the second event before the round that gets a successful barrier.
    let second = replay.feed.entries.lock().unwrap().pop().unwrap();
    replay.tick().await;
    assert_replay_receipts(&replay, &[None]);
    assert_unacked(&replay);
    assert!(closed_confirmed_through(&reopened).await < saved_seq);
    replay.feed.entries.lock().unwrap().push(second);

    let synced = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let reached = synced.clone();
    broca_session_store::backend::before_next_log_sync_for_test(store_root(&reopened), move || {
        reached.store(true, Ordering::SeqCst);
        Ok(())
    });
    replay.feed.refuse_ack.store(true, Ordering::SeqCst);
    assert!(replay.intake.tick_for_test("tools").await.is_err());
    assert!(synced.load(Ordering::SeqCst));
    assert_replay_receipts(
        &replay,
        &[Some(Disposition::Delivered), Some(Disposition::NoOp)],
    );
    assert_unacked(&replay);
    replay.feed.refuse_ack.store(false, Ordering::SeqCst);
    replay.tick().await;
    assert_eq!(replay.feed.acks.lock().unwrap()[0].seq, 1);
    assert_saved_winner(&reopened).await;
    assert!(reopened.registry.stop_and_seal().await);
    let _ = frozen.registry.stop_and_seal().await;
    assert!(original.registry.stop_and_seal().await);
}

#[tokio::test]
async fn terminal_only_replays_are_noops_with_an_open_sibling() {
    let original = Side::for_person(vec![release::two_reads("m1")]).await;
    original.send().await;
    original.idle().await;
    let rig = Intake::for_key(&original, release::held_key(&original, "c1")).await;
    rig.tick().await;
    original.idle().await;
    assert_replay_receipts(&rig, &[None, None]);
    let after_delivery = position(&original).await;
    assert_eq!(
        original.status().await["held_calls"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    rig.store.forget_cursor("tools").unwrap();
    rig.feed.refuse_ack.store(true, Ordering::SeqCst);
    let calls = rig.delivery.calls.load(Ordering::SeqCst);
    assert!(rig.intake.tick_for_test("tools").await.is_err());
    assert_replay_receipts(&rig, &[Some(Disposition::NoOp), Some(Disposition::NoOp)]);
    assert_eq!(rig.delivery.calls.load(Ordering::SeqCst), calls);
    assert_eq!(position(&original).await, after_delivery);
    assert!(original.registry.stop_and_seal().await);

    let reopened = original.restarted().await;
    let replay = Intake::for_key(&reopened, rig.key.clone()).await;
    replay.feed.refuse_ack.store(true, Ordering::SeqCst);
    assert!(replay.intake.tick_for_test("tools").await.is_err());
    assert_replay_receipts(&replay, &[Some(Disposition::NoOp), Some(Disposition::NoOp)]);
    assert_eq!(replay.delivery.calls.load(Ordering::SeqCst), 0);
    replay.feed.refuse_ack.store(false, Ordering::SeqCst);
    replay.tick().await;
    assert_eq!(replay.feed.acks.lock().unwrap()[0].seq, 1);
    assert!(reopened.executor.slots.is_empty());
    assert!(reopened.executor.provider.inner.calls().is_empty());
    assert!(reopened.registry.stop_and_seal().await);
}

#[tokio::test]
async fn nonterminal_and_unaddressed_entries_are_noops_or_blocked_during_rebuild() {
    let original = parked().await;
    let frozen = frozen_from(&original).await;
    let key = frozen.status().await["held_calls"][0]["call_key"]
        .as_str()
        .unwrap()
        .to_owned();
    for (index, side) in [&frozen, &frozen.restarted().await].into_iter().enumerate() {
        let store = Arc::new(LateResultsStore::open(&side.dir.join("intake-scope.db")).unwrap());
        let scope = serde_json::from_value(json!({
            "owner": { "kind": "reserved", "module_id": "broca" },
            "ref": "registered-scope", "scope_epoch": 1,
        }))
        .unwrap();
        store
            .register_calls(&[LateResultRegistration {
                lineage: key.rsplit_once(':').unwrap().0.to_owned(),
                call_key: key.clone(),
                module: "tools".into(),
                bind: side.key.clone(),
                scope: Some(scope),
                routed: false,
            }])
            .unwrap();
        let rig = Intake::with_store(side, key.clone(), store);
        {
            let mut entries = rig.feed.entries.lock().unwrap();
            let mut unregistered = entries[0].clone();
            unregistered.call_key = "unregistered:1".into();
            entries[0].kind = "held".into();
            entries[1].custodian = "reserved:another-custodian".into();
            entries.push(unregistered);
        }
        rig.intake.set_rebuilding(true);
        rig.tick().await;
        assert_unacked(&rig);
        // Only the entry that no registration names has to wait for the end of the rebuild.
        let noop = Some(Disposition::NoOp);
        assert_replay_receipts(&rig, &[noop, noop, None]);
        rig.intake.set_rebuilding(false);
        rig.feed.refuse_ack.store(true, Ordering::SeqCst);
        assert!(rig.intake.tick_for_test("tools").await.is_err());
        assert_replay_receipts(&rig, &[Some(Disposition::NoOp); 3]);
        assert_unacked(&rig);
        rig.feed.refuse_ack.store(false, Ordering::SeqCst);
        rig.tick().await;
        assert_eq!(rig.feed.acks.lock().unwrap()[0].seq, 1);
        assert_eq!(rig.delivery.calls.load(Ordering::SeqCst), 0);
        assert!(side.executor.slots.is_empty());
        assert!(ledger(side).await.iter().all(|(_, record)| !matches!(
            record,
            Record::HarnessHeldResult(_) | Record::ToolOutcome(_)
        )));
        if index != 0 {
            assert!(side.registry.open_handle(&side.key).is_none());
        }
        assert!(side.registry.stop_and_seal().await);
    }
    assert!(original.registry.stop_and_seal().await);
}

#[tokio::test]
async fn a_mismatched_terminal_saves_only_the_warning_while_frozen() {
    let original = parked().await;
    let frozen = frozen_from(&original).await;
    let key = frozen.status().await["held_calls"][0]["call_key"]
        .as_str()
        .unwrap()
        .to_owned();
    let store = Arc::new(LateResultsStore::open(&frozen.dir.join("intake-scope.db")).unwrap());
    store
        .register_calls(&[LateResultRegistration {
            lineage: key.rsplit_once(':').unwrap().0.to_owned(),
            call_key: key.clone(),
            module: "tools".into(),
            bind: frozen.key.clone(),
            scope: Some(
                serde_json::from_value(json!({
                    "owner": { "kind": "reserved", "module_id": "broca" },
                    "ref": "registered-scope", "scope_epoch": 1,
                }))
                .unwrap(),
            ),
            routed: false,
        }])
        .unwrap();
    let rig = Intake::with_store(&frozen, key, store);
    rig.feed.refuse_ack.store(true, Ordering::SeqCst);
    assert!(rig.intake.tick_for_test("tools").await.is_err());
    assert_replay_receipts(
        &rig,
        &[Some(Disposition::Delivered), Some(Disposition::NoOp)],
    );
    rig.feed.refuse_ack.store(false, Ordering::SeqCst);
    rig.tick().await;
    assert_eq!(rig.feed.acks.lock().unwrap()[0].seq, 1);
    assert_eq!(rig.delivery.calls.load(Ordering::SeqCst), 1);
    assert!(frozen.registry.stop_and_seal().await);
    let reopened = frozen.restarted().await;
    let records = ledger(&reopened).await;
    let saved: Vec<_> = records
        .iter()
        .filter_map(|(_, r)| match r {
            Record::HarnessHeldResult(saved) => Some(saved),
            _ => None,
        })
        .collect();
    assert_eq!(saved.len(), 1);
    assert_eq!(saved[0].event_id, "event-1");
    assert_eq!(
        saved[0].result,
        broca_core::tool_results::live_outcome_unknown_result(
            &saved[0].tool_call_id,
            "the late reply did not match this chat"
        )
    );
    assert!(records
        .iter()
        .all(|(_, r)| !matches!(r, Record::ToolOutcome(_))));
    assert!(reopened.executor.provider.inner.calls().is_empty());
    assert!(reopened.registry.stop_and_seal().await);
    assert!(original.registry.stop_and_seal().await);
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn failed_cancel_terminal_sync_requires_writer_confirmation_for_noop() {
    use broca_session_store::backend::before_next_log_sync_for_test;

    let original = parked().await;
    let frozen = frozen_from(&original).await;
    let live = keep_writer_open(&frozen).await;
    let rig = Intake::new(&frozen).await;
    rig.feed.entries.lock().unwrap().truncate(1);
    // Let the cancel request sync. Fail the next barrier, which appends the held terminal.
    let root = store_root(&frozen);
    before_next_log_sync_for_test(root.clone(), move || {
        before_next_log_sync_for_test(root, || {
            Err(std::io::Error::other("cancel terminal sync failed"))
        });
        Ok(())
    });
    assert_eq!(
        frozen
            .registry
            .route_cancel(&frozen.key, RunId("r1".into()))
            .await
            .unwrap(),
        CancelOutcome::Ack
    );
    drop(live);
    frozen.idle().await;
    let records = ledger(&frozen).await;
    let seq = records
        .iter()
        .find_map(|(seq, record)| match record {
            Record::ToolOutcome(outcome)
                if outcome.outcome == broca_session_store::record::CallOutcome::Interrupted =>
            {
                Some(*seq)
            }
            _ => None,
        })
        .expect("the cancelled terminal reached the WAL");
    assert!(closed_confirmed_through(&frozen).await < seq);
    // The chat closed by itself after the failed write. Its next open confirms nothing either
    // while the storage still fails.
    fail_sync(&frozen);
    rig.tick().await;
    assert_unacked(&rig);
    assert_replay_receipts(&rig, &[None]);

    let cold = frozen.restarted().await;
    assert!(closed_confirmed_through(&cold).await < seq);
    let replay = Intake::with_feed(&cold, rig.key.clone(), rig.store.clone(), rig.feed.clone());
    fail_sync(&cold);
    replay.tick().await;
    assert_unacked(&replay);
    assert_replay_receipts(&replay, &[None]);
    replay.feed.refuse_ack.store(true, Ordering::SeqCst);
    assert!(replay.intake.tick_for_test("tools").await.is_err());
    assert_replay_receipts(&replay, &[Some(Disposition::NoOp)]);
    replay.feed.refuse_ack.store(false, Ordering::SeqCst);
    replay.tick().await;
    assert_eq!(replay.feed.acks.lock().unwrap()[0].seq, 1);
    assert_eq!(terminal(&cold).await.0, "cancelled");
    assert_eq!(terminal(&cold).await.1.len(), 1);
    assert!(cold.executor.provider.inner.calls().is_empty());
    assert!(cold.executor.slots.is_empty());
    assert!(cold.registry.stop_and_seal().await);
    let _ = frozen.registry.stop_and_seal().await;
    assert!(original.registry.stop_and_seal().await);
}

#[cfg(feature = "test-clock")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unfrozen_waiter_takes_result_before_feed_ack_but_acks_only_after_terminal_sync() {
    use broca_session_store::{backend::LocalBackend, backend::SessionAddr, session::Session};

    let side = parked().await;
    let rig = Arc::new(Intake::new(&side).await);
    rig.feed.entries.lock().unwrap().truncate(1);
    let (at_sync, sync_reached) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::channel();
    // The resume record isn't a barrier; hold the terminal sync after the waiter took the
    // deposit and the outcome reached the WAL.
    cut_after_the_deposit(store_root(&side), side.executor.slots.clone(), move || {
        at_sync
            .send(())
            .map_err(|_| std::io::Error::other("test left the sync cut"))?;
        released
            .recv_timeout(broca_test_support::EVENT_HANG_GUARD)
            .map_err(std::io::Error::other)
    });
    let delivery = tokio::spawn({
        let rig = rig.clone();
        async move { rig.tick().await }
    });
    broca_test_support::wait_for("ordinary held terminal sync cut", sync_reached, || {
        "no terminal barrier after resuming the held batch".into()
    })
    .await
    .unwrap();
    assert_unacked(&rig);
    assert_replay_receipts(&rig, &[None]);
    assert!(!delivery.is_finished());
    let runtime = side.registry.store_runtime().unwrap();
    let stored = Session::view(
        LocalBackend::new(store_root(&side)),
        SessionAddr(broca_core::session_addr(&side.key)),
        &crate::store_open::triple(&side.key),
        runtime.deployment(),
    )
    .await
    .unwrap();
    let records = stored
        .ledger_tail_until(|record| matches!(record, Record::RunStart(_)))
        .await
        .unwrap();
    assert!(records.iter().any(|(_, record)| matches!(record, Record::ToolOutcome(outcome) if outcome.outcome == broca_session_store::record::CallOutcome::Completed)));
    assert!(records
        .iter()
        .all(|(_, record)| !matches!(record, Record::HarnessHeldResult(_))));
    assert!(!read_floor(&side.dir.join(FEATURE_FLOOR_FILENAME))
        .unwrap()
        .contains(HARNESS_FREEZE_FEATURE));
    release.send(()).unwrap();
    broca_test_support::wait_for("feed ack after ordinary terminal sync", delivery, || {
        "feed still waiting after releasing the barrier".into()
    })
    .await
    .unwrap();
    assert_eq!(rig.feed.acks.lock().unwrap()[0].seq, 1);
    assert!(side.registry.stop_and_seal().await);
}
