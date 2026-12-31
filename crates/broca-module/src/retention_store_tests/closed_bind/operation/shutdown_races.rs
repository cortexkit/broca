use std::sync::mpsc;

use tokio::sync::oneshot;

use super::{policy::rows, publication::live_confirmation, *};
use crate::{closed_view_load, registry::OpenError};

#[derive(Clone, Copy)]
enum Stop {
    Direct,
    Budgeted,
}

const STOPS: [Stop; 2] = [Stop::Direct, Stop::Budgeted];

impl Stop {
    fn begin_if_direct(self, registry: &LineageRegistry) {
        if matches!(self, Self::Direct) {
            registry.begin_stop();
            assert!(registry.stopping_signal().is_cancelled());
        }
    }
}

fn signal_at(rig: &Rig, event: Probe) -> oneshot::Receiver<()> {
    let (send, received) = oneshot::channel();
    rig.runtime
        .closed_payer_test
        .cut(event, move || send.send(()).unwrap());
    received
}

fn hold_lock_sync(rig: &Rig) -> (oneshot::Receiver<()>, mpsc::Sender<()>) {
    let root = CLASS.store_root(&rig.root);
    let (send, reached) = oneshot::channel();
    let (resume, receive) = mpsc::channel();
    before_next_log_sync_for_test(root.clone(), move || {
        // WriterOpened syncs first. Interrupt the following barrier, after the payer row write.
        before_next_log_sync_for_test(root, move || {
            send.send(()).unwrap();
            receive.recv_timeout(EVENT_HANG_GUARD).unwrap();
            Ok(())
        });
        Ok(())
    });
    (reached, resume)
}

#[derive(Clone, Copy)]
enum SyncRelease {
    BeforeBound,
    AfterReport,
    AfterBoundBeforePoll,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn stop_waits_for_the_real_lock_sync_and_refuses_publication_even_inside_the_window() {
    stop_at_lock_sync(SyncRelease::BeforeBound).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn stop_reports_expiry_without_aborting_the_live_writer_or_forgiving_a_late_release() {
    stop_at_lock_sync(SyncRelease::AfterReport).await;
    stop_at_lock_sync(SyncRelease::AfterBoundBeforePoll).await;
}

async fn stop_at_lock_sync(release: SyncRelease) {
    let rig = Rig::new("closed-bind-shutdown-lock-sync", Duration::from_secs(600)).await;
    let key = rig.key("closed");
    let other = rig.key("unrelated");
    let stamp = stamped("owner");
    let binding = old(false);
    seed(&rig, CLASS, &key, &stamp, Some(binding.clone()), None).await;
    seed(&rig, CLASS, &other, &stamp, Some(binding.clone()), None).await;
    let other_auth = bind(&rig.registry, &other, &stamp).await;
    let (_, opens) = rows(&rig, CLASS, &key).await;
    let auth = bind(&rig.registry, &key, &stamp).await;
    let (at_lock, resume) = hold_lock_sync(&rig);
    let finished = signal_at(&rig, Probe::OwnedTaskFinished);
    let registry = rig.registry.clone();
    let change_stamp = stamp.clone();
    let cmd = request(&auth, &stamp, linked("changed"), EVENT_HANG_GUARD);
    let window_ends = cmd.observation.deadline();
    let waiter = tokio::spawn(async move {
        registry
            .observe_closed_owner_payer(auth, cmd, None, CancellationToken::new())
            .await
    });
    bounded(at_lock).await.unwrap();
    assert!(!waiter.is_finished());
    assert_held(&rig.registry, &key);
    assert!(!rig
        .runtime
        .closed_payer_test
        .take_probes()
        .contains(&Probe::CloseWriter));

    let budget = if matches!(release, SyncRelease::BeforeBound) {
        EVENT_HANG_GUARD
    } else {
        Duration::from_millis(50)
    };
    let mut stop = std::pin::pin!(rig
        .registry
        .stop_and_seal_with_budget(Duration::ZERO, budget));
    assert!(futures::poll!(&mut stop).is_pending());
    let past_bound = Instant::now() + budget;
    assert!(rig.registry.stopping_signal().is_cancelled());
    assert_eq!(
        bounded(waiter).await.unwrap().err(),
        Some(OwnerPayerReply::NotAccepted)
    );
    assert_eq!(
        submit(&rig.registry, other_auth, &change_stamp, linked("changed"))
            .await
            .err(),
        Some(OwnerPayerReply::NotAccepted)
    );
    assert_released(&rig.registry, &other);
    assert!(rig.runtime.closed_payer_test.take_probes().is_empty());

    let completed = match release {
        SyncRelease::BeforeBound => {
            assert!(futures::poll!(&mut stop).is_pending());
            assert!(rig.registry.shutdown_report().is_none());
            resume.send(()).unwrap();
            bounded(finished).await.unwrap();
            assert!(
                Instant::now() < window_ends,
                "the waiter refused due to stop, not expiry"
            );
            bounded(stop).await
        }
        SyncRelease::AfterReport => {
            let complete = bounded(stop).await;
            assert_held(&rig.registry, &key);
            assert!(!rig
                .runtime
                .closed_payer_test
                .take_probes()
                .contains(&Probe::CloseWriter));
            resume.send(()).unwrap();
            bounded(finished).await.unwrap();
            complete
        }
        SyncRelease::AfterBoundBeforePoll => {
            // Leave the stop future unpolled while the bound passes and the task releases.
            tokio::time::sleep_until(past_bound).await;
            assert_held(&rig.registry, &key);
            resume.send(()).unwrap();
            bounded(finished).await.unwrap();
            assert_released(&rig.registry, &key);
            bounded(stop).await
        }
    };
    assert_eq!(completed, matches!(release, SyncRelease::BeforeBound));
    let report = rig.registry.shutdown_report().unwrap();
    assert_eq!(report.complete, completed);
    assert_eq!(
        report.cause,
        if completed {
            "current shutdown complete"
        } else {
            "registry total shutdown deadline expired"
        }
    );
    assert!(report.remaining_sessions.is_empty());
    assert!(report.current_failures.is_empty());
    assert_released(&rig.registry, &key);
    let locked = binding.locked_copy().unwrap();
    assert_eq!(rows(&rig, CLASS, &other).await.0, vec![binding.clone()]);
    assert_eq!(
        rows(&rig, CLASS, &key).await,
        (vec![binding, locked], opens + 1)
    );
    open_and_stop(&no_retention(&rig).await, &key).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn both_stop_entries_refuse_registration_and_count_an_attempt_already_under_lease() {
    for stop_kind in STOPS {
        stop_at_admission(stop_kind, Probe::BeforeRegister).await;
        stop_at_admission(stop_kind, Probe::LogEnd).await;
    }
}

async fn stop_at_admission(stop_kind: Stop, cut: Probe) {
    let rig = Rig::new("closed-bind-shutdown-admission", Duration::from_secs(600)).await;
    let key = rig.key("closed");
    let stamp = stamped("owner");
    let binding = old(false);
    seed(&rig, CLASS, &key, &stamp, Some(binding.clone()), None).await;
    let auth = bind(&rig.registry, &key, &stamp).await;
    let before = auth.stored().unwrap().position();
    let (at_cut, resume) = held_cut(&rig, cut);
    let finished = signal_at(&rig, Probe::OwnedTaskFinished);
    let registry = rig.registry.clone();
    let waiter =
        tokio::spawn(async move { submit(&registry, auth, &stamp, linked("changed")).await });
    bounded(at_cut).await.unwrap();
    let registered = cut == Probe::LogEnd;
    if registered {
        assert_held(&rig.registry, &key);
    } else {
        assert_released(&rig.registry, &key);
    }
    stop_kind.begin_if_direct(&rig.registry);
    let mut stop = std::pin::pin!(rig
        .registry
        .stop_and_seal_with_budget(Duration::ZERO, EVENT_HANG_GUARD));
    if registered {
        assert!(futures::poll!(&mut stop).is_pending());
    } else {
        assert!(bounded(stop.as_mut()).await);
    }
    assert_eq!(
        bounded(waiter).await.unwrap().err(),
        Some(OwnerPayerReply::NotAccepted)
    );
    if registered {
        assert!(rig.registry.shutdown_report().is_none());
        assert_held(&rig.registry, &key);
    }
    resume.send(()).unwrap();
    bounded(finished).await.unwrap();
    if registered {
        assert!(bounded(stop).await);
    }
    assert_released(&rig.registry, &key);
    assert_eq!(position(&rig, CLASS, &key).await, before);
    let probes = rig.runtime.closed_payer_test.take_probes();
    assert_eq!(probes.contains(&Probe::Gate), registered);
    assert_eq!(probes.contains(&Probe::Lease), registered);
    assert!(!probes.contains(&Probe::TailView));
    assert_eq!(rows(&rig, CLASS, &key).await.0, vec![binding]);
    open_and_stop(&no_retention(&rig).await, &key).await;
}

#[tokio::test]
async fn stop_while_waiting_for_real_load_capacity_never_takes_gate_or_lease() {
    let _capacity_test = closed_view_load::CAPACITY_TEST.lock().await;
    let rig = Rig::new("closed-bind-shutdown-load-queue", Duration::from_secs(600)).await;
    let key = rig.key("closed");
    let stamp = stamped("owner");
    seed(&rig, CLASS, &key, &stamp, Some(old(false)), None).await;
    let auth = bind(&rig.registry, &key, &stamp).await;
    let before = auth.stored().unwrap().position();
    let mut slots = Vec::new();
    for _ in 0..closed_view_load::MAX_BUILDS {
        slots.push(bounded(closed_view_load::acquire("", "test")).await);
    }

    let at_plan = signal_at(&rig, Probe::Decision);
    let finished = signal_at(&rig, Probe::OwnedTaskFinished);
    let registry = rig.registry.clone();
    let waiter =
        tokio::spawn(async move { submit(&registry, auth, &stamp, linked("changed")).await });
    // On the current-thread runtime the task reaches the pending slot acquisition before the
    // receiver of the plan signal can run. Both permits are still held by the test.
    bounded(at_plan).await.unwrap();
    assert!(closed_view_load::counts().waiting > 0);
    assert!(!waiter.is_finished());
    assert_released(&rig.registry, &key);
    assert!(
        rig.registry
            .stop_and_seal_with_budget(Duration::ZERO, EVENT_HANG_GUARD)
            .await
    );
    assert_eq!(
        bounded(waiter).await.unwrap().err(),
        Some(OwnerPayerReply::NotAccepted)
    );
    bounded(finished).await.unwrap();
    drop(slots);
    let probes = rig.runtime.closed_payer_test.take_probes();
    for never in [Probe::WriteSlot, Probe::Gate, Probe::Lease] {
        assert!(
            !probes.contains(&never),
            "shutdown let the waiter reach {never:?}"
        );
    }
    assert_eq!(position(&rig, CLASS, &key).await, before);
}

#[tokio::test]
async fn both_stop_entries_reject_a_queued_open_before_it_claims_a_slot_or_writer() {
    for stop_kind in STOPS {
        let rig = Rig::new(
            "closed-bind-shutdown-queued-opening",
            Duration::from_secs(600),
        )
        .await;
        let key = rig.key("closed");
        let stamp = stamped("owner");
        seed(&rig, CLASS, &key, &stamp, Some(old(false)), None).await;
        let before = position(&rig, CLASS, &key).await;
        let witness = observe(&rig.registry, &key);
        let gate = rig.registry.hold_cut_gate_for_test(&key);
        let mut opening = std::pin::pin!(rig.registry.actor_for(&key));
        assert!(futures::poll!(&mut opening).is_pending());
        assert_eq!(rig.registry.cut_gate_users_for_test(&key), 2);
        assert_eq!(rig.registry.slot_counts().opening, 0);

        stop_kind.begin_if_direct(&rig.registry);
        assert!(
            rig.registry
                .stop_and_seal_with_budget(Duration::ZERO, EVENT_HANG_GUARD)
                .await
        );
        // Keep a real lease unavailable as a control: entering the ordinary opener would give
        // LeaseHeld, not ModuleStopping. The witness also detects a slot that came and went.
        let lease = rig.registry.try_recovery_lease(&key).unwrap();
        drop(gate);
        assert!(matches!(
            bounded(opening).await,
            Err(OpenError::ModuleStopping)
        ));
        assert!(witness.is_current(&rig.registry));
        assert_eq!(position(&rig, CLASS, &key).await, before);
        drop(lease);
        open_and_stop(&no_retention(&rig).await, &key).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn both_stop_entries_count_an_opening_claim_that_won_the_race() {
    for stop_kind in STOPS {
        let rig = Rig::new(
            "closed-bind-shutdown-count-opening",
            Duration::from_secs(600),
        )
        .await;
        let key = rig.key("closed");
        let stamp = stamped("owner");
        seed_kept(&rig, &key, &stamp, &old(false)).await;
        let (_, opens) = rows(&rig, CLASS, &key).await;
        let (claimed, resume) = held_cut(&rig, Probe::OpeningClaimed);
        let registry = rig.registry.clone();
        let opening_key = key.clone();
        let opening = tokio::spawn(async move { registry.actor_for(&opening_key).await });
        bounded(claimed).await.unwrap();
        assert_eq!(rig.registry.slot_counts().opening, 1);
        assert_released(&rig.registry, &key);

        stop_kind.begin_if_direct(&rig.registry);
        let mut stop = std::pin::pin!(rig
            .registry
            .stop_and_seal_with_budget(Duration::ZERO, EVENT_HANG_GUARD));
        assert!(futures::poll!(&mut stop).is_pending());
        assert_eq!(rig.registry.slot_counts().opening, 1);
        assert!(rig.registry.shutdown_report().is_none());
        resume.send(()).unwrap();
        bounded(opening).await.unwrap().unwrap();
        assert!(bounded(stop).await);
        assert_released(&rig.registry, &key);
        assert_eq!(rows(&rig, CLASS, &key).await.1, opens + 1);
    }
}

#[tokio::test]
async fn accepting_drain_does_not_refuse_an_open_queued_behind_the_gate() {
    let rig = Rig::new("closed-bind-drain-queued-opening", Duration::from_secs(600)).await;
    let key = rig.key("closed");
    let stamp = stamped("owner");
    seed_kept(&rig, &key, &stamp, &old(false)).await;
    let (_, opens) = rows(&rig, CLASS, &key).await;
    let gate = rig.registry.hold_cut_gate_for_test(&key);
    let mut opening = std::pin::pin!(rig.registry.actor_for(&key));
    assert!(futures::poll!(&mut opening).is_pending());
    assert_eq!(rig.registry.cut_gate_users_for_test(&key), 2);
    rig.registry.begin_accepting_drain(u64::MAX);
    assert!(!rig.registry.stopping_signal().is_cancelled());
    drop(gate);
    bounded(opening).await.unwrap();
    assert!(
        rig.registry
            .stop_and_seal_with_budget(Duration::ZERO, EVENT_HANG_GUARD)
            .await
    );
    assert_eq!(rows(&rig, CLASS, &key).await.1, opens + 1);
}

#[tokio::test]
async fn both_stop_entries_release_an_unclaimed_proof_without_the_consumer() {
    for stop_kind in STOPS {
        let rig = Rig::new("closed-bind-shutdown-unclaimed", Duration::from_secs(600)).await;
        let key = rig.key("closed");
        let (proof, _) = live_confirmation(&rig, &key).await;
        stop_kind.begin_if_direct(&rig.registry);
        assert!(
            rig.registry
                .stop_and_seal_with_budget(Duration::ZERO, EVENT_HANG_GUARD)
                .await
        );
        assert_released(&rig.registry, &key);
        open_and_stop(&no_retention(&rig).await, &key).await;
        assert_eq!(
            rig.registry
                .publish_closed_bind(proof, || panic!("publication after stop"))
                .err(),
            Some(OwnerPayerReply::NotAccepted)
        );
    }
}

#[tokio::test]
async fn neither_stop_entry_allows_publication_even_before_the_task_polls_stop() {
    for stop_kind in STOPS {
        let rig = Rig::new(
            "closed-bind-stop-wins-publication",
            Duration::from_secs(600),
        )
        .await;
        let key = rig.key("closed");
        let (proof, _) = live_confirmation(&rig, &key).await;
        stop_kind.begin_if_direct(&rig.registry);
        let mut stop = std::pin::pin!(rig
            .registry
            .stop_and_seal_with_budget(Duration::ZERO, EVENT_HANG_GUARD));
        assert!(futures::poll!(&mut stop).is_pending());
        assert!(rig.registry.stopping_signal().is_cancelled());
        assert_held(&rig.registry, &key);
        assert_eq!(
            rig.registry
                .publish_closed_bind(proof, || panic!("publication after stop"))
                .err(),
            Some(OwnerPayerReply::NotAccepted)
        );
        assert!(bounded(stop).await);
        assert_released(&rig.registry, &key);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn publication_that_wins_against_either_stop_still_counts_until_guard_release() {
    for stop_kind in STOPS {
        let rig = Rig::new(
            "closed-bind-publication-wins-stop",
            Duration::from_secs(600),
        )
        .await;
        let key = rig.key("closed");
        let (proof, _) = live_confirmation(&rig, &key).await;
        let (inserting, claimed) = oneshot::channel();
        let (resume, insert_now) = mpsc::channel();
        let (dropping, drop_now) = held_cut(&rig, Probe::ReleaseLease);
        let registry = rig.registry.clone();
        let publication = tokio::task::spawn_blocking(move || {
            registry.publish_closed_bind(proof, || {
                inserting.send(()).unwrap();
                insert_now.recv_timeout(EVENT_HANG_GUARD).unwrap();
                23
            })
        });
        bounded(claimed).await.unwrap();
        let registry = rig.registry.clone();
        let (starting, started) = oneshot::channel();
        let stop = tokio::task::spawn_blocking(move || {
            starting.send(()).unwrap();
            stop_kind.begin_if_direct(&registry);
            tokio::runtime::Handle::current()
                .block_on(registry.stop_and_seal_with_budget(Duration::ZERO, EVENT_HANG_GUARD))
        });
        bounded(started).await.unwrap();
        let stopping = rig.registry.stopping_signal();
        assert!(
            !stopping.is_cancelled(),
            "stop cannot enter during the synchronized insertion"
        );
        resume.send(()).unwrap();
        let (replaced, receipt) = bounded(publication).await.unwrap().unwrap();
        assert_eq!(replaced, 23);
        bounded(dropping).await.unwrap();
        bounded(stopping.cancelled()).await;
        assert!(rig.registry.shutdown_report().is_none());
        assert_held(&rig.registry, &key);
        drop_now.send(()).unwrap();
        bounded(receipt.wait()).await.unwrap();
        assert!(bounded(stop).await.unwrap());
        assert_released(&rig.registry, &key);
    }
}
