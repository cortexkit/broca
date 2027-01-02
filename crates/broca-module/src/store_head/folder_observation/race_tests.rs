use super::{tests::*, *};
use std::sync::Mutex;
use tokio::sync::oneshot;

type Pause = (oneshot::Sender<()>, oneshot::Receiver<()>);

fn pause() -> (
    Mutex<Option<Pause>>,
    oneshot::Receiver<()>,
    oneshot::Sender<()>,
) {
    let (arrive, arrived) = oneshot::channel();
    let (resume, waiter) = oneshot::channel();
    (Mutex::new(Some((arrive, waiter))), arrived, resume)
}

async fn reached(arrived: oneshot::Receiver<()>, description: &str) {
    broca_test_support::wait_for(description, arrived, || "barrier not reached".into())
        .await
        .unwrap();
}

#[tokio::test]
async fn live_conflict_marks_older_or_contradictory_stamps_but_spares_newer_or_identical() {
    for (winner_epoch, loser_epoch, same_path, usable) in [
        (7, 7, false, false),
        (7, 8, false, false),
        (8, 7, false, true),
        (7, 7, true, true),
    ] {
        let rig = Rig::new().await;
        let old = rig.dir("winner");
        let different = rig.dir("loser");
        let loser = if same_path { &old } else { &different };
        let delayed = rig.begin().await;
        rig.record_path(winner_epoch, &old).await;
        assert_eq!(
            rig.kernel
                .finish(delayed, live(loser_epoch, Some(loser)), Start::Existing)
                .await,
            Err(Refusal::Retry)
        );
        let row = rig.row().await;
        assert_eq!(row.value.history, StoredHistory::Had);
        assert_eq!(row.value.minimum_epoch, loser_epoch);
        let stamp = row.value.stamp.unwrap();
        assert_eq!(stamp.epoch, winner_epoch);
        assert_eq!(stamp.workdir.as_ref(), Some(&old));
        assert_eq!(stamp.usable, usable);
        assert_eq!(
            rig.offline().await,
            if usable {
                Ok(Selected::Path(old.clone()))
            } else {
                Err(Refusal::Wait)
            }
        );
        if !same_path && loser_epoch <= winner_epoch {
            assert_eq!(
                rig.answer(live(loser_epoch, Some(loser)), Start::Existing)
                    .await,
                Err(Refusal::Unverifiable)
            );
            assert_eq!(rig.row().await.value.stamp.unwrap().usable, usable);
            rig.record_path(winner_epoch, &old).await;
        } else {
            rig.record_path(loser_epoch, loser).await;
        }
    }

    let rig = Rig::new().await;
    let path = rig.dir("heard");
    let delayed = rig.begin().await;
    assert_eq!(
        rig.answer(live(7, None), Start::Existing).await,
        Err(Refusal::Wait)
    );
    assert_eq!(rig.row().await.value.history, StoredHistory::Unknown);
    assert_eq!(
        rig.kernel
            .finish(delayed, live(7, Some(&path)), Start::Existing)
            .await,
        Err(Refusal::Retry)
    );
    let row = rig.row().await;
    assert_eq!(row.value.history, StoredHistory::Had);
    assert!(!row.value.stamp.unwrap().usable);
    rig.record_path(8, &path).await;
}

#[tokio::test]
async fn pending_conflict_raises_floor_and_same_epoch_restrictions_survive_a_race() {
    let rig = Rig::new().await;
    let path = rig.dir("old");
    let delayed = rig.begin().await;
    rig.record_path(7, &path).await;
    assert_eq!(
        rig.kernel
            .finish(delayed, pending(8, &path), Start::Existing)
            .await,
        Err(Refusal::Retry)
    );
    let row = rig.row().await;
    assert_eq!(row.value.minimum_epoch, 8);
    assert!(!row.value.stamp.unwrap().usable);
    assert_eq!(
        rig.answer(live(7, Some(&path)), Start::Existing).await,
        Err(Refusal::Unverifiable)
    );
    rig.record_path(8, &path).await;

    for restriction in [
        FolderObservation::Ended { epoch: Some(8) },
        pending(8, &path),
    ] {
        assert_eq!(
            rig.answer(pending(8, &path), Start::Existing).await,
            Ok(Selected::Path(path.clone()))
        );
        let delayed = rig.begin().await;
        rig.record_path(8, &path).await;
        assert_eq!(
            rig.kernel
                .finish(delayed, restriction, Start::Existing)
                .await,
            Err(Refusal::Retry)
        );
        assert!(!rig.row().await.value.stamp.unwrap().usable);
        assert_eq!(rig.offline().await, Err(Refusal::Wait));
        rig.record_path(8, &path).await;
    }
}

#[tokio::test]
async fn delayed_live_cannot_cross_revocation_even_when_nothing_was_usable() {
    let rig = Rig::new().await;
    let path = rig.dir("owner");
    let delayed = rig.begin().await;
    let undated = FolderObservation::Ended { epoch: None };
    assert_eq!(
        rig.answer(undated, Start::Existing).await,
        Err(Refusal::Ended { epoch: None })
    );
    assert!(rig.row().await.value.stamp.is_none());
    assert_eq!(
        rig.kernel
            .finish(delayed, live(7, Some(&path)), Start::Existing)
            .await,
        Err(Refusal::Retry)
    );
    assert_eq!(rig.offline().await, Err(Refusal::Wait));
    rig.record_path(7, &path).await;

    for (barrier, answer) in [
        (
            FolderObservation::Ended { epoch: Some(7) },
            Err(Refusal::Ended { epoch: Some(7) }),
        ),
        (pending(7, &path), Ok(Selected::Path(path.clone()))),
    ] {
        assert_eq!(
            rig.answer(pending(7, &path), Start::Existing).await,
            Ok(Selected::Path(path.clone()))
        );
        let delayed = rig.begin().await;
        assert_eq!(delayed.row.as_ref().unwrap().value.minimum_epoch, 7);
        assert_eq!(rig.answer(barrier, Start::Existing).await, answer);
        assert_ne!(rig.row().await.revision, delayed.revision().unwrap());
        assert_eq!(
            rig.kernel
                .finish(delayed, live(7, Some(&path)), Start::Existing)
                .await,
            Err(Refusal::Retry)
        );
        assert_eq!(rig.offline().await, Err(Refusal::Wait));
        rig.record_path(7, &path).await;
    }

    let delayed = rig.begin().await;
    assert_eq!(
        rig.answer(FolderObservation::Ended { epoch: Some(7) }, Start::Existing)
            .await,
        Err(Refusal::Ended { epoch: Some(7) })
    );
    assert_eq!(
        rig.kernel
            .finish(delayed, live(7, Some(&path)), Start::Existing)
            .await,
        Err(Refusal::Retry)
    );
    assert_eq!(rig.offline().await, Err(Refusal::Wait));
    rig.record_path(7, &path).await;
}

#[tokio::test]
async fn dropped_conflict_waiter_still_revokes_before_invalidation_can_run() {
    let mut rig = Rig::new().await;
    let old = rig.dir("old");
    let other = rig.dir("other");
    let delayed = rig.begin().await;
    rig.record_path(7, &old).await;
    let (gate, arrived, resume) = pause();
    let store = rig.kernel.store.clone();
    let identity = rig.identity.clone();
    rig.kernel.write_hook = Some(Arc::new(move |point| {
        if point == Point::FallbackRead {
            let (arrive, waiter) = gate.lock().unwrap().take().unwrap();
            arrive.send(()).unwrap();
            let _ = futures::executor::block_on(waiter);
        } else if point == Point::Invalidate {
            let row = read_row(&store, &identity)
                .map_err(Refusal::from)
                .unwrap()
                .unwrap();
            assert_eq!(row.value.minimum_epoch, 8);
            assert_eq!(row.value.history, StoredHistory::Had);
            assert!(!row.value.stamp.unwrap().usable);
        }
        Ok(())
    }));
    let kernel = rig.kernel.clone();
    let task = tokio::spawn(async move {
        kernel
            .finish(delayed, live(8, Some(&other)), Start::Existing)
            .await
    });
    reached(arrived, "conflict fallback").await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    {
        let invalidation = rig.kernel.invalidate(&rig.lifetime);
        futures::pin_mut!(invalidation);
        assert!(futures::poll!(&mut invalidation).is_pending());
        assert_eq!(
            rig.lifetime.shared.fence.in_flight.load(Ordering::Acquire),
            2
        );
        resume.send(()).unwrap();
        assert!(
            broca_test_support::wait_for("queued invalidation", invalidation, || {
                "write still in flight".into()
            })
            .await
            .unwrap()
        );
    }
    let rig = rig.reopen().await;
    assert_eq!(rig.offline().await, Err(Refusal::Wait));
    rig.record_path(7, &old).await;
}

#[tokio::test]
async fn invalidation_retires_absent_and_conflicting_tickets_without_recreating_rows() {
    let rig = Rig::new().await;
    let path = rig.dir("live");
    let absent = rig.begin().await;
    assert!(!rig.kernel.invalidate(&rig.lifetime).await.unwrap());
    assert_eq!(
        rig.kernel
            .finish(absent, live(7, Some(&path)), Start::Existing)
            .await,
        Err(Refusal::Retry)
    );
    let rig = rig.reopen().await;
    assert!(rig.begin().await.row.is_none());
    let conflict = rig.begin().await;
    rig.record_path(7, &path).await;
    assert!(rig.kernel.invalidate(&rig.lifetime).await.unwrap());
    assert_eq!(
        rig.kernel
            .finish(conflict, pending(8, &path), Start::Existing)
            .await,
        Err(Refusal::Retry)
    );
    let rig = rig.reopen().await;
    assert!(rig.begin().await.row.is_none());
    assert_eq!(rig.offline().await, Err(Refusal::Wait));
    rig.record_path(7, &path).await;
}

#[tokio::test]
async fn changed_revision_during_probe_retries_both_positive_and_negative_results() {
    for exists in [true, false] {
        let rig = Rig::new().await;
        let path = if exists {
            rig.dir("old")
        } else {
            rig.path.with_file_name("absent")
        };
        let fresh = rig.dir("fresh");
        let (gate, arrived, resume) = pause();
        let mut kernel = rig.kernel.clone();
        kernel.probe_hook = Some(Arc::new(move |probe| {
            let (arrive, waiter) = gate.lock().unwrap().take().unwrap();
            Box::pin(async move {
                assert_eq!(
                    probe,
                    if exists {
                        FolderProbe::Usable
                    } else {
                        FolderProbe::Missing
                    }
                );
                arrive.send(()).unwrap();
                let _ = waiter.await;
                probe
            })
        }));
        let ticket = rig.begin().await;
        let probing = tokio::spawn(async move {
            kernel
                .finish(ticket, live(7, Some(&path)), Start::Existing)
                .await
        });
        reached(arrived, "directory probe").await;
        rig.record_path(8, &fresh).await;
        resume.send(()).unwrap();
        assert_eq!(probing.await.unwrap(), Err(Refusal::Retry));
        assert_eq!(rig.offline().await, Ok(Selected::Path(fresh)));
    }
}
