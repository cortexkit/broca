use super::{tests::*, *};
use rusqlite::Connection;
use std::path::Path;

fn reject_commit(writer: &Connection, event: &str) {
    writer
        .execute_batch(&format!(
            "CREATE TABLE IF NOT EXISTS folder_test_parent(id INTEGER PRIMARY KEY);
         CREATE TABLE IF NOT EXISTS folder_test_child(parent INTEGER
           REFERENCES folder_test_parent(id) DEFERRABLE INITIALLY DEFERRED);
         CREATE TRIGGER reject_folder_commit AFTER {event} ON session_folder_observations
         BEGIN INSERT INTO folder_test_child VALUES (1); END;"
        ))
        .unwrap();
}

fn allow_commit(writer: &Connection) {
    writer
        .execute_batch("DROP TRIGGER reject_folder_commit")
        .unwrap();
}

async fn ticket_before_failed_write_and_recovery(rig: &Rig, old: &Path) -> Ticket {
    rig.record_path(7, old).await;
    let delayed = rig.begin().await;
    let rejected = rig.dir("rejected");
    let writer = rig.writer();
    reject_commit(&writer, "UPDATE");
    assert_eq!(
        rig.answer(live(8, Some(&rejected)), Start::Existing).await,
        Err(Refusal::Retry)
    );
    assert_ne!(rig.begin().await.generation, delayed.generation);
    assert_eq!(rig.offline().await, Err(Refusal::Wait));
    allow_commit(&writer);
    drop(writer);
    rig.record_path(7, old).await;
    assert_eq!(rig.offline().await, Ok(Selected::Path(old.to_owned())));
    delayed
}

async fn delayed_end_revokes_after_recovery(epoch: Option<u64>) {
    let rig = Rig::new().await;
    let old = rig.dir("old");
    let delayed = ticket_before_failed_write_and_recovery(&rig, &old).await;
    let before = rig.row().await;
    assert_eq!(
        rig.kernel
            .finish(delayed, FolderObservation::Ended { epoch }, Start::Existing)
            .await,
        Err(Refusal::Retry)
    );
    let after = rig.row().await;
    assert!(
        !after.value.stamp.unwrap().usable,
        "the delayed end must revoke the stamp"
    );
    assert_ne!(after.revision, before.revision);
    assert_eq!(after.value.minimum_epoch, before.value.minimum_epoch);
    assert_eq!(rig.offline().await, Err(Refusal::Wait));
    rig.record_path(7, &old).await;
}

#[tokio::test]
async fn older_generation_dated_end_revokes_same_epoch_after_recovery() {
    delayed_end_revokes_after_recovery(Some(7)).await;
}

#[tokio::test]
async fn older_generation_undated_end_revokes_after_recovery() {
    delayed_end_revokes_after_recovery(None).await;
}

#[tokio::test]
async fn older_generation_unavailable_end_revokes_older_stamp_after_recovery() {
    let rig = Rig::new().await;
    let old = rig.dir("old");
    let delayed = ticket_before_failed_write_and_recovery(&rig, &old).await;
    assert_eq!(
        rig.kernel
            .finish(
                delayed,
                FolderObservation::Unavailable {
                    ended_epoch: Some(8)
                },
                Start::Existing
            )
            .await,
        Err(Refusal::Retry)
    );
    let value = rig.row().await.value;
    assert_eq!(value.minimum_epoch, 8);
    assert!(
        !value.stamp.unwrap().usable,
        "the delayed lower bound must revoke the older stamp"
    );
    assert_eq!(rig.offline().await, Err(Refusal::Wait));
    rig.record_path(8, &old).await;
}

#[tokio::test]
async fn older_generation_dated_end_spares_newer_stamp_after_recovery() {
    let rig = Rig::new().await;
    let old = rig.dir("old");
    let new = rig.dir("new");
    let delayed = ticket_before_failed_write_and_recovery(&rig, &old).await;
    rig.record_path(9, &new).await;
    let before = rig.begin().await;
    assert_eq!(
        rig.kernel
            .finish(
                delayed,
                FolderObservation::Ended { epoch: Some(8) },
                Start::Existing
            )
            .await,
        Err(Refusal::Retry)
    );
    let after = rig.begin().await;
    assert_eq!(after.generation, before.generation);
    assert_eq!(
        after.row.unwrap().value.stamp,
        before.row.unwrap().value.stamp
    );
    assert_eq!(rig.offline().await, Ok(Selected::Path(new)));
}

#[tokio::test]
async fn unacknowledged_live_and_end_fence_silence_and_old_tickets_until_fresh_evidence() {
    for ended in [false, true] {
        let rig = Rig::new().await;
        let old = rig.dir("old");
        let new = rig.dir("new");
        rig.record_path(7, &old).await;
        let delayed = rig.begin().await;
        let before = delayed.row.clone().unwrap();
        let writer = rig.writer();
        reject_commit(&writer, "UPDATE");
        let store = rig.kernel.store.clone();
        let identity = rig.identity.clone();
        assert_eq!(
            spawn_blocking(move || store.revoke_folder_observation(
                &identity,
                FolderRevoke {
                    minimum_epoch: Some(8),
                    ..FolderRevoke::default()
                }
            ))
            .await
            .unwrap(),
            Err(FolderStoreError::Commit)
        );
        let observation = if ended {
            FolderObservation::Ended { epoch: Some(8) }
        } else {
            live(8, Some(&new))
        };
        assert_eq!(
            rig.answer(observation, Start::Existing).await,
            Err(Refusal::Retry)
        );
        assert_eq!(rig.row().await, before);
        let failed = rig.begin().await;
        assert_ne!(failed.generation, delayed.generation);
        assert_eq!(failed.heard_folder, !ended);
        assert_eq!(rig.offline().await, Err(Refusal::Wait));
        allow_commit(&writer);
        drop(writer);

        // The lease owns the physical lifetime, not a database connection. Reopen the store
        // while keeping the old ticket and the caller's ownership of that same lifetime.
        let Rig {
            path,
            identity,
            kernel,
            lifetime,
        } = rig;
        drop(kernel);
        let kernel = Kernel::open(path.clone()).await.unwrap();
        let rig = Rig {
            path,
            identity,
            kernel,
            lifetime,
        };
        assert_eq!(rig.offline().await, Err(Refusal::Wait));
        assert_eq!(
            rig.answer(
                FolderObservation::Unavailable {
                    ended_epoch: Some(8)
                },
                Start::Existing
            )
            .await,
            Err(Refusal::Wait)
        );
        assert_eq!(rig.row().await.value.minimum_epoch, 8);
        assert_eq!(rig.offline().await, Err(Refusal::Wait));
        rig.record_path(8, &new).await;
        assert_eq!(rig.offline().await, Ok(Selected::Path(new.clone())));
        assert_eq!(rig.begin().await.generation, failed.generation);
        assert_eq!(
            rig.kernel
                .finish(delayed, live(9, Some(&old)), Start::Existing)
                .await,
            Err(Refusal::Retry)
        );
        let restricted = rig.row().await.value;
        assert_eq!(restricted.minimum_epoch, 9);
        let stamp = restricted.stamp.unwrap();
        assert_eq!(stamp.epoch, 8);
        assert_eq!(stamp.workdir, Some(new));
        assert!(!stamp.usable);
        assert_eq!(rig.offline().await, Err(Refusal::Wait));
        rig.record_path(9, &old).await;
    }
}

#[tokio::test]
async fn failure_survives_dropping_all_handles_and_failed_invalidation_also_fences() {
    let rig = Rig::new().await;
    let dir = rig.dir("durable");
    rig.record_path(7, &dir).await;
    let generation = rig.begin().await.generation;
    let writer = rig.writer();
    reject_commit(&writer, "DELETE");
    assert_eq!(
        rig.kernel.invalidate(&rig.lifetime).await,
        Err(Refusal::Retry)
    );
    assert!(rig.row().await.value.stamp.unwrap().usable);
    allow_commit(&writer);
    drop(writer);
    let rig = rig.reopen().await;
    assert_ne!(rig.begin().await.generation, generation);
    assert_eq!(rig.offline().await, Err(Refusal::Wait));
    rig.record_path(7, &dir).await;
    assert_eq!(rig.offline().await, Ok(Selected::Path(dir.clone())));

    let writer = rig.writer();
    reject_commit(&writer, "UPDATE");
    assert_eq!(
        rig.answer(live(9, Some(&dir)), Start::Existing).await,
        Err(Refusal::Retry)
    );
    let failed = rig.begin().await;
    let generation = failed.generation;
    assert!(failed.heard_folder);
    drop(failed);
    allow_commit(&writer);
    drop(writer);
    let rig = rig.reopen().await;
    let reopened = rig.begin().await;
    assert_eq!(reopened.generation, generation);
    assert!(reopened.heard_folder);
    drop(reopened);
    assert_eq!(rig.offline().await, Err(Refusal::Wait));
    assert!(rig.kernel.invalidate(&rig.lifetime).await.unwrap());
    let rig = rig.reopen().await;
    let cleared = rig.begin().await;
    assert_eq!(cleared.generation, generation);
    assert!(!cleared.heard_folder);
    assert!(cleared.row.is_none());
    assert_eq!(rig.offline().await, Err(Refusal::Wait));
    rig.record_path(7, &dir).await;
}

#[tokio::test]
async fn failed_conflict_read_marks_generation_and_heard_folder_but_success_does_not() {
    for read_fails in [false, true] {
        let rig = Rig::new().await;
        let old = rig.dir("old");
        let other = rig.dir("other");
        let delayed = rig.begin().await;
        let generation = delayed.generation;
        rig.record_path(7, &old).await;
        let mut kernel = rig.kernel.clone();
        if read_fails {
            kernel.write_hook = Some(Arc::new(|point| {
                if point == Point::FallbackRead {
                    Err(FolderStoreError::Sqlite)
                } else {
                    Ok(())
                }
            }));
        }
        assert_eq!(
            kernel
                .finish(delayed, live(7, Some(&other)), Start::Existing)
                .await,
            Err(Refusal::Retry)
        );
        let ticket = rig.begin().await;
        assert_eq!(ticket.generation != generation, read_fails);
        assert_eq!(ticket.heard_folder, read_fails);
        assert_eq!(ticket.row.unwrap().value.stamp.unwrap().usable, read_fails);
        assert_eq!(rig.offline().await, Err(Refusal::Wait));
        rig.record_path(7, &old).await;
        assert_eq!(rig.row().await.value.history, StoredHistory::Had);
        assert!(!rig.begin().await.heard_folder);
        assert_eq!(rig.offline().await, Ok(Selected::Path(old)));
    }
}

#[tokio::test]
async fn failed_first_workdir_prevents_folderless_confirmation_and_overrides_unknown_or_never() {
    for start in [Start::New, Start::Existing] {
        let rig = Rig::new().await;
        let dir = rig.dir("first-folder");
        let initial = folderless_revision(rig.answer(live(7, None), Start::New).await);
        if start == Start::Existing {
            rig.kernel.confirm(&rig.lifetime, initial).await.unwrap();
            assert_eq!(rig.row().await.value.history, StoredHistory::Never);
        } else {
            assert_eq!(rig.row().await.value.history, StoredHistory::Unknown);
        }
        let before = rig.row().await;
        let writer = rig.writer();
        reject_commit(&writer, "UPDATE");
        assert_eq!(
            rig.answer(live(8, Some(&dir)), start).await,
            Err(Refusal::Retry)
        );
        assert_eq!(rig.row().await, before);
        allow_commit(&writer);
        drop(writer);

        let mut kernel = rig.kernel.clone();
        kernel.write_hook = Some(Arc::new(|point| {
            assert!(point != Point::Confirm, "confirmation reached the store");
            Ok(())
        }));
        let failure = rig.begin().await;
        assert!(failure.heard_folder);
        assert_eq!(
            kernel.confirm(&rig.lifetime, before.revision).await,
            Err(Refusal::Store(FolderRefusal::RefusedConfirmation))
        );
        assert_eq!(rig.row().await, before);
        let unchanged = rig.begin().await;
        assert_eq!(unchanged.generation, failure.generation);
        assert!(unchanged.heard_folder);
        assert_eq!(rig.answer(live(7, None), start).await, Err(Refusal::Wait));
        let after = rig.row().await;
        assert_eq!(after.value.history, StoredHistory::Had);
        assert_eq!(after.value.stamp, before.value.stamp);
        assert!(!rig.begin().await.heard_folder);
        rig.record_path(8, &dir).await;
    }
}

#[tokio::test]
async fn unknown_write_outcome_fences_without_poisoning_the_bind() {
    let rig = Rig::new().await;
    let old = rig.dir("old");
    let new = rig.dir("new");
    rig.record_path(7, &old).await;
    let delayed = rig.begin().await;
    let before = delayed.generation;
    let mut kernel = rig.kernel.clone();
    kernel.write_hook = Some(Arc::new(|point| {
        assert!(
            point != Point::Compare,
            "synthetic loss of the write outcome"
        );
        Ok(())
    }));
    assert_eq!(
        kernel
            .finish(delayed, live(8, Some(&new)), Start::Existing)
            .await,
        Err(Refusal::Retry)
    );
    let ticket = rig.begin().await;
    assert_ne!(ticket.generation, before);
    assert!(ticket.heard_folder);
    assert_eq!(rig.offline().await, Err(Refusal::Wait));
    rig.record_path(8, &new).await;
    assert_eq!(rig.offline().await, Ok(Selected::Path(new)));
}
