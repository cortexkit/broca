use super::{tests::*, *};

fn mark(answer_epoch: Option<u64>, target: FolderMarkTarget) -> FolderMark {
    FolderMark {
        answer_epoch,
        target,
    }
}

fn revoke(store: &SqliteStore, id: &FolderIdentity, mark: FolderMark) -> FolderRevocation {
    applied(store.revoke_folder_observation(
        id,
        FolderRevoke {
            mark: Some(mark),
            ..Default::default()
        },
    ))
}

#[test]
fn revoke_uses_the_prior_floor_and_applies_other_inputs_when_mark_is_stale() {
    let (_, store) = fixture("partial-revoke");
    let id = identity();
    let revision = install(&store, &id, None, update(8, stamp(10, false, None, true)));
    let before = changes(&store);
    let stale = mark(Some(9), FolderMarkTarget::Any);
    assert_eq!(
        revoke(&store, &id, stale),
        FolderRevocation {
            revisions: FolderRevisions {
                before: Some(revision),
                after: Some(revision)
            },
            mark_stale: true,
        }
    );
    assert_eq!(changes(&store), before);
    assert!(present(&store, &id).value.stamp.unwrap().usable);
    let partial = applied(store.revoke_folder_observation(
        &id,
        FolderRevoke {
            minimum_epoch: Some(12),
            mark: Some(stale),
            heard_folder: true,
        },
    ));
    assert!(partial.mark_stale);
    assert!(partial.revisions.wrote());
    assert_eq!(partial.revisions.before, Some(revision));
    let row = present(&store, &id);
    assert_eq!(partial.revisions.after, Some(row.revision));
    assert_eq!(
        row.value,
        FolderValue {
            minimum_epoch: 12,
            stamp: Some(stamp(10, false, None, true)),
            history: FolderHistory::Had
        }
    );
    let below_minimum = revoke(&store, &id, mark(Some(11), FolderMarkTarget::Any));
    assert!(below_minimum.mark_stale);
    assert!(!below_minimum.revisions.wrote());
    assert_eq!(present(&store, &id), row);

    let accepted = applied(store.revoke_folder_observation(
        &id,
        FolderRevoke {
            minimum_epoch: Some(15),
            mark: Some(mark(Some(12), FolderMarkTarget::Any)),
            heard_folder: false,
        },
    ));
    assert!(!accepted.mark_stale);
    assert!(accepted.revisions.wrote());
    assert_eq!(
        present(&store, &id).value,
        FolderValue {
            minimum_epoch: 15,
            stamp: Some(stamp(10, false, None, false)),
            history: FolderHistory::Had
        }
    );
}

#[test]
fn conditional_and_undated_marks_preserve_or_revoke_the_right_stamp() {
    let (_, store) = fixture("conditional");
    let id = identity();
    let live = update(9, stamp(10, true, Some(workdir("live")), true));
    let revision = install(&store, &id, None, live.clone());
    let before = changes(&store);
    for noop in [
        FolderRevoke::default(),
        FolderRevoke {
            minimum_epoch: Some(8),
            ..Default::default()
        },
        FolderRevoke {
            mark: Some(mark(Some(10), FolderMarkTarget::OlderThan(10))),
            ..Default::default()
        },
    ] {
        let result = applied(store.revoke_folder_observation(&id, noop));
        assert_eq!(
            result,
            FolderRevocation {
                revisions: FolderRevisions {
                    before: Some(revision),
                    after: Some(revision)
                },
                mark_stale: false
            }
        );
    }
    assert_eq!(changes(&store), before);
    assert!(present(&store, &id).value.stamp.unwrap().usable);
    let revoked = revoke(&store, &id, mark(None, FolderMarkTarget::OlderThan(11)));
    assert!(!revoked.mark_stale);
    assert!(revoked.revisions.wrote());
    assert!(!present(&store, &id).value.stamp.unwrap().usable);
    let fresh = install(&store, &id, revoked.revisions.after, live);
    assert!(present(&store, &id).value.stamp.unwrap().usable);
    let undated = revoke(&store, &id, mark(None, FolderMarkTarget::Any));
    assert!(!undated.mark_stale);
    assert_eq!(undated.revisions.before, Some(fresh));
    assert!(!present(&store, &id).value.stamp.unwrap().usable);
}

#[test]
fn unconditional_revoke_is_a_revision_barrier_even_without_a_stamp() {
    let (_, store) = fixture("barrier");
    let id = identity();
    let any = mark(None, FolderMarkTarget::Any);
    let absent_noop = applied(store.revoke_folder_observation(&id, FolderRevoke::default()));
    assert!(!absent_noop.revisions.wrote());
    assert_eq!(absent_noop.revisions.after, None);
    assert!(!table_exists(&lock_connection(&store.conn).unwrap()).unwrap());
    let first = revoke(&store, &id, any);
    assert!(!first.mark_stale);
    assert!(first.revisions.wrote());
    assert_eq!(first.revisions.before, None);
    assert_eq!(present(&store, &id).value, FolderValue::default());
    let value = update(7, stamp(7, true, Some(workdir("live")), true));
    assert_eq!(
        store
            .compare_replace_folder_observation(&id, None, value.clone())
            .unwrap(),
        FolderWrite::Refused(FolderRefusal::RevisionConflict)
    );
    install(&store, &id, first.revisions.after, value.clone());
    let second = revoke(&store, &id, any);
    let before = present(&store, &id);
    assert!(!before.value.stamp.as_ref().unwrap().usable);
    let third = revoke(&store, &id, any);
    assert!(!third.mark_stale);
    assert!(third.revisions.wrote());
    assert_eq!(third.revisions.before, second.revisions.after);
    assert_eq!(present(&store, &id).value, before.value);
    assert_eq!(
        store
            .compare_replace_folder_observation(&id, second.revisions.after, value.clone())
            .unwrap(),
        FolderWrite::Refused(FolderRefusal::RevisionConflict)
    );
    install(&store, &id, third.revisions.after, value);
    assert!(present(&store, &id).value.stamp.unwrap().usable);
}

#[test]
fn folderless_confirmation_and_folder_history_are_monotonic() {
    let (_, store) = fixture("history");
    for heard in [false, true] {
        let mut id = identity();
        id.bind.session = format!("history-{heard}");
        let folderless = update(7, stamp(7, false, None, true));
        let start = install(&store, &id, None, folderless);
        assert_eq!(present(&store, &id).value.history, FolderHistory::Unknown);
        let never = applied(store.confirm_folderless_start(&id, start));
        assert!(never.wrote());
        assert_eq!(present(&store, &id).value.history, FolderHistory::Never);
        let before = changes(&store);
        assert_eq!(
            store.confirm_folderless_start(&id, start).unwrap(),
            FolderWrite::Refused(FolderRefusal::RefusedConfirmation)
        );
        let same = applied(store.confirm_folderless_start(&id, never.after.unwrap()));
        assert_eq!(
            same,
            FolderRevisions {
                before: never.after,
                after: never.after
            }
        );
        assert_eq!(changes(&store), before);
        let newer = update(7, stamp(8, false, None, true));
        let accepted = install(&store, &id, never.after, newer);
        assert_eq!(present(&store, &id).value.history, FolderHistory::Never);

        let had = if heard {
            applied(store.revoke_folder_observation(
                &id,
                FolderRevoke {
                    heard_folder: true,
                    ..Default::default()
                },
            ))
            .revisions
            .after
            .unwrap()
        } else {
            install(
                &store,
                &id,
                Some(accepted),
                update(7, stamp(9, true, Some(workdir("had")), true)),
            )
        };
        assert_eq!(present(&store, &id).value.history, FolderHistory::Had);
        let folderless_again = update(7, stamp(10, false, None, true));
        let latest = install(&store, &id, Some(had), folderless_again.clone());
        assert_eq!(
            store.confirm_folderless_start(&id, latest).unwrap(),
            FolderWrite::Refused(FolderRefusal::RefusedConfirmation)
        );
        assert_eq!(install(&store, &id, Some(latest), folderless_again), latest);
        assert_eq!(present(&store, &id).value.history, FolderHistory::Had);
    }
}

#[test]
fn confirmation_requires_a_current_usable_folderless_non_head_stamp() {
    let (_, store) = fixture("confirm-shape");
    for (number, stamp_value) in [
        None,
        Some(stamp(7, true, None, true)),
        Some(stamp(7, false, None, false)),
        Some(stamp(7, false, Some(workdir("has-folder")), true)),
    ]
    .into_iter()
    .enumerate()
    {
        let mut id = identity();
        id.bind.session = format!("confirm-{number}");
        let revision = install(
            &store,
            &id,
            None,
            FolderUpdate {
                minimum_epoch: 7,
                stamp: stamp_value,
                heard_folder: false,
            },
        );
        let row = present(&store, &id);
        assert_eq!(
            store.confirm_folderless_start(&id, revision).unwrap(),
            FolderWrite::Refused(FolderRefusal::RefusedConfirmation)
        );
        assert_eq!(present(&store, &id), row);
        let address = session_addr(&id.bind);
        assert!(applied(
            store.invalidate_folder_observation(&address, &id.bind)
        ));
        assert_eq!(
            store.confirm_folderless_start(&id, revision).unwrap(),
            FolderWrite::Refused(FolderRefusal::RefusedConfirmation)
        );
        let good = install(&store, &id, None, update(7, stamp(8, false, None, true)));
        assert!(applied(store.confirm_folderless_start(&id, good)).wrote());
        assert_eq!(present(&store, &id).value.history, FolderHistory::Never);
    }
}

#[test]
fn confirmation_refuses_stamp_below_current_floor() {
    let (_, store) = fixture("confirm-floor");
    let id = identity();
    let old_stamp = stamp(7, false, None, true);
    let accepted = install(&store, &id, None, update(7, old_stamp.clone()));
    let raised = applied(store.revoke_folder_observation(
        &id,
        FolderRevoke {
            minimum_epoch: Some(8),
            ..Default::default()
        },
    ));
    let before = present(&store, &id);
    assert_eq!(raised.revisions.before, Some(accepted));
    assert_eq!(raised.revisions.after, Some(before.revision));
    assert_ne!(before.revision, accepted);
    assert_eq!(before.value.minimum_epoch, 8);
    assert_eq!(before.value.stamp, Some(old_stamp));
    assert_eq!(before.value.history, FolderHistory::Unknown);

    assert_eq!(
        store
            .confirm_folderless_start(&id, before.revision)
            .unwrap(),
        FolderWrite::Refused(FolderRefusal::RefusedConfirmation)
    );
    assert_eq!(present(&store, &id), before);

    let at_floor = install(
        &store,
        &id,
        Some(before.revision),
        update(8, stamp(8, false, None, true)),
    );
    assert!(applied(store.confirm_folderless_start(&id, at_floor)).wrote());
    assert_eq!(present(&store, &id).value.history, FolderHistory::Never);
}
