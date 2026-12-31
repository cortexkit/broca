use super::*;
use crate::store_replacement::evidence::{RECEIPT_NAME, SENTINEL_NAME, SENTINEL_TEMP};
use crate::store_replacement::paths::identity;

const BEFORE_DIRECTORY_SYNC: &str = "before private directory root sync";
const BEFORE_RETRY_SYNC: &str = "before return retry sync";
const AFTER_RETRY_SYNC: &str = "after return retry sync";

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Publish {
    CreatedTemp,
    WroteTemp,
    SyncedTemp,
    Renamed,
    Synced,
}

impl Publish {
    const ALL: [Self; 5] = [
        Self::CreatedTemp,
        Self::WroteTemp,
        Self::SyncedTemp,
        Self::Renamed,
        Self::Synced,
    ];

    fn boundary(self, name: &'static str) -> Boundary {
        Boundary::Record(
            match self {
                Self::CreatedTemp => "temporary created",
                Self::WroteTemp => "temporary written",
                Self::SyncedTemp => "temporary synced",
                Self::Renamed => "record renamed",
                Self::Synced => "record synced",
            },
            name,
        )
    }
}

// The order describes the disk state expected at each interruption, independent
// of the observer's event stream. A reordered write must fail the layout checks.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Cut {
    Progress,
    CreatedDirectory,
    SyncedDirectory,
    Preparing(Publish),
    CreatedSentinelTemp,
    WroteSentinelTemp,
    SyncedSentinelTemp,
    LinkedSentinel,
    BeforeSentinelRootSync,
    SyncedSentinelRoot,
    UnlinkedSentinelTemp,
    SyncedSentinel,
    Undoing(Publish),
    BeforeHandoff,
    MovedOriginal,
    SyncedHandoffDestination,
    SyncedHandoffSource,
    Staged(Publish),
    BeforeAnswer,
}

impl Cut {
    async fn interrupt(self, rig: &Rig) {
        let (boundary, occurrence) = match self {
            Self::Progress => {
                let mut called = false;
                assert_eq!(
                    stage_undo_from_service(
                        &rig.call(),
                        &mut |_| {
                            called = true;
                            Err(io::Error::other("progress receiver closed"))
                        },
                        async || Ok(rig.answer()),
                    )
                    .await,
                    Err(STOPPED)
                );
                assert!(called);
                return;
            }
            Self::Preparing(step) => (step.boundary(RETURN_NAME), 1),
            Self::Undoing(step) => (step.boundary(RECEIPT_NAME), 1),
            Self::Staged(step) => (step.boundary(RETURN_NAME), 2),
            Self::CreatedSentinelTemp => (Publish::CreatedTemp.boundary(SENTINEL_NAME), 1),
            Self::WroteSentinelTemp => (Publish::WroteTemp.boundary(SENTINEL_NAME), 1),
            other => (
                Boundary::Step(match other {
                    Self::CreatedDirectory => BEFORE_DIRECTORY_SYNC,
                    Self::SyncedDirectory => "after return directory sync",
                    Self::SyncedSentinelTemp => "before sentinel link",
                    Self::LinkedSentinel => "after sentinel link",
                    Self::BeforeSentinelRootSync => "before sentinel root sync",
                    Self::SyncedSentinelRoot => "after sentinel root sync",
                    Self::UnlinkedSentinelTemp => "after sentinel temp unlink",
                    Self::SyncedSentinel => "after sentinel sync",
                    Self::BeforeHandoff => "before original handoff",
                    Self::MovedOriginal => "after original handoff",
                    Self::SyncedHandoffDestination => "between undo parent syncs",
                    Self::SyncedHandoffSource => "after original handoff sync",
                    Self::BeforeAnswer => "before staged undo answer",
                    _ => unreachable!(),
                }),
                1,
            ),
        };
        interrupted(rig, boundary, occurrence).await;
    }
}

fn cuts(active: bool, has_original: bool) -> Vec<Cut> {
    let mut list = vec![Cut::Progress, Cut::CreatedDirectory, Cut::SyncedDirectory];
    list.extend(Publish::ALL.map(Cut::Preparing));
    if !active {
        list.extend([
            Cut::CreatedSentinelTemp,
            Cut::WroteSentinelTemp,
            Cut::SyncedSentinelTemp,
            Cut::LinkedSentinel,
        ]);
    }
    list.extend([Cut::BeforeSentinelRootSync, Cut::SyncedSentinelRoot]);
    if !active {
        list.push(Cut::UnlinkedSentinelTemp);
    }
    list.push(Cut::SyncedSentinel);
    list.extend(Publish::ALL.map(Cut::Undoing));
    if has_original {
        list.extend([
            Cut::BeforeHandoff,
            Cut::MovedOriginal,
            Cut::SyncedHandoffDestination,
            Cut::SyncedHandoffSource,
        ]);
    }
    list.extend(Publish::ALL.map(Cut::Staged));
    list.push(Cut::BeforeAnswer);
    list
}

fn assert_cut_layout(rig: &Rig, cut: Cut, active: bool) {
    let prepared = cut >= Cut::Preparing(Publish::Renamed);
    let staged = cut >= Cut::Staged(Publish::Renamed);
    let recorded = cut >= Cut::Undoing(Publish::Renamed);
    let moved = rig.original == Original::Nonempty && cut >= Cut::MovedOriginal;
    let local = rig.private().join(RETURN_PREVIOUS);
    let record = rig.private().join(RETURN_NAME);

    assert_eq!(rig.private().is_dir(), active || cut != Cut::Progress);
    assert_eq!(record.is_file(), prepared);
    assert_eq!(
        rig.sentinel().is_file(),
        active || cut >= Cut::LinkedSentinel
    );
    let expected_undo = if !recorded {
        UndoState::None
    } else if rig.original == Original::Absent {
        UndoState::Undoing(UndoDisposition::TakeBack)
    } else {
        UndoState::Undoing(UndoDisposition::TakeBackAndReturn)
    };
    assert!(rig.receipt().undo_state == expected_undo, "{cut:?}");
    assert_eq!(local.is_dir(), moved);
    assert_eq!(
        rig.previous().is_dir(),
        rig.original == Original::Nonempty && !moved
    );
    assert!(!rig.taken_back().exists());

    let return_temp =
        matches!(cut, Cut::Preparing(step) | Cut::Staged(step) if step < Publish::Renamed);
    assert_eq!(rig.private().join(RETURN_TEMP).is_file(), return_temp);
    assert_eq!(
        rig.undo.join(RECEIPT_TEMP).is_file(),
        matches!(cut, Cut::Undoing(step) if step < Publish::Renamed)
    );
    assert_eq!(
        rig.private().join(SENTINEL_TEMP).is_file(),
        !active && (Cut::CreatedSentinelTemp..Cut::UnlinkedSentinelTemp).contains(&cut)
    );
    if prepared {
        let contents: Value = serde_json::from_slice(&fs::read(record).unwrap()).unwrap();
        assert_eq!(
            contents["data"]["phase"],
            if staged { "staged" } else { "preparing" }
        );
    }

    let before = rig.snapshot();
    {
        let lock = acquire_transaction_lock(&rig.state).unwrap();
        match read_staged_return(&lock) {
            Ok(Some(result)) if staged => assert_eq!(result.live().0, rig.live()),
            Ok(None) if !prepared && !return_temp => (),
            Err(error) if !staged && (prepared || return_temp) => assert_eq!(error, DAMAGED),
            _ => panic!("unexpected registered read at {cut:?}"),
        }
    }
    assert_eq!(rig.snapshot(), before);
}

async fn assert_sync_failures(rig: &Rig, cut: Cut) {
    let before = rig.snapshot();
    if cut < Cut::Preparing(Publish::Renamed) {
        // Without return.json, retry starts a new publication even if the temp is complete.
        interrupted(rig, Boundary::Step(BEFORE_DIRECTORY_SYNC), 1).await;
        let mut expected = before;
        expected.entry(rig.private()).or_insert(None);
        assert_eq!(rig.snapshot(), expected, "{cut:?} before the first record");
        return;
    }

    let directories = [rig.private(), rig.state.clone(), rig.undo.clone()];
    for (index, directory) in directories.iter().enumerate() {
        let fail = directory.clone();
        let expected = directories[..index].to_vec();
        let mut synced = Vec::new();
        let hit = Rc::new(Cell::new(false));
        let fault_hit = hit.clone();
        let _fault = transaction_tests::observe(move |event, path| match event {
            Boundary::Step(BEFORE_RETRY_SYNC) if path == Some(fail.as_path()) => {
                assert_eq!(synced, expected);
                fault_hit.set(true);
                Err(STOPPED)
            }
            Boundary::Step(AFTER_RETRY_SYNC) => {
                synced.push(path.unwrap().to_path_buf());
                Ok(())
            }
            Boundary::Step("before original handoff" | "before staged undo answer") => {
                panic!("retry cannot hand off or answer before syncing {fail:?}")
            }
            _ => Ok(()),
        });
        assert_eq!(replay(rig).await, Err(STOPPED), "{cut:?} {directory:?}");
        assert!(hit.get(), "{cut:?} never attempted to sync {directory:?}");
        assert_eq!(rig.snapshot(), before, "{cut:?} {directory:?}");
    }
}

#[tokio::test]
async fn staged_retry_resyncs_publications_before_handoff_or_success() {
    for active in [false, true] {
        for original in [Original::Absent, Original::Nonempty] {
            let has_original = original == Original::Nonempty;
            for cut in cuts(active, has_original) {
                let rig = Rig::new(original);
                rig.forward(if active {
                    Forward::Installed
                } else {
                    Forward::Acknowledged
                });
                fs::write(rig.live().join("later"), b"new message").unwrap();
                let live_id = identity(&rig.live()).unwrap();
                let previous_id = has_original.then(|| identity(&rig.previous()).unwrap());
                let initial = rig.snapshot();
                cut.interrupt(&rig).await;
                assert_cut_layout(&rig, cut, active);
                if cut == Cut::Progress {
                    assert_eq!(rig.snapshot(), initial);
                }
                assert_sync_failures(&rig, cut).await;
                let before_success = rig.snapshot();
                assert_eq!(replay(&rig).await, Ok(UndoOutcome::Staged), "{cut:?}");
                assert_original_local(&rig, original);
                assert_eq!(identity(&rig.live()).unwrap(), live_id);
                if let Some(previous_id) = previous_id {
                    assert_eq!(
                        identity(&rig.private().join(RETURN_PREVIOUS)).unwrap(),
                        previous_id
                    );
                }
                let staged = rig.snapshot();
                if cut >= Cut::Staged(Publish::Renamed) {
                    assert_eq!(staged, before_success);
                }
                for path in [
                    rig.journal(),
                    rig.marker(),
                    rig.live().join("new"),
                    rig.live().join("later"),
                ] {
                    assert_eq!(staged.get(&path), initial.get(&path));
                }
                if active {
                    assert_eq!(staged[&rig.sentinel()], initial[&rig.sentinel()]);
                }
                for path in [
                    rig.private().join(RETURN_TEMP),
                    rig.private().join(SENTINEL_TEMP),
                    rig.undo.join(RECEIPT_TEMP),
                ] {
                    assert!(!path.exists());
                }
                assert_eq!(replay(&rig).await, Ok(UndoOutcome::Staged));
                assert_eq!(rig.snapshot(), staged);
            }
        }
    }
}

#[tokio::test]
async fn staged_retry_unlinks_only_the_private_sentinel_temp_after_publication() {
    for original in [Original::Absent, Original::Nonempty] {
        let rig = Rig::new(original);
        rig.forward(Forward::Acknowledged);
        Cut::LinkedSentinel.interrupt(&rig).await;
        let temp = rig.private().join(SENTINEL_TEMP);
        let sentinel_id = identity(&rig.sentinel()).unwrap();
        let contents = fs::read(rig.sentinel()).unwrap();
        assert_eq!(identity(&temp).unwrap(), sentinel_id);
        assert_sync_failures(&rig, Cut::LinkedSentinel).await;
        assert_eq!(identity(&temp).unwrap(), sentinel_id);
        assert_eq!(replay(&rig).await, Ok(UndoOutcome::Staged));
        assert!(!temp.exists());
        assert_eq!(identity(&rig.sentinel()).unwrap(), sentinel_id);
        assert_eq!(fs::read(rig.sentinel()).unwrap(), contents);
        assert_original_local(&rig, original);
    }
}

#[tokio::test]
async fn staged_retry_preserves_other_links_to_sentinel_and_return_scratch() {
    for name in [SENTINEL_NAME, RETURN_TEMP] {
        let rig = Rig::new(Original::Nonempty);
        let source = if name == SENTINEL_NAME {
            rig.forward(Forward::Installed);
            rig.sentinel()
        } else {
            rig.forward(Forward::Acknowledged);
            Cut::Preparing(Publish::SyncedTemp).interrupt(&rig).await;
            let temp = rig.private().join(RETURN_TEMP);
            fs::write(&temp, b"uncommitted scratch with distinct bytes").unwrap();
            temp
        };
        let outside = rig.base.join("other-link");
        fs::hard_link(&source, &outside).unwrap();
        let contents = fs::read(&outside).unwrap();
        let original_id = identity(&source).unwrap();
        assert_eq!(identity(&outside).unwrap(), original_id);
        assert_eq!(replay(&rig).await, Ok(UndoOutcome::Staged));
        assert_eq!(identity(&outside).unwrap(), original_id);
        assert_eq!(fs::read(outside).unwrap(), contents);
        if name == SENTINEL_NAME {
            assert_eq!(identity(&source).unwrap(), original_id);
        } else {
            assert!(!source.exists());
        }
    }
}
