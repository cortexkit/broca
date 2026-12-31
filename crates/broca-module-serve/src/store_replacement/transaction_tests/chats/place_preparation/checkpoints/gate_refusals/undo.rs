use std::cell::Cell;

use broca_records::session_storage::StorageClass;

use super::super::READ_OUTGOING_LEDGER;
use super::*;
use crate::store_replacement::candidate::PreparedReturn;

#[derive(Clone, Copy, Debug)]
enum Source {
    Live,
    StagedOriginal,
}

const CHANGES: [(Source, Change); 9] = [
    (Source::Live, Change::Missing),
    (Source::Live, Change::Bytes),
    (Source::Live, Change::Identity),
    (Source::Live, Change::Inventory),
    (Source::StagedOriginal, Change::Missing),
    (Source::StagedOriginal, Change::Bytes),
    (Source::StagedOriginal, Change::Identity),
    (Source::StagedOriginal, Change::Inventory),
    (Source::StagedOriginal, Change::Appeared),
];

impl Source {
    fn path(self, rig: &Rig) -> PathBuf {
        match self {
            Self::Live => rig.live(),
            Self::StagedOriginal => rig.private().join(RETURN_PREVIOUS),
        }
    }
}

async fn prepare<'lock>(fixture: &Fixture, lock: &'lock StateRootLock) -> PreparedReturn<'lock> {
    prepare_return(lock, AT, |keys| fixture.keys(keys), |_| Ok(()))
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn prepare_return_refuses_live_and_staged_original_changes_at_callbacks() {
    for (source, edit) in CHANGES {
        let original_present = !matches!(edit, Change::Appeared);
        let report_count = if original_present { 3 } else { 1 };
        for cut in 0..=report_count {
            let fixture = Fixture::returning(original_present).await;
            let rig = &fixture.rig;
            let lock = acquire(&rig.state).unwrap();
            let original = Source::StagedOriginal.path(rig);
            let before = fixture.sources(&original);
            let after_edit = Cell::new(None);
            let change = || {
                assert_eq!(fixture.sources(&original), before);
                edit.apply(&source.path(rig), &fixture.saved());
                assert!(after_edit
                    .replace(Some(fixture.sources(&original)))
                    .is_none());
            };
            let mut reports = 0;
            let _observer = observe(move |point, _| {
                if cut == 0 {
                    assert_ne!(point, Boundary::Step(READ_OUTGOING_LEDGER));
                }
                Ok(())
            });
            let result = prepare_return(
                &lock,
                AT,
                |keys| {
                    if cut == 0 {
                        change();
                    }
                    fixture.keys(keys)
                },
                |_| {
                    reports += 1;
                    assert!(reports <= cut, "reported work after editing {source:?}");
                    if reports == cut {
                        change();
                    }
                    Ok(())
                },
            )
            .await;
            assert_eq!(
                result.err(),
                Some(DAMAGED),
                "{source:?} {edit:?} at cut {cut}"
            );
            assert_eq!(reports, cut);
            assert_eq!(
                fixture.sources(&original),
                after_edit.into_inner().expect("cut was reached")
            );
            assert!(fixture.new_lists().is_empty());
        }
    }
}

#[tokio::test]
async fn prepare_return_retries_when_the_final_report_changes_the_settled_copy() {
    let fixture = Fixture::returning(true).await;
    let rig = &fixture.rig;
    let lock = acquire(&rig.state).unwrap();
    let original = Source::StagedOriginal.path(rig);
    let before = fixture.sources(&original);
    let mut reports = 0;
    let result = prepare_return(
        &lock,
        AT,
        |keys| fixture.keys(keys),
        |_| {
            reports += 1;
            if reports == 3 {
                let work = only_child(rig, "return-work-");
                assert!(work.join("preparing-replacement.used").is_file());
                change_bytes(&StorageClass::Durable.store_root(&work).join("local"));
            }
            Ok(())
        },
    )
    .await;
    assert_eq!(reports, 3);
    assert_eq!(result.err(), Some(STOPPED));
    assert!(fixture.new_lists().is_empty());
    assert_eq!(fixture.sources(&original), before);
}

#[tokio::test]
async fn undo_checkpoint_checks_live_and_staged_original_before_publication() {
    for (source, edit) in CHANGES {
        let fixture = Fixture::returning(!matches!(edit, Change::Appeared)).await;
        let rig = &fixture.rig;
        let lock = acquire(&rig.state).unwrap();
        let original = Source::StagedOriginal.path(rig);
        let before = fixture.sources(&original);
        let prepared = prepare(&fixture, &lock).await;
        prepared.recheck().unwrap();
        assert_eq!(fixture.sources(&original), before);
        edit.apply(&source.path(rig), &fixture.saved());
        let after_edit = fixture.sources(&original);
        let _observer = forbid_publication();
        assert_eq!(
            prepared.stage_checkpoint(EXCHANGE, FIRST).err(),
            Some(DAMAGED),
            "{source:?} {edit:?}"
        );
        assert!(fixture.new_lists().is_empty());
        assert_eq!(fixture.sources(&original), after_edit);
    }
}

#[tokio::test]
async fn undo_checkpoint_checks_the_settled_copy_before_publication() {
    let fixture = Fixture::returning(true).await;
    let rig = &fixture.rig;
    let lock = acquire(&rig.state).unwrap();
    let original = Source::StagedOriginal.path(rig);
    let before = fixture.sources(&original);
    let prepared = prepare(&fixture, &lock).await;
    prepared.recheck().unwrap();
    change_bytes(&prepared.working_path().unwrap().join("local"));
    let _observer = forbid_publication();
    assert_eq!(
        prepared.stage_checkpoint(EXCHANGE, FIRST).err(),
        Some(STOPPED)
    );
    assert!(fixture.new_lists().is_empty());
    assert_eq!(fixture.sources(&original), before);
}

#[tokio::test]
async fn undo_checkpoint_withholds_the_seal_if_the_live_class_changes_after_publication() {
    let fixture = Rc::new(Fixture::returning(true).await);
    let rig = &fixture.rig;
    let lock = acquire(&rig.state).unwrap();
    let original = Source::StagedOriginal.path(rig);
    let before = fixture.sources(&original);
    let prepared = prepare(&fixture, &lock).await;
    assert_eq!(fixture.sources(&original), before);
    let publication = Publication::change_live(&fixture, &original);
    assert_eq!(
        prepared.stage_checkpoint(EXCHANGE, FIRST).err(),
        Some(DAMAGED)
    );
    publication.assert_file_survived(&fixture, &original);
}

#[tokio::test]
async fn staged_undo_checkpoint_rechecks_the_live_class() {
    for edit in [Change::Bytes, Change::Inventory] {
        let fixture = Fixture::returning(true).await;
        let rig = &fixture.rig;
        let lock = acquire(&rig.state).unwrap();
        let evidence = Evidence::new(&lock, RUN).unwrap();
        let original = Source::StagedOriginal.path(rig);
        let before = fixture.sources(&original);
        let staged = prepare(&fixture, &lock)
            .await
            .stage_checkpoint(EXCHANGE, FIRST)
            .unwrap();
        assert_eq!(fixture.sources(&original), before);
        staged.recheck().unwrap();
        assert_eq!(fixture.sources(&original), before);

        edit.apply(&rig.live(), &fixture.saved());
        let after_edit = fixture.sources(&original);
        assert_eq!(staged.recheck(), Err(DAMAGED), "{edit:?}");
        evidence.reopen_send_checkpoint(staged.seal()).unwrap();
        assert_eq!(fixture.sources(&original), after_edit);
    }
}
