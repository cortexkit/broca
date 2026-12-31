use std::{cell::Cell, fs, rc::Rc};

use serde_json::{json, Value};

use super::rig::{plan_digest, Forward, Original, Rig, OLD, STOPPED};
use super::*;
use crate::store_replacement::evidence::return_record::{
    RETURN_NAME, RETURN_PREVIOUS, RETURN_TEMP,
};
use crate::store_replacement::evidence::{read_staged_return, RECEIPT_TEMP};
use crate::store_replacement::transaction_tests::receive_undo;
use crate::store_replacement::transaction_tests::{self, Boundary};

mod conflicts;
mod durability;

async fn replay(rig: &Rig) -> CheckResult<UndoOutcome> {
    receive_undo(&rig.call(), &mut |_| Ok(()), async || Ok(rig.answer())).await
}

async fn refuses_unchanged(rig: &Rig, error: CheckError) {
    let before = rig.snapshot();
    assert_eq!(replay(rig).await, Err(error));
    assert_eq!(rig.snapshot(), before);
}

async fn interrupted(rig: &Rig, boundary: Boundary, occurrence: usize) {
    let mut count = 0;
    let hit = Rc::new(Cell::new(false));
    let observed = hit.clone();
    let _cut = transaction_tests::observe(move |event, _| {
        if event == boundary {
            count += 1;
            if count == occurrence {
                observed.set(true);
                return Err(STOPPED);
            }
        }
        Ok(())
    });
    assert_eq!(
        replay(rig).await,
        Err(STOPPED),
        "{boundary:?} #{occurrence}"
    );
    assert!(hit.get(), "{boundary:?} #{occurrence} was not reached");
}

fn assert_original_local(rig: &Rig, expected: Original) {
    assert!(!rig.previous().exists());
    let lock = acquire_transaction_lock(&rig.state).unwrap();
    let staged = read_staged_return(&lock).unwrap().unwrap();
    assert_eq!(staged.live().0, rig.live());
    assert_eq!(staged.original().is_none(), expected == Original::Absent);
    if let Some((original, _)) = staged.original() {
        assert_eq!(original, rig.private().join(RETURN_PREVIOUS));
        assert_eq!(fs::read(original.join("old")).unwrap(), OLD);
    }
}

/// The first attempt compared the original before it decided to return it. A repeat after an
/// interruption compares it again: something may have written into it meanwhile.
#[tokio::test]
async fn an_interrupted_undo_returns_only_an_unchanged_original() {
    for step in ["after undoing receipt", "before returning original"] {
        let rig = Rig::new(Original::Nonempty);
        rig.forward(Forward::Saved);
        interrupted(&rig, Boundary::Step(step), 1).await;
        fs::write(rig.previous().join("old"), b"changed bytes").unwrap();
        refuses_unchanged(&rig, DAMAGED).await;
        assert!(!rig.live().exists(), "{step}");
        fs::write(rig.previous().join("old"), OLD).unwrap();
        assert_eq!(replay(&rig).await, Ok(UndoOutcome::Completed), "{step}");
        rig.original_restored();
    }
}

#[tokio::test]
async fn staged_retry_with_empty_service_folder_requires_completed_handoff_or_staging() {
    for forward in [Forward::Acknowledged, Forward::Installed] {
        for staged in [false, true] {
            let rig = Rig::new(Original::Nonempty);
            rig.forward(forward);
            if staged {
                assert_eq!(replay(&rig).await, Ok(UndoOutcome::Staged));
            } else {
                interrupted(&rig, Boundary::Step("after original handoff"), 1).await;
            }
            fs::remove_file(rig.receipt_path()).unwrap();
            fs::write(rig.undo.join(RECEIPT_TEMP), b"leftover receipt temp").unwrap();
            if forward == Forward::Installed {
                assert!(rig.marker().is_file());
                assert!(rig.journal().is_file());
            }
            let local = rig.private().join(RETURN_PREVIOUS);
            let parked = rig.base.join("missing-local-original");
            fs::rename(&local, &parked).unwrap();
            refuses_unchanged(&rig, DAMAGED).await;
            fs::rename(parked, local).unwrap();
            let before = rig.snapshot();
            {
                let folder = rig.undo.clone();
                let _fault = transaction_tests::observe(move |event, path| {
                    if event == Boundary::Step("before return retry sync")
                        && path == Some(folder.as_path())
                    {
                        Err(STOPPED)
                    } else {
                        Ok(())
                    }
                });
                assert_eq!(replay(&rig).await, Err(STOPPED));
            }
            assert_eq!(rig.snapshot(), before);
            assert_eq!(replay(&rig).await, Ok(UndoOutcome::Staged));
            let mut after = rig.snapshot();
            if !staged {
                let record = rig.private().join(RETURN_NAME);
                let mut expected: Value =
                    serde_json::from_slice(before[&record].as_ref().unwrap()).unwrap();
                expected["data"]["phase"] = json!("staged");
                let actual: Value =
                    serde_json::from_slice(after[&record].as_ref().unwrap()).unwrap();
                assert_eq!(actual, expected);
                after.insert(record.clone(), before[&record].clone());
            }
            assert_eq!(after, before);
            assert_original_local(&rig, Original::Nonempty);
        }
    }

    for original in [Original::Absent, Original::Nonempty] {
        let rig = Rig::new(original);
        rig.forward(Forward::Installed);
        interrupted(&rig, Boundary::Record("record synced", RETURN_NAME), 1).await;
        fs::remove_file(rig.receipt_path()).unwrap();
        refuses_unchanged(&rig, DAMAGED).await;
        if original != Original::Absent {
            fs::remove_dir_all(rig.previous()).unwrap();
            refuses_unchanged(&rig, DAMAGED).await;
        }
    }
    let rig = Rig::new(Original::Absent);
    rig.forward(Forward::Installed);
    assert_eq!(replay(&rig).await, Ok(UndoOutcome::Staged));
    fs::remove_file(rig.receipt_path()).unwrap();
    let before = rig.snapshot();
    assert_eq!(replay(&rig).await, Ok(UndoOutcome::Staged));
    assert_eq!(rig.snapshot(), before);
}

#[tokio::test]
async fn staged_retry_requires_a_confirmed_plan_and_checks_optional_document() {
    let rig = Rig::new(Original::Nonempty);
    rig.forward(Forward::Installed);
    interrupted(&rig, Boundary::Step("after original handoff"), 1).await;
    let document = rig.receipt().binding.document_sha256;
    let mut wrong_document = rig.answer();
    wrong_document.step.as_mut().unwrap().document_sha256 = Some("f".repeat(64));
    let mut wrong_plan = rig.answer();
    let mut plan = serde_json::to_value(wrong_plan.plan.take().unwrap()).unwrap();
    plan["backup"]["manifest_id"] = json!("different-backup");
    wrong_plan.plan_sha256 = Some(plan_digest(&plan));
    wrong_plan.plan = Some(serde_json::from_value(plan).unwrap());
    let mut wrong_folder = rig.answer();
    wrong_folder.step.as_mut().unwrap().undo = Some(rig.base.join("other-undo"));
    let mut wrong_run = rig.answer();
    wrong_run.run = "another_run".into();
    for remove in [false, true] {
        if remove {
            fs::remove_file(rig.receipt_path()).unwrap();
        }
        let before = rig.snapshot();
        for (answer, error) in [
            (Err(STOPPED), STOPPED),
            (Ok(wrong_document.clone()), CHANGED),
            (Ok(wrong_plan.clone()), CHANGED),
            (Ok(wrong_folder.clone()), CHANGED),
            (Ok(wrong_run.clone()), UNKNOWN),
        ] {
            assert_eq!(
                receive_undo(&rig.call(), &mut |_| Ok(()), async || answer).await,
                Err(error)
            );
            assert_eq!(rig.snapshot(), before);
        }
    }
    let mut answer = rig.answer();
    answer.step.as_mut().unwrap().document_sha256 = Some(document);
    assert_eq!(
        receive_undo(&rig.call(), &mut |_| Ok(()), async || Ok(answer)).await,
        Ok(UndoOutcome::Staged)
    );
}
