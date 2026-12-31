use std::fs;

use cortexkit_restore::{call::CallKind, run::RunState};
use serde_json::{json, Value};

use super::super::super::evidence::RECEIPT_TEMP;
use super::rig::{plan_digest, storage, Forward, Original, Rig, Run, STOPPED};
use super::*;

#[tokio::test]
async fn current_undo_answer_is_required_and_only_undo_fields_are_compared() {
    let rig = Rig::new(Original::Nonempty);
    rig.forward(Forward::Acknowledged);
    let original = rig.snapshot();
    let run = Run::default();
    let mut overstated = rig.call();
    overstated.run = Some("r".repeat(65));
    assert_eq!(
        rig.attempt(&run, &overstated, Ok(rig.answer()), &mut |_| Ok(()))
            .await,
        Err(UNKNOWN)
    );
    assert_eq!(run.answers.get(), 0);
    for (answer, expected) in [(Err(STOPPED), STOPPED), (Err(UNKNOWN), UNKNOWN)] {
        assert_eq!(
            rig.attempt(&run, &rig.call(), answer, &mut |_| Ok(()))
                .await,
            Err(expected)
        );
    }
    let mut missing = rig.answer();
    missing.step = None;
    let mut expired = rig.answer();
    expired.state = RunState::Expired;
    let mut wrong_phase = rig.answer();
    wrong_phase.step.as_mut().unwrap().phase = Phase::Start;
    let mut wrong_module = rig.answer();
    wrong_module.step.as_mut().unwrap().module = "other-module".into();
    let mut wrong_run = rig.answer();
    wrong_run.run = "other_run".into();
    let mut changed_plan = rig.answer();
    let mut plan = serde_json::to_value(changed_plan.plan.take().unwrap()).unwrap();
    plan["backup"]["manifest_id"] = json!("changed-backup");
    changed_plan.plan_sha256 = Some(plan_digest(&plan));
    changed_plan.plan = Some(serde_json::from_value(plan).unwrap());
    let mut wrong_doc = rig.answer();
    wrong_doc.step.as_mut().unwrap().document_sha256 = Some("e".repeat(64));
    let mut changed_destination = rig.answer();
    changed_destination.step.as_mut().unwrap().storage =
        Some(storage(&rig.base.join("other-state"), "run-index.db"));
    for (answer, expected) in [
        (missing, UNKNOWN),
        (expired, UNKNOWN),
        (wrong_phase, UNKNOWN),
        (wrong_module, UNKNOWN),
        (wrong_run, UNKNOWN),
        (changed_plan, CHANGED),
        (wrong_doc, CHANGED),
        (changed_destination, DAMAGED),
    ] {
        assert_eq!(
            rig.attempt(&run, &rig.call(), Ok(answer), &mut |_| Ok(()))
                .await,
            Err(expected)
        );
        assert_eq!(rig.snapshot(), original);
    }
    let other = rig.base.join("different-undo-folder");
    fs::create_dir(&other).unwrap();
    let call = Call {
        kind: CallKind::Undo { folder: other },
        ..rig.call()
    };
    assert_eq!(
        rig.attempt(&run, &call, Ok(rig.answer()), &mut |_| Ok(()))
            .await,
        Err(CHANGED)
    );
    assert_eq!(rig.snapshot(), original);
    assert_eq!(run.callbacks.get(), 0);

    let mut valid = rig.answer();
    let step = valid.step.as_mut().unwrap();
    step.document_sha256 = Some(rig.receipt().binding.document_sha256);
    step.storage = Some(storage(&rig.state, "another-filename.db"));
    fs::remove_dir_all(&rig.backup).unwrap();
    rig.attempt(&run, &rig.call(), Ok(valid), &mut |_| Ok(()))
        .await
        .unwrap();
    assert_eq!(run.callbacks.get(), 1);
}

#[tokio::test]
async fn empty_and_temporary_only_undo_folders_need_no_state_root() {
    for exists in [false, true] {
        let rig = Rig::new(Original::Absent);
        if exists {
            fs::create_dir(&rig.state).unwrap();
            fs::create_dir(rig.state.join("restore-transaction-other")).unwrap();
            fs::create_dir(rig.private()).unwrap();
        }
        fs::write(rig.undo.join(".DS_Store"), b"Finder").unwrap();
        let run = Run::default();
        rig.undo(&run).await.unwrap();
        assert_eq!(rig.state.exists(), exists);
        let temporary = rig.undo.join(RECEIPT_TEMP);
        fs::write(&temporary, b"partial receipt").unwrap();
        let unknown = rig.undo.join("unknown");
        fs::write(&unknown, b"unowned").unwrap();
        let before = rig.snapshot();
        assert_eq!(rig.undo(&run).await, Err(DAMAGED));
        assert_eq!(rig.snapshot(), before);
        fs::remove_file(unknown).unwrap();
        rig.undo(&run).await.unwrap();
        assert_eq!(rig.state.exists(), exists);
        assert_eq!(rig.private().exists(), exists);
        assert!(!temporary.exists());
        assert_eq!(fs::read(rig.undo.join(".DS_Store")).unwrap(), b"Finder");
        assert_eq!(run.callbacks.get(), 0);
    }
}

#[tokio::test]
async fn foreign_entries_refuse_until_removed_and_never_advance_the_receipt() {
    let rig = Rig::new(Original::Absent);
    rig.forward(Forward::Acknowledged);
    let run = Run::default();
    for (path, directory) in [
        (rig.refused(), false),
        (rig.progress(), false),
        (rig.sentinel(), false),
        (rig.undo.join("unexpected"), false),
        (rig.undo.join(".DS_Store"), true),
        (rig.previous(), true),
        (rig.taken_back(), true),
    ] {
        if directory {
            fs::create_dir(&path).unwrap();
        } else {
            fs::write(&path, b"foreign").unwrap();
        }
        let before = rig.snapshot();
        assert_eq!(rig.undo(&run).await, Err(DAMAGED));
        assert_eq!(rig.snapshot(), before);
        if directory {
            fs::remove_dir(path).unwrap();
        } else {
            fs::remove_file(path).unwrap();
        }
    }
    assert_eq!(run.callbacks.get(), 0);
    rig.undo(&run).await.unwrap();
    assert_eq!(run.callbacks.get(), 1);
    rig.clean();

    let rig = Rig::new(Original::Nonempty);
    rig.place();
    fs::create_dir(rig.previous()).unwrap();
    let run = Run::default();
    let before = rig.snapshot();
    assert_eq!(rig.undo(&run).await, Err(DAMAGED));
    assert_eq!(rig.snapshot(), before);
    fs::remove_dir(rig.previous()).unwrap();
    rig.undo(&run).await.unwrap();
    assert_eq!(run.callbacks.get(), 0);
}

#[tokio::test]
async fn damaged_receipt_and_readable_foreign_run_evidence_refuse_unchanged() {
    let rig = Rig::new(Original::Nonempty);
    rig.forward(Forward::Installed);
    let run = Run::default();
    for (path, field) in [
        (rig.receipt_path(), "/data/binding/original_present"),
        (rig.journal(), "/data/binding/run"),
        (rig.marker(), "/restore_run"),
    ] {
        let bytes = fs::read(&path).unwrap();
        let mut changed: Value = serde_json::from_slice(&bytes).unwrap();
        *changed.pointer_mut(field).unwrap() = if path == rig.receipt_path() {
            json!(false)
        } else {
            json!("foreign_run")
        };
        fs::write(&path, serde_json::to_vec(&changed).unwrap()).unwrap();
        let before = rig.snapshot();
        assert_eq!(rig.undo(&run).await, Err(DAMAGED));
        assert_eq!(rig.snapshot(), before);
        fs::write(&path, bytes).unwrap();
    }
    assert_eq!(run.callbacks.get(), 0);
    rig.undo(&run).await.unwrap();
    assert_eq!(run.callbacks.get(), 1);
}

#[tokio::test]
async fn a_missing_or_changed_original_is_not_accepted_as_unchanged() {
    for phase in [
        Forward::Unmoved,
        Forward::Saved,
        Forward::Installed,
        Forward::Acknowledged,
    ] {
        let rig = Rig::new(Original::Nonempty);
        rig.forward(phase);
        let altered = if phase == Forward::Unmoved {
            fs::remove_dir_all(rig.candidate()).unwrap();
            fs::remove_file(rig.journal()).unwrap();
            rig.live()
        } else {
            rig.previous()
        };
        fs::write(altered.join("old"), b"changed bytes").unwrap();
        let run = Run::default();
        let before = rig.snapshot();
        assert_eq!(rig.undo(&run).await, Err(DAMAGED));
        assert_eq!(rig.snapshot(), before);
        assert_eq!(run.callbacks.get(), 0);
        fs::write(altered.join("old"), super::rig::OLD).unwrap();
        if phase == Forward::Acknowledged {
            let elsewhere = rig.base.join("saved-elsewhere");
            fs::rename(&altered, &elsewhere).unwrap();
            let before = rig.snapshot();
            assert_eq!(rig.undo(&run).await, Err(DAMAGED));
            assert_eq!(rig.snapshot(), before);
            fs::rename(elsewhere, altered).unwrap();
        }
        rig.undo(&run).await.unwrap();
        assert_eq!(run.callbacks.get(), 1);
        rig.original_restored();
    }
}

#[tokio::test]
async fn placed_journal_does_not_authorize_return_or_take_back() {
    let rig = Rig::new(Original::Nonempty);
    rig.forward(Forward::ReceiptOnly);
    fs::rename(rig.live(), rig.previous()).unwrap();
    let run = Run::default();
    let before = rig.snapshot();
    assert_eq!(rig.undo(&run).await, Err(DAMAGED));
    assert_eq!(rig.snapshot(), before);
    assert_eq!(run.callbacks.get(), 0);
    fs::rename(rig.previous(), rig.live()).unwrap();
    rig.undo(&run).await.unwrap();
    assert_eq!(run.callbacks.get(), 1);
    rig.original_restored();
}

#[cfg(unix)]
#[tokio::test]
async fn linked_lock_files_are_refused_before_they_can_create_a_target() {
    let rig = Rig::new(Original::Absent);
    fs::create_dir(&rig.state).unwrap();
    let target = rig.undo.join("not-created");
    std::os::unix::fs::symlink(&target, rig.state.join(crate::state_root_lock::LOCK_FILE)).unwrap();
    assert_eq!(rig.undo(&Run::default()).await, Err(UNSAFE_PATH));
    assert!(!target.exists());
}
