use std::fs;

use cortexkit_restore::answer::{read_lines, Answer, AnswerResult};
use serde_json::{json, Value};

use super::rig::{plan_digest, storage, Forward, Original, Rig, Run, NEW, OLD, STOPPED};
use super::*;
use crate::store_replacement::evidence::return_record::{
    RETURN_NAME, RETURN_PREVIOUS, RETURN_TEMP,
};
use crate::store_replacement::evidence::{read_staged_return, ReturnDirection, RECEIPT_TEMP};
use crate::store_replacement::transaction_tests::{self, Boundary};
use crate::store_replacement::transaction_tests::{receive_reply, receive_undo};

async fn stage(rig: &Rig, answer: CheckResult<RestoreRunReply>) -> CheckResult<UndoOutcome> {
    receive_undo(&rig.call(), &mut |_| Ok(()), async || answer).await
}

fn read_reply(rig: &Rig, answer: Answer) -> Answer {
    let mut bytes = Vec::new();
    let status = answer.write_to(&mut bytes).unwrap();
    assert_eq!(status, 0);
    let parsed = read_lines(bytes.as_slice(), &rig.call(), status)
        .unwrap()
        .answer;
    assert_eq!(parsed.result, AnswerResult::Undone);
    assert_eq!(parsed.code, "undone");
    parsed
}

#[tokio::test]
async fn fresh_stage_keeps_live_and_accepts_three_forward_cuts() {
    for phase in [Forward::Acknowledged, Forward::Installed, Forward::Complete] {
        for original in [Original::Nonempty, Original::Absent] {
            let rig = Rig::new(original);
            rig.forward(phase);
            if phase == Forward::Complete {
                // The service receipt can be complete before the journal advances.
                let mut journal: Value =
                    serde_json::from_slice(&fs::read(rig.journal()).unwrap()).unwrap();
                let intent = journal["data"]["phase"]["complete"].take();
                journal["data"]["phase"] = json!({"exchanging": intent});
                fs::write(rig.journal(), serde_json::to_vec(&journal).unwrap()).unwrap();
            }
            fs::write(rig.live().join("later"), b"new message").unwrap();
            let live_id = crate::store_replacement::paths::identity(&rig.live()).unwrap();
            let before = rig.snapshot();
            let outcome = stage(&rig, Ok(rig.answer())).await.unwrap();
            assert_eq!(outcome, UndoOutcome::Staged);
            let reply = read_reply(&rig, outcome.into_answer());
            assert_eq!(reply.extra.get("pending_start"), Some(&json!(true)));
            assert_eq!(
                reply.sentence,
                "Model Runner will finish undoing the chat restore when it starts."
            );
            assert_eq!(
                crate::store_replacement::paths::identity(&rig.live()).unwrap(),
                live_id
            );
            assert_eq!(fs::read(rig.live().join("new")).unwrap(), NEW);
            assert_eq!(fs::read(rig.live().join("later")).unwrap(), b"new message");
            assert!(!rig.taken_back().exists());
            assert!(!rig.previous().exists());
            if phase != Forward::Acknowledged {
                for path in [rig.journal(), rig.marker(), rig.sentinel()] {
                    assert_eq!(rig.snapshot()[&path], before[&path]);
                }
            }
            let lock = acquire_transaction_lock(&rig.state).unwrap();
            let staged = read_staged_return(&lock).unwrap().unwrap();
            assert_eq!(staged.live().0, rig.live());
            if original == Original::Nonempty {
                assert_eq!(staged.direction(), ReturnDirection::TakeBackAndReturn);
                let (previous, _) = staged.original().unwrap();
                assert_eq!(previous, rig.private().join(RETURN_PREVIOUS));
                assert_eq!(fs::read(previous.join("old")).unwrap(), OLD);
            } else {
                assert_eq!(staged.direction(), ReturnDirection::TakeBack);
                assert!(staged.original().is_none());
            }
        }
    }
}

#[tokio::test]
async fn stage_completed_cases_share_undo_and_its_wire_reply() {
    for phase in [Forward::Unmoved, Forward::Saved] {
        let rig = Rig::new(Original::Nonempty);
        rig.forward(phase);
        let run = Run::default();
        let outcome = rig
            .outcome(&run, &rig.call(), Ok(rig.answer()), &mut |_| Ok(()))
            .await
            .unwrap();
        assert_eq!(outcome, UndoOutcome::Completed);
        assert_eq!(run.answers.get(), 1);
        rig.clean();
        rig.original_restored();
        let before = rig.snapshot();
        assert_eq!(
            stage(&rig, Ok(rig.answer())).await,
            Ok(UndoOutcome::Completed)
        );
        let completed = receive_reply(&rig.call(), 0, &mut |_| Ok(()), async || Ok(rig.answer()))
            .await
            .unwrap();
        assert_eq!(completed, outcome.into_answer());
        let reply = read_reply(&rig, completed);
        assert_eq!(reply.sentence, "The chat restore was undone.");
        assert!(!reply.extra.contains_key("pending_start"));
        assert_eq!(rig.snapshot(), before);
    }

    for root_exists in [false, true] {
        let rig = Rig::new(Original::Absent);
        if root_exists {
            fs::create_dir(&rig.state).unwrap();
        }
        let temp = rig.undo.join(RECEIPT_TEMP);
        fs::write(&temp, b"uncommitted").unwrap();
        assert_eq!(
            stage(&rig, Ok(rig.answer())).await,
            Ok(UndoOutcome::Completed)
        );
        assert_eq!(rig.state.exists(), root_exists);
        assert!(!temp.exists());
    }
}

#[tokio::test]
async fn fresh_stage_refuses_foreign_bindings_and_collisions_without_writing() {
    let rig = Rig::new(Original::Nonempty);
    rig.forward(Forward::Installed);
    let mut wrong_phase = rig.answer();
    wrong_phase.step.as_mut().unwrap().phase = Phase::Start;
    let mut wrong_run = rig.answer();
    wrong_run.run = "later_run".into();
    let mut wrong_root = rig.answer();
    wrong_root.step.as_mut().unwrap().storage = Some(storage(&rig.undo, "run-index.db"));
    let mut wrong_folder = rig.answer();
    wrong_folder.step.as_mut().unwrap().undo = Some(rig.base.join("other-undo"));
    let mut wrong_document = rig.answer();
    wrong_document.step.as_mut().unwrap().document_sha256 = Some("f".repeat(64));
    let mut wrong_plan = rig.answer();
    let mut plan = serde_json::to_value(wrong_plan.plan.take().unwrap()).unwrap();
    plan["backup"]["manifest_id"] = json!("different-backup");
    wrong_plan.plan_sha256 = Some(plan_digest(&plan));
    wrong_plan.plan = Some(serde_json::from_value(plan).unwrap());
    let before = rig.snapshot();
    for (reply, error) in [
        (Err(STOPPED), STOPPED),
        (Ok(wrong_phase), UNKNOWN),
        (Ok(wrong_run), UNKNOWN),
        (Ok(wrong_root), UNSAFE_PATH),
        (Ok(wrong_folder), CHANGED),
        (Ok(wrong_document), CHANGED),
        (Ok(wrong_plan), CHANGED),
    ] {
        assert_eq!(stage(&rig, reply).await, Err(error));
        assert_eq!(rig.snapshot(), before);
    }

    let journal_bytes = fs::read(rig.journal()).unwrap();
    for (field, value) in [
        ("candidate", RETURN_PREVIOUS),
        ("candidate_digest", "different"),
    ] {
        let mut journal: Value = serde_json::from_slice(&journal_bytes).unwrap();
        journal["version"] = json!(2);
        journal["data"]["phase"]["exchanging"][field] = json!(value);
        fs::write(rig.journal(), serde_json::to_vec(&journal).unwrap()).unwrap();
        let before = rig.snapshot();
        assert_eq!(stage(&rig, Ok(rig.answer())).await, Err(DAMAGED));
        assert_eq!(rig.snapshot(), before);
    }
    fs::write(rig.journal(), journal_bytes).unwrap();

    let receipt_bytes = fs::read(rig.receipt_path()).unwrap();
    for name in [RETURN_NAME, RETURN_TEMP, RETURN_PREVIOUS] {
        let mut receipt: Value = serde_json::from_slice(&receipt_bytes).unwrap();
        receipt["data"]["exchange"]["exchanging"]["candidate"] = json!(name);
        fs::write(rig.receipt_path(), serde_json::to_vec(&receipt).unwrap()).unwrap();
        let before = rig.snapshot();
        assert_eq!(stage(&rig, Ok(rig.answer())).await, Err(DAMAGED));
        assert_eq!(rig.snapshot(), before);
    }
    fs::write(rig.receipt_path(), receipt_bytes).unwrap();

    fs::write(rig.sentinel(), b"broca-restore-pending/v1:a_later_run").unwrap();
    let before = rig.snapshot();
    assert_eq!(stage(&rig, Ok(rig.answer())).await, Err(DAMAGED));
    assert_eq!(rig.snapshot(), before);
}

#[tokio::test]
async fn unsupported_take_back_receipts_never_move_or_remove_either_class() {
    for original in [Original::Nonempty, Original::Absent] {
        for (moved, returned, completed) in [
            (false, false, false),
            (true, false, false),
            (true, true, false),
            (true, true, true),
        ] {
            let rig = Rig::new(original);
            rig.forward(Forward::Acknowledged);
            let disposition = if original == Original::Absent {
                UndoDisposition::TakeBack
            } else {
                UndoDisposition::TakeBackAndReturn
            };
            let state = if completed {
                UndoState::Undone(disposition)
            } else {
                UndoState::Undoing(disposition)
            };
            let path = rig.receipt_path();
            let mut receipt: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
            receipt["data"]["undo_state"] = json!(state);
            fs::write(path, serde_json::to_vec(&receipt).unwrap()).unwrap();
            if moved {
                fs::write(
                    rig.sentinel(),
                    format!("broca-restore-pending/v1:{}", super::rig::RUN),
                )
                .unwrap();
                fs::rename(rig.live(), rig.taken_back()).unwrap();
            }
            if returned && original == Original::Nonempty {
                fs::rename(rig.previous(), rig.live()).unwrap();
            }
            let before = rig.snapshot();
            let refusal = receive_reply(
                &rig.call(),
                0,
                &mut |_| panic!("a refusal must not report progress"),
                async || Ok(rig.answer()),
            )
            .await
            .unwrap();
            assert_eq!(refusal.result, AnswerResult::Refused);
            assert_eq!(refusal.code, "here_unreadable");
            assert_eq!(rig.snapshot(), before);
        }
    }
}

#[tokio::test]
async fn repeating_an_interrupted_stopped_undo_stages_without_exchanging() {
    let rig = Rig::new(Original::Nonempty);
    rig.forward(Forward::Acknowledged);
    let before = rig.snapshot();
    assert_eq!(
        receive_undo(
            &rig.call(),
            &mut |_| Err(io::Error::other("closed")),
            async || Ok(rig.answer())
        )
        .await,
        Err(STOPPED)
    );
    assert_eq!(rig.snapshot(), before);

    let run = Run::default();
    {
        let _cut = transaction_tests::observe(|at, _| {
            if at == Boundary::Step("after original handoff") {
                Err(STOPPED)
            } else {
                Ok(())
            }
        });
        assert_eq!(
            rig.outcome(&run, &rig.call(), Ok(rig.answer()), &mut |_| Ok(()))
                .await,
            Err(STOPPED)
        );
    }
    assert_eq!(run.answers.get(), 1);
    assert_eq!(fs::read(rig.live().join("new")).unwrap(), NEW);
    assert_eq!(
        fs::read(rig.private().join(RETURN_PREVIOUS).join("old")).unwrap(),
        OLD
    );
    let record: Value =
        serde_json::from_slice(&fs::read(rig.private().join(RETURN_NAME)).unwrap()).unwrap();
    assert_eq!(record["data"]["phase"], "preparing");
    assert!(matches!(
        rig.receipt().undo_state,
        UndoState::Undoing(UndoDisposition::TakeBackAndReturn)
    ));
    assert_eq!(stage(&rig, Ok(rig.answer())).await, Ok(UndoOutcome::Staged));
    assert_eq!(fs::read(rig.live().join("new")).unwrap(), NEW);
    assert!(rig.sentinel().is_file());
    assert!(!rig.taken_back().exists());
}
