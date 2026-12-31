use super::{batch, fold, intent, queued, start, step_end, step_start};
use crate::checkpoint::Checkpoint;
use crate::codec::{DecodeErrorKind, Fields, Message as _};
use crate::fold::conversation::Conversation;
use crate::fold::operations::{FoldError, Operations, Resolution, Run};
use crate::record::{CancelPoint, Record, Steer, SteerPlace, StepEnd, StepStart, ToolHeld};
use broca_protocol::caller::{PauseReason, RunFinishReason};
use broca_protocol::content::FinishReason;
use broca_protocol::ids::ToolCallId;

fn end_of_answer(stop_met: bool) -> StepEnd {
    let Record::StepEnd(mut end) = step_end(0, stop_met) else {
        unreachable!()
    };
    end.finish_reason = Some(FinishReason::Stop);
    end
}

fn ended(end: StepEnd) -> Operations {
    fold(&[start(), step_start(), Record::StepEnd(end)]).unwrap()
}

fn marked_start(step_id: u64) -> StepStart {
    StepStart {
        run_id: "r".into(),
        step_id,
        mid: Some("reply".into()),
        started_at_ms: None,
        account_ref: None,
        steers: Vec::new(),
        answer_check: Some(true),
    }
}

fn refuse(mut operations: Operations, step: StepStart, reason: &'static str) {
    assert_eq!(operations.check_answer_check_start(&step), Err(reason));
    let before = operations.encode();
    let record = Record::StepStart(step);
    // Replay sees the decoded record. Explicit false is already refused by the decoder.
    let record = if let Record::StepStart(StepStart {
        answer_check: Some(false),
        ..
    }) = &record
    {
        record
    } else {
        Record::decode(record.kind(), &record.encode_body()).unwrap()
    };
    assert_eq!(
        operations.apply_at(Some(20), &record),
        Err(FoldError::InvalidAnswerCheckStart(reason))
    );
    assert_eq!(
        operations.encode(),
        before,
        "refusing {reason} changed the fold"
    );
}

#[test]
fn answer_check_extends_an_ordinary_natural_end_with_or_without_loop_finished() {
    for stop_met in [false, true] {
        let mut operations = ended(end_of_answer(stop_met));
        let run = operations.run.as_ref().unwrap();
        assert_eq!(
            run.natural_end.unwrap().stop,
            stop_met.then_some(RunFinishReason::Completed)
        );
        assert_eq!(run.answer_check_step, None);
        assert_eq!(
            run.resolution(),
            Resolution::Idle(RunFinishReason::Completed)
        );
        operations
            .apply(&Record::StepStart(marked_start(2)))
            .unwrap();
        let run = operations.run.as_ref().unwrap();
        assert_eq!(run.answer_check_step, Some(2));
        assert_eq!(run.natural_end, None);
        assert_eq!(run.resolution(), Resolution::Resume);
        assert_eq!(run.completed_steps, 1);
    }
}

#[test]
fn answer_check_names_each_invalid_run_or_step_clause() {
    let accepted = ended(end_of_answer(false));
    let refuse_run = |reason, change: fn(&mut Run)| {
        let mut operations = accepted.clone();
        change(operations.run.as_mut().unwrap());
        refuse(operations, marked_start(2), reason);
    };
    refuse_run("the step does not name the current run", |run| {
        run.run_id = "other".into()
    });
    refuse_run("the run is seeded", |run| run.seeded = true);
    refuse_run("the run is finished", |run| {
        run.finished = Some(RunFinishReason::Completed)
    });
    refuse_run("the run was cancelled", |run| {
        run.finished = Some(RunFinishReason::Cancelled)
    });
    refuse_run("the run has a cancellation pending", |run| {
        run.cancel = Some(CancelPoint::Now)
    });
    refuse_run("the run is hard-stopped", |run| {
        run.hard_stopped = Some(RunFinishReason::MaxSteps)
    });
    refuse_run("the run is paused", |run| {
        run.paused = Some(PauseReason::Restart)
    });
    refuse_run("the run is waiting for its account", |run| {
        run.account_limit_pause = Some(serde_json::json!({"resets_at_ms": 40}));
    });
    refuse_run("the run has no natural end", |run| run.natural_end = None);
    refuse_run("the run's natural end is not extendable", |run| {
        run.natural_end.as_mut().unwrap().extendable = false
    });
    refuse_run("the run's natural end has a limiting stop", |run| {
        run.natural_end.as_mut().unwrap().stop = Some(RunFinishReason::MaxSteps)
    });
    refuse_run("the last step did not record Stop or Other", |run| {
        run.last_finish_reason = Some(FinishReason::Length)
    });
    refuse_run("the last step did not record Stop or Other", |run| {
        run.last_finish_reason = None
    });
    refuse_run("the run has unknown tool outcomes", |run| {
        run.unknown.push(ToolCallId("call".into()))
    });
    refuse_run("the run already has an answer-check step", |run| {
        run.answer_check_step = Some(2)
    });
    refuse_run("the run has no completed step", |run| {
        run.completed_steps = 0
    });
    refuse_run("the next step number overflows", |run| {
        run.completed_steps = u64::MAX
    });
    refuse(
        accepted.clone(),
        marked_start(3),
        "the answer-check step is not the next step",
    );
    refuse(
        accepted.clone(),
        StepStart {
            steers: vec![SteerPlace { seq: 10, mid: None }],
            ..marked_start(2)
        },
        "the answer-check step would place steers",
    );
    refuse(
        accepted,
        StepStart {
            answer_check: Some(false),
            ..marked_start(2)
        },
        "the answer-check mark must be true or absent",
    );
}

#[test]
fn answer_check_cannot_start_while_the_session_is_held() {
    let mut operations = ended(end_of_answer(false));
    operations
        .apply(&Record::SessionHold(crate::record::SessionHold {
            on: true,
            rev: 1,
            reason: None,
            at_ms: 10,
        }))
        .unwrap();
    refuse(operations.clone(), marked_start(2), "the session is held");
    operations
        .apply(&Record::SessionHold(crate::record::SessionHold {
            on: false,
            rev: 2,
            reason: None,
            at_ms: 20,
        }))
        .unwrap();
    operations
        .apply(&Record::StepStart(marked_start(2)))
        .unwrap();
}

#[test]
fn answer_check_can_extend_a_naturally_ended_selected_turn() {
    let Record::QueuedSend(mut pending) = queued("selected", None) else {
        unreachable!()
    };
    pending.delivery = Some("selected_turn".into());
    pending.send_id = Some("new-send".into());
    pending.replaces_send_id = Some("previous-send".into());
    pending.request = Some(
        serde_json::json!({
            "model": {"provider_module_id": "stub", "model_id": "model"},
            "service_tier_level": null,
        })
        .into(),
    );
    let mut operations = fold(&[Record::QueuedSend(pending)]).unwrap();
    assert_eq!(operations.queue[0].selected_turn, Some(true));
    let Record::RunStart(mut run) = start() else {
        unreachable!()
    };
    run.submission_id = Some("selected".into());
    run.send_id = Some("new-send".into());
    operations.apply(&Record::RunStart(run)).unwrap();
    assert!(operations.queue.is_empty());
    operations.apply(&step_start()).unwrap();
    operations
        .apply(&Record::StepEnd(end_of_answer(false)))
        .unwrap();
    operations
        .apply(&Record::StepStart(marked_start(2)))
        .unwrap();
    assert_eq!(operations.run.as_ref().unwrap().answer_check_step, Some(2));
}

#[test]
fn answer_check_refuses_an_open_tool_batch_and_a_held_call() {
    let mut operations = ended(end_of_answer(false));
    operations.apply(&batch(&["call"])).unwrap();
    refuse(
        operations.clone(),
        marked_start(2),
        "the run has an open tool batch",
    );
    operations.apply(&intent("call")).unwrap();
    operations
        .apply(&Record::ToolHeld(ToolHeld {
            batch_id: "b".into(),
            tool_call_id: ToolCallId("call".into()),
            call_key: "key".into(),
            module: "module".into(),
            reason: "late".into(),
            detail_digest: None,
            held_at_ms: 10,
            sequential: true,
        }))
        .unwrap();
    assert!(matches!(
        operations.run.as_ref().unwrap().resolution(),
        Resolution::ProviderHeld(_)
    ));
    refuse(operations, marked_start(2), "a provider still holds a call");
}

#[test]
fn answer_check_refuses_both_loop_finished_with_step_count_and_budget_finalize() {
    for end in [
        StepEnd {
            limiting_stop_met: Some(true),
            ..end_of_answer(true)
        },
        StepEnd {
            budget_finalize: Some(true),
            ..end_of_answer(false)
        },
    ] {
        refuse(
            ended(end),
            marked_start(2),
            "the run's natural end is not extendable",
        );
    }
}

#[test]
fn answer_check_leaves_a_pending_steer_and_its_receipt_intact() {
    let mut operations = ended(end_of_answer(false));
    operations
        .apply_at(
            Some(10),
            &Record::Steer(Steer {
                named_speaker: None,
                kept_notice: None,
                media: Vec::new(),
                input: vec![crate::fold::media::tests::said("follow-up")],
                written_at_ms: None,
                tags_v1: None,
                receipt: Some(serde_json::json!({"send_id": "steer-id"}).into()),
                message_marks: None,
            }),
        )
        .unwrap();
    let pending = &operations.run.as_ref().unwrap().pending_steers[0];
    assert_eq!(pending.send_id.as_deref(), Some("steer-id"));
    assert_eq!(pending.seq, Some(10));
    refuse(operations, marked_start(2), "the run has pending steers");
}

#[test]
fn answer_check_replay_keeps_steers_for_the_next_ordinary_start() {
    for waiting in [false, true] {
        let mut operations = ended(end_of_answer(false));
        let mut start = marked_start(2);
        operations.apply(&Record::StepStart(start.clone())).unwrap();
        if waiting {
            operations
                .apply_at(
                    Some(10),
                    &Record::Steer(Steer {
                        named_speaker: None,
                        kept_notice: None,
                        media: Vec::new(),
                        input: vec![crate::fold::media::tests::said("follow-up")],
                        written_at_ms: None,
                        tags_v1: None,
                        receipt: None,
                        message_marks: None,
                    }),
                )
                .unwrap();
        }
        start.answer_check = None;
        operations.apply(&Record::StepStart(start.clone())).unwrap();
        let run = operations.run.as_ref().unwrap();
        assert_eq!(run.pending_messages(), usize::from(waiting));
        assert_eq!(run.answer_check_step, Some(2));
        let mut end = end_of_answer(false);
        end.step_id = 2;
        operations.apply(&Record::StepEnd(end)).unwrap();
        start.step_id = 3;
        operations.apply(&Record::StepStart(start)).unwrap();
        assert_eq!(operations.run.as_ref().unwrap().pending_messages(), 0);
    }
}

#[test]
fn answer_check_does_not_consume_a_send_queued_for_its_own_run() {
    let mut operations = ended(end_of_answer(false));
    operations.apply(&queued("next-run", None)).unwrap();
    let before = operations.queue.clone();
    operations
        .apply(&Record::StepStart(marked_start(2)))
        .unwrap();
    assert_eq!(operations.queue, before);
    assert_eq!(operations.run.unwrap().answer_check_step, Some(2));
}

#[test]
fn answer_check_step_start_preserves_legacy_bytes_and_requires_true() {
    let ordinary = StepStart {
        answer_check: None,
        ..marked_start(2)
    };
    let old_body = [
        0x12, 1, b'r', 0x20, 2, 0x32, 5, b'r', b'e', b'p', b'l', b'y',
    ];
    assert_eq!(ordinary.encode(), old_body);
    assert_eq!(StepStart::decode(&old_body).unwrap(), ordinary);
    assert_eq!(
        serde_json::to_string(&ordinary).unwrap(),
        r#"{"run_id":"r","step_id":2,"mid":"reply"}"#
    );

    let marked = marked_start(2);
    assert_eq!(marked.encode(), [&old_body[..], &[0x78, 1]].concat());
    assert_eq!(StepStart::decode(&marked.encode()).unwrap(), marked);
    assert_eq!(serde_json::to_value(&marked).unwrap()["answer_check"], true);

    let explicit_false = [&old_body[..], &[0x78, 0]].concat();
    let error = StepStart::decode(&explicit_false).unwrap_err();
    assert_eq!(error.at, "StepStart.answer_check");
    assert_eq!(
        error.kind,
        DecodeErrorKind::BadValue("must be true or absent")
    );
}

#[test]
fn answer_check_checkpoint_accepts_only_an_unseeded_step_in_bounds() {
    let operations = ended(end_of_answer(false));
    let checkpoint = Checkpoint {
        covers_through: 10,
        next_seq: 11,
        conversation: Conversation::new(false),
        operational: operations,
        transcript_base: None,
        ledger_base: None,
        activity_ms: None,
        media: None,
    };
    for (seeded, completed, step, valid) in [
        (false, 0, None, true),
        (true, 0, None, true),
        (false, 1, Some(2), true),
        (false, 8, Some(2), true),
        (false, u64::MAX, Some(u64::MAX), true),
        (false, 1, Some(0), false),
        (false, 1, Some(1), false),
        (false, 1, Some(3), false),
        (false, 0, Some(2), false),
        (true, 1, Some(2), false),
    ] {
        let mut checkpoint = checkpoint.clone();
        let run = checkpoint.operational.run.as_mut().unwrap();
        run.seeded = seeded;
        run.completed_steps = completed;
        run.answer_check_step = step;
        let bytes = checkpoint.encode();
        let reopened = Checkpoint::decode(&bytes);
        if valid {
            let reopened = reopened.unwrap();
            assert_eq!(reopened.encode(), bytes);
            let run = reopened.operational.run.unwrap();
            assert_eq!(run.answer_check_step, step);
            let field = Fields::new(&run.encode(), "Run")
                .map(Result::unwrap)
                .find(|field| field.number == 41)
                .map(|field| field.must);
            assert_eq!(field, step.map(|_| true));
        } else {
            let error = reopened.unwrap_err();
            assert_eq!(error.at, "Run.answer_check_step");
            assert!(matches!(error.kind, DecodeErrorKind::BadValue(_)));
        }
    }
}
