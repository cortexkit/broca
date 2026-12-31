use super::*;
use crate::record::{SpendLimitPause, SpendLimitQuestion};
use broca_protocol::spend_budget::{Period, Scope, SpendLimit};

fn pause_for(reason: PauseReason) -> Record {
    let Record::Pause(mut pause) = pause() else {
        unreachable!()
    };
    pause.reason = reason;
    Record::Pause(pause)
}

fn account_pause_with_deadline() -> Record {
    let Record::Pause(mut pause) = pause_for(PauseReason::AccountLimit) else {
        unreachable!()
    };
    pause.account_limit = Some(json!({"resume_not_before_ms": 123}).into());
    Record::Pause(pause)
}

fn spend_pause(question: SpendLimitQuestion, request_id: &str) -> Record {
    let Record::Pause(mut pause) = pause_for(PauseReason::SpendLimit) else {
        unreachable!()
    };
    pause.spend_limit = Some(Box::new(SpendLimitPause {
        detail: broca_protocol::SpendLimitReached::new(SpendLimit::new(
            Scope::Overall,
            Period::Day,
            20,
            21,
            5,
        )),
        question,
        request_id: request_id.into(),
    }));
    Record::Pause(pause)
}

fn continuation(seq: u64, admission: &str) -> Record {
    spend_pause(
        SpendLimitQuestion::RoutingContinuation {
            wall_attempt_seq: seq,
        },
        admission,
    )
}

fn active(mode: bool, evidence: bool) -> Vec<Record> {
    let mut records = vec![with_mode(start(), mode), step_start()];
    if evidence {
        records.push(marked_attempt());
    }
    records.push(queued("pending"));
    records
}

fn other_pause() -> Record {
    let Record::Pause(mut pause) = pause() else {
        unreachable!()
    };
    pause.run_id = "other".into();
    Record::Pause(pause)
}

fn other_run_end() -> Record {
    let Record::RunEnd(mut end) = end_run() else {
        unreachable!()
    };
    end.run_id = "other".into();
    Record::RunEnd(end)
}

fn starts_pending(run_id: &str) -> Record {
    let Record::RunStart(mut start) = start() else {
        unreachable!()
    };
    start.run_id = run_id.into();
    start.submission_id = Some("pending".into());
    Record::RunStart(start)
}

fn intervening_refreeze() -> Record {
    refreeze(routed_key("key-B", "admission-B", "decision-B"))
}

#[test]
fn prepaid_refusal_pauses_keep_the_captured_evidence() {
    for mode in [false, true] {
        let mut pauses = vec![
            pause_for(PauseReason::Restart),
            pause_for(PauseReason::AccountLimit),
            account_pause_with_deadline(),
        ];
        if !mode {
            pauses.push(continuation(3, "admission-A"));
        }
        for record in pauses {
            let Record::Pause(pause) = &record else {
                unreachable!()
            };
            let reason = pause.reason;
            let deadline = pause.account_limit.as_ref().map(|limit| limit.parse());
            let mut history = active(mode, true);
            // The newer selection does not change the refused continuation's identity.
            history.push(intervening_refreeze());
            let evidence = pending(&fold(&history)).unwrap().encode();
            history.push(record);
            replay_at_every_cut(&history, |seq, ops| {
                if seq == history.len() {
                    let run = ops.run.as_ref().unwrap();
                    assert_eq!(run.paused, Some(reason));
                    assert_eq!(run.account_limit_pause, deadline);
                    assert_eq!(pending(ops).unwrap().encode(), evidence);
                    assert_eq!(
                        run.start.as_ref().unwrap().refuse_spend_limit,
                        mode.then_some(true)
                    );
                }
            });
        }
    }
}

struct Refused {
    history: Vec<Record>,
    record: Record,
    why: &'static str,
}

fn refused_pauses() -> Vec<Refused> {
    let mut cases = Vec::new();
    let wrong_question = "spend-limit pause does not name the refused continuation";
    for record in [
        spend_pause(SpendLimitQuestion::BudgetOwner, "admission-A"),
        spend_pause(SpendLimitQuestion::RoutingAdmission, "admission-A"),
        continuation(2, "admission-A"),
        continuation(3, "unrelated-admission"),
    ] {
        cases.push(Refused {
            history: active(false, true),
            record,
            why: wrong_question,
        });
    }
    let mut history = active(false, true);
    history.push(intervening_refreeze());
    cases.push(Refused {
        history,
        record: continuation(3, "admission-B"),
        why: wrong_question,
    });
    for evidence in [false, true] {
        cases.push(Refused {
            history: active(true, evidence),
            record: continuation(3, "admission-A"),
            why: "run refuses spend-limit pauses",
        });
    }
    for reason in [PauseReason::AuthRequired, PauseReason::ToolHeld] {
        cases.push(Refused {
            history: active(false, true),
            record: pause_for(reason),
            why: "pause is incompatible with pending prepaid evidence",
        });
    }
    cases
}

fn refused_run_transitions() -> Vec<Refused> {
    let mut cases = Vec::new();
    for (mode, evidence) in [(true, false), (false, true), (true, true)] {
        for (record, why) in [
            (
                starts_pending("r"),
                "RunStart would replace the current marked run",
            ),
            (
                starts_pending("other"),
                "RunStart would replace the current marked run",
            ),
            (
                other_run_end(),
                "RunEnd does not name the current marked run",
            ),
            (other_pause(), "Pause does not name the current marked run"),
        ] {
            cases.push(Refused {
                history: active(mode, evidence),
                record,
                why,
            });
        }
    }
    let mut history = active(true, true);
    history.push(end_run());
    cases.push(Refused {
        history,
        record: pause(),
        why: "Pause would reopen a finished run with the mode",
    });
    cases
}

fn verify_direct_refusals(cases: Vec<Refused>) {
    for Refused {
        history,
        record,
        why,
    } in cases
    {
        replay_at_every_cut(&history, |seq, ops| {
            if seq == history.len() {
                let mut ops = ops.clone();
                let before = ops.encode();
                let outcome = ops.apply_at(Some(seq as u64 + 1), &record);
                assert_eq!(
                    outcome,
                    Err(FoldError::PrepaidRefusalTransition(why)),
                    "{record:?}"
                );
                assert_eq!(ops.encode(), before);
                assert_eq!(ops.queue[0].submission_id, "pending");
            }
        });
    }
}

#[test]
fn prepaid_refusal_rejects_each_incompatible_pause() {
    verify_direct_refusals(refused_pauses());
}

#[test]
fn prepaid_refusal_rejects_run_replacement_cross_run_end_and_reopening() {
    verify_direct_refusals(refused_run_transitions());
}

#[test]
fn prepaid_refusal_allows_legacy_transitions_when_the_run_is_not_marked() {
    for (record, paused, finished, remaining) in [
        (other_pause(), Some(PauseReason::Restart), None, 1),
        (other_run_end(), None, Some(RunFinishReason::Error), 1),
        (starts_pending("r"), None, None, 0),
        (starts_pending("other"), None, None, 0),
        (
            pause_for(PauseReason::AuthRequired),
            Some(PauseReason::AuthRequired),
            None,
            1,
        ),
        (
            pause_for(PauseReason::ToolHeld),
            Some(PauseReason::ToolHeld),
            None,
            1,
        ),
        (
            spend_pause(SpendLimitQuestion::BudgetOwner, "budget"),
            Some(PauseReason::SpendLimit),
            None,
            1,
        ),
    ] {
        let mut history = active(false, false);
        history.push(record);
        replay_at_every_cut(&history, |seq, ops| {
            if seq == history.len() {
                let run = ops.run.as_ref().unwrap();
                assert_eq!(run.paused, paused);
                assert_eq!(run.finished, finished);
                assert_eq!(ops.queue.len(), remaining);
                assert!(pending(ops).is_none());
            }
        });
    }

    // RunEnd clears the evidence, so it no longer restricts a later pause.
    for evidence in [false, true] {
        let mut reopening = active(false, evidence);
        reopening.extend([end_run(), pause_for(PauseReason::AuthRequired)]);
        replay_at_every_cut(&reopening, |seq, ops| {
            if seq == reopening.len() {
                let run = ops.run.as_ref().unwrap();
                assert_eq!(run.paused, Some(PauseReason::AuthRequired));
                assert_eq!(run.finished, None);
                assert!(pending(ops).is_none());
            }
        });
    }

    // The mode alone does not restrict pause reasons other than SpendLimit on an open run.
    for reason in [PauseReason::AuthRequired, PauseReason::ToolHeld] {
        let mut history = active(true, false);
        history.push(pause_for(reason));
        replay_at_every_cut(&history, |seq, ops| {
            if seq == history.len() {
                assert_eq!(ops.run.as_ref().unwrap().paused, Some(reason));
                assert!(pending(ops).is_none());
            }
        });
    }
}

#[test]
fn prepaid_refusal_allows_a_queued_start_after_a_real_terminal() {
    for (mode, evidence) in [(true, false), (false, true), (true, true)] {
        let mut history = active(mode, evidence);
        history.extend([end_run(), starts_pending("other")]);
        replay_at_every_cut(&history, |seq, ops| {
            if seq == history.len() {
                let run = ops.run.as_ref().unwrap();
                assert_eq!(run.run_id, "other");
                assert_eq!(run.finished, None);
                assert_eq!(run.start.as_ref().unwrap().refuse_spend_limit, None);
                assert!(pending(ops).is_none());
                assert!(ops.queue.is_empty());
            }
        });
    }
}

#[test]
fn prepaid_refusal_checkpoint_rejects_each_incompatible_pause_reason() {
    for (mode, evidence, reason, why) in [
        (
            false,
            true,
            PauseReason::AuthRequired,
            "pause is incompatible with pending prepaid evidence",
        ),
        (
            false,
            true,
            PauseReason::ToolHeld,
            "pause is incompatible with pending prepaid evidence",
        ),
        (
            true,
            false,
            PauseReason::SpendLimit,
            "run refuses spend-limit pauses",
        ),
        (
            true,
            true,
            PauseReason::SpendLimit,
            "run refuses spend-limit pauses",
        ),
    ] {
        let history = active(mode, evidence);
        let mut ops = fold(&history);
        ops.run.as_mut().unwrap().paused = Some(reason);
        let body = checkpoint(ops, history.len() as u64).encode();
        assert_eq!(
            Checkpoint::decode(&body).unwrap_err(),
            DecodeError::new("Run.paused", DecodeErrorKind::BadValue(why))
        );
    }
}

cipher_tests!(
    prepaid_refusal_transition_preflight_preserves_append_and_writer,
    prepaid_refusal_transition_preflight_sees_terminal_and_refreeze_in_batch,
    prepaid_refusal_transition_preflight_checks_seal_carry_before_intent,
);

fn assert_transition_error(error: SessionError, why: &str) {
    assert!(
        matches!(
            &error, SessionError::Fold(message)
                if message.contains("PrepaidRefusalTransition(") && message.contains(why)
        ),
        "{error:?}"
    );
}

fn prepaid_refusal_transition_preflight_preserves_append_and_writer(cipher: Cipher) {
    block_on(async {
        for Refused {
            history,
            record,
            why,
        } in refused_pauses()
            .into_iter()
            .chain(refused_run_transitions())
        {
            // Check a transition after a predecessor in its own batch, alone against the
            // open log, and alone when the state comes from a checkpoint.
            for (split, seal) in [(0, false), (history.len(), false), (history.len(), true)] {
                let root = Root::new();
                let store = LocalBackend::new(&root.0);
                let key = deployment(cipher);
                let mut session = Session::create(&store, addr(), triple(), &key, false)
                    .await
                    .unwrap();
                if split != 0 {
                    session.append(&history[..split], true).await.unwrap();
                }
                if seal {
                    session.seal(None, 42).await.unwrap();
                    session.close().await.unwrap();
                    session = Session::load(&store, addr(), &triple(), &key)
                        .await
                        .unwrap();
                }
                let before = crate::session::tests::state(&session);
                let head = store.read_head(&addr()).await.unwrap();
                let log = log_bytes(&session).await;
                let floor_path = root.0.join(FEATURE_FLOOR_FILENAME);
                let floor = read_floor(&floor_path).unwrap();
                let first = session.next_seq();
                let mut batch = history[split..].to_vec();
                batch.push(record.clone());
                let error = session.append(&batch, true).await.unwrap_err();
                assert_transition_error(error, why);
                assert_eq!(crate::session::tests::state(&session), before);
                assert_eq!(store.read_head(&addr()).await.unwrap(), head);
                assert_eq!(log_bytes(&session).await, log);
                assert_eq!(read_floor(&floor_path).unwrap(), floor);
                assert_eq!(session.next_seq(), first);
                assert!(!session.poisoned());
                assert_eq!(
                    session
                        .append(&[queued("still-usable")], true)
                        .await
                        .unwrap(),
                    first
                );
            }
        }
    });
}

fn prepaid_refusal_transition_preflight_sees_terminal_and_refreeze_in_batch(cipher: Cipher) {
    block_on(async {
        for seal in [false, true] {
            let root = Root::new();
            let store = LocalBackend::new(&root.0);
            let key = deployment(cipher);
            let mut session = Session::create(&store, addr(), triple(), &key, false)
                .await
                .unwrap();
            let history = active(false, true);
            let first = session.append(&history, true).await.unwrap();
            if seal {
                session.seal(None, 42).await.unwrap();
            }
            let before = pending(&session.operations).unwrap().encode();
            session
                .append(
                    &[
                        intervening_refreeze(),
                        continuation(first + 2, "admission-A"),
                    ],
                    true,
                )
                .await
                .unwrap();
            assert_eq!(
                session.operations.run.as_ref().unwrap().paused,
                Some(PauseReason::SpendLimit)
            );
            assert_eq!(pending(&session.operations).unwrap().encode(), before);

            session
                .append(
                    &[
                        refreeze(routed_key("key-C", "admission-A", "decision-C")),
                        pause_for(PauseReason::AuthRequired),
                    ],
                    true,
                )
                .await
                .unwrap();
            assert_eq!(
                session.operations.run.as_ref().unwrap().paused,
                Some(PauseReason::AuthRequired)
            );
            assert!(pending(&session.operations).is_none());

            session
                .append(&[end_run(), with_mode(start(), true)], true)
                .await
                .unwrap();
            session
                .append(&[end_run(), starts_pending("other")], true)
                .await
                .unwrap();
            assert!(session.operations.queue.is_empty());
            let expected = session.operations.encode();
            session.close().await.unwrap();
            let reopened = Session::load(&store, addr(), &triple(), &key)
                .await
                .unwrap();
            assert_eq!(reopened.operations.encode(), expected);
            assert_eq!(reopened.operations.run.as_ref().unwrap().run_id, "other");
        }
    });
}

fn prepaid_refusal_transition_preflight_checks_seal_carry_before_intent(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let first = session.append(&active(false, true), true).await.unwrap();
        let head = store.read_head(&addr()).await.unwrap();
        let log = log_bytes(&session).await;
        let before = crate::session::tests::state(&session);
        let next = session.next_seq();
        let refused = [
            intervening_refreeze(),
            continuation(first + 2, "admission-B"),
        ];
        let carry = Carry {
            records: &refused,
            ..Default::default()
        };
        assert_transition_error(
            session.seal_carrying(None, &carry, 42).await.unwrap_err(),
            "spend-limit pause does not name the refused continuation",
        );
        assert_eq!(crate::session::tests::state(&session), before);
        assert_eq!(store.read_head(&addr()).await.unwrap(), head);
        assert_eq!(log_bytes(&session).await, log);
        assert_eq!(session.next_seq(), next);
        assert!(!session.poisoned());

        let accepted = [
            intervening_refreeze(),
            continuation(first + 2, "admission-A"),
        ];
        let carry = Carry {
            records: &accepted,
            ..Default::default()
        };
        session.seal_carrying(None, &carry, 42).await.unwrap();
        let expected = session.operations.encode();
        session.close().await.unwrap();
        let reopened = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_eq!(reopened.operations.encode(), expected);
        assert_eq!(
            reopened.operations.run.as_ref().unwrap().paused,
            Some(PauseReason::SpendLimit)
        );
        assert_eq!(
            pending(&reopened.operations).unwrap().refused_admission_id,
            "admission-A"
        );
    });
}
