use super::*;
use crate::fold::operations::{FoldError, Operations};
use crate::record::{AuthRefrozen, Pause, Resumed, StepEnd};
use crate::session::seal::Carry;
use broca_protocol::caller::PauseReason;
use serde_json::Value;

mod transitions;

fn next_step(id: u64) -> Record {
    let Record::StepStart(mut step) = step_start() else {
        unreachable!()
    };
    step.step_id = id;
    Record::StepStart(step)
}

fn end_step(call_count: u32, stopped: Option<bool>) -> Record {
    Record::StepEnd(StepEnd {
        run_id: "r".into(),
        step_id: 1,
        usage: None,
        finish_reason: None,
        retries_used: 0,
        service_tier_used: None,
        speed_used: None,
        call_count,
        fallback: None,
        hooks: None,
        budget_finalize: None,
        total_usage: None,
        stop_met: None,
        limiting_stop_met: None,
        by_model: Vec::new(),
        estimated: Vec::new(),
        stopped,
    })
}

fn attempt(step: u64, key: &str, account: &str) -> Record {
    let Record::Attempt(mut attempt) = marked_attempt() else {
        unreachable!()
    };
    attempt.step_id = step;
    let evidence = attempt.prepaid_refusal.as_mut().unwrap();
    evidence.credential_id = key.into();
    evidence.routed_account = account.into();
    Record::Attempt(attempt)
}

fn pause() -> Record {
    Record::Pause(Pause {
        run_id: "r".into(),
        reason: PauseReason::Restart,
        ts_ms: None,
        error: None,
        account_limit: None,
        spend_limit: None,
        unsettled: None,
        routing_admission: None,
    })
}

fn resumed() -> Record {
    Record::Resumed(Resumed {
        run_id: "r".into(),
        resumed_from_seq: 2,
        messages: 0,
        model_steps: 0,
        tool_results: 0,
        redone: Vec::new(),
        indeterminate: Vec::new(),
        terminal_batch: None,
    })
}

fn end_run() -> Record {
    Record::RunEnd(RunEnd {
        run_id: "r".into(),
        reason: RunFinishReason::Error,
        usage: None,
        ts_ms: None,
        retries_used: 0,
        interrupt_reason: None,
        error: None,
    })
}

fn refreeze(selection: Value) -> Record {
    Record::AuthRefrozen(AuthRefrozen {
        replaces: None,
        run_id: "r".into(),
        ts_ms: None,
        auth_selection: selection,
    })
}

fn fold(records: &[Record]) -> Operations {
    let mut ops = Operations::default();
    for (index, record) in records.iter().enumerate() {
        ops.apply_at(Some(index as u64 + 1), record).unwrap();
    }
    ops
}

fn rejects(ops: &mut Operations, seq: Option<u64>, record: &Record, why: &str) {
    let before = ops.encode();
    let err = ops.apply_at(seq, record).unwrap_err();
    assert!(
        matches!(err, FoldError::PrepaidRefusal(reason) if reason.contains(why)),
        "{err:?}"
    );
    assert_eq!(ops.encode(), before);
}

fn accepted(
    ops: &Operations,
    record: &Record,
    seq: u64,
    admission: &str,
    decision: &str,
) -> Vec<u8> {
    let Record::Attempt(attempt) = record else {
        unreachable!()
    };
    let pending = ops
        .run
        .as_ref()
        .unwrap()
        .pending_prepaid_refusal
        .as_ref()
        .unwrap();
    assert_eq!(pending.step_id, attempt.step_id);
    assert_eq!(pending.attempt_seq, seq);
    assert_eq!(pending.refused_admission_id, admission);
    assert_eq!(pending.refused_decision_id, decision);
    assert_eq!(
        pending.refusal.encode(),
        attempt.prepaid_refusal.as_ref().unwrap().encode()
    );
    pending.encode()
}

#[test]
fn marked_attempt_requires_a_sequence_and_current_unpaused_run() {
    let attempt = marked_attempt();
    let mut active = fold(&[start(), step_start()]);
    rejects(&mut active, None, &attempt, "no sequence");
    rejects(
        &mut Operations::default(),
        Some(1),
        &attempt,
        "current unfinished run",
    );

    let Record::Attempt(mut other_run) = attempt.clone() else {
        unreachable!()
    };
    other_run.run_id = "other-run".into();
    rejects(
        &mut active,
        Some(3),
        &Record::Attempt(other_run),
        "current unfinished run",
    );
    rejects(
        &mut fold(&[start(), step_start(), end_run()]),
        Some(4),
        &attempt,
        "current unfinished run",
    );

    active.apply_at(Some(3), &pause()).unwrap();
    rejects(&mut active, Some(4), &attempt, "paused run");
    active.apply_at(Some(4), &resumed()).unwrap();
    rejects(&mut active, Some(5), &attempt, "paused run");
    active.apply_at(Some(5), &step_start()).unwrap();
    active.apply_at(Some(6), &attempt).unwrap();
    accepted(&active, &attempt, 6, "admission-A", "decision-A");
    rejects(&mut active, Some(7), &attempt, "already has pending");
}

#[test]
fn marked_attempt_checks_only_the_durable_provider_step_facts() {
    let one = marked_attempt();
    let two = attempt(2, "key-A", "key-A");
    for (prefix, record) in [
        (vec![start()], &one),
        (vec![start(), step_start()], &two),
        (vec![start(), step_start(), end_step(1, None)], &one),
        (vec![start(), step_start(), end_step(0, None)], &two),
    ] {
        let next = prefix.len() as u64 + 1;
        rejects(
            &mut fold(&prefix),
            Some(next),
            record,
            "current provider step",
        );
    }
    for (prefix, record) in [
        // A missing second StepStart is invisible once a tool-producing step has ended.
        ([start(), step_start(), end_step(1, None)], &two),
        // Stopping a step does not close it in the stored step records.
        ([start(), step_start(), end_step(0, Some(true))], &one),
    ] {
        let mut ops = fold(&prefix);
        ops.apply_at(Some(4), record).unwrap();
        accepted(&ops, record, 4, "admission-A", "decision-A");
    }
}

fn start_with_selection(selection: Option<Value>) -> Record {
    let Record::RunStart(mut start) = start() else {
        unreachable!()
    };
    start.auth_selection = selection;
    Record::RunStart(start)
}

fn selection() -> Value {
    let Record::RunStart(start) = start() else {
        unreachable!()
    };
    start.auth_selection.unwrap()
}

#[test]
fn marked_attempt_validates_each_frozen_selection_fact() {
    let keyed = attempt(1, "key-A", "key-A");
    for (selection, why) in [
        (None, "no frozen auth selection"),
        (Some(json!("key-A")), "selection is unreadable"),
    ] {
        let mut ops = fold(&[start_with_selection(selection), step_start()]);
        rejects(&mut ops, Some(3), &keyed, why);
    }
    for (path, member, change, why) in [
        ("", "credential_id", None, "selection is unreadable"),
        (
            "",
            "credential_id",
            Some(json!("")),
            "selected credential differs",
        ),
        (
            "",
            "credential_id",
            Some(json!("key-B")),
            "selected credential differs",
        ),
        (
            "",
            "resolved_credential_id",
            None,
            "resolved credential differs",
        ),
        (
            "",
            "resolved_credential_id",
            Some(json!("key-B")),
            "resolved credential differs",
        ),
        ("", "auth_method", None, "method is not apikey"),
        (
            "",
            "auth_method",
            Some(json!("oauth")),
            "method is not apikey",
        ),
        (
            "",
            "auth_method",
            Some(json!("chatgpt")),
            "method is not apikey",
        ),
        (
            "",
            "account_ref",
            Some(json!("different-account")),
            "selected account differs",
        ),
        ("", "account_decision", None, "no routed account decision"),
        (
            "/account_decision",
            "path",
            Some(json!("pinned")),
            "no routed account decision",
        ),
        (
            "/account_decision",
            "admission_id",
            None,
            "no nonblank admission id",
        ),
        (
            "/account_decision",
            "admission_id",
            Some(json!(" \n")),
            "no nonblank admission id",
        ),
        (
            "/account_decision",
            "decision_id",
            None,
            "no nonblank decision id",
        ),
        (
            "/account_decision",
            "decision_id",
            Some(json!(" \t")),
            "no nonblank decision id",
        ),
        (
            "/account_decision",
            "conversation_key",
            None,
            "no conversation key",
        ),
        (
            "/account_decision",
            "conversation_key",
            Some(json!("")),
            "no conversation key",
        ),
        (
            "/account_decision",
            "routed_ref",
            None,
            "no routed reference",
        ),
        (
            "/account_decision",
            "routed_ref",
            Some(json!("")),
            "no routed reference",
        ),
    ] {
        let mut selected = selection();
        let object = selected.pointer_mut(path).unwrap().as_object_mut().unwrap();
        assert!(object.remove(member).is_some() || member == "account_ref");
        if let Some(value) = change {
            object.insert(member.into(), value);
        }
        let mut ops = fold(&[start_with_selection(Some(selected)), step_start()]);
        rejects(&mut ops, Some(3), &keyed, why);
    }

    for account_ref in [None, Some(json!("key-A"))] {
        let mut selected = selection();
        if let Some(account_ref) = account_ref {
            selected["account_ref"] = account_ref;
        }
        let mut ops = fold(&[start_with_selection(Some(selected)), step_start()]);
        ops.apply_at(Some(3), &keyed).unwrap();
        accepted(&ops, &keyed, 3, "admission-A", "decision-A");
    }
}

#[test]
fn marked_attempt_uses_latest_refreeze_and_captures_its_ids() {
    let mut frozen = selection();
    frozen["credential_id"] = json!("key-B");
    frozen["resolved_credential_id"] = json!("key-B");
    frozen["account_decision"]["admission_id"] = json!("admission-B");
    frozen["account_decision"]["decision_id"] = json!("decision-B");
    // routed_ref is opaque. Reusing the fixture's old value does not imply a key comparison.
    let mut ops = fold(&[start(), step_start(), refreeze(frozen)]);
    rejects(
        &mut ops,
        Some(4),
        &marked_attempt(),
        "selected credential differs",
    );
    let keyed = attempt(1, "key-B", "key-B");
    ops.apply_at(Some(4), &keyed).unwrap();
    let evidence = accepted(&ops, &keyed, 4, "admission-B", "decision-B");

    let mut later = selection();
    later["account_decision"]["admission_id"] = json!("different-admission");
    ops.apply_at(Some(5), &refreeze(later)).unwrap();
    assert_eq!(
        accepted(&ops, &keyed, 4, "admission-B", "decision-B"),
        evidence
    );

    let mut ops = fold(&[start(), step_start(), refreeze(Value::Null)]);
    rejects(
        &mut ops,
        Some(4),
        &marked_attempt(),
        "selection is unreadable",
    );
}

#[test]
fn standalone_checkpoint_checks_the_captured_ids_and_run_lifetime() {
    let checkpoint = Checkpoint::decode(CHECKPOINT_V30).unwrap();
    let wrapped = nested(checkpoint_run(CHECKPOINT_V30), 37);
    for (tag, at) in [
        (4, "PendingPrepaidRefusal.refused_admission_id"),
        (5, "PendingPrepaidRefusal.refused_decision_id"),
    ] {
        for value in [None, Some(Vec::new()), Some(b" \t".to_vec())] {
            let missing = value.is_none();
            let run = replace_len(
                checkpoint_run(CHECKPOINT_V30),
                37,
                Some(replace_len(wrapped, tag, value)),
            );
            let ops = replace_len(nested(CHECKPOINT_V30, 4), 1, Some(run));
            let body = replace_len(CHECKPOINT_V30, 4, Some(ops));
            let err = Checkpoint::decode(&body).unwrap_err();
            assert_eq!(err.at, at);
            assert_eq!(err.kind == DecodeErrorKind::Missing, missing);
        }
    }

    for finished in [false, true] {
        let mut checkpoint = checkpoint.clone();
        let run = checkpoint.operational.run.as_mut().unwrap();
        if finished {
            run.finished = Some(RunFinishReason::Error);
        } else {
            run.start = None;
        }
        let err = Checkpoint::decode(&checkpoint.encode()).unwrap_err();
        assert_eq!(err.at, "Run.pending_prepaid_refusal");
        assert!(matches!(err.kind, DecodeErrorKind::BadValue(_)));
    }

    // Neither the old selection nor an open provider step is required to read captured evidence.
    let mut checkpoint = checkpoint;
    checkpoint
        .operational
        .apply_at(Some(4), &end_step(0, None))
        .unwrap();
    let bytes = checkpoint.encode();
    let closed = Checkpoint::decode(&bytes).unwrap();
    assert_eq!(closed.operational.run.as_ref().unwrap().completed_steps, 1);
    assert_eq!(closed.encode(), bytes);
}

#[test]
fn unmarked_attempts_do_not_infer_evidence_from_errors() {
    for (status, error) in [
        (402, json!({"provider_code": "billing_exhausted"})),
        (429, json!({"provider_code": "quota_exhausted"})),
        (402, json!({"affordable_max_tokens": 30})),
        (400, json!({"provider_code": "invalid_request"})),
    ] {
        // A terminal record can describe the provider error, but it does not mark its attempt.
        let mut unmarked = Record::decode(68, ATTEMPT_V28).unwrap();
        let Record::Attempt(attempt) = &mut unmarked else {
            unreachable!()
        };
        attempt.http_status = Some(status);
        let unmarked = Record::decode(68, &unmarked.encode_body()).unwrap();
        let mut ops = fold(&[start_with_selection(None), pause()]);
        ops.apply(&unmarked).unwrap();
        assert!(ops.run.as_ref().unwrap().pending_prepaid_refusal.is_none());
        let Record::RunEnd(mut end) = end_run() else {
            unreachable!()
        };
        end.error = Some(error.clone().into());
        ops.apply(&Record::RunEnd(end)).unwrap();
        let run = ops.run.unwrap();
        assert_eq!(run.end_error, Some(error));
        assert!(run.pending_prepaid_refusal.is_none());
    }
}

cipher_tests!(
    fold_refusal_leaves_batch_unwritten_and_writer_usable,
    seal_carrying_checks_marked_attempts_before_change_intent,
    provider_step_validation_after_checkpoint_and_at_u64_max,
    preflight_accepts_legacy_step_limits,
    single_ledger_attempt_preflight_uses_its_batch_sequence,
    marked_append_and_seal_refuse_sequence_exhaustion_before_publication,
);

fn assert_fold_error(error: SessionError, why: &str) {
    assert!(
        matches!(&error, SessionError::Fold(message)
        if message.contains("PrepaidRefusal(") && message.contains(why)),
        "{error:?}"
    );
}

fn fold_refusal_leaves_batch_unwritten_and_writer_usable(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let state = super::super::state(&session);
        let head = store.read_head(&addr()).await.unwrap();
        let log = log_bytes(&session).await;
        let floor = read_floor(&root.0.join(FEATURE_FLOOR_FILENAME)).unwrap();
        let first = session.next_seq();
        for (batch, why) in [
            (
                vec![
                    start(),
                    input("one"),
                    step_start(),
                    pause(),
                    resumed(),
                    marked_attempt(),
                ],
                "paused run",
            ),
            (
                vec![
                    start(),
                    input("one"),
                    step_start(),
                    marked_attempt(),
                    marked_attempt(),
                ],
                "already has pending",
            ),
        ] {
            assert_fold_error(session.append(&batch, true).await.unwrap_err(), why);
            assert_eq!(super::super::state(&session), state);
            assert_eq!(store.read_head(&addr()).await.unwrap(), head);
            assert_eq!(log_bytes(&session).await, log);
            assert_eq!(
                read_floor(&root.0.join(FEATURE_FLOOR_FILENAME)).unwrap(),
                floor
            );
            assert!(!session.head().names(PREPAID_REFUSAL_FEATURE));
            assert_eq!(session.next_seq(), first);
            assert!(!session.poisoned());
        }

        let attempt = marked_attempt();
        let batch = [start(), input("one"), step_start(), attempt.clone()];
        assert_eq!(session.append(&batch, true).await.unwrap(), first);
        let bytes = accepted(
            &session.operations,
            &attempt,
            first + 3,
            "admission-A",
            "decision-A",
        );
        assert!(root.names_evidence());
        session.close().await.unwrap();
        let reopened = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_eq!(
            accepted(
                &reopened.operations,
                &attempt,
                first + 3,
                "admission-A",
                "decision-A"
            ),
            bytes
        );
    });
}

fn seal_carrying_checks_marked_attempts_before_change_intent(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        session
            .append(&[start(), step_start()], true)
            .await
            .unwrap();
        let state = super::super::state(&session);
        let head = store.read_head(&addr()).await.unwrap();
        let log = log_bytes(&session).await;
        let attempt = marked_attempt();
        let refused = Carry {
            records: &[attempt.clone(), attempt.clone()],
            ..Carry::default()
        };
        assert_fold_error(
            session.seal_carrying(None, &refused, 42).await.unwrap_err(),
            "already has pending",
        );
        assert_eq!(super::super::state(&session), state);
        assert_eq!(store.read_head(&addr()).await.unwrap(), head);
        assert_eq!(log_bytes(&session).await, log);
        assert!(!session.poisoned());
        assert!(!root.names_evidence());

        let carry = Carry {
            records: std::slice::from_ref(&attempt),
            ..Carry::default()
        };
        let carried_seq = session.next_seq() + 1;
        session.seal_carrying(None, &carry, 42).await.unwrap();
        let evidence = accepted(
            &session.operations,
            &attempt,
            carried_seq,
            "admission-A",
            "decision-A",
        );
        session.close().await.unwrap();
        let reopened = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_eq!(
            accepted(
                &reopened.operations,
                &attempt,
                carried_seq,
                "admission-A",
                "decision-A"
            ),
            evidence
        );
    });
}

fn provider_step_validation_after_checkpoint_and_at_u64_max(cipher: Cipher) {
    block_on(async {
        for completed in [1, u64::MAX] {
            let root = Root::new();
            let store = LocalBackend::new(&root.0);
            let key = deployment(cipher);
            let mut session = Session::create(&store, addr(), triple(), &key, false)
                .await
                .unwrap();
            session
                .append(&[start(), step_start(), end_step(1, None)], true)
                .await
                .unwrap();
            session.operations.run.as_mut().unwrap().completed_steps = completed;
            session.seal(None, 42).await.unwrap();
            session.close().await.unwrap();
            let mut session = Session::load(&store, addr(), &triple(), &key)
                .await
                .unwrap();
            assert_eq!(
                session.operations.run.as_ref().unwrap().completed_steps,
                completed
            );
            let seq = session.next_seq();
            if completed == 1 {
                let attempt = attempt(2, "key-A", "key-A");
                session
                    .append(&[next_step(2), attempt.clone()], true)
                    .await
                    .unwrap();
                accepted(
                    &session.operations,
                    &attempt,
                    seq + 1,
                    "admission-A",
                    "decision-A",
                );
            } else {
                let log = log_bytes(&session).await;
                let head = store.read_head(&addr()).await.unwrap();
                let state = super::super::state(&session);
                for step in [0, u64::MAX] {
                    let attempt = attempt(step, "key-A", "key-A");
                    rejects(
                        &mut session.operations.clone(),
                        Some(seq),
                        &attempt,
                        "current provider step",
                    );
                    assert_fold_error(
                        session.append(&[attempt], true).await.unwrap_err(),
                        "current provider step",
                    );
                }
                assert_eq!(super::super::state(&session), state);
                assert_eq!(log_bytes(&session).await, log);
                assert_eq!(store.read_head(&addr()).await.unwrap(), head);
                assert!(!root.names_evidence());
                assert!(!session.poisoned());
                session.append(&[end_run()], true).await.unwrap();
            }
        }
    });
}

fn preflight_accepts_legacy_step_limits(cipher: Cipher) {
    block_on(async {
        for (step, end) in [(2, end_step(1, None)), (1, end_step(0, Some(true)))] {
            let root = Root::new();
            let store = LocalBackend::new(&root.0);
            let mut session = Session::create(&store, addr(), triple(), &deployment(cipher), false)
                .await
                .unwrap();
            let attempt = attempt(step, "key-A", "key-A");
            let first = session
                .append(&[start(), step_start(), end, attempt.clone()], true)
                .await
                .unwrap();
            accepted(
                &session.operations,
                &attempt,
                first + 3,
                "admission-A",
                "decision-A",
            );
        }
    });
}

fn single_ledger_attempt_preflight_uses_its_batch_sequence(cipher: Cipher) {
    block_on(async {
        for with_input in [false, true] {
            let root = Root::new();
            let store = LocalBackend::new(&root.0);
            let mut session = Session::create(&store, addr(), triple(), &deployment(cipher), false)
                .await
                .unwrap();
            session
                .append(&[start(), step_start()], true)
                .await
                .unwrap();
            let first = session.next_seq();
            let state = super::super::state(&session);
            let make_batch = |attempt| {
                if with_input {
                    vec![input("before the marked record"), attempt]
                } else {
                    vec![attempt]
                }
            };
            let wrong_step = attempt(2, "key-A", "key-A");
            let rejected = session
                .append(&make_batch(wrong_step), true)
                .await
                .unwrap_err();
            assert_fold_error(rejected, "current provider step");
            assert_eq!(super::super::state(&session), state);
            assert_eq!(session.next_seq(), first);
            assert!(!root.names_evidence());
            assert!(!session.poisoned());

            let marked = marked_attempt();
            assert_eq!(
                session
                    .append(&make_batch(marked.clone()), true)
                    .await
                    .unwrap(),
                first
            );
            accepted(
                &session.operations,
                &marked,
                first + u64::from(with_input),
                "admission-A",
                "decision-A",
            );
        }
    });
}

fn marked_append_and_seal_refuse_sequence_exhaustion_before_publication(cipher: Cipher) {
    use crate::log::{self, ChainBase, LogEncoder, LogEnd};

    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let mut session = Session::create(&store, addr(), triple(), &deployment(cipher), false)
            .await
            .unwrap();
        session
            .append(&[start(), step_start()], true)
            .await
            .unwrap();
        let state = super::super::state(&session);
        let head = store.read_head(&addr()).await.unwrap();
        let bytes = log_bytes(&session).await;
        let bind = crate::session::log_bind(&session.head().session_id, &session.open_log().0);
        let frame_key = session.key.frame_key();
        let read = log::read(&bytes, &frame_key, &bind, bytes.len() as u64, |_| {
            Ok(ChainBase::default())
        })
        .unwrap();
        assert_eq!(read.end, LogEnd::Clean);
        let encoder_at = |seq| LogEncoder::resume(frame_key.clone(), bind.clone(), &read, seq);
        let next = session.next_seq();
        let marked = marked_attempt();
        let carry = Carry {
            records: std::slice::from_ref(&marked),
            ..Carry::default()
        };
        let why = "exhausts the log sequence range";

        session.encoder = encoder_at(u64::MAX);
        // A preflight for an ordinary carry does not reserve a sequence range for billing.
        session.check_queue_records(&[], 1).await.unwrap();
        session.check_queue_records(&[end_run()], 1).await.unwrap();
        assert_fold_error(session.append(carry.records, true).await.unwrap_err(), why);
        assert_fold_error(
            session.seal_carrying(None, &carry, 42).await.unwrap_err(),
            why,
        );

        session.encoder = encoder_at(u64::MAX - 1);
        // With one sequence left, either a suffix record or the seal's intent exhausts it.
        assert_fold_error(
            session
                .append(&[marked.clone(), end_run()], true)
                .await
                .unwrap_err(),
            why,
        );
        assert_fold_error(
            session.seal_carrying(None, &carry, 42).await.unwrap_err(),
            why,
        );
        assert_eq!(super::super::state(&session), state);
        assert_eq!(store.read_head(&addr()).await.unwrap(), head);
        assert_eq!(log_bytes(&session).await, bytes);
        assert_eq!(session.next_seq(), u64::MAX - 1);
        assert!(!session.head().names(PREPAID_REFUSAL_FEATURE));
        assert!(!root.names_evidence());
        assert!(!session.poisoned());

        session.check_queue_records(carry.records, 0).await.unwrap();
        // Restore the original cursor before writing: the frame's back-link cannot span the
        // artificial gap between the last stored record and the synthetic cursor.
        session.encoder = encoder_at(next);
        let seq = session.append(carry.records, true).await.unwrap();
        assert_eq!(seq, next);
        accepted(
            &session.operations,
            &marked,
            seq,
            "admission-A",
            "decision-A",
        );
    });
}
