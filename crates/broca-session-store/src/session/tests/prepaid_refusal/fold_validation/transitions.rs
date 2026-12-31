use super::*;
use crate::codec::Message;
use crate::fold::conversation::Conversation;
use crate::record::{Billed, ConfigRefrozen};
use crate::session::tests::restore_boundary::queued;

mod pause_and_run;

fn routed_key(key: &str, admission: &str, decision: &str) -> Value {
    let mut frozen = selection();
    frozen["credential_id"] = json!(key);
    frozen["resolved_credential_id"] = json!(key);
    frozen["account_decision"]["admission_id"] = json!(admission);
    frozen["account_decision"]["decision_id"] = json!(decision);
    frozen
}

fn with_mode(mut start: Record, enabled: bool) -> Record {
    let Record::RunStart(run) = &mut start else {
        unreachable!()
    };
    run.refuse_spend_limit = enabled.then_some(true);
    start
}

fn pending(ops: &Operations) -> Option<&PendingPrepaidRefusal> {
    ops.run.as_ref().unwrap().pending_prepaid_refusal.as_deref()
}

fn checkpoint(ops: Operations, covers_through: u64) -> Checkpoint {
    Checkpoint {
        covers_through,
        next_seq: covers_through + 1,
        conversation: Conversation::new(false),
        operational: ops,
        transcript_base: None,
        ledger_base: Some(covers_through),
        activity_ms: None,
        media: None,
    }
}

fn checkpointed(ops: Operations, covers_through: u64) -> Operations {
    let bytes = checkpoint(ops, covers_through).encode();
    let decoded = Checkpoint::decode(&bytes).unwrap();
    assert_eq!(decoded.encode(), bytes, "checkpoint after {covers_through}");
    decoded.operational
}

fn replay_at_every_cut(history: &[Record], check: impl Fn(usize, &Operations)) {
    for cut in 0..=history.len() {
        let mut ops = fold(&history[..cut]);
        if cut != 0 {
            ops = checkpointed(ops, cut as u64);
            check(cut, &ops);
        }
        for (index, record) in history.iter().enumerate().skip(cut) {
            ops.apply_at(Some(index as u64 + 1), record).unwrap();
            check(index + 1, &ops);
        }
    }
}

#[test]
fn nonmatching_auth_refreezes_keep_the_captured_evidence() {
    let refusal = marked_attempt();
    let initial = [start(), step_start(), refusal.clone()];
    let evidence = accepted(&fold(&initial), &refusal, 3, "admission-A", "decision-A");
    let matching = routed_key("key-B", "admission-A", "decision-B");
    let mut unrelated = refreeze(matching.clone());
    let Record::AuthRefrozen(ref mut other_run) = unrelated else {
        unreachable!()
    };
    other_run.run_id = "other-run".into();
    let mut cases = vec![
        (
            "same key",
            refreeze(routed_key("key-A", "admission-A", "decision-B")),
        ),
        (
            "different admission",
            refreeze(routed_key("key-B", "admission-B", "decision-B")),
        ),
        (
            "empty key",
            refreeze(routed_key("", "admission-A", "decision-B")),
        ),
        ("another run", unrelated),
    ];
    for (name, pointer, value) in [
        ("no resolved key", "/resolved_credential_id", Value::Null),
        (
            "resolved refused key",
            "/resolved_credential_id",
            json!("key-A"),
        ),
        (
            "different resolved key",
            "/resolved_credential_id",
            json!("key-C"),
        ),
        (
            "no decision id",
            "/account_decision/decision_id",
            Value::Null,
        ),
        (
            "blank decision id",
            "/account_decision/decision_id",
            json!(" \t"),
        ),
        (
            "no admission id",
            "/account_decision/admission_id",
            Value::Null,
        ),
        (
            "blank admission id",
            "/account_decision/admission_id",
            json!(" \t"),
        ),
        ("not routed", "/account_decision/path", json!("pinned")),
        ("not apikey", "/auth_method", json!("oauth")),
    ] {
        let mut frozen = matching.clone();
        if value.is_null() {
            let (parent, field) = pointer.rsplit_once('/').unwrap();
            frozen
                .pointer_mut(parent)
                .unwrap()
                .as_object_mut()
                .unwrap()
                .remove(field);
        } else {
            *frozen.pointer_mut(pointer).unwrap() = value;
        }
        cases.push((name, refreeze(frozen)));
    }
    for (name, record) in cases {
        let Record::AuthRefrozen(refrozen) = &record else {
            unreachable!()
        };
        let latest = (refrozen.run_id == "r").then(|| refrozen.auth_selection.clone());
        let [start, step, refusal] = initial.clone();
        replay_at_every_cut(&[start, step, refusal, record], |seq, ops| {
            if seq == 4 {
                assert_eq!(
                    pending(ops).map(Message::encode),
                    Some(evidence.clone()),
                    "{name}"
                );
                assert_eq!(ops.run.as_ref().unwrap().refrozen_auth, latest, "{name}");
            }
        });
    }
}

#[test]
fn intermediate_refreezes_do_not_change_which_move_retires_evidence() {
    for refused_on_second_key in [false, true] {
        let (key, next, admission) = if refused_on_second_key {
            ("key-B", "key-C", "admission-B")
        } else {
            ("key-A", "key-B", "admission-A")
        };
        let mut history = vec![start_with_selection(Some(routed_key(
            "key-A",
            "admission-A",
            "d1",
        )))];
        if refused_on_second_key {
            history.push(refreeze(routed_key(key, admission, "d1")));
        }
        history.push(step_start());
        let refusal = attempt(1, key, key);
        history.push(refusal.clone());
        let attempt_seq = history.len();
        let evidence = accepted(
            &fold(&history),
            &refusal,
            attempt_seq as u64,
            admission,
            "d1",
        );
        history.extend([
            refreeze(routed_key(key, admission, "d2")),
            refreeze(routed_key(next, admission, "d1")),
            refreeze(routed_key(next, admission, "d3")),
        ]);
        replay_at_every_cut(&history, |seq, ops| {
            let actual = pending(ops).map(Message::encode);
            let expected = (attempt_seq..history.len())
                .contains(&seq)
                .then_some(&evidence);
            assert_eq!(
                actual.as_ref(),
                expected,
                "after record {seq}, refused key {key}"
            );
        });
    }
}

fn provider_facts(mut frozen: Value, ids: Option<&[&str]>) -> Value {
    let mut facts = json!({
        "state": "observed",
        "credential_id": frozen["credential_id"],
        "record_version": 1,
    });
    if let Some(ids) = ids {
        facts["provider_ids"] = json!(ids);
    }
    frozen["billing_vault_facts"] = facts;
    frozen
}

#[test]
fn matching_refreezes_do_not_require_provider_lists_or_clear_the_mode() {
    for mode in [false, true] {
        for (old, new) in [
            (None, None),
            (Some(&["p"][..]), Some(&["p"][..])),
            (Some(&["p"][..]), Some(&["other-provider"][..])),
            (Some(&["p"][..]), None),
            (None, Some(&["p"][..])),
        ] {
            let first = provider_facts(selection(), old);
            let next = provider_facts(routed_key("key-B", "admission-A", "decision-B"), new);
            let history = [
                with_mode(start_with_selection(Some(first)), mode),
                step_start(),
                marked_attempt(),
                refreeze(next.clone()),
            ];
            replay_at_every_cut(&history, |seq, ops| {
                let run = ops.run.as_ref().unwrap();
                assert_eq!(
                    run.start.as_ref().unwrap().refuse_spend_limit,
                    mode.then_some(true)
                );
                assert_eq!(pending(ops).is_some(), seq == 3, "{old:?} -> {new:?}");
                if seq == 4 {
                    assert_eq!(run.refrozen_auth.as_ref(), Some(&next));
                    assert!(run.finished.is_none());
                }
            });
        }
    }
}

fn unmarked_attempt(warm: bool) -> Record {
    let mut record = Record::decode(68, ATTEMPT_V28).unwrap();
    let Record::Attempt(attempt) = &mut record else {
        unreachable!()
    };
    attempt.billing = Some(json!({"reservation": {"warm": warm}}).into());
    record
}

#[test]
fn config_resume_steps_accounting_and_unmarked_attempts_keep_evidence() {
    let refusal = marked_attempt();
    let prefix = [start(), step_start(), refusal.clone()];
    let evidence = accepted(&fold(&prefix), &refusal, 3, "admission-A", "decision-A");
    let mut history = prefix.to_vec();
    history.extend([
        Record::ConfigRefrozen(ConfigRefrozen {
            run_id: "r".into(),
            ts_ms: None,
            renderer_version: 1,
            render_config: json!({}),
            context_limit: None,
        }),
        resumed(),
        step_start(),
        unmarked_attempt(false),
        unmarked_attempt(true),
        end_step(0, None),
        Record::Billed(Billed {
            run_id: "earlier-run".into(),
        }),
    ]);
    replay_at_every_cut(&history, |seq, ops| {
        let actual = pending(ops).map(Message::encode);
        assert_eq!(
            actual.as_ref(),
            (seq >= 3).then_some(&evidence),
            "after record {seq}"
        );
    });
}

#[test]
fn run_end_retires_evidence_but_preserves_the_mode() {
    for mode in [false, true] {
        let history = [
            with_mode(start(), mode),
            step_start(),
            marked_attempt(),
            end_run(),
        ];
        replay_at_every_cut(&history, |seq, ops| {
            let run = ops.run.as_ref().unwrap();
            assert_eq!(
                run.start.as_ref().unwrap().refuse_spend_limit,
                mode.then_some(true)
            );
            assert_eq!(pending(ops).is_some(), seq == 3);
            assert_eq!(run.finished, (seq == 4).then_some(RunFinishReason::Error));
        });
    }
}

#[test]
fn a_second_refusal_of_the_step_requires_a_matching_move() {
    let first = marked_attempt();
    let next = attempt(1, "key-B", "key-B");
    let history = [
        start(),
        queued("pending"),
        step_start(),
        first.clone(),
        refreeze(routed_key("key-B", "admission-A", "decision-B")),
        next.clone(),
    ];
    replay_at_every_cut(&history, |seq, ops| match seq {
        4 => {
            for record in [&first, &next] {
                rejects(&mut ops.clone(), Some(5), record, "already has pending");
            }
        }
        5 => assert!(pending(ops).is_none()),
        6 => {
            accepted(ops, &next, 6, "admission-A", "decision-B");
        }
        _ => {}
    });
}

cipher_tests!(append_checks_refreezes_before_a_second_refusal);

fn append_checks_refreezes_before_a_second_refusal(cipher: Cipher) {
    block_on(async {
        for seal in [false, true] {
            let root = Root::new();
            let store = LocalBackend::new(&root.0);
            let key = deployment(cipher);
            let mut session = Session::create(&store, addr(), triple(), &key, false)
                .await
                .unwrap();
            session
                .append(&[start(), step_start(), marked_attempt()], true)
                .await
                .unwrap();
            if seal {
                session.seal(None, 42).await.unwrap();
                session.close().await.unwrap();
                session = Session::load(&store, addr(), &triple(), &key)
                    .await
                    .unwrap();
            }
            let state = session.operations.encode();
            let head = store.read_head(&addr()).await.unwrap();
            let bytes = log_bytes(&session).await;
            let floor_path = root.0.join(FEATURE_FLOOR_FILENAME);
            let floor = std::fs::read(&floor_path).unwrap();
            let next_seq = session.next_seq();
            let second = attempt(1, "key-B", "key-B");
            let refused = [
                queued("must-not-be-queued"),
                refreeze(routed_key("key-B", "admission-A", "decision-A")),
                second.clone(),
            ];
            assert_fold_error(
                session.append(&refused, true).await.unwrap_err(),
                "already has pending",
            );
            assert_eq!(session.operations.encode(), state);
            assert_eq!(store.read_head(&addr()).await.unwrap(), head);
            assert_eq!(log_bytes(&session).await, bytes);
            assert_eq!(std::fs::read(floor_path).unwrap(), floor);
            assert_eq!(session.next_seq(), next_seq);
            assert!(!session.poisoned());

            let moved = refreeze(routed_key("key-B", "admission-A", "decision-B"));
            assert_eq!(
                session
                    .append(&[moved, second.clone()], true)
                    .await
                    .unwrap(),
                next_seq
            );
            let evidence = accepted(
                &session.operations,
                &second,
                next_seq + 1,
                "admission-A",
                "decision-B",
            );
            session.close().await.unwrap();
            let reopened = Session::load(&store, addr(), &triple(), &key)
                .await
                .unwrap();
            assert_eq!(
                pending(&reopened.operations).map(Message::encode),
                Some(evidence)
            );
        }
    });
}
