use super::*;

fn assert_fold_refused(operations: &mut Operations, record: &Record) {
    let before = operations.encode();
    let run_flags = operations
        .run
        .as_ref()
        .map(|run| (run.stop_met, run.scope_given_up));
    assert!(operations
        .check_step_spend_records(std::slice::from_ref(record), false)
        .is_err());
    let error = operations.apply(record).unwrap_err();
    assert!(
        matches!(error, FoldError::StepSpendQuestion(_)),
        "{error:?}"
    );
    assert!(!format!("{error:?}").contains(SENTINEL));
    assert_eq!(operations.encode(), before);
    assert_eq!(
        operations
            .run
            .as_ref()
            .map(|run| (run.stop_met, run.scope_given_up)),
        run_flags
    );
}

/// This build doesn't append such a question. A later one may, and its chats have to open here.
fn assert_only_append_refused(operations: &Operations, record: &Record) {
    let records = std::slice::from_ref(record);
    assert!(operations.check_step_spend_records(records, false).is_err());
    operations.check_step_spend_records(records, true).unwrap();
    let mut read = operations.clone();
    read.apply(record).unwrap();
    assert_eq!(saved(&read), Some(body(record)));
}

fn admit(operations: &mut Operations, question: &Record) {
    operations
        .check_step_spend_records(std::slice::from_ref(question), false)
        .unwrap();
    operations.apply(question).unwrap();
    assert_eq!(saved(operations), Some(body(question)));
}

fn eligible() -> Operations {
    folded(&[start(RUN), started(RUN, 1)])
}

pub(super) fn mark(start: &mut crate::record::RunStart) {
    start.auth_selection = None;
    start.submission_id = Some(format!("sub-{RUN}"));
    start.send_id = Some("fixture-send".into());
    start.run_choices =
        Some(json!({"record": {"queued_placement_id": format!("{RUN}:0123456789abcdef")}}));
    assert!(start.queued_placement_id().unwrap().is_some());
}

#[test]
fn step_spend_question_needs_the_actual_eligible_run_and_its_current_sign_in() {
    let lookup = question(Lookup);
    for mut operations in [
        Operations::default(),
        folded(&[start(RUN)]),
        folded(&[start(RUN), started(RUN, 1), ended(RUN)]),
    ] {
        assert_fold_refused(&mut operations, &lookup);
    }
    for operations in [
        folded(&[run_start(RUN), started(RUN, 1)]),
        folded(&[start(RUN), started(RUN, 1), cancel()]),
        folded(&[start(RUN), started(RUN, 1), auth(Value::Null)]),
        folded(&[
            start(RUN),
            started(RUN, 1),
            auth(json!({"credential_id": [SENTINEL]})),
        ]),
        folded(&[start(RUN), started(RUN, 1), auth(selection(NEXT_PAYER))]),
    ] {
        assert_only_append_refused(&operations, &lookup);
    }
    for invalid in ["", "  ", "payer\nname"] {
        let selection = json!({"credential_id": PAYER, "resolved_credential_id": invalid});
        let operations = folded(&[start(RUN), started(RUN, 1), auth(selection)]);
        assert_only_append_refused(&operations, &lookup);
    }
    let mut operations = eligible();
    operations.run.as_mut().unwrap().seeded = true;
    assert_fold_refused(&mut operations, &lookup);
    let run = operations.run.as_mut().unwrap();
    run.seeded = false;
    run.start.as_mut().unwrap().seeded = Some(true);
    assert_fold_refused(&mut operations, &lookup);
    let run = operations.run.as_mut().unwrap();
    run.start.as_mut().unwrap().seeded = None;
    mark(run.start.as_mut().unwrap());
    operations.apply(&auth(selection(PAYER))).unwrap();
    assert_fold_refused(&mut operations, &lookup);
    let placed = |placement: String| {
        build(
            StepSpendQuestionInput {
                placement_id: placement,
                ..input(Lookup)
            },
            terms(Lookup),
        )
    };
    let marker = format!("{RUN}:0123456789abcdef");
    assert_fold_refused(&mut operations, &placed(format!("{RUN}:fedcba9876543210")));
    admit(&mut operations, &placed(marker.clone()));
    // A routed start has its hold under an id of its own, too, but without the marker.
    admit(&mut eligible(), &placed(marker));

    for wrong in [
        StepSpendQuestionInput {
            step_id: 2,
            ..input(Lookup)
        },
        StepSpendQuestionInput {
            placement_id: "other-placement".into(),
            ..input(Lookup)
        },
        StepSpendQuestionInput {
            run_id: "other-run".into(),
            ..input(Lookup)
        },
    ] {
        assert_fold_refused(&mut eligible(), &build(wrong, terms(Lookup)));
    }
    let another_payer = build(
        StepSpendQuestionInput {
            credential_id: NEXT_PAYER.into(),
            ..input(Lookup)
        },
        terms(Lookup),
    );
    assert_only_append_refused(&eligible(), &another_payer);
    let mut resolved = folded(&[
        start(RUN),
        started(RUN, 1),
        auth(json!({"credential_id": PAYER, "resolved_credential_id": NEXT_PAYER})),
    ]);
    assert_only_append_refused(&resolved, &lookup);
    admit(&mut resolved, &another_payer);
}

#[test]
fn step_spend_question_cannot_disprove_a_missing_later_step_start() {
    let mut operations = eligible();
    operations.apply(&step_end(RUN)).unwrap();
    // The fold knows some provider step began. Proving the current StepStart belongs to the
    // writer, so admission for the next step cannot disprove a missing later StepStart.
    let next = build(
        StepSpendQuestionInput {
            step_id: 2,
            ..input(Lookup)
        },
        terms(Lookup),
    );
    admit(&mut operations, &next);
    let mut overflow = eligible();
    overflow.run.as_mut().unwrap().completed_steps = u64::MAX;
    assert_fold_refused(&mut overflow, &question(Lookup));
}

#[test]
fn step_spend_question_phases_are_ordered_without_resetting_terms_or_time() {
    for phase in [Lookup, Extension, Placement] {
        for paused in [false, true] {
            let mut operations = eligible();
            if paused {
                operations.apply(&pause()).unwrap();
            }
            admit(&mut operations, &question(phase));
            admit(&mut operations, &question(phase));
        }
    }

    let mut operations = eligible();
    admit(&mut operations, &question(Lookup));
    admit(&mut operations, &question(Placement));
    assert_only_append_refused(&operations, &question(Lookup));
    admit(&mut operations, &question(Extension));
    assert_only_append_refused(&operations, &question(Lookup));
    for key in ["request_id", "hold_id"] {
        let mut changed = terms(Extension);
        changed[key] = json!("other-id");
        assert_only_append_refused(&operations, &build(input(Extension), changed));
    }
    let mut retargeted = terms(Extension);
    retargeted["request_id"] = json!("extension-b");
    retargeted["hold_id"] = json!("hold-b");
    admit(&mut operations, &build(input(Extension), retargeted));
    admit(&mut operations, &question(Placement));

    let mut paused = eligible();
    admit(&mut paused, &question(Lookup));
    paused.apply(&pause()).unwrap();
    for changed in [
        StepSpendQuestionInput {
            started_at_ms: 20,
            ..input(Extension)
        },
        StepSpendQuestionInput {
            issuer: "other-issuer".into(),
            ..input(Extension)
        },
    ] {
        assert_only_append_refused(&paused, &build(changed, terms(Extension)));
    }
    for (key, value) in [
        ("est_cost_nanos", json!(1)),
        ("card", json!("never")),
        ("agent_id", json!("other-agent")),
        ("project_id", json!("other-project")),
        ("run_id", json!(RUN)),
    ] {
        let mut changed = terms(Extension);
        changed[key] = value;
        assert_only_append_refused(&paused, &build(input(Extension), changed));
    }
    let mut unpriced = terms(Extension);
    unpriced.as_object_mut().unwrap().remove("est_cost_nanos");
    let unpriced = build(input(Extension), unpriced);
    assert_only_append_refused(&paused, &unpriced);
    admit(&mut paused, &question(Extension));

    let mut positive_price = eligible();
    let mut priced = terms(Lookup);
    priced["est_cost_nanos"] = json!(17);
    admit(&mut positive_price, &build(input(Lookup), priced));
    assert_only_append_refused(&positive_price, &unpriced);
}

#[test]
fn step_spend_question_goes_to_another_owner_only_while_nothing_binds_it() {
    let asked = |phase, issuer: &str| {
        build(
            StepSpendQuestionInput {
                issuer: issuer.into(),
                ..input(phase)
            },
            terms(phase),
        )
    };
    for phase in [Lookup, Placement] {
        let mut operations = eligible();
        admit(&mut operations, &asked(phase, "first"));
        admit(&mut operations, &asked(phase, "second"));
        // The new owner has to answer the same question before the next one is asked.
        for next in [Lookup, Placement, Extension] {
            if next != phase {
                assert_only_append_refused(&operations, &asked(next, "third"));
            }
        }
        admit(&mut operations, &asked(Extension, "second"));
        assert_only_append_refused(&operations, &asked(Extension, "third"));
        assert_only_append_refused(&operations, &asked(Placement, "third"));
        admit(&mut operations, &asked(Placement, "second"));
    }

    // Asked before anybody was there, and again once the Spending Tracker is back.
    let mut operations = eligible();
    admit(&mut operations, &asked(Lookup, ""));
    admit(&mut operations, &asked(Lookup, "first"));
}

#[test]
fn step_spend_question_replay_rejects_mismatches_before_changing_the_fold() {
    let mut operations = eligible();
    admit(&mut operations, &question(Extension));
    for conflicting in mismatch_records() {
        assert_fold_refused(&mut operations, &conflicting);
    }
    operations.apply(&step_end(RUN)).unwrap();
    assert!(saved(&operations).is_none());
}

fn assert_checkpoint_refused(change: impl FnOnce(&mut Run)) {
    let mut operational = eligible();
    admit(&mut operational, &question(Extension));
    let run = operational.run.as_mut().unwrap();
    change(run);
    let checkpoint = checkpoint(operational);
    let error = crate::checkpoint::Checkpoint::decode(&checkpoint.encode()).unwrap_err();
    assert_eq!(error.at, "Run.step_spend_question");
    assert!(!format!("{error:?}").contains(SENTINEL));
}

fn checkpoint(operational: Operations) -> crate::checkpoint::Checkpoint {
    crate::checkpoint::Checkpoint {
        covers_through: 3,
        next_seq: 4,
        conversation: crate::fold::conversation::Conversation::new(false),
        operational,
        transcript_base: None,
        ledger_base: Some(3),
        activity_ms: None,
        media: None,
    }
}

#[test]
fn step_spend_question_checkpoint_rejects_a_question_for_another_run() {
    assert_checkpoint_refused(|run| {
        run.run_id = "other-run".into();
        run.start.as_mut().unwrap().run_id.clone_from(&run.run_id);
    });
}

#[test]
fn step_spend_question_checkpoint_requires_the_saved_start() {
    assert_checkpoint_refused(|run| run.start = None);
}

#[test]
fn step_spend_question_checkpoint_rejects_a_marked_start() {
    assert_checkpoint_refused(|run| mark(run.start.as_mut().unwrap()));
}

#[test]
fn step_spend_question_checkpoint_requires_a_provider_call() {
    assert_checkpoint_refused(|run| run.provider_call_started = false);
}

#[test]
fn step_spend_question_checkpoint_rejects_a_different_step() {
    assert_checkpoint_refused(|run| run.completed_steps = 1);
}

#[test]
fn step_spend_question_checkpoint_rejects_a_seeded_run_flag() {
    assert_checkpoint_refused(|run| run.seeded = true);
}

#[test]
fn step_spend_question_checkpoint_rejects_a_seeded_start_flag() {
    assert_checkpoint_refused(|run| run.start.as_mut().unwrap().seeded = Some(true));
}

#[test]
fn step_spend_question_checkpoint_ignores_later_cancel_and_sign_in_and_counts_held_bytes() {
    use crate::held::HeldBytes;

    let mut operations = eligible();
    let legacy_bytes = operations.run.as_ref().unwrap().encode();
    assert!(
        !crate::codec::Fields::new(&legacy_bytes, "Run").any(|field| field.unwrap().number == 42)
    );
    let before = operations.heap_bytes();
    let extension = question(Extension);
    admit(&mut operations, &extension);
    assert!(operations.heap_bytes() >= before + body(&extension).heap_bytes());
    operations.apply(&auth(selection(NEXT_PAYER))).unwrap();
    operations.apply(&cancel()).unwrap();
    let bytes = checkpoint(operations).encode();
    let decoded = crate::checkpoint::Checkpoint::decode(&bytes).unwrap();
    assert_eq!(decoded.encode(), bytes);
    assert_eq!(saved(&decoded.operational), Some(body(&extension)));

    let mut legacy = eligible();
    legacy.run.as_mut().unwrap().seeded = true;
    let bytes = checkpoint(legacy).encode();
    let decoded = crate::checkpoint::Checkpoint::decode(&bytes).unwrap();
    assert!(saved(&decoded.operational).is_none());
    assert_eq!(decoded.encode(), bytes);
}
