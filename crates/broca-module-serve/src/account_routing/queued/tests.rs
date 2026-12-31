use super::answer::{check_grant_after_refresh, GrantTimeCheck};
use super::*;
use broca_protocol::{AuthMethod, BindPrincipal};
use broca_records::record::ConversationKeySource;
use broca_session_store::{
    codec::Value as _,
    record::{QueuedAdmission, QueuedSend, Record},
};
use cortexkit_role_routing::account::BudgetHold;
use serde_json::{json, Value};

#[path = "answer_tests.rs"]
mod answer_tests;
#[path = "exchange_tests.rs"]
mod exchange_tests;

const RUN: &str = "fixture-run";
const SUBMISSION: &str = "sub-fixture-run";
const SECOND: &str = "fixture-run:0123456789abcdef";

fn proposal(edit: impl FnOnce(&mut Value)) -> AccountQuestionInput {
    let mut params = json!({
        "provider": "fixture-route-provider", "model": "fixture-route-model",
        "affinity_model": "fixture-route-model", "conversation_key": "fixture-conversation",
        "admission_id": RUN, "mode": "admit", "caller": {"runner": "broca"},
        "initial_input_bytes": 64, "initial_input_estimated": true, "hold_wait_max_s": 0,
        "candidates": {"view_digest": "fixture-view", "accounts": [
            {"account_id": "fixture-account", "credential_id": "fixture-credential"},
            {"account_id": "other-account", "credential_id": "other-credential"}
        ]},
        "card": "never"
    });
    edit(&mut params);
    AccountQuestionInput {
        params: serde_json::from_value(params).unwrap(),
        auth_method: AuthMethod::Oauth,
        conversation_key_source: ConversationKeySource::Session,
        pinned_credential_id: None,
        base_wire_model_id: None,
        provider: "fixture-catalog-provider".into(),
        model: "fixture-catalog-model".into(),
        scope: None,
    }
}

fn unedited() -> AccountQuestionInput {
    proposal(|_| ())
}

fn bind() -> BindIdentity {
    BindIdentity::new("fixture-project", "fixture-harness", "fixture-session")
}

fn inputs<'a>(bind: &'a BindIdentity, proposed: AccountQuestionInput) -> QueuedQuestionInput<'a> {
    QueuedQuestionInput {
        bind,
        submission_id: SUBMISSION,
        run_id: RUN,
        authorized_scope: None,
        proposed,
        wire_mode_present: true,
        stored_decision_level: None,
        proposed_decision_level: None,
        now_ms: &|| 50,
        prior_grant: None,
        indications: QueuedIndications {
            person_changed_choice: false,
            waiting_for_account: true,
            spending_decision: SpendingDecision::NoneOutstanding,
            requires_no_card: false,
        },
    }
}

fn queued(submission_id: &str) -> Record {
    Record::QueuedSend(QueuedSend {
        wait_for_account: Some(true),
        replaces_send_id: None,
        refuse_spend_limit: None,
        submission_id: submission_id.into(),
        send_id: Some("fixture-send".into()),
        input: Vec::new(),
        setup: Vec::new(),
        written_at_ms: None,
        ts_ms: None,
        request: None,
        receipt: None,
        delivery: None,
        media: Vec::new(),
        message_marks: None,
        named_speaker: None,
        kept_notice: None,
    })
}

fn operations(saved: Option<AccountQuestionInput>) -> Operations {
    let mut operations = Operations::default();
    operations.apply(&queued(SUBMISSION)).unwrap();
    if let Some(saved) = saved {
        operations
            .apply(&Record::QueuedAdmission(QueuedAdmission {
                submission_id: SUBMISSION.into(),
                previous_id: None,
                question: Box::new(AccountQuestion::new(SUBMISSION, saved).unwrap()),
            }))
            .unwrap();
    }
    operations
}

fn stored(state: &Operations) -> &AccountQuestion {
    state.queue[0].account_question.as_deref().unwrap()
}

fn assert_repeat(state: &Operations, actual: PreparedQuestion) {
    assert_eq!(actual.action, QuestionAction::Repeat);
    let mut saved_bytes = Vec::new();
    stored(state).write(&mut saved_bytes);
    let mut actual_bytes = Vec::new();
    actual.question.write(&mut actual_bytes);
    assert!(!saved_bytes.is_empty());
    assert_eq!(actual_bytes, saved_bytes);
}

fn assert_replace(actual: PreparedQuestion) -> PreparedQuestion {
    assert_eq!(
        actual.action,
        QuestionAction::Replace {
            previous_id: RUN.into()
        }
    );
    actual
}

#[test]
fn prepare_checks_exactly_one_opted_in_keyed_send_and_run_binding() {
    let bind = bind();
    let check = |state: &Operations| inputs(&bind, unedited()).prepare(state);
    let mut state = operations(None);
    state.apply(&queued("sub-other")).unwrap();
    let first = check(&state).unwrap();
    assert_eq!(first.action, QuestionAction::Install);
    assert_eq!(first.checked.admission.params.admission_id, RUN);
    assert_eq!(
        inputs(&bind, proposal(|p| p["admission_id"] = json!(SECOND)))
            .prepare(&state)
            .unwrap()
            .checked
            .admission
            .params
            .admission_id,
        SECOND
    );

    state.queue.push(state.queue[0].clone());
    assert_eq!(
        check(&state).unwrap_err(),
        QuestionRefusal::AmbiguousPending
    );
    state.queue.pop();
    for opt_in in [None, Some(false)] {
        state.queue[0].wait_for_account = opt_in;
        assert_eq!(
            check(&state).unwrap_err(),
            QuestionRefusal::IneligiblePending
        );
    }
    state.queue[0].wait_for_account = Some(true);
    for id in [None, Some(String::new())] {
        state.queue[0].send_id = id;
        assert_eq!(
            check(&state).unwrap_err(),
            QuestionRefusal::IneligiblePending
        );
    }
    state.queue.remove(0);
    assert_eq!(check(&state).unwrap_err(), QuestionRefusal::MissingPending);

    let state = operations(None);
    for (submission, run) in [
        ("fixture-run", RUN),
        (SUBMISSION, "different-run"),
        ("sub-", ""),
    ] {
        let mut input = inputs(&bind, unedited());
        input.submission_id = submission;
        input.run_id = run;
        assert_eq!(
            input.prepare(&state).unwrap_err(),
            QuestionRefusal::RunBinding
        );
    }
}

#[test]
fn prepare_does_not_fall_back_on_invalid_fresh_or_stored_questions() {
    let bind = bind();
    let mut state = operations(Some(unedited()));
    for input in [
        proposal(|p| p["admission_id"] = json!("foreign-run")),
        proposal(|p| p["affinity_model"] = json!("wrong-model")),
        proposal(|p| p["decision_id"] = json!("")),
    ] {
        assert_eq!(
            inputs(&bind, input).prepare(&state).unwrap_err(),
            QuestionRefusal::InvalidQuestion
        );
    }
    state.queue[0].account_question = Some(Box::new(
        AccountQuestion::new(
            "sub-foreign",
            proposal(|p| p["admission_id"] = json!("foreign")),
        )
        .unwrap(),
    ));
    assert_eq!(
        inputs(&bind, unedited()).prepare(&state).unwrap_err(),
        QuestionRefusal::InvalidQuestion
    );
}

fn scope() -> SessionScope {
    SessionScope {
        owner: BindPrincipal::Reserved {
            module_id: "prefrontal-core".into(),
        },
        scope_ref: "fixture-scope".into(),
        scope_epoch: 7,
        flow_id: Some("fixture-flow".into()),
        sender: Some(BindPrincipal::Direct),
        agent_id: Some("fixture-agent".into()),
        run_id: None,
        agent_id_frozen: true,
    }
}

#[test]
fn scope_requires_authorized_identity_and_a_nondecreasing_epoch() {
    let bind = bind();
    let old = scope();
    let mut saved = unedited();
    saved.scope = Some(old.clone());
    let state = operations(Some(saved));
    let check = |stored_state: &Operations, proposed, authorized_scope: Option<&SessionScope>| {
        let mut input = inputs(&bind, unedited());
        input.proposed.scope = proposed;
        input.authorized_scope = authorized_scope;
        input.prepare(stored_state)
    };

    let later = SessionScope {
        owner: BindPrincipal::Reserved {
            module_id: "prefrontal".into(),
        },
        scope_epoch: 8,
        ..old.clone()
    };
    assert_repeat(
        &state,
        check(&state, Some(later.clone()), Some(&later)).unwrap(),
    );
    assert_eq!(
        check(&state, Some(old.clone()), Some(&later)).unwrap_err(),
        QuestionRefusal::ScopeMismatch
    );
    assert_eq!(
        check(&state, None, None).unwrap_err(),
        QuestionRefusal::ScopeMismatch
    );
    assert_eq!(
        check(&state, None, Some(&old)).unwrap_err(),
        QuestionRefusal::ScopeMismatch
    );
    assert_eq!(
        check(&operations(Some(unedited())), Some(old.clone()), Some(&old)).unwrap_err(),
        QuestionRefusal::ScopeMismatch
    );
    for different in [
        SessionScope {
            scope_epoch: 6,
            ..old.clone()
        },
        SessionScope {
            scope_ref: "other-scope".into(),
            ..later.clone()
        },
        SessionScope {
            owner: BindPrincipal::Direct,
            ..later.clone()
        },
        SessionScope {
            sender: Some(BindPrincipal::Unverified),
            ..later.clone()
        },
        SessionScope {
            flow_id: Some("other-flow".into()),
            ..later.clone()
        },
        SessionScope {
            agent_id_frozen: false,
            ..later.clone()
        },
        SessionScope {
            agent_id: None,
            ..later.clone()
        },
    ] {
        assert_eq!(
            check(&state, Some(different.clone()), Some(&different)).unwrap_err(),
            QuestionRefusal::ScopeMismatch
        );
    }
    let invalid = SessionScope {
        scope_ref: String::new(),
        ..later
    };
    assert_eq!(
        check(&operations(None), Some(invalid.clone()), Some(&invalid)).unwrap_err(),
        QuestionRefusal::InvalidQuestion
    );
}

#[test]
fn a_different_conversation_key_or_source_refuses_even_a_changed_choice() {
    let bind = bind();
    let state = operations(Some(unedited()));
    let mut other_source = unedited();
    other_source.conversation_key_source = ConversationKeySource::Caller;
    for mut proposed in [
        proposal(|p| p["conversation_key"] = json!("other-key")),
        other_source,
    ] {
        proposed.model = "other-catalog-model".into();
        let mut input = inputs(&bind, proposed);
        input.indications.person_changed_choice = true;
        assert_eq!(
            input.prepare(&state).unwrap_err(),
            QuestionRefusal::ConversationChanged
        );
    }
}

#[test]
fn substantive_differences_replace_only_as_a_persons_changed_choice() {
    let bind = bind();
    let state = operations(Some(unedited()));
    let mut catalog_provider = unedited();
    catalog_provider.provider = "other-catalog-provider".into();
    let mut catalog_model = unedited();
    catalog_model.model = "other-catalog-model".into();
    let mut method = unedited();
    method.auth_method = AuthMethod::ApiKey;
    let mut pinned = unedited();
    pinned.pinned_credential_id = Some("fixture-credential".into());
    pinned.params.candidates.accounts.truncate(1);
    // Keep the candidate set equal when testing a credential pin by itself.
    let mut unpinned = unedited();
    unpinned.params.candidates.accounts.truncate(1);
    let one_candidate = operations(Some(unpinned));
    for (state, proposed) in [
        (&state, proposal(|p| p["pool"] = json!("other-pool"))),
        (
            &state,
            proposal(|p| p["provider"] = json!("other-route-provider")),
        ),
        (
            &state,
            proposal(|p| {
                p["model"] = json!("other-route-model");
                p["affinity_model"] = p["model"].clone();
            }),
        ),
        (&state, proposal(|p| p["service_tier"] = json!("fast"))),
        (
            &state,
            proposal(|p| p["requested_account"] = json!({"credential_id": "fixture-credential"})),
        ),
        (&state, catalog_provider),
        (&state, catalog_model),
        (&state, method),
        (&one_candidate, pinned),
    ] {
        let fresh = AccountQuestion::new(SUBMISSION, proposed).unwrap();
        for spending in [SpendingDecision::Outstanding, SpendingDecision::Uncertain] {
            let check = |person_changed_choice| {
                let mut input = inputs(&bind, as_input(&fresh));
                input.indications.person_changed_choice = person_changed_choice;
                input.indications.spending_decision = spending;
                input.prepare(state).unwrap()
            };
            assert_repeat(state, check(false));
            assert_eq!(assert_replace(check(true)).question, fresh);
        }
    }

    let mut standard = inputs(&bind, proposal(|p| p["service_tier"] = json!("standard")));
    standard.indications.person_changed_choice = true;
    assert_repeat(&state, standard.prepare(&state).unwrap());
}

fn as_input(question: &AccountQuestion) -> AccountQuestionInput {
    let checked = question.validated(SUBMISSION, true).unwrap();
    AccountQuestionInput {
        params: checked.admission.params,
        auth_method: checked.admission.auth_method,
        conversation_key_source: checked.admission.conversation_key_source,
        pinned_credential_id: checked.admission.pinned_credential_id,
        base_wire_model_id: checked.admission.base_wire_model_id,
        provider: checked.provider,
        model: checked.model,
        scope: checked.scope,
    }
}

#[test]
fn a_changed_choice_cannot_keep_the_old_decision() {
    let bind = bind();
    let decided = || proposal(|p| p["decision_id"] = json!("stored-decision"));
    let state = operations(Some(decided()));
    let mut model = decided();
    model.model = "other-catalog-model".into();
    let level = proposal(|p| {
        p["decision_id"] = json!("stored-decision");
        p["service_tier"] = json!("fast");
    });
    for proposed in [model, level] {
        let mut input = inputs(&bind, proposed);
        input.indications.person_changed_choice = true;
        assert_eq!(
            input.prepare(&state).unwrap_err(),
            QuestionRefusal::StaleDecision
        );
    }
}

#[test]
fn candidate_rotation_uses_exact_pairs_and_requires_an_account_wait_without_open_spending() {
    let bind = bind();
    let state = operations(Some(unedited()));
    assert!(broca_records::account_identity::same_account(
        "fixture-account",
        "fixture-account:org"
    ));
    for (key, changed) in [
        ("account_id", "replacement-account"),
        ("account_id", "fixture-account:org"),
        ("credential_id", "replacement-credential"),
    ] {
        for (waiting, spending) in [
            (true, SpendingDecision::NoneOutstanding),
            (false, SpendingDecision::NoneOutstanding),
            (true, SpendingDecision::Outstanding),
            (true, SpendingDecision::Uncertain),
        ] {
            let mut input = inputs(
                &bind,
                proposal(|p| p["candidates"]["accounts"][0][key] = json!(changed)),
            );
            input.indications.waiting_for_account = waiting;
            input.indications.spending_decision = spending;
            let actual = input.prepare(&state).unwrap();
            let fresh = &actual.current_candidates[0];
            assert_eq!(
                if key == "account_id" {
                    &fresh.account_id
                } else {
                    &fresh.credential_id
                },
                changed
            );
            if waiting && spending == SpendingDecision::NoneOutstanding {
                assert_replace(actual);
            } else {
                assert_repeat(&state, actual);
            }
        }
    }
}

#[test]
fn decision_id_and_derived_wire_model_each_repeat_across_spending_states() {
    let bind = bind();
    let mut old = proposal(|p| p["decision_id"] = json!("stored-decision"));
    old.base_wire_model_id = Some("stored-wire".into());
    let state = operations(Some(old));
    for spending in [
        SpendingDecision::Outstanding,
        SpendingDecision::Uncertain,
        SpendingDecision::NoneOutstanding,
    ] {
        for (decision, wire_model) in [
            ("fresh-decision", "stored-wire"),
            ("stored-decision", "fresh-wire"),
        ] {
            let mut fresh = proposal(|p| p["decision_id"] = json!(decision));
            fresh.base_wire_model_id = Some(wire_model.into());
            let mut input = inputs(&bind, fresh);
            input.indications.spending_decision = spending;
            input.indications.person_changed_choice = true;
            assert_repeat(&state, input.prepare(&state).unwrap());
        }
    }
}

#[test]
fn incidental_hints_estimate_wait_priority_order_view_id_and_time_repeat_exact_bytes() {
    let bind = bind();
    let state = operations(Some(unedited()));
    let mut input = inputs(
        &bind,
        proposal(|p| {
            p["warm_credential"] = json!("warm-credential");
            p["initial_input_bytes"] = json!(321);
            p["hold_wait_max_s"] = json!(8);
            p["head_turn"] = json!(true);
            p["candidates"]["accounts"]
                .as_array_mut()
                .unwrap()
                .reverse();
            p["candidates"]["view_digest"] = json!("other-view");
            p["admission_id"] = json!(SECOND);
        }),
    );
    input.now_ms = &|| u64::MAX;
    input.indications.person_changed_choice = true;
    assert_repeat(&state, input.prepare(&state).unwrap());
}

#[test]
fn check_actual_wire_mode_for_the_selected_question() {
    let bind = bind();
    let mut saved = unedited();
    saved.base_wire_model_id = Some("stored-wire".into());
    let state = operations(Some(saved));

    let mut repeat = inputs(&bind, unedited());
    repeat.wire_mode_present = false;
    assert_eq!(
        repeat.prepare(&state).unwrap_err(),
        QuestionRefusal::InvalidQuestion
    );

    let mut replacement = inputs(&bind, unedited());
    replacement.wire_mode_present = false;
    replacement.proposed.model = "other-catalog-model".into();
    replacement.indications.person_changed_choice = true;
    let selected = assert_replace(replacement.prepare(&state).unwrap());
    assert!(selected.checked.admission.base_wire_model_id.is_none());

    let mut first = inputs(&bind, unedited());
    first.wire_mode_present = false;
    first.proposed.base_wire_model_id = Some("candidate-wire".into());
    assert_eq!(
        first.prepare(&operations(None)).unwrap_err(),
        QuestionRefusal::InvalidQuestion
    );
}

#[test]
fn no_card_requires_explicit_never_on_the_selected_body() {
    let bind = bind();
    let omitted = || {
        proposal(|p| {
            p.as_object_mut().unwrap().remove("card");
        })
    };
    let state = operations(Some(omitted()));
    let check = |state: &Operations, mut proposed: AccountQuestionInput, changed_choice| {
        if changed_choice {
            proposed.model = "other-catalog-model".into();
        }
        let mut input = inputs(&bind, proposed);
        input.indications.requires_no_card = true;
        input.indications.person_changed_choice = changed_choice;
        input.prepare(state)
    };

    assert_eq!(
        check(&operations(None), omitted(), false).unwrap_err(),
        QuestionRefusal::CardNotForbidden
    );
    assert_eq!(
        check(&state, omitted(), false).unwrap_err(),
        QuestionRefusal::CardNotForbidden
    );
    assert_eq!(
        check(&state, unedited(), false).unwrap_err(),
        QuestionRefusal::CardNotForbidden
    );
    assert_eq!(
        check(&state, omitted(), true).unwrap_err(),
        QuestionRefusal::CardNotForbidden
    );
    let replacement = assert_replace(check(&state, unedited(), true).unwrap());
    assert!(replacement.checked.admission.params.card_never());

    let forbids_card = operations(Some(unedited()));
    let repeat = check(&forbids_card, omitted(), false).unwrap();
    assert!(repeat.checked.admission.params.card_never());
    assert_repeat(&forbids_card, repeat);
    assert_eq!(
        check(&forbids_card, omitted(), true).unwrap_err(),
        QuestionRefusal::CardNotForbidden
    );
    assert_repeat(&state, inputs(&bind, unedited()).prepare(&state).unwrap());
}

#[test]
fn fixed_level_is_taken_only_from_the_selected_questions_matching_decision() {
    let bind = bind();
    let state = operations(Some(proposal(|p| p["decision_id"] = json!("old-decision"))));
    let new = || proposal(|p| p["decision_id"] = json!("new-decision"));
    let mut input = inputs(&bind, new());
    input.stored_decision_level = Some(DecisionLevel {
        decision_id: "old-decision",
        level: LogicalServiceTier::Fast,
    });
    input.proposed_decision_level = Some(DecisionLevel {
        decision_id: "new-decision",
        level: LogicalServiceTier::Standard,
    });
    let repeat = input.prepare(&state).unwrap();
    assert_eq!(repeat.fixed_level, Some(LogicalServiceTier::Fast));
    assert_repeat(&state, repeat);

    let mut input = inputs(&bind, new());
    input.stored_decision_level = Some(DecisionLevel {
        decision_id: "new-decision",
        level: LogicalServiceTier::Fast,
    });
    assert_eq!(input.prepare(&state).unwrap().fixed_level, None);

    let mut input = inputs(&bind, new());
    input.proposed.model = "other-catalog-model".into();
    input.indications.person_changed_choice = true;
    input.stored_decision_level = Some(DecisionLevel {
        decision_id: "old-decision",
        level: LogicalServiceTier::Fast,
    });
    input.proposed_decision_level = Some(DecisionLevel {
        decision_id: "new-decision",
        level: LogicalServiceTier::Standard,
    });
    assert_eq!(
        assert_replace(input.prepare(&state).unwrap()).fixed_level,
        Some(LogicalServiceTier::Standard)
    );

    let mut input = inputs(
        &bind,
        proposal(|p| {
            p["decision_id"] = json!("new-decision");
            p["service_tier"] = json!("fast");
        }),
    );
    input.proposed_decision_level = Some(DecisionLevel {
        decision_id: "new-decision",
        level: LogicalServiceTier::Standard,
    });
    assert_eq!(input.prepare(&operations(None)).unwrap().fixed_level, None);
}

fn fixture_hold(end_ms: u64) -> BudgetHold {
    serde_json::from_value(json!({"hold_id": "fixture-hold", "expires_at_ms": end_ms})).unwrap()
}

fn fixture_proof(bind: &BindIdentity, state: &Operations) -> QueuedGrantProof {
    let GrantTimeCheck::StillValid(proof) = check_grant_after_refresh(
        state,
        bind,
        SUBMISSION,
        stored(state),
        Some(60),
        Some(&fixture_hold(50)),
        || 49,
    ) else {
        panic!("expected a usable grant for the current question");
    };
    proof
}

#[test]
fn admission_end_is_exclusive_with_no_hold_or_a_later_hold() {
    let bind = bind();
    let state = operations(Some(unedited()));
    let hold = fixture_hold(70);
    for hold in [None, Some(&hold)] {
        let check = |now| {
            check_grant_after_refresh(
                &state,
                &bind,
                SUBMISSION,
                stored(&state),
                Some(60),
                hold,
                || now,
            )
        };
        let GrantTimeCheck::StillValid(proof) = check(59) else {
            panic!("grant must be usable one millisecond before its admission end");
        };
        assert_eq!(proof.admission_end_ms, 60);
        assert_eq!(proof.recheck(59), GrantValidity::StillValid);
        assert_eq!(proof.recheck(60), GrantValidity::AdmissionExpired);
        assert_eq!(proof.recheck(61), GrantValidity::AdmissionExpired);

        for now in [60, 61] {
            let GrantTimeCheck::AdmissionExpired(proof) = check(now) else {
                panic!("the admission is expired at {now}");
            };
            assert_eq!(proof.admission_end_ms, 60);
            assert_eq!(proof.recheck(now), GrantValidity::AdmissionExpired);
            let clock = || now;
            let mut input = inputs(&bind, unedited());
            input.now_ms = &clock;
            input.prior_grant = Some(&proof);
            assert_replace(input.prepare(&state).unwrap());
        }
    }
}

#[test]
fn hold_expiry_alone_returns_no_proof_but_admission_expiry_wins() {
    let bind = bind();
    let state = operations(Some(unedited()));
    let hold = fixture_hold(50);
    let check = |now| {
        check_grant_after_refresh(
            &state,
            &bind,
            SUBMISSION,
            stored(&state),
            Some(60),
            Some(&hold),
            || now,
        )
    };
    assert!(matches!(check(50), GrantTimeCheck::HoldExpired));
    assert!(matches!(check(59), GrantTimeCheck::HoldExpired));
    let GrantTimeCheck::AdmissionExpired(proof) = check(60) else {
        panic!("when both ends have passed, the returned proof must permit replacement");
    };
    assert_eq!(proof.hold_end_ms, Some(50));
    assert_eq!(proof.recheck(60), GrantValidity::AdmissionExpired);
}

#[test]
fn time_is_not_checked_without_the_exact_question_and_an_admission_end() {
    let bind = bind();
    let before = operations(Some(unedited()));
    let same_id_different_body = operations(Some(proposal(|p| {
        p["initial_input_bytes"] = json!(999);
    })));
    let different_id = operations(Some(proposal(|p| p["admission_id"] = json!(SECOND))));
    let mut ambiguous = operations(Some(unedited()));
    ambiguous.queue.push(ambiguous.queue[0].clone());
    for refreshed in [
        same_id_different_body,
        different_id,
        Operations::default(),
        operations(None),
        ambiguous,
    ] {
        let result = check_grant_after_refresh(
            &refreshed,
            &bind,
            SUBMISSION,
            stored(&before),
            Some(60),
            None,
            || panic!("the clock is only read after confirming the question"),
        );
        assert!(matches!(result, GrantTimeCheck::QuestionNotConfirmed));
    }
    let result = check_grant_after_refresh(
        &before,
        &bind,
        SUBMISSION,
        stored(&before),
        None,
        Some(&fixture_hold(50)),
        || panic!("without an admission end there is no validity to check"),
    );
    assert!(matches!(result, GrantTimeCheck::MissingAdmissionEnd));
}

#[test]
fn a_matching_proof_allows_rotation_only_at_admission_expiry() {
    let bind = bind();
    let stored_scope = scope();
    let current_scope = SessionScope {
        scope_epoch: stored_scope.scope_epoch + 1,
        ..stored_scope.clone()
    };
    let decided = || proposal(|p| p["decision_id"] = json!("same-decision"));
    let mut saved = decided();
    saved.scope = Some(stored_scope);
    let state = operations(Some(saved));
    let proof = fixture_proof(&bind, &state);
    assert_eq!(proof.recheck(49), GrantValidity::StillValid);
    assert_eq!(proof.recheck(50), GrantValidity::HoldExpired);
    assert_eq!(proof.recheck(59), GrantValidity::HoldExpired);
    assert_eq!(proof.recheck(60), GrantValidity::AdmissionExpired);

    for now in [49, 50, 59, 60, 61] {
        let clock = || now;
        let mut input = inputs(&bind, decided());
        input.authorized_scope = Some(&current_scope);
        input.proposed.scope = Some(current_scope.clone());
        input.prior_grant = Some(&proof);
        input.now_ms = &clock;
        input.indications.waiting_for_account = false;
        input.indications.spending_decision = SpendingDecision::Uncertain;
        let result = input.prepare(&state);
        if now < 60 {
            assert_eq!(result.unwrap_err(), QuestionRefusal::InvalidProof);
        } else {
            let replacement = assert_replace(result.unwrap());
            assert_eq!(
                replacement.checked.admission.params.decision_id.as_deref(),
                Some("same-decision")
            );
        }
    }

    let mut input = inputs(&bind, decided());
    input.authorized_scope = Some(&current_scope);
    input.proposed.scope = Some(current_scope.clone());
    input.prior_grant = Some(&proof);
    input.now_ms = &|| 60;
    input.proposed.model = "changed-catalog-model".into();
    input.indications.person_changed_choice = true;
    assert_eq!(
        input.prepare(&state).unwrap_err(),
        QuestionRefusal::StaleDecision
    );

    let mut input = inputs(
        &bind,
        proposal(|p| p["decision_id"] = json!("changed-decision")),
    );
    input.authorized_scope = Some(&current_scope);
    input.proposed.scope = Some(current_scope.clone());
    input.prior_grant = Some(&proof);
    input.now_ms = &|| 60;
    input.proposed.model = "changed-catalog-model".into();
    input.indications.person_changed_choice = true;
    let replacement = assert_replace(input.prepare(&state).unwrap());
    assert_eq!(replacement.checked.model, "changed-catalog-model");
    assert_eq!(
        replacement.checked.admission.params.decision_id.as_deref(),
        Some("changed-decision")
    );
}

#[test]
fn a_proof_must_match_the_session_submission_and_exact_stored_body() {
    let bind = bind();
    let state = operations(Some(unedited()));
    let changed_body = operations(Some(proposal(|p| p["initial_input_bytes"] = json!(999))));
    let changed_id = operations(Some(proposal(|p| p["admission_id"] = json!(SECOND))));
    // Isolate submission matching: two legitimate submissions cannot have the same question id.
    let foreign_submission = QueuedGrantProof {
        submission_id: "sub-foreign".into(),
        ..fixture_proof(&bind, &state)
    };
    let different_sessions = [
        BindIdentity {
            session: "other-session".into(),
            ..bind.clone()
        },
        BindIdentity {
            harness: "other-harness".into(),
            ..bind.clone()
        },
        BindIdentity {
            project_root: "other-project".into(),
            ..bind.clone()
        },
    ];
    let wrong = different_sessions
        .iter()
        .map(|session| fixture_proof(session, &state))
        .chain([
            foreign_submission,
            fixture_proof(&bind, &changed_body),
            fixture_proof(&bind, &changed_id),
        ]);
    for proof in wrong {
        let mut input = inputs(&bind, unedited());
        input.prior_grant = Some(&proof);
        input.now_ms = &|| 60;
        input.proposed.model = "changed-catalog-model".into();
        input.indications.person_changed_choice = true;
        assert_eq!(
            input.prepare(&state).unwrap_err(),
            QuestionRefusal::InvalidProof
        );
    }
    let proof = fixture_proof(&bind, &state);
    let mut input = inputs(&bind, unedited());
    input.prior_grant = Some(&proof);
    input.now_ms = &|| 60;
    assert_eq!(
        input.prepare(&operations(None)).unwrap_err(),
        QuestionRefusal::InvalidProof
    );
}

#[test]
fn prepared_question_and_proof_debug_are_value_redacted() {
    let bind = bind();
    let state = operations(Some(proposal(|p| {
        p["decision_id"] = json!("fixture-decision");
        p["pool"] = json!("fixture-pool");
    })));
    let proof = fixture_proof(&bind, &state);
    let prepared = inputs(&bind, unedited()).prepare(&state).unwrap();
    assert_eq!(format!("{proof:?}"), "QueuedGrantProof([redacted])");
    assert_eq!(
        format!("{prepared:?}"),
        "PreparedQuestion { action: Repeat, .. }"
    );
}
