use super::*;

#[tokio::test]
async fn queued_proposal_reopens_under_the_catalog_name_and_rechecks_the_paying_account() {
    use crate::{
        account_routing::{routed_decision, AccountChoice, AccountHoldCap, ChoiceInputs},
        auth_routing::CredentialId,
    };
    use broca_protocol::request::AccountRoute;
    use broca_session_loop::{shared::QueuedStartCheck, MemoryParts};
    for cipher in Cipher::ALL {
        let h = Harness::new(cipher, None).await;
        let mut session = h.store.create().await;
        let key = CredentialId::new(AuthMethod::Oauth, "fixture-catalog-provider", None);
        let route = AccountRoute::new("fixture-route-provider", "fixture-route-model");
        let propose = |bytes| {
            propose_queued_account(
                &h.client,
                ChoiceInputs {
                    session: &h.bind,
                    run_id: RUN,
                    send_id: Some("fixture-send"),
                    static_credential: &key,
                    model: "fixture-catalog-model",
                    caller_named_account: false,
                    account_route: Some(&route),
                    decision_id: None,
                    service_tier: None,
                    pool: None,
                    credential_id: None,
                    catalog_serves: &|_| false,
                    conversation_key: None,
                    inherited_conversation_key: None,
                    initial_input_bytes: bytes,
                    hold_cap: AccountHoldCap {
                        max_s: 0,
                        evidence_unknown: false,
                    },
                    head_turn: false,
                    warm_credential: None,
                },
                Arc::new(listing(AuthMethod::Oauth, &[A, B])),
                QueuedProposalOptions {
                    catalog_provider: "fixture-catalog-provider",
                    scope: None,
                    base_wire_model_id: None,
                    requires_no_card: true,
                    deadline: Instant::now() + ADMISSION_BUDGET,
                },
            )
        };
        let prepare = |body| {
            let mut input = inputs(&h.bind, body);
            input.wire_mode_present = false;
            input.indications.requires_no_card = true;
            input
        };
        let proposal = propose(64).await.unwrap();
        assert!(h.router.ask_bodies().is_empty());
        h.router.grant_ends.lock().unwrap().hold_ms = Some(80);
        let first = h
            .run(&mut session, prepare(proposal), ADMISSION_BUDGET)
            .await;
        let (saved, first_proof) = routed_proof(first, 100);
        let selected = saved.validated(SUBMISSION, false).unwrap();
        assert_eq!(selected.provider, "fixture-catalog-provider");
        assert_eq!(selected.model, "fixture-catalog-model");
        let params = selected.admission.params_json();
        assert_eq!(params["provider"], "fixture-route-provider");
        assert_eq!(params["model"], "fixture-route-model");
        assert_eq!(params["card"], "never");
        session.seal(None, 100).await.unwrap();
        session.close().await.unwrap();
        let mut session = h.store.reopen().await;
        assert_eq!(stored(&session.operations), &saved);
        *h.router.pair.lock().unwrap() = B;
        let second = h
            .run(
                &mut session,
                prepare(propose(512).await.unwrap()),
                ADMISSION_BUDGET,
            )
            .await;
        let asks = h.router.ask_bodies();
        assert_eq!(asks.len(), 2);
        assert_eq!(asks[0], asks[1]);
        assert_eq!(second.question.as_ref(), Some(&saved));
        let QueuedExchangeOutcome::Routed {
            choice:
                AccountChoice::Routed {
                    account_id,
                    credential_id,
                    decision,
                    ..
                },
            proof,
            ..
        } = second.outcome
        else {
            panic!("expected the offered second account")
        };
        assert_eq!((account_id.as_str(), credential_id.as_str()), B);
        let decision = routed_decision(&decision, &account_id, &credential_id);
        let mut parts = MemoryParts::default();
        let mut start = answer_tests::frozen_start(&mut parts, &decision, &credential_id);
        let pending = &session.operations.queue[0];
        assert_eq!(
            first_proof.valid_until_ms(&h.bind, pending, &start, &parts),
            None
        );
        assert_eq!(
            proof.valid_until_ms(&h.bind, pending, &start, &parts),
            Some(80)
        );
        start.model.provider_module_id = "fixture-route-provider".into();
        assert_eq!(proof.valid_until_ms(&h.bind, pending, &start, &parts), None);
        start.run_choices = Some(json!({"config":{"served_provider":"fixture-catalog-provider"}}));
        assert_eq!(
            proof.valid_until_ms(&h.bind, pending, &start, &parts),
            Some(80)
        );
        start.model.model_id = "fixture-route-model".into();
        assert_eq!(proof.valid_until_ms(&h.bind, pending, &start, &parts), None);
        assert!(h.router.released_ids().is_empty());
    }
}

fn decided(decision: &str) -> AccountQuestionInput {
    proposal(|p| p["decision_id"] = json!(decision))
}

fn fixed_standard(decision_id: &str) -> Option<DecisionLevel<'_>> {
    Some(DecisionLevel {
        decision_id,
        level: LogicalServiceTier::Standard,
    })
}

fn routed_proof(
    result: QueuedExchangeResult,
    expected_end: u64,
) -> (AccountQuestion, QueuedGrantProof) {
    let QueuedExchangeOutcome::Routed {
        proof,
        admission_valid_until_ms,
        ..
    } = result.outcome
    else {
        panic!("expected a usable grant: {result:?}");
    };
    assert_eq!(admission_valid_until_ms, expected_end);
    (result.question.unwrap(), proof)
}

async fn assert_refused_without_actions(
    h: &Harness,
    session: &mut Session<&MemoryBackend>,
    input: QueuedQuestionInput<'_>,
    expected: QuestionRefusal,
) {
    let ask_count = || {
        h.router.ask_bodies().len()
            + h.router
                .scoped
                .as_ref()
                .map_or(0, |route| route.router.ask_bodies().len())
    };
    let asks_before = ask_count();
    let released_before = h.router.released_ids();
    let seq = session.next_seq();
    let saved = stored(&session.operations).clone();
    let result = h.run(session, input, ADMISSION_BUDGET).await;
    assert!(
        matches!(result.outcome, QueuedExchangeOutcome::QuestionRefused(actual) if actual == expected),
        "{result:?}"
    );
    assert!(result.question.is_none());
    assert_eq!(session.next_seq(), seq);
    assert_eq!(stored(&session.operations), &saved);
    assert_eq!(ask_count(), asks_before);
    tokio::task::yield_now().await;
    assert_eq!(h.router.released_ids(), released_before);
    if let Some(route) = &h.router.scoped {
        assert!(route.router.released_ids().is_empty());
    }
}

#[tokio::test]
async fn proof_from_a_usable_grant_rotates_only_after_admission_expiry_at_a_later_scope_epoch() {
    let authorized = scope();
    let h = Harness::new(Cipher::None, Some(&authorized)).await;
    let mut session = h.store.create().await;
    tokio::time::pause();
    let route = h.router.scoped.as_ref().unwrap();
    *route.router.grant_ends.lock().unwrap() = GrantEnds {
        admission_ms: 100,
        hold_ms: Some(80),
    };
    let decision = "fixture-fixed-decision";
    let mut first = scoped_input(&h, &authorized, decided(decision));
    first.proposed_decision_level = fixed_standard(decision);
    let (saved, proof) = routed_proof(h.run(&mut session, first, ADMISSION_BUDGET).await, 100);
    let seq = session.next_seq();
    let later = SessionScope {
        scope_epoch: authorized.scope_epoch + 1,
        ..authorized
    };
    *route.scope.lock().unwrap() = later.clone();
    let follow_up = || {
        let mut input = scoped_input(&h, &later, decided(decision));
        input.proposed_decision_level = fixed_standard(decision);
        input.stored_decision_level = fixed_standard(decision);
        input.prior_grant = Some(&proof);
        input.indications.waiting_for_account = false;
        input.indications.spending_decision = SpendingDecision::Uncertain;
        input
    };

    for (now, validity) in [
        (79, GrantValidity::StillValid),
        (80, GrantValidity::HoldExpired),
    ] {
        assert_eq!(proof.recheck(now), validity);
        let clock = || now;
        let mut input = follow_up();
        input.now_ms = &clock;
        assert_refused_without_actions(&h, &mut session, input, QuestionRefusal::InvalidProof)
            .await;
    }
    assert_eq!(route.router.ask_bodies().len(), 1);
    assert_eq!(proof.recheck(100), GrantValidity::AdmissionExpired);
    *route.router.grant_ends.lock().unwrap() = GrantEnds {
        admission_ms: 200,
        hold_ms: None,
    };
    let mut input = follow_up();
    input.now_ms = &|| 100;
    let (new, new_proof) = routed_proof(h.run(&mut session, input, ADMISSION_BUDGET).await, 200);
    assert_eq!(new_proof.recheck(100), GrantValidity::StillValid);
    let checked = new.validated(SUBMISSION, true).unwrap();
    assert_eq!(checked.scope.as_ref(), Some(&later));
    assert_eq!(
        checked.admission.params.decision_id.as_deref(),
        Some(decision)
    );
    assert_ne!(id(&saved), id(&new));
    assert!(id(&new).starts_with(&format!("{RUN}:")));
    assert_eq!(session.next_seq(), seq + 1);
    assert_eq!(stored(&session.operations), &new);
    assert_eq!(route.router.ask_bodies().len(), 2);
    assert!(h.router.ask_bodies().is_empty());
    h.router.wait_for_releases(1).await;
    assert_eq!(h.router.released_ids(), [id(&saved)]);
    assert!(route.router.released_ids().is_empty());
}

#[tokio::test]
async fn expired_proof_and_changed_choice_replace_once_but_never_keep_the_old_decision() {
    let h = Harness::new(Cipher::None, None).await;
    let mut session = h.store.create().await;
    tokio::time::pause();
    let old_decision = "fixture-old-decision";
    let mut first = inputs(&h.bind, decided(old_decision));
    first.proposed_decision_level = fixed_standard(old_decision);
    let (saved, proof) = routed_proof(h.run(&mut session, first, ADMISSION_BUDGET).await, 100);
    let seq = session.next_seq();
    let changed = |decision| {
        let mut proposal = decided(decision);
        proposal.model = "changed-catalog-model".into();
        let mut input = inputs(&h.bind, proposal);
        input.prior_grant = Some(&proof);
        input.now_ms = &|| 100;
        input.proposed_decision_level = fixed_standard(decision);
        input.indications.person_changed_choice = true;
        input
    };
    assert_refused_without_actions(
        &h,
        &mut session,
        changed(old_decision),
        QuestionRefusal::StaleDecision,
    )
    .await;

    let new_decision = "fixture-new-decision";
    h.router.grant_ends.lock().unwrap().admission_ms = 200;
    let (new, _) = routed_proof(
        h.run(&mut session, changed(new_decision), ADMISSION_BUDGET)
            .await,
        200,
    );
    let checked = new.validated(SUBMISSION, true).unwrap();
    assert_eq!(checked.model, "changed-catalog-model");
    assert_eq!(
        checked.admission.params.decision_id.as_deref(),
        Some(new_decision)
    );
    assert_ne!(id(&saved), id(&new));
    assert_eq!(session.next_seq(), seq + 1);
    assert_eq!(stored(&session.operations), &new);
    assert_eq!(h.router.ask_bodies().len(), 2);
    h.router.wait_for_releases(1).await;
    assert_eq!(h.router.released_ids(), [id(&saved)]);

    // The old proof was valid for the predecessor, not the current question.
    assert_refused_without_actions(
        &h,
        &mut session,
        changed(new_decision),
        QuestionRefusal::InvalidProof,
    )
    .await;
}

#[tokio::test]
async fn cross_session_proofs_are_refused_even_with_identical_questions() {
    fn input<'a>(h: &'a Harness, scope: Option<&'a SessionScope>) -> QueuedQuestionInput<'a> {
        match scope {
            Some(scope) => scoped_input(h, scope, unedited()),
            None => inputs(&h.bind, unedited()),
        }
    }
    for authorized in [None, Some(scope())] {
        let h = Harness::new(Cipher::None, authorized.as_ref()).await;
        let other_bind = BindIdentity {
            session: "other-fixture-session".into(),
            ..h.bind.clone()
        };
        let other = Harness::for_bind(Cipher::None, other_bind, authorized.as_ref()).await;
        let mut session = h.store.create().await;
        let mut other_session = other.store.create().await;
        let (original, proof) = routed_proof(
            h.run(
                &mut session,
                input(&h, authorized.as_ref()),
                ADMISSION_BUDGET,
            )
            .await,
            100,
        );
        let copy = assert_routed(
            other
                .run(
                    &mut other_session,
                    input(&other, authorized.as_ref()),
                    ADMISSION_BUDGET,
                )
                .await,
        );
        assert_eq!(original, copy);

        let mut follow_up = input(&other, authorized.as_ref());
        follow_up.prior_grant = Some(&proof);
        follow_up.now_ms = &|| 100;
        assert_refused_without_actions(
            &other,
            &mut other_session,
            follow_up,
            QuestionRefusal::InvalidProof,
        )
        .await;
    }
}

#[tokio::test]
async fn proof_requires_both_the_admission_id_and_exact_stored_body() {
    let h = Harness::new(Cipher::None, None).await;
    let mut session = h.store.create().await;
    let current = assert_routed(
        h.run(&mut session, inputs(&h.bind, unedited()), ADMISSION_BUDGET)
            .await,
    );

    // Model another history of the same session with only the id or an ignored hint changed.
    // These are real grants for those questions, not fabricated proof fields.
    for change_id in [false, true] {
        let earlier = Harness::new(Cipher::None, None).await;
        let mut earlier_session = earlier.store.create().await;
        let different = proposal(|p| {
            if change_id {
                p["admission_id"] = json!(SECOND);
            } else {
                p["initial_input_bytes"] = json!(999);
            }
        });
        let (other, proof) = routed_proof(
            earlier
                .run(
                    &mut earlier_session,
                    inputs(&earlier.bind, different),
                    ADMISSION_BUDGET,
                )
                .await,
            100,
        );
        assert_ne!(other, current);
        assert_eq!(id(&other) != id(&current), change_id);
        let mut follow_up = inputs(&h.bind, unedited());
        follow_up.prior_grant = Some(&proof);
        follow_up.now_ms = &|| 100;
        assert_refused_without_actions(&h, &mut session, follow_up, QuestionRefusal::InvalidProof)
            .await;
    }
}
