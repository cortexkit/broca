use super::*;
use crate::account_routing::SPEND_LIMIT_REACHED;
use broca_protocol::SpendLimitReached;

#[path = "spending/checks.rs"]
mod checks;

fn card_proposal(edit: impl FnOnce(&mut Value)) -> AccountQuestionInput {
    proposal(|p| {
        p.as_object_mut().unwrap().remove("card");
        edit(p);
    })
}

fn full_detail() -> Value {
    json!({
        "limit": {
            "scope": "overall", "period": "day", "limit_nanos": 1234567,
            "spent_nanos": 1234567, "resets_at_ms": 3456789, "held_nanos": 456789
        },
        "card_id": "fixture-private-card",
        "causes": ["held_amount"]
    })
}

/// What the reader keeps of [`full_detail`]: it never asked routing for the causes.
fn kept_detail() -> Value {
    let mut detail = full_detail();
    detail.as_object_mut().unwrap().remove("causes");
    detail
}

fn refusal(detail: Value) -> AskReply {
    AskReply::Refusal(json!({
        "code": SPEND_LIMIT_REACHED,
        "message": "fixture-private-refusal-message",
        "detail": detail,
    }))
}

async fn with_reply(
    h: &Harness,
    router: &Router,
    session: &mut Session<&MemoryBackend>,
    input: QueuedQuestionInput<'_>,
    reply: AskReply,
) -> QueuedExchangeResult {
    let (arrived, send) = router.ask_reply.hold_next();
    assert!(send.send(reply).is_ok());
    let result = h.run(session, input, ADMISSION_BUDGET).await;
    arrived.await.expect("the saved request must reach routing");
    result
}

#[tokio::test]
async fn spending_refusal_with_no_card_id_works_at_every_saved_level() {
    for level in ["standard", "fast", "ultrafast", "priority", "flex", "spot"] {
        let h = Harness::new(Cipher::None, None).await;
        let mut session = h.store.create().await;
        let input = inputs(&h.bind, card_proposal(|p| p["service_tier"] = json!(level)));
        let result = with_reply(
            &h,
            &h.router,
            &mut session,
            input,
            AskReply::SpendingRefused,
        )
        .await;
        assert_eq!(result.question.as_ref(), Some(stored(&session.operations)));
        let QueuedExchangeOutcome::SpendingRefused { refusal, proof } = result.outcome else {
            panic!("expected a spending proof at {level}: {result:?}");
        };
        assert_eq!(refusal.routing_code, SPEND_LIMIT_REACHED);
        let (pause, evidence, _) = proof.prepare(true).unwrap();
        assert_eq!(pause.detail.card_id, None);
        assert_eq!(pause.request_id, RUN);
        let asked = h.router.ask_bodies();
        let [body] = asked.as_slice() else {
            panic!("expected one account request")
        };
        let rpc: Value = serde_json::from_slice(body).unwrap();
        assert_eq!(rpc["method"], ACCOUNT_FOR_OP);
        assert_eq!(rpc["params"]["service_tier"], level);
        assert_eq!(h.client.counters().get("refused"), 1);
        assert!(h.router.released_ids().is_empty());
        assert_eq!(format!("{evidence:?}"), "RoutingAdmission([redacted])");
    }
}

#[tokio::test]
async fn spending_refusal_keeps_the_third_question_without_releasing_it() {
    let h = Harness::new(Cipher::None, None).await;
    let mut session = h.store.create().await;
    tokio::time::pause();
    let (release_arrived, release_reply) = h.router.release_reply.hold_next();
    let propose = |model: &str| {
        let mut fresh = card_proposal(|_| ());
        fresh.model = model.into();
        let mut input = inputs(&h.bind, fresh);
        input.indications.person_changed_choice = true;
        input
    };
    let mut ids = Vec::new();
    for (index, model) in ["fixture-catalog-model", "model-b", "fixture-catalog-model"]
        .into_iter()
        .enumerate()
    {
        let (arrived, send) = h.router.ask_reply.hold_next();
        let (answer, ()) = tokio::join!(
            h.run(&mut session, propose(model), ADMISSION_BUDGET),
            async {
                broca_test_support::wait_for(
                    "saved account request",
                    async { arrived.await.unwrap() },
                    || "no saved account request".into(),
                )
                .await;
                if index == 2 {
                    h.router.wait_for_releases(2).await;
                }
                assert!(send.send(refusal(full_detail())).is_ok());
            },
        );
        let current = stored(&session.operations);
        assert_eq!(answer.question.as_ref(), Some(current));
        let current_id = id(current);
        assert!(!ids.contains(&current_id));
        assert_eq!(current_id == RUN, index == 0);
        ids.push(current_id.clone());
        let result_debug = format!("{answer:?}");
        let outcome_debug = format!("{:?}", answer.outcome);
        let QueuedExchangeOutcome::SpendingRefused { refusal, proof } = answer.outcome else {
            panic!("expected a spending proof: {answer:?}");
        };
        for debug in [result_debug, outcome_debug, format!("{proof:?}")] {
            for value in [
                "fixture-credential",
                &current_id,
                "fixture-private-card",
                "456789",
                "1234567",
                "held_amount",
            ] {
                assert!(
                    !debug.contains(value),
                    "proof diagnostics must redact request and refusal values"
                );
            }
        }
        assert_eq!(refusal.routing_detail.as_deref(), Some(&kept_detail()));
        h.router.wait_for_releases(index).await;
        let before = (h.router.ask_bodies(), h.router.released_ids());
        let (pause, _, _) = proof.prepare(true).unwrap();
        assert_eq!(
            pause.detail,
            serde_json::from_value::<SpendLimitReached>(kept_detail()).unwrap()
        );
        assert_eq!(pause.request_id, current_id);
        // Detached releases can run at a yield; a new release must not target the current id.
        tokio::task::yield_now().await;
        assert_eq!(before, (h.router.ask_bodies(), h.router.released_ids()));
    }
    release_arrived.await.unwrap();
    // Both replacements completed without waiting for the first release's reply.
    release_reply.send(()).unwrap();
    let asked: Vec<String> = h
        .router
        .ask_bodies()
        .iter()
        .map(|body| {
            let rpc: Value = serde_json::from_slice(body).unwrap();
            assert_eq!(rpc["method"], ACCOUNT_FOR_OP);
            rpc["params"]["admission_id"].as_str().unwrap().into()
        })
        .collect();
    assert_eq!(asked, ids);
    let mut released = h.router.released_ids();
    released.sort_unstable();
    let mut predecessors = ids[..2].to_vec();
    predecessors.sort_unstable();
    assert_eq!(released, predecessors);
    assert_eq!(h.client.counters().get("refused"), 3);
}

#[tokio::test]
async fn ineligible_replies_retain_the_ordinary_queued_exchange_outcomes() {
    let refused =
        |code: &str, detail: Value| AskReply::Refusal(json!({"code": code, "detail": detail}));
    for (allow_card, reply, expected) in [
        (
            false,
            refusal(full_detail()),
            Some((SPEND_LIMIT_REACHED, Some(kept_detail()))),
        ),
        (
            true,
            AskReply::Refusal(json!({"code": SPEND_LIMIT_REACHED})),
            Some((SPEND_LIMIT_REACHED, None)),
        ),
        (
            true,
            refusal(json!({"limit": "not a limit"})),
            Some((SPEND_LIMIT_REACHED, None)),
        ),
        (
            true,
            refused("account_hold", full_detail()),
            Some(("account_hold", Some(full_detail()))),
        ),
        (true, AskReply::Lost, None),
    ] {
        let h = Harness::new(Cipher::None, None).await;
        let mut session = h.store.create().await;
        let fresh = if allow_card {
            card_proposal(|_| ())
        } else {
            unedited()
        };
        let answer = with_reply(&h, &h.router, &mut session, inputs(&h.bind, fresh), reply).await;
        match expected {
            Some((code, detail)) => {
                let QueuedExchangeOutcome::Refused(ChoiceRefusal::Refused(refusal)) =
                    &answer.outcome
                else {
                    panic!("expected a refusal without a spending proof: {answer:?}");
                };
                assert_eq!(refusal.routing_code, code);
                assert_eq!(refusal.routing_detail.as_deref(), detail.as_ref());
                assert_eq!(h.client.counters().get("refused"), 1);
            }
            None => assert_refusal(
                &answer,
                ChoiceRefusal::Unavailable(RoutingUnavailable::unreachable()),
            ),
        }
        assert_eq!(answer.question.as_ref(), Some(stored(&session.operations)));
        assert_eq!(h.router.ask_bodies().len(), 1);
        assert!(h.router.released_ids().is_empty());
    }
}

#[tokio::test]
async fn level_gate_and_deadline_do_not_create_spending_proofs() {
    let h = Harness::new(Cipher::None, None).await;
    let mut session = h.store.create().await;
    let unknown = card_proposal(|p| p["service_tier"] = json!("Priority"));
    let answer = h
        .run(&mut session, inputs(&h.bind, unknown), ADMISSION_BUDGET)
        .await;
    assert!(matches!(
        answer.outcome,
        QueuedExchangeOutcome::QuestionRefused(QuestionRefusal::InvalidQuestion)
    ));
    assert!(answer.question.is_none());
    assert!(session.operations.queue[0].account_question.is_none());
    let valid = || {
        inputs(
            &h.bind,
            card_proposal(|p| p["service_tier"] = json!("priority")),
        )
    };

    *h.router.tier_read.lock().unwrap() = TierRead::NotDeclared;
    let answer = h.run(&mut session, valid(), ADMISSION_BUDGET).await;
    assert_refusal(
        &answer,
        ChoiceRefusal::ServiceTier(TierRefusal::Unsupported {
            asked: "priority".into(),
        }),
    );
    assert_eq!(answer.question.as_ref(), Some(stored(&session.operations)));
    tokio::time::pause();
    *h.router.tier_read.lock().unwrap() = TierRead::Blocked;
    let answer = h
        .run(&mut session, valid(), Duration::from_millis(100))
        .await;
    assert_refusal(
        &answer,
        ChoiceRefusal::Unavailable(RoutingUnavailable::no_decision_within_budget(100)),
    );
    assert!(h.router.ask_bodies().is_empty());
    assert!(h.router.released_ids().is_empty());
    assert_eq!(h.client.counters().get("tier_refused"), 1);
    assert_eq!(h.client.counters().get("refused"), 0);

    *h.router.tier_read.lock().unwrap() = TierRead::Declared;
    assert_routed(with_reply(&h, &h.router, &mut session, valid(), AskReply::Grant).await);
    assert_eq!(h.router.ask_bodies().len(), 1);
    assert!(h.router.released_ids().is_empty());
}
