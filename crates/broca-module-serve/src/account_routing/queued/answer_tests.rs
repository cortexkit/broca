use super::super::answer::{
    deadline_refusal, remaining_budget_ms, PendingAnswer, QueuedAnswer,
    QueuedExchangeOutcome as QueuedAnswerOutcome, RefreshFailure, UnusableGrant,
};
use super::*;
use crate::account_routing::{
    classify_refusal, AccountChoice, AccountForOutcome, AccountSelectionConfig, ChoiceRefusal,
    RoutingReply, RoutingTransport, TierRefusal, ACCOUNT_FOR_OP, ADMISSION_BUDGET, AUTH_REQUIRED,
    LISTING_MAX_AGE, SELECTION_DISABLED, SPEND_LIMIT_REACHED,
};
use crate::routing_capabilities::CapabilitySupport;
use broca_core::{AccountSelectionRefusal, RoutingUnavailable};
use broca_records::record::{ACCOUNT_DECISION_AUTH_REQUIRED, ACCOUNT_DECISION_ROUTED};
use broca_subc::vault::ScopedList;
use std::{io, sync::Mutex, time::Duration};
use tokio::time::Instant;

pub(super) const A: (&str, &str) = ("fixture-account", "fixture-credential");
pub(super) const B: (&str, &str) = ("other-account", "other-credential");
pub(super) const C: (&str, &str) = ("new-account", "new-credential");
const ROUTE_PROVIDER: &str = "fixture-route-provider";
const DECISION: &str = "fixture-answer-decision";
const ROUTER_MESSAGE: &str = "private-router-message";
const PRIVATE_DETAIL: &str = "private-router-detail";

enum Reply {
    Grant(Value),
    Refusal(Value),
    Lost,
    Ended,
    Wait,
    CardNotDeclared,
}

struct Router {
    reply: Reply,
    sent: Mutex<Vec<Value>>,
}

#[async_trait::async_trait]
impl RoutingTransport for Router {
    async fn capability(&self, name: &str) -> CapabilitySupport {
        assert_eq!(name, "account_for_card");
        if matches!(self.reply, Reply::CardNotDeclared) {
            CapabilitySupport::Unknown
        } else {
            CapabilitySupport::Declared
        }
    }

    async fn request(&self, body: Vec<u8>) -> RoutingReply {
        let body: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["method"], ACCOUNT_FOR_OP);
        self.sent.lock().unwrap().push(body["params"].clone());
        match &self.reply {
            Reply::Grant(result) => Ok(Ok(serde_json::to_vec(&json!({"result": result})).unwrap())),
            Reply::Refusal(body) => Ok(Err(serde_json::to_vec(body).unwrap())),
            Reply::Lost | Reply::Ended => Err(ROUTER_MESSAGE.into()),
            Reply::Wait => std::future::pending().await,
            Reply::CardNotDeclared => panic!("a router without card policy must not be asked"),
        }
    }

    fn ended_scope(&self) -> Option<String> {
        matches!(self.reply, Reply::Ended).then(|| "scope_parent_ended".into())
    }
}

fn router(reply: Reply) -> (RoutingClient, Arc<Router>) {
    let router = Arc::new(Router {
        reply,
        sent: Mutex::default(),
    });
    let client = RoutingClient::new(router.clone(), AccountSelectionConfig::default());
    (client, router)
}

pub(super) fn approval(pair: (&str, &str), method: AuthMethod) -> Value {
    json!({
        "admission": {"id": RUN, "state": "fixture-open-state"},
        "account": {"provider": ROUTE_PROVIDER, "method": method.as_token(),
            "account_id": pair.0, "credential_id": pair.1},
        "pin": {"id": "fixture-pin", "generation": 1, "mode": "admit",
            "affinity_expires_at_ms": 1, "admission_valid_until_ms": 50,
            "lease_valid_until_ms": 2},
        "reason": {"code": "headroom", "decision_id": DECISION,
            "policy_version": "fixture-policy", "quota_age_band": "fresh"},
    })
}

fn refused(code: &str, detail: Value) -> Reply {
    Reply::Refusal(json!({"code": code, "message": ROUTER_MESSAGE, "detail": detail}))
}

pub(super) fn set_pairs(params: &mut Value, pairs: &[(&str, &str)]) {
    params["candidates"]["accounts"] = json!(pairs
        .iter()
        .map(|pair| json!({"account_id": pair.0, "credential_id": pair.1}))
        .collect::<Vec<_>>());
}

pub(super) fn listing(method: AuthMethod, rows: &[(&str, &str)]) -> ScopedList {
    serde_json::from_value(json!({
        "credentials": rows.iter().map(|(account, id)| json!({
            "id": id, "type": method.as_token(), "state": "active", "record_version": 1,
            "categories": ["llm-provider"], "operations": ["read"], "account_id": account,
            "auth_method": method.as_token(), "provider_ids": [ROUTE_PROVIDER], "serves": [],
        })).collect::<Vec<_>>(),
        "grants": 1, "grant_tuples": [], "view": "fixture-live-view",
    }))
    .unwrap()
}

struct Fixture {
    bind: BindIdentity,
    state: Operations,
    prepared: PreparedQuestion,
    listing: ListingCache,
}

impl Fixture {
    fn new() -> Self {
        Self::with(operations(Some(unedited())), unedited(), |_| {})
    }

    fn with(
        state: Operations,
        fresh: AccountQuestionInput,
        edit: impl FnOnce(&mut QueuedQuestionInput<'_>),
    ) -> Self {
        let bind = bind();
        let scope = fresh.scope.clone();
        let mut input = inputs(&bind, fresh);
        input.authorized_scope = scope.as_ref();
        edit(&mut input);
        let prepared = input.prepare(&state).unwrap();
        assert_eq!(prepared.action, QuestionAction::Repeat);
        Self {
            bind,
            state,
            prepared,
            listing: ListingCache::default(),
        }
    }

    async fn ask_at(
        &self,
        client: &RoutingClient,
        entry: Instant,
        deadline: Instant,
    ) -> PendingAnswer<'_> {
        let checked = client
            .account_for_saved(&self.prepared.checked.admission, deadline)
            .await;
        PendingAnswer::evaluate(
            &self.prepared,
            checked,
            &self.listing,
            &|_| false,
            remaining_budget_ms(entry, deadline),
        )
    }

    async fn answer(
        &self,
        reply: Reply,
        now_ms: impl FnOnce() -> u64,
    ) -> (QueuedAnswer, RoutingClient) {
        let (client, router) = router(reply);
        let entry = Instant::now();
        let pending = self.ask_at(&client, entry, entry + ADMISSION_BUDGET).await;
        counts(&client, None);
        let result = pending.finish(
            Ok(&self.state),
            &self.bind,
            SUBMISSION,
            now_ms,
            &client.counters(),
        );
        assert_eq!(&result.question, stored(&self.state));
        let sent = router.sent.lock().unwrap();
        if matches!(router.reply, Reply::CardNotDeclared) {
            assert!(sent.is_empty());
        } else {
            assert_eq!(
                sent.as_slice(),
                [self.prepared.checked.admission.params_json()]
            );
        }
        (result, client)
    }
}

fn counts(client: &RoutingClient, exactly: Option<&str>) {
    let snapshot = client.counters().snapshot();
    let nonzero: Vec<_> = snapshot
        .as_object()
        .unwrap()
        .iter()
        .map(|(name, n)| (name.as_str(), n.as_u64().unwrap()))
        .filter(|&(_, n)| n != 0)
        .collect();
    assert_eq!(
        nonzero,
        exactly
            .map(|counter| (counter, 1))
            .into_iter()
            .collect::<Vec<_>>()
    );
}

fn no_clock() -> u64 {
    panic!("only a current and offer-checked grant may sample the clock")
}

fn assert_refusal(answer: QueuedAnswer, expected: ChoiceRefusal) {
    let QueuedAnswerOutcome::Refused(actual) = answer.outcome else {
        panic!("not a routing refusal: {answer:?}");
    };
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn routing_refusals_keep_their_types_codes_details_and_only_their_queued_counters() {
    let fixture = Fixture::new();
    for (code, detail) in [
        (
            "admission_conflict",
            json!({"decision_id": DECISION, "echo": PRIVATE_DETAIL}),
        ),
        (
            "spending_placement_changed",
            json!({"decision_id": DECISION, "placement": PRIVATE_DETAIL}),
        ),
        (
            "no_route",
            json!({"reason": "concurrency_full", "retry_after_s": 1, "echo": PRIVATE_DETAIL}),
        ),
        (
            SPEND_LIMIT_REACHED,
            json!({"limit": {
                "scope": "overall", "period": "day", "limit_nanos": 20,
                "spent_nanos": 20, "resets_at_ms": 30
            }}),
        ),
    ] {
        let (answer, client) = fixture
            .answer(refused(code, detail.clone()), no_clock)
            .await;
        let QueuedAnswerOutcome::Refused(ChoiceRefusal::Refused(refusal)) = answer.outcome else {
            panic!("expected a refusal for {code}");
        };
        assert_eq!(refusal.routing_code, code);
        let received = refusal.routing_detail.as_deref().unwrap();
        if code == SPEND_LIMIT_REACHED {
            assert_eq!(received["limit"], detail["limit"]);
        } else {
            assert_eq!(received, &detail);
        }
        counts(&client, Some("refused"));
    }

    let (answer, client) = fixture
        .answer(
            refused(SELECTION_DISABLED, json!({"decision_id": DECISION})),
            no_clock,
        )
        .await;
    assert_refusal(
        answer,
        ChoiceRefusal::Refused(AccountSelectionRefusal {
            routing_code: SELECTION_DISABLED.into(),
            retry_after_s: None,
            resets_at_ms: None,
            routing_detail: None,
            decision_id: Some(DECISION.into()),
            class: classify_refusal(SELECTION_DISABLED),
        }),
    );
    counts(&client, Some("refused"));

    let (answer, client) = fixture
        .answer(
            refused(AUTH_REQUIRED, json!({"decision_id": DECISION})),
            no_clock,
        )
        .await;
    assert!(
        matches!(answer.outcome, QueuedAnswerOutcome::AuthRequired(AccountChoice::AuthRequired(decision))
        if decision.path == ACCOUNT_DECISION_AUTH_REQUIRED
            && decision.admission_id.is_none()
            && decision.decision_id.as_deref() == Some(DECISION))
    );
    counts(&client, None);

    let (answer, client) = fixture.answer(Reply::Ended, no_clock).await;
    assert_refusal(
        answer,
        ChoiceRefusal::ScopeEnded {
            code: "scope_parent_ended".into(),
        },
    );
    counts(&client, None);
}

#[tokio::test]
async fn declaration_stops_and_catalog_withdrawal_use_the_final_mapping() {
    let fixture = Fixture::new();
    let (answer, client) = fixture.answer(Reply::CardNotDeclared, no_clock).await;
    assert_refusal(
        answer,
        ChoiceRefusal::Unavailable(RoutingUnavailable::unreachable()),
    );
    counts(&client, None);

    let unsupported = TierRefusal::Unsupported {
        asked: "standard".into(),
    };
    for (typed, expected, counter) in [
        (
            AccountForOutcome::CatalogWithdrawn,
            ChoiceRefusal::CatalogWithdrawn,
            "refused",
        ),
        (
            AccountForOutcome::TierRefused(unsupported.clone()),
            ChoiceRefusal::ServiceTier(unsupported),
            "tier_refused",
        ),
    ] {
        let (client, router) = router(Reply::Lost);
        let answer = PendingAnswer::evaluate(
            &fixture.prepared,
            (typed, None),
            &fixture.listing,
            &|_| false,
            100,
        )
        .finish(
            Ok(&fixture.state),
            &fixture.bind,
            SUBMISSION,
            no_clock,
            &client.counters(),
        );
        assert_eq!(&answer.question, stored(&fixture.state));
        assert_refusal(answer, expected);
        counts(&client, Some(counter));
        assert!(router.sent.lock().unwrap().is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn a_lost_reply_and_a_deadline_are_distinct_and_uncounted() {
    let fixture = Fixture::new();
    let (answer, client) = fixture.answer(Reply::Lost, no_clock).await;
    assert_refusal(
        answer,
        ChoiceRefusal::Unavailable(RoutingUnavailable::unreachable()),
    );
    counts(&client, None);

    let (client, router) = router(Reply::Wait);
    let entry = Instant::now();
    let deadline = entry + Duration::from_millis(100);
    tokio::time::advance(Duration::from_millis(40)).await;
    let answer = fixture.ask_at(&client, entry, deadline).await.finish(
        Ok(&fixture.state),
        &fixture.bind,
        SUBMISSION,
        no_clock,
        &client.counters(),
    );
    assert!(Instant::now() >= deadline);
    assert_eq!(&answer.question, stored(&fixture.state));
    assert_refusal(
        answer,
        ChoiceRefusal::Unavailable(RoutingUnavailable::no_decision_within_budget(100)),
    );
    counts(&client, None);
    assert_eq!(router.sent.lock().unwrap().len(), 1);

    assert_eq!(
        deadline_refusal(remaining_budget_ms(deadline, entry)),
        ChoiceRefusal::Unavailable(RoutingUnavailable::no_decision_within_budget(0))
    );
}

#[tokio::test]
async fn queued_start_grant_is_bound_to_the_actual_pick_and_the_frozen_target() {
    use broca_session_loop::{shared::QueuedStartCheck, MemoryParts, Parts};
    use broca_session_store::record::{PartKind, RunStart};
    let fixture = Fixture::new();
    fixture.listing.store(listing(AuthMethod::Oauth, &[A, B]));
    let mut grant = approval(A, AuthMethod::Oauth);
    grant["budget_hold"] = json!({"hold_id":"example-hold", "expires_at_ms":40});
    let (answer, _) = fixture.answer(Reply::Grant(grant), || 39).await;
    let QueuedAnswerOutcome::Routed { choice, proof, .. } = answer.outcome else {
        panic!("expected a grant")
    };
    let decision = crate::account_routing::routed_decision(choice.decision().unwrap(), A.0, A.1);
    let mut parts = MemoryParts::default();
    let mut start = frozen_start(&mut parts, &decision, A.1);
    let pending = &fixture.state.queue[0];
    let check = |start: &RunStart| proof.valid_until_ms(&fixture.bind, pending, start, &parts);
    assert_eq!(check(&start), Some(40));
    for edit in [
        ("credential_id", json!(B.1)),
        ("auth_method", json!("apikey")),
        ("resolved_credential_id", json!(B.1)),
        (
            "account_decision",
            json!(crate::account_routing::routed_decision(&decision, B.0, A.1)),
        ),
    ] {
        let mut other = start.clone();
        other.auth_selection.as_mut().unwrap()[edit.0] = edit.1;
        assert_eq!(check(&other), None);
    }
    let changed = operations(Some(proposal(|p| p["admission_id"] = json!(SECOND))));
    assert_eq!(
        proof.valid_until_ms(&fixture.bind, &changed.queue[0], &start, &parts),
        None
    );
    let mut changed = start.clone();
    changed.model.model_id = "other-model".into();
    assert_eq!(check(&changed), None);
    changed = start.clone();
    changed.run_choices = Some(json!({"config":{"served_provider":"other-provider"}}));
    assert_eq!(check(&changed), None);
    changed = start.clone();
    changed.send_id = Some("other-message".into());
    assert_eq!(check(&changed), None);
    start.setup = vec![parts
        .put(
            PartKind::RenderConfig,
            &json!({"service_tier_applied":"priority"}),
        )
        .unwrap()];
    assert_eq!(
        proof.valid_until_ms(&fixture.bind, pending, &start, &parts),
        None
    );
}

pub(super) fn frozen_start(
    parts: &mut broca_session_loop::MemoryParts,
    decision: &broca_records::record::AccountDecision,
    credential: &str,
) -> broca_session_store::record::RunStart {
    use broca_session_loop::Parts;
    use broca_session_store::record::{PartKind, RunStart};
    RunStart {
        run_id: RUN.into(),
        model: broca_protocol::request::ModelHandle::new(
            "fixture-catalog-provider",
            "fixture-catalog-model",
        ),
        setup: vec![parts
            .put(
                PartKind::RenderConfig,
                &json!({"service_tier_applied":"standard"}),
            )
            .unwrap()],
        renderer_version: 1,
        submission_id: Some(SUBMISSION.into()),
        send_id: Some("fixture-send".into()),
        request_identity_digest: None,
        ts_ms: None,
        written_at_ms: None,
        session_class: None,
        retention_secs: None,
        title: None,
        context_limit: None,
        service_tier: None,
        route_decision_id: None,
        compaction_plan_version: None,
        auth_selection: Some(
            json!({"credential_id":credential,"resolved_credential_id":credential,"auth_method":"oauth","account_decision":decision}),
        ),
        run_choices: Some(json!({"config":{}})),
        origin: None,
        principal: None,
        scope: None,
        hooks: None,
        keep_warm: None,
        on_restart: None,
        seeded: None,
        refusal_schedule: None,
        imported_ids: None,
        render_identity: None,
        model_follow: None,
        refuse_spend_limit: None,
        message_marks: None,
        named_speaker: None,
        kept_notice: None,
    }
}

#[tokio::test]
async fn grant_ends_are_exclusive_and_admission_expiry_wins_over_hold_expiry() {
    let fixture = Fixture::new();
    fixture.listing.store(listing(AuthMethod::Oauth, &[A]));
    for (hold_end, now_ms, expected) in [
        (None, 49, GrantValidity::StillValid),
        (Some(60), 49, GrantValidity::StillValid),
        (Some(60), 50, GrantValidity::AdmissionExpired),
        (None, 51, GrantValidity::AdmissionExpired),
        (Some(40), 40, GrantValidity::HoldExpired),
        (Some(40), 50, GrantValidity::AdmissionExpired),
    ] {
        let mut grant = approval(A, AuthMethod::Oauth);
        if let Some(end) = hold_end {
            grant["budget_hold"] = json!({"hold_id": "fixture-hold", "expires_at_ms": end});
        }
        let (answer, client) = fixture.answer(Reply::Grant(grant), || now_ms).await;
        match (expected, answer.outcome) {
            (
                GrantValidity::StillValid,
                QueuedAnswerOutcome::Routed {
                    choice:
                        AccountChoice::Routed {
                            account_id,
                            credential_id,
                            method,
                            decision,
                            view_digest,
                            service_tier_chosen,
                            budget_hold,
                            ..
                        },
                    admission_valid_until_ms,
                    proof,
                },
            ) => {
                assert_eq!((account_id.as_str(), credential_id.as_str()), A);
                assert_eq!(method, AuthMethod::Oauth);
                assert_eq!(decision.path, ACCOUNT_DECISION_ROUTED);
                assert_eq!(decision.admission_id.as_deref(), Some(RUN));
                assert_eq!(decision.decision_id.as_deref(), Some(DECISION));
                assert_eq!(
                    decision.conversation_key.as_deref(),
                    Some("fixture-conversation")
                );
                assert_eq!(
                    decision.conversation_key_source,
                    Some(ConversationKeySource::Session)
                );
                assert_eq!(view_digest, "fixture-view");
                assert_eq!(service_tier_chosen.as_deref(), Some("standard"));
                assert_eq!(budget_hold.map(|hold| hold.expires_at_ms), hold_end);
                assert_eq!(admission_valid_until_ms, 50);
                assert_eq!(proof.recheck(now_ms), GrantValidity::StillValid);
                assert_eq!(proof.recheck(50), GrantValidity::AdmissionExpired);
                counts(&client, Some("routed"));
            }
            (
                GrantValidity::AdmissionExpired,
                QueuedAnswerOutcome::Unusable(UnusableGrant::AdmissionExpired {
                    admission_valid_until_ms,
                    proof,
                }),
            ) => {
                assert_eq!(admission_valid_until_ms, 50);
                assert_eq!(proof.recheck(now_ms), GrantValidity::AdmissionExpired);
                counts(&client, None);
            }
            (
                GrantValidity::HoldExpired,
                QueuedAnswerOutcome::Unusable(UnusableGrant::HoldExpired),
            ) => counts(&client, None),
            _ => panic!("wrong outcome for {now_ms} with hold ending at {hold_end:?}"),
        }
    }
}

#[tokio::test]
async fn saved_approval_failures_win_over_a_bad_level_or_pick() {
    let fixture = Fixture::new();
    fixture.listing.store(listing(AuthMethod::Oauth, &[A]));
    let mut invalid_pick = approval(C, AuthMethod::Oauth);
    let (answer, client) = fixture
        .answer(Reply::Grant(invalid_pick.clone()), no_clock)
        .await;
    assert_refusal(
        answer,
        ChoiceRefusal::Unavailable(RoutingUnavailable::invalid_pick()),
    );
    counts(&client, Some("invalid_pick"));

    invalid_pick["service_tier_chosen"] = json!("fast");
    let (answer, client) = fixture
        .answer(Reply::Grant(invalid_pick.clone()), no_clock)
        .await;
    assert_refusal(
        answer,
        ChoiceRefusal::ServiceTier(TierRefusal::Answer {
            asked: None,
            chosen: Some("fast".into()),
        }),
    );
    counts(&client, Some("tier_refused"));

    for (object, field, wrong) in [
        ("account", "method", json!(null)),
        ("account", "method", json!("apikey")),
        ("admission", "id", json!("another-run")),
        ("account", "provider", json!("another-provider")),
        ("pin", "admission_valid_until_ms", json!(null)),
        ("budget_hold", "expires_at_ms", json!(null)),
    ] {
        let mut malformed = invalid_pick.clone();
        malformed["budget_hold"] = json!({"hold_id": "fixture-hold", "expires_at_ms": 70});
        if wrong.is_null() {
            malformed[object]
                .as_object_mut()
                .unwrap()
                .remove(field)
                .unwrap();
        } else {
            malformed[object][field] = wrong;
        }
        let (answer, client) = fixture.answer(Reply::Grant(malformed), no_clock).await;
        assert_refusal(
            answer,
            ChoiceRefusal::Unavailable(RoutingUnavailable::unreachable()),
        );
        counts(&client, None);
    }
}

#[tokio::test]
async fn a_tierless_decision_requires_its_own_fixed_level_before_time_is_checked() {
    for (supplied, answered, allowed) in [
        (
            Some((DECISION, LogicalServiceTier::Fast)),
            Some("fast"),
            true,
        ),
        (Some((DECISION, LogicalServiceTier::Standard)), None, true),
        (
            Some((DECISION, LogicalServiceTier::Fast)),
            Some("standard"),
            false,
        ),
        (Some((DECISION, LogicalServiceTier::Fast)), None, false),
        (
            Some(("another-decision", LogicalServiceTier::Fast)),
            Some("fast"),
            false,
        ),
        (None, Some("fast"), false),
    ] {
        let fixture = Fixture::with(
            operations(Some(proposal(|p| p["decision_id"] = json!(DECISION)))),
            proposal(|p| p["decision_id"] = json!("new-proposed-decision")),
            |input| {
                input.stored_decision_level =
                    supplied.map(|(decision_id, level)| DecisionLevel { decision_id, level });
                input.proposed_decision_level = Some(DecisionLevel {
                    decision_id: "new-proposed-decision",
                    level: LogicalServiceTier::Fast,
                });
            },
        );
        fixture.listing.store(listing(AuthMethod::Oauth, &[A]));
        let mut approval = approval(A, AuthMethod::Oauth);
        if let Some(level) = answered {
            approval["service_tier_chosen"] = json!(level);
        }
        for now in [49, 50] {
            let (answer, client) = fixture
                .answer(Reply::Grant(approval.clone()), || {
                    assert!(allowed, "a level refusal must not read the epoch clock");
                    now
                })
                .await;
            if !allowed {
                let expected_level = supplied
                    .filter(|(decision, _)| *decision == DECISION)
                    .map(|(_, level)| level.as_str().to_owned());
                assert_refusal(
                    answer,
                    ChoiceRefusal::ServiceTier(TierRefusal::Answer {
                        asked: expected_level,
                        chosen: Some(answered.unwrap_or("standard").into()),
                    }),
                );
                counts(&client, Some("tier_refused"));
            } else if now == 49 {
                assert!(matches!(answer.outcome, QueuedAnswerOutcome::Routed {
                    choice: AccountChoice::Routed { service_tier_chosen: Some(level), .. }, ..
                } if level == answered.unwrap_or("standard")));
                counts(&client, Some("routed"));
            } else {
                assert!(matches!(
                    answer.outcome,
                    QueuedAnswerOutcome::Unusable(UnusableGrant::AdmissionExpired { .. })
                ));
                counts(&client, None);
            }
        }

        let mut wrong_decision = approval;
        wrong_decision["reason"]["decision_id"] = json!("another-decision");
        let (answer, client) = fixture.answer(Reply::Grant(wrong_decision), no_clock).await;
        assert_refusal(
            answer,
            ChoiceRefusal::Unavailable(RoutingUnavailable::unreachable()),
        );
        counts(&client, None);
    }
}

#[tokio::test]
async fn an_explicit_level_uses_the_ordinary_saved_answer_check() {
    let requested = || proposal(|p| p["service_tier"] = json!("fast"));
    let fixture = Fixture::with(operations(Some(requested())), requested(), |_| {});
    fixture.listing.store(listing(AuthMethod::Oauth, &[A]));
    let mut approved = approval(A, AuthMethod::Oauth);
    approved["service_tier_chosen"] = json!("standard");
    let (answer, client) = fixture.answer(Reply::Grant(approved), || 49).await;
    assert!(matches!(answer.outcome, QueuedAnswerOutcome::Routed {
        choice: AccountChoice::Routed { service_tier_chosen: Some(level), .. }, ..
    } if level == "standard"));
    counts(&client, Some("routed"));
}

#[tokio::test(start_paused = true)]
async fn a_repeated_question_checks_recorded_then_current_then_live_offers() {
    let may_file_card = |pairs: &[(&str, &str)]| {
        proposal(|params| {
            set_pairs(params, pairs);
            params.as_object_mut().unwrap().remove("card");
        })
    };
    let fixture = Fixture::with(
        operations(Some(may_file_card(&[A, B]))),
        may_file_card(&[A, C]),
        |input| {
            input.indications.spending_decision = SpendingDecision::Uncertain;
        },
    );
    let (answer, client) = fixture
        .answer(Reply::Grant(approval(A, AuthMethod::Oauth)), no_clock)
        .await;
    assert!(matches!(
        answer.outcome,
        QueuedAnswerOutcome::Unusable(UnusableGrant::Temporary)
    ));
    counts(&client, None);

    fixture
        .listing
        .store(listing(AuthMethod::Oauth, &[A, B, C]));
    tokio::time::advance(LISTING_MAX_AGE).await;
    assert!(matches!(fixture.listing.get(), Some((_, true))));
    let (answer, client) = fixture
        .answer(Reply::Grant(approval(A, AuthMethod::Oauth)), no_clock)
        .await;
    assert!(matches!(
        answer.outcome,
        QueuedAnswerOutcome::Unusable(UnusableGrant::Temporary)
    ));
    counts(&client, None);
    let (answer, client) = fixture
        .answer(Reply::Grant(approval(B, AuthMethod::Oauth)), no_clock)
        .await;
    assert!(matches!(
        answer.outcome,
        QueuedAnswerOutcome::Unusable(UnusableGrant::NoLongerOffered)
    ));
    counts(&client, None);

    fixture.listing.store(listing(AuthMethod::Oauth, &[B, C]));
    let (answer, client) = fixture
        .answer(Reply::Grant(approval(A, AuthMethod::Oauth)), no_clock)
        .await;
    assert!(matches!(
        answer.outcome,
        QueuedAnswerOutcome::Unusable(UnusableGrant::NoLongerOffered)
    ));
    counts(&client, None);
    let (answer, client) = fixture
        .answer(Reply::Grant(approval(C, AuthMethod::Oauth)), no_clock)
        .await;
    assert_refusal(
        answer,
        ChoiceRefusal::Unavailable(RoutingUnavailable::invalid_pick()),
    );
    counts(&client, Some("invalid_pick"));

    fixture
        .listing
        .store(listing(AuthMethod::Oauth, &[A, B, C]));
    let (answer, client) = fixture
        .answer(Reply::Grant(approval(B, AuthMethod::Oauth)), no_clock)
        .await;
    assert!(matches!(
        answer.outcome,
        QueuedAnswerOutcome::Unusable(UnusableGrant::NoLongerOffered)
    ));
    counts(&client, None);
    let (answer, client) = fixture
        .answer(Reply::Grant(approval(A, AuthMethod::Oauth)), || 49)
        .await;
    assert!(
        matches!(answer.outcome, QueuedAnswerOutcome::Routed { proof, .. }
        if proof.recheck(49) == GrantValidity::StillValid)
    );
    counts(&client, Some("routed"));
    let (answer, client) = fixture
        .answer(Reply::Grant(approval(A, AuthMethod::Oauth)), || 50)
        .await;
    assert!(
        matches!(answer.outcome, QueuedAnswerOutcome::Unusable(UnusableGrant::AdmissionExpired { proof, .. })
        if proof.recheck(50) == GrantValidity::AdmissionExpired)
    );
    counts(&client, None);

    let (answer, client) = fixture
        .answer(
            refused(
                SPEND_LIMIT_REACHED,
                json!({
                    "limit": {"scope": "overall", "period": "day", "limit_nanos": 20,
                        "spent_nanos": 20, "resets_at_ms": 30},
                    "card_id": "fixture-card"
                }),
            ),
            no_clock,
        )
        .await;
    assert!(
        matches!(answer.outcome, QueuedAnswerOutcome::Refused(ChoiceRefusal::Refused(refusal))
        if refusal.routing_code == SPEND_LIMIT_REACHED
            && refusal.routing_detail.as_deref().is_some_and(|detail| detail["card_id"] == "fixture-card"))
    );
    counts(&client, Some("refused"));
}

#[tokio::test]
async fn every_offer_check_matches_oauth_spelling_but_not_a_different_credential() {
    let qualified = ("fixture-account:fixture-org", A.1);
    let different_credential = (qualified.0, B.1);
    for (method, recorded, current, live, pick, expected) in [
        (AuthMethod::Oauth, A, A, A, qualified, "routed"),
        (AuthMethod::Oauth, A, qualified, A, qualified, "routed"),
        (
            AuthMethod::Oauth,
            A,
            qualified,
            A,
            different_credential,
            "invalid_pick",
        ),
        (
            AuthMethod::Oauth,
            A,
            different_credential,
            A,
            qualified,
            "no_longer_offered",
        ),
        (
            AuthMethod::Oauth,
            A,
            qualified,
            different_credential,
            qualified,
            "no_longer_offered",
        ),
        (
            AuthMethod::ApiKey,
            A,
            qualified,
            qualified,
            qualified,
            "invalid_pick",
        ),
        (
            AuthMethod::ApiKey,
            qualified,
            A,
            qualified,
            qualified,
            "no_longer_offered",
        ),
        (
            AuthMethod::ApiKey,
            qualified,
            qualified,
            A,
            qualified,
            "no_longer_offered",
        ),
        (
            AuthMethod::ApiKey,
            qualified,
            qualified,
            qualified,
            qualified,
            "routed",
        ),
    ] {
        let request = |pair| {
            let mut request = proposal(|p| set_pairs(p, &[pair]));
            request.auth_method = method;
            request
        };
        let fixture = Fixture::with(
            operations(Some(request(recorded))),
            request(current),
            |input| {
                input.indications.spending_decision = SpendingDecision::Outstanding;
            },
        );
        fixture.listing.store(listing(method, &[live]));
        let (answer, client) = fixture
            .answer(Reply::Grant(approval(pick, method)), || {
                assert_eq!(expected, "routed");
                49
            })
            .await;
        match expected {
            "routed" => {
                assert!(matches!(answer.outcome, QueuedAnswerOutcome::Routed {
                    choice: AccountChoice::Routed { account_id, credential_id, .. }, ..
                } if (account_id.as_str(), credential_id.as_str()) == pick));
                counts(&client, Some("routed"));
            }
            "invalid_pick" => {
                assert_refusal(
                    answer,
                    ChoiceRefusal::Unavailable(RoutingUnavailable::invalid_pick()),
                );
                counts(&client, Some("invalid_pick"));
            }
            "no_longer_offered" => {
                assert!(matches!(
                    answer.outcome,
                    QueuedAnswerOutcome::Unusable(UnusableGrant::NoLongerOffered)
                ));
                counts(&client, None);
            }
            _ => panic!("unknown expectation"),
        }
    }
}

#[tokio::test]
async fn removal_replacement_and_failed_refresh_supersede_answers_without_counting() {
    let fixture = Fixture::new();
    fixture.listing.store(listing(AuthMethod::Oauth, &[A]));
    let removed = Operations::default();
    let replaced = operations(Some(proposal(|p| p["admission_id"] = json!(SECOND))));
    let changed_body = operations(Some(proposal(|p| p["pool"] = json!("changed-pool"))));
    let mut ambiguous = operations(Some(unedited()));
    ambiguous.queue.push(ambiguous.queue[0].clone());

    for (snapshot, expected) in [
        (Ok(&removed), RefreshFailure::NoLongerCurrent),
        (Ok(&replaced), RefreshFailure::NoLongerCurrent),
        (
            Ok(&changed_body),
            RefreshFailure::Unconfirmed(QuestionRefusal::InvalidQuestion),
        ),
        (
            Ok(&ambiguous),
            RefreshFailure::Unconfirmed(QuestionRefusal::AmbiguousPending),
        ),
        (Err(RefreshFailure::ReadFailed), RefreshFailure::ReadFailed),
    ] {
        for reply in [
            Reply::Grant(approval(A, AuthMethod::Oauth)),
            Reply::Grant(approval(C, AuthMethod::Oauth)),
            Reply::Grant({
                let mut reply = approval(A, AuthMethod::Oauth);
                reply["service_tier_chosen"] = json!("fast");
                reply
            }),
            refused(
                "spending_placement_changed",
                json!({"placement": PRIVATE_DETAIL}),
            ),
        ] {
            let (client, router) = router(reply);
            let entry = Instant::now();
            let pending = fixture
                .ask_at(&client, entry, entry + ADMISSION_BUDGET)
                .await;
            counts(&client, None);
            let answer = pending.finish(
                snapshot
                    .as_ref()
                    .copied()
                    .map_err(|_| RefreshFailure::ReadFailed),
                &fixture.bind,
                SUBMISSION,
                no_clock,
                &client.counters(),
            );
            assert_eq!(&answer.question, stored(&fixture.state));
            assert!(
                matches!(answer.outcome, QueuedAnswerOutcome::Refresh(failure) if failure == expected)
            );
            assert_eq!(router.sent.lock().unwrap().len(), 1);
            counts(&client, None);
        }
    }
}

#[tokio::test]
async fn a_grant_that_expires_after_the_offer_check_is_not_counted_as_routed() {
    let fixture = Fixture::new();
    fixture.listing.store(listing(AuthMethod::Oauth, &[A]));
    let now = std::cell::Cell::new(49);
    let (client, _) = router(Reply::Grant(approval(A, AuthMethod::Oauth)));
    let entry = Instant::now();
    let pending = fixture
        .ask_at(&client, entry, entry + ADMISSION_BUDGET)
        .await;
    counts(&client, None);
    now.set(50);
    let answer = pending.finish(
        Ok(&fixture.state),
        &fixture.bind,
        SUBMISSION,
        || now.get(),
        &client.counters(),
    );
    assert!(
        matches!(answer.outcome, QueuedAnswerOutcome::Unusable(UnusableGrant::AdmissionExpired {
        admission_valid_until_ms: 50, proof,
    }) if proof.recheck(now.get()) == GrantValidity::AdmissionExpired)
    );
    counts(&client, None);
}

#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl io::Write for Captured {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[tokio::test(start_paused = true)]
async fn checked_dispatch_and_queued_answer_debug_withhold_private_values() {
    use tracing::instrument::WithSubscriber;

    let proposal = || {
        let mut request = proposal(|p| {
            p["pool"] = json!("fixture-private-pool");
            p["decision_id"] = json!(DECISION);
        });
        request.scope = Some(scope());
        request
    };
    let fixture = Fixture::with(operations(Some(proposal())), proposal(), |input| {
        input.stored_decision_level = Some(DecisionLevel {
            decision_id: DECISION,
            level: LogicalServiceTier::Standard,
        });
    });
    fixture.listing.store(listing(AuthMethod::Oauth, &[A]));
    let mut wrong_level = approval(A, AuthMethod::Oauth);
    wrong_level["service_tier_chosen"] = json!("private-unknown-level");
    let mut wrong_method = approval(A, AuthMethod::Oauth);
    wrong_method["account"]["method"] = json!("private-unknown-method");
    for reply in [
        Reply::Grant(approval(C, AuthMethod::Oauth)),
        Reply::Grant(wrong_level),
        refused(
            "admission_conflict",
            json!({"decision_id": DECISION, "echo": PRIVATE_DETAIL}),
        ),
        Reply::Grant(wrong_method),
        Reply::Wait,
        Reply::Grant(approval(A, AuthMethod::Oauth)),
    ] {
        let captured = Captured::default();
        broca_test_support::keep_log_interest();
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_writer({
                let captured = captured.clone();
                move || captured.clone()
            })
            .finish();
        let (answer, _) = fixture
            .answer(reply, || 50)
            .with_subscriber(subscriber)
            .await;
        let logs = String::from_utf8(captured.0.lock().unwrap().clone()).unwrap();
        assert!(
            logs.contains("route.account_for round trip"),
            "logs not captured"
        );
        let debug = format!("{answer:#?}");
        assert_eq!(debug, "QueuedAnswer([redacted])");
        for private in [
            A.0,
            A.1,
            B.0,
            B.1,
            C.0,
            C.1,
            DECISION,
            ROUTER_MESSAGE,
            PRIVATE_DETAIL,
            "fixture-conversation",
            "fixture-private-pool",
            "fixture-view",
            "fixture-live-view",
            "prefrontal-core",
            "fixture-scope",
            "fixture-agent",
            "fixture-flow",
            "fixture-session",
            "fixture-pin",
            "fixture-policy",
            "private-unknown-method",
            "private-unknown-level",
        ] {
            assert!(
                !logs.contains(private),
                "routing logs disclosed a private value"
            );
            assert!(
                !debug.contains(private),
                "queued Debug disclosed a private value"
            );
        }
        if let QueuedAnswerOutcome::Unusable(UnusableGrant::AdmissionExpired { proof, .. }) =
            answer.outcome
        {
            assert_eq!(format!("{proof:#?}"), "QueuedGrantProof([redacted])");
        }
    }
}
