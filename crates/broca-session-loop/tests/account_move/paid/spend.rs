use super::*;
use broca_protocol::spend_budget::{Period, Scope, SpendLimit, Verdict, VerdictRequest};
use broca_provider::spec::CostSchedule;
use broca_session_loop::spend_limit::{
    BudgetOwner, BudgetReply, ExactPayer, HoldRelease, Question as BudgetQuestion, RecheckGuard,
    RunBudget, SpendCheckOwner, SpendCheckReply,
};

struct Tracker {
    checks: Mutex<Vec<Value>>,
    order: Log,
    refuse_replacement: bool,
}

#[async_trait::async_trait]
impl BudgetOwner for Tracker {
    fn writes_spend_checks(&self) -> bool {
        true
    }

    async fn spend_check_owner(&self) -> Option<SpendCheckOwner> {
        Some(SpendCheckOwner {
            issuer: "tracker".into(),
            instance: None,
            running: true,
            accepts_unpriced: true,
            extends_unpriced: true,
            reports_limits: true,
            approves_runs: false,
            releases_unused: false,
            approves_at_placement: false,
        })
    }

    async fn exact_step_verdict(
        &self,
        _: &SpendCheckOwner,
        params: Value,
        _: RecheckGuard<'_>,
        _: tokio::time::Instant,
        _: Option<ExactPayer<'_>>,
    ) -> SpendCheckReply {
        if let Some(key) = params["credential_id"].as_str() {
            let refused = self.refuse_replacement && key == selection(NEW).credential_id;
            self.order.lock().unwrap().push(format!("check {key}"));
            self.checks.lock().unwrap().push(params);
            if refused {
                return SpendCheckReply::Answer(Box::new(Verdict::Refuse {
                    limit: SpendLimit::new(Scope::Overall, Period::Day, 20, 20, RESET),
                }));
            }
        }
        SpendCheckReply::Answer(Box::new(Verdict::Allow {
            hold_id: Some("tracker-test-hold".into()),
            hold_expires_at_ms: Some(NOW + OFFER_VALID_MS),
        }))
    }

    fn needs_check(&self, _: &AuthSelection) -> bool {
        true
    }

    fn rates(&self, _: &str, _: &str) -> Option<CostSchedule> {
        Some(CostSchedule {
            input: Some(1.0),
            output: Some(1.0),
            ..Default::default()
        })
    }

    async fn verdict(
        &self,
        _: &BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
        _: VerdictRequest,
        _: BudgetQuestion,
        _: tokio::time::Instant,
    ) -> BudgetReply {
        panic!("a paid move must use the exact spending writer")
    }

    async fn release(&self, _: HoldRelease<'_>) -> bool {
        true
    }
}

#[tokio::test]
async fn paid_key_checks_the_new_credential_before_the_replacement_request() {
    spend_case(false, false).await;
}

#[tokio::test]
#[cfg(all(debug_assertions, feature = "test-hooks"))]
async fn paid_key_no_card_offer_reaches_the_new_key_after_its_own_cardless_check() {
    if spend_switch_child(
        "paid::spend::paid_key_no_card_offer_reaches_the_new_key_after_its_own_cardless_check",
        true,
    ) {
        spend_case(true, false).await;
    }
}

#[tokio::test]
#[cfg(all(debug_assertions, feature = "test-hooks"))]
async fn paid_key_no_card_replacement_limit_ends_without_sending_on_the_new_key() {
    if spend_switch_child(
        "paid::spend::paid_key_no_card_replacement_limit_ends_without_sending_on_the_new_key",
        true,
    ) {
        spend_case(true, true).await;
    }
}

async fn spend_case(no_card: bool, refuse_replacement: bool) {
    let backend = MemoryBackend::default();
    let mut store = session(&backend).await;
    let mut parts = MemoryParts::default();
    let exchange = Exchange::default();
    let tracker = Arc::new(Tracker {
        checks: Mutex::default(),
        order: exchange.log.clone(),
        refuse_replacement,
    });
    let mut routing = PaidRouting::new(&exchange, &[Action::Offer], Arc::default());
    routing.budget = Some(RunBudget::new(tracker.clone(), bind()));
    routing.refuse_at_limit = no_card;
    let mut writer = Logging {
        session: &mut store,
        log: exchange.log.clone(),
        refuse_moves: false,
        stop_after_batches: None,
        paid_fixture: None,
    };
    let done = start(
        &mut writer,
        &mut parts,
        &routing,
        false,
        CancellationToken::new(),
    )
    .await
    .unwrap();
    let run = writer.operations().run.as_ref().unwrap();
    assert_eq!(
        run.start.as_ref().unwrap().refuse_spend_limit,
        no_card.then_some(true)
    );
    assert_eq!(done.paused, None);
    let expected = if refuse_replacement {
        let error = run.end_error.as_ref().unwrap();
        assert_eq!(error["provider_code"], "spend_limit_reached");
        assert!(error["detail"]["card_id"].is_null());
        RunFinishReason::Error
    } else {
        RunFinishReason::Completed
    };
    assert_eq!(done.reason, expected);
    let questions = exchange.questions.lock().unwrap();
    assert_eq!(questions.len(), 1);
    assert_eq!(questions[0]["never"], no_card);
    let sent = exchange.sent.lock().unwrap();
    assert_eq!(
        sent.iter()
            .map(|send| send.account.as_str())
            .collect::<Vec<_>>(),
        if refuse_replacement {
            vec![OLD]
        } else {
            vec![OLD, NEW]
        }
    );
    let checks = tracker.checks.lock().unwrap();
    assert_eq!(checks.len(), 2);
    assert_eq!(checks[0]["credential_id"], selection(OLD).credential_id);
    assert_eq!(checks[1]["credential_id"], selection(NEW).credential_id);
    assert_ne!(checks[0]["request_id"], checks[1]["request_id"]);
    for check in checks.iter() {
        assert_eq!(check["card"].as_str(), no_card.then_some("never"));
    }
    let order = exchange.log.lock().unwrap();
    let index = |label: &str| order.iter().position(|event| event == label).unwrap();
    assert!(index("append durable AuthRefrozen") < index("check cred-key-B"));
    if !refuse_replacement {
        assert!(index("check cred-key-B") < index("send key-B step 1"));
    }
}
