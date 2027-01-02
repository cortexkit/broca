use super::*;
use broca_catalog::runtime::CreditPriceInput;
use broca_session_loop::paid_extras::{CreditRequest, CHECK_IN_TEST};
use broca_session_loop::spend_limit::{
    ExactPayer, RecheckGuard, SpendCheckOwner, SpendCheckReply, SpendCheckStamp,
};

const FIRST_PRICE: u64 = 68_000;
const NEXT_PRICE: u64 = 29_000;
const SUBSCRIPTION: &str = "example-subscription";

fn credit_catalog(established_at_ms: u64) -> CatalogCache {
    let cache = CatalogCache::empty();
    let rate = |units: u64| {
        json!({
            "state": "priced", "currency": "USD", "exponent": 0,
            "units": units, "unit_provenance": {"kind": "stated"}
        })
    };
    let response = json!({
        "source": "test", "catalog_version": 1, "resolved_at_ms": 1, "trust_id": "credit-list",
        "models": {format!("{VENDOR}/{MODEL}"): {
            "existence": "present", "limit.context": 200_000,
            "rate.input": rate(2), "rate.output": rate(3),
            "rate.input.mode.fast": rate(7),
        }}
    });
    let timeline = json!([{
        "provider_id": VENDOR, "auth_method": "chatgpt", "basis": "list_price",
        "established_at_ms": established_at_ms, "source": {"ref": "synthetic", "quote": "List price"},
    }]);
    let input = CreditPriceInput::from_credit_billing("credit-list".into(), &timeline.to_string());
    assert!(input.is_some());
    cache
        .refresh_polled_with_credit_prices(
            serde_json::from_value::<broca_catalog::FusiformCatalogResponse>(response).unwrap(),
            Default::default(),
            input,
            1,
            std::time::Instant::now(),
            |_| true,
        )
        .unwrap();
    cache
}

struct Tracker {
    catalog: CatalogCache,
    questions: Mutex<Vec<Value>>,
    refuse_debit: Option<usize>,
}

impl Tracker {
    fn new(known: bool, refuse_debit: Option<usize>) -> Arc<Self> {
        Arc::new(Self {
            catalog: credit_catalog(if known { NOW } else { NOW + 1000 }),
            questions: Mutex::default(),
            refuse_debit,
        })
    }

    fn asks(&self) -> Vec<Value> {
        self.questions.lock().unwrap().clone()
    }
}

#[async_trait::async_trait]
impl BudgetOwner for Tracker {
    fn needs_check(&self, _: &AuthSelection) -> bool {
        false
    }
    fn rates(&self, _: &str, _: &str) -> Option<CostSchedule> {
        panic!("a plan cannot use API pricing")
    }
    fn credit_price(&self, request: CreditRequest<'_>) -> Option<u64> {
        crate::spend_budget::paid_extras::quote(&self.catalog.snapshot().unwrap(), request)
    }
    fn writes_spend_checks(&self) -> bool {
        true
    }
    async fn spend_check_owner(&self) -> Option<SpendCheckOwner> {
        Some(SpendCheckOwner {
            issuer: OWNER_MODULE.into(),
            instance: None,
            running: true,
            accepts_unpriced: true,
            extends_unpriced: true,
            reports_limits: true,
            approves_runs: false,
            releases_unused: true,
            approves_at_placement: false,
        })
    }
    async fn spend_check_stamp(
        &self,
        _: &BindIdentity,
        _: Option<&SessionScope>,
        _: tokio::time::Instant,
    ) -> SpendCheckStamp {
        SpendCheckStamp {
            agent_id: Some(ALFONSO.into()),
            project_id: Some(PROJECT.into()),
            card: None,
        }
    }
    async fn exact_step_verdict(
        &self,
        _: &SpendCheckOwner,
        params: Value,
        _: RecheckGuard<'_>,
        _: tokio::time::Instant,
        _: Option<ExactPayer<'_>>,
    ) -> SpendCheckReply {
        let mut questions = self.questions.lock().unwrap();
        let debit = params["est_cost_nanos"] != 0;
        questions.push(json!({"method": "budget.verdict", "params": params}));
        let debits = questions
            .iter()
            .filter(|ask| ask["params"]["est_cost_nanos"] != 0)
            .count();
        SpendCheckReply::Answer(Box::new(if debit && self.refuse_debit == Some(debits) {
            Verdict::Refuse {
                limit: SpendLimit::new(Scope::Overall, Period::Day, 2, 1, NOW + 60_000),
            }
        } else {
            Verdict::allow_with_hold(HOLD, NOW + 60_000)
        }))
    }
    async fn verdict(
        &self,
        _: &BindIdentity,
        _: Option<&SessionScope>,
        _: VerdictRequest,
        _: Question,
        _: tokio::time::Instant,
    ) -> BudgetReply {
        panic!("a recorded step goes through the exact spending check")
    }
    async fn release(&self, _: broca_session_loop::spend_limit::HoldRelease<'_>) -> bool {
        true
    }
}

fn selection(marked: bool) -> AuthSelection {
    let mut choice = json!({"path": "routed", "admission_id": RUN});
    if marked {
        choice["paid_credits"] = json!(true);
    }
    serde_json::from_value(json!({
        "credential_id": SUBSCRIPTION, "resolved_credential_id": SUBSCRIPTION,
        "auth_method": "chatgpt", "account_decision": choice,
    }))
    .unwrap()
}

fn accounts(run: &Run, tracker: &Arc<Tracker>) -> Accounts {
    Accounts(Arc::new(RunBudget::new(
        tracker.clone(),
        run.identity.clone(),
    )))
}

fn model() -> Model {
    Model {
        render: json!({"max_output_tokens": 16}),
        confirmed_output: Some(16),
        first_usage: Some(Usage {
            input_tokens: Some(7),
            output_tokens: Some(5),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn sample(actual: &[Value], expected: &str) {
    assert_eq!(
        format!("{}\n", serde_json::to_string(actual).unwrap()),
        expected
    );
}

#[tokio::test]
async fn paid_extras_first_and_later_steps_ask_only_for_their_mark() {
    CHECK_IN_TEST.scope((), async {
        for marked in [false, true] {
            for known in [false, true] {
                for full_on in [None, Some(1), Some(2)] {
                    let tracker = Tracker::new(known, full_on);
                    let mut run = Run::new(Arc::new(Owner::new())).await;
                    let model = model();
                    let mut admitted = run.admission(VENDOR, None, "chatgpt", &model);
                    admitted.auth_selection = Some(selection(marked));
                    let done = run.start(&model, &accounts(&run, &tracker), admitted).await;
                    let asks = tracker.asks();
                    let sent = model.sent.lock().unwrap().len();
                    assert_eq!(sent, if marked { full_on.map_or(2, |n| n - 1) } else { 2 });
                    assert_eq!(asks.len(), if marked { full_on.unwrap_or(2) } else { 0 });
                    if marked {
                        for (i, ask) in asks.iter().enumerate() {
                            let params = &ask["params"];
                            assert_eq!(params["credential_id"], SUBSCRIPTION);
                            assert_eq!(params["hold_id"].as_str(), (i != 0).then_some(HOLD));
                            assert_eq!(params["est_cost_nanos"].as_u64(), known.then_some([FIRST_PRICE, NEXT_PRICE][i]));
                        }
                    }
                    assert_eq!(done.paused, (marked && full_on.is_some()).then_some(PauseReason::SpendLimit));
                    if known && full_on.is_none() {
                        let expected = if marked {
                            include_str!("../../tests/samples/broca-paid-extras-v1/02-paid-step.request.json")
                        } else {
                            include_str!("../../tests/samples/broca-paid-extras-v1/01-covered-step.request.json")
                        };
                        sample(&asks[..asks.len().min(1)], expected);
                    }
                }
            }
        }
    }).await;
}

struct BeforeSecond {
    model: Arc<Model>,
    cut: Mutex<Option<oneshot::Sender<()>>>,
}

#[async_trait::async_trait]
impl ModelCallReady for BeforeSecond {
    async fn ready(&self) -> Result<(), ProviderError> {
        let first_sent = !self.model.sent.lock().unwrap().is_empty();
        if first_sent {
            self.cut.lock().unwrap().take().unwrap().send(()).unwrap();
            return std::future::pending().await;
        }
        Ok(())
    }
}

#[tokio::test]
async fn paid_extras_flip_keeps_the_admission_and_checks_only_the_paid_step() {
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Reopen {
        No,
        BeforeRefreeze,
        AfterRefreeze,
    }
    CHECK_IN_TEST.scope((), async {
        for starts_paid in [false, true] {
            for reopen in [Reopen::No, Reopen::BeforeRefreeze, Reopen::AfterRefreeze] {
                let tracker = Tracker::new(true, None);
                let mut run = Run::new(Arc::new(Owner::new())).await;
                let model = Arc::new(model());
                let mut admitted = run.admission(VENDOR, None, "chatgpt", &model);
                admitted.auth_selection = Some(selection(starts_paid));
                let budget = accounts(&run, &tracker);
                let (cut, reached) = oneshot::channel();
                let mut before = seams(model.as_ref(), &run.tools, &budget, &run.identity);
                before.model_call_ready = Some(Arc::new(BeforeSecond {
                    model: Arc::clone(&model), cut: Mutex::new(Some(cut)),
                }));
                {
                    let mut running = Box::pin(broca_session_loop::run(&mut run.session, &mut run.parts, admitted, &before));
                    tokio::select! {
                        result = &mut running => panic!("the run ended before the second step: {result:?}"),
                        cut = reached => cut.unwrap(),
                    }
                }
                assert_eq!(*model.sent.lock().unwrap(), [StepId(1)]);
                run.seal_restart(&model, &budget).await;
                if reopen == Reopen::AfterRefreeze {
                    run.session.append(&[Record::AuthRefrozen(broca_session_store::record::AuthRefrozen {
                        run_id: RUN.into(), ts_ms: Some(NOW),
                        auth_selection: serde_json::to_value(selection(!starts_paid)).unwrap(),
                        replaces: None,
                    })], true).await.unwrap();
                }
                if reopen != Reopen::No { run.reload().await; }
                let budget = if reopen != Reopen::No { accounts(&run, &tracker) } else { budget };
                let mut after = seams(model.as_ref(), &run.tools, &budget, &run.identity);
                if reopen != Reopen::AfterRefreeze {
                    after.auth_selection = Some(selection(!starts_paid));
                }
                let done = Box::pin(broca_session_loop::resume(&mut run.session, &run.parts, &after)).await.unwrap();
                assert!(done.paused.is_none(), "{done:?}");
                assert_eq!(*model.sent.lock().unwrap(), [StepId(1), StepId(2)]);
                let records = run.records().await;
                let mut auth = records.iter().filter_map(|(_, record)| match record {
                    Record::AuthRefrozen(row) => Some(serde_json::from_value::<AuthSelection>(row.auth_selection.clone()).unwrap()),
                    _ => None,
                });
                assert_eq!(auth.next(), Some(selection(!starts_paid)));
                assert!(auth.next().is_none());
                let asks = tracker.asks();
                let [ask] = asks.as_slice() else { panic!("only the paid step asks: {asks:?}") };
                assert_eq!(ask["params"]["request_id"], RUN);
                assert!(ask["params"].get("hold_id").is_none());
                assert_eq!(ask["params"]["est_cost_nanos"], if starts_paid { FIRST_PRICE } else { NEXT_PRICE });
                if !starts_paid {
                    sample(&asks, include_str!("../../tests/samples/broca-paid-extras-v1/03-covered-to-paid.request.json"));
                }
            }
        }
    }).await;
}

#[test]
fn paid_extras_uses_the_dated_entry_at_the_request_instant() {
    let catalog = credit_catalog(NOW);
    let snapshot = catalog.snapshot().unwrap();
    let price = |at, render: &Value| {
        crate::spend_budget::paid_extras::quote(
            &snapshot,
            CreditRequest::new(
                VENDOR,
                MODEL,
                Some("chatgpt"),
                render,
                at,
                Usage {
                    input_tokens: Some(7),
                    output_tokens: Some(5),
                    ..Default::default()
                },
            ),
        )
    };
    assert_eq!(price(NOW - 1000, &json!({})), None);
    assert_eq!(price(NOW, &json!({})), Some(NEXT_PRICE));
    assert_eq!(price(NOW + 1000, &json!({})), Some(NEXT_PRICE));
    // The test list names Fast input but does not price Fast output.
    assert_eq!(
        price(NOW + 1000, &json!({"service_tier_applied":"fast"})),
        None
    );
}

#[tokio::test]
async fn paid_extras_repeats_the_saved_question_after_dispatch_cut() {
    CHECK_IN_TEST.scope((), async {
        let owner = Tracker::new(true, None);
        let mut run = Run::new(Arc::new(Owner::new())).await;
        let (cut, reached) = oneshot::channel();
        let model = Model { cut_before_first: Mutex::new(Some(cut)), ..model() };
        let mut admitted = run.admission(VENDOR, None, "chatgpt", &model);
        admitted.auth_selection = Some(selection(true));
        let budget = accounts(&run, &owner);
        {
            let mut running = Box::pin(run.start(&model, &budget, admitted));
            tokio::select! {
                result = &mut running => panic!("the run ended before the first send: {result:?}"),
                cut = reached => cut.unwrap(),
            }
        }
        assert!(model.sent.lock().unwrap().is_empty());
        let before = owner.asks();
        assert_eq!(before.len(), 1);
        run.reload().await;
        let next_owner = Tracker::new(false, None);
        let budget = accounts(&run, &next_owner);
        run.seal_restart(&model, &budget).await;
        let done = run.resume(&model, &budget).await;
        assert!(done.paused.is_none(), "{done:?}");
        assert_eq!(*model.sent.lock().unwrap(), [StepId(1), StepId(2)]);
        let after = next_owner.asks();
        assert_eq!(after.len(), 2);
        assert_eq!(after[0], before[0]);
        assert!(after[1]["params"].get("est_cost_nanos").is_none());
    }).await;
}

#[tokio::test]
async fn paid_extras_covering_the_paused_step_does_not_repeat_its_debit() {
    CHECK_IN_TEST
        .scope((), async {
            let owner = Tracker::new(true, Some(1));
            let mut run = Run::new(Arc::new(Owner::new())).await;
            let model = model();
            let mut admitted = run.admission(VENDOR, None, "chatgpt", &model);
            admitted.auth_selection = Some(selection(true));
            let budget = accounts(&run, &owner);
            let paused = run.start(&model, &budget, admitted).await;
            assert_eq!(paused.paused, Some(PauseReason::SpendLimit));
            assert!(model.sent.lock().unwrap().is_empty());
            assert_eq!(owner.asks().len(), 1);

            run.reload().await;
            let budget = accounts(&run, &owner);
            let mut covered = seams(&model, &run.tools, &budget, &run.identity);
            covered.auth_selection = Some(selection(false));
            let done = Box::pin(broca_session_loop::resume(
                &mut run.session,
                &run.parts,
                &covered,
            ))
            .await
            .unwrap();
            assert!(done.paused.is_none(), "{done:?}");
            assert_eq!(*model.sent.lock().unwrap(), [StepId(1), StepId(2)]);
            assert_eq!(owner.asks().len(), 1);
        })
        .await;
}

#[tokio::test]
async fn paid_extras_one_bill_settles_one_hold() {
    use broca_core::billing::attempt::compute_attempt_facts;
    use broca_session_loop::billing::{attempt_evidence, billing_records};
    use std::collections::{BTreeMap, BTreeSet};

    CHECK_IN_TEST
        .scope((), async {
            let tracker = Tracker::new(true, None);
            let mut run = Run::new(Arc::new(Owner::new())).await;
            let model = Model {
                first_usage: None,
                record_complete_attempt: true,
                ..model()
            };
            let mut admitted = run.admission(VENDOR, None, "chatgpt", &model);
            admitted.auth_selection = Some(selection(true));
            let budget = accounts(&run, &tracker);
            run.start(&model, &budget, admitted).await;
            assert_eq!(*model.sent.lock().unwrap(), [StepId(1)]);
            assert!(budget.0.has_hold());

            let asks = tracker.asks();
            let [ask] = asks.as_slice() else {
                panic!("expected one new placement: {asks:?}")
            };
            let placement = ask["params"]["request_id"].as_str().unwrap();
            let mut holds = BTreeMap::from([(placement, HOLD)]);
            let log = run.records().await;
            let billing = billing_records(&log, RUN, &run.identity, &run.parts).unwrap();
            let evidence = attempt_evidence(&log, RUN);
            let facts = compute_attempt_facts(&billing, &RunId(RUN.into()), &evidence, "synthetic");
            assert_eq!(facts.orphan_step, None);
            let [attempt] = facts.attempts.as_slice() else {
                panic!("expected one provider bill")
            };
            assert_eq!(attempt.paid_credits, Some(broca_records::PaidCredits));
            assert!(attempt.usage_by_model.is_some());
            assert!(facts
                .segments
                .iter()
                .all(|segment| segment.usage_in_attempts));

            // The Tracker matches an attempt to a placement, and a repeated fact is not a new bill.
            let mut seen = BTreeSet::new();
            let mut closed = Vec::new();
            for attempt in [attempt, attempt] {
                if attempt.paid_credits.is_some() && seen.insert(&attempt.fact_id) {
                    let match_key = attempt.admission_id.as_deref().unwrap_or(&attempt.run_id.0);
                    closed.push(
                        holds
                            .remove(match_key)
                            .expect("bill names the placement it spent"),
                    );
                }
            }
            assert_eq!(closed, [HOLD]);
            assert!(holds.is_empty());
        })
        .await;
}
