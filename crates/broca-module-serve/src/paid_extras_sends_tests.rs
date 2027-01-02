use broca_protocol::spend_budget::{
    Period, Scope, SpendLimit, UnpricedVerdictRequest, Verdict, VerdictRequest,
};
use broca_session_loop::paid_extras::{CreditRequest, CHECK_IN_TEST};
use broca_session_loop::spend_limit::{BudgetOwner, BudgetReply, HoldRelease, Question};
use serde_json::{json, Value};

struct ExtraTracker {
    estimate: Option<u64>,
    full: bool,
    asked: Mutex<Vec<Value>>,
}

impl ExtraTracker {
    fn answer(&self, ask: Value) -> BudgetReply {
        self.asked.lock().unwrap().push(ask);
        BudgetReply::answer(if self.full {
            Verdict::Refuse {
                limit: SpendLimit::new(Scope::Overall, Period::Day, 2, 1, 2000),
            }
        } else {
            Verdict::allow_with_hold("side-hold", 2000)
        })
    }
}

#[async_trait::async_trait]
impl BudgetOwner for ExtraTracker {
    fn needs_check(&self, _: &broca_core::AuthSelection) -> bool {
        false
    }
    fn rates(&self, _: &str, _: &str) -> Option<broca_provider::spec::CostSchedule> {
        panic!("a credit request cannot use API pricing")
    }
    fn credit_price(&self, request: CreditRequest<'_>) -> Option<u64> {
        assert_eq!(request.provider, "anthropic");
        assert!(request.usage.output_tokens.is_some());
        self.estimate
    }
    async fn verdict(
        &self,
        _: &broca_protocol::BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
        request: VerdictRequest,
        _: Question,
        _: tokio::time::Instant,
    ) -> BudgetReply {
        self.answer(json!(request))
    }
    async fn unpriced_verdict(
        &self,
        _: &broca_protocol::BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
        request: UnpricedVerdictRequest,
        _: Question,
        _: tokio::time::Instant,
    ) -> Option<BudgetReply> {
        Some(self.answer(json!(request)))
    }
    async fn release(&self, _: HoldRelease<'_>) -> bool {
        true
    }
}

#[tokio::test]
async fn paid_extras_forks_check_their_own_choice_and_limit() {
    CHECK_IN_TEST
        .scope((), async {
            for marked in [false, true] {
                for estimate in [None, Some(93_000)] {
                    for full in [false, true] {
                        let mut reply: Value = serde_json::from_slice(
                            &fork_chosen("head-account", "apikey:anthropic", None)
                                .unwrap()
                                .unwrap(),
                        )
                        .unwrap();
                        if marked {
                            reply["result"]["paid_credits"] = json!(true);
                        }
                        let router = fork_routing(Ok(Ok(serde_json::to_vec(&reply).unwrap())));
                        let name = format!("budget-{marked}-{estimate:?}-{full}");
                        let (root, _vault, executor, server) =
                            fork_fixture(&name, router.clone()).await;
                        let tracker = Arc::new(ExtraTracker {
                            estimate,
                            full,
                            asked: Mutex::default(),
                        });
                        let executor = executor.with_spend_budget(tracker.clone());
                        let mut job = fork_job(&root, &server.url);
                        job.base
                            .config
                            .auth_selection
                            .as_mut()
                            .unwrap()
                            .account_decision
                            .as_mut()
                            .unwrap()
                            .paid_credits = (!marked).then_some(broca_records::PaidCredits);
                        let fork_run = job.run_id.clone();
                        let reservation = job.reservation.clone();
                        let answer = executor.fork_call(job).await;
                        assert_eq!(
                            server.requests.lock().unwrap().len(),
                            usize::from(!(marked && full))
                        );
                        assert_eq!(
                            matches!(answer, ForkCallOutcome::Answered { .. }),
                            !(marked && full),
                            "{answer:?}"
                        );
                        assert_eq!(reservation.get().is_some(), marked && !full);
                        let asked = tracker.asked.lock().unwrap();
                        assert_eq!(asked.len(), usize::from(marked));
                        if let Some(ask) = asked.first() {
                            assert_eq!(ask["request_id"], fork_run);
                            assert_eq!(ask["est_cost_nanos"].as_u64(), estimate);
                            assert_eq!(ask["card"], "never");
                            assert!(ask.get("hold_id").is_none());
                        }
                        assert_fork_release(&router, 1);
                    }
                }
            }
        })
        .await;
}

#[tokio::test]
async fn paid_extras_refreshes_reserve_the_recorded_choice_or_are_skipped() {
    CHECK_IN_TEST
        .scope((), async {
            let router = fork_routing(Err("the refresh must reuse the recorded choice".into()));
            let (root, _vault, executor, server) =
                fork_fixture("warm-credit", router.clone()).await;
            for marked in [false, true] {
                for estimate in [None, Some(93_000)] {
                    for full in [false, true] {
                        let mut job = fork_job(&root, &server.url);
                        job.base
                            .config
                            .auth_selection
                            .as_mut()
                            .unwrap()
                            .account_decision
                            .as_mut()
                            .unwrap()
                            .paid_credits = marked.then_some(broca_records::PaidCredits);
                        let warm = broca_module::WarmJob {
                            session: job.head,
                            scope: None,
                            prefix_tokens: Some(100),
                            config: job.base.config.clone(),
                            base: broca_module::executor::WarmBase::Recorded(job.base),
                            attempt_hook: None,
                        };
                        let resolution = executor
                            .auth_for_extra_request(&warm.config, None)
                            .await
                            .unwrap();
                        let tracker = Arc::new(ExtraTracker {
                            estimate,
                            full,
                            asked: Mutex::default(),
                        });
                        let owner: Arc<dyn BudgetOwner> = tracker.clone();
                        let answer = crate::executor::warm_budget::reserve(
                            Some(&owner),
                            &warm,
                            broca_catalog::live::WireFamilyId::AnthropicMessages,
                            &resolution,
                            1000,
                        )
                        .await;
                        match (marked, full, answer) {
                            (true, true, Err(broca_module::WarmError::Unsupported(reason))) => {
                                assert_eq!(reason, "spend_limit_reached")
                            }
                            (true, false, Ok(Some(_))) | (false, _, Ok(None)) => {}
                            _ => panic!(
                                "a refresh only gets a reservation for an allowed paid choice"
                            ),
                        }
                        let asked = tracker.asked.lock().unwrap();
                        assert_eq!(asked.len(), usize::from(marked));
                        if let Some(ask) = asked.first() {
                            assert!(ask["request_id"].as_str().unwrap().starts_with("warm-"));
                            assert_eq!(ask["est_cost_nanos"].as_u64(), estimate);
                            assert_eq!(ask["card"], "never");
                            assert!(ask.get("hold_id").is_none());
                        }
                    }
                }
            }
            assert!(router.requests.lock().unwrap().is_empty());
        })
        .await;
}
