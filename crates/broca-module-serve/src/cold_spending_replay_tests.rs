// A run that routing refused at a spending limit before its first model call, carried across a
// full restart: the first runtime closes on that refusal, and a second runtime opened over the
// same session log replays the saved scoped admission from its own spending timer.

use super::*;
use broca_protocol::SessionScope;
use broca_session_store::record::Record;
use serde_json::{json, Value};
use std::collections::VecDeque;

const SCOPE_REF: &str = "scope-spend-cold";
const SCOPE_EPOCH: u64 = 7;
const AGENT: &str = "example-cold-head";
const PROMPT: &str = "cold spending prompt";
const START_MS: u64 = 1_900_000_000_000;
const RENEWED_RESET_MS: u64 = 2_500;

fn set_clock(root: &std::path::Path, now: u64) {
    std::fs::write(root.join("test-clock"), json!({"now_ms":now}).to_string()).unwrap();
}

fn cold_scope() -> subc_protocol::scope::ScopeStamp {
    use subc_protocol::scope::{ScopeKind, ScopeStamp};
    ScopeStamp::new(
        subc_protocol::Principal::Reserved {
            module_id: "prefrontal".into(),
        },
        SCOPE_REF,
        SCOPE_EPOCH,
        ScopeKind::Head,
    )
    .with_attributes(serde_json::from_value(json!({"agent_id": AGENT})).unwrap())
    .with_owner_authorized(true)
}

/// One scripted `route.account_for` answer.
enum Answer {
    /// A spending refusal; the limit resets `reset_in_ms` after routing answers.
    Refuse {
        spent_nanos: u64,
        reset_in_ms: u64,
    },
    Approve,
}

/// A routing module that outlives both runtimes, as the real one outlives a broca restart. It
/// records every admission question with the scope it arrived under and when it arrived.
#[derive(Default)]
struct ColdRouter {
    asked: Mutex<Vec<(Option<SessionScope>, Value, u64)>>,
    answers: Mutex<VecDeque<Answer>>,
    /// The `resets_at_ms` of each refusal, in the order routing gave them.
    resets: Mutex<Vec<u64>>,
}

impl ColdRouter {
    fn asked(&self) -> Vec<(Option<SessionScope>, Value, u64)> {
        self.asked.lock().unwrap().clone()
    }
}

/// One runtime's transport to [`ColdRouter`]: unscoped until the session's scope selects it.
struct ColdRoute {
    router: Arc<ColdRouter>,
    clock: broca_core::Clock,
    scope: Option<SessionScope>,
}

#[async_trait::async_trait]
impl broca_module_serve::account_routing::RoutingTransport for ColdRoute {
    fn for_scope(
        &self,
        _: &Arc<broca_subc::SubcToolPlane>,
        _: &BindIdentity,
        scope: &SessionScope,
        _: bool,
    ) -> Option<Arc<dyn broca_module_serve::account_routing::RoutingTransport>> {
        Some(Arc::new(Self {
            router: self.router.clone(),
            clock: self.clock.clone(),
            scope: Some(scope.clone()),
        }))
    }

    async fn service_tier_supported(&self) -> Result<bool, String> {
        Ok(true)
    }

    async fn request(&self, body: Vec<u8>) -> broca_module_serve::account_routing::RoutingReply {
        let request: Value = serde_json::from_slice(&body).unwrap();
        if request["method"] != "route.account_for" {
            return Ok(Ok(br#"{"result":{}}"#.to_vec()));
        }
        let now = self.clock.now_ms();
        let params = request["params"].clone();
        self.router
            .asked
            .lock()
            .unwrap()
            .push((self.scope.clone(), params.clone(), now));
        // An unscripted question gets no reply; the test's call counts report it.
        let Some(answer) = self.router.answers.lock().unwrap().pop_front() else {
            return Err("routing was asked more often than scripted".into());
        };
        match answer {
            Answer::Refuse {
                spent_nanos,
                reset_in_ms,
            } => {
                let reset = now + reset_in_ms;
                self.router.resets.lock().unwrap().push(reset);
                Ok(Err(serde_json::to_vec(&json!({
                    "code": "spend_limit_reached", "message": "synthetic spending limit",
                    "detail": {"limit": {"scope": "overall", "period": "day", "limit_nanos": 10,
                        "spent_nanos": spent_nanos, "resets_at_ms": reset}, "card_id": "fixture-card"},
                }))
                .unwrap()))
            }
            Answer::Approve => Ok(Ok(serde_json::to_vec(&json!({"result": {
                "account": {"provider": OPENAI_ALIAS, "account_id": OPENAI_ALIAS_KEY,
                    "credential_id": OPENAI_ALIAS_KEY, "method": "apikey"},
                "service_tier_chosen": params["service_tier"],
                "limits": {"output_tokens": 64, "context_tokens": 150000, "source": {
                    "output_tokens": {"from": "rule"}, "context_tokens": {"from": "rule"}}},
                "admission": {"id": params["admission_id"], "state": "reserved"},
                "pin": {"admission_valid_until_ms": 1900000060000u64,
                    "affinity_expires_at_ms": 1900604800000u64, "generation": 1,
                    "id": "fixture-pin", "lease_valid_until_ms": 1900000120000u64, "mode": "admit"},
                "reason": {"code": "cold_scored", "decision_id": "approved-decision",
                    "policy_version": "2", "quota_age_band": "full"},
            }}))
            .unwrap())),
        }
    }
}

/// One broca runtime over `root`: its own executor, vault, budget owner connection, store and
/// scoped session route. Only the session log on disk, the routing module and the provider's
/// host carry over from one runtime to the next.
struct ColdRuntime {
    serve: TierServeRig,
    clock: broca_core::Clock,
    vault: CapturingVaultDaemon,
    budget: budget_request_samples::AdmissionBudget,
    export: Arc<broca_store::SqliteStore>,
}

impl ColdRuntime {
    async fn open(root: &std::path::Path, router: &Arc<ColdRouter>, provider_url: &str) -> Self {
        use broca_module_serve::account_routing::RoutingClient;
        let budget =
            budget_request_samples::AdmissionBudget::start_scoped(root, 1, vec![cold_scope()])
                .await;
        budget.listing.store(broca_subc::vault::ScopedList {
            credentials: vec![
                serde_json::from_value(openai_alias_row(OPENAI_ALIAS, &["openai"])).unwrap(),
            ],
            grants: 1,
            grant_tuples: vec![],
            view: "fixture".into(),
        });
        let vault = CapturingVaultDaemon::start(root).await;
        let retention = Arc::new(
            broca_module::retention::RetentionService::new(
                root,
                Arc::new(broca_core::FileLeaseStore::new(root.join("leases"))),
            )
            .unwrap(),
        );
        let clock = retention.clock.clone();
        let route = ColdRoute {
            router: router.clone(),
            clock: clock.clone(),
            scope: None,
        };
        let executor = executor_with_vault_addressing(
            root,
            &vault,
            Duration::from_secs(2),
            budget.listing.clone(),
            supervised_broca_identity(),
        )
        .await
        .with_routing(Arc::new(RoutingClient::new(
            Arc::new(route),
            Default::default(),
        )))
        .with_provider_overrides(
            broca_module_serve::provider_overrides::ProviderOverrides::parse(
                &json!({"providers": {"openai": {"base_url": provider_url}}}).to_string(),
            )
            .unwrap(),
        )
        .with_spend_budget(budget.client.clone())
        .with_clock(clock.clone());
        let export = Arc::new(broca_store::SqliteStore::open(root.join("run-index.db")).unwrap());
        let billing = broca_module::store_billing::StoreBilling {
            index: export.clone(),
        };
        // Startup allows restart admission once its dependency routes register, before any
        // stored session opens.
        let serve = TierServeRig::start_bound(
            root,
            None,
            executor,
            None,
            Some(billing),
            Some(cold_scope()),
            Some(retention),
        )
        .await;
        serve
            .registry
            .set_plan_admitter(Arc::new(HeadSelectionAdmitter));
        Self {
            serve,
            clock,
            vault,
            budget,
            export,
        }
    }

    /// Stops this runtime, keeping its session log for the next. Returns the budget owner, which
    /// the caller checks once the stopped runtime's connection to it has closed.
    async fn close(self) -> budget_request_samples::AdmissionBudget {
        self.serve.close().await;
        self.vault.assert_healthy();
        drop(self.vault);
        drop(self.export);
        self.budget
    }
}

fn count(records: &[Record], kind: fn(&Record) -> bool) -> usize {
    records.iter().filter(|record| kind(record)).count()
}

fn pauses(records: &[Record]) -> Vec<broca_session_store::record::Pause> {
    records
        .iter()
        .filter_map(|record| match record {
            Record::Pause(pause) => Some(pause.clone()),
            _ => None,
        })
        .collect()
}

/// A spending limit pauses the session's first run. After a restart, the timer repeats
/// the same account request under the session's original scope. A second refusal updates
/// the live amount and reset time without writing another pause. Only approval lets the
/// run make its one provider call.
#[tokio::test]
async fn a_cold_runtime_replays_a_saved_scoped_spending_admission() {
    if !run_catalog_drift_child(
        "cold_spending_replay::a_cold_runtime_replays_a_saved_scoped_spending_admission",
    ) {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("cold-spending-replay");
    let http = resume_http_fixture().await;
    let router = Arc::new(ColdRouter::default());
    // Both runtimes start at the same instant. No timer can overtake our status and log reads,
    // even on a machine that takes several seconds to reopen the session.
    set_clock(&root, START_MS);
    router.answers.lock().unwrap().extend([
        Answer::Refuse {
            spent_nanos: 9,
            reset_in_ms: 3_600_000,
        },
        Answer::Refuse {
            spent_nanos: 10,
            reset_in_ms: RENEWED_RESET_MS,
        },
        Answer::Approve,
    ]);

    // The first runtime: a fresh scoped send that routing refuses at the spending limit.
    let mut first = ColdRuntime::open(&root, &router, &http.url).await;
    assert_eq!(first.clock.now_ms(), START_MS);
    let model =
        json!({"provider": OPENAI_ALIAS, "model": "test-ultrafast", "service_tier": "ultrafast"});
    let send = first
        .serve
        .call(
            "session.send",
            json!({"send_id": "cold-spend", "prompt": PROMPT, "plan": selection_plan(Some(model)),
                "generation": {"max_output_tokens": 100}}),
        )
        .await;
    let run = tier_run(&send);
    let (_, paused) = first.serve.ended(&run).await;
    let paused = tier_reply(&paused);
    assert_eq!(paused["result"]["state"], "paused", "{paused}");
    let warm_records = first.serve.records().await;
    let first_verdicts = first.budget.verdicts();
    let first_budget = first.close().await;
    drop(first_budget);

    let asked = router.asked();
    assert_eq!(asked.len(), 1, "one admission question before the restart");
    assert!(
        http.requests.lock().unwrap().is_empty(),
        "no model call before approval"
    );
    assert_eq!(
        count(&warm_records, |r| matches!(r, Record::RunStart(_))),
        1
    );
    let [pause] = pauses(&warm_records)
        .try_into()
        .unwrap_or_else(|all: Vec<_>| panic!("one pause before the restart, found {}", all.len()));
    assert_eq!(pause.run_id, run);
    assert_eq!(pause.reason, broca_protocol::PauseReason::SpendLimit);
    let evidence = pause
        .spend_limit
        .as_deref()
        .expect("the pause keeps routing's evidence");
    assert_eq!(evidence.request_id, run);
    assert_eq!(evidence.detail.limit.spent_nanos, 9);
    let saved = pause
        .validated_routing_admission(false)
        .expect("the saved admission is valid")
        .expect("the refused admission is saved on its pause");
    assert_eq!(
        saved.params_json(),
        asked[0].1,
        "the pause saves routing's exact question"
    );
    assert!(
        first_verdicts.is_empty(),
        "a refused admission asks no budget: {first_verdicts:?}"
    );

    // The second runtime: nothing in memory survives, only the session log.
    let mut second = ColdRuntime::open(&root, &router, &http.url).await;
    let session = second.serve.session.clone();
    let (opened, failed) = second
        .serve
        .registry
        .open_registered_sessions(vec![session], 1)
        .await;
    assert!(failed.is_empty(), "{failed:?}");
    assert_eq!(opened, 1);

    // The reopened session's timer asks routing again at once; routing refuses again, with a
    // newer spend and reset, which only the live spending detail shows.
    let renewed =
        broca_test_support::wait_until("the reopened run shows the renewed refusal", || {
            let status = run_status(&second.serve, &run);
            async move {
                let status = status.await;
                if status["spend_limit"]["limit"]["spent_nanos"] == 10 {
                    Ok(status)
                } else {
                    Err(status.to_string())
                }
            }
        })
        .await;
    let renewed_reset = router.resets.lock().unwrap()[1];
    assert_eq!(renewed_reset, START_MS + RENEWED_RESET_MS);
    assert_eq!(renewed["state"], "paused", "{renewed}");
    assert_eq!(
        renewed["spend_limit"]["limit"]["resets_at_ms"], renewed_reset,
        "{renewed}"
    );
    let asked = router.asked();
    assert_eq!(
        asked.len(),
        2,
        "the reopened timer asked once and waits for the new reset"
    );
    assert!(
        http.requests.lock().unwrap().is_empty(),
        "a refusal sends nothing"
    );
    let refused_again = second.serve.records().await;
    assert_eq!(
        pauses(&refused_again),
        vec![pause.clone()],
        "a renewed refusal records no pause"
    );
    assert_eq!(
        count(&refused_again, |r| matches!(r, Record::RunStart(_))),
        1
    );
    assert_eq!(
        count(&refused_again, |r| matches!(r, Record::Resumed(_))),
        0
    );
    assert_eq!(
        count(&refused_again, |r| matches!(r, Record::StepStart(_))),
        0
    );

    // The rearmed timer asks again at the renewed reset; routing approves, and the run makes
    // its one provider call.
    set_clock(&root, renewed_reset);
    assert!(second.clock.refresh().unwrap());
    broca_test_support::wait_until("the approved run's provider call", || {
        std::future::ready(match http.requests.lock().unwrap().len() {
            0 => Err(format!("routing asked {} times", router.asked().len())),
            sent => Ok(sent),
        })
    })
    .await;
    let (_, done) = second.serve.ended(&run).await;
    let done = tier_reply(&done);
    assert_eq!(done["result"]["state"], "completed", "{done}");

    let asked = router.asked();
    assert_eq!(
        asked.len(),
        3,
        "one question per runtime open and timer wake"
    );
    assert!(
        asked[2].2 >= renewed_reset,
        "the rearmed timer waits for the renewed reset: asked at {}, reset {renewed_reset}",
        asked[2].2
    );
    let expected = SessionScope {
        owner: broca_protocol::BindPrincipal::Reserved {
            module_id: "prefrontal".into(),
        },
        scope_ref: SCOPE_REF.into(),
        scope_epoch: SCOPE_EPOCH,
        flow_id: None,
        sender: None,
        agent_id: None,
        run_id: None,
        agent_id_frozen: false,
    };
    for (index, (scope, params, _)) in asked.iter().enumerate() {
        assert_eq!(
            scope.as_ref(),
            Some(&expected),
            "question {index} keeps the run's scope"
        );
        assert_eq!(
            params, &asked[0].1,
            "question {index} repeats the saved question"
        );
    }
    assert_eq!(asked[0].1["admission_id"], run);
    assert_eq!(asked[0].1["service_tier"], "ultrafast");

    let (body, input_tokens) = {
        let requests = http.requests.lock().unwrap();
        assert_eq!(requests.len(), 1, "one provider call");
        let body: Value = serde_json::from_slice(&requests[0].body).unwrap();
        (body, requests[0].body.len() as u64 / 4)
    };
    assert_eq!(body["model"], "test-ultrafast");
    assert_eq!(body["service_tier"], "ultrafast");
    assert_eq!(
        body["max_completion_tokens"], 64,
        "the approval's output limit applies"
    );
    assert!(body.to_string().contains(PROMPT), "{body}");

    let records = second.serve.records().await;
    assert_eq!(count(&records, |r| matches!(r, Record::RunStart(_))), 1);
    assert_eq!(
        pauses(&records),
        [pause],
        "the one durable pause keeps its first evidence"
    );
    let first_step = records
        .iter()
        .position(|r| matches!(r, Record::StepStart(_)))
        .expect("the approved run took a step");
    let before = &records[..first_step];
    assert_eq!(count(before, |r| matches!(r, Record::Resumed(_))), 1);
    assert!(before.iter().any(|r| matches!(r, Record::AuthRefrozen(auth)
        if auth.run_id == run && auth.auth_selection["credential_id"] == OPENAI_ALIAS_KEY)));
    assert!(before
        .iter()
        .any(|r| matches!(r, Record::ConfigRefrozen(config)
        if config.run_id == run && config.context_limit == Some(150000)
            && config.render_config["max_output_tokens"] == 64)));
    assert_eq!(count(&records, |r| matches!(r, Record::StepStart(_))), 1);

    // The approved run opens its budget at zero, then extends it once at Ultrafast prices for
    // the bytes it sent and the approved output limit, charged to the scope's agent.
    let verdicts = second.budget.verdicts();
    let [opening, step] = verdicts.as_slice() else {
        panic!("one opening and one extension: {verdicts:?}")
    };
    assert_eq!(
        (opening.request_id.as_str(), opening.est_cost_nanos),
        (run.as_str(), 0)
    );
    assert_eq!(step.request_id, format!("{run}:step-1"));
    assert_eq!(step.est_cost_nanos, (input_tokens * 3 + 64 * 4) * 1_000);
    for verdict in [opening, step] {
        assert_eq!(verdict.agent_id.as_deref(), Some(AGENT));
        assert_eq!(verdict.credential_id.as_deref(), Some(OPENAI_ALIAS_KEY));
    }
    let budget = second.close().await;
    budget.finish().await;
    assert_eq!(router.asked().len(), 3, "no question after the run ended");
    assert_eq!(
        http.requests.lock().unwrap().len(),
        1,
        "no provider call after the run ended"
    );
    std::fs::remove_dir_all(root).unwrap();
}

/// The run's public status, as the registry reads it for `run.status`.
fn run_status(serve: &TierServeRig, run: &str) -> impl std::future::Future<Output = Value> {
    let registry = serve.registry.clone();
    let session = serve.session.clone();
    let run_id = RunId(run.to_owned());
    async move {
        let status = broca_module::ServeHandler::run_status(registry.as_ref(), &session, run_id)
            .await
            .unwrap();
        serde_json::to_value(status).unwrap()
    }
}

/// The catalog drops the run's frozen level while the run waits on its spending pause. The
/// person's approval then ends the run with that reason: nothing is sent, and it doesn't go on
/// waiting for a level that is gone.
#[tokio::test]
async fn an_approval_after_the_level_lost_its_price_ends_the_run_unsent() {
    if !run_catalog_drift_child(
        "cold_spending_replay::an_approval_after_the_level_lost_its_price_ends_the_run_unsent",
    ) {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("cold-spending-unpriced");
    let http = resume_http_fixture().await;
    let router = Arc::new(ColdRouter::default());
    set_clock(&root, START_MS);
    router.answers.lock().unwrap().extend([
        Answer::Refuse {
            spent_nanos: 9,
            reset_in_ms: 3_600_000,
        },
        Answer::Approve,
    ]);
    let mut first = ColdRuntime::open(&root, &router, &http.url).await;
    let model =
        json!({"provider": OPENAI_ALIAS, "model": "test-ultrafast", "service_tier": "ultrafast"});
    let send = first
        .serve
        .call(
            "session.send",
            json!({"send_id": "cold-spend", "prompt": PROMPT, "plan": selection_plan(Some(model)),
                "generation": {"max_output_tokens": 100}}),
        )
        .await;
    let run = tier_run(&send);
    let (_, paused) = first.serve.ended(&run).await;
    assert_eq!(tier_reply(&paused)["result"]["state"], "paused");
    drop(first.close().await);

    broca_catalog::install_global_catalog_cache(tier_catalog(false, |models| {
        let row = models["openai/test-ultrafast"].as_object_mut().unwrap();
        row.retain(|key, _| !key.ends_with(".mode.ultrafast"));
    }));
    let second = ColdRuntime::open(&root, &router, &http.url).await;
    let session = second.serve.session.clone();
    second
        .serve
        .registry
        .open_registered_sessions(vec![session], 1)
        .await;
    broca_test_support::wait_until("the approved run ends", || {
        let status = run_status(&second.serve, &run);
        async move {
            let status = status.await;
            if status["state"] == "error" {
                Ok(())
            } else {
                Err(status.to_string())
            }
        }
    })
    .await;
    assert_eq!(router.asked().len(), 2);
    assert!(http.requests.lock().unwrap().is_empty(), "nothing was sent");
    let records = second.serve.records().await;
    assert_eq!(count(&records, |r| matches!(r, Record::Attempt(_))), 0);
    let error = records
        .iter()
        .find_map(|record| match record {
            Record::RunEnd(end) => end.error.as_ref().map(|error| error.parse().clone()),
            _ => None,
        })
        .expect("the run's end names the refusal");
    assert_eq!(error["provider_code"], "service_tier_unavailable");
    assert_eq!(error["class"], "permanent");
    // Ending the run looks up its hold, with no amount, to release it.
    let verdicts = second.budget.verdicts();
    assert!(
        verdicts.iter().all(|asked| asked.est_cost_nanos == 0),
        "nothing was reserved for it: {verdicts:?}"
    );
    drop(second.close().await);
    std::fs::remove_dir_all(root).unwrap();
}
