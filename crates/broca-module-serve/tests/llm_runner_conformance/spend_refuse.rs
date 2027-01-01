use super::*;
use cortexkit_role_llm_runner_conformance::SpendLimitPoint;
use subc_client_rs::HandlerOutcome;

#[derive(Default)]
pub(super) struct Fixtures {
    sessions: HashMap<String, Fixture>,
    services: Vec<BudgetService>,
}

struct BudgetService(tokio::task::JoinHandle<()>);

impl Drop for BudgetService {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[derive(Debug)]
struct Fixture {
    point: SpendLimitPoint,
    limit: Value,
    routing_cards: Vec<Option<Value>>,
    budget_cards: Vec<Option<Value>>,
    cards_issued: usize,
    hold_open: bool,
}

pub(super) fn routing_answer(
    shared: &Shared,
    session: &str,
    request: &Value,
) -> Option<HandlerOutcome> {
    if request["method"] != "route.account_for" {
        return None;
    }
    let mut fixtures = shared.spend_refusals.lock().unwrap();
    let fixture = fixtures.sessions.get_mut(session)?;
    let card = request["params"].get("card").cloned();
    fixture.routing_cards.push(card.clone());
    if fixture.point != SpendLimitPoint::BeforeFirstStep {
        return None;
    }
    let mut detail = json!({"limit":fixture.limit});
    if card != Some(json!("never")) {
        fixture.cards_issued += 1;
        detail["card_id"] = json!("fixture-limit-card");
    }
    Some(HandlerOutcome::ErrorWithDetail {
        code: "spend_limit_reached".into(),
        message: "fixture spending limit".into(),
        detail,
    })
}

struct Budget {
    shared: std::sync::Weak<Shared>,
    session: String,
}

#[async_trait]
impl subc_client_rs::ModuleHandler for Budget {
    async fn handle(&self, _: subc_client_rs::RequestCtx, body: Vec<u8>) -> HandlerOutcome {
        use broca_protocol::spend_budget::{ReleaseReply, Verdict};

        let shared = self.shared.upgrade().unwrap();
        let request: Value = serde_json::from_slice(&body).unwrap();
        let model_ran = shared
            .raw_bodies
            .lock()
            .unwrap()
            .get(&self.session)
            .is_some_and(|requests| !requests.is_empty());
        let mut fixtures = shared.spend_refusals.lock().unwrap();
        let fixture = fixtures.sessions.get_mut(&self.session).unwrap();
        let result = match request["method"].as_str().unwrap() {
            "budget.release" => {
                fixture.hold_open = false;
                json!(ReleaseReply::new(true))
            }
            "budget.verdict" => {
                let card = request["params"].get("card").cloned();
                fixture.budget_cards.push(card.clone());
                let verdict = if model_ran {
                    let limit = serde_json::from_value(fixture.limit.clone()).unwrap();
                    if card == Some(json!("never")) {
                        Verdict::Refuse { limit }
                    } else {
                        fixture.cards_issued += 1;
                        Verdict::Pending {
                            limit,
                            card_id: "fixture-limit-card".into(),
                        }
                    }
                } else {
                    fixture.hold_open = true;
                    Verdict::allow_with_hold("fixture-admission-hold", 4_102_444_800_000)
                };
                json!(verdict)
            }
            _ => panic!("unexpected spending fixture method: {request}"),
        };
        HandlerOutcome::Response(serde_json::to_vec(&json!({"result":result})).unwrap())
    }
}

pub(super) async fn prepare(
    subject: &BrocaSubject,
    session: &str,
    point: SpendLimitPoint,
    limit: &Value,
) -> Result<bool, HarnessError> {
    subject
        .shared
        .spend_refusals
        .lock()
        .unwrap()
        .sessions
        .insert(
            session.into(),
            Fixture {
                point,
                limit: limit.clone(),
                routing_cards: Vec::new(),
                budget_cards: Vec::new(),
                cards_issued: 0,
                hold_open: false,
            },
        );
    if point == SpendLimitPoint::AfterToolResults {
        register_budget(subject, session).await?;
    }
    Ok(true)
}

async fn register_budget(subject: &BrocaSubject, session: &str) -> Result<(), HarnessError> {
    use broca_protocol::spend_budget as budget;
    use subc_protocol::manifest::{
        CapabilityDeclarations, Concurrency, ManagementOperation, ManagementOperationKind,
        ModuleManifest, ProviderRole,
    };

    let root = subject
        .shared
        .session_roots
        .lock()
        .unwrap()
        .get(session)
        .cloned()
        .ok_or_else(|| HarnessError::new(format!("no state root for session {session}")))?;
    let connection = root.parent().unwrap().join("runtime/subc-connection.json");
    let manifest = ModuleManifest::builder("conformance-spending", env!("CARGO_PKG_VERSION"))
        .capabilities(Some(CapabilityDeclarations {
            provides: [
                budget::CONTRACT,
                budget::BUDGET_UNPRICED_CAPABILITY,
                budget::BUDGET_UNPRICED_EXTEND_CAPABILITY,
                budget::LIMITS_KNOWN_CAPABILITY,
            ]
            .map(str::to_owned)
            .to_vec(),
            requires: vec![],
            must_never_reach: vec![],
        }))
        .provides(vec![ProviderRole::ManagementSurface {
            operations: ["budget.verdict", "budget.release"]
                .map(|name| ManagementOperation {
                    name: name.into(),
                    kind: ManagementOperationKind::Mutate,
                    description: None,
                })
                .to_vec(),
            config_schema: json!({}),
            observability: vec![],
            identity_scope: vec![],
            concurrency: Concurrency::ModuleManaged,
        }])
        .build();
    let (_, serve) = subc_client_rs::serve_with_handle(
        &connection,
        manifest,
        Budget {
            shared: Arc::downgrade(&subject.shared),
            session: session.into(),
        },
    )
    .await
    .map_err(|error| HarnessError::new(format!("registering the spending fixture: {error}")))?;
    subject
        .shared
        .spend_refusals
        .lock()
        .unwrap()
        .services
        .push(BudgetService(tokio::spawn(async move {
            let _ = serve.await;
        })));
    Ok(())
}

#[test]
fn opted_in_spending_limit_cases_pass_on_the_real_runner() {
    for (name, env) in [
        ("ck-subc", "SUBC_CORE_BIN"),
        ("fake-aft-stub", "FAKE_AFT_STUB_BIN"),
    ] {
        let binary = sibling_bin(name, env);
        if !binary.is_file() {
            assert!(
                !require_subc(),
                "required conformance fixture is missing: {binary:?}"
            );
            eprintln!("SKIP spending limit conformance: {binary:?} is missing");
            return;
        }
    }
    const STACK: usize = 8 * 1024 * 1024;
    std::thread::Builder::new()
        .stack_size(STACK)
        .spawn(|| {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(4)
                .thread_stack_size(STACK)
                .enable_all()
                .build()
                .unwrap()
                .block_on(check_cases());
        })
        .unwrap()
        .join()
        .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
}

async fn check_cases() {
    let scratch =
        broca_test_support::scratch_root().join(format!("spend-refuse-{}", std::process::id()));
    broca_test_support::remove_rig_dir(&scratch);
    let subject = BrocaSubject::new(&scratch).await;
    let work_dir = scratch.join("suite");
    std::fs::create_dir_all(&work_dir).unwrap();
    let options = SuiteOptions::new()
        .only(|name| name.starts_with("on_spend_limit_"))
        .with_progress(cortexkit_role_llm_runner_conformance::progress::stderr_lines());
    let report = Box::pin(run_suite_with(&subject, &work_dir, options))
        .await
        .unwrap();
    println!("{}", report.render());
    assert_eq!(report.cases.len(), 5);
    if report
        .cases
        .iter()
        .any(|case| case.outcome != CaseOutcome::Passed)
    {
        eprintln!(
            "Spending fixture observations: {:#?}",
            subject.shared.spend_refusals.lock().unwrap().sessions
        );
        eprintln!("{}", subject.failure_evidence().await);
        panic!("a spending limit conformance case did not pass");
    }
    {
        let fixtures = subject.shared.spend_refusals.lock().unwrap();
        assert_eq!(fixtures.sessions.len(), 3);
        for (session, fixture) in &fixtures.sessions {
            assert!(!fixture.routing_cards.is_empty(), "{session}");
            if session.starts_with("cf-on_spend_limit_absent_pauses-") {
                assert!(
                    fixture.routing_cards.iter().all(Option::is_none),
                    "{session}"
                );
                assert!(fixture.cards_issued > 0, "{session}");
            } else {
                assert!(
                    fixture
                        .routing_cards
                        .iter()
                        .all(|card| *card == Some(json!("never"))),
                    "{session}"
                );
                assert_eq!(fixture.cards_issued, 0, "{session}");
                assert!(!fixture.hold_open, "spending hold leaked for {session}");
            }
            if fixture.point == SpendLimitPoint::AfterToolResults {
                assert!(!fixture.budget_cards.is_empty(), "{session}");
                assert!(
                    fixture
                        .budget_cards
                        .iter()
                        .all(|card| *card == Some(json!("never"))),
                    "{session}"
                );
            }
        }
    }
    drop(subject);
    broca_test_support::remove_rig_dir(&scratch);
}
