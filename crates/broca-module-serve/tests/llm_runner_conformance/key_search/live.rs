use super::super::*;
use cortexkit_role_llm_runner_conformance::{ScriptedUsage, SpendingKeyProbe, SpendingKeyTrace};
use subc_client_rs::HandlerOutcome;

#[path = "live/capabilities.rs"]
mod capabilities;
#[path = "live/restart.rs"]
mod restart;
#[path = "live/side_question.rs"]
mod side_question;

const TRACKER: &str = "conformance-key-search-budget";
const A: &str = "key-a";
const B: &str = "key-b";
const C: &str = "key-c";
pub(in super::super) const START_CUT: &str = "key-search-start-cut";

pub(in super::super) fn is_fixture(session: &str) -> bool {
    session.starts_with("native-key-search-")
}

pub(in super::super) fn credentials() -> [Value; 3] {
    [A, B, C].map(|id| {
        json!({
            "id":id,"categories":["llm-provider"],"type":"apikey","serves":["openai"],
            "provider_ids":["openai"],"auth_method":"apikey","state":"active",
            "record_version":1,"operations":["read"],"charge_basis":"metered_api","charge_basis_source":"method",
        })
    })
}

pub(in super::super) struct Fixture {
    probe: SpendingKeyProbe,
    initial: Option<String>,
    events: Vec<Value>,
    holds: BTreeSet<String>,
    answer_card: bool,
    restarts: usize,
}

pub(in super::super) fn cuts_after_start(shared: &Shared, session: &str) -> bool {
    shared
        .key_search_fixtures
        .lock()
        .unwrap()
        .get(session)
        .is_some_and(|fixture| fixture.probe == SpendingKeyProbe::Restart)
}

impl Fixture {
    fn observed(&mut self, kind: &str, params: &Value) {
        let mut observed = params.clone();
        // The shared conformance test expects a literal admission ID. Alias only the ID that
        // arrived from the daemon; an unrelated ID must still fail the test.
        if let Some(initial) = &self.initial {
            if params["admission_id"] == *initial {
                observed["admission_id"] = json!("admission-a");
            }
            if params["other_key"]["admission_id"] == *initial {
                observed["other_key"]["admission_id"] = json!("admission-a");
            }
        }
        self.events.push(json!({"kind":kind,"params":observed}));
    }
}

pub(in super::super) fn reply(shared: &Shared, session: &str, request: &Value) -> Option<Value> {
    use cortexkit_role_routing::capabilities as caps;
    use SpendingKeyProbe::*;
    let mut fixtures = shared.key_search_fixtures.lock().unwrap();
    let fixture = fixtures.get_mut(session)?;
    let params = &request["params"];
    let answer = match request["method"].as_str()? {
        "role.describe" => {
            let mut description =
                cortexkit_role_routing::describe::RoleDescribe::new(vec![], false)
                    .with_capability(caps::ACCOUNT_FIRST_STEP)
                    .with_capability(caps::ACCOUNT_FOR_CARD)
                    .with_capability(caps::ACCOUNT_FOR_OTHER_KEY)
                    .with_capability(caps::ACCOUNT_RELEASE);
            description.ops.push("route.account_release".into());
            cortexkit_role_routing::describe::check_describe(&description)
                .expect("the Routing stand-in advertises a complete key-search declaration");
            json!({"result":description})
        }
        "route.account_for" => {
            let admission = params["admission_id"].as_str()?;
            let other = params["other_key"].is_object();
            if !other && fixture.initial.is_none() {
                fixture.initial = Some(admission.to_owned());
            }
            fixture.observed("account_for", params);
            if fixture.probe == SideQuestion && params["requested_account"].is_object() {
                // Routing owns the first reservation for a routed side question. Its refusal
                // must not turn into either a direct Tracker question or another admission.
                assert_eq!(params["requested_account"]["credential_id"], A);
                return Some(json!({"error":{"code":"spend_limit_reached",
                    "message":"fixture refused the pinned side question",
                    "detail":{"limit":limit("sign_in", A)}}}));
            }
            if other
                && (matches!(fixture.probe, Unanswered { budget: false })
                    || (fixture.probe == Restart && fixture.restarts == 0))
            {
                return Some(json!({"result":{"unreadable":true}}));
            }
            if other
                && matches!(
                    fixture.probe,
                    NoKey | OtherRefusal | Declined | Refuse { .. }
                )
            {
                let code = if fixture.probe != OtherRefusal {
                    "no_other_key"
                } else {
                    "no_route"
                };
                let mut answer =
                    json!({"error":{"code":code,"message":"fixture refused the search"}});
                if matches!(
                    fixture.probe,
                    Refuse {
                        exhausted: true,
                        ..
                    }
                ) {
                    answer["error"]["detail"] = json!({"keys_exhausted":true});
                }
                return Some(answer);
            }
            let key = if !other {
                A
            } else if params["other_key"]["limited_keys"]
                .as_array()
                .is_some_and(|ids| ids.contains(&json!(B)))
            {
                C
            } else {
                B
            };
            let hold = format!("hold-{}", &key[4..]);
            fixture.holds.insert(hold.clone());
            let mut answer = json!({"result":{
                "admission":{"id":admission,"state":"reserved"},
                "account":{"provider":"openai","credential_id":key,"account_id":key,"method":"apikey"},
                "reason":{"code":"cold_best","decision_id":"acd_fixture"},
                "budget_hold":{"owner":TRACKER,"hold_id":hold,"expires_at_ms":4_102_444_800_000_u64},
            }});
            if !other && params.get("request_input_tokens").is_some() {
                answer["result"]["budget_hold"]["first_step_nanos"] = json!(1_000_000_000);
            }
            answer
        }
        "route.account_observe" => {
            fixture.observed("account_observe", params);
            json!({"result":{"recorded":true}})
        }
        "route.account_release" => {
            fixture.observed("account_release", params);
            json!({"result":cortexkit_role_routing::account_release::AccountReleaseAnswer::new(params["admission_id"].as_str()?).with_released()})
        }
        _ => return None,
    };
    Some(answer)
}

fn limit(scope: &str, id: &str) -> Value {
    json!({"scope":scope,"id":id,"period":"day","limit_nanos":100,"spent_nanos":100,
        "resets_at_ms":4_102_444_800_000_u64,"reason":"limit_reached"})
}

struct Tracker {
    session: String,
    shared: Arc<Shared>,
}

#[async_trait]
impl subc_client_rs::ModuleHandler for Tracker {
    async fn handle(&self, _: subc_client_rs::RequestCtx, body: Vec<u8>) -> HandlerOutcome {
        use SpendingKeyProbe::*;
        let request: Value = serde_json::from_slice(&body).unwrap();
        let params = &request["params"];
        let model_ran = self
            .shared
            .raw_bodies
            .lock()
            .unwrap()
            .get(&self.session)
            .is_some_and(|models| !models.is_empty());
        let mut fixtures = self.shared.key_search_fixtures.lock().unwrap();
        let fixture = fixtures.get_mut(&self.session).unwrap();
        let answer = match request["method"].as_str().unwrap() {
            "budget.release" => {
                fixture.observed("budget_release", params);
                fixture.holds.remove(params["hold_id"].as_str().unwrap());
                json!({"released":true})
            }
            "budget.verdict" if !model_ran || params["est_cost_nanos"] == 0 => {
                json!({"decision":"allow","hold_id":"hold-a","hold_expires_at_ms":4_102_444_800_000_u64})
            }
            "budget.verdict" => {
                fixture.observed("budget_verdict", params);
                let key = params["credential_id"].as_str().unwrap();
                let cardless = params["card"] == "never";
                if key == A && cardless && fixture.probe == OpenCard {
                    json!({"decision":"refuse","limit":limit("project","fixture-project")})
                } else if key == A && cardless || key == B && fixture.probe == SpareRefused {
                    json!({"decision":"refuse","limit":limit("sign_in",key)})
                } else if key == B && matches!(fixture.probe, WiderLimit | WiderRefuse) {
                    json!({"decision":"refuse","limit":limit("project","fixture-project")})
                } else if key == B && matches!(fixture.probe, Unanswered { budget: true }) {
                    json!({"unreadable":true})
                } else if key == A {
                    if fixture.answer_card && fixture.probe == Declined {
                        let mut declined = limit("sign_in", key);
                        declined["reason"] = json!("declined");
                        fixture
                            .events
                            .push(json!({"kind":"budget_declined","limit":declined}));
                        return HandlerOutcome::Response(
                            serde_json::to_vec(&json!({"result":{
                                "decision":"refuse","limit":declined,
                            }}))
                            .unwrap(),
                        );
                    }
                    let card = json!({"kind":"card","credential_id":key});
                    if !fixture.events.contains(&card) {
                        fixture.events.push(card);
                    }
                    json!({"decision":"pending","limit":limit("sign_in",key),"card_id":"fixture-card"})
                } else {
                    json!({"decision":"allow","hold_id":params["hold_id"],"hold_expires_at_ms":4_102_444_800_000_u64})
                }
            }
            method => panic!("unexpected key search spending method: {method}"),
        };
        HandlerOutcome::Response(serde_json::to_vec(&json!({"result":answer})).unwrap())
    }
}

async fn tracker(
    subject: &BrocaSubject,
    session: &str,
) -> Result<tokio::task::JoinHandle<()>, HarnessError> {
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
        .ok_or_else(|| HarnessError::new("key search fixture has no daemon state"))?;
    let manifest = ModuleManifest::builder(TRACKER, env!("CARGO_PKG_VERSION"))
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
    let connection = root.parent().unwrap().join("runtime/subc-connection.json");
    let (_, task) = subc_client_rs::serve_with_handle(
        &connection,
        manifest,
        Tracker {
            session: session.into(),
            shared: subject.shared.clone(),
        },
    )
    .await
    .map_err(|error| HarnessError::new(format!("registering key search Tracker: {error}")))?;
    Ok(tokio::spawn(async move {
        let _ = task.await;
    }))
}

pub(in super::super) async fn trace(
    subject: &BrocaSubject,
    probe: SpendingKeyProbe,
    marker: &str,
) -> Result<Option<SpendingKeyTrace>, HarnessError> {
    use SpendingKeyProbe::*;
    if !subject.test_key_search
        || !subject.test_key_search_spend_checks
        || !matches!(
            probe,
            Switch
                | SpareRefused
                | WiderLimit
                | NoKey
                | OtherRefusal
                | Refuse { .. }
                | WiderRefuse
                | Unanswered { .. }
                | OpenCard
                | Declined
                | SideQuestion
                | Restart
        )
    {
        return Ok(None);
    }
    let fragment: String = marker
        .chars()
        .filter(|ch| ch.is_ascii_alphanumeric() || *ch == '-')
        .collect();
    let session = format!("native-key-search-{fragment}");
    let root = subject.project_root.parent().unwrap().join(&session);
    let tool = ScriptedToolCall {
        tool_call_id: "call-fixture-tool".into(),
        tool: SCRIPTED_TOOL.into(),
        arguments: json!({"search":session}),
        result: json!("finished-tool-result"),
        hold: false,
    };
    let turns = if probe == SideQuestion {
        vec![
            ScriptedTurn::new(vec![ScriptedPart::Text("parent answer".into())])
                .with_usage(ScriptedUsage::new(4, 0, 0, 2)),
        ]
    } else {
        vec![
            ScriptedTurn::new(vec![ScriptedPart::ToolCall(tool.clone())])
                .with_usage(ScriptedUsage::new(4, 0, 0, 2)),
            ScriptedTurn::new(vec![ScriptedPart::Text("continued".into())])
                .with_usage(ScriptedUsage::new(8, 0, 0, 2)),
        ]
    };
    subject.install_script(&session, Script { turns }).await?;
    subject.shared.key_search_fixtures.lock().unwrap().insert(
        session.clone(),
        Fixture {
            probe,
            initial: None,
            events: Vec::new(),
            holds: BTreeSet::new(),
            answer_card: false,
            restarts: 0,
        },
    );
    let live = subject.start_configured(&root, Some(&session)).await?;
    let live = Arc::new(live);
    subject
        .routed_instances
        .lock()
        .await
        .insert(session.clone(), Arc::downgrade(&live));
    let mut route = subject
        .session_route(&live, &session, &subject.owner_stamp())
        .await?;
    let budget = tracker(subject, &session).await?;
    if probe == SideQuestion {
        return side_question::drive(subject, &session, &route, budget)
            .await
            .map(Some);
    }
    let mut params = json!({
        "model":{"provider":"openai","model":format!("{PLAN_MODEL_PREFIX}{session}")},
        "auth":{"method":"apikey"}, "prompt":"Use the tool and continue.",
        "system":format!("{SESSION_MARKER}{session}"), "cache":{"key":session},
        "tools":[{"name":SCRIPTED_TOOL,"description":"Answers a tool call", "input_schema":{"type":"object"},"module": TOOL_MODULE}],
    });
    if matches!(probe, Refuse { .. } | WiderRefuse) {
        params["on_spend_limit"] = json!("refuse");
    }
    if probe == Restart {
        params["on_restart"] = json!("resume");
    }
    let pending = route
        .request("session.send", params)
        .await
        .map_err(|error| HarnessError::new(format!("sending the search fixture: {error:?}")))?;
    let Reply::Response(receipt) = pending else {
        budget.abort();
        return Err(HarnessError::new(format!(
            "key search send failed: {pending:?}"
        )));
    };
    let id = receipt
        .get("run_id")
        .cloned()
        .ok_or_else(|| HarnessError::new("key search receipt has no run id"))?;
    broca_test_support::wait_until("the key search reaches its result", || async {
        match route.request("run.status", json!({"run_id":id})).await {
            Ok(Reply::Response(result))
                if matches!(
                    result["state"].as_str(),
                    Some("paused" | "completed" | "error")
                ) =>
            {
                Ok(())
            }
            other => Err(format!("{other:?}")),
        }
    })
    .await;
    if probe == Restart {
        drop(route);
        route = restart::drive(subject, &live, &session).await?;
        broca_test_support::wait_until(
            "the recovered replacement sends its second step",
            || async {
                match route.request("run.status", json!({"run_id":id})).await {
                    Ok(Reply::Response(result)) if result["state"] == "completed" => Ok(()),
                    other => Err(format!("{other:?}")),
                }
            },
        )
        .await;
    }
    if probe == Declined {
        subject
            .shared
            .key_search_fixtures
            .lock()
            .unwrap()
            .get_mut(&session)
            .unwrap()
            .answer_card = true;
        broca_test_support::wait_until("the budget owner declines the open card", || async {
            match route.request("run.status", json!({"run_id":id})).await {
                Ok(Reply::Response(result)) if result["state"] == "error" => Ok(()),
                other => Err(format!("{other:?}")),
            }
        })
        .await;
    }
    if matches!(probe, Unanswered { .. } | OpenCard) {
        broca_test_support::wait_until(
            "the waiting run asks the relevant question again",
            || async {
                let fixtures = subject.shared.key_search_fixtures.lock().unwrap();
                let events = &fixtures[&session].events;
                let matching = events
                    .iter()
                    .filter(|event| match probe {
                        Unanswered { budget: false } => {
                            event["kind"] == "account_for"
                                && event["params"]["other_key"].is_object()
                        }
                        Unanswered { budget: true } => {
                            event["kind"] == "budget_verdict"
                                && event["params"]["credential_id"] == B
                        }
                        OpenCard => {
                            event["kind"] == "budget_verdict"
                                && event["params"].get("card").is_none()
                        }
                        _ => unreachable!(),
                    })
                    .count();
                if matching >= 2 {
                    Ok(())
                } else {
                    Err(format!("{events:?}"))
                }
            },
        )
        .await;
    }
    let outcome = if matches!(probe, Refuse { reader: true, .. }) {
        capabilities::run_result(&live, &session, &id).await?
    } else {
        match route
            .request("run.result", json!({"run_id":id}))
            .await
            .map_err(|error| HarnessError::new(format!("reading the search fixture: {error:?}")))?
        {
            Reply::Response(outcome) => outcome,
            other => {
                return Err(HarnessError::new(format!(
                    "key search result failed: {other:?}"
                )))
            }
        }
    };
    if matches!(probe, Switch | SpareRefused | Restart) && outcome["state"] != "completed" {
        return Err(HarnessError::new(format!(
            "the run did not continue after the new key was allowed: {outcome}"
        )));
    }
    let expected_open: BTreeSet<_> = match probe {
        WiderLimit | NoKey | OpenCard | Unanswered { budget: false } => ["hold-a"].as_slice(),
        Unanswered { budget: true } => ["hold-a", "hold-b"].as_slice(),
        _ => [].as_slice(),
    }
    .iter()
    .map(|hold| (*hold).to_owned())
    .collect();
    broca_test_support::wait_until("key search holds are settled", || async {
        let fixtures = subject.shared.key_search_fixtures.lock().unwrap();
        let observed = &fixtures[&session].holds;
        if observed == &expected_open {
            Ok(())
        } else {
            Err(format!(
                "holds still open: {observed:?}; run result: {outcome}; observed exchanges: {:?}",
                fixtures[&session].events
            ))
        }
    })
    .await;
    if matches!(probe, Unanswered { .. }) {
        unanswered_pause_stays_on_disk(subject, &live, &session).await;
    }
    let mut fixture = subject
        .shared
        .key_search_fixtures
        .lock()
        .unwrap()
        .remove(&session)
        .unwrap();
    if matches!(probe, Unanswered { .. }) {
        let attempts: Vec<_> = fixture
            .events
            .iter()
            .filter(|event| match probe {
                Unanswered { budget: false } => {
                    event["kind"] == "account_for" && event["params"]["other_key"].is_object()
                }
                Unanswered { budget: true } => {
                    event["kind"] == "budget_verdict" && event["params"]["credential_id"] == B
                }
                _ => unreachable!(),
            })
            .collect();
        assert_eq!(
            attempts.len(),
            2,
            "waiting probe's first retry: {:?}",
            fixture.events
        );
        assert_eq!(
            attempts[0], attempts[1],
            "an unanswered search changed its question"
        );
        assert!(fixture.events.iter().all(|e| e["kind"] != "card"));
    }
    let admissions = fixture
        .events
        .iter()
        .filter(|event| event["kind"] == "account_for");
    let first = admissions.clone().next().expect("an admission was sent");
    if probe == Restart {
        restart::check_exchanges(&fixture.events);
    }
    for event in admissions.filter(|event| event["params"]["other_key"].is_object()) {
        assert!(
            event["params"].get("service_tier").is_none(),
            "the fixture does not declare tier selection and Standard needs no explicit request"
        );
        assert_eq!(
            event["params"].get("decision_id"),
            first["params"].get("decision_id"),
            "a search must not substitute Routing's acd_fixture reason for the original decision"
        );
    }
    let bodies = subject
        .shared
        .bodies
        .lock()
        .unwrap()
        .get(&session)
        .cloned()
        .unwrap_or_default();
    let models = subject
        .shared
        .routed_http_requests
        .lock()
        .unwrap()
        .get(&session)
        .cloned()
        .unwrap_or_default();
    assert_eq!(models.len(), bodies.len());
    for (index, (model, body)) in models.into_iter().zip(bodies).enumerate() {
        fixture.events.push(json!({"kind":"model","credential_id":model.credential_id,"step":index + 1,"body":body}));
    }
    for _ in 0..subject.tool_invocations(&tool.arguments).await {
        fixture
            .events
            .push(json!({"kind":"tool","call_id":tool.tool_call_id}));
    }
    budget.abort();
    eprintln!(
        "{probe:?}: model={} Routing={} Tracker={} cards={} holds={:?} state={}",
        fixture
            .events
            .iter()
            .filter(|e| e["kind"] == "model")
            .count(),
        fixture
            .events
            .iter()
            .filter(|e| e["kind"] == "account_for")
            .count(),
        fixture
            .events
            .iter()
            .filter(|e| e["kind"] == "budget_verdict")
            .count(),
        fixture
            .events
            .iter()
            .filter(|e| e["kind"] == "card")
            .count(),
        fixture.holds,
        outcome["state"]
    );
    Ok(Some(SpendingKeyTrace::new(fixture.events, outcome)))
}

async fn unanswered_pause_stays_on_disk(subject: &BrocaSubject, live: &Live, session: &str) {
    use broca_session_store::record::Record;
    let records =
        stored_log::stored_records(&live.state_root, &subject.bind_identity(session)).await;
    let mut tail = records.iter().skip_while(|row| {
        !matches!(row,
        Record::Pause(pause) if pause.reason == broca_protocol::PauseReason::SpendCheck)
    });
    assert!(
        matches!(tail.next(), Some(Record::Pause(_))),
        "the unanswered search was not parked"
    );
    assert!(
        tail.all(|row| !matches!(
            row,
            Record::Pause(_) | Record::Resumed(_) | Record::StepStart(_) | Record::KeySearch(_)
        )),
        "the unanswered repeat changed the parked step's ledger: {records:?}"
    );
}

#[test]
fn key_search_opted_in_daemon_cases() {
    let report = run_daemon_cases("key-search-native", |name| {
        matches!(
            name,
            "spending_key_switch"
                | "spending_key_spare_refused"
                | "spending_key_wider_limit"
                | "spending_key_no_key"
                | "spending_key_other_refusal"
                | "spending_key_refuse"
                | "spending_key_open_card"
                | "spending_key_side_question"
                | "spending_key_unanswered"
        ) || (cfg!(feature = "test-clock") && name == "spend_declined_other_key")
    });
    let Some(report) = report else { return };
    println!("{}", report.render());
    assert_eq!(
        report.cases.len(),
        9 + usize::from(cfg!(feature = "test-clock"))
    );
    assert!(report.cases.iter().all(|case| if case.case == "spending_key_unanswered" {
        matches!(&case.outcome, CaseOutcome::Inapplicable { reason } if reason.contains("Unsettled"))
    } else {
        case.outcome == CaseOutcome::Passed
    }), "{}", report.render());
}

#[test]
#[ignore = "requires conformance kit 0.19.140, which counts idempotent start replays as one observation"]
fn key_search_opted_in_daemon_restart() {
    let Some(report) =
        run_daemon_cases("key-search-restart", |name| name == "spending_key_restart")
    else {
        return;
    };
    println!("{}", report.render());
    assert_eq!(report.cases.len(), 1);
    assert_eq!(
        report.cases[0].outcome,
        CaseOutcome::Passed,
        "{}",
        report.render()
    );
}

fn run_daemon_cases(
    directory: &'static str,
    select: impl Fn(&str) -> bool + Send + 'static,
) -> Option<cortexkit_role_llm_runner_conformance::SuiteReport> {
    if !session_class::rigs_present() {
        return None;
    }
    const STACK: usize = 8 * 1024 * 1024;
    std::thread::Builder::new()
        .stack_size(STACK)
        .spawn(move || {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(4)
                .thread_stack_size(STACK)
                .enable_all()
                .build()
                .unwrap()
                .block_on(async {
                    let scratch = session_class::scratch(directory);
                    let mut subject = BrocaSubject::new(&scratch).await;
                    subject.test_key_search = true;
                    subject.test_key_search_spend_checks = true;
                    #[cfg(feature = "test-clock")]
                    {
                        subject.test_spend_declined = true;
                    }
                    let work = scratch.join("suite");
                    std::fs::create_dir_all(&work).unwrap();
                    let options = SuiteOptions::new().only(select);
                    let report = Box::pin(run_suite_with(&subject, &work, options))
                        .await
                        .unwrap();
                    Some(report)
                })
        })
        .unwrap()
        .join()
        .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn key_search_hook_without_spend_checks_does_not_declare_the_group() {
    if !session_class::rigs_present() {
        return;
    }
    let scratch = session_class::scratch("key-search-without-spend-checks");
    let mut subject = BrocaSubject::new(&scratch).await;
    subject.test_key_search = true;
    let mut live = subject.start(&scratch.join("root")).await.unwrap();
    let route = subject.route(&live, &subject.owner_stamp()).await.unwrap();
    let Reply::Response(describe) = route.request("role.describe", json!({})).await.unwrap() else {
        panic!("the live runner must answer role.describe");
    };
    let capabilities = describe["capabilities"]
        .as_array()
        .expect("runner capabilities");
    assert!(!capabilities.contains(&json!("other_key_at_limit")));
    live.kill_all();
}
