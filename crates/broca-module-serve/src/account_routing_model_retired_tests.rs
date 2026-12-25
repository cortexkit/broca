//! The `model_retired` report: sent after the refused attempt's own report and before the run's
//! end, only for the model routing admitted the run for, only to a router that declares the
//! group and its prerequisite, on the bus and the direct call alike.

use super::*;
use broca_protocol::request::{AccountRoute, ModelHandle};
use broca_protocol::AttemptModelRetired;
use cortexkit_role_routing::capabilities::{OBSERVE_BACKOFF, OBSERVE_MODEL_RETIRED};

const RUN: &str = "run-retired";
const ROUTE_FACT_STREAM: &str = cortexkit_role_routing::capabilities::ROUTE_FACT_STREAM;

fn go(model: &str) -> ModelHandle {
    ModelHandle::new("opencode-go", model)
}

fn retirement(target: ModelHandle, replacement: Option<&str>) -> AttemptModelRetired {
    AttemptModelRetired {
        target,
        status: 410,
        provider_code: "ModelDeprecated",
        observed_at_ms: NOW as u64 - 7,
        replacement: replacement.map(str::to_owned),
    }
}

/// A 410 attempt, carrying `retired` when given.
fn refused(retired: Option<AttemptModelRetired>) -> ModelAttempt {
    attempt(
        Some(410),
        AttemptAccountObservation {
            model_retired: retired,
            ..Default::default()
        },
    )
}

/// A router that declares the retirement group and its prerequisite.
fn declaring(groups: &[&'static str]) -> Arc<FakeRouting> {
    Arc::new(FakeRouting {
        backoff: true,
        declared: Some(groups.to_vec()),
        ..FakeRouting::default()
    })
}

/// A bus that acknowledges every publish, recording each.
#[derive(Default)]
struct Bus(Mutex<Vec<Value>>);

#[async_trait::async_trait]
impl crate::route_facts::RouteFactPublisher for Bus {
    async fn publish_route_fact(
        &self,
        op: &str,
        params: &Value,
        _fact_id: &str,
    ) -> Result<(), String> {
        assert_eq!(op, ACCOUNT_OBSERVE_OP);
        self.0.lock().unwrap().push(params.clone());
        Ok(())
    }
}

/// One routed run's reports: admitted under `admission` for `target`, one attempt `refused`,
/// then an error end. Returns the reports routing got directly and those published on `bus`.
async fn run_reports(
    routing: &Arc<FakeRouting>,
    bus: Option<Arc<Bus>>,
    admission: &str,
    target: Option<AdmittedTarget>,
    attempt: ModelAttempt,
) -> (Vec<Value>, Vec<Value>) {
    let client = client(routing);
    if let Some(bus) = &bus {
        client.set_route_facts(bus.clone());
    }
    let reporter = RunReporter::start(
        Arc::new(client),
        admission.into(),
        RUN.into(),
        None,
        Arc::new(AtomicU64::new(10)),
        next_session_id(),
    );
    broca_core::AccountReporter::run_started(reporter.as_ref(), 1);
    if let Some(target) = target {
        reporter.admitted_target(target);
    }
    broca_core::AccountReporter::attempt_recorded(reporter.as_ref(), 2, &attempt);
    reporter.finish(3, RunFinishReason::Error);
    let published = || {
        bus.as_ref()
            .map_or_else(Vec::new, |bus| bus.0.lock().unwrap().clone())
    };
    broca_test_support::wait_until("the run's end report", || async {
        let ended = |reports: &[Value]| {
            reports
                .last()
                .is_some_and(|body| body["kind"] == "run_finished")
        };
        if ended(&routing.observed()) || ended(&published()) {
            Ok(())
        } else {
            Err(format!("direct: {:?}", routing.observed()))
        }
    })
    .await;
    let direct = routing.observed();
    let published = published();
    for report in direct.iter().chain(&published) {
        if report["kind"] == "model_retired" {
            assert_routing_parses_retirement(report);
        }
    }
    (direct, published)
}

fn assert_routing_parses_retirement(report: &Value) {
    cortexkit_role_routing::observe::parse_account_observe_request_serving(
        report,
        &[OBSERVE_BACKOFF, OBSERVE_MODEL_RETIRED],
    )
    .unwrap_or_else(|error| panic!("routing refused retirement {report}: {error:?}"));
}

fn kinds(reports: &[Value]) -> Vec<&str> {
    reports
        .iter()
        .map(|body| body["kind"].as_str().unwrap())
        .collect()
}

/// A router declaring the group gets the retirement after the refused attempt's report and
/// before the run's end, under its own event id, naming the admitted provider and model, the
/// code, status and receipt time, and the replacement when the provider gave a usable one. The
/// attempt and end reports are exactly those of the same run without the retirement.
#[tokio::test]
async fn a_declaring_router_gets_the_retirement_between_attempt_and_end() {
    for replacement in [Some("muse-ember-1.1"), None] {
        let routing = declaring(&[OBSERVE_MODEL_RETIRED]);
        let (reports, _) = run_reports(
            &routing,
            None,
            RUN,
            Some(AdmittedTarget::new(&go("muse-spark"), None)),
            refused(Some(retirement(go("muse-spark"), replacement))),
        )
        .await;
        assert_eq!(
            kinds(&reports),
            [
                "admission_started",
                "attempt",
                "model_retired",
                "run_finished"
            ]
        );
        let attempt_id = reports[1]["event_id"].as_str().unwrap();
        let mut expected = json!({
            "event_id": format!("{attempt_id}:model_retired"),
            "caller": {"runner": "broca"},
            "kind": "model_retired",
            "admission_id": RUN,
            "provider": "opencode-go",
            "model": "muse-spark",
            "provider_code": "ModelDeprecated",
            "status": 410,
            "observed_at_ms": NOW - 7,
        });
        if let Some(replacement) = replacement {
            expected["replacement"] = json!(replacement);
        }
        assert_eq!(reports[2], expected);
        assert_ne!(reports[2]["event_id"], reports[1]["event_id"]);
        assert_ne!(reports[2]["event_id"], reports[3]["event_id"]);

        let control = declaring(&[OBSERVE_MODEL_RETIRED]);
        let (without, _) = run_reports(
            &control,
            None,
            RUN,
            Some(AdmittedTarget::new(&go("muse-spark"), None)),
            refused(None),
        )
        .await;
        let same_ids = |mut body: Value| {
            body["event_id"] = json!("");
            body
        };
        assert_eq!(
            kinds(&without),
            ["admission_started", "attempt", "run_finished"]
        );
        assert_eq!(same_ids(reports[1].clone()), same_ids(without[1].clone()));
        assert_eq!(same_ids(reports[3].clone()), same_ids(without[2].clone()));
    }
}

/// A send that is decided again starts its run under a new admission id. That admission is the
/// run's own, and its retired model is reported under it like any other run's.
#[tokio::test]
async fn a_run_admitted_under_a_new_id_reports_its_retired_model() {
    let admission = NewAdmissionIds::default().renew(RUN);
    assert_ne!(admission, RUN);
    let routing = declaring(&[OBSERVE_MODEL_RETIRED]);
    let (reports, _) = run_reports(
        &routing,
        None,
        &admission,
        Some(AdmittedTarget::new(&go("muse-spark"), None)),
        refused(Some(retirement(go("muse-spark"), None))),
    )
    .await;
    assert_eq!(
        kinds(&reports),
        [
            "admission_started",
            "attempt",
            "model_retired",
            "run_finished"
        ]
    );
    assert_eq!(reports[2]["admission_id"], admission);
    assert_eq!(reports[2]["model"], "muse-spark");
}

/// An account route's names are the ones the admission asked routing under, so they are the
/// ones the retirement names: never the model handle's own, nor its wire id.
#[tokio::test]
async fn the_retirement_names_the_account_route_the_admission_used() {
    let route = AccountRoute::new("opencode-go-team", "muse-spark-pool");
    let candidates = Candidates {
        view_digest: String::new(),
        accounts: Vec::new(),
    };
    let asked = account_for_params(&AccountForRequest {
        account_route: Some(&route),
        decision_id: None,
        service_tier: None,
        pool: None,
        credential_id: None,
        provider: "opencode-go",
        model: "muse-spark",
        conversation_key: "key",
        admission_id: RUN,
        initial_input_bytes: 0,
        candidates: &candidates,
        hold_cap: AccountHoldCap::default(),
        head_turn: false,
        warm_credential: None,
    });
    let routing = declaring(&[OBSERVE_MODEL_RETIRED]);
    let (reports, _) = run_reports(
        &routing,
        None,
        RUN,
        Some(AdmittedTarget::new(&go("muse-spark"), Some(&route))),
        refused(Some(retirement(go("muse-spark"), None))),
    )
    .await;
    let retired = reports
        .iter()
        .find(|body| body["kind"] == "model_retired")
        .expect("reported");
    assert_eq!(retired["provider"], asked["provider"]);
    assert_eq!(retired["model"], asked["model"]);
    assert_eq!(
        (&retired["provider"], &retired["model"]),
        (&json!("opencode-go-team"), &json!("muse-spark-pool"))
    );
}

/// A retirement of any model but the one the admission was asked for, a run with no admitted
/// model named, and a run reporting under another run's admission send no retirement, while
/// the attempt and end reports go out as before.
#[tokio::test]
async fn a_retirement_outside_the_runs_own_admitted_model_is_not_reported() {
    let cases: [(&str, Option<AdmittedTarget>, ModelHandle); 6] = [
        // A fallback model of the same provider.
        (
            RUN,
            Some(AdmittedTarget::new(&go("muse-spark"), None)),
            go("muse-ember-1.1"),
        ),
        // The same model id under another provider.
        (
            RUN,
            Some(AdmittedTarget::new(
                &ModelHandle::new("openai", "muse-spark"),
                None,
            )),
            go("muse-spark"),
        ),
        // No admitted model: a static pick, or a choice this episode didn't make.
        (RUN, None, go("muse-spark")),
        // An earlier run's admission, reused when routing didn't answer.
        (
            "run-earlier",
            Some(AdmittedTarget::new(&go("muse-spark"), None)),
            go("muse-spark"),
        ),
        // The same, where the earlier run had a new admission id.
        (
            "run-earlier:0123456789abcdef",
            Some(AdmittedTarget::new(&go("muse-spark"), None)),
            go("muse-spark"),
        ),
        // The admitted model, but an account route names it: the handle still has to match.
        (
            RUN,
            Some(AdmittedTarget::new(
                &go("muse-spark-1.3-contributor"),
                Some(&AccountRoute::new("opencode-go", "muse-spark")),
            )),
            go("muse-spark"),
        ),
    ];
    for (admission, target, retired) in cases {
        let routing = declaring(&[OBSERVE_MODEL_RETIRED]);
        let (reports, _) = run_reports(
            &routing,
            None,
            admission,
            target.clone(),
            refused(Some(retirement(retired.clone(), Some("muse-ember-1.1")))),
        )
        .await;
        assert_eq!(
            kinds(&reports),
            ["admission_started", "attempt", "run_finished"],
            "{admission} {target:?} {retired:?}"
        );
    }
}

/// Without positive declarations of both `observe_backoff` and `observe_model_retired`, the
/// retirement reaches neither the bus nor the direct call, whichever routing reads; the
/// attempt and end reports still reach routing.
#[tokio::test]
async fn only_a_positive_declaration_of_both_groups_lets_the_retirement_out() {
    for stream in [false, true] {
        let with_stream = |mut groups: Vec<&'static str>| {
            if stream {
                groups.push(ROUTE_FACT_STREAM);
            }
            Some(groups)
        };
        let gates: [(bool, Option<Vec<&'static str>>); 5] = [
            (true, with_stream(vec![OBSERVE_MODEL_RETIRED])),
            (false, with_stream(vec![OBSERVE_MODEL_RETIRED])),
            (true, with_stream(vec![])),
            (true, with_stream(vec!["observe_model_retired_v2"])),
            (true, None),
        ];
        for (backoff, declared) in gates {
            let positive = backoff
                && declared
                    .as_ref()
                    .is_some_and(|groups| groups.contains(&OBSERVE_MODEL_RETIRED));
            let routing = Arc::new(FakeRouting {
                backoff,
                declared: declared.clone(),
                ..FakeRouting::default()
            });
            let bus = Arc::new(Bus::default());
            let (direct, published) = run_reports(
                &routing,
                Some(bus),
                RUN,
                Some(AdmittedTarget::new(&go("muse-spark"), None)),
                refused(Some(retirement(go("muse-spark"), Some("muse-ember-1.1")))),
            )
            .await;
            let label = format!("stream {stream}, backoff {backoff}, declared {declared:?}");
            let expected: &[&str] = if positive {
                &[
                    "admission_started",
                    "attempt",
                    "model_retired",
                    "run_finished",
                ]
            } else {
                &["admission_started", "attempt", "run_finished"]
            };
            // Every report is published; while routing reads the bus, the acknowledged publish
            // is the whole delivery.
            assert_eq!(kinds(&published), expected, "bus: {label}");
            if stream && declared.is_some() {
                assert!(direct.is_empty(), "direct: {label}");
            } else {
                assert_eq!(kinds(&direct), expected, "direct: {label}");
            }
        }
    }
}

/// The report path forwards a `model_retired` observation only to a router declaring both
/// `observe_backoff` and `observe_model_retired`.
#[tokio::test]
async fn a_model_retired_observation_needs_both_router_groups() {
    for (backoff, declared) in [(true, false), (false, true), (false, false), (true, true)] {
        let routing = Arc::new(FakeRouting {
            backoff,
            declared: Some(if declared {
                vec![OBSERVE_MODEL_RETIRED]
            } else {
                Vec::new()
            }),
            ..FakeRouting::default()
        });
        client(&routing)
            .observe(json!({"kind": "model_retired", "event_id": "s:2:model_retired", "admission_id": RUN}))
            .await;
        assert_eq!(
            routing.observed().len(),
            usize::from(backoff && declared),
            "backoff {backoff}, declared {declared}"
        );
    }
}

/// A routed fork reports a retirement under its own admission, with an event id unique to the
/// fork call's attempt, naming the provider and model its own admission asked for; an attempt
/// to any other model (a fallback route) or with no statement reports nothing.
#[test]
fn a_fork_retirement_is_keyed_by_the_forks_own_admission_and_attempt() {
    let route = AccountRoute::new("opencode-go-team", "muse-spark-pool");
    let mut attempt = refused(Some(retirement(go("muse-spark"), Some("muse-ember-1.1"))));
    attempt.attempt = 1;
    let body =
        fork_model_retired_body("fork:abc", &go("muse-spark"), Some(&route), &attempt).unwrap();
    assert_routing_parses_retirement(&body);
    assert_eq!(
        body,
        json!({
            "event_id": "fork:abc:1:model_retired",
            "caller": {"runner": "broca"},
            "kind": "model_retired",
            "admission_id": "fork:abc",
            "provider": "opencode-go-team",
            "model": "muse-spark-pool",
            "provider_code": "ModelDeprecated",
            "status": 410,
            "observed_at_ms": NOW - 7,
            "replacement": "muse-ember-1.1",
        })
    );
    assert_eq!(
        fork_model_retired_body("fork:abc", &go("muse-ember-1.1"), None, &attempt),
        None
    );
    assert_eq!(
        fork_model_retired_body("fork:abc", &go("muse-spark"), None, &refused(None)),
        None
    );
}

/// A router whose description never answers within the report budget gets no retirement.
#[tokio::test(start_paused = true)]
async fn a_router_whose_groups_cannot_be_read_in_time_gets_no_retirement() {
    struct Silent(Arc<FakeRouting>);

    #[async_trait::async_trait]
    impl RoutingTransport for Silent {
        async fn observe_backoff_supported(&self) -> Result<bool, String> {
            Ok(true)
        }
        async fn capability(&self, name: &str) -> crate::routing_capabilities::CapabilitySupport {
            if name == OBSERVE_MODEL_RETIRED {
                std::future::pending::<()>().await;
            }
            self.0.capability(name).await
        }
        async fn request(&self, body: Vec<u8>) -> RoutingReply {
            self.0.request(body).await
        }
    }

    let routing = declaring(&[OBSERVE_MODEL_RETIRED]);
    let client = RoutingClient::new(
        Arc::new(Silent(routing.clone())) as Arc<dyn RoutingTransport>,
        AccountSelectionConfig::default(),
    );
    let attempt = refused(Some(retirement(go("muse-spark"), None)));
    let body = model_retired_body(
        "session:2",
        RUN,
        &AdmittedTarget::new(&go("muse-spark"), None),
        &attempt,
    )
    .unwrap();
    assert_routing_parses_retirement(&body);
    client.observe(body).await;
    assert_eq!(routing.observed(), Vec::<Value>::new());
    assert_eq!(client.counters().get("observe_failed"), 1);
}

/// Which admission an episode's reports name the model of: a routing choice made now is for
/// the request's model and route; a resume that kept its admission is for the model and route
/// its run froze; anything else holds no admission asked for this request.
#[test]
fn the_admitted_target_follows_the_choice_that_asked_routing() {
    let model = go("muse-spark");
    let route = AccountRoute::new("opencode-go-team", "muse-spark-pool");
    let frozen_model = go("muse-spark-frozen");
    let frozen_route = AccountRoute::new("opencode-go-team", "frozen-pool");
    let frozen = Some((&frozen_model, Some(&frozen_route)));
    let decision = || AccountDecision {
        conversation_key: None,
        conversation_key_source: None,
        path: "routed".into(),
        admission_id: Some(RUN.into()),
        decision_id: None,
        routed_ref: None,
    };
    let routed = AccountChoice::Routed {
        account_id: "acct".into(),
        credential_id: "cred".into(),
        method: AuthMethod::ApiKey,
        decision: decision(),
        view_digest: "digest".into(),
        service_tier_chosen: None,
        budget_hold: None,
        limits: None,
    };
    let asked_now = Some(AdmittedTarget::new(&model, Some(&route)));
    let kept = Some(AdmittedTarget::new(&frozen_model, Some(&frozen_route)));
    for fresh in [true, false] {
        assert_eq!(
            admitted_target(&routed, fresh, &model, Some(&route), frozen),
            asked_now
        );
    }
    // A provider with no recognised retirement statement names no target, so its runs queue
    // nothing extra.
    let other = ModelHandle::new("anthropic", "claude-test");
    assert_eq!(admitted_target(&routed, true, &other, None, frozen), None);
    assert_eq!(
        admitted_target(
            &AccountChoice::NotApplicable,
            false,
            &model,
            None,
            Some((&other, None))
        ),
        None
    );
    assert_eq!(
        admitted_target(
            &AccountChoice::NotApplicable,
            false,
            &model,
            Some(&route),
            frozen
        ),
        kept
    );
    assert_eq!(
        admitted_target(&AccountChoice::NotApplicable, true, &model, None, frozen),
        None
    );
    assert_eq!(
        admitted_target(&AccountChoice::NotApplicable, false, &model, None, None),
        None
    );
    let reused = AccountChoice::Reused(
        Box::new(
            serde_json::from_value(json!({
                "credential_id": "cred",
                "account_decision": {"path": "routed", "admission_id": RUN},
            }))
            .unwrap(),
        ),
        AuthMethod::ApiKey,
    );
    for choice in [
        AccountChoice::Static(decision()),
        AccountChoice::AuthRequired(decision()),
        reused,
    ] {
        for fresh in [true, false] {
            assert_eq!(
                admitted_target(&choice, fresh, &model, None, frozen),
                None,
                "{choice:?}"
            );
        }
    }
}

/// The report bodies as routing receives them, for reading against the contract: a retirement
/// with and without a replacement, the attempt report beside it, and the run's end.
#[tokio::test]
#[ignore = "prints the synthetic report bytes for contract reading; asserts nothing new"]
async fn print_model_retired_report_examples() {
    for replacement in [Some("muse-ember-1.1"), None] {
        let routing = declaring(&[OBSERVE_MODEL_RETIRED]);
        run_reports(
            &routing,
            None,
            RUN,
            Some(AdmittedTarget::new(&go("muse-spark"), None)),
            refused(Some(retirement(go("muse-spark"), replacement))),
        )
        .await;
        for bytes in routing.request_bytes.lock().unwrap().iter() {
            println!("MODEL_RETIRED_EXAMPLE {}", String::from_utf8_lossy(bytes));
        }
    }
}
