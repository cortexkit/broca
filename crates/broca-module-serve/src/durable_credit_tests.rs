use broca_core::billing::PaidCredits;
use broca_core::system_one_fact::UsageExportSegment;
use broca_protocol::spend_budget::{Verdict, VerdictRequest};
use broca_module_serve::account_routing::{RoutingReply, RoutingTransport};
use broca_session_loop::spend_limit::{BudgetOwner, BudgetReply, HoldRelease, Question};
use broca_store::SqliteStore;
use std::fmt::Write as _;
use std::path::Path;
use std::sync::Mutex;

mod export {
    use super::*;
    include!("durable_credit_export_tests.rs");
}
mod provider {
    include!("durable_credit_provider_tests.rs");
}
mod transitions {
    use super::*;
    include!("durable_credit_transition_tests.rs");
}
mod forks {
    use super::*;
    include!("durable_credit_fork_tests.rs");
}
mod warm {
    use super::*;
    include!("durable_credit_warm_tests.rs");
}

const HELD_ADMISSION: &str =
    include_str!("../tests/samples/route-paid-credits-v1/01-admission.reply.json");

struct Admission {
    run: &'static str,
    fixture: &'static str,
    reply: &'static str,
    estimate: Option<PaidCredits>,
    hold: Option<&'static str>,
}

impl Admission {
    const fn held(run: &'static str, hold: &'static str) -> Self {
        Self {
            run,
            fixture: "01",
            reply: HELD_ADMISSION,
            estimate: Some(PaidCredits),
            hold: Some(hold),
        }
    }

    const fn plan(run: &'static str) -> Self {
        Self {
            run,
            fixture: "04",
            reply: PLAN_ADMISSION,
            estimate: None,
            hold: None,
        }
    }
}

const SAME_SIGN_IN: &[Admission] = &[
    Admission {
        run: "same-sign-in-plan",
        fixture: "04",
        reply: PLAN_ADMISSION,
        estimate: None,
        hold: None,
    },
    Admission {
        run: "same-sign-in-extra",
        fixture: "05",
        reply: include_str!("../tests/samples/route-paid-credits-v1/05-renewal-extra.reply.json"),
        estimate: Some(PaidCredits),
        hold: Some("recorder-extra-hold"),
    },
    Admission {
        run: "same-sign-in-back-on-plan",
        fixture: "07",
        reply: include_str!("../tests/samples/route-paid-credits-v1/07-renewal-plan.reply.json"),
        estimate: None,
        hold: None,
    },
];

const MARKED_NO_HOLD: &[Admission] = &[Admission {
    run: "marked-no-hold-run",
    fixture: "03",
    reply: PAID_ADMISSION,
    estimate: Some(PaidCredits),
    hold: None,
}];

struct Exchange {
    fixture: &'static str,
    question: Value,
    answer: Value,
}

struct RecorderRouting {
    pending: Mutex<VecDeque<RoutingStep>>,
    exchanges: Mutex<Vec<Exchange>>,
    reports: Mutex<Vec<Value>>,
}

enum RoutingStep {
    Admit(&'static Admission),
    Offer {
        run: &'static str,
        from: &'static str,
        to: &'static str,
        credential: &'static str,
        marked: bool,
    },
    Fork(&'static Admission),
}

#[async_trait::async_trait]
impl RoutingTransport for RecorderRouting {
    async fn capability(
        &self,
        name: &str,
    ) -> broca_module_serve::routing_capabilities::CapabilitySupport {
        use broca_module_serve::routing_capabilities::CapabilitySupport;
        match name {
            "account_continue" | "account_continue_resume" | "account_fork_of" => {
                CapabilitySupport::Declared
            }
            _ => CapabilitySupport::NotDeclared,
        }
    }

    async fn request(&self, body: Vec<u8>) -> RoutingReply {
        let question: Value = serde_json::from_slice(&body).unwrap();
        match question["method"].as_str().unwrap() {
            "route.account_for" => {
                let step = self
                    .pending
                    .lock()
                    .unwrap()
                    .pop_front()
                    .expect("scripted account question");
                let params = &question["params"];
                let id = params["admission_id"].as_str().unwrap();
                let (fixture, answer) = match step {
                    RoutingStep::Admit(admission) | RoutingStep::Fork(admission) => {
                        assert_eq!(params["mode"], "admit");
                        if matches!(step, RoutingStep::Fork(_)) {
                            assert_eq!(params["fork_of"]["admission_id"], admission.run);
                            assert_ne!(id, admission.run);
                        } else {
                            assert_eq!(id, admission.run);
                        }
                        let mut answer = credit_admission(admission.reply, id, A, CRED_A);
                        let result = answer["result"].as_object_mut().unwrap();
                        if admission.fixture.ends_with(" unmarked") {
                            result.remove("paid_credits");
                            result.remove("budget_hold");
                        }
                        if let Some(hold) = admission.hold {
                            assert!(result["budget_hold"]["hold_id"].is_string());
                            result.get_mut("budget_hold").unwrap()["hold_id"] = json!(hold);
                        }
                        (admission.fixture, answer)
                    }
                    RoutingStep::Offer {
                        run,
                        from,
                        to,
                        credential,
                        marked,
                    } => {
                        assert_eq!(params["mode"], "continue");
                        assert_eq!(params["run_id"], run);
                        assert_eq!(id, run);
                        assert_eq!(params["exhausted"]["account"], from);
                        let mut result = credit_offer(to, credential);
                        if !marked {
                            result.as_object_mut().unwrap().remove("paid_credits");
                        }
                        (
                            if marked { "08" } else { "08 unmarked" },
                            json!({"result": result}),
                        )
                    }
                };
                let bytes = serde_json::to_vec(&answer).unwrap();
                self.exchanges.lock().unwrap().push(Exchange {
                    fixture,
                    question,
                    answer,
                });
                Ok(Ok(bytes))
            }
            "route.account_observe" => {
                self.reports.lock().unwrap().push(question);
                Ok(Ok(br#"{"result":{}}"#.to_vec()))
            }
            "route.account_status" => {
                let params = &question["params"];
                assert_eq!(params["provider"], "openai");
                assert_eq!(params["account_id"], A);
                let mut fixture: Value = serde_json::from_str(include_str!(
                    "../tests/fixtures/route-account-status-v1/warm_ok.json"
                ))
                .unwrap();
                fixture["reply"]["result"]["provider"] = json!("openai");
                fixture["reply"]["result"]["account_id"] = json!(A);
                self.reports.lock().unwrap().push(question);
                Ok(Ok(serde_json::to_vec(&fixture["reply"]).unwrap()))
            }
            method => panic!("unexpected routing method {method}"),
        }
    }
}

/// The hold of a step that bought credit pays when routing placed none at the admission.
const STEP_HOLD: &str = "recorder-step-hold";

/// Keep the holds that are given back. A step that bought credit pays is asked about: the
/// answer extends routing's hold, or places one.
#[derive(Default)]
struct HoldReleases(Mutex<Vec<(String, String)>>);

#[async_trait::async_trait]
impl BudgetOwner for HoldReleases {
    fn needs_check(&self, _: &broca_core::AuthSelection) -> bool {
        false
    }

    fn rates(&self, _: &str, _: &str) -> Option<broca_provider::spec::CostSchedule> {
        None
    }

    async fn verdict(
        &self,
        _: &BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
        request: VerdictRequest,
        _: Question,
        _: tokio::time::Instant,
    ) -> BudgetReply {
        assert!(
            broca_session_loop::paid_extras::enabled(),
            "only a step that bought credit pays is asked about"
        );
        let hold = request.hold_id.as_deref().unwrap_or(STEP_HOLD);
        BudgetReply::answer(Verdict::allow_with_hold(hold, 60_000))
    }

    /// This owner knows no prices, so a cache refresh that bought credit pays is asked about
    /// without one.
    async fn unpriced_verdict(
        &self,
        _: &BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
        request: broca_protocol::spend_budget::UnpricedVerdictRequest,
        _: Question,
        _: tokio::time::Instant,
    ) -> Option<BudgetReply> {
        let hold = request.hold_id.as_deref().unwrap_or(STEP_HOLD);
        Some(BudgetReply::answer(Verdict::allow_with_hold(hold, 60_000)))
    }

    async fn release(&self, release: HoldRelease<'_>) -> bool {
        self.0
            .lock()
            .unwrap()
            .push((release.run_id.into(), release.hold_id.into()));
        true
    }
}

struct RecordedCase {
    id: &'static str,
    rows: Vec<export::Row>,
    trace: String,
    routing_pair: Option<[(&'static str, Value); 4]>,
}

struct Recorder {
    rig: SignedOutRig,
    routing: Arc<RecorderRouting>,
    releases: Arc<HoldReleases>,
    simulated_sends: Arc<std::sync::atomic::AtomicUsize>,
}

impl Recorder {
    async fn new(id: &str, steps: impl IntoIterator<Item = RoutingStep>) -> Self {
        let mut rig = SignedOutRig::new(id, false, None, vec![]).await;
        rig.status_a.store(200, Ordering::SeqCst);
        let releases = Arc::new(HoldReleases::default());
        let routing = Arc::new(RecorderRouting {
            pending: Mutex::new(steps.into_iter().collect()),
            exchanges: Mutex::default(),
            reports: Mutex::default(),
        });
        let executor = Arc::get_mut(&mut rig.executor).unwrap();
        executor.routing = Some(Arc::new(RoutingClient::new(
            routing.clone(),
            Default::default(),
        )));
        executor.spend_budget = Some(releases.clone());
        Self {
            rig,
            routing,
            releases,
            simulated_sends: Default::default(),
        }
    }

    fn call_counts(&self) -> (usize, usize, usize) {
        (
            self.routing.exchanges.lock().unwrap().len(),
            self.routing.reports.lock().unwrap().len(),
            self.rig.sent_bodies.lock().unwrap().len()
                + self.simulated_sends.load(Ordering::SeqCst),
        )
    }

    async fn wait_for_terminal_reports(&self, runs: &[&str]) {
        broca_test_support::wait_until("all recorder routing reports arrive", || async {
            let reports = self.routing.reports.lock().unwrap();
            let complete = runs.iter().all(|run| {
                reports.iter().any(|report| {
                    let params = &report["params"];
                    params["kind"] == "run_finished" && params["admission_id"] == *run
                })
            });
            complete
                .then_some(())
                .ok_or_else(|| format!("missing terminal report: {reports:?}"))
        })
        .await;
    }
}

#[derive(Clone, Copy)]
enum AdmissionCase {
    Live,
    Recover,
    Statement(bool),
}

async fn record_admissions(
    id: &'static str,
    admissions: &'static [Admission],
    case: AdmissionCase,
) -> RecordedCase {
    let mut recorder = Recorder::new(id, admissions.iter().map(RoutingStep::Admit)).await;
    let statement = if let AdmissionCase::Statement(value) = case {
        Arc::get_mut(&mut recorder.rig.executor)
            .unwrap()
            .admitted_test_provider
            .get_mut()
            .unwrap()
            .replace(Box::new(provider::Statement {
                value,
                sends: recorder.simulated_sends.clone(),
            }));
        Some(value)
    } else {
        None
    };
    let recover = matches!(case, AdmissionCase::Recover);
    let disk = export::DiskCase::new(&recorder.rig, id);
    let mut session = disk.create().await;
    let live = if recover {
        Default::default()
    } else {
        export::watch_live_attempts(&mut session, &disk.index_path, 1)
    };
    let index = Arc::new(SqliteStore::open(&disk.index_path).unwrap());
    let source = index.source_instance_id().to_owned();
    let closed = Arc::downgrade(&index);
    // Let recovery see a durable attempt that neither the step exporter nor run-end billing saw.
    let (commands, actor) = disk.actor(
        session,
        (!recover).then_some(export::StoreBilling { index }),
    );
    for admission in admissions {
        let sent = send_signed_out_named(&commands, false, admission.run).await;
        assert!(
            matches!(sent, broca_module::actor::SendOutcome::Active { .. }),
            "{sent:?}"
        );
        actor_idle(&commands).await;
    }
    let runs: Vec<_> = admissions.iter().map(|admission| admission.run).collect();
    recorder.wait_for_terminal_reports(&runs).await;
    if statement.is_some() {
        assert!(recorder.rig.sent.lock().unwrap().is_empty());
        assert_eq!(recorder.simulated_sends.load(Ordering::SeqCst), 1);
    } else {
        assert_eq!(
            *recorder.rig.sent.lock().unwrap(),
            vec![A; admissions.len()]
        );
    }
    let before_restart = recorder.call_counts();
    drop(commands);
    let session = actor.await.unwrap();
    if recover {
        assert_eq!(session.operations().billing_owed, runs);
        let records = session.records_from(0).await.unwrap();
        let attempts: Vec<_> = records
            .iter()
            .filter_map(|(_, record)| match record {
                Record::Attempt(attempt) => Some(attempt),
                _ => None,
            })
            .collect();
        let [attempt] = attempts.as_slice() else {
            panic!("expected one durable attempt before recovery")
        };
        assert_eq!(
            broca_records::PaidCreditDetails::from_billing(attempt.billing.as_ref()).paid_credits,
            Some(PaidCredits)
        );
        assert!(export::rows(&disk.index_path).is_empty());
    }
    drop(session);
    assert_eq!(
        live.lock().unwrap().len(),
        if recover { 0 } else { admissions.len() },
        "live attempt count in {id}: {:?}",
        export::rows(&disk.index_path),
    );
    let replay = if recover {
        export::Replay::Recovery
    } else {
        export::Replay::Ordinary
    };
    let (durable, records) = disk.replay(&source, &closed, &runs, &live, replay).await;
    for admission in admissions {
        assert_recorded_admission(&records, admission);
    }
    assert_eq!(
        recorder.call_counts(),
        before_restart,
        "reopen and both replays must not contact routing or the provider"
    );

    let expected_releases: Vec<_> = admissions
        .iter()
        .filter_map(|admission| {
            let asked = admission.estimate.is_some() && broca_session_loop::paid_extras::enabled();
            admission
                .hold
                .or(asked.then_some(STEP_HOLD))
                .map(|hold| (admission.run.to_owned(), hold.to_owned()))
        })
        .collect();
    assert_eq!(*recorder.releases.0.lock().unwrap(), expected_releases);
    assert!(recorder.routing.pending.lock().unwrap().is_empty());
    assert_eq!(
        recorder.routing.exchanges.lock().unwrap().len(),
        admissions.len()
    );
    assert_eq!(durable.len(), 2 * admissions.len());
    let mut trace = String::new();
    for (admission, exchange) in admissions
        .iter()
        .zip(recorder.routing.exchanges.lock().unwrap().iter())
    {
        assert_eq!(exchange.fixture, admission.fixture);
        let (attempt, summary) =
            check_attempt_and_summary(&durable, admission, &disk.bind, statement);
        write_trace(&mut trace, id, admission, exchange, attempt, summary);
    }
    RecordedCase {
        id,
        rows: durable,
        trace,
        routing_pair: None,
    }
}

fn assert_recorded_admission(records: &[(u64, Record)], admission: &Admission) {
    let mut starts = records.iter().filter_map(|(_, record)| match record {
        Record::RunStart(start) if start.run_id == admission.run => Some(start),
        _ => None,
    });
    let start = starts.next().expect("frozen run start");
    assert!(starts.next().is_none());
    let selection: broca_core::AuthSelection =
        serde_json::from_value(start.auth_selection.clone().unwrap()).unwrap();
    assert_eq!(selection.resolved_credential_id.as_deref(), Some(CRED_A));
    let decision = selection.account_decision.expect("routed decision");
    assert_eq!(decision.admission_id.as_deref(), Some(admission.run));
    assert_eq!(decision.paid_credits, admission.estimate);
    let reply: Value = serde_json::from_str(admission.reply).unwrap();
    assert_eq!(
        decision.decision_id.as_deref(),
        reply["result"]["reason"]["decision_id"].as_str()
    );
    assert!(records.iter().any(|(_, record)| matches!(record,
        Record::Billed(billed) if billed.run_id == admission.run
    )));
}

fn check_attempt_and_summary<'a>(
    rows: &'a [export::Row],
    admission: &Admission,
    bind: &BindIdentity,
    statement: Option<bool>,
) -> (&'a str, &'a str) {
    let rows: Vec<_> = rows.iter().filter(|row| row.run == admission.run).collect();
    let [first, second] = rows.as_slice() else {
        panic!("expected one attempt and one summary: {rows:?}")
    };
    // Terminal recovery can insert the summary before the attempt; keep SQLite's order in the
    // sample and identify the rows by their typed facts here.
    let (attempt_row, summary_row) = if matches!(first.fact(), UsageExportSegment::Attempt(_)) {
        (first, second)
    } else {
        (second, first)
    };
    let UsageExportSegment::Attempt(attempt) = attempt_row.fact() else {
        panic!("expected an attempt: {attempt_row:?}")
    };
    let UsageExportSegment::Session(summary) = summary_row.fact() else {
        panic!("expected terminal summary: {summary_row:?}")
    };
    assert_eq!(attempt.run_id.0, admission.run);
    assert_eq!(summary.run_id.0, admission.run);
    assert_eq!(&attempt.session, bind);
    assert_eq!(&summary.session, bind);
    assert_eq!(attempt.fact_id, attempt_row.id);
    assert_eq!(summary.fact_id, summary_row.id);
    assert_eq!(
        attempt.admission_id, None,
        "no second admission id beside the run id"
    );
    assert_eq!(summary.admission_id, None);
    assert_eq!(attempt.outcome, "complete");
    assert_credits(attempt_row, admission.estimate, statement);
    assert_eq!(
        summary.terminal_reason,
        Some(broca_protocol::RunFinishReason::Completed)
    );
    assert!(!summary.warm);
    assert!(
        summary.usage_in_attempts,
        "only the attempt's usage is counted"
    );
    assert_credits(summary_row, None, None);
    let [share] = attempt.usage_by_model.as_deref().expect("measured attempt") else {
        panic!("one model counted for the request: {attempt:?}");
    };
    assert_eq!(share.usage.input_tokens, Some(1));
    assert_eq!(share.usage, summary.usage);
    assert_eq!(share.segment_fact_id, summary.fact_id);
    for row in [attempt_row, summary_row] {
        assert!(!row.json.contains("\"hold_id\""));
        assert!(!row.json.contains("\"budget_hold\""));
        if let Some(hold) = admission.hold {
            assert!(!row.json.contains(hold));
        }
    }
    (&attempt_row.id, &summary_row.id)
}

#[track_caller]
fn assert_credits(row: &export::Row, estimate: Option<PaidCredits>, statement: Option<bool>) {
    let value: Value = serde_json::from_str(&row.json).unwrap();
    assert_eq!(
        value.get("paid_credits"),
        estimate.map(|_| json!(true)).as_ref(),
        "fact {}",
        row.id
    );
    assert_eq!(
        value.get("provider_paid_credits"),
        statement.map(|paid| json!(paid)).as_ref(),
        "fact {}",
        row.id
    );
}

fn write_trace(
    trace: &mut String,
    case: &str,
    admission: &Admission,
    exchange: &Exchange,
    attempt: &str,
    summary: &str,
) {
    let question = &exchange.question["params"];
    let answer = &exchange.answer["result"];
    assert_eq!(question["admission_id"], answer["admission"]["id"]);
    assert_eq!(answer["admission"]["state"], "reserved");
    assert_eq!(answer["account"]["account_id"], A);
    assert_eq!(answer["account"]["credential_id"], CRED_A);
    assert_eq!(
        answer.get("paid_credits"),
        admission.estimate.map(|_| json!(true)).as_ref()
    );
    match admission.hold {
        Some(hold) => assert_eq!(answer["budget_hold"]["hold_id"], hold),
        None => assert!(answer.get("budget_hold").is_none()),
    }
    let fixture = exchange.fixture;
    let mode = question["mode"].as_str().unwrap();
    let id = answer["admission"]["id"].as_str().unwrap();
    let decision = answer["reason"]["decision_id"].as_str().unwrap();
    let hold = admission.hold.unwrap_or("—");
    let estimate = estimate_label(admission.estimate);
    writeln!(trace, "| `{case}` | `{mode}` | {fixture} | `{id}` | `{decision}` | `{hold}` | {estimate} | `{attempt}` | `{summary}` |").unwrap();
}

fn estimate_label(estimate: Option<PaidCredits>) -> &'static str {
    if estimate.is_some() {
        "true"
    } else {
        "absent"
    }
}

#[tokio::test]
async fn record_durable_credit_samples() {
    const RECOVER: &[Admission] = &[Admission::held("recover-run", "recover-hold")];
    const ESTIMATE: &[Admission] = &[Admission::held("estimate-run", "estimate-hold")];
    const PROVIDER: &[Admission] = &[Admission::plan("provider-run")];
    let cases = [
        record_admissions("same-sign-in", SAME_SIGN_IN, AdmissionCase::Live).await,
        record_admissions("marked-no-hold", MARKED_NO_HOLD, AdmissionCase::Live).await,
        record_admissions("recover-before-billing", RECOVER, AdmissionCase::Recover).await,
        record_admissions("estimate-only", ESTIMATE, AdmissionCase::Statement(false)).await,
        record_admissions("provider-only", PROVIDER, AdmissionCase::Statement(true)).await,
        transitions::offer_and_back().await,
        transitions::resend_and_stop().await,
        forks::record_fork(forks::Case::PaidFork).await,
        forks::record_fork(forks::Case::UnpaidFork).await,
        forks::record_fork(forks::Case::BothPaid).await,
        warm::idle_refresh().await,
    ];
    let Some(directory) = std::env::var_os("BROCA_DURABLE_CREDIT_SAMPLES") else {
        return;
    };
    let directory = PathBuf::from(directory);
    assert!(
        directory.is_dir(),
        "sample output must be an existing directory: {directory:?}"
    );
    let mut table = String::from(
        "# Durable credit samples\n\n\
         Synthetic sign-ins `chatgpt-a` (`chatgpt:openai`) and `chatgpt-b` (`chatgpt:openai:second`).\n\
         A measured attempt counts usage once and names its uncharged summary (`usage_in_attempts`).\n\
         The cut, resend and stopped send reported no usage; the refresh and side questions each count in one segment.\n\n\
         `estimate-only` and `provider-only` substitute one scripted provider send after real admission:\n\
         they report `provider_paid_credits: false` and `provider_paid_credits: true`, respectively.\n\
         No other send reports a provider statement. `recover-before-billing` starts with billing detached\n\
         and reopens the durable attempt with billing attached. `idle-refresh` freezes the real readmission's\n\
         selection without a model send, then advances the real idle scheduler's test clock.\n\n\
         These samples verify record keeping, not spending-limit checks or prices.\n\n\
         | Case | Routing question | Reply fixture | Run / admission | Routing decision | Budget hold | Estimate | Attempt or segment fact | Summary or relationship |\n\
         |---|---|---|---|---|---|---|---|---|\n",
    );
    for case in cases {
        if let Some(pair) = case.routing_pair {
            for (file, value) in pair {
                std::fs::write(directory.join(file), format!("{value}\n")).unwrap();
            }
        }
        let mut jsonl = String::new();
        for row in case.rows {
            writeln!(jsonl, "{}", row.json).unwrap();
        }
        std::fs::write(directory.join(format!("{}.jsonl", case.id)), jsonl).unwrap();
        table.push_str(&case.trace);
    }
    std::fs::write(directory.join("cases.md"), table).unwrap();
}
