use super::*;
use broca_session_store::record::Placement;
use cortexkit_role_llm_runner_conformance::{
    CardWithdrawalBudgetPeer, ANSWER_CHECK_AFTER_END, ANSWER_CHECK_AFTER_FAILURE,
    ANSWER_CHECK_AFTER_REMINDER,
};

pub(super) const CUTS: [&str; 3] = [
    ANSWER_CHECK_AFTER_END,
    ANSWER_CHECK_AFTER_REMINDER,
    ANSWER_CHECK_AFTER_FAILURE,
];

fn control(root: &Path) -> PathBuf {
    root.join("answer-check-fixtures")
}

pub(super) fn configure(root: &Path, config: &mut Value) -> Result<(), HarnessError> {
    let control = control(root);
    std::fs::create_dir_all(&control).map_err(fixture_io)?;
    config["modules"]["broca"]["env"]["BROCA_TEST_ANSWER_CHECK_CUTS"] = json!(control);
    Ok(())
}

fn fixture_io(error: std::io::Error) -> HarnessError {
    HarnessError::new(format!("answer check fixture control: {error}"))
}

pub(super) fn declare_points(mut points: Vec<PointDeclaration>) -> Vec<PointDeclaration> {
    points.extend(CUTS.map(|point| PointDeclaration {
        point: KillPoint::new(point),
        mechanisms: vec![KillMechanism::ProcessSignal],
        note: "Hold the run loop at the synced boundary, read the log from disk, then kill the real process.".into(),
    }));
    points
}

impl BrocaSubject {
    pub(super) fn arm_answer_check_denial(
        &self,
        session: &str,
        arguments: &Value,
    ) -> Result<bool, HarnessError> {
        let root = self
            .shared
            .session_roots
            .lock()
            .unwrap()
            .get(session)
            .cloned()
            .ok_or_else(|| HarnessError::new(format!("no state root for session {session}")))?;
        std::fs::write(control(&root).join("deny-tool.json"), arguments.to_string())
            .map_err(fixture_io)?;
        Ok(true)
    }

    pub(super) async fn kill_answer_check(
        &self,
        mut live: Live,
        point: &KillPoint,
        trigger: Trigger<'_>,
    ) -> Result<KillReport, HarnessError> {
        let session_prefix = format!("cf-{}-", point.as_str());
        let session = self
            .shared
            .session_roots
            .lock()
            .unwrap()
            .iter()
            .find_map(|(session, root)| {
                (root == &live.state_root && session.starts_with(&session_prefix))
                    .then(|| session.clone())
            })
            .ok_or_else(|| HarnessError::new("no bound session for the answer check cut"))?;
        let arm = control(&live.state_root).join(point.as_str());
        std::fs::write(&arm, []).map_err(fixture_io)?;
        trigger.await;
        let reached = arm.with_extension("reached");
        while !reached.is_file() {
            sleep(Duration::from_millis(10)).await;
        }
        let records = self.records(&live, &session).await;
        let result = check_boundary(point.as_str(), &records);
        let killed = live.kill_all();
        self.shared.release_killed(&live.state_root);
        result?;
        if !killed {
            return Err(HarnessError::new("no ck-broca process was found to kill"));
        }
        Ok(KillReport {
            point: point.clone(),
            mechanism: KillMechanism::ProcessSignal,
        })
    }
}

const UNDECLARED_CASE: &str = "answer_check_undeclared_plan_refused";
const UNDECLARED_REASON: &str =
    "the subject declares every one of answer_check, so none is left to refuse";

#[test]
fn answer_check_cases_pass() {
    run_cases(false);
}

#[test]
#[ignore = "the spending-decline fixture does not yet complete a declined card on the real service"]
fn spend_declined_cases_pass() {
    run_cases(true);
}

fn run_cases(spend_declined: bool) {
    let suite = if spend_declined {
        "spending decline"
    } else {
        "answer check"
    };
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
            eprintln!("SKIP {suite} conformance: {binary:?} is missing");
            return;
        }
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
                .block_on(run_selected_cases(spend_declined));
        })
        .unwrap()
        .join()
        .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
}

async fn run_selected_cases(spend_declined: bool) {
    const DECLINED_CASES: [&str; 4] = [
        "spend_declined_first_step",
        "spend_declined_mid_run",
        "spend_declined_next_send",
        "spend_declined_receipt",
    ];
    let scratch = broca_test_support::scratch_root().join(format!(
        "answer-check-{}-{spend_declined}",
        std::process::id()
    ));
    broca_test_support::remove_rig_dir(&scratch);
    let mut subject = BrocaSubject::new(&scratch).await;
    subject.test_spend_declined = spend_declined;
    attach_notice_bus(&mut subject, &scratch).await;
    let work_dir = scratch.join("suite");
    std::fs::create_dir_all(&work_dir).unwrap();
    let shared = subject.shared.clone();
    let mut progress = cortexkit_role_llm_runner_conformance::progress::stderr_lines();
    let options = SuiteOptions::new()
        .only(move |name| {
            if spend_declined {
                DECLINED_CASES.contains(&name)
            } else {
                name.starts_with("answer_check_")
            }
        })
        .with_progress(move |event| {
            shared.case_evidence.lock().unwrap().progress(event);
            progress(event);
        });
    let report = Box::pin(run_suite_with(&subject, &work_dir, options))
        .await
        .expect("the focused suite set up");
    println!("{}", report.render());
    let outcomes = if spend_declined {
        DECLINED_CASES.iter().try_for_each(|name| {
            match report.cases.iter().find(|case| case.case == *name) {
                Some(case) if case.outcome == CaseOutcome::Passed => Ok(()),
                Some(case) => Err(format!("{name}: {:?}", case.outcome)),
                None => Err(format!("the suite has no case {name}")),
            }
        })
    } else {
        check_cases(&report.cases, false)
    };
    if let Err(error) = outcomes {
        eprintln!("{}", subject.failure_evidence().await);
        panic!("{error}");
    }
    drop(subject);
    broca_test_support::remove_rig_dir(&scratch);
}

pub(super) fn check_cases(
    cases: &[cortexkit_role_llm_runner_conformance::CaseReport],
    no_crash_kills: bool,
) -> Result<(), String> {
    let answer_cases = cases
        .iter()
        .filter(|case| case.case.starts_with("answer_check_"));
    let mut mismatches = Vec::new();
    if answer_cases.clone().count() != 19 {
        mismatches.push("expected 18 answer check cases and one undeclared-plan case".into());
    }
    for spec in cortexkit_role_llm_runner_conformance::CASES
        .iter()
        .filter(|spec| spec.name.starts_with("answer_check_"))
    {
        let Some(case) = answer_cases.clone().find(|case| case.case == spec.name) else {
            mismatches.push(format!("the suite has no case {}", spec.name));
            continue;
        };
        let expected = if case.case == UNDECLARED_CASE {
            matches!(&case.outcome, CaseOutcome::Inapplicable { reason } if reason == UNDECLARED_REASON)
        } else {
            case.outcome == CaseOutcome::Passed || disabled_kill_case(case, no_crash_kills)
        };
        if !expected {
            mismatches.push(format!("{}: {:?}", case.case, case.outcome));
        }
    }
    if mismatches.is_empty() {
        Ok(())
    } else {
        Err(mismatches.join("\n"))
    }
}

fn check_boundary(point: &str, records: &[Record]) -> Result<(), HarnessError> {
    use Record as R;

    let mut starts = Vec::new();
    let mut ends = Vec::new();
    let mut replies = Vec::new();
    let mut attempts = Vec::new();
    let mut reminders = Vec::new();
    let mut run_starts = Vec::new();
    for (index, record) in records.iter().enumerate() {
        match record {
            R::RunStart(start) => run_starts.push(&start.run_id),
            R::RunEnd(_) | R::Pause(_) | R::ToolIntent(_) | R::ToolOutcome(_) => {
                return Err(HarnessError::new(format!(
                    "{point} passed the expected durable boundary: {record:?}"
                )));
            }
            R::StepStart(start) => starts.push((index, start)),
            R::StepEnd(end) => ends.push((index, end)),
            R::Assistant(reply) => replies.push(reply),
            R::Attempt(attempt) if attempt.is_cut() && attempt.step_id == 2 => {
                attempts.push(attempt)
            }
            R::Input(input) if input.placement == Placement::AnswerCheck => {
                reminders.push((index, input))
            }
            _ => {}
        }
    }
    let exact = || {
        let [run] = run_starts.as_slice() else {
            return false;
        };
        let [(end_at, end)] = ends.as_slice() else {
            return false;
        };
        let [reply] = replies.as_slice() else {
            return false;
        };
        if &end.run_id != *run
            || &reply.run_id != *run
            || end.step_id != 1
            || reply.step_id != 1
            || end.call_count != 0
            || !end.finish_reason.is_some_and(|reason| {
                let fallback = end.fallback.as_ref().map(|fallback| fallback.parse());
                reason.is_natural_end(
                    fallback
                        .as_ref()
                        .and_then(|value| value["raw_finish_reason"].as_str()),
                )
            })
        {
            return false;
        }
        let Some((_, first)) = starts.first() else {
            return false;
        };
        if &first.run_id != *run || first.step_id != 1 || first.answer_check.is_some() {
            return false;
        }
        if point == ANSWER_CHECK_AFTER_END {
            return starts.len() == 1 && reminders.is_empty() && attempts.is_empty();
        }
        let [_, (step_at, start)] = starts.as_slice() else {
            return false;
        };
        let [(input_at, input)] = reminders.as_slice() else {
            return false;
        };
        if &input.run_id != *run
            || &start.run_id != *run
            || start.step_id != 2
            || start.answer_check != Some(true)
            || end_at >= input_at
            || input_at + 1 != *step_at
            || !matches!(records.get(step_at + 1), Some(R::EntryFacts(_)))
        {
            return false;
        }
        match point {
            ANSWER_CHECK_AFTER_REMINDER => attempts.is_empty(),
            ANSWER_CHECK_AFTER_FAILURE => {
                !attempts.is_empty()
                    && attempts.iter().all(|attempt| {
                        &attempt.run_id == *run
                            && attempt.first_content_at_ms.is_none()
                            && attempt.http_status == Some(503)
                    })
            }
            _ => false,
        }
    };
    if exact() {
        Ok(())
    } else {
        Err(HarnessError::new(format!(
            "log does not hold exactly {point}: {records:#?}"
        )))
    }
}

pub(super) struct BudgetService(tokio::task::JoinHandle<()>);

impl Drop for BudgetService {
    fn drop(&mut self) {
        self.0.abort();
    }
}

struct SpendingOwner(CardWithdrawalBudgetPeer);

#[async_trait]
impl subc_client_rs::ModuleHandler for SpendingOwner {
    async fn handle(
        &self,
        _: subc_client_rs::RequestCtx,
        body: Vec<u8>,
    ) -> subc_client_rs::HandlerOutcome {
        use subc_client_rs::HandlerOutcome;
        let reply = async {
            let request: Value = serde_json::from_slice(&body)
                .map_err(|error| HarnessError::new(error.to_string()))?;
            let method = request["method"]
                .as_str()
                .ok_or_else(|| HarnessError::new("no budget method"))?;
            self.0.request(method, request["params"].clone()).await
        }
        .await;
        match reply {
            Ok(value) => HandlerOutcome::Response(serde_json::to_vec(&value).unwrap()),
            Err(error) => HandlerOutcome::Error {
                code: "fixture_budget".into(),
                message: error.message,
            },
        }
    }
}

impl BrocaSubject {
    pub(super) async fn install_answer_check_budget(
        &self,
        session: &str,
        peer: CardWithdrawalBudgetPeer,
    ) -> Result<bool, HarnessError> {
        use broca_protocol::spend_budget as budget;
        use subc_protocol::manifest::{
            CapabilityDeclarations, Concurrency, ManagementOperation, ManagementOperationKind,
            ModuleManifest, ProviderRole,
        };

        let state_root = self
            .shared
            .session_roots
            .lock()
            .unwrap()
            .get(session)
            .cloned()
            .ok_or_else(|| HarnessError::new(format!("no state root for session {session}")))?;
        let connection = state_root
            .parent()
            .unwrap()
            .join("runtime/subc-connection.json");
        let manifest = ModuleManifest::builder(
            routed_accounts::SPENDING_FIXTURE_OWNER,
            env!("CARGO_PKG_VERSION"),
        )
        .capabilities(Some(CapabilityDeclarations {
            provides: [
                budget::CONTRACT,
                budget::BUDGET_UNPRICED_CAPABILITY,
                budget::BUDGET_UNPRICED_EXTEND_CAPABILITY,
            ]
            .map(str::to_owned)
            .to_vec(),
            requires: vec![],
            must_never_reach: vec![],
        }))
        .provides(vec![ProviderRole::ManagementSurface {
            operations: ["budget.verdict", "budget.release", "budget.withdraw"]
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
        let (_, serve) =
            subc_client_rs::serve_with_handle(&connection, manifest, SpendingOwner(peer))
                .await
                .map_err(|error| {
                    HarnessError::new(format!("registering the spending fixture: {error}"))
                })?;
        let service = BudgetService(tokio::spawn(async move {
            let _ = serve.await;
        }));
        self.shared
            .answer_check_budgets
            .lock()
            .unwrap()
            .push(service);
        Ok(true)
    }
}
