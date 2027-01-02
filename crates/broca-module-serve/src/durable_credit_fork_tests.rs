use broca_core::{ExportCursor, ExportError, ExportIndex, ExportPage};
use broca_module::fork_answer::{fork_session, ForkManager};
use broca_module::session_cmd::SendPlan;
use broca_protocol::{BindPrincipal, RunId};
use cortexkit_role_llm_runner::fork_answer::{ForkAskReply, ForkAskRequest};

const ASKER: &str = "credit-recorder-asker";
const SIDE_REPLY: &str =
    include_str!("../tests/samples/route-paid-credits-v1/06-side-question.reply.json");
const TEXT_REPLY: &str = concat!(
    "data: {\"type\":\"response.output_text.delta\",\"output_index\":0,\"content_index\":0,\"delta\":\"Recorded answer.\"}\n\n",
    "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"synthetic-reply\",\"status\":\"completed\",\"output\":[],\"usage\":{\"input_tokens\":1,\"output_tokens\":1}}}\n\n",
);

fn plan() -> SendPlan {
    SendPlan {
        identity: "credit-fork-plan".into(),
        model_check: None,
        manifest: Some(Arc::new(broca_records::record::PlanManifest {
            plan: broca_records::record::OpaqueJson::from_json_text(
                json!({"fork_callers": [ASKER]}).to_string(),
            )
            .unwrap(),
            plan_identity: "credit-fork-plan".into(),
            composition_digest: "composition".into(),
            system_text: "Answer the question.".into(),
            system_digest: "system".into(),
            tools: Default::default(),
            route_providers: Vec::new(),
            rich_ui: None,
            join_version: 1,
            role_versions: Default::default(),
            fetches: Vec::new(),
            declarations: Vec::new(),
        })),
    }
}

/// Lose only the acknowledgement after the SQLite commit. Without a record confirming billing,
/// a fresh fork manager reopens the log and exports the fork's recorded usage again.
struct LoseForkBillingAck(Arc<dyn ExportIndex>);

impl ExportIndex for LoseForkBillingAck {
    fn is_imported_run(&self, session: &BindIdentity, run: &RunId) -> Result<bool, ExportError> {
        self.0.is_imported_run(session, run)
    }

    fn emit_run(
        &self,
        records: &[broca_core::billing::BillingRecord],
        run: &RunId,
    ) -> Result<(), ExportError> {
        self.0.emit_run(records, run)?;
        Err(ExportError::Storage(
            "synthetic loss of the fork billing acknowledgement".into(),
        ))
    }

    fn read_page(
        &self,
        since: Option<ExportCursor>,
        limit: u64,
    ) -> Result<ExportPage, ExportError> {
        self.0.read_page(since, limit)
    }

    fn high_water(&self) -> u64 {
        self.0.high_water()
    }

    fn source_epoch(&self) -> u64 {
        self.0.source_epoch()
    }

    fn source_instance_id(&self) -> &str {
        self.0.source_instance_id()
    }
}

pub(super) fn keep_fork_spend_owed(billing: export::StoreBilling) -> export::StoreBilling {
    export::StoreBilling {
        index: Arc::new(LoseForkBillingAck(billing.index)),
    }
}

pub(super) struct ForkReplay {
    id: String,
    reply: Value,
}

fn principal() -> BindPrincipal {
    BindPrincipal::Reserved {
        module_id: ASKER.into(),
    }
}

async fn ask(manager: &ForkManager, bind: &BindIdentity, id: &str) -> ForkAskReply {
    let request: ForkAskRequest = serde_json::from_value(json!({
        "fork_id": id,
        "ask_id": "credit-ask",
        "question": "What did the synthetic answer say?"
    }))
    .unwrap();
    manager
        .ask(bind, Some(&principal()), request)
        .await
        .unwrap()
}

impl ForkReplay {
    pub(super) async fn replay(&self, disk: &export::DiskCase<'_>, billing: export::StoreBilling) {
        let manager = ForkManager::new(Arc::new(disk.runtime(billing).await), Default::default());
        let reply = ask(&manager, &disk.bind, &self.id).await;
        assert_eq!(serde_json::to_value(reply).unwrap(), self.reply);
    }
}

pub(super) enum Case {
    PaidFork,
    UnpaidFork,
    BothPaid,
}

pub(super) async fn record_fork(case: Case) -> RecordedCase {
    const PAID_BASE: Admission = Admission::held("fork-paid-base-choice", "fork-base-hold");
    const PLAN_BASE: Admission = Admission::plan("fork-plan-base-choice");
    const PAID_FORK: Admission = Admission {
        run: PLAN_BASE.run,
        fixture: "06",
        reply: SIDE_REPLY,
        estimate: Some(PaidCredits),
        hold: Some("fork-question-hold"),
    };
    const PLAN_FORK: Admission = Admission {
        run: PAID_BASE.run,
        fixture: "06 unmarked",
        reply: SIDE_REPLY,
        estimate: None,
        hold: None,
    };
    const PAIR_TURN: Admission = Admission::held("pair-turn", "turn-hold");
    const PAIR_SIDE: Admission = Admission {
        run: PAIR_TURN.run,
        hold: Some("side-hold"),
        ..PAID_FORK
    };
    let (id, base, fork) = match case {
        Case::PaidFork => ("fork-paid", &PLAN_BASE, &PAID_FORK),
        Case::UnpaidFork => ("fork-unpaid", &PAID_BASE, &PLAN_FORK),
        Case::BothPaid => ("both-paid", &PAIR_TURN, &PAIR_SIDE),
    };
    let recorder = Recorder::new(id, [RoutingStep::Admit(base), RoutingStep::Fork(fork)]).await;
    recorder.rig.scripted_http.lock().unwrap().extend([
        ScriptedAccountResponse::Body(TEXT_REPLY),
        ScriptedAccountResponse::Body(TEXT_REPLY),
    ]);
    let disk = export::DiskCase::new(&recorder.rig, id);
    let mut session = disk.create().await;
    let live = export::watch_live_attempts(&mut session, &disk.index_path, 1);
    let index = Arc::new(SqliteStore::open(&disk.index_path).unwrap());
    let source = index.source_instance_id().to_owned();
    let closed = Arc::downgrade(&index);
    let billing = export::StoreBilling { index };
    let (commands, actor) = disk.actor(session, Some(billing.clone()));
    let sent = send_account_request(&commands, base.run, json!({
        "model": {"provider_module_id": "openai", "model_id": "gpt-5"},
        "input": [{"role": "user", "content": [{"type": "text", "text": "Give a synthetic answer."}]}],
    }), Some(plan())).await;
    assert!(
        matches!(sent, broca_module::actor::SendOutcome::Active { .. }),
        "{sent:?}"
    );
    actor_idle(&commands).await;
    drop(commands);
    drop(actor.await.unwrap());
    let manager = ForkManager::new(
        Arc::new(disk.runtime(keep_fork_spend_owed(billing)).await),
        Default::default(),
    );
    let fork_id = manager
        .prepare(&disk.bind, Some(&principal()))
        .await
        .unwrap()
        .fork_id;
    let reply = serde_json::to_value(ask(&manager, &disk.bind, &fork_id).await).unwrap();
    assert_eq!(reply["usage"]["input_tokens"], 1);
    assert!(reply.get("paid_credits").is_none());
    assert!(reply.get("provider_paid_credits").is_none());
    drop(manager);
    let fork_key = fork_session(&disk.bind, &fork_id);
    let replay = ForkReplay { id: fork_id, reply };
    let side_run = {
        let exchanges = recorder.routing.exchanges.lock().unwrap();
        let [_, side] = exchanges.as_slice() else {
            panic!("expected a base admission and side admission")
        };
        side.question["params"]["admission_id"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    assert_ne!(base.run, side_run);
    recorder
        .wait_for_terminal_reports(&[base.run, &side_run])
        .await;
    let counts = recorder.call_counts();
    assert_eq!(*recorder.rig.sent.lock().unwrap(), [A, A]);
    let (rows, records) = disk
        .replay(
            &source,
            &closed,
            &[base.run],
            &live,
            export::Replay::Fork(&replay),
        )
        .await;
    assert_eq!(recorder.call_counts(), counts);
    assert_eq!(live.lock().unwrap().len(), 1);
    assert_recorded_admission(&records, base);
    assert_eq!(rows.len(), 3);
    assert!(recorder.routing.pending.lock().unwrap().is_empty());
    let base_releases: Vec<_> = base
        .hold
        .into_iter()
        .map(|hold| (base.run.to_owned(), hold.to_owned()))
        .collect();
    let mut releases = recorder.releases.0.lock().unwrap().clone();
    if broca_session_loop::paid_extras::enabled() && fork.estimate.is_some() {
        // The side question reserves its own step, and returns that hold after it.
        let own = releases.iter().position(|(_, hold)| hold == STEP_HOLD);
        let (request, _) = releases.remove(own.expect("the side question returned its hold"));
        assert!(request.starts_with("fork:"), "{request}");
    }
    assert_eq!(releases, base_releases);

    let (attempt, summary) = check_attempt_and_summary(&rows, base, &disk.bind, None);
    let side_row = rows.iter().find(|row| row.run == side_run).unwrap();
    let UsageExportSegment::Session(segment) = side_row.fact() else {
        panic!("side spend is one segment")
    };
    assert_eq!(segment.fact_id, side_row.id);
    assert_eq!(segment.run_id.0, side_run);
    assert_eq!(segment.session, fork_key);
    assert_eq!(segment.admission_id, None);
    assert!(!segment.usage_in_attempts && !segment.warm);
    assert_eq!(segment.usage.input_tokens, Some(1));
    assert_credits(side_row, fork.estimate, None);
    assert!(!side_row.json.contains("\"hold_id\""));
    assert!(!side_row.json.contains("\"budget_hold\""));

    let mut trace = String::new();
    let exchanges = recorder.routing.exchanges.lock().unwrap();
    write_trace(&mut trace, id, base, &exchanges[0], attempt, summary);
    let side = &exchanges[1];
    let answer = &side.answer["result"];
    assert_eq!(answer["admission"]["id"], side_run);
    assert_eq!(answer["admission"]["state"], "reserved");
    assert_eq!(answer["account"]["account_id"], A);
    assert_eq!(answer["account"]["credential_id"], CRED_A);
    assert_eq!(
        answer.get("paid_credits"),
        fork.estimate.map(|_| json!(true)).as_ref()
    );
    assert_eq!(answer["budget_hold"]["hold_id"].as_str(), fork.hold);
    if fork.hold.is_none() {
        assert!(answer.get("budget_hold").is_none());
    }
    let fixture = side.fixture;
    let decision = answer["reason"]["decision_id"].as_str().unwrap();
    let hold = fork.hold.unwrap_or("—");
    let estimate = estimate_label(fork.estimate);
    let fact = &side_row.id;
    writeln!(trace, "| `{id}` | `admit` (`fork_of`) | {fixture} | `{side_run}` | `{decision}` | `{hold}` | {estimate} | `{fact}` | side segment, no separate admission id |").unwrap();
    let routing_pair = matches!(case, Case::BothPaid).then(|| {
        [
            ("turn.question.json", exchanges[0].question.clone()),
            ("turn.answer.json", exchanges[0].answer.clone()),
            ("side.question.json", side.question.clone()),
            ("side.answer.json", side.answer.clone()),
        ]
    });
    RecordedCase {
        id,
        rows,
        trace,
        routing_pair,
    }
}
