use super::*;
use broca_core::RunRequest;
use broca_module::store_actor::StoreActor;
use broca_module::store_run_events::{RoutedRunEnd, RunEventSink};
use broca_module_serve::bus_events::{now_ms, StoreRunEvents};
use broca_session_loop::parts::{MemoryParts, SharedParts};
use broca_session_store::backend::MemoryBackend;
use broca_session_store::codec::Digest;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::record::{
    Attempt, AuthRefrozen, CancelPoint, CancelRequest, PrepaidRefusal, Record, RunStart, StepStart,
};
use broca_session_store::session::{AppendWait, Session};
use broca_store::bus_events::{Publication, RunEventStore, ROUTE_FACT_GRACE_MS};
use broca_store::SqliteStore;
use cortexkit_bus_trait::PublishReceipt;
use serde_json::{json, Value};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Mutex;

const RUN: &str = "closing-run";

type TestSession = Session<&'static MemoryBackend>;

fn selection(key: &str, admission: &str, decision: &str) -> Value {
    json!({
        "credential_id": key, "resolved_credential_id": key, "auth_method": "apikey",
        "account_decision": {"path": "routed", "admission_id": admission, "decision_id": decision,
            "conversation_key": "conversation", "routed_ref": "route"}
    })
}

fn start(req: &RunRequest) -> Record {
    Record::RunStart(Box::new(RunStart {
        run_id: RUN.into(),
        model: req.model.clone(),
        setup: vec![],
        renderer_version: 1,
        submission_id: None,
        send_id: None,
        request_identity_digest: None,
        ts_ms: Some(1),
        written_at_ms: None,
        session_class: None,
        retention_secs: None,
        title: None,
        context_limit: None,
        service_tier: None,
        route_decision_id: None,
        compaction_plan_version: None,
        auth_selection: Some(selection("first-key", RUN, "start-decision")),
        run_choices: Some(json!({"config": {
            "tools": req.tools,
            "tool_choice": req.tool_choice,
            "generation": req.generation,
            "response_format": broca_protocol::request::ResponseFormat::default(),
            "context_epoch": 0,
        }})),
        origin: None,
        principal: None,
        scope: None,
        hooks: None,
        keep_warm: None,
        on_restart: None,
        seeded: None,
        refusal_schedule: None,
        imported_ids: None,
        message_marks: None,
        named_speaker: None,
        kept_notice: None,
        render_identity: None,
        refuse_spend_limit: Some(true),
        model_follow: None,
    }))
}

fn attempt(key: &str, evidence: bool) -> Record {
    Record::Attempt(Box::new(Attempt {
        run_id: RUN.into(),
        step_id: 1,
        attempt: 1,
        attempt_id: None,
        outcome: "http_error".into(),
        http_status: Some(402),
        request_body_len: 0,
        request_body_sha256: Digest([1; 32]),
        response_body_len: 0,
        response_body_sha256: Digest([2; 32]),
        ts_ms: 2,
        sent_at_ms: None,
        first_content_at_ms: None,
        last_content_at_ms: None,
        transport: None,
        served_account_ref: None,
        billing: None,
        telemetry: None,
        reached_cache: None,
        requested_cache_ttl_ms: None,
        tools_digest: None,
        system_digest: None,
        signed_floor: None,
        removed_reasoning: vec![],
        stopped_usage: None,
        estimated: vec![],
        stopped_after_start: None,
        prepaid_refusal: evidence.then(|| {
            Box::new(PrepaidRefusal {
                credential_id: key.into(),
                routed_account: key.into(),
                observed_at_ms: 2,
                error: json!({"class":"permanent", "status":402, "message":"balance exhausted",
                "provider_code":"billing_exhausted"})
                .into(),
            })
        }),
    }))
}

fn refreeze(key: &str, admission: &str, decision: &str) -> Record {
    Record::AuthRefrozen(AuthRefrozen {
        replaces: None,
        run_id: RUN.into(),
        ts_ms: None,
        auth_selection: selection(key, admission, decision),
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Move {
    DifferentAdmission,
    Matching,
    UnmarkedAttempt,
}

async fn history(req: &RunRequest, second_key: bool, moved: Move, checkpoint: bool) -> TestSession {
    let mut session = store_session().await;
    let mut records = vec![
        start(req),
        Record::StepStart(StepStart {
            answer_check: None,
            run_id: RUN.into(),
            step_id: 1,
            mid: None,
            started_at_ms: None,
            account_ref: None,
            steers: vec![],
        }),
    ];
    let (key, admission) = if second_key {
        records.push(refreeze(
            "second-key",
            "second-admission",
            "second-decision",
        ));
        ("second-key", "second-admission")
    } else {
        ("first-key", RUN)
    };
    records.push(attempt(key, moved != Move::UnmarkedAttempt));
    records.push(refreeze(
        "later-key",
        if moved == Move::DifferentAdmission {
            "later-admission"
        } else {
            admission
        },
        "later-decision",
    ));
    records.push(Record::CancelRequest(CancelRequest {
        run_id: RUN.into(),
        at: CancelPoint::Now,
        reason: None,
    }));
    session.append(&records, true).await.unwrap();
    if checkpoint {
        session.seal(None, 3).await.unwrap();
        session = reopen(session).await;
        assert!(session
            .open_log_records()
            .await
            .unwrap()
            .iter()
            .all(|(_, record)| !matches!(
                record,
                Record::RunStart(_) | Record::Attempt(_) | Record::AuthRefrozen(_)
            )));
    }
    session
}

async fn reopen(session: TestSession) -> TestSession {
    let backend = *session.backend();
    let addr = session.address().clone();
    let triple = session.head().triple.clone();
    drop(session);
    Session::load(backend, addr, &triple, &DeploymentKey::new(1, &[7; 32]))
        .await
        .unwrap()
}

struct Outbox {
    index: Arc<SqliteStore>,
    sink: Arc<StoreRunEvents>,
    ends: Mutex<Vec<RoutedRunEnd>>,
}

impl Outbox {
    fn new(index: SqliteStore) -> Arc<Self> {
        let index = Arc::new(index);
        index.enable_bus_events("box_test").unwrap();
        Arc::new(Self {
            sink: StoreRunEvents::new(index.clone()),
            index,
            ends: Mutex::default(),
        })
    }

    fn pending(&self) -> Publication {
        self.index
            .pending_route_fact(outbox_now())
            .unwrap()
            .expect("the terminal report is durable")
    }
}

impl RunEventSink for Outbox {
    fn durable(
        &self,
        _: &BindIdentity,
        _: &str,
        _: u64,
        _: Vec<broca_protocol::run_events::RunEvent>,
    ) -> Option<AppendWait> {
        None
    }

    fn routed_ends(&self, session: &BindIdentity, ends: Vec<RoutedRunEnd>) -> Option<AppendWait> {
        self.ends.lock().unwrap().extend(ends.iter().cloned());
        self.sink.routed_ends(session, ends)
    }
}

fn outbox_now() -> u64 {
    now_ms() + ROUTE_FACT_GRACE_MS
}

async fn serve(actor: StoreActor<&'static MemoryBackend>) -> TestSession {
    let (commands, receiver) = mpsc::unbounded_channel();
    drop(commands);
    Box::pin(actor.serve(receiver)).await
}

async fn event_id(session: &TestSession) -> String {
    let records = session.open_log_records().await.unwrap();
    let ends: Vec<_> = records
        .iter()
        .filter_map(|(seq, record)| match record {
            Record::RunEnd(end) => Some((*seq, end)),
            _ => None,
        })
        .collect();
    let [(seq, end)] = ends.as_slice() else {
        panic!("expected one terminal: {ends:?}")
    };
    assert_eq!(end.run_id, RUN);
    assert_eq!(end.reason, RunFinishReason::Cancelled);
    let session_id: String = session
        .head()
        .session_id
        .0
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    format!("{session_id}:{seq}")
}

fn outbox_report(publication: &Publication, event_id: &str, admission_id: &str) -> Value {
    let body: Value = serde_json::from_slice(&publication.body).unwrap();
    assert_eq!(body["op"], "route.account_observe");
    assert_eq!(publication.event_key, event_id);
    let report = &body["params"];
    assert_eq!(report["kind"], "run_finished");
    assert_eq!(report["event_id"], event_id);
    assert_eq!(report["admission_id"], admission_id);
    assert_eq!(report["run_id"], RUN);
    assert_eq!(report["terminal_reason"], "cancelled");
    report.clone()
}

#[derive(Default)]
struct SpendingHold {
    releases: Mutex<Vec<(String, String)>>,
    fail_next_release: AtomicBool,
    verdicts: AtomicUsize,
    lookups: AtomicUsize,
}

#[async_trait::async_trait]
impl broca_session_loop::spend_limit::BudgetOwner for SpendingHold {
    fn needs_check(&self, selection: &broca_core::AuthSelection) -> bool {
        // The ordinary DeepSeek fixture does not need to ask the budget owner for approval.
        selection.credential_id != "apikey:deepseek"
    }

    fn rates(&self, _: &str, _: &str) -> Option<broca_provider::spec::CostSchedule> {
        None
    }

    async fn verdict(
        &self,
        _: &BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
        _: broca_protocol::spend_budget::VerdictRequest,
        _: broca_session_loop::spend_limit::Question,
        _: tokio::time::Instant,
    ) -> broca_session_loop::spend_limit::BudgetReply {
        self.verdicts.fetch_add(1, Ordering::SeqCst);
        panic!("a prepaid cancellation must not ask about new spending")
    }

    async fn lookup_for_release(
        &self,
        _: &BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
        _: broca_protocol::spend_budget::VerdictRequest,
        _: tokio::time::Instant,
    ) -> Option<broca_session_loop::spend_limit::BudgetReply> {
        self.lookups.fetch_add(1, Ordering::SeqCst);
        panic!("a prepaid cancellation must release only a known hold")
    }

    async fn release(&self, release: broca_session_loop::spend_limit::HoldRelease<'_>) -> bool {
        let run_id = release.run_id;
        let hold_id = release.hold_id.to_owned();
        self.releases.lock().unwrap().push((run_id.into(), hold_id));
        !self.fail_next_release.swap(false, Ordering::SeqCst)
    }
}

impl SpendingHold {
    fn assert_no_questions(&self) {
        assert_eq!(self.verdicts.load(Ordering::SeqCst), 0);
        assert_eq!(self.lookups.load(Ordering::SeqCst), 0);
    }
}

struct WithKnownHold(LiveLoopExecutor);

#[async_trait::async_trait]
impl RunExecutor for WithKnownHold {
    fn spend_budget(&self) -> Option<Arc<dyn broca_session_loop::spend_limit::BudgetOwner>> {
        self.0.spend_budget()
    }

    async fn execute_on_store(
        &self,
        job: broca_module::executor::StoreRunJob,
        out: mpsc::Sender<OutputEvent>,
    ) -> broca_module::executor::StoreRunEnd {
        job.spend_budget
            .as_ref()
            .unwrap()
            .learn_hold("run-hold".into());
        self.0.execute_on_store(job, out).await
    }
}

#[tokio::test]
async fn ending_settlement_identity_matches_reporter_and_outbox() {
    let root = fresh_vault_root("ending-settlement-identity");
    let daemon = CapturingVaultDaemon::start(&root).await;
    let req = drift_request(&root);
    for (second_key, moved, checkpoint, direct_id, stored_id, retry_release) in [
        (false, Move::DifferentAdmission, false, RUN, RUN, false),
        (false, Move::DifferentAdmission, true, RUN, RUN, false),
        (
            true,
            Move::DifferentAdmission,
            false,
            "second-admission",
            "second-admission",
            false,
        ),
        (
            true,
            Move::DifferentAdmission,
            true,
            "second-admission",
            "second-admission",
            false,
        ),
        (
            true,
            Move::DifferentAdmission,
            true,
            "second-admission",
            "second-admission",
            true,
        ),
        (true, Move::Matching, true, "second-admission", RUN, false),
        (
            true,
            Move::UnmarkedAttempt,
            true,
            "second-admission",
            RUN,
            false,
        ),
    ] {
        let routing = Arc::new(KeepsObservations::default());
        let hold = Arc::new(SpendingHold::default());
        hold.fail_next_release
            .store(retry_release, Ordering::SeqCst);
        let executor = executor_with_capturing_vault(&root, &daemon)
            .await
            .with_routing(Arc::new(RoutingClient::new(
                routing.clone(),
                Default::default(),
            )))
            .with_spend_budget(hold.clone());
        let outbox = Outbox::new(SqliteStore::open_in_memory().unwrap());
        let closed = serve(
            StoreActor::new(
                req.session.clone(),
                history(&req, second_key, moved, checkpoint).await,
                Arc::new(WithKnownHold(executor)),
                Box::new(MemoryParts::default()),
            )
            .with_run_events(outbox.clone()),
        )
        .await;
        let event_id = event_id(&closed).await;
        assert_eq!(outbox.ends.lock().unwrap().len(), 1);
        let stored = outbox_report(&outbox.pending(), &event_id, stored_id);
        let calls = broca_test_support::wait_until("the live terminal report", || async {
            let calls = routing.0.lock().unwrap().clone();
            if calls
                .iter()
                .any(|call| call["params"]["kind"] == "run_finished")
            {
                Ok(calls)
            } else {
                Err(format!("routing observations: {calls:?}"))
            }
        })
        .await;
        let [call] = calls.as_slice() else {
            panic!("unexpected routing calls: {calls:?}")
        };
        assert_eq!(call["method"], "route.account_observe");
        assert_eq!(call["params"]["kind"], "run_finished");
        assert_eq!(call["params"]["admission_id"], direct_id);
        assert_eq!(call["params"]["event_id"], event_id);
        if moved == Move::DifferentAdmission {
            assert_eq!(call["params"], stored);
        }
        let expected = vec![(RUN.into(), "run-hold".into()); if retry_release { 2 } else { 1 }];
        if retry_release {
            broca_test_support::wait_until("the known hold release retried", || async {
                let releases = hold.releases.lock().unwrap();
                (releases.len() >= 2)
                    .then_some(())
                    .ok_or_else(|| format!("release attempts: {releases:?}"))
            })
            .await;
        }
        assert_eq!(*hold.releases.lock().unwrap(), expected);
        hold.assert_no_questions();
        let publication = outbox.pending();
        outbox
            .index
            .acknowledge_bus_event(&publication, PublishReceipt::new(1, false), outbox_now())
            .unwrap();
        assert!(outbox
            .index
            .pending_route_fact(outbox_now())
            .unwrap()
            .is_none());
        assert!(daemon.requests().is_empty());
        closed.close().await.unwrap();
    }
}

struct NoResume;

#[async_trait::async_trait]
impl RunExecutor for NoResume {
    async fn execute_on_store(
        &self,
        _: broca_module::executor::StoreRunJob,
        _: mpsc::Sender<OutputEvent>,
    ) -> broca_module::executor::StoreRunEnd {
        panic!("the finished run must not reach the executor on reopen")
    }
}

#[tokio::test]
async fn ending_settlement_identity_survives_terminal_crash_and_billing() {
    let root = fresh_vault_root("ending-settlement-cut");
    let daemon = CapturingVaultDaemon::start(&root).await;
    let req = drift_request(&root);
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let path = root.join("outbox.sqlite");
    let outbox = Outbox::new(SqliteStore::open(&path).unwrap());
    let mut session = history(&req, true, Move::DifferentAdmission, true).await;
    broca_module::store_run_events::observe(&mut session, &req.session, outbox.clone());
    let cancel = tokio_util::sync::CancellationToken::new();
    cancel.cancel();
    let control = broca_core::run::RunControl {
        cancel: Some(cancel),
        ..Default::default()
    };
    let mut closing = req.clone();
    closing.run_id = broca_protocol::RunId(RUN.into());
    // The writer reaches the terminal before a live report can be delivered or the actor can
    // bill the run. Only the durable session log and outbox survive this cut.
    let executor = executor_with_capturing_vault(&root, &daemon).await;
    let end = serve_store_run_with_control(
        &executor,
        &mut session,
        &parts,
        closing,
        broca_module::executor::StoreRunMode::Resume,
        control,
        None,
    )
    .await;
    assert_eq!(end.result.unwrap().reason, RunFinishReason::Cancelled);
    let id = event_id(&session).await;
    assert!(matches!(
        session.open_log_records().await.unwrap().last(),
        Some((_, Record::RunEnd(_)))
    ));
    assert_eq!(session.operations.billing_owed, [RUN]);
    drop(outbox);

    let session = reopen(session).await;
    let next_seq = session.next_seq();
    let run = session.operations.run.as_ref().unwrap();
    assert_eq!(run.finished, Some(RunFinishReason::Cancelled));
    assert_eq!(run.pending_prepaid_admission_id(), None);
    assert_eq!(session.operations.billing_owed, [RUN]);
    let outbox = Outbox::new(SqliteStore::open(&path).unwrap());
    let closed = serve(
        StoreActor::new(req.session, session, Arc::new(NoResume), Box::new(parts))
            .with_run_events(outbox.clone())
            .with_billing(broca_module::store_billing::StoreBilling {
                index: outbox.index.clone(),
            }),
    )
    .await;
    assert!(closed.operations.billing_owed.is_empty());
    let added: Vec<_> = closed
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .filter_map(|(seq, record)| {
            (seq >= next_seq && !matches!(record, Record::WriterOpened(_))).then_some(record)
        })
        .collect();
    assert!(
        matches!(added.as_slice(), [Record::Billed(billed)] if billed.run_id == RUN),
        "{added:?}"
    );
    assert!(outbox.ends.lock().unwrap().is_empty());
    let publication = outbox.pending();
    outbox_report(&publication, &id, "second-admission");
    outbox
        .index
        .acknowledge_bus_event(&publication, PublishReceipt::new(1, false), outbox_now())
        .unwrap();
    assert!(outbox
        .index
        .pending_route_fact(outbox_now())
        .unwrap()
        .is_none());
    closed.close().await.unwrap();
}

#[derive(Default)]
struct RecoveryRouting(Mutex<Vec<Value>>);

#[async_trait::async_trait]
impl broca_module_serve::account_routing::RoutingTransport for RecoveryRouting {
    async fn capability(
        &self,
        _: &str,
    ) -> broca_module_serve::routing_capabilities::CapabilitySupport {
        broca_module_serve::routing_capabilities::CapabilitySupport::Declared
    }

    async fn observe_backoff_supported(&self) -> Result<bool, String> {
        Ok(true)
    }

    async fn observe_credential_refused_supported(&self) -> Result<bool, String> {
        Ok(true)
    }

    async fn request(&self, body: Vec<u8>) -> broca_module_serve::account_routing::RoutingReply {
        let frame: Value = serde_json::from_slice(&body).unwrap();
        let reply = if frame["method"] == "route.account_for" {
            let id = &frame["params"]["admission_id"];
            let valid_until = now_ms() + 60_000;
            json!({"result": {
                "admission": {"id": id, "state": "admitted"},
                "account": {"provider": "deepseek", "method": "apikey",
                    "account_id": "apikey:deepseek", "credential_id": "apikey:deepseek"},
                "pin": {"id": "ordinary-pin", "generation": 1,
                    "affinity_expires_at_ms": valid_until,
                    "admission_valid_until_ms": valid_until,
                    "lease_valid_until_ms": valid_until, "mode": "admit"},
                "reason": {"code": "headroom", "decision_id": "ordinary-decision",
                    "policy_version": "test-policy", "quota_age_band": "fresh"}
            }})
        } else {
            json!({"result": {}})
        };
        self.0.lock().unwrap().push(frame);
        Ok(Ok(serde_json::to_vec(&reply).unwrap()))
    }
}

impl RecoveryRouting {
    fn assert_no_frames(&self) {
        let frames = self.0.lock().unwrap();
        let mut counts = std::collections::BTreeMap::new();
        for frame in &*frames {
            let method = frame["method"].as_str().unwrap();
            let kind = match method {
                "route.account_for" => frame["params"]["mode"].as_str(),
                "route.account_observe" => frame["params"]["kind"].as_str(),
                _ => None,
            };
            *counts.entry((method, kind)).or_insert(0) += 1;
        }
        assert!(
            counts.is_empty(),
            "Routing counts by method and kind: {counts:?}; frames: {frames:?}"
        );
    }
}

async fn interrupt_recovered_run(
    mut session: TestSession,
    req: &RunRequest,
    executor: &Arc<LiveLoopExecutor>,
    routing: &RecoveryRouting,
    outbox: &Arc<Outbox>,
) {
    use broca_session_loop::queue::{queued_send, Queued, Receipt};

    const NEXT: &str = "ordinary-interrupt";
    let request = serde_json::from_value(json!({
        "model": {"provider_module_id": "deepseek", "model_id": "alias-model"},
        "input": [{"role": "user", "content": [{"type": "text", "text": "ordinary interrupt"}]}],
        "auth": {"method": "apikey"},
        "tools": [],
    }))
    .unwrap();
    let mut parts = SharedParts::new(Box::new(MemoryParts::default()));
    let interrupt = queued_send(
        "sub-ordinary-interrupt",
        Some(NEXT),
        &request,
        &Receipt::default(),
        Queued {
            delivery: Some(broca_protocol::Delivery::Interrupt),
            ..Default::default()
        },
        None,
        &mut parts,
    )
    .unwrap();
    session
        .append(&[Record::QueuedSend(interrupt)], true)
        .await
        .unwrap();
    let session = reopen(session).await;
    let backend = *session.backend();
    let actor = StoreActor::new(
        req.session.clone(),
        session,
        executor.clone(),
        Box::new(parts),
    )
    .with_readers(Arc::new(move || backend))
    .with_run_events(outbox.clone());
    let (commands, receiver) = mpsc::unbounded_channel();
    let serving = tokio::spawn(Box::pin(actor.serve(receiver)));
    broca_test_support::wait_until("the recovered interrupt completes", || async {
        let frames = routing.0.lock().unwrap();
        (frames.iter().any(|frame| {
            frame["params"]["kind"] == "run_finished"
                && frame["params"]["terminal_reason"] == "completed"
        }))
        .then_some(())
        .ok_or_else(|| format!("routing frames: {frames:?}"))
    })
    .await;
    drop(commands);
    let closed = serving.await.unwrap();
    let ends: Vec<_> = closed
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .filter_map(|(seq, record)| match record {
            Record::RunEnd(end) => Some((seq, end)),
            _ => None,
        })
        .collect();
    let [(_, cancelled), (_, completed)] = ends.as_slice() else {
        panic!("expected two terminals: {ends:?}")
    };
    assert_eq!(cancelled.run_id, RUN);
    assert_eq!(cancelled.reason, RunFinishReason::Cancelled);
    assert_eq!(completed.reason, RunFinishReason::Completed);
    let start = closed
        .operations
        .run
        .as_ref()
        .unwrap()
        .start
        .as_ref()
        .unwrap();
    assert_eq!(start.send_id.as_deref(), Some(NEXT));
    let ordinary_admission =
        &start.auth_selection.as_ref().unwrap()["account_decision"]["admission_id"];
    assert!(closed.operations.queue.is_empty());

    let frames = routing.0.lock().unwrap().clone();
    let mut choices = frames
        .iter()
        .filter(|frame| frame["method"] == "route.account_for");
    let account_for = choices
        .next()
        .expect("only the ordinary run asks for an account");
    assert!(choices.next().is_none(), "routing frames: {frames:?}");
    let mut marked_reports = frames
        .iter()
        .filter(|frame| frame["params"]["run_id"] == RUN);
    let ended = marked_reports
        .next()
        .expect("the marked run reports its end");
    assert!(
        marked_reports.next().is_none(),
        "routing frames: {frames:?}"
    );
    let mut ordinary_ends = frames.iter().filter(|frame| {
        frame["params"]["kind"] == "run_finished" && frame["params"]["run_id"] == completed.run_id
    });
    let ordinary_end = ordinary_ends
        .next()
        .expect("the ordinary run reports its end");
    assert!(ordinary_ends.next().is_none(), "routing frames: {frames:?}");
    let mut ordinary_kinds: Vec<_> = frames
        .iter()
        .filter(|frame| {
            frame["method"] == "route.account_observe"
                && &frame["params"]["admission_id"] == ordinary_admission
        })
        .map(|frame| frame["params"]["kind"].as_str().unwrap())
        .collect();
    ordinary_kinds.sort_unstable();
    assert_eq!(
        ordinary_kinds,
        ["admission_started", "attempt", "run_finished"]
    );
    assert!(
        frames.iter().all(|frame| {
            frame["method"] == "route.account_for"
                || (frame["method"] == "route.account_observe"
                    && (&frame["params"]["admission_id"] == ordinary_admission || frame == ended))
        }),
        "routing frames: {frames:?}"
    );
    assert_eq!(ended["method"], "route.account_observe");
    assert_eq!(ended["params"]["kind"], "run_finished");
    assert_eq!(ended["params"]["admission_id"], RUN);
    assert_eq!(ended["params"]["run_id"], RUN);
    assert_eq!(ended["params"]["terminal_reason"], "cancelled");
    assert_eq!(account_for["method"], "route.account_for");
    assert_eq!(&account_for["params"]["admission_id"], ordinary_admission);
    assert_eq!(ordinary_end["method"], "route.account_observe");
    assert_eq!(ordinary_end["params"]["kind"], "run_finished");
    assert_eq!(ordinary_end["params"]["run_id"], completed.run_id);
    assert_eq!(&ordinary_end["params"]["admission_id"], ordinary_admission);
    assert_eq!(outbox.ends.lock().unwrap().len(), 2);
    closed.close().await.unwrap();
}

#[tokio::test]
async fn recovery_driver_matrix_sends_no_routing_frames_or_stored_observations() {
    use broca_session_store::{backend::SessionAddr, keys::Cipher, record::Pause};

    let root = fresh_vault_root("inert-recovery-routing");
    let _catalog = install_deepseek_test_catalog();
    let daemon = CapturingVaultDaemon::start(&root).await;
    let provider = resume_http_fixture().await;
    let req = drift_request(&root);
    let routing = Arc::new(RecoveryRouting::default());
    let spending = Arc::new(SpendingHold::default());
    let executor = Arc::new(
        executor_with_capturing_vault(&root, &daemon)
            .await
            .with_provider_overrides(runtime_overrides(&provider.url))
            .with_routing(Arc::new(RoutingClient::new(
                routing.clone(),
                Default::default(),
            )))
            .with_spend_budget(spending.clone()),
    );
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        for checkpoint in [false, true] {
            // End with the evidence-only checkpoint so the positive interrupt's frames cannot
            // spill into a later quiet case on the same routing harness.
            for mode in [true, false] {
                let backend: &'static MemoryBackend = Box::leak(Box::default());
                let mut session = Session::create(
                    backend,
                    SessionAddr("0123456789abcdef".into()),
                    broca_session_store::head::SessionTriple {
                        project_root: "/project".into(),
                        harness: "test".into(),
                        session: "session".into(),
                    },
                    &DeploymentKey::new(1, &[7; 32]).creating(cipher),
                    false,
                )
                .await
                .unwrap();
                let Record::RunStart(mut start) = start(&req) else {
                    unreachable!()
                };
                start.refuse_spend_limit = mode.then_some(true);
                session
                    .append(
                        &[
                            Record::RunStart(start),
                            Record::StepStart(StepStart {
                                answer_check: None,
                                run_id: RUN.into(),
                                step_id: 1,
                                mid: None,
                                started_at_ms: None,
                                account_ref: None,
                                steers: vec![],
                            }),
                        ],
                        true,
                    )
                    .await
                    .unwrap();
                if mode {
                    session
                        .append(
                            &[Record::Pause(Pause {
                                run_id: RUN.into(),
                                reason: broca_protocol::PauseReason::AuthRequired,
                                ts_ms: Some(1),
                                error: None,
                                account_limit: None,
                                spend_limit: None,
                                unsettled: None,
                                routing_admission: None,
                            })],
                            true,
                        )
                        .await
                        .unwrap();
                } else {
                    session
                        .append(&[attempt("first-key", true)], true)
                        .await
                        .unwrap();
                }
                if checkpoint {
                    session.seal(None, 3).await.unwrap();
                }
                let outbox = Outbox::new(SqliteStore::open_in_memory().unwrap());
                for _ in 0..2 {
                    let loaded = reopen(session).await;
                    let before = loaded.next_seq();
                    session = serve(
                        StoreActor::new(
                            req.session.clone(),
                            loaded,
                            executor.clone(),
                            Box::new(MemoryParts::default()),
                        )
                        .with_run_events(outbox.clone()),
                    )
                    .await;
                    assert_eq!(session.next_seq(), before, "{cipher:?}/{checkpoint}/{mode}");
                    assert!(session.operations.run.as_ref().unwrap().is_marked());
                    routing.assert_no_frames();
                    assert!(outbox.ends.lock().unwrap().is_empty());
                    assert!(outbox
                        .index
                        .pending_route_fact(outbox_now())
                        .unwrap()
                        .is_none());
                    assert!(spending.releases.lock().unwrap().is_empty());
                    spending.assert_no_questions();
                    assert!(daemon.requests().is_empty());
                    assert!(provider.requests.lock().unwrap().is_empty());
                }
                if cipher == Cipher::XChaCha20Poly1305 && checkpoint && !mode {
                    interrupt_recovered_run(session, &req, &executor, &routing, &outbox).await;
                    assert_eq!(provider.requests.lock().unwrap().len(), 1);
                    assert!(!daemon.requests().is_empty());
                    spending.assert_no_questions();
                    assert!(spending.releases.lock().unwrap().is_empty());
                } else {
                    session.close().await.unwrap();
                }
            }
        }
    }
    drop(executor);
    daemon.assert_healthy();
    drop(daemon);
    std::fs::remove_dir_all(&root).unwrap();
}
