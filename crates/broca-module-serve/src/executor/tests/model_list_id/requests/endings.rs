//! How a run ends once its model list may no longer be used, from the session actor on a state
//! root on disk, through the production executor, to a loopback model. Each request waits for the
//! test's answer, so a list can change while a response is open.

use super::*;
use broca_module::fanout::Delivery;
use broca_module::serve::SubscribeFrom;
use broca_module::session_cmd::{SendKey, SendOutcome};
use broca_module::store_open::{StoreRuntime, StoreSlot};
use broca_module::{DefaultOpener, LineageRegistry, ServeHandler as _};
use broca_protocol::RunId;
use serde_json::Value;
use std::path::{Path, PathBuf};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

mod forks;
mod pending;
mod sends;

/// The model. It hands each request to the test, which answers it.
struct Model {
    url: String,
    requests: mpsc::UnboundedReceiver<Request>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Model {
    fn drop(&mut self) {
        self.task.abort();
    }
}

struct Request {
    path: String,
    /// `Null` for a request without one.
    body: Value,
    stream: TcpStream,
}

/// A response whose first event the run has, and the rest of it.
struct OpenResponse {
    stream: TcpStream,
    rest: String,
}

impl Model {
    async fn start() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/v1", listener.local_addr().unwrap());
        let (note, requests) = mpsc::unbounded_channel();
        let task = tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let request = read_request(stream).await;
                let _ = note.send(request);
            }
        });
        Self {
            url,
            requests,
            task,
        }
    }

    async fn next(&mut self) -> Request {
        broca_test_support::wait_for("a model request", self.requests.recv(), || {
            "no request".into()
        })
        .await
        .unwrap()
    }

    fn assert_no_request(&mut self) {
        assert!(self.requests.try_recv().is_err(), "a request was sent");
    }
}

async fn read_request(mut stream: TcpStream) -> Request {
    let mut bytes = Vec::new();
    loop {
        assert_ne!(stream.read_buf(&mut bytes).await.unwrap(), 0);
        let Some(end) = bytes.windows(4).position(|part| part == b"\r\n\r\n") else {
            continue;
        };
        let head = std::str::from_utf8(&bytes[..end]).unwrap();
        let length: usize = head
            .lines()
            .filter_map(|line| line.split_once(':'))
            .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
            .map_or(0, |(_, length)| length.trim().parse().unwrap());
        if bytes.len() < end + 4 + length {
            continue;
        }
        let path = head.split(' ').nth(1).unwrap().to_owned();
        let body = match length {
            0 => Value::Null,
            _ => serde_json::from_slice(&bytes[end + 4..]).unwrap(),
        };
        return Request { path, body, stream };
    }
}

impl Request {
    async fn open(mut self, answer: String) -> OpenResponse {
        let (first, rest) = answer.split_once("\n\n").unwrap();
        let head =
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n";
        let begun = format!("{head}{first}\n\n");
        self.stream.write_all(begun.as_bytes()).await.unwrap();
        OpenResponse {
            stream: self.stream,
            rest: rest.into(),
        }
    }

    /// Opens a final answer.
    async fn answering(self) -> OpenResponse {
        let delta = json!({"role": "assistant", "content": "done"});
        self.open(sites::chat(delta, "stop")).await
    }

    /// Opens an answer that calls a tool the run doesn't have. The run answers the call itself,
    /// so its next step is due at once.
    async fn calling_a_tool(self) -> OpenResponse {
        let call = json!({"index": 0, "id": "call", "type": "function",
            "function": {"name": "not_offered", "arguments": "{}"}});
        let delta = json!({"role": "assistant", "tool_calls": [call]});
        self.open(sites::chat(delta, "tool_calls")).await
    }

    /// Answers a read with `body`.
    async fn answer_json(mut self, status: u16, body: Value) {
        let body = body.to_string();
        let answer = format!(
            "HTTP/1.1 {status} Stand-in\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        self.stream.write_all(answer.as_bytes()).await.unwrap();
        self.stream.shutdown().await.unwrap();
    }

    /// Answers that the sign-in the request came with no longer works.
    async fn refuse_the_sign_in(mut self) {
        let answer = "HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
        self.stream.write_all(answer.as_bytes()).await.unwrap();
        self.stream.shutdown().await.unwrap();
    }

    fn texts(&self) -> Vec<&str> {
        let messages = self.body["messages"].as_array().unwrap();
        messages
            .iter()
            .filter_map(|message| message["content"].as_str())
            .collect()
    }
}

impl OpenResponse {
    async fn finish(mut self) {
        self.stream.write_all(self.rest.as_bytes()).await.unwrap();
        self.stream.shutdown().await.unwrap();
    }
}

/// A computer: its state root, its vault and its model list record.
struct Computer {
    root: PathBuf,
    vault: CapturingVaultDaemon,
    /// How long one read of the vault may take.
    vault_limit: Duration,
    sign_ins: Arc<broca_module_serve::account_routing::ListingCache>,
    /// Where the runs' spending is written, for the tests that read it.
    spending: Option<Arc<broca_store::SqliteStore>>,
}

/// The runner started on a [`Computer`].
struct Broca {
    registry: Arc<LineageRegistry>,
    runtime: Arc<StoreRuntime>,
    trust: Arc<TestTrust>,
}

fn session() -> broca_protocol::BindIdentity {
    broca_protocol::BindIdentity::new("/project", "test", "session")
}

impl Computer {
    async fn new(label: &str) -> Self {
        let root = fresh_vault_root(label);
        broca_owner_only::create_dir(root.join("state")).unwrap();
        broca_owner_only::create_dir(root.join("trust")).unwrap();
        let vault = CapturingVaultDaemon::start(&root).await;
        Self {
            root,
            vault,
            vault_limit: Duration::from_secs(2),
            sign_ins: listed_credentials([]),
            spending: None,
        }
    }

    fn state(&self) -> PathBuf {
        self.root.join("state")
    }

    async fn start(&self, url: &str, record: CatalogTrust) -> Broca {
        self.start_with(url, record, |executor, _| executor).await
    }

    async fn start_with<E: RunExecutor>(
        &self,
        url: &str,
        record: CatalogTrust,
        configure: impl FnOnce(LiveLoopExecutor, &Arc<TestTrust>) -> E,
    ) -> Broca {
        let trust = Arc::new(TestTrust::open(&self.root.join("trust"), record));
        let routing = Arc::new(RoutingClient::new(
            Arc::new(RefreshingRouting::default()),
            Default::default(),
        ));
        let executor = executor_with_vault_addressing(
            &self.root,
            &self.vault,
            self.vault_limit,
            self.sign_ins.clone(),
            supervised_broca_identity(),
        )
        .await
        .with_provider_overrides(runtime_overrides(url))
        .with_routing(routing)
        .with_catalog_trust(trust.reader.clone());
        let executor: Arc<dyn RunExecutor> = Arc::new(configure(executor, &trust));
        let state = self.state();
        let key = broca_session_store::keys::DeploymentKey::new(1, &[7; 32]);
        let runtime = StoreRuntime::open(&state, key, executor.clone(), Duration::from_secs(600));
        let mut runtime = runtime.await.unwrap();
        if let Some(index) = self.spending.clone() {
            runtime = runtime.with_billing(broca_module::store_billing::StoreBilling { index });
        }
        let runtime = Arc::new(runtime);
        let registry = LineageRegistry::new(Arc::new(DefaultOpener::new(
            Arc::new(broca_core::FileLeaseStore::new(state.join("leases"))),
            executor,
            Arc::new(StoreSlot::loaded(runtime.clone())),
        )));
        registry.enable_restart_resumes();
        Broca {
            registry: Arc::new(registry),
            runtime,
            trust,
        }
    }
}

impl Broca {
    async fn send(
        &self,
        id: &str,
        text: &str,
        delivery: broca_protocol::Delivery,
        order: Option<broca_protocol::DeliveryOrder>,
    ) -> SendOutcome {
        let request = json!({
            "model": {"provider_module_id": "deepseek", "model_id": "listed"},
            "input": [{"role": "user", "content": [{"type": "text", "text": text}]}],
            "auth": {"method": "apikey"},
        });
        self.registry
            .route_submission(
                &session(),
                broca_module::session_cmd::ActorSend {
                    opening_agent_id: None,
                    list_wait: Default::default(),
                    session_class: None,
                    retention: None,
                    stop_sequences_named: false,
                    conversation_key: None,
                    title: None,
                    run_id: Some(RunId(id.into())),
                    request: Box::new(serde_json::from_value(request).unwrap()),
                    kind: broca_module::executor::RunKind::FreshOrResume,
                    key: SendKey::SendId(id.into()),
                    skip_materialization: false,
                    delivery,
                    plan: None,
                    order: order.map(Box::new),
                },
            )
            .await
            .unwrap()
    }

    async fn start_run(&self, id: &str, text: &str) {
        let sent = self.send(id, text, broca_protocol::Delivery::Queue, None);
        let sent = sent.await;
        assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
    }

    /// The run's status once it has ended.
    async fn ended(&self, run: &str) -> Value {
        self.status_in(run, &["completed", "error"]).await
    }

    /// The run's status once it is in one of `states`.
    async fn status_in(&self, run: &str, states: &[&str]) -> Value {
        let session = &session();
        broca_test_support::wait_until("the run ends or pauses", || async {
            let status = self.registry.run_status(session, RunId(run.into()));
            // Refused for a moment while a restarted run is being taken up again.
            let status = status.await.map_err(|error| error.to_string())?;
            let status = serde_json::to_value(status).unwrap();
            match status["state"].as_str() {
                Some(state) if states.contains(&state) => Ok(status),
                _ => Err(status.to_string()),
            }
        })
        .await
    }

    /// The control units after `from` up to the end of `run`, each with its position.
    async fn units(&self, from: SubscribeFrom, run: &str) -> Vec<((u64, u32), Value)> {
        let (sink, mut events) = mpsc::channel(4096);
        self.registry
            .subscribe(&session(), from, sink)
            .await
            .unwrap();
        let mut units = Vec::new();
        broca_test_support::wait_for(
            "the run's end on the stream",
            async {
                loop {
                    let Delivery::Control(event) = events.recv().await.unwrap() else {
                        continue;
                    };
                    let Some(unit) = &event.1 else { continue };
                    let at = (event.0.wal_seq, event.0.sub_index);
                    units.push((at, serde_json::to_value(unit).unwrap()));
                    use broca_protocol::ControlUnit::RunFinished;
                    if matches!(unit, RunFinished { run_id: Some(id), .. } if id.0 == run) {
                        return;
                    }
                }
            },
            || "no end".into(),
        )
        .await;
        units
    }

    /// Everything a caller can read about `run`, the session's latest.
    async fn answers(&self, run: &str) -> Value {
        let status = self.ended(run).await;
        let session = &session();
        let result = self.registry.run_result(session, RunId(run.into()));
        let result = serde_json::to_value(result.await.unwrap()).unwrap();
        let scope = Default::default();
        let head = self.registry.head_for(session, None, &scope).await;
        let head = serde_json::to_value(head.unwrap()).unwrap();
        let units = self.units(SubscribeFrom::Start, run).await;
        json!({
            "status": status,
            "result": result,
            "last_run_state": head["last_run_state"],
            "last_run_error": head["last_run_error"],
            "units": units,
        })
    }

    async fn records(&self) -> Vec<Record> {
        let view = self.runtime.current_view(&session()).await.unwrap();
        let records = view.unwrap().open_log_records().await.unwrap();
        records.into_iter().map(|(_, record)| record).collect()
    }

    /// Stops cleanly, as a reboot does.
    async fn stop(self) {
        assert!(self.registry.stop_and_seal().await);
        assert!(self.trust.reader.close_after(&self.registry).await);
    }
}

fn verified(id: &str) -> CatalogTrust {
    record(CatalogTrustState::Verified, id, 4)
}

/// The error the runner contract's samples give a started run for `cause`.
fn sampled(cause: Option<&str>) -> Value {
    let samples: Value = serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/catalog-trust/catalog-withdrawn.json"
    ))
    .unwrap();
    let runs = samples["runs"].as_array().unwrap().iter();
    runs.filter(|case| case.get("send_status").is_none())
        .map(|case| &case["status"]["error"])
        .find(|error| error["cause"].as_str() == cause)
        .unwrap()
        .clone()
}

/// What `run` left in the log.
#[derive(Debug, Default, PartialEq)]
struct Journal {
    /// The trust id of its one start.
    trust_id: Option<String>,
    steps_started: usize,
    steps_ended: usize,
    /// The HTTP status of each attempt.
    attempts: Vec<Option<u32>>,
    ended_at_ms: Option<u64>,
}

fn journal(records: &[Record], run: &str) -> Journal {
    let mut journal = Journal::default();
    let mut starts = 0;
    for record in records {
        match record {
            Record::RunStart(start) if start.run_id == run => {
                starts += 1;
                journal.trust_id = stored_id(start).map(str::to_owned);
            }
            Record::StepStart(step) if step.run_id == run => journal.steps_started += 1,
            Record::StepEnd(step) if step.run_id == run => journal.steps_ended += 1,
            Record::Attempt(attempt) if attempt.run_id == run => {
                journal.attempts.push(attempt.http_status);
            }
            Record::RunEnd(end) if end.run_id == run => journal.ended_at_ms = end.ts_ms,
            Record::ConfigRefrozen(_) | Record::AuthRefrozen(_) => panic!("{record:?}"),
            _ => {}
        }
    }
    assert_eq!(starts, 1);
    journal
}

/// Every answer about a run that ended with `error` agrees on it, and on the wait it leaves its
/// caller: since the time the end was recorded, and with no time to retry at.
fn assert_ended_with(answers: &Value, error: &Value, since_ms: u64) {
    let awaits = json!({"party": "caller", "since_ms": since_ms});
    assert_ending_answers(answers, error, &awaits);
}

fn assert_ended_without_request(answers: &Value, error: &Value, since_ms: u64) {
    let mut projected = error.clone();
    projected["nothing_ran"] = json!(true);
    assert_ended_with(answers, &projected, since_ms);
}

fn assert_ending_answers(answers: &Value, error: &Value, awaits: &Value) {
    for reply in ["status", "result"] {
        assert_eq!(answers[reply]["state"], "error", "{answers}");
        assert_eq!(&answers[reply]["error"], error, "{answers}");
        assert_eq!(&answers[reply]["awaits"], awaits, "{answers}");
    }
    let mut summary = error.clone();
    summary.as_object_mut().unwrap().remove("message").unwrap();
    assert_eq!(answers["last_run_error"], summary, "{answers}");
    assert_eq!(&answers["last_run_state"]["awaits"], awaits, "{answers}");
    let [.., failed, finished] = answers["units"].as_array().unwrap().as_slice() else {
        panic!("{answers}");
    };
    let mut event = error.clone();
    event.as_object_mut().unwrap().remove("nothing_ran");
    assert_eq!(failed[1]["error"], event, "{answers}");
    assert_eq!(&failed[1]["awaits"], awaits, "{answers}");
    assert_eq!(&finished[1]["awaits"], awaits, "{answers}");
}

/// The usage of one answer, as [`sites::chat`] reports it.
fn assert_one_answers_usage(status: &Value) {
    let usage = &status["usage"];
    assert_eq!(usage["steps"], 1, "{status}");
    assert_eq!(usage["input_tokens"], 1, "{status}");
    assert_eq!(usage["output_tokens"], 1, "{status}");
}

#[tokio::test]
async fn a_started_run_ends_while_the_withdrawal_write_is_stalled() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::a_started_run_ends_while_the_withdrawal_write_is_stalled",
    ) {
        return;
    }
    let _list = install_catalog(list(Some(A), 1111));
    let computer = Computer::new("withdrawal-write-stalled-started").await;
    let mut model = Model::start().await;
    let broca = computer.start(&model.url, verified(A)).await;
    broca.start_run("r1", "hello").await;
    let answer = model.next().await.calling_a_tool().await;
    let (staged, release) = hold_withdrawal(&broca.trust);
    broca.trust.hold_clock();
    reread(&broca.trust, withdrawn());
    answer.finish().await;
    broca_test_support::wait_for(
        "the stalled withdrawal write",
        staged.notified(),
        String::new,
    )
    .await;
    assert!(
        !broca
            .records()
            .await
            .iter()
            .any(|record| matches!(record, Record::RunEnd(end) if end.run_id == "r1")),
        "the run ended before its save budget"
    );
    broca.trust.advance_past_save_budget();
    let live = broca_test_support::wait_for(
        "the started run to end at its save budget",
        broca.answers("r1"),
        String::new,
    )
    .await;
    assert_one_answers_usage(&live["status"]);
    let seen = journal(&broca.records().await, "r1");
    assert_ended_with(&live, &sampled(None), seen.ended_at_ms.unwrap());
    assert_eq!(
        (seen.steps_started, seen.steps_ended, seen.attempts),
        (1, 1, vec![Some(200)])
    );
    model.assert_no_request();
    broca.trust.release_clock();
    release.send(()).unwrap();
    broca.trust.before_save(|_| Ok(()));
    broca.stop().await;
}

/// The model list stops being usable while the first answer is still coming in. The answer is
/// kept and paid for, the request after it is never made, and every surface gives the reason:
/// live, to a subscriber that comes back with a cursor from before the end, and after a restart.
#[tokio::test]
async fn a_list_that_goes_between_two_steps_ends_the_run_with_its_cause() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::a_list_that_goes_between_two_steps_ends_the_run_with_its_cause",
    ) {
        return;
    }
    let _list = install_catalog(list(Some(A), 1111));
    for (name, next, cause) in [
        ("withdrawn", Some(withdrawn()), None),
        ("replaced", Some(verified(B)), Some("model_list_replaced")),
        ("unreadable", None, Some("trust_record_unreadable")),
    ] {
        let computer = Computer::new(&format!("ending-{name}")).await;
        let mut model = Model::start().await;
        let broca = computer.start(&model.url, verified(A)).await;
        broca.start_run("r1", "hello").await;
        let answer = model.next().await.calling_a_tool().await;
        turn(&broca.trust, next.clone());
        answer.finish().await;

        let live = broca.answers("r1").await;
        model.assert_no_request();
        assert_one_answers_usage(&live["status"]);
        let seen = journal(&broca.records().await, "r1");
        assert_ended_with(&live, &sampled(cause), seen.ended_at_ms.unwrap());
        capture_sample(&format!("started-{name}"), &live);
        let expected = Journal {
            trust_id: Some(A.into()),
            steps_started: 1,
            steps_ended: 1,
            attempts: vec![Some(200)],
            ended_at_ms: seen.ended_at_ms,
        };
        assert_eq!(seen, expected, "{name}");

        let units = broca.units(SubscribeFrom::Start, "r1").await;
        let read = units
            .iter()
            .position(|(_, unit)| unit.to_string().contains("not_offered"))
            .unwrap();
        let (wal_seq, sub_index) = units[read].0;
        let from = SubscribeFrom::After { wal_seq, sub_index };
        assert_eq!(broca.units(from, "r1").await, units[read + 1..], "{name}");

        broca.stop().await;
        let record = next.unwrap_or_else(|| verified(A));
        let broca = computer.start(&model.url, record).await;
        assert_eq!(broca.answers("r1").await, live, "{name}");
        model.assert_no_request();
        broca.stop().await;
        computer.vault.assert_healthy();
    }
}

/// While its list is current a run goes on, on the settings it froze, also when a newer copy of
/// the same list has others.
#[tokio::test]
async fn a_run_goes_on_with_its_own_settings_while_its_list_is_current() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::a_run_goes_on_with_its_own_settings_while_its_list_is_current",
    ) {
        return;
    }
    let _list = install_catalog(list(Some(A), 1111));
    let computer = Computer::new("ending-current").await;
    let mut model = Model::start().await;
    let broca = computer.start(&model.url, verified(A)).await;
    broca.start_run("r1", "hello").await;
    let first = model.next().await;
    assert_eq!(first.body["max_tokens"], 1111);
    let answer = first.calling_a_tool().await;
    let _newer = install_catalog(list(Some(A), 2222));
    broca.trust.expire_permission();
    answer.finish().await;
    let second = model.next().await;
    assert_eq!(second.body["max_tokens"], 1111);
    second.answering().await.finish().await;
    assert_eq!(broca.ended("r1").await["state"], "completed");
    let seen = journal(&broca.records().await, "r1");
    assert_eq!(seen.attempts, [Some(200), Some(200)]);
    broca.stop().await;
}

/// A withdrawal says nothing about a request that was sent before it.
#[tokio::test]
async fn a_final_answer_still_coming_in_completes_its_run_after_a_withdrawal() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::a_final_answer_still_coming_in_completes_its_run_after_a_withdrawal",
    ) {
        return;
    }
    let _list = install_catalog(list(Some(A), 1111));
    let computer = Computer::new("ending-final").await;
    let mut model = Model::start().await;
    let broca = computer.start(&model.url, verified(A)).await;
    broca.start_run("r1", "hello").await;
    let answer = model.next().await.answering().await;
    turn(&broca.trust, Some(withdrawn()));
    answer.finish().await;
    let status = broca.ended("r1").await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_one_answers_usage(&status);
    let seen = journal(&broca.records().await, "r1");
    assert_eq!((seen.steps_ended, seen.attempts), (1, vec![Some(200)]));
    model.assert_no_request();
    broca.stop().await;
}

/// A steer and a queued send that may join the running run are taken as ever, though the list is
/// already gone. The run ends before either is placed: the steer is reported as undelivered, and
/// the queued send still waits its turn. The next run then carries the words of both once.
#[tokio::test]
async fn messages_waiting_for_a_step_that_may_not_start_reach_the_next_run_once() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::messages_waiting_for_a_step_that_may_not_start_reach_the_next_run_once",
    ) {
        return;
    }
    use broca_protocol::Delivery::{Queue, Steer};
    for replaced in [false, true] {
        let _list = install_catalog(list(Some(A), 1111));
        let computer = Computer::new(&format!("ending-steer-{replaced}")).await;
        let mut model = Model::start().await;
        let broca = computer.start(&model.url, verified(A)).await;
        broca.start_run("r1", "hello").await;
        let answer = model.next().await.answering().await;
        let _newer = install_catalog(list(Some(if replaced { B } else { A }), 2222));
        turn(&broca.trust, Some(verified(if replaced { B } else { A })));

        let steer = broca.send("steer", "steered", Steer, None).await;
        assert!(
            matches!(&steer, SendOutcome::Active { run_id, .. } if run_id.0 == "r1"),
            "{steer:?}"
        );
        let order = serde_json::from_value(json!({"modes": ["steer", "idle_start"]})).unwrap();
        let queued = broca.send("r2", "queued", Queue, Some(order)).await;
        assert!(matches!(queued, SendOutcome::Pending { .. }), "{queued:?}");
        answer.finish().await;

        // The run's own next step while its list is current, else the queued send's run.
        let next = model.next().await;
        assert_eq!(next.texts(), ["hello", "done", "steered", "queued"]);
        let (run, limit) = if replaced { ("r2", 2222) } else { ("r1", 1111) };
        assert_eq!(next.body["max_tokens"], limit);
        next.answering().await.finish().await;
        broca.ended(run).await;
        let first = broca.ended("r1").await;
        if replaced {
            assert_eq!(first["error"], sampled(Some("model_list_replaced")));
            assert_eq!(first["undelivered_steers"], json!(["steer"]), "{first}");
            assert_eq!(journal(&broca.records().await, "r1").steps_started, 1);
        } else {
            assert_eq!(first["state"], "completed", "{first}");
            assert_eq!(first["undelivered_steers"], json!([]), "{first}");
        }
        model.assert_no_request();

        broca.start_run("r3", "again").await;
        let later = model.next().await;
        let texts = ["hello", "done", "steered", "queued", "done", "again"];
        assert_eq!(later.texts(), texts);
        later.answering().await.finish().await;
        broca.ended("r3").await;
        broca.stop().await;
    }
}

/// The run is asked to stop at the next step boundary, and its list is withdrawn before it gets
/// there. It ends cancelled, as its caller asked, and names no error.
#[tokio::test]
async fn a_run_cancelled_for_the_boundary_where_its_list_is_gone_ends_cancelled() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::a_run_cancelled_for_the_boundary_where_its_list_is_gone_ends_cancelled",
    ) {
        return;
    }
    let _list = install_catalog(list(Some(A), 1111));
    let computer = Computer::new("ending-cancelled").await;
    let mut model = Model::start().await;
    let broca = computer.start(&model.url, verified(A)).await;
    broca.start_run("r1", "hello").await;
    let answer = model.next().await.calling_a_tool().await;
    let boundary = broca_records::record::RunCancelAt::StepBoundary;
    let (registry, run) = (&broca.registry, RunId("r1".into()));
    let cancel = registry.route_cancel_at(&session(), run, boundary).await;
    let cancel = cancel.unwrap();
    assert!(
        matches!(cancel, broca_module::session_cmd::CancelOutcome::Ack),
        "{cancel:?}"
    );
    turn(&broca.trust, Some(withdrawn()));
    answer.finish().await;

    let states = ["cancelled", "completed", "error"];
    let status = broca.status_in("r1", &states).await;
    assert_eq!(status["state"], "cancelled", "{status}");
    assert!(status.get("error").is_none(), "{status}");
    assert_one_answers_usage(&status);
    assert_eq!(journal(&broca.records().await, "r1").steps_started, 1);
    model.assert_no_request();
    broca.stop().await;
}

/// The runner drains for a restart while an answer is still coming in, and the list is withdrawn
/// too. A steer waits for a next step, so the run would go on. It pauses for the restart at that
/// boundary, and ends for its list only after it, with the steer reported as undelivered.
#[tokio::test]
async fn a_draining_runner_leaves_a_run_whose_list_is_gone_to_the_restart() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::a_draining_runner_leaves_a_run_whose_list_is_gone_to_the_restart",
    ) {
        return;
    }
    let _list = install_catalog(list(Some(A), 1111));
    let computer = Computer::new("ending-drained").await;
    let mut model = Model::start().await;
    let broca = computer.start(&model.url, verified(A)).await;
    broca.start_run("r1", "hello").await;
    let answer = model.next().await.answering().await;
    let steer = broca.send("steer", "steered", broca_protocol::Delivery::Steer, None);
    let steer = steer.await;
    assert!(matches!(steer, SendOutcome::Active { .. }), "{steer:?}");
    broca.registry.begin_accepting_drain(u64::MAX);
    turn(&broca.trust, Some(withdrawn()));
    answer.finish().await;
    let states = ["paused", "completed", "error"];
    let status = broca.status_in("r1", &states).await;
    assert_eq!(status["state"], "paused", "{status}");
    let paused = broca.records().await;
    assert!(
        paused
            .iter()
            .any(|record| matches!(record, Record::Pause(pause)
            if pause.reason == broca_protocol::PauseReason::Restart)),
        "{status}"
    );
    assert!(journal(&paused, "r1").ended_at_ms.is_none());
    broca.stop().await;

    let broca = computer.start(&model.url, withdrawn()).await;
    broca.registry.actor_for(&session()).await.unwrap();
    let answers = broca.answers("r1").await;
    let seen = journal(&broca.records().await, "r1");
    assert_ended_with(&answers, &sampled(None), seen.ended_at_ms.unwrap());
    let status = &answers["status"];
    assert_eq!(status["undelivered_steers"], json!(["steer"]), "{status}");
    assert_eq!((seen.steps_started, seen.steps_ended), (1, 1));
    model.assert_no_request();
    broca.stop().await;
}

/// A run has answered one step when its computer goes down in the second one. When it is back, an
/// older Model Catalog answers, which has no trust record. A run frozen from a list with an id
/// ends, keeping its settings and usage. One without an id goes on with its own settings.
#[tokio::test]
async fn an_older_catalog_after_a_restart_ends_only_a_run_whose_list_had_an_id() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::an_older_catalog_after_a_restart_ends_only_a_run_whose_list_had_an_id",
    ) {
        return;
    }
    for id in [Some(A), None] {
        let _list = install_catalog(list(id, 1111));
        let computer = Computer::new(&format!("ending-older-{}", id.is_some())).await;
        let mut model = Model::start().await;
        let broca = computer.start(&model.url, verified(A)).await;
        if id.is_none() {
            broca.trust.answer_legacy();
        }
        let cut = stopped_in_the_second_step(broca, &mut model).await;
        drop(cut);

        let _older = install_catalog(list(None, 2222));
        // The first record is replaced by the older catalog's answer before anything reads it.
        let broca = computer.start(&model.url, verified(A)).await;
        broca.trust.answer_legacy();
        broca.registry.actor_for(&session()).await.unwrap();
        if id.is_none() {
            let next = model.next().await;
            assert_eq!(next.body["max_tokens"], 1111);
            next.answering().await.finish().await;
            assert_eq!(broca.ended("r1").await["state"], "completed");
        } else {
            assert_replaced(&broca, &mut model).await;
        }
        broca.stop().await;
    }
}

/// The same run, whose session comes from another computer with a model list of its own.
#[tokio::test]
async fn an_unfinished_run_from_another_computers_list_ends_as_replaced() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::an_unfinished_run_from_another_computers_list_ends_as_replaced",
    ) {
        return;
    }
    let _theirs = install_catalog(list(Some(A), 1111));
    let mut model = Model::start().await;
    let theirs = Computer::new("ending-moved-from").await;
    let broca = theirs.start(&model.url, verified(A)).await;
    drop(stopped_in_the_second_step(broca, &mut model).await);

    let ours = Computer::new("ending-moved-to").await;
    copy(&theirs.state(), &ours.state());
    let _ours = install_catalog(list(Some(B), 2222));
    let broca = ours.start(&model.url, verified(B)).await;
    broca.registry.actor_for(&session()).await.unwrap();
    assert_replaced(&broca, &mut model).await;
    broca.stop().await;
}

/// Runs r1 to its second request and stops the runner there. The unanswered request is returned.
async fn stopped_in_the_second_step(broca: Broca, model: &mut Model) -> Request {
    broca.start_run("r1", "hello").await;
    model.next().await.calling_a_tool().await.finish().await;
    let cut = model.next().await;
    broca.stop().await;
    cut
}

/// r1, resumed after a restart, ended without another request, with what it had.
async fn assert_replaced(broca: &Broca, model: &mut Model) {
    let answers = broca.answers("r1").await;
    model.assert_no_request();
    assert_one_answers_usage(&answers["status"]);
    let records = broca.records().await;
    let seen = journal(&records, "r1");
    let error = sampled(Some("model_list_replaced"));
    assert_ended_with(&answers, &error, seen.ended_at_ms.unwrap());
    assert_eq!(seen.trust_id.as_deref(), Some(A));
    assert_eq!(seen.steps_ended, 1);
    assert_eq!(seen.attempts[0], Some(200));
    let history = answers["units"].to_string();
    assert!(history.contains("not_offered"), "{answers}");
}

fn copy(from: &Path, to: &Path) {
    for entry in std::fs::read_dir(from).unwrap() {
        let path = entry.unwrap().path();
        let target = to.join(path.file_name().unwrap());
        if path.is_dir() {
            broca_owner_only::create_dir(&target).unwrap();
            copy(&path, &target);
        } else {
            std::fs::copy(&path, &target).unwrap();
        }
    }
}
