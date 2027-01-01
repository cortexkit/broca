//! What callers read about work that ended because its model list may not be used, from the
//! records the actor itself writes: a queued send refused when its run was due, and a run that
//! had already started. Every surface must agree, live and after the session is opened again.

use std::{path::PathBuf, sync::Arc};

use broca_core::{run::CatalogWithdrawn, RunError};
use broca_protocol::{ControlUnit, RunId};
use broca_records::floor::{read_floor, CATALOG_TRUST_FEATURE, FEATURE_FLOOR_FILENAME};
use broca_session_loop::parts::{MemoryParts, SharedParts};
use broca_session_store::{
    backend::{LocalBackend, SessionAddr},
    record::{QueueEnd, Record, Retraction},
    session::Session,
};
use cortexkit_role_llm_runner::errors::{self, causes};
use serde_json::{json, Value};
use tokio::{sync::mpsc, task::JoinHandle};

use super::{actor_read, held_back_request::units, subscribe_actor};
use crate::{
    actor::{SendKey, SendOutcome},
    serve::admission_refusal::no_catalog_error,
    store_actor::{
        tests::{self, Commands, LoopExecutor},
        StoreActor,
    },
    store_reads::StoreReadRequest,
};

type Stored = Session<&'static LocalBackend>;

/// The actor's clock, which dates the end of a send that never ran.
const NOW: u64 = 1_790_000_000_000;

/// A session on disk in a state root of its own, with the executor its runs use.
struct Rig {
    root: PathBuf,
    backend: &'static LocalBackend,
    executor: Arc<LoopExecutor>,
    parts: SharedParts,
}

impl Rig {
    fn new(name: &str, executor: LoopExecutor) -> Self {
        let root = broca_test_support::scratch_root().join(format!("catalog-withdrawn-{name}"));
        std::fs::create_dir_all(&root).unwrap();
        let backend = LocalBackend::for_state_root(root.join("sessions"), &root);
        Self {
            backend: Box::leak(Box::new(backend)),
            root,
            executor: Arc::new(executor),
            parts: SharedParts::new(Box::new(MemoryParts::default())),
        }
    }

    async fn create(&self) -> (Commands, JoinHandle<Stored>) {
        let addr = SessionAddr(tests::ADDR.into());
        let (triple, deployment) = (tests::triple(), tests::deployment());
        let session = Session::create(self.backend, addr, triple, &deployment, false).await;
        self.serve(session.unwrap())
    }

    async fn reopen(&self) -> (Commands, JoinHandle<Stored>) {
        let addr = SessionAddr(tests::ADDR.into());
        let (triple, deployment) = (tests::triple(), tests::deployment());
        let session = Session::load(self.backend, addr, &triple, &deployment).await;
        self.serve(session.unwrap())
    }

    fn serve(&self, session: Stored) -> (Commands, JoinHandle<Stored>) {
        let backend = self.backend;
        let actor = StoreActor::new(
            tests::bind(),
            session,
            self.executor.clone(),
            Box::new(self.parts.clone()),
        )
        .with_readers(Arc::new(move || backend))
        .with_clock(Arc::new(|| NOW));
        let (commands, receive) = mpsc::unbounded_channel();
        let served = tokio::spawn(actor.serve(receive));
        (Commands::over(commands, backend), served)
    }

    /// Whether the session's head and its state root say that an older build can't read them.
    fn needs_catalog_trust(&self, session: &Stored) -> (bool, bool) {
        let head = &session.head().features;
        let floor = read_floor(&self.root.join(FEATURE_FLOOR_FILENAME)).unwrap();
        (
            head.iter().any(|name| name == CATALOG_TRUST_FEATURE),
            floor.contains(CATALOG_TRUST_FEATURE),
        )
    }
}

/// Everything the actor answers about `run`, the session's latest, and its last control units.
async fn surfaces(commands: &Commands, run: &str) -> Value {
    let id = || RunId(run.into());
    let status = actor_read(commands, StoreReadRequest::RunStatus(id())).await;
    let result = actor_read(commands, StoreReadRequest::RunResult(id())).await;
    let head = actor_read(commands, StoreReadRequest::Head).await;
    let units = units(&mut subscribe_actor(commands).await, run).await;
    let [.., error @ ControlUnit::Error { .. }, finished] = units.as_slice() else {
        panic!("the run ends with its error: {units:?}");
    };
    json!({
        "status": status,
        "result": result,
        "last_run_state": head["last_run_state"],
        "last_run_error": head["last_run_error"],
        "error": error,
        "finished": finished,
    })
}

/// Every surface reports `error`, waiting on the caller since `since_ms`, and names no time to
/// retry at.
fn assert_reports(seen: &Value, error: &Value, since_ms: u64, nothing_ran: bool) {
    let published = serde_json::from_value(error.clone()).unwrap();
    let awaits = serde_json::to_value(errors::ending_awaits(&published, since_ms)).unwrap();
    assert_eq!(awaits, json!({"party": "caller", "since_ms": since_ms}));
    let mut projected = error.clone();
    if nothing_ran {
        projected["nothing_ran"] = json!(true);
    }
    for reply in ["status", "result"] {
        assert_eq!(seen[reply]["state"], "error", "{seen}");
        assert_eq!(seen[reply]["error"], projected, "{seen}");
    }
    assert_eq!(&seen["error"]["error"], error, "{seen}");
    for reply in ["status", "result", "last_run_state", "error", "finished"] {
        assert_eq!(seen[reply]["awaits"], awaits, "{reply}: {seen}");
    }
    // The head leaves out the message and repeats everything else.
    let mut summary = projected;
    summary.as_object_mut().unwrap().remove("message").unwrap();
    assert_eq!(seen["last_run_error"], summary, "{seen}");
}

/// The run errors of the contract's samples whose send ran, or of those whose send never did.
fn sampled(ran: bool) -> Vec<Value> {
    let file = cortexkit_role_llm_runner::vectors::file("catalog-withdrawn.json").unwrap();
    let vectors: Value = serde_json::from_str(file).unwrap();
    let runs = vectors["runs"].as_array().unwrap().iter();
    runs.filter(|case| case.get("send_status").is_none() == ran)
        .map(|case| case["status"]["error"].clone())
        .collect()
}

fn retraction(records: Vec<(u64, Record)>) -> Retraction {
    let mut found = records.into_iter().filter_map(|(_, record)| match record {
        Record::Retraction(retraction) => Some(retraction),
        Record::RunStart(_) | Record::SendEnded(_) => panic!("{record:?}"),
        _ => None,
    });
    let retraction = found.next().unwrap();
    assert!(found.next().is_none(), "one record ends the send");
    retraction
}

/// Refuses the run of a queued send with `refusal`.
async fn refuse_a_due_turn(name: &str, refusal: RunError) -> (Rig, Commands, JoinHandle<Stored>) {
    let mut executor = tests::executor(vec![], None);
    executor.admission_error = Some(refusal);
    let rig = Rig::new(name, executor);
    let (commands, served) = rig.create().await;
    let answer = tests::send_idle_start(&commands, "r1", tests::untooled("hello"), None);
    assert!(matches!(answer.await.unwrap(), SendOutcome::Pending { .. }));
    tests::idle(&commands).await;
    (rig, commands, served)
}

/// A send whose own run is refused for its model list gets that refusal back, cause included,
/// through the registry that serves it. Nothing of it is kept, so its id is free again.
#[tokio::test]
async fn a_direct_send_refused_for_its_model_list_keeps_its_code_and_cause() {
    use crate::serve::{SendRequest, ServeError, ServeHandler as _};
    use crate::store_open::{StoreRuntime, StoreSlot};

    for cause in [None, Some(causes::TRUST_RECORD_UNREADABLE)] {
        let refusal = CatalogWithdrawn {
            cause: cause.map(str::to_owned),
        };
        let mut executor = tests::executor(vec![], None);
        executor.admission_error = Some(RunError::CatalogWithdrawn(refusal.clone()));
        let Rig { root, executor, .. } = Rig::new(&format!("direct-{}", cause.is_some()), executor);
        let idle = std::time::Duration::from_secs(600);
        let runtime = StoreRuntime::open(&root, tests::deployment(), executor.clone(), idle);
        let slot = Arc::new(StoreSlot::loaded(Arc::new(runtime.await.unwrap())));
        let leases = Arc::new(broca_core::FileLeaseStore::new(root.join("leases")));
        let opener = crate::opener::DefaultOpener::new(leases, executor, slot);
        let registry = crate::registry::LineageRegistry::new(Arc::new(opener));
        let session = broca_protocol::BindIdentity::new(root.join("project"), "runner", "direct");
        for _ in 0..2 {
            let sent = registry.send(SendRequest {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: None,
                retention: None,
                conversation_key: None,
                session: session.clone(),
                run_id: Some(RunId("r1".into())),
                send_id: Some("r1".into()),
                title: None,
                request: Box::new(tests::untooled("hello")),
                skip_materialization: false,
                kind: crate::executor::RunKind::FreshOrResume,
                delivery: broca_protocol::Delivery::Queue,
                stop_sequences_named: false,
                plan: None,
                order: None,
            });
            match sent.await {
                Err(ServeError::CatalogWithdrawn(answered)) => assert_eq!(answered, refusal),
                other => panic!("{other:?}"),
            }
        }
        let status = registry.run_status(&session, RunId("r1".into())).await;
        let status = serde_json::to_value(status.unwrap()).unwrap();
        assert_eq!(status["state"], "unknown", "{status}");
        assert!(registry.stop_and_seal().await);
    }
}

/// A send refused when its run is due ends undelivered in the one record that also holds its
/// run's error and the time every surface shows.
#[tokio::test]
async fn a_due_turn_refused_for_its_model_list_reports_its_cause_everywhere() {
    let [withdrawn, refresh_failed] = sampled(false).try_into().unwrap();
    let unreadable = json!({
        "class": "transient",
        "message": "The model list could not be checked. Nothing was sent.",
        "provider_code": "catalog_withdrawn",
        "cause": "trust_record_unreadable",
    });
    for (name, cause, error) in [
        ("withdrawn", None, withdrawn),
        (
            "refresh",
            Some(causes::MODEL_LIST_REFRESH_FAILED),
            refresh_failed,
        ),
        (
            "unreadable",
            Some(causes::TRUST_RECORD_UNREADABLE),
            unreadable,
        ),
    ] {
        let refusal = RunError::CatalogWithdrawn(CatalogWithdrawn {
            cause: cause.map(str::to_owned),
        });
        let (rig, commands, served) = refuse_a_due_turn(name, refusal).await;
        let live = surfaces(&commands, "r1").await;
        assert_reports(&live, &error, NOW, true);
        drop(commands);
        let session = served.await.unwrap();
        assert!(session.operations.queue.is_empty());
        assert_eq!(
            retraction(session.open_log_records().await.unwrap()),
            Retraction {
                submission_id: "sub-r1".into(),
                failure: Some(json!({"run_id": "r1", "error": error})),
                ended: Some(QueueEnd {
                    reason: json!({"kind": "catalog_withdrawn"}),
                    at_ms: NOW,
                }),
            }
        );
        assert_eq!(rig.needs_catalog_trust(&session), (true, true));
        drop(session);

        let (commands, served) = rig.reopen().await;
        assert_eq!(surfaces(&commands, "r1").await, live, "{name}");
        drop(commands);
        served.await.unwrap();
    }
}

/// Every other refusal of a due turn is written as before, so an older build can still read the
/// session and its state root.
#[tokio::test]
async fn a_due_turn_refused_for_anything_else_keeps_its_record() {
    // One that waiting can't help, because a due turn waits minutes for any other.
    let refusal = RunError::WaitingCantHelp("no model catalog".into());
    let (rig, commands, served) = refuse_a_due_turn("no-catalog-due", refusal).await;
    let status = actor_read(&commands, StoreReadRequest::RunStatus(RunId("r1".into()))).await;
    assert!(status.get("awaits").is_none(), "{status}");
    drop(commands);
    let session = served.await.unwrap();
    let error = json!({
        "class": "transient",
        "message": "transient admission failure: broca could not start a run for your message \
                    right now. Try again.",
        "provider_code": "transient",
    });
    assert_eq!(status["error"], error);
    assert_eq!(
        retraction(session.open_log_records().await.unwrap()),
        Retraction {
            submission_id: "sub-r1".into(),
            failure: Some(json!({"run_id": "r1", "error": error})),
            ended: None,
        }
    );
    assert_eq!(rig.needs_catalog_trust(&session), (false, false));
    // A run already going that finds no catalog ends with this same error.
    assert_eq!(serde_json::to_value(no_catalog_error()).unwrap(), error);
}

/// A run stopped before its next request reports the reason it was stopped for, since the time
/// its end recorded.
#[tokio::test]
async fn a_started_run_reports_the_cause_that_ended_it_everywhere() {
    let mut cases = sampled(true);
    let causes: Vec<_> = cases.iter().map(|error| error["cause"].as_str()).collect();
    assert_eq!(
        causes,
        [
            None,
            Some(causes::MODEL_LIST_REPLACED),
            Some(causes::TRUST_RECORD_UNREADABLE)
        ]
    );
    cases.push(serde_json::to_value(no_catalog_error()).unwrap());
    for (index, error) in cases.into_iter().enumerate() {
        let executor = tests::executor(vec![], None);
        *executor.next_readiness_error.lock().unwrap() =
            Some(serde_json::from_value(error.clone()).unwrap());
        let rig = Rig::new(&format!("started-{index}"), executor);
        let (commands, served) = rig.create().await;
        let sent = tests::send_with(&commands, "r1", tests::request("hello"), SendKey::Minted);
        assert!(matches!(sent.await, SendOutcome::Active { .. }));
        tests::idle(&commands).await;
        let live = surfaces(&commands, "r1").await;
        drop(commands);
        let session = served.await.unwrap();
        let records = session.open_log_records().await.unwrap();
        let ended = records.iter().find_map(|(_, record)| match record {
            Record::RunEnd(end) => end.ts_ms,
            _ => None,
        });
        assert_reports(&live, &error, ended.unwrap(), false);
        drop(session);

        let (commands, served) = rig.reopen().await;
        assert_eq!(surfaces(&commands, "r1").await, live, "{error}");
        drop(commands);
        served.await.unwrap();
    }
}
