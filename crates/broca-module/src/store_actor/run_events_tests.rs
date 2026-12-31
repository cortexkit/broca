//! The run events a session in the session store hands its run-event sink.

use std::sync::{Arc, Mutex};

use broca_protocol::run_events::{RunEvent, RunEventDetail, StructuredOutputStatus};
use broca_protocol::{BindIdentity, RunFinishReason, RunId};
use broca_session_loop::parts::{MemoryParts, SharedParts};
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::session::{AppendWait, Session};
use tokio::sync::{mpsc, Notify};

use super::tests::{
    auth_failure, bind, deployment, executor, idle, request, send, send_as, text_step, triple,
    Commands, LoopExecutor, ADDR,
};
use super::StoreActor;
use crate::actor::{SendKey, SendOutcome};
use crate::store_run_events::RunEventSink;
use broca_store::bus_events::RunEventStore as _;

/// One call of the sink: the events of one durable batch.
struct Handed {
    epoch: String,
    through: u64,
    events: Vec<RunEvent>,
}

#[derive(Default)]
struct Recorded(Mutex<Vec<Handed>>);

impl RunEventSink for Recorded {
    fn durable(
        &self,
        session: &BindIdentity,
        epoch: &str,
        through: u64,
        events: Vec<RunEvent>,
    ) -> Option<AppendWait> {
        assert_eq!(session, &bind());
        self.0.lock().unwrap().push(Handed {
            epoch: epoch.to_owned(),
            through,
            events,
        });
        None
    }
}

/// A store actor over a new session in memory, handing its run events to `sink`.
async fn actor(
    executor: LoopExecutor,
    sink: Arc<dyn RunEventSink>,
) -> (
    Commands,
    tokio::task::JoinHandle<Session<&'static MemoryBackend>>,
) {
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let session = Session::create(
        backend,
        SessionAddr(ADDR.into()),
        triple(),
        &deployment(),
        false,
    )
    .await
    .unwrap();
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let actor = StoreActor::new(bind(), session, Arc::new(executor), Box::new(parts))
        .with_readers(Arc::new(move || backend))
        .with_run_events(sink);
    let (commands, receiver) = mpsc::unbounded_channel();
    let served = tokio::spawn(actor.serve(receiver));
    (Commands::over(commands, backend), served)
}

/// The kind of the record at each of `seqs`, as the session stores it.
async fn kinds(session: &Session<&'static MemoryBackend>, seqs: &[u64]) -> Vec<&'static str> {
    let last = session.next_seq() - 1;
    let log = session.from_log_holding(1, last).await.unwrap();
    seqs.iter()
        .map(|seq| {
            log.records
                .iter()
                .find(|(at, _)| at == seq)
                .map(|(_, record)| record.name())
                .unwrap_or("absent")
        })
        .collect()
}

async fn first_mid(session: &Session<&'static MemoryBackend>) -> String {
    session
        .records_from(1)
        .await
        .unwrap()
        .into_iter()
        .find_map(|(_, record)| match record {
            broca_session_store::record::Record::EntryFacts(facts) => Some(facts.mid.clone()),
            _ => None,
        })
        .unwrap()
}

/// A run with a steer hands, once each record is durable, `run.started` at its start,
/// `run.steer_consumed` at the step that places the steer, and `run.ended` at its end, each
/// with the record's own seq and the session's incarnation as its epoch.
#[tokio::test]
async fn a_run_hands_its_events_once_their_records_are_durable() {
    let gate = Arc::new(Notify::new());
    let sink = Arc::new(Recorded::default());
    let (commands, served) = actor(
        executor(
            vec![text_step("a1", "hello"), text_step("a2", "again")],
            Some(Arc::clone(&gate)),
        ),
        Arc::clone(&sink) as Arc<dyn RunEventSink>,
    )
    .await;
    assert!(matches!(
        send(&commands, "r1", "first").await,
        SendOutcome::Active { .. }
    ));
    assert_eq!(
        send_as(
            &commands,
            "r-steer",
            request("steered"),
            SendKey::SendId("steer-1".into()),
            broca_protocol::Delivery::Steer
        )
        .await,
        SendOutcome::Active {
            run_id: RunId("r1".into()),
            delivered: None
        }
    );
    gate.notify_one();
    gate.notify_one();
    idle(&commands).await;
    drop(commands);
    let session = served.await.unwrap();

    let handed = std::mem::take(&mut *sink.0.lock().unwrap());
    let epoch: String = session
        .head()
        .incarnation
        .0
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    let mut events = Vec::new();
    let mut through = 0;
    for batch in &handed {
        assert_eq!(
            batch.epoch, epoch,
            "every batch names the session's incarnation"
        );
        assert!(batch.through >= through, "batches arrive in seq order");
        through = batch.through;
        for event in &batch.events {
            assert!(
                event.seq <= batch.through,
                "an event is handed only once its record is durable"
            );
            events.push(event.clone());
        }
    }
    assert_eq!(
        through,
        session.next_seq() - 1,
        "the last batch reaches the end"
    );
    let details: Vec<RunEventDetail> = events.iter().map(|e| e.detail.clone()).collect();
    assert_eq!(
        details,
        [
            RunEventDetail::Started {
                session: Some(bind().session),
                start_mid: Some(first_mid(&session).await),
                system_mid: None,
            },
            RunEventDetail::SteerConsumed {
                step: 2,
                consumed: 1,
                send_ids: vec!["steer-1".into()],
                truncated: false,
            },
            RunEventDetail::Ended {
                terminal: RunFinishReason::Completed,
                error_class: None,
                structured_output: Some(StructuredOutputStatus::Absent),
            },
        ]
    );
    let session_ref = broca_core::session_refs::agent_session_ref(&bind());
    for event in &events {
        assert_eq!(event.run_id, "r1");
        assert_eq!(event.session_ref, session_ref);
        assert!(event.at_ms > 0);
    }
    let seqs: Vec<u64> = events.iter().map(|event| event.seq).collect();
    assert_eq!(
        kinds(&session, &seqs).await,
        ["RunStart", "StepStart", "RunEnd"],
        "each event carries the seq of the record it reports"
    );
}

/// A run paused for sign-in hands `run.started` and then `run.paused`, naming the pause.
#[tokio::test]
async fn a_run_paused_for_sign_in_hands_run_paused() {
    let sink = Arc::new(Recorded::default());
    let (commands, served) = actor(
        executor(vec![auth_failure()], None),
        Arc::clone(&sink) as Arc<dyn RunEventSink>,
    )
    .await;
    assert!(matches!(
        send(&commands, "r1", "first").await,
        SendOutcome::Active { .. }
    ));
    idle(&commands).await;
    drop(commands);
    let session = served.await.unwrap();
    let details: Vec<RunEventDetail> = sink
        .0
        .lock()
        .unwrap()
        .iter()
        .flat_map(|batch| batch.events.iter().map(|event| event.detail.clone()))
        .collect();
    assert_eq!(
        details,
        [
            RunEventDetail::Started {
                session: Some(bind().session),
                start_mid: Some(first_mid(&session).await),
                system_mid: None,
            },
            RunEventDetail::Paused {
                spend_limit: None,
                pause_reason: broca_protocol::PauseReason::AuthRequired
            },
        ]
    );
}

/// Records run events in a run index's outbox, as the module does.
struct Outbox(Arc<broca_store::SqliteStore>);

impl RunEventSink for Outbox {
    fn durable(
        &self,
        session: &BindIdentity,
        epoch: &str,
        _: u64,
        mut events: Vec<RunEvent>,
    ) -> Option<AppendWait> {
        assert!(self
            .0
            .record_run_events(session, epoch, &mut events, 0)
            .unwrap());
        None
    }
}

/// Writes the publications the runs above produce to `$BROCA_SAMPLE_DIR`, one JSON file per
/// event, for readers to check before the module publishes them: each run's events go through
/// the module's own outbox and are read back as the publisher sends them.
#[tokio::test]
#[ignore = "writes reader samples; run with BROCA_SAMPLE_DIR set"]
async fn write_run_event_samples() {
    let dir = std::path::PathBuf::from(std::env::var("BROCA_SAMPLE_DIR").unwrap());
    std::fs::create_dir_all(&dir).unwrap();
    let store = Arc::new(broca_store::SqliteStore::open_in_memory().unwrap());
    store.enable_bus_events("box_sample").unwrap();
    let sink: Arc<dyn RunEventSink> = Arc::new(Outbox(Arc::clone(&store)));
    let gate = Arc::new(Notify::new());
    let (commands, served) = actor(
        executor(
            vec![text_step("a1", "hello"), text_step("a2", "again")],
            Some(Arc::clone(&gate)),
        ),
        Arc::clone(&sink),
    )
    .await;
    send(&commands, "r1", "first").await;
    send_as(
        &commands,
        "r-steer",
        request("steered"),
        SendKey::SendId("steer-1".into()),
        broca_protocol::Delivery::Steer,
    )
    .await;
    gate.notify_one();
    gate.notify_one();
    idle(&commands).await;
    drop(commands);
    served.await.unwrap();
    let (commands, served) = actor(executor(vec![auth_failure()], None), sink).await;
    send(&commands, "r2", "second").await;
    idle(&commands).await;
    drop(commands);
    served.await.unwrap();
    let mut n = 0;
    while let Some(publication) = store.pending_bus_event().unwrap() {
        n += 1;
        let sample = serde_json::json!({
            "subject": publication.subject,
            "nats_msg_id": publication.event_key,
            "headers": publication.headers,
            "body": String::from_utf8(publication.body.clone()).unwrap(),
        });
        let name = format!("{n:02}-{}.json", publication.headers["kind"]);
        std::fs::write(dir.join(name), serde_json::to_vec_pretty(&sample).unwrap()).unwrap();
        store
            .acknowledge_bus_event(
                &publication,
                cortexkit_bus_trait::PublishReceipt::new(n, false),
                1_794_790_000_000,
            )
            .unwrap();
    }
    assert_eq!(
        n, 5,
        "started, steer_consumed and ended, then started and paused"
    );
}

/// The selection a fresh run freezes in the tests below: routing chose its account and admitted
/// it as `adm-1`.
fn routed() -> broca_records::record::AuthSelection {
    serde_json::from_value(serde_json::json!({
        "credential_id": "credential-a", "account_ref": "a", "auth_method": "oauth",
        "account_decision": {"path": "routed", "admission_id": "adm-1", "decision_id": "decision-a"}
    }))
    .unwrap()
}

/// Collects the ends of routed runs a session hands its sink.
#[derive(Default)]
struct Ends(Mutex<Vec<crate::store_run_events::RoutedRunEnd>>);

impl RunEventSink for Ends {
    fn durable(&self, _: &BindIdentity, _: &str, _: u64, _: Vec<RunEvent>) -> Option<AppendWait> {
        None
    }

    fn routed_ends(
        &self,
        session: &BindIdentity,
        ends: Vec<crate::store_run_events::RoutedRunEnd>,
    ) -> Option<AppendWait> {
        assert_eq!(session, &bind());
        self.0.lock().unwrap().extend(ends);
        None
    }
}

/// The end `session`'s last run hands its sink: the session id and the end record's seq name it.
async fn expected_end(
    session: &Session<&'static MemoryBackend>,
    reason: RunFinishReason,
) -> crate::store_run_events::RoutedRunEnd {
    let records = session.open_log_records().await.unwrap();
    let end_seq = records
        .iter()
        .rev()
        .find(|(_, record)| matches!(record, broca_session_store::record::Record::RunEnd(_)))
        .map(|(seq, _)| *seq)
        .expect("the run ended");
    let session_id: String = session
        .head()
        .session_id
        .0
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    crate::store_run_events::RoutedRunEnd {
        event_id: format!("{session_id}:{end_seq}"),
        admission_id: "adm-1".into(),
        run_id: "r1".into(),
        reason,
    }
}

/// A run routing admitted hands its end once the end is durable, so the `run_finished` report
/// routing is owed is stored with it. A run whose account routing didn't choose hands none.
#[tokio::test]
async fn a_routed_run_hands_its_end_and_another_run_none() {
    for routed_run in [true, false] {
        let sink = Arc::new(Ends::default());
        let mut executor = executor(vec![text_step("a1", "hello")], None);
        executor.auth_selection = routed_run.then(routed);
        let (commands, served) = actor(executor, Arc::clone(&sink) as Arc<dyn RunEventSink>).await;
        assert!(matches!(
            send(&commands, "r1", "first").await,
            SendOutcome::Active { .. }
        ));
        idle(&commands).await;
        drop(commands);
        let session = served.await.unwrap();
        let ends = std::mem::take(&mut *sink.0.lock().unwrap());
        if routed_run {
            assert_eq!(
                ends,
                [expected_end(&session, RunFinishReason::Completed).await]
            );
        } else {
            assert!(ends.is_empty(), "{ends:?}");
        }
    }
}

#[tokio::test]
async fn restored_independent_senders_do_not_reuse_a_run_id() {
    use broca_records::floor::REPLACED_HISTORY_FEATURE;
    use broca_session_store::{backend::SessionBackend, codec::Id128, head, record::Record};
    let backup = MemoryBackend::default();
    let addr = SessionAddr(ADDR.into());
    let initial = Session::create(&backup, addr.clone(), triple(), &deployment(), false)
        .await
        .unwrap();
    let original = initial.head().session_id;
    drop(initial);
    let mut runs = Vec::new();
    for (marker, module, id) in [
        (31, "first-module", "shared"),
        (32, "other-module", "shared"),
        (32, "other-module", "fresh"),
        (31, "first-module", ""),
        (32, "other-module", ""),
    ] {
        let backend: &'static MemoryBackend = Box::leak(Box::new(backup.snapshot()));
        let (bytes, version) = backend.read_head(&addr).await.unwrap().unwrap();
        let (mut saved, key) = head::open(&bytes, &deployment()).unwrap();
        saved.history_identity = Some(Id128([marker; 16]));
        saved.features.push(REPLACED_HISTORY_FEATURE.into());
        saved.features.sort_unstable();
        saved.features.dedup();
        backend
            .require_features(&[REPLACED_HISTORY_FEATURE])
            .unwrap();
        backend
            .write_head(&addr, &head::seal(&saved, &key), Some(version), version + 1)
            .await
            .unwrap();
        let session = Session::load(backend, addr.clone(), &triple(), &deployment())
            .await
            .unwrap();
        assert_eq!(session.head().session_id, original);
        let principal = broca_protocol::BindPrincipal::Reserved {
            module_id: module.into(),
        };
        let parts = SharedParts::new(Box::new(MemoryParts::default()));
        let mut executor = executor(vec![text_step("a1", "done")], None);
        executor.auth_selection = Some(routed());
        let sink = Arc::new(Ends::default());
        let actor = StoreActor::new(bind(), session, Arc::new(executor), Box::new(parts.clone()))
            .with_readers(Arc::new(move || backend))
            .with_run_events(Arc::clone(&sink) as Arc<dyn RunEventSink>);
        let (commands, receiver) = mpsc::unbounded_channel();
        let served = tokio::spawn(actor.serve(receiver));
        let commands = Commands::over(commands, backend);
        let (reply, answer) = tokio::sync::oneshot::channel();
        let mut req = super::tests::untooled(module);
        req.principal = Some(principal.clone());
        req.scope = broca_protocol::SendScope::DaemonWithoutScopes;
        commands
            .send(crate::actor::LineageCmd::Send {
                send: crate::session_cmd::ActorSend {
                    opening_agent_id: None,
                    list_wait: Default::default(),
                    session_class: None,
                    retention: None,
                    stop_sequences_named: false,
                    conversation_key: None,
                    title: None,
                    run_id: None,
                    request: Box::new(req),
                    kind: crate::executor::RunKind::FreshOrResume,
                    key: SendKey::SendId(id.into()),
                    skip_materialization: false,
                    delivery: broca_protocol::Delivery::Queue,
                    plan: None,
                    order: None,
                },
                reply,
            })
            .unwrap();
        let result = answer.await.unwrap();
        let SendOutcome::Active { run_id, .. } = result else {
            panic!("{result:?}")
        };
        idle(&commands).await;
        drop(commands);
        let session = served.await.unwrap();
        let starts = session
            .open_log_records()
            .await
            .unwrap()
            .into_iter()
            .filter_map(|(_, record)| {
                if let Record::RunStart(start) = record {
                    Some(start)
                } else {
                    None
                }
            })
            .collect::<Vec<_>>();
        assert_eq!(starts.len(), 1);
        assert_eq!(starts[0].run_id, run_id.0);
        assert_eq!(starts[0].send_id.as_deref(), Some(id));
        assert_eq!(
            starts[0].principal.as_ref(),
            Some(&serde_json::json!(principal))
        );
        let ends = std::mem::take(&mut *sink.0.lock().unwrap());
        assert_eq!(ends.len(), 1);
        assert_eq!(ends[0].run_id, run_id.0);
        session.close().await.unwrap();
        let mut sealed = Session::load(backend, addr.clone(), &triple(), &deployment())
            .await
            .unwrap();
        sealed.seal(None, 42).await.unwrap();
        sealed.close().await.unwrap();
        let (bytes, version) = backend.read_head(&addr).await.unwrap().unwrap();
        let (mut saved, key) = head::open(&bytes, &deployment()).unwrap();
        saved.history_identity = Some(Id128([47; 16]));
        backend
            .write_head(&addr, &head::seal(&saved, &key), Some(version), version + 1)
            .await
            .unwrap();
        let reopened = Session::load(backend, addr.clone(), &triple(), &deployment())
            .await
            .unwrap();
        let (repeat, senders) = crate::store_status::sender_send_run_id(
            &reopened, &parts, None, id, &principal, 0, None,
        )
        .await
        .unwrap();
        assert!(senders.expect("no plan means no predecessors").is_empty());
        let receipt = reopened.find_run_start(&repeat.0).await.unwrap().unwrap();
        assert_eq!(receipt.principal, Some(serde_json::json!(principal)));
        assert_eq!(receipt.send_id.as_deref(), Some(id));
        assert_eq!(repeat, run_id);
        runs.push((run_id, ends[0].event_id.clone()));
    }
    assert_ne!(
        runs[1].0, runs[2].0,
        "different message IDs must be different turns"
    );
    assert_ne!(
        runs[0].1, runs[1].1,
        "reports distinguish the two histories"
    );
    assert_ne!(
        runs[0].0, runs[1].0,
        "different senders on two histories reused a run ID"
    );
    assert_ne!(runs[3].0, runs[4].0, "an empty key is not an absent key");
}

#[tokio::test]
async fn replacements_do_not_reuse_account_reports_at_the_same_position() {
    use broca_records::floor::REPLACED_HISTORY_FEATURE;
    use broca_session_store::{
        backend::SessionBackend,
        codec::{hex, Id128},
        head,
    };

    let backup = MemoryBackend::default();
    let addr = SessionAddr(ADDR.into());
    let initial = Session::create(&backup, addr.clone(), triple(), &deployment(), false)
        .await
        .unwrap();
    let original = initial.head().session_id;
    drop(initial);
    let mut reports = Vec::new();
    for (marker, run) in [(31, "r1"), (32, "r2")] {
        let backend: &'static MemoryBackend = Box::leak(Box::new(backup.snapshot()));
        let (bytes, version) = backend.read_head(&addr).await.unwrap().unwrap();
        let (mut saved, key) = head::open(&bytes, &deployment()).unwrap();
        let identity = Id128([marker; 16]);
        saved.history_identity = Some(identity);
        saved.features.push(REPLACED_HISTORY_FEATURE.into());
        saved.features.sort_unstable();
        saved.features.dedup();
        backend
            .require_features(&[REPLACED_HISTORY_FEATURE])
            .unwrap();
        backend
            .write_head(&addr, &head::seal(&saved, &key), Some(version), version + 1)
            .await
            .unwrap();
        let session = Session::load(backend, addr.clone(), &triple(), &deployment())
            .await
            .unwrap();
        assert_eq!(session.head().session_id, original);
        let sink = Arc::new(Ends::default());
        let mut executor = executor(vec![text_step("a1", "hello")], None);
        executor.auth_selection = Some(routed());
        let actor = StoreActor::new(
            bind(),
            session,
            Arc::new(executor),
            Box::new(SharedParts::new(Box::new(MemoryParts::default()))),
        )
        .with_readers(Arc::new(move || backend))
        .with_run_events(Arc::clone(&sink) as Arc<dyn RunEventSink>);
        let (commands, receiver) = mpsc::unbounded_channel();
        let served = tokio::spawn(actor.serve(receiver));
        let commands = Commands::over(commands, backend);
        assert!(matches!(
            send(&commands, run, "first").await,
            SendOutcome::Active { .. }
        ));
        idle(&commands).await;
        drop(commands);
        let session = served.await.unwrap();
        let ends = std::mem::take(&mut *sink.0.lock().unwrap());
        assert_eq!(ends.len(), 1);
        assert_eq!(ends[0].run_id, run);
        let seq = session
            .open_log_records()
            .await
            .unwrap()
            .into_iter()
            .find(|(_, r)| matches!(r, broca_session_store::record::Record::RunEnd(_)))
            .unwrap()
            .0;
        reports.push((
            seq,
            ends[0].event_id.clone(),
            format!("{}:{seq}", hex(&identity.0)),
        ));
    }
    assert_eq!(reports[0].0, reports[1].0);
    assert_ne!(
        reports[0].1, reports[1].1,
        "Routing would discard a new report as a repeat"
    );
    for (_, id, expected) in reports {
        assert_eq!(id, expected);
    }
}

/// A routed run cancelled while paused ends outside any run task, so no reporter is left to
/// tell routing; its end is still handed over, for the stored report.
#[tokio::test]
async fn a_routed_run_cancelled_while_paused_hands_its_end() {
    let sink = Arc::new(Ends::default());
    let mut executor = executor(vec![auth_failure()], None);
    executor.auth_selection = Some(routed());
    let (commands, served) = actor(executor, Arc::clone(&sink) as Arc<dyn RunEventSink>).await;
    assert!(matches!(
        send(&commands, "r1", "first").await,
        SendOutcome::Active { .. }
    ));
    idle(&commands).await;
    assert!(
        sink.0.lock().unwrap().is_empty(),
        "a paused run hasn't ended"
    );
    let (reply, cancelled) = tokio::sync::oneshot::channel();
    commands
        .send(crate::actor::LineageCmd::Cancel {
            run_id: RunId("r1".into()),
            at: broca_records::record::RunCancelAt::StepBoundary,
            reply,
        })
        .unwrap();
    cancelled.await.unwrap();
    idle(&commands).await;
    drop(commands);
    let session = served.await.unwrap();
    let ends = std::mem::take(&mut *sink.0.lock().unwrap());
    assert_eq!(
        ends,
        [expected_end(&session, RunFinishReason::Cancelled).await]
    );
}

/// A routed run paused when the module stopped, and cancelled by the next one, hands its end
/// too: the reopened session's projector takes the open run's admission from the run the
/// session folded, since it never saw the run start.
#[tokio::test]
async fn a_routed_run_paused_across_a_restart_hands_its_end() {
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let session = Session::create(
        backend,
        SessionAddr(ADDR.into()),
        triple(),
        &deployment(),
        false,
    )
    .await
    .unwrap();
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let mut paused_by = executor(vec![auth_failure(), auth_failure()], None);
    paused_by.auth_selection = Some(routed());
    let executor = Arc::new(paused_by);
    let actor = StoreActor::new(bind(), session, executor.clone(), Box::new(parts.clone()))
        .with_readers(Arc::new(move || backend));
    let (commands, receiver) = mpsc::unbounded_channel();
    let served = tokio::spawn(actor.serve(receiver));
    let commands = Commands::over(commands, backend);
    assert!(matches!(
        send(&commands, "r1", "first").await,
        SendOutcome::Active { .. }
    ));
    idle(&commands).await;
    drop(commands);
    drop(served.await.unwrap());

    let sink = Arc::new(Ends::default());
    let session = Session::load(backend, SessionAddr(ADDR.into()), &triple(), &deployment())
        .await
        .unwrap();
    let actor = StoreActor::new(bind(), session, executor, Box::new(parts))
        .with_readers(Arc::new(move || backend))
        .with_run_events(Arc::clone(&sink) as Arc<dyn RunEventSink>);
    let (commands, receiver) = mpsc::unbounded_channel();
    let served = tokio::spawn(actor.serve(receiver));
    let commands = Commands::over(commands, backend);
    let (reply, cancelled) = tokio::sync::oneshot::channel();
    commands
        .send(crate::actor::LineageCmd::Cancel {
            run_id: RunId("r1".into()),
            at: broca_records::record::RunCancelAt::StepBoundary,
            reply,
        })
        .unwrap();
    cancelled.await.unwrap();
    idle(&commands).await;
    drop(commands);
    let session = served.await.unwrap();
    let ends = std::mem::take(&mut *sink.0.lock().unwrap());
    assert_eq!(
        ends,
        [expected_end(&session, RunFinishReason::Cancelled).await]
    );
}
