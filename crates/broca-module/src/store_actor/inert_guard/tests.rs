use broca_protocol::PauseReason;
use broca_records::session_storage::StorageClass;
use broca_session_loop::parts::MemoryParts;
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::record::Pause;
use serde_json::{json, Value};

use super::super::sign_in_probe_tests::registry_over;
use super::super::tests::{
    actor_with, bind, deployment, executor, idle, send, text_step, triple, ADDR,
};
use super::*;
use crate::store_reads::{StoreReadOutcome, StoreReadReply, StoreReadRequest};

#[derive(Clone, Copy, Debug)]
enum Cut {
    Unpaused,
    Restart,
    NaturalEnd,
    SignIn { routed: bool, old: bool },
}

type Backend = &'static MemoryBackend;

async fn history(parts: &SharedParts) -> Vec<(u64, Record)> {
    let (commands, served, _) = actor_with(
        executor(vec![text_step("a1", "one"), text_step("a2", "two")], None),
        parts.clone(),
    )
    .await;
    for (run, message) in [("r1", "first"), ("r2", "second")] {
        assert!(matches!(
            send(&commands, run, message).await,
            SendOutcome::Active { .. }
        ));
        idle(&commands).await;
    }
    drop(commands);
    served.await.unwrap().open_log_records().await.unwrap()
}

async fn fixture(records: &[(u64, Record)], cut: Cut) -> Backend {
    let backend: Backend = Box::leak(Box::default());
    let mut session = Session::create(
        backend,
        SessionAddr(ADDR.into()),
        triple(),
        &deployment(),
        false,
    )
    .await
    .unwrap();
    let mut in_second_run = false;
    for (_, record) in records {
        let record = match record {
            Record::RunStart(start) if start.run_id == "r2" => {
                in_second_run = true;
                let mut start = (**start).clone();
                start.refuse_spend_limit = Some(true);
                if let Cut::SignIn { routed, old } = cut {
                    start.ts_ms = if old {
                        Some(1)
                    } else {
                        broca_core::clock::epoch_millis()
                    };
                    start.auth_selection = routed.then(|| {
                        json!({
                            "credential_id": "key", "auth_method": "apikey",
                            "account_decision": {"path": "routed", "admission_id": "admission",
                                "decision_id": "decision", "conversation_key": "conversation"}
                        })
                    });
                }
                Record::RunStart(Box::new(start))
            }
            Record::RunEnd(end) if end.run_id == "r2" => break,
            Record::StepStart(_) if in_second_run && !matches!(cut, Cut::NaturalEnd) => break,
            Record::Billed(_) | Record::WriterOpened(_) => continue,
            record => record.clone(),
        };
        session.append(&[record], true).await.unwrap();
    }
    let pause = match cut {
        Cut::Restart => Some((PauseReason::Restart, true)),
        Cut::SignIn { old, .. } => Some((PauseReason::AuthRequired, old)),
        _ => None,
    };
    if let Some((reason, old)) = pause {
        session
            .append(
                &[Record::Pause(Pause {
                    run_id: "r2".into(),
                    reason,
                    ts_ms: if old {
                        Some(1)
                    } else {
                        broca_core::clock::epoch_millis()
                    },
                    error: None,
                    account_limit: None,
                    spend_limit: None,
                    routing_admission: None,
                })],
                true,
            )
            .await
            .unwrap();
    }
    session.close().await.unwrap();
    backend
}

pub(super) async fn restart_billing_fixture(parts: &SharedParts) -> Vec<Record> {
    let backend = fixture(&history(parts).await, Cut::Restart).await;
    Session::view(backend, SessionAddr(ADDR.into()), &triple(), &deployment())
        .await
        .unwrap()
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .map(|(_, record)| record)
        .filter(|record| !matches!(record, Record::WriterOpened(_)))
        .collect()
}

async fn read_cold(backend: Backend, parts: &SharedParts) -> Value {
    let session = Session::view(backend, SessionAddr(ADDR.into()), &triple(), &deployment())
        .await
        .unwrap();
    let facts = crate::store_status::run_facts(&session, parts, "r2", false, None)
        .await
        .unwrap();
    serde_json::to_value(crate::store_status::status_response(facts, "r2", None).unwrap()).unwrap()
}

struct NoDispatch;

#[async_trait::async_trait]
impl RunExecutor for NoDispatch {
    async fn execute_on_store(
        &self,
        job: StoreRunJob,
        _: mpsc::Sender<broca_core::OutputEvent>,
    ) -> StoreRunEnd {
        panic!("a marked run reached the executor in mode {:?}", job.mode);
    }
}

async fn read_actor(commands: &mpsc::UnboundedSender<LineageCmd>) -> Value {
    let (reply, answer) = oneshot::channel();
    commands
        .send(LineageCmd::StoreRead {
            request: Box::new(StoreReadRequest::RunStatus(RunId("r2".into()))),
            reply,
        })
        .unwrap();
    let StoreReadOutcome::Served(reply) = answer.await.unwrap() else {
        panic!("the actor should serve the stored run without recovering it");
    };
    let StoreReadReply::RunStatus(status) = *reply else {
        panic!("expected a run status reply");
    };
    serde_json::to_value(status.unwrap()).unwrap()
}

async fn check_open(cut: Cut, records: &[(u64, Record)], parts: &SharedParts, bill: bool) {
    let backend = fixture(records, cut).await;
    let before = read_cold(backend, parts).await;
    let (state, reason) = match cut {
        Cut::Restart => ("paused", Some("restart")),
        Cut::SignIn { .. } => ("paused", Some("auth_required")),
        _ => ("active", None),
    };
    assert_eq!(before["state"], state, "{cut:?}: {before}");
    assert_eq!(before["reason"].as_str(), reason, "{cut:?}: {before}");

    let session = Session::load(backend, SessionAddr(ADDR.into()), &triple(), &deployment())
        .await
        .unwrap();
    let next_seq = session.next_seq();
    assert_eq!(session.operations.run.as_ref().unwrap().run_id, "r2");
    if let Cut::SignIn { routed, .. } = cut {
        assert_eq!(
            crate::store_open::recovery::sign_in_move_routed(
                session.operations.run.as_ref().unwrap(),
                parts,
            ),
            routed
        );
    }
    assert_eq!(session.operations.billing_owed.len(), 1);
    assert_eq!(
        crate::store_open::recovery::recovery_owed(
            &session.operations,
            bill,
            Some((StorageClass::Ordinary, parts)),
        ),
        bill.then_some("billing_owed")
    );
    assert!(!crate::store_actor::recovery_changes_reads(
        &session.operations
    ));
    if matches!(cut, Cut::NaturalEnd) {
        assert!(session
            .operations
            .run
            .as_ref()
            .unwrap()
            .natural_end
            .is_some());
    }
    let runner = Arc::new(NoDispatch);
    let registry = registry_over(&format!("held-guard-{cut:?}-{bill}"), runner.clone());
    registry.enable_restart_resumes();
    let mut actor = StoreActor::new(bind(), session, runner, Box::new(parts.clone()))
        .with_readers(Arc::new(move || backend));
    actor.registry = Some(registry.handle());
    if bill {
        actor = actor.with_billing(crate::store_billing::StoreBilling {
            index: Arc::new(broca_store::SqliteStore::open_in_memory().unwrap()),
        });
    }
    let (commands, receiver) = mpsc::unbounded_channel();
    let served = tokio::spawn(actor.serve(receiver));
    assert_eq!(read_actor(&commands).await, before, "{cut:?}");
    let (reply, answer) = oneshot::channel();
    commands.send(LineageCmd::ResumeRestart { reply }).unwrap();
    assert!(matches!(
        answer.await.unwrap(),
        Ok(RestartRecovery::NotResumed)
    ));
    drop(commands);
    let closed = served.await.unwrap();
    let added: Vec<_> = closed
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .filter_map(|(seq, record)| {
            (seq >= next_seq && !matches!(record, Record::WriterOpened(_))).then_some(record)
        })
        .collect();
    if bill {
        assert!(
            matches!(added.as_slice(), [Record::Billed(billed)] if billed.run_id == "r1"),
            "{added:?}"
        );
    } else {
        assert!(added.is_empty(), "{cut:?}: {added:?}");
    }
    assert_eq!(closed.operations.billing_owed.len(), usize::from(!bill));
    assert_eq!(closed.operations.run.as_ref().unwrap().run_id, "r2");
    assert_eq!(read_cold(backend, parts).await, before, "{cut:?}");
}

#[tokio::test]
async fn held_guard_preserves_running_restart_and_natural_end_status() {
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let records = history(&parts).await;
    for cut in [Cut::Unpaused, Cut::Restart, Cut::NaturalEnd] {
        check_open(cut, &records, &parts, false).await;
    }
}

#[tokio::test]
async fn held_guard_leaves_sign_in_paused_without_admission_or_expiry() {
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let records = history(&parts).await;
    for (routed, old) in [(false, false), (true, false), (false, true), (true, true)] {
        check_open(Cut::SignIn { routed, old }, &records, &parts, false).await;
    }
}

#[tokio::test]
async fn held_guard_settles_earlier_billing_before_parking() {
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    check_open(Cut::Unpaused, &history(&parts).await, &parts, true).await;
}
