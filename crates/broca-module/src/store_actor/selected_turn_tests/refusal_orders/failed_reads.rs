use super::*;
use broca_session_store::backend::LocalBackend;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

#[derive(Clone, Copy, Debug)]
enum Unreadable {
    Transient,
    Damaged,
}

struct Fault {
    path: PathBuf,
    saved: PathBuf,
    kind: Unreadable,
}

impl Fault {
    fn new(path: PathBuf, kind: Unreadable) -> Self {
        let saved = path.with_extension("saved");
        std::fs::rename(&path, &saved).unwrap();
        match kind {
            Unreadable::Transient => std::fs::create_dir(&path).unwrap(),
            Unreadable::Damaged => {
                let mut bytes = std::fs::read(&saved).unwrap();
                for byte in &mut bytes {
                    *byte ^= 0xff;
                }
                std::fs::write(&path, bytes).unwrap();
            }
        }
        Self { path, saved, kind }
    }
}

impl Drop for Fault {
    fn drop(&mut self) {
        match self.kind {
            Unreadable::Transient => std::fs::remove_dir(&self.path).unwrap(),
            Unreadable::Damaged => std::fs::remove_file(&self.path).unwrap(),
        }
        std::fs::rename(&self.saved, &self.path).unwrap();
    }
}

struct OnDisk(PathBuf);

impl OnDisk {
    fn new() -> Self {
        let id = broca_session_store::keys::random_id();
        let path = broca_test_support::scratch_root().join(format!(
            "refusal-original-{}",
            broca_session_store::codec::hex(&id.0)
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn backend(&self) -> LocalBackend {
        LocalBackend::for_state_root(self.0.join("sessions"), &self.0)
    }

    fn ledger(&self, change: &[u8]) -> PathBuf {
        self.0
            .join("sessions/objects")
            .join(ADDR)
            .join(broca_session_store::codec::hex(change))
            .join("l")
    }
}

impl Drop for OnDisk {
    fn drop(&mut self) {
        broca_test_support::remove_rig_dir(&self.0);
    }
}

#[tokio::test]
async fn refusal_order_unreadable_original_holds_or_ends_by_retry_binding() {
    for bound in [false, true] {
        for kind in [Unreadable::Transient, Unreadable::Damaged] {
            let disk = OnDisk::new();
            let mut session =
                Session::create(disk.backend(), addr(), triple(), &deployment(), false)
                    .await
                    .unwrap();
            let mut parts = SharedParts::new(Box::new(MemoryParts::default()));
            name_readers(&mut session, &mut parts, false).await;
            let mut records = vec![send(&mut parts, FRONT, CURRENT, false)];
            if bound {
                records.push(Record::QueuedSpendRetry(*spend_retry(FRONT)));
            }
            session.append(&records, true).await.unwrap();
            let sealed = session.seal(None, 1).await.unwrap();
            session.close().await.unwrap();
            let session = Session::load(disk.backend(), addr(), &triple(), &deployment())
                .await
                .unwrap();
            let expected = session.operations().queue.clone();
            assert_eq!(expected[0].spend_retry.is_some(), bound);
            let tool_calls = Arc::new(std::sync::Mutex::new(Vec::new()));
            let mut runner = executor(vec![text_step("a1", "answer")], None);
            runner.tool_dispatches = Some(tool_calls.clone());
            let runner = Arc::new(runner);
            let now = Arc::new(AtomicU64::new(1000));
            let clock = now.clone();
            let mut actor = StoreActor::new(bind(), session, runner.clone(), Box::new(parts))
                .with_clock(Arc::new(move || clock.load(Relaxed)));

            let fault = Fault::new(disk.ledger(&sealed.change.0), kind);
            assert!(matches!(actor.pending_original(&expected[0]).await,
                selected_turn::PendingOriginal::Unreadable(error)
                if matches!((kind, &error), (Unreadable::Transient, PartReadError::Transient(_)) | (Unreadable::Damaged, PartReadError::Damaged(_)))));
            let before = actor.session.next_seq();
            actor.drain().await;
            assert!(actor.run.is_none(), "{bound} {kind:?}");
            assert!(runner.provider.inner.calls().is_empty());
            assert!(runner.rebuild_points.lock().unwrap().is_empty());
            assert!(tool_calls.lock().unwrap().is_empty());
            drop(fault);

            match (bound, kind) {
                (true, _) => {
                    assert_eq!(actor.session.next_seq(), before);
                    assert_eq!(actor.session.operations().queue, expected);
                    assert_eq!(actor.queued_send_deadline(), None);
                    assert_eq!(actor.queued_expiry_deadline(), None);
                    assert_eq!(actor.vault_wait_deadline(), None);
                }
                (false, Unreadable::Transient) => {
                    assert_eq!(actor.session.next_seq(), before);
                    assert_eq!(actor.session.operations().queue, expected);
                    let retry = actor
                        .queued_send_deadline()
                        .expect("a transient read has a retry deadline");
                    assert!(retry > now.load(Relaxed));
                    now.store(retry, Relaxed);
                    actor.wake_queued_send().await;
                    assert!(actor.run.is_some());
                    actor.run_to_end().await;
                    assert!(actor.session.operations().queue.is_empty());
                    let calls = runner.provider.inner.calls();
                    assert_eq!(calls.len(), 1);
                    assert!(serde_json::to_string(&calls[0].prompt)
                        .unwrap()
                        .contains(CURRENT));
                    assert!(tool_calls.lock().unwrap().is_empty());
                }
                (false, Unreadable::Damaged) => {
                    assert!(actor.session.operations().queue.is_empty());
                    assert_eq!(actor.queued_send_deadline(), None);
                    assert_read_failure(&actor.session).await;
                }
            }
            actor.into_session().close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn refusal_order_first_to_drain_reports_unreadable_bound_starter_as_held() {
    let disk = OnDisk::new();
    let mut session = Session::create(disk.backend(), addr(), triple(), &deployment(), false)
        .await
        .unwrap();
    let mut parts = SharedParts::new(Box::new(MemoryParts::default()));
    name_readers(&mut session, &mut parts, false).await;
    session
        .append(
            &[
                send(&mut parts, FRONT, CURRENT, false),
                Record::QueuedSpendRetry(*spend_retry(FRONT)),
            ],
            true,
        )
        .await
        .unwrap();
    let sealed = session.seal(None, 1).await.unwrap();
    session.close().await.unwrap();
    let session = Session::load(disk.backend(), addr(), &triple(), &deployment())
        .await
        .unwrap();
    let actor = StoreActor::new(
        bind(),
        session,
        Arc::new(executor(Vec::new(), None)),
        Box::new(parts),
    );
    let pending = &actor.session.operations().queue[0];
    assert!(pending.spend_retry.is_some() && broca_session_loop::inert::starts_a_run(pending));
    let fault = Fault::new(disk.ledger(&sealed.change.0), Unreadable::Damaged);
    assert!(matches!(
        actor.pending_original(pending).await,
        selected_turn::PendingOriginal::Unreadable(PartReadError::Damaged(_))
    ));
    // The full drain also holds the entry downstream if the classifier returns an error.
    assert!(matches!(actor.first_to_drain().await, Ok(FirstToDrain::Held(id)) if id == FRONT));
    drop(fault);
    actor.into_session().close().await.unwrap();
}

async fn assert_read_failure(session: &Session<impl SessionBackend>) {
    let records = session.open_log_records().await.unwrap();
    let failures: Vec<_> = records
        .iter()
        .filter_map(|(_, record)| match record {
            Record::Retraction(end) if end.submission_id == FRONT => end.failure.as_ref(),
            _ => None,
        })
        .collect();
    assert_eq!(failures.len(), 1, "{records:?}");
    assert!(
        failures[0].to_string().contains("could not be read back"),
        "{failures:?}"
    );
    assert!(!records
        .iter()
        .any(|(_, record)| matches!(record, Record::RunStart(_))));
}

#[tokio::test]
async fn refusal_order_drain_records_missing_original_despite_a_readable_old_request() {
    let (mut session, backend, mut parts) = fresh().await;
    name_readers(&mut session, &mut parts, false).await;
    session
        .append(
            &[
                Record::DeliveryOrdered(DeliveryOrdered {
                    submission_id: FRONT.into(),
                    order: json!({"modes":["idle_start"]}),
                    sent_by: None,
                }),
                send(&mut parts, FRONT, OLD, false),
            ],
            true,
        )
        .await
        .unwrap();
    let pending = session.operations.queue[0].clone();
    session
        .append(&[retract_record(FRONT), refusal(FRONT)], true)
        .await
        .unwrap();
    session.operations.queue.push(pending.clone());
    let session = reopen_checkpoint(session, backend).await;
    assert_eq!(session.operations.queue, [pending]);
    let records = session.find_id(IdKind::SubmissionId, FRONT).await.unwrap();
    assert!(
        matches!(records.as_slice(), [(_, Record::DeliveryOrdered(_)), (_, Record::QueuedSend(send)), (_, Record::Retraction(_)), (_, Record::SendPromoted(_))] if send.request.is_some() && send.refuse_spend_limit.is_none())
    );
    let runner = Arc::new(executor(vec![], None));
    let mut actor = StoreActor::new(bind(), session, runner.clone(), Box::new(parts));
    actor.drain().await;
    assert!(actor.run.is_none());
    assert!(actor.session.operations().queue.is_empty());
    assert_read_failure(&actor.session).await;
    assert!(runner.provider.inner.calls().is_empty());
    assert!(runner.rebuild_points.lock().unwrap().is_empty());
}

struct NoAdmission;

#[async_trait::async_trait]
impl RunExecutor for NoAdmission {
    fn admits_replay_aware_sends(&self) -> bool {
        true
    }

    fn send_list_check(&self) -> Option<Arc<dyn crate::executor::SendListCheck>> {
        panic!("a deadline-only retry must not prepare a send for admission")
    }

    fn spend_budget(&self) -> Option<Arc<dyn broca_session_loop::spend_limit::BudgetOwner>> {
        panic!("a deadline-only retry must not ask about a spending budget")
    }

    async fn execute_on_store(
        &self,
        _: StoreRunJob,
        _: mpsc::Sender<broca_core::OutputEvent>,
    ) -> StoreRunEnd {
        panic!("a deadline-only retry must not start a job that can call routing, a provider, or a tool")
    }
}

#[tokio::test]
async fn refusal_order_expired_follower_retries_only_the_read_needed_to_end_it() {
    let disk = OnDisk::new();
    let mut session = Session::create(disk.backend(), addr(), triple(), &deployment(), false)
        .await
        .unwrap();
    let mut parts = SharedParts::new(Box::new(MemoryParts::default()));
    let front = send(&mut parts, FRONT, "waiting to join a tool result", true);
    session
        .append(
            &[
                Record::DeliveryOrdered(DeliveryOrdered {
                    submission_id: FRONT.into(),
                    order: json!({"modes":["tool_result"]}),
                    sent_by: None,
                }),
                front,
            ],
            true,
        )
        .await
        .unwrap();
    session.seal(None, 1).await.unwrap();
    let follower = send(&mut parts, NEXT, "expired follower", false);
    session
        .append(
            &[
                Record::DeliveryOrdered(DeliveryOrdered {
                    submission_id: NEXT.into(),
                    order: json!({"modes":["idle_start"], "expires_at_ms": 1}),
                    sent_by: None,
                }),
                follower,
            ],
            true,
        )
        .await
        .unwrap();
    let sealed = session.seal(None, 1).await.unwrap();
    session.close().await.unwrap();
    let session = Session::load(disk.backend(), addr(), &triple(), &deployment())
        .await
        .unwrap();
    let expected = session.operations().queue.clone();
    assert_eq!(expected[0].submission_id, FRONT);
    assert_eq!(expected[1].submission_id, NEXT);
    assert_eq!(expected[1].expires_at_ms, Some(1));
    let now = Arc::new(AtomicU64::new(1000));
    let clock = now.clone();
    let mut actor = StoreActor::new(bind(), session, Arc::new(NoAdmission), Box::new(parts))
        .with_clock(Arc::new(move || clock.load(Relaxed)));
    let fault = Fault::new(disk.ledger(&sealed.change.0), Unreadable::Transient);
    let before = actor.session.next_seq();
    actor.expire_ordered().await.unwrap();
    assert_eq!(actor.session.next_seq(), before);
    assert_eq!(actor.session.operations().queue, expected);
    assert!(actor.run.is_none());
    assert_eq!(actor.queued_send_deadline(), None);
    let retry = actor
        .queued_expiry_deadline()
        .expect("only the follower's expiry read is retried");
    assert!(retry > now.load(Relaxed));

    drop(fault);
    now.store(retry, Relaxed);
    actor.wake_queued_expiry().await;
    assert_eq!(actor.session.operations().queue, &expected[..1]);
    assert_eq!(actor.queued_expiry_deadline(), None);
    assert_eq!(actor.queued_send_deadline(), None);
    assert!(actor.run.is_none());
    let records = actor.session.open_log_records().await.unwrap();
    let ended: Vec<_> = records
        .iter()
        .filter_map(|(_, record)| match record {
            Record::SendEnded(end) => Some((end.submission_id.as_str(), end.reason.as_ref())),
            _ => None,
        })
        .collect();
    assert_eq!(ended, [(NEXT, Some(&json!({"kind":"expired"})))]);
    actor.into_session().close().await.unwrap();
}
