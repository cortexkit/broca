use broca_protocol::RunFinishReason;
use broca_records::record::SendEndReason;
use broca_test_support::{wait_for, wait_until};
use broca_wire::{SendReplyWire, SendResult};

use super::*;
use crate::registry::CutLockMode;
use crate::serve::ServeError;
use crate::session_cmd::CutLockReply;
use crate::store_actor::tests::{texts, Caller};
use crate::store_reads::{StoreReadOutcome, StoreReadReply, StoreReadRequest};

struct Boundary {
    commands: mpsc::Sender<LineageCmd>,
    caller: Caller,
    served: JoinHandle<Session<&'static MemoryBackend>>,
    admission: Arc<Notify>,
    answer: Arc<Notify>,
}

impl Boundary {
    async fn held(label: &str, refusal: Option<RunError>) -> Self {
        let fixture = Fixture::new(label);
        let answer = Arc::new(Notify::new());
        let (executor, actor) = fixture
            .actor(
                vec![None, refusal],
                &["before-answer", "next-answer"],
                Some(answer.clone()),
                false,
            )
            .await;
        let list = List::for_executor(&executor);
        let admission = Arc::new(Notify::new());
        let (commands, receiver) = mpsc::channel(1);
        let boundary = Self {
            commands,
            caller: Caller::default(),
            served: tokio::spawn(actor.serve_with_idle(receiver, None)),
            admission,
            answer,
        };

        let first = boundary.send("r0", "before", None).await;
        assert!(matches!(first, SendOutcome::Active { ref run_id, .. } if run_id.0 == "r0"));
        is_pending(&boundary.next_message().await, "m1");
        *executor.hold.lock().unwrap() = Some(boundary.admission.clone());
        list.usable(false);
        boundary.answer.notify_one();
        list.until_waits(1).await;
        list.found(Ok(()));

        // Status sees the actor's tentative run, even though no RunStart exists for it yet.
        wait_until("the actor has a tentative start for m1", || async {
            let status = boundary
                .ask("lineage status", |reply| LineageCmd::Status { reply })
                .await;
            match status {
                LineageStatus::Active { run_id, .. } if run_id.0 == "m1" => Ok(()),
                other => Err(format!("{other:?}")),
            }
        })
        .await;
        assert_head(
            boundary.read(StoreReadRequest::Head).await,
            "r0",
            "completed",
        );
        assert_eq!(
            boundary.send_status().await.unwrap().result,
            SendResult::Pending {
                submission_id: "sub-m1".into()
            },
        );
        boundary
    }

    async fn ask<T>(
        &self,
        label: &'static str,
        command: impl FnOnce(oneshot::Sender<T>) -> LineageCmd,
    ) -> T {
        let (reply, answer) = oneshot::channel();
        wait_for(
            label,
            async {
                assert!(self.commands.send(command(reply)).await.is_ok());
                answer.await.unwrap()
            },
            String::new,
        )
        .await
    }

    async fn send(
        &self,
        run_id: &str,
        text: &str,
        order: Option<serde_json::Value>,
    ) -> SendOutcome {
        let key = crate::session_cmd::SendKey::SendId(format!("key-{run_id}"));
        let request = self.caller.shape(run_id, &key, request(text));
        self.ask("send reply", |reply| LineageCmd::Send {
            send: crate::session_cmd::ActorSend {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: None,
                retention: None,
                stop_sequences_named: false,
                conversation_key: None,
                title: None,
                run_id: Some(RunId(run_id.into())),
                request: Box::new(request),
                kind: RunKind::FreshOrResume,
                key,
                skip_materialization: false,
                delivery: broca_protocol::Delivery::Queue,
                plan: None,
                order: order.map(|order| Box::new(serde_json::from_value(order).unwrap())),
            },
            reply,
        })
        .await
    }

    async fn next_message(&self) -> SendOutcome {
        self.send("m1", "next", Some(json!({"modes": ["idle_start"]})))
            .await
    }

    async fn read(&self, request: StoreReadRequest) -> StoreReadReply {
        let outcome = self
            .ask("store read reply", |reply| LineageCmd::StoreRead {
                request: Box::new(request),
                reply,
            })
            .await;
        served_read(outcome)
    }

    async fn send_status(&self) -> Result<SendReplyWire, ServeError> {
        let StoreReadReply::SendStatus(status) = self
            .read(StoreReadRequest::SendStatus {
                assigned: Some(RunId("m1".into())),
                send_id: "key-m1".into(),
                principal: None,
                include_replaced: false,
                recheck_access: false,
            })
            .await
        else {
            panic!("expected the status of key-m1");
        };
        status
    }

    async fn release_admission(&self) -> (Option<String>, Option<RunId>, StoreReadReply) {
        let (reply, mut cut) = oneshot::channel();
        assert!(self
            .commands
            .try_send(LineageCmd::CutLock {
                reply,
                mode: CutLockMode::Inspect,
            })
            .is_ok());

        // The one-slot mailbox cannot take this Head until the actor has dequeued CutLock.
        let (reply, mut later_head) = oneshot::channel();
        assert!(wait_for(
            "the mailbox to accept a head behind CutLock",
            self.commands.send(LineageCmd::StoreRead {
                request: Box::new(StoreReadRequest::Head),
                reply,
            }),
            String::new,
        )
        .await
        .is_ok());
        assert!(matches!(
            cut.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        assert!(matches!(
            later_head.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));

        self.admission.notify_one();
        let CutLockReply {
            busy,
            busy_run_id,
            release,
            retired,
        } = wait_for("CutLock after admission", cut, String::new)
            .await
            .unwrap();
        assert!(retired.is_none());
        release.send(()).unwrap();
        let later_head = wait_for("head after CutLock", later_head, String::new)
            .await
            .unwrap();
        (busy, busy_run_id, served_read(later_head))
    }

    async fn close(self) -> Session<&'static MemoryBackend> {
        drop(self.commands);
        wait_for("the actor to close", self.served, String::new)
            .await
            .unwrap()
    }
}

fn served_read(outcome: StoreReadOutcome) -> StoreReadReply {
    let StoreReadOutcome::Served(reply) = outcome else {
        panic!("expected a read from the actor's live session");
    };
    *reply
}

fn assert_head(reply: StoreReadReply, run: &str, state: &str) {
    let StoreReadReply::Head(Ok(head)) = reply else {
        panic!("expected a successful head read");
    };
    let latest = head.reply.last_run_state.unwrap();
    assert_eq!(latest.run_id, run);
    assert_eq!(latest.state, state);
}

fn run_edges(records: &[(u64, Record)]) -> Vec<(&str, &str)> {
    records
        .iter()
        .filter_map(|(_, record)| match record {
            Record::RunStart(start) => Some(("start", start.run_id.as_str())),
            Record::RunEnd(end) => {
                assert_eq!(end.reason, RunFinishReason::Completed);
                Some(("end", end.run_id.as_str()))
            }
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn owner_head_waits_for_the_earlier_start_without_blocking_ordinary_status() {
    for (label, refusal, expected) in [
        ("folder-start", None, "active"),
        (
            "folder-abort",
            Some(RunError::CatalogWithdrawn(CatalogWithdrawn { cause: None })),
            "error",
        ),
    ] {
        let boundary = Boundary::held(label, refusal).await;
        let (reply, mut owner) = oneshot::channel();
        assert!(boundary
            .commands
            .try_send(LineageCmd::HeadAfterStart { reply })
            .is_ok());
        // The channel holds one item. Acquiring space proves that the actor has
        // handled the command or put it aside, not merely that the test sent it.
        let permit = wait_for(
            "owner head dequeued",
            boundary.commands.reserve(),
            String::new,
        )
        .await
        .unwrap();
        assert!(matches!(
            owner.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        drop(permit);
        boundary.admission.notify_one();
        let reply = wait_for("owner head after admission", owner, String::new)
            .await
            .unwrap();
        assert_head(served_read(reply), "m1", expected);
        boundary.answer.notify_one();
        if expected == "active" {
            wait_until("the started message finishes", || async {
                match boundary.send_status().await.unwrap().result {
                    SendResult::Finished { .. } => Ok(()),
                    other => Err(format!("{other:?}")),
                }
            })
            .await;
        }
        let session = boundary.close().await;
        let records = session.open_log_records().await.unwrap();
        assert_eq!(
            run_edges(&records).len(),
            if expected == "active" { 4 } else { 2 }
        );
    }
}

#[tokio::test]
async fn cut_lock_sees_the_due_start_that_head_did_not_see() {
    let boundary = Boundary::held("due-cut-starts", None).await;
    let (busy, busy_run, head) = boundary.release_admission().await;
    assert_eq!(
        busy.as_deref(),
        Some(broca_wire::agent_data::busy::reason_codes::RUN_ACTIVE)
    );
    assert_eq!(busy_run, Some(RunId("m1".into())));
    assert_head(head, "m1", "active");
    assert_eq!(
        boundary.send_status().await.unwrap().result,
        SendResult::Active {
            run_id: "m1".into()
        },
    );

    boundary.answer.notify_one();
    wait_until("m1 has finished", || async {
        let status = boundary.send_status().await.unwrap().result;
        match status {
            SendResult::Finished { .. } => Ok(()),
            other => Err(format!("{other:?}")),
        }
    })
    .await;
    assert_eq!(
        boundary.send_status().await.unwrap().result,
        SendResult::Finished {
            run_id: "m1".into(),
            reason: RunFinishReason::Completed.into()
        },
    );
    let retry = boundary.next_message().await;
    assert!(
        matches!(retry, SendOutcome::Finished {
        ref run_id, reason: RunFinishReason::Completed, ..
    } if run_id.0 == "m1"),
        "{retry:?}"
    );
    assert_head(
        boundary.read(StoreReadRequest::Head).await,
        "m1",
        "completed",
    );

    let session = boundary.close().await;
    let records = session.open_log_records().await.unwrap();
    assert_eq!(
        run_edges(&records),
        [
            ("start", "r0"),
            ("end", "r0"),
            ("start", "m1"),
            ("end", "m1")
        ]
    );
    assert!(records.iter().any(|(_, record)| matches!(record,
        Record::RunStart(start) if start.run_id == "m1" && start.submission_id.as_deref() == Some("sub-m1")
    )));
    assert_eq!(
        texts(&session).await,
        ["before", "before-answer", "next", "next-answer"]
    );
}

#[tokio::test]
async fn cut_lock_sees_no_busy_run_after_due_admission_aborts() {
    let refusal = RunError::CatalogWithdrawn(CatalogWithdrawn { cause: None });
    let boundary = Boundary::held("due-cut-aborts", Some(refusal)).await;
    let (busy, busy_run, head) = boundary.release_admission().await;
    assert_eq!(busy, None);
    assert_eq!(busy_run, None);
    // Head reports the durable undelivered error, not a run that started.
    assert_head(head, "m1", "error");

    let status = boundary.send_status().await;
    assert!(
        matches!(status, Err(ServeError::SendEnded {
        ref submission_id, outcome: "not_delivered", reason: Some("catalog_withdrawn"), ..
    }) if submission_id == "sub-m1"),
        "{status:?}"
    );
    let retry = boundary.next_message().await;
    assert!(
        matches!(retry, SendOutcome::SendEnded {
        ref submission_id, reason: SendEndReason::CatalogWithdrawn,
    } if submission_id.0 == "sub-m1"),
        "{retry:?}"
    );

    let session = boundary.close().await;
    let records = session.open_log_records().await.unwrap();
    assert_eq!(run_edges(&records), [("start", "r0"), ("end", "r0")]);
    let ends: Vec<_> = records
        .iter()
        .filter_map(|(_, record)| match record {
            Record::Retraction(end) => Some(end),
            _ => None,
        })
        .collect();
    let [end] = ends.as_slice() else {
        panic!("expected one queued-send ending: {ends:?}")
    };
    assert_eq!(end.submission_id, "sub-m1");
    assert_eq!(end.failure.as_ref().unwrap()["run_id"], "m1");
    assert_eq!(
        end.ended.as_ref().unwrap().reason,
        json!({"kind": "catalog_withdrawn"})
    );
    assert_eq!(texts(&session).await, ["before", "before-answer"]);
}
