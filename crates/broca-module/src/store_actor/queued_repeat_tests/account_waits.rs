use super::*;
use crate::store_actor::{tests, StoreActor};
use crate::store_reads::{StoreReadOutcome, StoreReadReply, StoreReadRequest};
use broca_protocol::SubmissionId;
use broca_session_store::backend::SessionAddr;
use broca_session_store::idindex::IdKind;
use broca_session_store::record::{
    AccountWait, AccountWaitReason, SendWaitReason, SendWaiting, SessionHold,
};
use cortexkit_role_llm_runner::send::SendReply;
use serde_json::Value;

#[cfg(feature = "test-clock")]
mod agreement;
#[cfg(feature = "test-clock")]
mod going_run;

fn hold(on: bool, rev: u64, at_ms: u64) -> Record {
    Record::SessionHold(SessionHold {
        on,
        rev,
        reason: on.then(|| "auth_required".into()),
        at_ms,
    })
}

fn waits(outcome: SendOutcome, run: &str) -> Value {
    let reply = crate::serve::send_status_reply(outcome, &RunId(run.into()), || Ok(None)).unwrap();
    let value = serde_json::to_value(reply).unwrap();
    let contract: SendReply = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(serde_json::to_value(contract).unwrap(), value);
    assert_eq!(value["state"], "pending");
    assert_eq!(value["submission_id"], format!("sub-{run}"));
    value
}

#[tokio::test]
async fn fresh_and_repeated_account_waits_share_precedence_without_changing_send_identity() {
    use broca_session_loop::queue;
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let addr = SessionAddr(tests::ADDR.into());
    let mut session = Session::create(
        backend,
        addr.clone(),
        tests::triple(),
        &tests::deployment(),
        false,
    )
    .await
    .unwrap();
    session.append(&[hold(true, 1, 100)], true).await.unwrap();
    session.close().await.unwrap();
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let gate = Arc::new(Notify::new());
    let (commands, served) = reopen(
        backend,
        Arc::new(executor(vec![auth_failure()], Some(gate.clone()))),
        &parts,
    )
    .await;
    let first = plain(&commands, "k1", request("first")).await;
    assert!(matches!(first, SendOutcome::Active { .. }), "{first:?}");
    broca_test_support::wait_until("the first provider call is in flight", || async {
        let StoreReadReply::RunStatusReply(reply) = actor_read(
            &commands,
            StoreReadRequest::RunStatusReply(RunId("r-k1".into())),
        )
        .await
        else {
            panic!("expected a run status");
        };
        let status = serde_json::to_value(reply.unwrap()).unwrap();
        (status["step"]["step_id"] == 1)
            .then_some(())
            .ok_or_else(|| status.to_string())
    })
    .await;
    let held = json!({"party":"person", "reason":"auth_required", "since_ms":100});
    let ordinary = waits(plain(&commands, "k2", request("second")).await, "r-k2");
    assert_eq!(ordinary["send_awaits"], held);
    assert_eq!(
        waits(plain(&commands, "k2", request("second")).await, "r-k2"),
        ordinary
    );
    assert_eq!(status_reply(&commands, "r-k2", "k2").await, ordinary);
    for (name, modes, expected) in [
        ("idle", &["idle_start"][..], held.clone()),
        ("steer", &["steer", "idle_start"][..], Value::Null),
    ] {
        let run = format!("r-{name}");
        let first = waits(
            order_as(&commands, modes, name, request("ordered")).await,
            &run,
        );
        assert_eq!(first["send_awaits"], expected);
        assert_eq!(status_reply(&commands, &run, name).await, first);
    }
    until_idle(&commands, &gate).await;
    drop(commands);
    let _ = served.await.unwrap();

    let session = Session::load(backend, addr, &tests::triple(), &tests::deployment())
        .await
        .unwrap();
    let idle_executor = Arc::new(executor(vec![], None));
    let mut actor = StoreActor::new(tests::bind(), session, idle_executor, Box::new(parts));
    let mut queued = actor
        .session
        .find_id(IdKind::SubmissionId, "sub-r-k2")
        .await
        .unwrap()
        .into_iter()
        .find_map(|(_, record)| match record {
            Record::QueuedSend(send) => Some(send),
            _ => None,
        })
        .unwrap();
    queued.submission_id = "sub-r-wait".into();
    queued.send_id = Some("wait".into());
    queued.wait_for_account = Some(true);
    let mut receipt = queued.receipt.as_ref().unwrap().parse();
    receipt["send_awaits"] =
        json!({"party":"runner", "reason":"runner_restart", "since_ms":1, "deadline_ms":10});
    queued.receipt = Some(receipt.into());
    let restart = queue::send_awaits(&queued).unwrap();
    let record = AccountWait {
        submission_id: queued.submission_id.clone(),
        since_ms: 20,
        cause_since_ms: 25,
        reason: AccountWaitReason::AccountLimit,
        next_ms: None,
        pool_reset: None,
    };
    let vault = SendWaiting {
        submission_id: queued.submission_id.clone(),
        reason: SendWaitReason::CredentialVaultUnavailable,
        first_refused_ms: 80,
        waiting: true,
        at_ms: 80,
    };
    actor
        .session
        .append(
            &[
                Record::QueuedSend(queued),
                Record::AccountWait(record.clone()),
                Record::SendWaiting(vault.clone()),
            ],
            true,
        )
        .await
        .unwrap();
    assert_eq!(fresh(&actor, &restart).await["send_awaits"], held);
    actor
        .session
        .append(&[hold(true, 2, 200)], true)
        .await
        .unwrap();
    assert_eq!(
        fresh(&actor, &restart).await["send_awaits"],
        held,
        "hold keeps its original time"
    );
    actor
        .session
        .append(&[hold(false, 3, 300)], true)
        .await
        .unwrap();
    assert_eq!(
        fresh(&actor, &restart).await["send_awaits"],
        json!({
            "party":"runner", "reason":"credential_vault_unavailable", "since_ms":80, "deadline_ms":300080
        }),
        "a recorded vault wait remains visible past its deadline"
    );
    actor
        .session
        .append(
            &[
                Record::AccountWait(AccountWait {
                    reason: AccountWaitReason::AuthRequired,
                    cause_since_ms: 400,
                    ..record
                }),
                Record::SendWaiting(SendWaiting {
                    waiting: false,
                    at_ms: 401,
                    ..vault
                }),
            ],
            true,
        )
        .await
        .unwrap();
    let expected = fresh(&actor, &restart).await;
    assert_eq!(
        expected["send_awaits"],
        json!({
            "party":"person", "reason":"auth_required", "since_ms":400, "person":{"action":"sign_in"}
        })
    );

    let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
    let commands = Commands::over(sender, backend);
    let served = tokio::spawn(actor.serve(receiver));
    assert_eq!(
        waits(plain(&commands, "wait", request("second")).await, "r-wait"),
        expected
    );
    assert_eq!(status_reply(&commands, "r-wait", "wait").await, expected);
    assert_eq!(
        plain(&commands, "wait", request("different")).await,
        SendOutcome::SendIdReuse { differing: "input" }
    );
    assert_eq!(
        order(&commands, "wait", request("second")).await,
        other_delivery()
    );
    assert!(
        waits(plain(&commands, "k2", request("second")).await, "r-k2")
            .get("send_awaits")
            .is_none()
    );
    drop(commands);
    let session = served.await.unwrap();
    assert_eq!(started(&session).await, ["r-k1"]);
    assert_eq!(session.operations.queue.len(), 4);
}

async fn fresh(
    actor: &StoreActor<&'static MemoryBackend>,
    restart: &cortexkit_role_llm_runner::awaits::RunAwaits,
) -> Value {
    waits(
        actor
            .pending_reply(SubmissionId("sub-r-wait".into()), Some(restart), None)
            .await,
        "r-wait",
    )
}

async fn status_reply(commands: &Commands, run: &str, send_id: &str) -> Value {
    let request = StoreReadRequest::SendStatus {
        include_replaced: false,
        recheck_access: false,
        assigned: Some(RunId(run.into())),
        send_id: send_id.into(),
        principal: None,
    };
    let StoreReadReply::SendStatus(reply) = actor_read(commands, request).await else {
        panic!("expected a send status");
    };
    serde_json::to_value(reply.unwrap()).unwrap()
}

async fn actor_read(commands: &Commands, request: StoreReadRequest) -> StoreReadReply {
    let (reply, answer) = oneshot::channel();
    commands
        .send(LineageCmd::StoreRead {
            request: Box::new(request),
            reply,
        })
        .unwrap();
    let StoreReadOutcome::Served(reply) = answer.await.unwrap() else {
        panic!("the actor's status was not served");
    };
    *reply
}
