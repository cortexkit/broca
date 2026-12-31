//! A held run while everything its session runs is being stopped, by a stop that isn't about it.

use super::*;
use crate::actor::CancelOutcome;
use crate::store_actor::stop_all_tests::{ask, hold};

/// A session whose first run ended and whose second waits for a held call.
async fn held_second() -> Side {
    let steps = vec![
        super::super::super::tests::text_step("m0", "first answer"),
        super::super::super::tests::read_step("m1"),
        super::super::super::tests::text_step("m2", "done"),
    ];
    let side = Side::new(true, Cipher::None, steps).await;
    side.send().await;
    side.idle().await;
    side.send_run("r2").await;
    side.idle().await;
    side
}

async fn second(side: &Side) -> Value {
    let status = side.registry.run_status(&side.key, RunId("r2".into()));
    serde_json::to_value(status.await.unwrap()).unwrap()
}

fn asked(side: &Side) -> usize {
    side.executor.provider.inner.calls().len()
}

/// The late result comes once, during two stops. The run takes it when the second one is over.
#[tokio::test]
async fn a_late_result_waits_until_the_last_stop_is_over() {
    let side = held_second().await;
    let first = hold(&side.registry, &side.key, "r1").await;
    let last = hold(&side.registry, &side.key, "r1").await;
    let status = second(&side).await;
    let key = status["held_calls"][0]["call_key"].as_str().unwrap();
    let id = ToolCallId("c1".into());
    let _synced = side.executor.slots.deposit(
        &side.key,
        &id,
        key,
        ToolResult {
            tool_call_id: id.clone(),
            output: ToolOutput::Text {
                text: "late answer".into(),
            },
            cut: None,
            provider_error_code: None,
            refused: false,
            is_error: false,
        },
    );
    side.registry
        .resume_for_late_result(&side.key)
        .await
        .unwrap();
    assert_eq!(second(&side).await, status);
    drop(first);
    // The session's writer answers this status question only after it saw the first stop end.
    side.idle().await;
    assert_eq!(second(&side).await, status);
    assert_eq!(asked(&side), 2);
    drop(last);
    broca_test_support::wait_until("the held run goes on by itself", || async {
        let status = second(&side).await;
        if status["state"] == "completed" {
            Ok(())
        } else {
            Err(status.to_string())
        }
    })
    .await;
    assert_eq!(asked(&side), 3);
    let request = format!("{:?}", side.executor.provider.inner.calls()[2]);
    assert!(request.contains("late answer"), "{request}");
    assert_eq!(side.executor.tools.0.load(Ordering::SeqCst), 1);
    assert!(side.registry.stop_and_seal().await);
}

#[tokio::test]
async fn a_held_run_can_be_cancelled_during_a_stop() {
    let side = held_second().await;
    let held = hold(&side.registry, &side.key, "r1").await;
    let outcome = side
        .registry
        .route_cancel_at(
            &side.key,
            RunId("r2".into()),
            broca_records::record::RunCancelAt::Now,
        )
        .await
        .unwrap();
    assert_eq!(outcome, CancelOutcome::Ack);
    side.idle().await;
    assert_eq!(second(&side).await["state"], "cancelled");
    drop(held);
    side.idle().await;
    assert_eq!(asked(&side), 2);
    assert!(side.registry.stop_and_seal().await);
}

#[tokio::test]
async fn a_steer_queues_during_stop_all_cancellation_and_runs_once_after_the_hold() {
    use broca_protocol::{Delivery, DeliveryMode, DeliveryOrder};
    use cortexkit_role_llm_runner::promote::{PromoteReply, PromoteRequest};
    use tokio::sync::oneshot;

    let text = super::super::super::tests::text_step;
    let side = Side::new(
        true,
        Cipher::None,
        vec![
            super::super::super::tests::read_step("held"),
            text("m2", "ordered answer"),
            text("m3", "steer answer"),
        ],
    )
    .await;
    side.send().await;
    side.idle().await;
    let cut = RunCut::default();
    *side.executor.before_resume.lock().unwrap() = Some(cut.clone());
    let actor = side.registry.actor_for(&side.key).await.unwrap();
    let (ask, held, mut stopped) = ask("cancel-r1", "r1");
    assert!(actor
        .send(crate::actor::LineageCmd::StopAll(Box::new(ask)))
        .await
        .is_ok());
    cut.wait("the cancellation task is out after the cancel became durable")
        .await;
    assert!(matches!(
        stopped.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));

    let send = |id: &str, words: &str, delivery, order: Option<DeliveryOrder>| {
        let mut request = request(words);
        request.principal = Some(owner());
        request.tools = None;
        side.registry.route_submission(
            &side.key,
            crate::session_cmd::ActorSend {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: None,
                retention: None,
                stop_sequences_named: false,
                conversation_key: None,
                title: None,
                run_id: Some(RunId(id.into())),
                request: Box::new(request),
                kind: RunKind::FreshOrResume,
                key: SendKey::SendId(id.into()),
                skip_materialization: false,
                delivery,
                plan: None,
                order: order.map(Box::new),
            },
        )
    };
    let order = DeliveryOrder {
        modes: vec![DeliveryMode::Steer],
        dedupe_key: None,
        expires_at_ms: None,
        template: None,
    };
    let pending = |id: &str| SendOutcome::Pending {
        submission_id: broca_protocol::SubmissionId(format!("sub-{id}")),
        send_awaits: None,
    };
    assert_eq!(
        send("ordered", "ordered words", Delivery::Queue, Some(order))
            .await
            .unwrap(),
        pending("ordered")
    );
    let (reply, promoted) = oneshot::channel();
    let promote = crate::promote::Ask {
        principal: Some(owner()),
        scope: broca_protocol::SendScope::Unstamped,
        request: PromoteRequest::new("ordered", "promote-ordered"),
    };
    assert!(actor
        .send(crate::actor::LineageCmd::Promote {
            ask: Box::new(promote),
            reply
        })
        .await
        .is_ok());
    assert_eq!(promoted.await.unwrap().unwrap(), PromoteReply::Promoted);
    for _ in 0..2 {
        assert_eq!(
            send("steer", "next steer words", Delivery::Steer, None)
                .await
                .unwrap(),
            pending("steer")
        );
    }
    assert_eq!(side.pending().await, ["sub-ordered", "sub-steer"]);

    cut.proceed.notify_one();
    let end =
        broca_test_support::wait_for("the cancellation writes its durable end", stopped, || {
            "stop_all is still waiting for the run".into()
        })
        .await;
    assert!(matches!(end.unwrap(), crate::stop_all::Ended::Stopped(_)));
    side.idle().await;
    assert_eq!(side.status().await["state"], "cancelled");
    assert_eq!(side.pending().await, ["sub-ordered", "sub-steer"]);
    assert_eq!(
        asked(&side),
        1,
        "neither send starts while the stop is held"
    );
    drop(held);

    broca_test_support::wait_until("both queued sends run after the stop", || async {
        let calls = asked(&side);
        if calls == 3 {
            Ok(())
        } else {
            Err(format!("expected three provider calls, got {calls}"))
        }
    })
    .await;
    side.idle().await;
    assert!(side.pending().await.is_empty());
    let calls = side.executor.provider.inner.calls();
    assert_eq!(calls.len(), 3);
    let ordered = format!("{:?}", calls[1]);
    let steer = format!("{:?}", calls[2]);
    assert!(!ordered.contains("next steer words"), "{ordered}");
    assert_eq!(ordered.matches("ordered words").count(), 1, "{ordered}");
    assert_eq!(steer.matches("next steer words").count(), 1, "{steer}");
    assert!(side.registry.stop_and_seal().await);
}

/// A busy writer prevents the permission check from finishing, before cancellation is requested.
/// Only an already recorded stop can be retried. The timeout says nothing about whether the
/// earlier turn ended, and even a saved answer must not be handed out without permission.
#[tokio::test]
async fn a_stop_that_waits_too_long_for_the_writer_may_come_again_only_with_a_recorded_turn() {
    use crate::stop_all::{Ask, StopAllError};
    use cortexkit_role_llm_runner::stop_all::StopAllRequest;
    let dir = scratch_dir();
    let key = BindIdentity::new(dir.join("project"), "held-comparison", "s1");
    let steps = vec![super::super::super::tests::text_step("m1", "done")];
    let gate = Arc::new(Notify::new());
    let tools = Arc::default();
    let side = Side::at(
        dir.clone(),
        key,
        true,
        Cipher::None,
        steps,
        tools,
        Some(gate.clone()),
    )
    .await;
    side.send().await;
    let address = broca_core::session_addr(&side.key);
    let requests = Arc::new(broca_store::SqliteStore::open_in_memory().unwrap());
    requests
        .begin_stop_all(&address, "known", "[null,null]", 1)
        .unwrap();
    requests
        .begin_stop_all(&address, "answered", "an earlier turn", 1)
        .unwrap();
    assert!(requests
        .keep_stop_all_reply(&address, "answered", "{}")
        .unwrap());
    side.registry.stop_alls().set_replies(requests.clone());

    // Each of these waits some seconds for a database that another connection is writing to.
    let path = dir.join("busy.db");
    let busy = Arc::new(broca_store::SqliteStore::open(&path).unwrap());
    let other = broca_store::open_sqlite_writer(&path, rusqlite::OpenFlags::default()).unwrap();
    other.execute_batch("BEGIN IMMEDIATE").unwrap();
    let actor = side.registry.actor_for(&side.key).await.unwrap();
    let mut waiting = Vec::new();
    for _ in 0..8 {
        let (held, hold) = tokio::sync::oneshot::channel();
        let (reply, answer) = tokio::sync::oneshot::channel();
        let ask = Ask {
            request_id: "busy".into(),
            requests: busy.clone(),
            recorded: Arc::default(),
            run_id: None,
            sender: None,
            hold,
            reply,
        };
        let sent = actor.send(crate::actor::LineageCmd::StopAll(Box::new(ask)));
        assert!(sent.await.is_ok());
        waiting.push((held, answer));
    }
    let owner = owner();
    let scope = broca_protocol::SendScope::DaemonWithoutScopes;
    let stop = |request_id: &str| {
        crate::stop_all::serve(
            &side.registry,
            &side.key,
            StopAllRequest::new(request_id),
            Some(&owner),
            &scope,
        )
    };
    let (unknown, known, answered) = tokio::join!(stop("unknown"), stop("known"), stop("answered"));
    assert!(
        matches!(unknown, Err(StopAllError::Unconfirmed)),
        "{unknown:?}"
    );
    for result in [known, answered] {
        assert!(
            matches!(&result, Err(StopAllError::Serve(crate::serve::ServeError::Transient(message)))
                if message.contains("check who may stop")),
            "{result:?}"
        );
    }
    drop(waiting);
    other.execute_batch("COMMIT").unwrap();

    assert_eq!(side.status().await["state"], "active");
    gate.notify_one();
    side.idle().await;
    assert_eq!(side.status().await["state"], "completed");
    assert_eq!(
        requests.stop_all_request(&address, "unknown").unwrap(),
        None
    );
    assert_eq!(
        requests
            .stop_all_request(&address, "known")
            .unwrap()
            .unwrap()
            .reply,
        None
    );
    assert_eq!(
        requests
            .stop_all_request(&address, "answered")
            .unwrap()
            .unwrap()
            .reply
            .as_deref(),
        Some("{}")
    );
    assert!(side.registry.stop_and_seal().await);
}

/// Sends a message that starts a run unless it has to wait.
async fn message(side: &Side, run_id: &str) -> SendOutcome {
    let mut request = request("more");
    request.principal = Some(owner());
    request.tools = None;
    side.registry
        .route_submission(
            &side.key,
            crate::session_cmd::ActorSend {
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
                key: SendKey::Minted,
                skip_materialization: false,
                delivery: broca_protocol::Delivery::Queue,
                plan: None,
                order: None,
            },
        )
        .await
        .unwrap()
}

type Served = Result<Value, crate::stop_all::StopAllError>;

/// Stops everything as a request that comes over a connection, which can be dropped.
fn stop_request(side: &Side) -> tokio::task::JoinHandle<Served> {
    let (registry, key) = (side.registry.clone(), side.key.clone());
    tokio::spawn(async move {
        let request = cortexkit_role_llm_runner::stop_all::StopAllRequest::new("stop");
        let scope = broca_protocol::SendScope::DaemonWithoutScopes;
        crate::stop_all::serve(&registry, &key, request, Some(&owner()), &scope).await
    })
}

/// A chat with one finished run and `later` answers, and where its requests are kept.
async fn finished_with(later: &[&str]) -> (Side, Arc<broca_store::SqliteStore>) {
    let steps = ["first"].iter().chain(later);
    let steps = steps.map(|text| super::super::super::tests::text_step(text, text));
    let side = Side::new(true, Cipher::None, steps.collect()).await;
    let requests = Arc::new(broca_store::SqliteStore::open_in_memory().unwrap());
    side.registry.stop_alls().set_replies(requests.clone());
    side.send().await;
    side.idle().await;
    (side, requests)
}

/// The caller goes away while its answer is being stored. Until that is done no message starts, and
/// an equal request waits and gets that answer.
#[tokio::test]
async fn an_answer_being_stored_outlives_its_caller() {
    let (side, requests) = finished_with(&["second"]).await;
    let (began, saving) = tokio::sync::oneshot::channel();
    let (go_on, gate) = std::sync::mpsc::channel::<()>();
    *side.registry.stop_alls().before_save.lock().unwrap() = Some(Box::new(move || {
        let _ = began.send(());
        let _ = gate.recv();
    }));
    let first = stop_request(&side);
    saving.await.unwrap();
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());

    let sent = message(&side, "r2").await;
    assert!(matches!(sent, SendOutcome::Pending { .. }), "{sent:?}");
    let equal = stop_request(&side);
    side.idle().await;
    assert_eq!(asked(&side), 1);
    assert!(!equal.is_finished());
    go_on.send(()).unwrap();
    let reply = equal.await.unwrap().unwrap();
    let address = broca_core::session_addr(&side.key);
    let kept = requests.stop_all_request(&address, "stop").unwrap();
    let kept: Value = serde_json::from_str(&kept.unwrap().reply.unwrap()).unwrap();
    assert_eq!(reply, kept);
    broca_test_support::wait_until("the message runs", || async {
        let status = second(&side).await;
        if status["state"] == "completed" {
            Ok(())
        } else {
            Err(status.to_string())
        }
    })
    .await;
    assert!(side.registry.stop_and_seal().await);
}

/// The record of the request is gone when its answer is to be stored. The caller isn't given an
/// answer that a repeat wouldn't get.
#[tokio::test]
async fn an_answer_that_cannot_be_kept_is_not_given() {
    let (side, requests) = finished_with(&[]).await;
    let address = broca_core::session_addr(&side.key);
    let store = requests.clone();
    *side.registry.stop_alls().before_save.lock().unwrap() = Some(Box::new(move || {
        assert_eq!(store.forget_stop_all_replies(&address).unwrap(), 1);
    }));
    let answer = stop_request(&side).await.unwrap();
    assert!(
        matches!(answer, Err(crate::stop_all::StopAllError::Unconfirmed)),
        "{answer:?}"
    );
    assert!(side.registry.stop_and_seal().await);
}
