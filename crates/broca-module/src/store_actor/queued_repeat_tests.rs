//! A repeat of a message that waits in the queue: one whose first answer got lost, and one that
//! asks for something else under the same id.

use std::sync::Arc;

use broca_protocol::{Delivery, PauseReason, RunId, SubmissionRequest};
use broca_session_loop::parts::{MemoryParts, SharedParts};
use broca_session_loop::Writer as _;
use broca_session_store::backend::{BackendError, MemoryBackend};
use broca_session_store::record::{Pause, Record};
use broca_session_store::session::{Session, SessionError};
use serde_json::json;
use tokio::sync::{oneshot, Notify};

use super::tests::{
    actor_with, auth_failure, executor, idle, plan_manifest, reopen, request, send_as,
    send_planned, send_with, status, text_step, untooled, Commands,
};
use crate::actor::{LineageCmd, LineageStatus, SendKey, SendOutcome};
use crate::executor::RunKind;

mod account_waits;
mod current_occurrence;

const MODES: [&str; 2] = ["tool_result", "idle_start"];

/// The answer to a repeat that asks for another delivery than the message that waits.
fn other_delivery() -> SendOutcome {
    SendOutcome::SendIdReuse {
        differing: "delivery",
    }
}

/// Sends `request` under the id `key`, as an ordered send that can start a turn.
async fn order(commands: &Commands, key: &str, request: SubmissionRequest) -> SendOutcome {
    order_as(commands, &MODES, key, request).await
}

/// Sends `request` under the id `key`, to be delivered by the first of `modes` that is possible.
async fn order_as(
    commands: &Commands,
    modes: &[&str],
    key: &str,
    request: SubmissionRequest,
) -> SendOutcome {
    let key = SendKey::SendId(key.into());
    let run_id = format!("r-{}", key.send_id().unwrap());
    let request = commands.caller().shape(&run_id, &key, request);
    let (reply, answer) = oneshot::channel();
    commands
        .send(LineageCmd::Send {
            send: crate::session_cmd::ActorSend {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: None,
                retention: None,
                stop_sequences_named: false,
                conversation_key: None,
                title: None,
                run_id: Some(RunId(run_id)),
                request: Box::new(request),
                kind: RunKind::FreshOrResume,
                key,
                skip_materialization: false,
                delivery: Delivery::Queue,
                plan: None,
                order: Some(Box::new(
                    serde_json::from_value(json!({ "modes": modes })).unwrap(),
                )),
            },
            reply,
        })
        .unwrap();
    answer.await.unwrap()
}

async fn plain(commands: &Commands, key: &str, request: SubmissionRequest) -> SendOutcome {
    let run_id = format!("r-{key}");
    send_with(commands, &run_id, request, SendKey::SendId(key.into())).await
}

/// Sends `request` under the id `key`, delivered as `delivery`.
async fn deliver(
    commands: &Commands,
    delivery: Delivery,
    key: &str,
    request: SubmissionRequest,
) -> SendOutcome {
    let run_id = format!("r-{key}");
    let key = SendKey::SendId(key.into());
    send_as(commands, &run_id, request, key, delivery).await
}

/// Lets every model call through until no turn runs.
async fn until_idle(commands: &Commands, gate: &Notify) {
    broca_test_support::wait_until("no turn runs", || async {
        gate.notify_one();
        match status(commands).await {
            LineageStatus::Idle => Ok(()),
            other => Err(format!("{other:?}")),
        }
    })
    .await;
}

/// The turns that `session` started, in order. None of its messages joined one as a steer.
async fn started(session: &Session<&'static MemoryBackend>) -> Vec<String> {
    let mut started = Vec::new();
    for (_, record) in session.open_log_records().await.unwrap() {
        match record {
            Record::RunStart(start) => started.push(start.run_id),
            Record::Steer(steer) => panic!("a message joined a turn: {steer:?}"),
            _ => {}
        }
    }
    started
}

fn is_pending(outcome: &SendOutcome, key: &str) {
    assert!(
        matches!(outcome, SendOutcome::Pending { submission_id, .. }
            if submission_id.0 == format!("sub-r-{key}")),
        "{outcome:?}"
    );
}

/// A message was accepted behind a turn that then paused for a sign-in. Its repeat is told that the
/// message still waits. A new message is refused because of the pause, and another text under the
/// same id because that id is taken. Once the turn has ended, each message runs once.
#[tokio::test]
async fn a_repeat_of_a_waiting_send_is_pending_while_the_turn_is_paused() {
    let gate = Arc::new(Notify::new());
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let mut steps = vec![auth_failure()];
    steps.extend((1..=3).map(|n| text_step(&format!("a{n}"), "hello")));
    let (commands, served, _) = actor_with(executor(steps, Some(gate.clone())), parts).await;
    let first = plain(&commands, "k1", request("first")).await;
    assert!(matches!(first, SendOutcome::Active { .. }), "{first:?}");
    is_pending(&plain(&commands, "k2", request("second")).await, "k2");
    is_pending(&order(&commands, "k3", request("third")).await, "k3");
    until_idle(&commands, &gate).await;

    is_pending(&plain(&commands, "k2", request("second")).await, "k2");
    is_pending(&order(&commands, "k3", request("third")).await, "k3");
    let new = plain(&commands, "k4", request("new")).await;
    assert!(
        matches!(
            new,
            SendOutcome::RunPaused {
                reason: broca_protocol::PauseReason::AuthRequired,
                ..
            }
        ),
        "{new:?}"
    );
    let other = plain(&commands, "k2", request("another text")).await;
    assert_eq!(other, SendOutcome::SendIdReuse { differing: "input" });

    let resumed = plain(&commands, "k1", request("first")).await;
    assert!(matches!(resumed, SendOutcome::Active { .. }), "{resumed:?}");
    until_idle(&commands, &gate).await;
    drop(commands);
    let session = served.await.unwrap();
    assert_eq!(started(&session).await, ["r-k1", "r-k2", "r-k3"]);
}

/// Two messages wait behind the running turn. Their app sends each again under its id, now to join
/// the turn or to stop it. It hears that the id is taken by a message with another delivery. The
/// turn goes on without them, and each message runs once, in its own turn.
#[tokio::test]
async fn a_waiting_send_cannot_also_join_the_running_turn() {
    let gate = Arc::new(Notify::new());
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let steps = (1..=4).map(|n| text_step(&format!("a{n}"), "hello"));
    let (commands, served, _) =
        actor_with(executor(steps.collect(), Some(gate.clone())), parts).await;
    let first = plain(&commands, "k1", request("first")).await;
    assert!(matches!(first, SendOutcome::Active { .. }), "{first:?}");
    is_pending(&plain(&commands, "k2", request("second")).await, "k2");
    is_pending(&order(&commands, "k3", request("third")).await, "k3");

    for delivery in [Delivery::Steer, Delivery::Interrupt] {
        for (key, text) in [("k2", "second"), ("k3", "third")] {
            let other = deliver(&commands, delivery, key, request(text)).await;
            assert_eq!(other, other_delivery(), "{key} as {delivery:?}");
        }
    }
    is_pending(&plain(&commands, "k2", request("second")).await, "k2");
    is_pending(&order(&commands, "k3", request("third")).await, "k3");

    until_idle(&commands, &gate).await;
    drop(commands);
    let session = served.await.unwrap();
    assert_eq!(started(&session).await, ["r-k1", "r-k2", "r-k3"]);
    assert!(session.operations().queue.is_empty());
}

/// The same while the turn is paused for a restart, when a steer is written down for the time after
/// it.
#[tokio::test]
async fn a_waiting_send_cannot_also_join_a_turn_paused_for_a_restart() {
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let steps = vec![text_step("a1", "hello")];
    let (commands, served, backend) = actor_with(executor(steps, None), parts.clone()).await;
    let first = plain(&commands, "k1", request("first")).await;
    assert!(matches!(first, SendOutcome::Active { .. }), "{first:?}");
    idle(&commands).await;
    drop(commands);
    let mut session = served.await.unwrap();
    let paused = Record::Pause(Pause {
        run_id: "r-k1".into(),
        reason: PauseReason::Restart,
        ts_ms: broca_core::clock::epoch_millis(),
        error: None,
        account_limit: None,
        spend_limit: None,
        unsettled: None,
        routing_admission: None,
    });
    session.append(&[paused], true).await.unwrap();
    drop(session);
    let (commands, served) = reopen(backend, Arc::new(executor(vec![], None)), &parts).await;

    is_pending(&plain(&commands, "k2", request("second")).await, "k2");
    let other = deliver(&commands, Delivery::Steer, "k2", request("second")).await;
    assert_eq!(other, other_delivery());
    drop(commands);
    let session = served.await.unwrap();
    assert_eq!(started(&session).await, ["r-k1"]);
    let queue = &session.operations().queue;
    let waits: Vec<_> = (queue.iter())
        .map(|send| send.submission_id.as_str())
        .collect();
    assert_eq!(waits, ["sub-r-k2"]);
}

/// A note waits for a turn that somebody else starts. Sent again under its id without its list, it
/// would start one itself, and the note would still wait for the turn after that.
#[tokio::test]
async fn a_waiting_note_cannot_also_start_a_turn() {
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let steps = (1..=3).map(|n| text_step(&format!("a{n}"), "hello"));
    let (commands, served, _) = actor_with(executor(steps.collect(), None), parts).await;
    let first = plain(&commands, "k1", request("first")).await;
    assert!(matches!(first, SendOutcome::Active { .. }), "{first:?}");
    idle(&commands).await;
    let note = || request("a note");
    let rides = ["tool_result"];
    is_pending(&order_as(&commands, &rides, "k2", note()).await, "k2");

    for delivery in [Delivery::Queue, Delivery::Steer, Delivery::Interrupt] {
        let other = deliver(&commands, delivery, "k2", note()).await;
        assert_eq!(other, other_delivery(), "{delivery:?}");
    }
    let other = order_as(&commands, &["idle_start"], "k2", note()).await;
    assert_eq!(other, other_delivery());
    is_pending(&order_as(&commands, &rides, "k2", note()).await, "k2");
    drop(commands);
    let session = served.await.unwrap();
    assert_eq!(started(&session).await, ["r-k1"]);
    assert_eq!(session.operations().queue.len(), 1);
}

/// What the sender of a repeat hears when the record of the first send can't be read: it may try
/// again when the read failed for the moment, and not when the record is damaged.
#[test]
fn a_repeat_may_be_sent_again_when_its_record_fails_to_read_for_a_moment() {
    let answer = |error: BackendError| {
        let error = crate::store_status::StatusError::from(SessionError::Backend(error));
        super::read_failed(&error.into(), super::SEND_RECORD)
    };
    let busy = answer(std::io::Error::other("too many open files").into());
    assert!(matches!(busy, SendOutcome::Transient(_)), "{busy:?}");
    let damaged = answer(BackendError::Corrupt("test"));
    assert!(matches!(damaged, SendOutcome::Error(_)), "{damaged:?}");
}

/// Between a message and its repeat the person chose another model. The message left its model to
/// the session, so it is the same one: it still waits, and only another text makes it another.
#[tokio::test]
async fn a_repeat_of_a_waiting_send_is_pending_after_the_model_changed() {
    let gate = Arc::new(Notify::new());
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let steps = vec![text_step("a1", "hello")];
    let (commands, served, _) = actor_with(executor(steps, Some(gate.clone())), parts).await;
    let on = |identity: &str, model: &str| {
        plan_manifest(
            identity,
            json!({"model": {"provider": "stub", "model": model}}),
        )
    };
    let first = send_planned(
        &commands,
        "r1",
        untooled("first"),
        "plan-1",
        Some(on("plan-1", "m")),
    )
    .await;
    assert!(matches!(first, SendOutcome::Active { .. }), "{first:?}");
    let left = |text: &str| {
        let mut request = untooled(text);
        request.model = broca_protocol::ModelHandle::new("", "");
        request
            .inherit_frozen
            .insert(broca_protocol::request::InheritedParam::Model);
        request
    };
    is_pending(&plain(&commands, "k1", left("one")).await, "k1");
    is_pending(&order(&commands, "k2", left("two")).await, "k2");
    let (reply, answer) = oneshot::channel();
    commands
        .send(LineageCmd::SessionRefresh {
            generation: 1,
            policy: "immediately".into(),
            manifest: Box::new(on("plan-2", "m2")),
            refetch: Vec::new(),
            system_note: None,
            model_change: Default::default(),
            reply,
        })
        .unwrap();
    let refreshed = answer.await.unwrap();
    assert!(
        matches!(
            refreshed,
            crate::actor::SessionRefreshOutcome::Accepted { .. }
        ),
        "{refreshed:?}"
    );

    is_pending(&plain(&commands, "k1", left("one")).await, "k1");
    is_pending(&order(&commands, "k2", left("two")).await, "k2");
    let reused = SendOutcome::SendIdReuse { differing: "input" };
    assert_eq!(plain(&commands, "k1", left("other")).await, reused);
    assert_eq!(order(&commands, "k2", left("other")).await, reused);
    drop(commands);
    served.abort();
}
