//! The context limit of a message that joins a running turn if it can and names none itself.

use std::sync::Arc;

use broca_protocol::request::InheritedParam;
use broca_protocol::{Delivery, ModelHandle, RunId, SubmissionRequest};
use broca_session_loop::parts::{MemoryParts, SharedParts};
use broca_session_loop::queue;
use broca_session_store::backend::MemoryBackend;
use broca_session_store::record::Record;
use broca_session_store::session::Session;
use serde_json::json;
use tokio::sync::oneshot;

use super::super::tests::{
    actor, actor_with, executor, idle, reopen, send_as, text_step, untooled, Commands,
};
use crate::actor::{LineageCmd, SendKey, SendOutcome};
use crate::executor::RunKind;

const SMALL: (&str, u64) = ("small", 180_000);
const LARGE: (&str, u64) = ("large", 500_000);

/// A person's message on `model`. The serving layer lists every parameter it leaves out.
fn message(model: &str) -> SubmissionRequest {
    let mut request = untooled("and this");
    request.model = ModelHandle::new("stub", model);
    request.inherit_frozen = InheritedParam::ALL
        .iter()
        .map(|(param, _)| *param)
        .filter(|param| *param != InheritedParam::Model)
        .collect();
    request
}

async fn send(commands: &Commands, run_id: &str, request: SubmissionRequest) -> SendOutcome {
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
                run_id: Some(RunId(run_id.into())),
                request: Box::new(request),
                kind: RunKind::FreshOrResume,
                key: SendKey::Minted,
                skip_materialization: false,
                delivery: Delivery::Queue,
                plan: None,
                order: Some(Box::new(
                    serde_json::from_value(json!({"modes": ["steer", "idle_start"]})).unwrap(),
                )),
            },
            reply,
        })
        .unwrap();
    answer.await.unwrap()
}

/// Each run's window in a session whose first run is on the small model and asked for `asked`,
/// followed by a message on each of `models`.
async fn windows(asked: Option<u64>, models: &[&str]) -> Vec<Option<u64>> {
    let steps = (0..=models.len())
        .map(|n| text_step(&format!("a{n}"), "hello"))
        .collect();
    let mut runs = executor(steps, None);
    runs.windows = [SMALL, LARGE].into();
    let (commands, served, _) = actor(runs).await;
    let mut first = untooled("first");
    first.model = ModelHandle::new("stub", SMALL.0);
    first.context_limit = asked;
    let outcome = send_as(&commands, "r0", first, SendKey::Minted, Delivery::Queue).await;
    assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
    idle(&commands).await;
    for (n, model) in models.iter().enumerate() {
        let outcome = send(&commands, &format!("r{}", n + 1), message(model)).await;
        assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
        idle(&commands).await;
    }
    drop(commands);
    frozen_windows(served.await.unwrap()).await
}

/// The window that each run of `session` froze.
async fn frozen_windows(session: Session<&'static MemoryBackend>) -> Vec<Option<u64>> {
    let mut windows = Vec::new();
    for (_, record) in session.open_log_records().await.unwrap() {
        if let Record::RunStart(start) = record {
            windows.push(start.context_limit);
        }
    }
    windows
}

/// The window that routing gave the run before belongs to that run. A message after a change of
/// the model gets the new model's window, larger or smaller.
#[tokio::test]
async fn a_message_gets_the_window_of_its_own_model() {
    assert_eq!(
        windows(None, &[LARGE.0, SMALL.0, LARGE.0]).await,
        [Some(180_000), Some(500_000), Some(180_000), Some(500_000)]
    );
}

/// A limit that a caller asked for goes on for the messages after it that name none.
#[tokio::test]
async fn a_limit_a_caller_asked_for_goes_on() {
    assert_eq!(
        windows(Some(100_000), &[SMALL.0, LARGE.0]).await,
        [Some(100_000); 3]
    );
    // One above the window lowers nothing, and is still there for a model with a larger one.
    assert_eq!(
        windows(Some(300_000), &[SMALL.0, LARGE.0]).await,
        [Some(180_000), Some(180_000), Some(300_000)]
    );
}

/// A message that an earlier version accepted carries the window of the run before it as if its
/// caller had asked for that. It takes the one of its own model when it starts.
#[tokio::test]
async fn a_message_left_waiting_by_an_earlier_version_gets_the_window_of_its_own_model() {
    let mut parts = SharedParts::new(Box::new(MemoryParts::default()));
    let runs = || {
        let mut runs = executor(vec![text_step("a0", "hello")], None);
        runs.windows = [SMALL, LARGE].into();
        runs
    };
    let (commands, served, backend) = actor_with(runs(), parts.clone()).await;
    let mut first = untooled("first");
    first.model = ModelHandle::new("stub", SMALL.0);
    let outcome = send_as(&commands, "r0", first, SendKey::Minted, Delivery::Queue).await;
    assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
    idle(&commands).await;
    drop(commands);
    let mut session = served.await.unwrap();
    let mut request = message(LARGE.0);
    request.context_limit = Some(SMALL.1);
    let waiting = queue::queued_send(
        "sub-r1",
        None,
        &request,
        &queue::Receipt::default(),
        queue::Queued::default(),
        None,
        &mut parts,
    )
    .unwrap();
    session
        .append(&[Record::QueuedSend(waiting)], true)
        .await
        .unwrap();
    drop(session);

    let (commands, served) = reopen(backend, Arc::new(runs()), &parts).await;
    idle(&commands).await;
    drop(commands);
    assert_eq!(
        frozen_windows(served.await.unwrap()).await,
        [Some(SMALL.1), Some(LARGE.1)]
    );
}
