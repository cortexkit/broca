//! The model of a message that waits for its turn while the person chooses another one.

use std::sync::Arc;

use broca_protocol::reasoning_mode::ReasoningMode;
use broca_protocol::request::InheritedParam;
use broca_protocol::{Delivery, ModelHandle, RunId, SubmissionRequest};
use broca_session_loop::parts::{MemoryParts, SharedParts};
use broca_session_store::record::Record;
use serde_json::{json, Value};
use tokio::sync::{oneshot, Notify};

use super::super::tests::{
    actor_with, executor, idle, send_as, send_planned, status, text_step, untooled, Commands,
};
use super::refresh::{manifest, plan};
use crate::actor::{CancelOutcome, LineageCmd, LineageStatus, SendKey, SendOutcome};
use crate::executor::RunKind;

/// A message for the queue: its run, how it is delivered, the model it names, if it does, and
/// whether it asks for the persistent reasoning mode in place of an effort.
struct Message {
    run_id: &'static str,
    modes: Option<&'static [&'static str]>,
    names: Option<&'static str>,
    persistent: bool,
}

/// As a person's message is sent: it joins the running turn if it can, and leaves its model to the
/// session.
fn from_the_person(run_id: &'static str) -> Message {
    Message {
        run_id,
        modes: Some(&["steer", "idle_start"]),
        names: None,
        persistent: false,
    }
}

/// Unlike a steer, this message cannot join the preceding message's first step.
fn for_its_own_turn(run_id: &'static str) -> Message {
    Message {
        modes: None,
        ..from_the_person(run_id)
    }
}

async fn queue(commands: &Commands, message: &Message) {
    let mut request: SubmissionRequest = untooled("and this");
    request.reasoning_mode = message.persistent.then_some(ReasoningMode::Persistent);
    match message.names {
        Some(model) => request.model = ModelHandle::new("stub", model),
        None => {
            // What the serving layer leaves in the place of the model.
            request.model = ModelHandle::new("", "");
            request.inherit_frozen.insert(InheritedParam::Model);
        }
    }
    let outcome = match message.modes {
        None => {
            send_as(
                commands,
                message.run_id,
                request,
                SendKey::Minted,
                Delivery::Queue,
            )
            .await
        }
        Some(modes) => {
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
                        run_id: Some(RunId(message.run_id.into())),
                        request: Box::new(request),
                        kind: RunKind::FreshOrResume,
                        key: SendKey::Minted,
                        skip_materialization: false,
                        delivery: Delivery::Queue,
                        plan: None,
                        order: Some(Box::new(
                            serde_json::from_value(json!({"modes": modes})).unwrap(),
                        )),
                    },
                    reply,
                })
                .unwrap();
            answer.await.unwrap()
        }
    };
    assert!(
        matches!(outcome, SendOutcome::Pending { .. }),
        "{outcome:?}"
    );
}

/// Each run of a session with its model and effort: `messages` wait behind the run `r1` on the
/// model `m`, the person's choice becomes `choice`, and `r1` is stopped. With `written_for`, the
/// new plan's text is written for that model and refuses a run on another.
async fn runs_after_a_change(
    messages: &[Message],
    choice: Value,
    written_for: Option<Value>,
) -> Vec<(String, String, Option<String>)> {
    change_during_reply(messages, choice, written_for, false).await
}

async fn change_during_reply(
    messages: &[Message],
    choice: Value,
    written_for: Option<Value>,
    choose_first: bool,
) -> Vec<(String, String, Option<String>)> {
    let gate = Arc::new(Notify::new());
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let steps = (0..=messages.len())
        .map(|n| text_step(&format!("a{n}"), "hello"))
        .collect();
    let hold = Arc::new(super::super::tests::Hold::default());
    let mut executor = executor(steps, Some(gate.clone()));
    executor.provider.hold = Some(hold.clone());
    let (commands, served, _) = actor_with(executor, parts.clone()).await;
    let before = json!({"provider": "stub", "model": "m"});
    let first = send_planned(
        &commands,
        "r1",
        untooled("first"),
        "plan-1",
        Some(manifest(
            &plan("you write for m", &["read"], None, Some(before)),
            "plan-1",
        )),
    )
    .await;
    assert!(matches!(first, SendOutcome::Active { .. }), "{first:?}");
    tokio::time::timeout(
        broca_test_support::EVENT_HANG_GUARD,
        hold.reached.notified(),
    )
    .await
    .expect("the model is answering the first message");
    if !choose_first {
        for message in messages {
            queue(&commands, message).await;
        }
    }
    let (reply, answer) = oneshot::channel();
    commands
        .send(LineageCmd::SessionRefresh {
            generation: 1,
            policy: "immediately".into(),
            manifest: Box::new(manifest(
                &plan("you write anew", &["read"], written_for, Some(choice)),
                "plan-2",
            )),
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
    if choose_first {
        // The person chose a new model and pressed Enter before the old model finished.
        for message in messages {
            queue(&commands, message).await;
        }
    } else {
        let (reply, answer) = oneshot::channel();
        commands
            .send(LineageCmd::Cancel {
                run_id: RunId("r1".into()),
                at: broca_records::record::RunCancelAt::Now,
                reply,
            })
            .unwrap();
        assert_eq!(answer.await.unwrap(), CancelOutcome::Ack);
    }
    broca_test_support::wait_until("the waiting messages have run", || async {
        gate.notify_one();
        match status(&commands).await {
            LineageStatus::Idle => Ok(()),
            other => Err(format!("{other:?}")),
        }
    })
    .await;
    drop(commands);
    let session = served.await.unwrap();
    let mut runs = Vec::new();
    for (_, record) in session.open_log_records().await.unwrap() {
        match record {
            Record::RunStart(start) => {
                let admitted = broca_session_loop::run::admission_of_start(&start, &parts).unwrap();
                runs.push((start.run_id, admitted.model.model_id, admitted.variant));
            }
            Record::Retraction(ended) => panic!("a message never ran: {ended:?}"),
            _ => {}
        }
    }
    runs
}

fn run(run_id: &str, model: &str, effort: Option<&str>) -> (String, String, Option<String>) {
    (run_id.into(), model.into(), effort.map(str::to_owned))
}

#[tokio::test]
async fn a_steer_after_the_picker_change_starts_on_the_new_model_when_the_reply_ends() {
    let runs = change_during_reply(
        &[from_the_person("q1")],
        json!({"provider":"stub", "model":"m2", "variant":"high"}),
        Some(json!({"provider":"stub", "id":"m2", "variant":"high"})),
        true,
    )
    .await;
    assert_eq!(runs, [run("r1", "m", None), run("q1", "m2", Some("high"))]);
}

/// "It hangs, so I choose another model and press stop": the messages that wait run on the new
/// choice, whether the model changed or only its effort, and the plan that is written for it.
#[tokio::test]
async fn a_waiting_message_runs_on_the_model_chosen_meanwhile() {
    let other_model = runs_after_a_change(
        &[from_the_person("q1"), for_its_own_turn("q2")],
        json!({"provider": "stub", "model": "m2"}),
        Some(json!({"provider": "stub", "id": "m2"})),
    )
    .await;
    assert_eq!(
        other_model,
        [
            run("r1", "m", None),
            run("q1", "m2", None),
            run("q2", "m2", None)
        ]
    );
    let other_effort = runs_after_a_change(
        &[from_the_person("q1"), for_its_own_turn("q2")],
        json!({"provider": "stub", "model": "m", "variant": "high"}),
        Some(json!({"provider": "stub", "id": "m", "variant": "high"})),
    )
    .await;
    assert_eq!(
        other_effort,
        [
            run("r1", "m", None),
            run("q1", "m", Some("high")),
            run("q2", "m", Some("high"))
        ]
    );
}

/// A waiting message that names its own model keeps it.
#[tokio::test]
async fn a_waiting_message_keeps_the_model_it_names() {
    let named = Message {
        run_id: "q1",
        modes: Some(&["idle_start"]),
        names: Some("own"),
        persistent: false,
    };
    let runs = runs_after_a_change(
        &[named, for_its_own_turn("q2")],
        json!({"provider": "stub", "model": "m2"}),
        None,
    )
    .await;
    assert_eq!(
        runs,
        [
            run("r1", "m", None),
            run("q1", "own", None),
            run("q2", "m2", None)
        ]
    );
}

/// A waiting message that asks for a reasoning mode takes the model chosen meanwhile, but not that
/// choice's effort, which the mode replaces. The provider takes no run that names both.
#[tokio::test]
async fn a_waiting_message_with_a_reasoning_mode_takes_no_effort_with_the_model() {
    let persistent = Message {
        persistent: true,
        ..for_its_own_turn("q1")
    };
    let runs = runs_after_a_change(
        &[persistent, for_its_own_turn("q2")],
        json!({"provider": "stub", "model": "m2", "variant": "high"}),
        None,
    )
    .await;
    assert_eq!(
        runs,
        [
            run("r1", "m", None),
            run("q1", "m2", None),
            run("q2", "m2", Some("high"))
        ]
    );
}

/// The same for a message that starts its run at once: neither the effort of the session's choice
/// nor, without a choice, that of the latest run comes with the model.
#[tokio::test]
async fn a_message_with_a_reasoning_mode_starts_without_the_sessions_effort() {
    let chosen = json!({"provider": "stub", "model": "m", "variant": "high"});
    let planned = manifest(
        &plan("you write for m", &["read"], None, Some(chosen)),
        "plan-1",
    );
    for manifest in [Some(planned), None] {
        let label = manifest.is_some();
        let parts = SharedParts::new(Box::new(MemoryParts::default()));
        let steps = vec![text_step("a1", "hello"), text_step("a2", "again")];
        let (commands, served, _) = actor_with(executor(steps, None), parts.clone()).await;
        let mut first = untooled("first");
        first.model = ModelHandle::new("stub", "m");
        first.variant = Some("high".into());
        let sent = match manifest {
            Some(manifest) => send_planned(&commands, "r1", first, "plan-1", Some(manifest)).await,
            None => send_as(&commands, "r1", first, SendKey::Minted, Delivery::Queue).await,
        };
        assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
        idle(&commands).await;
        let mut persistent = untooled("and this");
        persistent.model = ModelHandle::new("", "");
        persistent.inherit_frozen.insert(InheritedParam::Model);
        persistent.reasoning_mode = Some(ReasoningMode::Persistent);
        let sent = send_as(
            &commands,
            "r2",
            persistent,
            SendKey::Minted,
            Delivery::Interrupt,
        )
        .await;
        assert!(
            matches!(
                sent,
                SendOutcome::Active { .. } | SendOutcome::Pending { .. }
            ),
            "{sent:?}"
        );
        idle(&commands).await;
        drop(commands);
        let session = served.await.unwrap();
        let latest = session.operations.run.as_ref().unwrap();
        let start = latest.start.as_ref().unwrap();
        assert_eq!(start.run_id, "r2", "planned: {label}");
        let admitted = broca_session_loop::run::admission_of_start(start, &parts).unwrap();
        assert_eq!(admitted.model, ModelHandle::new("stub", "m"));
        assert_eq!(admitted.variant, None, "planned: {label}");
    }
}
