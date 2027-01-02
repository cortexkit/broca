use std::sync::Arc;

use broca_protocol::{request::InheritedParam, ModelHandle, RunId};
use broca_session_store::{
    backend::SessionBackend,
    record::{ModelMoment, Record},
};
use cortexkit_role_llm_runner::head_selection::PlanModel;
use serde_json::{json, Value};
use tokio::sync::{mpsc, oneshot, Notify};

use super::super::tests::{
    actor, executor, idle, send_planned, text_step, untooled, Commands, Hold,
};
use super::refresh::{manifest, plan};
use crate::actor::{LineageCmd, SendOutcome, SessionRefreshOutcome, SubscribeOutcome};
use crate::fanout::{Delivery, FromCursor};
use crate::model_change::RefreshChoice;
use crate::store_reads::{StoreReadOutcome, StoreReadReply, StoreReadRequest};

mod writer;

async fn read(commands: &Commands, request: StoreReadRequest) -> StoreReadReply {
    let (reply, answer) = oneshot::channel();
    commands
        .send(LineageCmd::StoreRead {
            request: Box::new(request),
            reply,
        })
        .unwrap();
    match answer.await.unwrap() {
        StoreReadOutcome::Served(reply) => *reply,
        _ => panic!("the actor did not have the requested facts"),
    }
}

async fn change(
    commands: &Commands,
    generation: u64,
    model: &str,
    choice: RefreshChoice,
) -> SessionRefreshOutcome {
    let (reply, answer) = oneshot::channel();
    commands
        .send(LineageCmd::SessionRefresh {
            generation,
            policy: "immediately".into(),
            manifest: Box::new(manifest(
                &plan(
                    "write an answer",
                    &[],
                    None,
                    Some(json!({"provider":"stub", "model":model})),
                ),
                model,
            )),
            refetch: vec![],
            system_note: None,
            model_change: choice,
            reply,
        })
        .unwrap();
    answer.await.unwrap()
}

async fn costs(commands: &Commands, model: &str) -> Value {
    let StoreReadReply::ModelChangeCosts(answer) = read(
        commands,
        StoreReadRequest::ModelChangeCosts(
            Box::new(PlanModel::new("stub", model)),
            Some(broca_protocol::BindPrincipal::Direct),
        ),
    )
    .await
    else {
        panic!("not a model costs reply")
    };
    serde_json::to_value(answer.unwrap()).unwrap()
}

async fn next_status(deliveries: &mut mpsc::Receiver<Delivery>) -> Value {
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        loop {
            if let Delivery::Display(event) = deliveries.recv().await.expect("subscription ended") {
                if matches!(&*event, broca_protocol::DisplayEvent::RunStatus { .. }) {
                    return serde_json::to_value(&*event).unwrap();
                }
            }
        }
    })
    .await
    .expect("the trial choice did not send a status hint")
}

#[tokio::test]
async fn a_following_actor_keeps_the_receipt_and_exposes_a_waiting_choice() {
    // Run this scenario with the debug trial switch rather than changing the process environment
    // while other tests might be exercising the ordinary protocol.
    if !crate::model_change::changes_model_in_a_run() {
        return;
    }
    let hold = Arc::new(Hold::default());
    let gate = Arc::new(Notify::new());
    let mut scripted = executor(vec![text_step("m1", "done")], Some(gate.clone()));
    scripted.provider.hold = Some(hold.clone());
    let (commands, served, backend) = actor(scripted).await;
    let mut request = untooled("hello");
    request.model = ModelHandle::new("", "");
    request.inherit_frozen.insert(InheritedParam::Model);
    assert!(matches!(
        send_planned(
            &commands,
            "r1",
            request,
            "m",
            Some(manifest(
                &plan(
                    "write an answer",
                    &[],
                    None,
                    Some(json!({"provider":"stub", "model":"m"}))
                ),
                "m",
            ))
        )
        .await,
        SendOutcome::Active { .. }
    ));
    tokio::time::timeout(
        broca_test_support::EVENT_HANG_GUARD,
        hold.reached.notified(),
    )
    .await
    .unwrap();
    let address = broca_session_store::backend::SessionAddr(super::super::tests::ADDR.into());
    let log = backend.log_names(&address)[0];
    let end = backend.log_end(&address, &log).await.unwrap();
    let stored = backend.read_log(&address, &log, 0..end).await.unwrap();
    let head_before = backend.read_head(&address).await.unwrap();
    let preview = costs(&commands, "m").await;
    assert_eq!(backend.log_end(&address, &log).await.unwrap(), end);
    assert_eq!(
        backend.read_log(&address, &log, 0..end).await.unwrap(),
        stored
    );
    assert_eq!(backend.read_head(&address).await.unwrap(), head_before);
    assert_eq!(preview["current"]["model"], "m");
    assert_eq!(preview["run_id"], "r1");
    assert_eq!(
        preview["ask"], true,
        "the mock catalog cannot prove the costs are zero"
    );
    let current_basis = preview["basis"].as_str().unwrap().to_owned();
    let (sink, mut deliveries) = mpsc::channel(64);
    let (reply, attached) = oneshot::channel();
    commands
        .send(LineageCmd::Subscribe {
            from: FromCursor::Start,
            live: true,
            mode: crate::fanout::SubscribeMode::Both,
            sink,
            reply,
        })
        .unwrap();
    assert_eq!(attached.await.unwrap(), SubscribeOutcome::Attached);
    for (generation, basis) in [(1, None), (2, Some("another run".into()))] {
        assert!(matches!(
            change(
                &commands,
                generation,
                "other",
                RefreshChoice {
                    from: Some(ModelMoment::NextStep),
                    basis,
                }
            )
            .await,
            SessionRefreshOutcome::Accepted {
                model_from: Some(ModelMoment::NextRun),
                ..
            }
        ));
        assert_eq!(next_status(&mut deliveries).await["run_id"], "r1");
    }
    let seen = RefreshChoice {
        from: Some(ModelMoment::NextStep),
        basis: Some(current_basis),
    };
    assert!(matches!(
        change(&commands, 3, "other", seen.clone()).await,
        SessionRefreshOutcome::Accepted {
            model_from: Some(ModelMoment::NextStep),
            run_in_progress: true,
            ..
        }
    ));

    let hint = next_status(&mut deliveries).await;
    assert_eq!(hint["run_id"], "r1");
    assert!(hint.get("cursor").is_none());
    let StoreReadReply::Head(head) = read(&commands, StoreReadRequest::Head).await else {
        panic!("wrong head reply")
    };
    let head = serde_json::to_value(head.unwrap().reply).unwrap();
    assert_eq!(head["model"]["model"], "other");
    assert_eq!(head["model_change"]["running"]["model"], "m");
    assert_eq!(head["model_change"]["from"], "next_step");
    let StoreReadReply::RunStatus(reply) =
        read(&commands, StoreReadRequest::RunStatus(RunId("r1".into()))).await
    else {
        panic!("wrong status reply")
    };
    let status = serde_json::to_value(reply.unwrap()).unwrap();
    assert_eq!(status["model_change"], head["model_change"]);
    assert_eq!(status["awaits"], hint["awaits"]);
    gate.notify_waiters();
    idle(&commands).await;
    assert!(matches!(
        change(&commands, 3, "other", seen).await,
        SessionRefreshOutcome::Accepted {
            model_from: Some(ModelMoment::NextStep),
            run_in_progress: true,
            ..
        }
    ));
    drop(commands);
    let session = served.await.unwrap();
    let records = session.ledger_tail_until(|_| false).await.unwrap();
    assert_eq!(
        records
            .iter()
            .filter(|(_, record)| matches!(record, Record::SessionRefresh(_)))
            .count(),
        3
    );
    assert!(!session.operations.model_wait_blocks_plan());
}
