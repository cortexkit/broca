use super::*;
use crate::held_slots::{HeldIntake, HeldIntakeDecision};
use crate::store_actor::{held::SavedHeldWake, StoreActor};

async fn loaded_actor(side: &Side) -> StoreActor<LocalBackend> {
    let session = load_at_crash(side).await;
    let runtime = side.registry.store_runtime().unwrap();
    let class = runtime.class_of(&side.key).unwrap().unwrap();
    let parts = runtime.parts_for(class, session.head().cipher()).clone();
    StoreActor::new(
        side.key.clone(),
        session,
        side.executor.clone(),
        Box::new(parts),
    )
}

#[tokio::test]
async fn saved_held_session_hold_keeps_every_answer_parked_until_off() {
    let source = Side::for_person(vec![release::two_reads("m1")]).await;
    source.send().await;
    source.idle().await;
    let side = source.restarted().await;
    seed(
        &side,
        &[
            synthetic_session_hold(true),
            saved_record(&source, 0, answer("c1")).await,
            saved_record(&source, 1, answer("c2")).await,
        ],
    )
    .await;

    side.registry.enable_restart_resumes();
    side.registry.actor_for(&side.key).await.unwrap();
    side.registry.resume_held_run(&side.key).await.unwrap();
    side.idle().await;
    assert!(side.registry.idle_holds(&side.key).is_empty());
    broca_test_support::wait_until("the sleeping chat's actor closes", || async {
        match side.registry.slot_state(&side.key) {
            None => Ok(()),
            Some(state) => Err(state.to_owned()),
        }
    })
    .await;
    assert_eq!(
        side.status().await["held_calls"].as_array().unwrap().len(),
        2
    );
    let before_off = records(&side).await;
    assert!(before_off.iter().all(|record| !matches!(
        record,
        Record::ToolReply(_) | Record::ToolOutcome(_) | Record::Resumed(_)
    )));
    assert_eq!(attempts(&side), 0);
    assert!(side.executor.provider.inner.calls().is_empty());
    assert_eq!(side.executor.tools.0.load(Ordering::SeqCst), 2);

    seed(&side, &[synthetic_session_hold(false)]).await;
    side.registry.actor_for(&side.key).await.unwrap();
    broca_test_support::wait_until(
        "stored off lets the batch take both saved answers",
        || async {
            let status = side.status().await;
            if status["state"] == "completed" {
                Ok(())
            } else {
                Err(status.to_string())
            }
        },
    )
    .await;
    let mut replies: Vec<_> = records(&side)
        .await
        .into_iter()
        .filter_map(|record| match record {
            Record::ToolReply(reply) => Some(reply.result),
            _ => None,
        })
        .collect();
    replies.sort_by(|left, right| left.tool_call_id.0.cmp(&right.tool_call_id.0));
    assert_eq!(replies, [answer("c1"), answer("c2")]);
    assert_eq!(attempts(&side), 1);
    assert_eq!(side.executor.provider.inner.calls().len(), 1);
    assert_eq!(side.executor.tools.0.load(Ordering::SeqCst), 2);
    assert!(side.registry.stop_and_seal().await);
    assert!(source.registry.stop_and_seal().await);
}

#[tokio::test]
async fn saved_held_session_hold_does_not_block_cancel() {
    let source = parked().await;
    for recorded in [false, true] {
        let side = source.restarted().await;
        let mut cut = vec![
            synthetic_session_hold(true),
            saved_record(&source, 0, answer("c1")).await,
        ];
        if recorded {
            cut.push(Record::CancelRequest(CancelRequest {
                run_id: "r1".into(),
                at: CancelPoint::Now,
                reason: None,
            }));
        }
        seed(&side, &cut).await;
        side.registry.actor_for(&side.key).await.unwrap();
        if !recorded {
            assert_parked(&side).await;
            assert_eq!(
                side.registry
                    .route_cancel_at(&side.key, RunId("r1".into()), RunCancelAt::Now)
                    .await
                    .unwrap(),
                CancelOutcome::Ack
            );
        }
        super::super::super::cancel::cancelled(&side).await;
        let (end, calls) = super::super::super::cancel::terminal(&side).await;
        assert_eq!(end, "cancelled");
        assert_eq!(
            calls,
            [json!({"outcome": "interrupted", "reason": "provider_held_cancelled"})]
        );
        assert!(!side.result().await.to_string().contains(ANSWER));
        assert!(side.executor.provider.inner.calls().is_empty());
        assert_eq!(side.executor.tools.0.load(Ordering::SeqCst), 1);
        assert_eq!(attempts(&side), 0);
        assert!(side.registry.stop_and_seal().await);
    }
    assert!(source.registry.stop_and_seal().await);
}

#[tokio::test]
async fn saved_held_session_hold_resets_an_attempt_without_new_readiness() {
    let source = parked().await;
    let side = source.restarted().await;
    seed(
        &side,
        &[
            freeze(),
            saved_record(&source, 0, answer("c1")).await,
            thaw(),
        ],
    )
    .await;
    let mut actor = loaded_actor(&side).await;
    let mut wake = SavedHeldWake::new(None);
    let pending = wake.due(&actor).expect("saved answer is due");
    // Admission refused the first attempt without starting a run or consuming the answer.
    wake.resumed(&actor, pending);
    assert_eq!(wake.due(&actor), None, "refusal backs off");

    actor
        .append_own(synthetic_session_hold(true))
        .await
        .unwrap();
    assert_eq!(wake.due(&actor), None);
    assert!(!actor.saved_held_ready());

    actor
        .append_own(synthetic_session_hold(false))
        .await
        .unwrap();
    assert_eq!(wake.due(&actor), Some(1));
    actor.session.close().await.unwrap();
    assert!(source.registry.stop_and_seal().await);
}

#[tokio::test]
async fn a_live_held_answer_continues_when_session_hold_is_set() {
    let source = parked().await;
    let side = source.restarted().await;
    let mut actor = loaded_actor(&side).await;
    let cut = RunCut::default();
    *side.executor.before_resume.lock().unwrap() = Some(cut.clone());
    actor.resume_held().await.unwrap();
    cut.wait("the resumed held task is already live").await;
    assert!(actor.run.is_some());

    actor
        .append_own(synthetic_session_hold(true))
        .await
        .unwrap();
    let tool_call_id = ToolCallId("c1".into());
    let held = actor
        .unfinished_run()
        .unwrap()
        .open_batch
        .as_ref()
        .unwrap()
        .held_reply(0)
        .unwrap();
    let decision = actor
        .accept_held_result(
            HeldIntake {
                slots: side.executor.slots.clone(),
                registration: LateResultRegistration {
                    lineage: held.call_key.rsplit_once(':').unwrap().0.into(),
                    call_key: held.call_key.clone(),
                    module: held.module.clone(),
                    bind: side.key.clone(),
                    scope: None,
                    routed: false,
                },
                tool_call_id,
                event_id: "live-event".into(),
                result: Some(answer("c1").into()),
            },
            None,
        )
        .await
        .unwrap();
    let HeldIntakeDecision::WaitForTerminal { mut synced, .. } = decision else {
        panic!("the live task takes a deposit, not a saved answer");
    };
    cut.proceed.notify_one();
    broca_test_support::wait_for(
        "live task finishes under the hold",
        Box::pin(actor.run_current_to_end()),
        String::new,
    )
    .await;
    assert_eq!(synced.try_recv(), Ok(()));
    assert!(actor.session_hold_on());
    actor.session.close().await.unwrap();

    assert_eq!(side.status().await["state"], "completed");
    let reply = records(&side).await;
    assert!(reply.iter().any(|record| matches!(
        record, Record::ToolReply(reply) if reply.result == answer("c1")
    )));
    assert!(reply
        .iter()
        .all(|record| !matches!(record, Record::HarnessHeldResult(_))));
    assert_eq!(side.executor.provider.inner.calls().len(), 1);
    assert_eq!(side.executor.tools.0.load(Ordering::SeqCst), 1);
    assert!(source.registry.stop_and_seal().await);
}
