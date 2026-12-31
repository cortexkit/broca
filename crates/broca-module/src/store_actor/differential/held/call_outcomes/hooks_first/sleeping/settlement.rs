use super::*;
use crate::held_withdrawals::HeldWithdrawals;
use crate::store_actor::differential::held::cancel::{cancelled, Withdrawals};
use crate::store_actor::differential::held::intake::{claimed_picture, reply_with_pictures};
use tokio_util::sync::CancellationToken;

const SAVED_TEXT: &str = "the sleeping call's private answer";

async fn save_picture(masked: &Masked, id: &str) -> Intake {
    let side = &masked.side;
    seed(side, &[synthetic_session_hold(true)]).await;
    let rig = Intake::for_key(side, masked.registration(id).call_key).await;
    {
        let mut entries = rig.feed.entries.lock().unwrap();
        entries.truncate(1);
        entries[0].result = Some(picture(SAVED_TEXT, IMAGE));
    }
    rig.tick().await;
    assert_eq!(rig.acks(), 1);
    assert_eq!(masked.hook().count(), 1);
    let saved = masked.saved().await;
    assert_eq!(saved.len(), 1);
    assert_eq!(saved[0].result.tool_call_id.0, id);
    assert!(saved[0].result.output.model_text().contains(SAVED_TEXT));
    assert_eq!(saved[0].media.len(), 1);
    assert!(saved[0].hooked.is_some());
    assert!(side.outcomes().await.is_empty());
    assert!(side.executor.provider.inner.calls().is_empty());
    rig
}

#[tokio::test]
async fn sleeping_saved_answer_wakes_after_off_without_asking_its_hook_again() {
    let source = Masked::new(&[("held", Answer::Held)], &["held"]).await;
    source.send().await;
    source.side.idle().await;
    let sleeping = source.restarted().await;
    *sleeping.hook().ops.lock().unwrap() =
        Some(json!([{"op": "append", "block": 0, "text": " (edited)"}]));
    save_picture(&sleeping, "held").await;
    let saved = sleeping.saved().await.pop().unwrap();
    assert!(sleeping.side.registry.stop_and_seal().await);

    let woken = sleeping.restarted().await;
    let side = &woken.side;
    seed(side, &[synthetic_session_hold(false)]).await;
    side.registry.enable_restart_resumes();
    side.registry.actor_for(&side.key).await.unwrap();
    woken.completed().await;

    let records = side.records().await;
    let replies: Vec<_> = records
        .iter()
        .filter_map(|record| match record {
            Record::ToolReply(reply) => Some(reply),
            _ => None,
        })
        .collect();
    assert_eq!(replies.len(), 1);
    assert_eq!(replies[0].result, saved.result);
    assert_eq!(replies[0].media, saved.media);
    assert_eq!(woken.hook().count(), 1);
    assert_eq!(side.executor.provider.inner.calls().len(), 1);
    assert_eq!(side.script().dispatched.lock().unwrap().len(), 1);
    assert!(side.registry.stop_and_seal().await);
    assert!(source.side.registry.stop_and_seal().await);
}

#[tokio::test]
async fn sleeping_intake_passes_the_held_run_scope_not_the_session_owner_scope() {
    let mut stamp = crate::store_actor::differential::head_scope(owner());
    let broca_protocol::SendScope::Stamped(ref mut stamped) = stamp else {
        unreachable!("the rig's scope is stamped");
    };
    stamped.scope.scope_ref = "owner-scope".into();
    let scope = stamped.scope.clone();
    let source = Masked::over(
        Side::scripted(
            Cipher::None,
            Script::new(&[("held", Answer::Held)], &[]),
            vec![
                text_step("m1", "first turn"),
                calls_step(&[("held", "read")]),
            ],
        )
        .await,
    );
    *source.side.executor.tools.6.lock().unwrap() = vec!["held"];
    source
        .send_with(|request| request.scope = stamp.clone())
        .await;
    source.completed().await;
    source
        .send_run_with("r2", |request| request.scope = stamp)
        .await;
    source.side.idle().await;

    // When a run start omits its scope, replay keeps the session's earlier owner scope.
    // The hook must still use the held run's own start.
    let mut records = source.side.records().await;
    records.retain(|record| !matches!(record, Record::WriterOpened(_)));
    let start = records
        .iter_mut()
        .find_map(|record| match record {
            Record::RunStart(start) if start.run_id == "r2" => Some(start.as_mut()),
            _ => None,
        })
        .unwrap();
    assert_eq!(
        start.scope.take(),
        Some(serde_json::to_value(&scope).unwrap())
    );
    records.push(synthetic_session_hold(true));

    let mut masked = source.restarted().await;
    masked.side.key.session = "held-run-scope-cut".into();
    let side = &masked.side;
    let mut session = empty_session(side).await;
    session.append(&records, true).await.unwrap();
    session.close().await.unwrap();
    let mut actor = loaded_actor(side).await;
    let offer = offer(&masked, &actor);
    assert_eq!(offer.run_id, "r2");
    assert_eq!(actor.ownership().unwrap().scope, Some(scope));
    let start = Writer::run_start(&actor.session, &offer.run_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(start.scope, None);
    let result = reply_with_pictures(&offer.tool_call_id, &picture(SAVED_TEXT, IMAGE));
    let settled = actor
        .settle_parked_offer(&offer, result, None)
        .await
        .unwrap();
    assert_eq!(masked.hook().scopes.lock().unwrap().as_slice(), [None]);
    assert!(matches!(
        actor.save_parked_answer(offer, settled).await,
        Ok(HeldIntakeDecision::Saved)
    ));
    actor.session.close().await.unwrap();
    assert_eq!(masked.saved().await[0].media.len(), 1);
    assert!(side.registry.stop_and_seal().await);
    assert!(source.side.registry.stop_and_seal().await);
}

#[tokio::test]
async fn sleeping_saved_answer_stays_hidden_after_stop_off_and_reopen() {
    let siblings = ["first", "second"];
    let calls = ["saved", siblings[0], siblings[1]];
    let source = Masked::new(&calls.map(|id| (id, Answer::Held)), &calls).await;
    source.send().await;
    source.side.idle().await;
    let sleeping = source.restarted().await;
    let rig = save_picture(&sleeping, "saved").await;
    let side = &sleeping.side;
    assert_eq!(media_object_count(&side.dir), 1);

    let open = siblings.map(|id| sleeping.registration(id));
    rig.store.register_calls(&open).unwrap();
    let transport = Arc::new(Withdrawals::default());
    let withdrawals = HeldWithdrawals::new(rig.store.clone(), transport.clone());
    withdrawals.bind_stopping_signal(CancellationToken::new());
    withdrawals.with_store_runtime(side.registry.store_runtime().unwrap());
    side.executor.slots.with_withdrawals(withdrawals);
    assert!(matches!(
        side.registry
            .route_cancel(&side.key, RunId("r1".into()))
            .await
            .unwrap(),
        crate::actor::CancelOutcome::Ack
    ));
    cancelled(side).await;
    broca_test_support::wait_until("each unanswered hold is withdrawn", || async {
        let states = open
            .each_ref()
            .map(|call| rig.store.withdrawal_state("tools", &call.call_key).unwrap());
        if states
            .iter()
            .all(|state| matches!(state, Some((state, 1)) if state == "done"))
        {
            Ok(())
        } else {
            Err(format!("{states:?}"))
        }
    })
    .await;
    let mut expected = open.map(|call| (call.call_key, false));
    expected.sort();
    let asked = || {
        let mut asked = transport.0.lock().unwrap().clone();
        asked.sort();
        asked
    };
    assert_cancelled_without_saved_reply(&sleeping, true).await;
    assert_eq!(asked(), expected);
    assert!(side.registry.stop_and_seal().await);

    let reopened = sleeping.restarted().await;
    let side = &reopened.side;
    seed(side, &[synthetic_session_hold(false)]).await;
    let recovered = HeldWithdrawals::new(rig.store.clone(), transport.clone());
    recovered.bind_stopping_signal(CancellationToken::new());
    recovered.with_store_runtime(side.registry.store_runtime().unwrap());
    side.executor.slots.with_withdrawals(recovered.clone());
    side.registry.enable_restart_resumes();
    side.registry.actor_for(&side.key).await.unwrap();
    recovered.recover().await.unwrap();
    assert_cancelled_without_saved_reply(&reopened, false).await;
    assert_eq!(asked(), expected);
    assert!(side.registry.stop_and_seal().await);
    assert!(source.side.registry.stop_and_seal().await);
}

async fn assert_cancelled_without_saved_reply(chat: &Masked, hold_on: bool) {
    let side = &chat.side;
    cancelled(side).await;
    let records = side.records().await;
    let holds: Vec<_> = records
        .iter()
        .filter_map(|record| match record {
            Record::SessionHold(hold) => Some(hold.on),
            _ => None,
        })
        .collect();
    assert_eq!(
        holds,
        if hold_on {
            &[true][..]
        } else {
            &[true, false][..]
        }
    );
    let mut ended: Vec<_> = side
        .outcomes()
        .await
        .into_iter()
        .map(|outcome| {
            assert_eq!(
                outcome.outcome,
                broca_session_store::record::CallOutcome::Interrupted
            );
            assert_eq!(outcome.reason.as_deref(), Some("provider_held_cancelled"));
            outcome.tool_call_id.0
        })
        .collect();
    ended.sort();
    assert_eq!(ended, ["first", "saved", "second"]);
    assert!(records
        .iter()
        .all(|record| !matches!(record, Record::ToolReply(reply)
        if !reply.media.is_empty() || reply.result.output.model_text().contains(SAVED_TEXT))));
    let page = side
        .registry
        .read(opted_request(&side.key, (None, None), (true, true, true)))
        .await
        .unwrap();
    let page = serde_json::to_string(&page).unwrap();
    assert!(!page.contains(SAVED_TEXT));
    assert!(!page.contains(&claimed_picture(IMAGE).sha256));
    assert_eq!(chat.hook().count(), 1);
    assert!(side.executor.provider.inner.calls().is_empty());
    assert_eq!(side.script().dispatched.lock().unwrap().len(), 3);
}
