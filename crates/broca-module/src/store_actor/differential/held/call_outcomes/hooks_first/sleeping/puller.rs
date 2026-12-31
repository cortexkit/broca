use super::*;
use crate::late_results_store::{Disposition, LateResultsStore};
use broca_core::tool_plane::LateResultsIntake as _;

async fn closed(side: &Side) {
    broca_test_support::wait_until("the parked actor releases its lease", || async {
        match side.registry.slot_state(&side.key) {
            None => Ok(()),
            Some(state) => Err(state.to_owned()),
        }
    })
    .await;
}

async fn defer_picture(chat: &Masked) -> Intake {
    let side = &chat.side;
    side.idle().await;
    chat.freeze().await;
    closed(side).await;
    let rig = Intake::for_key(side, chat.registration("held").call_key).await;
    {
        let mut entries = rig.feed.entries.lock().unwrap();
        entries.truncate(1);
        entries[0].result = Some(picture("answer with a picture", IMAGE));
    }
    for _ in 0..2 {
        assert!(rig.intake.round_for_test("tools").await);
    }
    assert_eq!(rig.acks(), 0);
    assert_eq!(rig.delivery.calls.load(Ordering::SeqCst), 1);
    assert!(chat.saved().await.is_empty());
    assert_eq!(media_object_count(&side.dir), 0);
    assert_eq!(chat.hook().count(), 0);
    closed(side).await;
    rig
}

async fn assert_picture_still_parked(chat: &Masked, saved_count: usize, dispatched: usize) {
    let saved = chat.saved().await;
    assert_eq!(saved.len(), saved_count);
    assert_eq!(saved[0].event_id, "event-1");
    assert_eq!(saved[0].result.tool_call_id.0, "held");
    assert!(saved[0].hooked.is_some());
    assert_eq!(saved[0].media.len(), 1);
    assert_eq!(media_object_count(&chat.side.dir), 1);
    assert_eq!(chat.hook().count(), saved_count);
    assert_eq!(
        chat.side.script().dispatched.lock().unwrap().len(),
        dispatched
    );
    assert!(chat.side.records().await.iter().all(|record| !matches!(
        record,
        Record::ToolReply(_) | Record::ToolOutcome(_) | Record::Resumed(_) | Record::RunEnd(_)
    )));
}

#[tokio::test]
async fn sleeping_puller_saves_a_deferred_picture_but_does_not_dispatch_its_successor() {
    let chat = Masked::new(
        &[("held", Answer::Held), ("next", Answer::Text("next reply"))],
        &["held"],
    )
    .await;
    let side = &chat.side;
    let mut plan = masked_plan(false);
    let manifest = Arc::make_mut(plan.manifest.as_mut().unwrap());
    for tool in Arc::make_mut(&mut manifest.tools) {
        tool.execution_mode = broca_protocol::ExecutionMode::Sequential;
    }
    chat.send_run_with_plan("r1", plan, |_| {}).await;
    let rig = defer_picture(&chat).await;
    assert_eq!(side.script().dispatched.lock().unwrap().len(), 1);
    seed(side, &[synthetic_session_hold(true)]).await;
    assert!(side.registry.slot_state(&side.key).is_none());
    let mut live = Live::of(side).await;

    assert!(rig.intake.round_for_test("tools").await);
    assert_eq!(
        rig.acks(),
        1,
        "Sleep lets the next feed round take the picture"
    );
    assert_eq!(rig.delivery.calls.load(Ordering::SeqCst), 2);
    assert_picture_still_parked(&chat, 1, 1).await;

    side.registry.enable_restart_resumes();
    let actor = side.registry.actor_for(&side.key).await.unwrap();
    thaw_parked(side, &actor).await;
    live.settled().await;
    assert!(live.ends.is_empty());
    assert!(live
        .units
        .iter()
        .all(|unit| !matches!(unit.1.as_ref(), Some(ControlUnit::RunFinished { .. }))));
    assert_picture_still_parked(&chat, 1, 1).await;
    assert_eq!(side.executor.provider.inner.calls().len(), 1);
    drop(live);
    closed(side).await;

    seed(side, &[synthetic_session_hold(false)]).await;
    side.registry.actor_for(&side.key).await.unwrap();
    chat.completed().await;
    let saved = chat.saved().await;
    let records = side.records().await;
    let [held, next] = records
        .iter()
        .filter_map(|record| match record {
            Record::ToolReply(reply) => Some(reply),
            _ => None,
        })
        .collect::<Vec<_>>()[..]
    else {
        panic!("expected one reply per dispatched call after Wake");
    };
    assert_eq!(held.result, saved[0].result);
    assert_eq!(held.media, saved[0].media);
    assert_eq!(next.result.tool_call_id.0, "next");
    assert!(next.media.is_empty());
    assert_eq!(side.script().dispatched.lock().unwrap().len(), 2);
    assert_eq!(side.executor.provider.inner.calls().len(), 2);
    assert_eq!(
        chat.hook().count(),
        2,
        "only the successor needs another hook"
    );
    assert_eq!(rig.acks(), 1);
    assert!(side.registry.stop_and_seal().await);
}

#[tokio::test]
async fn sleeping_puller_confirms_a_lost_receipt_for_its_only_call_before_thaw() {
    lost_receipt(false, false).await;
}

#[tokio::test]
async fn sleeping_puller_confirms_a_lost_receipt_after_restart_before_thaw() {
    lost_receipt(true, false).await;
}

#[tokio::test]
async fn sleeping_puller_delivers_a_sibling_past_a_lost_receipt() {
    lost_receipt(false, true).await;
}

async fn lost_receipt(restart: bool, sibling: bool) {
    let mut answers = vec![("held", Answer::Held)];
    let mut ids = vec!["held"];
    if sibling {
        answers.push(("sibling", Answer::Held));
        ids.push("sibling");
    }
    let first = Masked::new(&answers, &ids).await;
    first.send().await;
    let side = &first.side;
    let rig = defer_picture(&first).await;
    let registration = first.registration("held");
    let held_event = rig.feed.entries.lock().unwrap()[0].intake_key("tools");
    if sibling {
        let registration = first.registration("sibling");
        rig.store
            .register_group(std::slice::from_ref(&registration))
            .await
            .unwrap();
        let mut entry = late_entry(&registration.call_key);
        entry.event_id = "sibling-event".into();
        rig.feed.entries.lock().unwrap().push(entry);
    }

    seed(side, &[synthetic_session_hold(true)]).await;
    let db_path = side.dir.join("late-results.db");
    {
        // Fail the intake receipt, not the chat's sync or the provider's acknowledgement.
        let db = rusqlite::Connection::open(&db_path).unwrap();
        db.execute_batch(
            "CREATE TRIGGER lose_picture_receipt BEFORE INSERT ON receipts
             WHEN NEW.event_id = 'event-1'
             BEGIN SELECT RAISE(FAIL, 'test receipt write failure'); END;",
        )
        .unwrap();
    }
    assert!(rig.intake.round_for_test("tools").await);
    assert_eq!(rig.acks(), 0);
    assert_eq!(rig.store.receipt(&held_event).unwrap(), None);
    assert!(!rig.store.feed("tools").unwrap().unwrap().ack_owed);
    assert_eq!(rig.delivery.calls.load(Ordering::SeqCst), 1 + ids.len());
    assert_picture_still_parked(&first, ids.len(), ids.len()).await;
    if sibling {
        let entry = rig.feed.entries.lock().unwrap()[1].intake_key("tools");
        assert_eq!(
            rig.store.receipt(&entry).unwrap(),
            Some(Disposition::Delivered)
        );
        let saved = first.saved().await;
        assert_eq!(saved[1].event_id, "sibling-event");
        assert_eq!(saved[1].result.tool_call_id.0, "sibling");
        assert!(saved[1].media.is_empty());
    }
    closed(side).await;
    seed(side, &[synthetic_session_hold(false)]).await;
    rusqlite::Connection::open(&db_path)
        .unwrap()
        .execute_batch("DROP TRIGGER lose_picture_receipt")
        .unwrap();

    let (reopened, rig, deliveries_before) = if restart {
        let feed = rig.feed.clone();
        drop(rig);
        assert!(side.registry.stop_and_seal().await);
        let next = first.restarted().await;
        let store = Arc::new(LateResultsStore::open(&db_path).unwrap());
        let replay = Intake::with_feed(&next.side, registration.call_key.clone(), store, feed);
        (Some(next), replay, 0)
    } else {
        (None, rig, 1 + ids.len())
    };
    let chat = reopened.as_ref().unwrap_or(&first);
    let side = &chat.side;
    let view = side
        .registry
        .store_runtime()
        .unwrap()
        .current_view(&side.key)
        .await
        .unwrap()
        .unwrap();
    assert!(view.operations.harness_freeze.is_some());
    assert!(view.operations.session_hold().is_some_and(|hold| !hold.on));
    assert_eq!(
        rig.store.registrations_for("tools").unwrap().len(),
        ids.len()
    );
    assert_eq!(rig.store.receipt(&held_event).unwrap(), None);

    assert!(rig.intake.round_for_test("tools").await);
    assert_eq!(
        rig.acks(),
        1,
        "the saved answer is confirmed without thawing the chat"
    );
    assert_eq!(rig.delivery.calls.load(Ordering::SeqCst), deliveries_before);
    assert!(side.registry.slot_state(&side.key).is_none());
    assert_picture_still_parked(chat, ids.len(), ids.len()).await;
    let requests_before_thaw = usize::from(!restart);
    assert_eq!(
        side.executor.provider.inner.calls().len(),
        requests_before_thaw
    );

    side.registry.enable_restart_resumes();
    let actor = side.registry.actor_for(&side.key).await.unwrap();
    thaw_parked(side, &actor).await;
    chat.completed().await;
    assert_eq!(chat.hook().count(), ids.len());
    assert_eq!(side.script().dispatched.lock().unwrap().len(), ids.len());
    assert_eq!(
        side.executor.provider.inner.calls().len(),
        requests_before_thaw + 1
    );
    assert!(side.registry.stop_and_seal().await);
}
