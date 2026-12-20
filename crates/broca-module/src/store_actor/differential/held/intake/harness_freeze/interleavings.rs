use super::*;
use crate::actor::LineageCmd;
use crate::held_slots::{HeldReleaseTransport, HeldReleases};
use crate::store_actor::differential::held::harness_freeze::thaw_parked;
use broca_core::tool_plane::{
    HeldRelease, HeldReleaseDelivery, HeldReleaseGuard, ProviderHeldLifecycle,
};

struct SentRelease(Arc<Notify>);

#[async_trait]
impl HeldReleaseTransport for SentRelease {
    async fn release(&self, _: &HeldRelease, _: &HeldReleaseGuard) -> HeldReleaseDelivery {
        self.0.notify_one();
        HeldReleaseDelivery::Sent
    }
}

async fn at_handoff() -> (Side, RunCut) {
    let side = Side::new(
        true,
        Cipher::None,
        vec![
            crate::store_actor::tests::read_step("m1"),
            crate::store_actor::tests::text_step("m2", "done"),
        ],
    )
    .await;
    let cut = RunCut::default();
    *side.executor.after_held_pause.lock().unwrap() = Some(cut.clone());
    side.send().await;
    cut.wait("held pause synced before returning ownership")
        .await;
    (side, cut)
}

async fn freeze_during_handoff(side: &Side) -> crate::registry::ActorHandle {
    let actor = side.registry.open_handle(&side.key).unwrap();
    let (reply, result) = tokio::sync::oneshot::channel();
    assert!(actor
        .send(LineageCmd::HarnessTransitionForTest {
            record: Box::new(freeze()),
            reply
        })
        .await
        .is_ok());
    result.await.unwrap().unwrap();
    actor
}

#[tokio::test]
async fn freeze_wins_the_held_handoff_before_any_deposit_or_ack() {
    let (side, cut) = at_handoff().await;
    let rig = Intake::new(&side).await;
    rig.feed.entries.lock().unwrap().truncate(1);
    let sent = Arc::new(Notify::new());
    let releases = HeldReleases::new("broca".into(), Arc::new(SentRelease(sent.clone())), |_| {});
    side.executor.slots.with_releases(releases.clone());
    side.executor.slots.release_held(HeldRelease {
        run_id: RunId("r1".into()),
        call: rig.store.registrations().unwrap().pop().unwrap(),
        tool_call_id: ToolCallId("c1".into()),
        session_identity: false,
        reason: Default::default(),
    });
    broca_test_support::wait_for(
        "pre-freeze release remains tracked",
        sent.notified(),
        || "no release claim".into(),
    )
    .await;
    assert_eq!(releases.claim_count(), 1);
    let actor = freeze_during_handoff(&side).await;
    let frozen_position = position(&side).await;
    rig.tick().await;
    assert_unacked(&rig);
    assert_replay_receipts(&rig, &[None]);
    assert_eq!(rig.delivery.calls.load(Ordering::SeqCst), 1);
    assert!(side.executor.slots.is_empty());
    assert_eq!(
        releases.claim_count(),
        1,
        "intake did not retire the release without a decision"
    );
    assert_eq!(position(&side).await, frozen_position);
    assert_eq!(side.executor.provider.inner.calls().len(), 1);

    cut.proceed.notify_one();
    side.idle().await;
    rig.tick().await;
    assert_eq!(rig.feed.acks.lock().unwrap().len(), 1);
    assert_eq!(releases.claim_count(), 0);
    let records = ledger(&side).await;
    assert_eq!(
        records
            .iter()
            .filter(|(_, r)| matches!(r, Record::HarnessHeldResult(_)))
            .count(),
        1
    );
    assert!(records
        .iter()
        .all(|(_, r)| !matches!(r, Record::Resumed(_) | Record::ToolOutcome(_))));
    assert!(side.executor.slots.is_empty());
    assert_eq!(side.executor.provider.inner.calls().len(), 1);
    side.registry.enable_restart_resumes();
    thaw_parked(&side, &actor).await;
    side.idle().await;
    assert_eq!(terminal(&side).await.1.len(), 1);
    assert_eq!(
        side.executor.saved_resume_attempts.load(Ordering::SeqCst),
        1
    );
    assert_eq!(side.executor.provider.inner.calls().len(), 2);
    assert!(side.registry.stop_and_seal().await);
}

#[tokio::test]
async fn frozen_retry_does_not_save_an_unconsumed_earlier_live_deposit_under_a_new_event_id() {
    let (side, cut) = at_handoff().await;
    let original = Arc::new(Intake::new(&side).await);
    let next = Intake::with_store(&side, original.key.clone(), original.store.clone());
    original.feed.entries.lock().unwrap().truncate(1);
    next.feed.entries.lock().unwrap().remove(0);
    let first_tick = tokio::spawn({
        let rig = original.clone();
        async move { rig.tick().await }
    });
    broca_test_support::wait_until(
        "first entry deposited while the task still owns the handoff",
        || async {
            if side.executor.slots.len() == 1 {
                Ok(())
            } else {
                Err("no live deposit".into())
            }
        },
    )
    .await;
    let actor = freeze_during_handoff(&side).await;
    next.tick().await;
    assert_unacked(&original);
    assert_unacked(&next);
    assert_replay_receipts(&original, &[None]);
    assert_replay_receipts(&next, &[None]);
    assert_eq!(side.executor.slots.len(), 1);
    assert!(!first_tick.is_finished());

    cut.proceed.notify_one();
    side.idle().await;
    next.feed.refuse_ack.store(true, Ordering::SeqCst);
    assert!(next.intake.tick_for_test("tools").await.is_err());
    broca_test_support::wait_for(
        "discarded slot releases the old intake without ack",
        first_tick,
        || "live delivery still waiting after the frozen save".into(),
    )
    .await
    .unwrap();
    assert_unacked(&original);
    assert_replay_receipts(&original, &[None]);
    assert_replay_receipts(&next, &[Some(Disposition::Delivered)]);
    assert!(side.executor.slots.is_empty());
    let records = ledger(&side).await;
    let saves: Vec<_> = records
        .iter()
        .filter_map(|(_, r)| match r {
            Record::HarnessHeldResult(saved) => Some(saved),
            _ => None,
        })
        .collect();
    assert_eq!(saves.len(), 1);
    assert_eq!(saves[0].event_id, "event-2");
    assert_eq!(
        saves[0].result.output,
        ToolOutput::Text {
            text: "late answer from event-2".into()
        }
    );
    assert!(records
        .iter()
        .all(|(_, r)| !matches!(r, Record::Resumed(_) | Record::ToolOutcome(_))));
    assert_eq!(side.executor.provider.inner.calls().len(), 1);

    original.feed.refuse_ack.store(true, Ordering::SeqCst);
    assert!(original.intake.tick_for_test("tools").await.is_err());
    assert_replay_receipts(&original, &[Some(Disposition::NoOp)]);
    original.feed.refuse_ack.store(false, Ordering::SeqCst);
    original.tick().await;
    assert_eq!(original.feed.acks.lock().unwrap().len(), 1);
    side.registry.enable_restart_resumes();
    thaw_parked(&side, &actor).await;
    side.idle().await;
    let records = all_records(&side).await;
    let replies: Vec<_> = records
        .iter()
        .filter_map(|(_, r)| match r {
            Record::ToolReply(reply) => Some(&reply.result),
            _ => None,
        })
        .collect();
    assert_eq!(replies, [&saves[0].result]);
    assert_eq!(terminal(&side).await.1.len(), 1);
    assert_eq!(
        side.executor.saved_resume_attempts.load(Ordering::SeqCst),
        1
    );
    assert_eq!(side.executor.provider.inner.calls().len(), 2);
    assert_eq!(side.executor.tools.0.load(Ordering::SeqCst), 1);
    assert!(side.executor.slots.is_empty());
    assert!(side.registry.stop_and_seal().await);
}

pub(super) fn live_sibling(side: &Side) -> RunCut {
    let sibling = RunCut::default();
    *side.executor.tools.4.lock().unwrap() = Some(LiveHeld {
        slots: side.executor.slots.clone(),
        sibling: sibling.clone(),
    });
    sibling
}

pub(super) async fn live_held_key(side: &Side) -> String {
    broca_test_support::wait_until("the live held call has installed its waiter", || async {
        if side.executor.slots.len() == 1 {
            Ok(())
        } else {
            Err("no held slot".into())
        }
    })
    .await;
    side.executor
        .tools
        .3
        .lock()
        .unwrap()
        .iter()
        .rev()
        .find(|(id, _)| id.0 == "c1")
        .unwrap()
        .1
        .clone()
}

#[tokio::test]
async fn stale_feed_event_cannot_settle_the_later_live_waiter_that_reuses_its_tool_id() {
    let side = Side::new(
        true,
        Cipher::None,
        vec![
            crate::store_actor::tests::read_step("m1"),
            release::two_reads("m2"),
            crate::store_actor::tests::text_step("m3", "done"),
        ],
    )
    .await;
    side.send().await;
    side.idle().await;
    let original = Intake::new(&side).await;
    original.feed.entries.lock().unwrap().truncate(1);
    let sibling = live_sibling(&side);
    original.tick().await;
    assert_eq!(original.feed.acks.lock().unwrap().len(), 1);
    sibling
        .wait("second batch keeps an ordinary sibling in flight")
        .await;
    let later_key = live_held_key(&side).await;
    assert_ne!(original.key, later_key);
    let later = Intake::for_key(&side, later_key).await;
    later.feed.entries.lock().unwrap().truncate(1);
    later.feed.entries.lock().unwrap()[0].event_id = "new-key-event".into();
    later.feed.cursor_seq.store(2, Ordering::SeqCst);

    original.store.forget_cursor("tools").unwrap();
    original.feed.acks.lock().unwrap().clear();
    let before = position(&side).await;
    original.feed.refuse_ack.store(true, Ordering::SeqCst);
    assert!(original.intake.tick_for_test("tools").await.is_err());
    assert_replay_receipts(&original, &[Some(Disposition::NoOp)]);
    assert_unacked(&original);
    assert_eq!(
        original.delivery.calls.load(Ordering::SeqCst),
        1,
        "stale event bypasses slot delivery"
    );
    assert_eq!(position(&side).await, before);
    assert_eq!(side.executor.slots.len(), 1);
    assert_eq!(live_held_key(&side).await, later.key);
    original.feed.refuse_ack.store(false, Ordering::SeqCst);
    original.tick().await;
    assert_eq!(
        original.feed.acks.lock().unwrap().len(),
        1,
        "the earlier terminal settles its own replay before the new terminal exists"
    );

    // The ordinary sibling was only needed to keep the second batch live for the stale replay.
    // Once it finishes, the held call is eligible for normal intake on its own key.
    sibling.proceed.notify_one();
    side.idle().await;
    assert_eq!(side.status().await["held_calls"][0]["call_key"], later.key);
    later.tick().await;
    assert_eq!(later.feed.acks.lock().unwrap()[0].seq, 2);
    side.idle().await;
    assert_eq!(side.result().await["state"], "completed");
    let records = all_records(&side).await;
    let repeated: Vec<_> = records
        .iter()
        .filter_map(|(_, r)| match r {
            Record::ToolReply(reply) if reply.result.tool_call_id.0 == "c1" => {
                Some(&reply.result.output)
            }
            _ => None,
        })
        .collect();
    assert_eq!(repeated.len(), 2);
    for event_id in ["event-1", "new-key-event"] {
        assert!(repeated.contains(&&ToolOutput::Text {
            text: format!("late answer from {event_id}").into()
        }));
    }
    assert_eq!(terminal(&side).await.1.len(), 3);
    assert!(side.executor.slots.is_empty());
    assert!(side.registry.stop_and_seal().await);
}
