use super::*;

pub(super) fn selected(actor: &mut Actor, id: &str, mode: bool, predecessor: &str) -> Vec<Record> {
    let mut records = queued(actor, id, mode, None);
    let Record::QueuedSend(send) = &mut records[0] else {
        unreachable!()
    };
    let mut request = send.request.as_ref().unwrap().parse();
    request["service_tier_level"] = Value::Null;
    send.request = Some(request.into());
    send.delivery = Some("selected_turn".into());
    send.replaces_send_id = Some(predecessor.into());
    records
}

async fn fresh_process(rig: &Rig, actor: Actor) -> Actor {
    actor.session.close().await.unwrap();
    let backend: &'static MemoryBackend = Box::leak(Box::new(rig.backend.snapshot()));
    rig.actor(
        Session::load(backend, SessionAddr(ADDR.into()), &triple(), &deployment())
            .await
            .unwrap(),
    )
}

pub(super) async fn hide_folded_selection(actor: &mut Actor, id: &str) {
    let pending = actor
        .session
        .operations
        .queue
        .iter_mut()
        .find(|p| p.submission_id == id)
        .unwrap();
    assert_eq!(pending.selected_turn.take(), Some(true));
    actor.session.seal(None, 1).await.unwrap();
}

#[tokio::test]
async fn selected_only_front_clears_a_followers_account_alarm_even_at_zero_marked_count() {
    const SELECTED: &str = "sub-selected";
    const FOLLOWER: &str = "sub-account";
    let (rig, mut actor) = Rig::new(Cipher::None).await;
    let mut records = selected(&mut actor, SELECTED, false, "earlier");
    let mut follower = queued(&mut actor, FOLLOWER, false, None);
    let Record::QueuedSend(send) = &mut follower[0] else {
        unreachable!()
    };
    send.wait_for_account = Some(true);
    records.extend(follower);
    append(&mut actor, &records).await;
    hide_folded_selection(&mut actor, SELECTED).await;
    let mut actor = fresh_process(&rig, actor).await;
    assert_eq!(actor.session.operations().marked_send_count, 0);
    let now = (actor.now_ms)();
    actor.arm_account_refusal(
        &SubmissionId(FOLLOWER.into()),
        now,
        Some(now + 2_000),
        false,
    );
    assert!(actor.queued_send_deadline().is_some());
    actor.account_dependencies_changed().await;
    actor.recover().await;
    assert_eq!(queue_ids(&actor), [SELECTED, FOLLOWER]);
    assert_eq!(rig.calls(), 0);
    assert!(actor.run.is_none());
    assert!(actor.queued_send_deadline().is_none());
    actor.session.close().await.unwrap();
}
