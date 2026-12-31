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

#[tokio::test]
async fn mixed_held_starters_preserve_queue_order_and_durable_pending_replies() {
    const SELECTED: &str = "sub-selected";
    const FOLLOWER: &str = "sub-follower";
    for (selected_first, both_guards) in [(true, false), (false, false), (true, true)] {
        let (rig, mut actor) = Rig::new(Cipher::None).await;
        let selected = selected(&mut actor, SELECTED, both_guards, "marked");
        let marked = queued(&mut actor, MARKED, true, None);
        let mut records = if selected_first {
            [selected, marked].concat()
        } else {
            [marked, selected].concat()
        };
        records.extend(queued(&mut actor, FOLLOWER, false, None));
        append(&mut actor, &records).await;

        let mut actor = fresh_process(&rig, actor).await;
        actor.recover().await;
        let guards = if selected_first {
            [SELECTED, MARKED]
        } else {
            [MARKED, SELECTED]
        };
        assert_eq!(queue_ids(&actor), [guards[0], guards[1], FOLLOWER]);
        assert_pending(
            live(
                &mut actor,
                "later",
                Delivery::Queue,
                Some(json!({"modes":["idle_start"]})),
            )
            .await,
            "later",
        );
        assert_eq!(rig.calls(), 0);
        assert!(actor.run.is_none());
        assert!(actor.queued_send_deadline().is_none());
        assert_eq!(
            actor.retract(SubmissionId(guards[0].into())).await,
            RetractOutcome::Retracted
        );
        assert!(actor.run.is_none());
        assert_eq!(queue_ids(&actor), [guards[1], FOLLOWER, "sub-later"]);
        assert_eq!(
            actor.retract(SubmissionId(guards[1].into())).await,
            RetractOutcome::Retracted
        );
        actor.run_to_end().await;
        assert_eq!(rig.calls(), 2);
        assert!(actor.session.operations().queue.is_empty());
        actor.session.close().await.unwrap();
    }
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

#[tokio::test]
async fn one_send_with_both_guards_holds_an_ordinary_follower_without_dispatch_or_alarm() {
    let (rig, mut actor) = Rig::new(Cipher::None).await;
    let tools = Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut runner = executor(vec![text_step("a", "answer")], None);
    runner.tool_dispatches = Some(tools.clone());
    let rig = Rig {
        executor: Arc::new(runner),
        ..rig
    };
    let mut records = selected(&mut actor, MARKED, true, "earlier");
    records.extend(queued(&mut actor, "sub-next", false, None));
    append(&mut actor, &records).await;
    let mut actor = fresh_process(&rig, actor).await;
    actor.recover().await;
    assert_eq!(queue_ids(&actor), [MARKED, "sub-next"]);
    assert_eq!(actor.session.operations().marked_send_count, 1);
    assert_eq!(rig.calls(), 0);
    assert!(tools.lock().unwrap().is_empty());
    assert!(actor.run.is_none());
    assert!(actor.queued_send_deadline().is_none());
    actor.session.close().await.unwrap();
}
