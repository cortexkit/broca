use super::{
    rich_ui_control::{apply, subscribe, words},
    *,
};
use broca_protocol::reply_method::ReplyMethod;
use broca_session_store::codec::Message as _;
use broca_session_store::record::{Event, SessionRefresh, STEP_REQUEST_READY};
use cortexkit_role_llm_runner::live::LiveEvent;
use serde_json::json;

async fn setup(next: &str) -> (Session<&'static MemoryBackend>, Record) {
    let (mut before, step) = before_step_two().await;
    for record in &mut before {
        if let Record::RunStart(start) = record {
            start.run_choices =
                Some(json!({"config":{"mid_run_apply":true}, "manifest":{"reply_method":"say"}}));
            start.setup.push(broca_session_store::record::PartRef {
                kind: broca_session_store::record::PartKind::Plan,
                digest: broca_session_store::codec::Digest([0; 32]),
            });
        }
    }
    let mut target = session().await;
    target.append(&before, true).await.unwrap();
    target
        .append(
            &[Record::SessionRefresh(SessionRefresh {
                generation: 1,
                policy: broca_core::plan_notes::NOTES_UNTIL_REBUILD.into(),
                run_in_progress: true,
                applies_from_next_run: false,
                setup: vec![],
                manifest: Some(json!({"reply_method": next})),
                selection: None,
                refetch: vec![],
                system_note: None,
                accepted_at_ms: None,
            })],
            true,
        )
        .await
        .unwrap();
    (target, step)
}

async fn until_words(mut subscriber: mpsc::Receiver<Delivery>) -> Vec<(Cursor, &'static str)> {
    broca_test_support::event_timeout(
        "reply method before the next words",
        async {
            let mut order = Vec::new();
            while let Some(delivery) = subscriber.recv().await {
                match delivery {
                    Delivery::Display(event)
                        if matches!(
                            event.as_ref(),
                            broca_protocol::DisplayEvent::TextDelta { .. }
                        ) =>
                    {
                        return order
                    }
                    Delivery::Control(event) => match &event.2 {
                        Some(LiveEvent::ReplyMethodChanged(change)) => {
                            assert_eq!(change.reply_method, Some(ReplyMethod::Text));
                            order.push((event.0, "change"));
                        }
                        Some(LiveEvent::MessageStarted(_))
                            if matches!(
                                event.1,
                                Some(ControlUnit::StepStarted {
                                    step_id: broca_protocol::StepId(2)
                                })
                            ) =>
                        {
                            order.push((event.0, "start"));
                        }
                        _ => {}
                    },
                    Delivery::Error(error) => panic!("the subscription failed: {error}"),
                    _ => {}
                }
            }
            panic!("subscription closed before words");
        },
        || "the step never streamed".into(),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn reply_method_cursor_replays_the_same_change_and_start_after_reopening_before_apply() {
    for restart in [false, true] {
        let (mut target, step) = setup("text").await;
        let cursor = Cursor::new(target.next_seq() - 1, 0);
        let mut fan = fanout(&mut target);
        // This live stream attaches before StepStart, whose announcement must wait for the apply.
        let subscriber = subscribe(&mut fan, &target, AttachFrom::Live);
        target.append(&[step], true).await.unwrap();
        let subscriber = if restart {
            drop(subscriber);
            drop(fan);
            let backend = *target.backend();
            let addr = target.address().clone();
            let triple = target.head().triple.clone();
            drop(target);
            target = Session::load(backend, addr, &triple, &DeploymentKey::new(1, &[7; 32]))
                .await
                .unwrap();
            fan = fanout(&mut target);
            subscribe(
                &mut fan,
                &target,
                AttachFrom::Cursor(FromCursor::After(cursor)),
            )
        } else {
            subscriber
        };
        let apply_seq = target.append(&[apply(Some(2))], true).await.unwrap();
        let replay = subscribe(
            &mut fan,
            &target,
            AttachFrom::Cursor(FromCursor::After(cursor)),
        );
        words(&fan);
        let order = until_words(subscriber).await;
        assert_eq!(until_words(replay).await, order);
        let [(change, "change"), (start, "start")] = order.as_slice() else {
            panic!("{order:?}")
        };
        assert_eq!(change.wal_seq, apply_seq);
        assert_eq!(start.wal_seq, apply_seq);
        assert!(change < start);
    }
}

#[tokio::test]
async fn reply_method_no_apply_marker_announces_step_without_sync_or_old_fold_change() {
    let (mut target, step) = setup("say").await;
    let mut fan = fanout(&mut target);
    let from = Cursor::new(target.next_seq() - 1, 0);
    let live = subscribe(&mut fan, &target, AttachFrom::Live);
    target.append(&[step], false).await.unwrap();
    let synced = target.head().open_log.as_ref().unwrap().synced_len;
    let before = target.operations.clone();
    let marker = Record::Event(Event {
        name: STEP_REQUEST_READY.into(),
        run_id: before.run.as_ref().map(|run| run.run_id.clone()),
        body: Some(json!({"step_id":2})),
    });
    let marker_seq = target.append(&[marker], false).await.unwrap();
    assert_eq!(target.head().open_log.as_ref().unwrap().synced_len, synced);
    // The existing fold ignores this name in the generic Event kind. Only the subscription
    // projection recognizes it, so a reader that only folds the session sees no change.
    assert_eq!(target.operations.encode(), before.encode());
    target.sync().await.unwrap();
    let replay = subscribe(
        &mut fan,
        &target,
        AttachFrom::Cursor(FromCursor::After(from)),
    );
    words(&fan);
    let order = until_words(live).await;
    assert_eq!(until_words(replay).await, order);
    let [(start, "start")] = order.as_slice() else {
        panic!("{order:?}")
    };
    assert_eq!(start.wal_seq, marker_seq);
}

#[tokio::test]
async fn reply_method_unchanged_apply_announces_step_without_a_change_event() {
    let (mut target, step) = setup("say").await;
    let mut fan = fanout(&mut target);
    let live = subscribe(&mut fan, &target, AttachFrom::Live);
    target.append(&[step], false).await.unwrap();
    let apply_seq = target.append(&[apply(Some(2))], true).await.unwrap();
    words(&fan);
    let order = until_words(live).await;
    let [(start, "start")] = order.as_slice() else {
        panic!("{order:?}")
    };
    assert_eq!(start.wal_seq, apply_seq);
}
