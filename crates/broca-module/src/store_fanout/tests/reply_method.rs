use super::{
    rich_ui_control::{apply, subscribe, words},
    *,
};
use broca_protocol::reply_method::ReplyMethod;
use broca_session_store::codec::Message as _;
use broca_session_store::record::{Event, SessionRefresh, STEP_REQUEST_READY};
use cortexkit_role_llm_runner::live::LiveEvent;
use serde_json::{json, Value};

async fn setup(next: &str) -> (Session<&'static MemoryBackend>, Record) {
    plans(
        json!({"reply_method": "say"}),
        json!({"reply_method": next}),
    )
    .await
}

/// A run before its second step, under a plan that keeps `current` beside its setup parts, while one
/// that keeps `next` waits.
async fn plans(current: Value, next: Value) -> (Session<&'static MemoryBackend>, Record) {
    let (mut before, step) = before_step_two().await;
    for record in &mut before {
        if let Record::RunStart(start) = record {
            start.run_choices = Some(json!({"config":{"mid_run_apply":true}, "manifest":current}));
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
                manifest: Some(next),
                selection: None,
                refetch: vec![],
                system_note: None,
                accepted_at_ms: None,
                model_timing: None,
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
                        Some(LiveEvent::TurnEndWordChanged(change)) => {
                            assert!(event.1.is_none());
                            order.push((
                                event.0,
                                match change.turn_end_word.word() {
                                    Some("done") => "done",
                                    None => "no word",
                                    other => panic!("no plan ends with {other:?}"),
                                },
                            ));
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

/// A change of the end-of-turn word reaches live and replaying readers before the next step starts,
/// alone or with a change of the method, each as an event of its own. The contract's samples are the
/// two words here.
#[tokio::test]
async fn a_changed_end_of_turn_word_is_told_before_the_next_steps_words() {
    let served = broca_protocol::TURN_END_STAMP_SERVED;
    for (current, next, told) in [
        (
            json!({"reply_method": "say", "turn_end_word": "sent"}),
            json!({"reply_method": "text", "turn_end_word": null}),
            &["change", "no word"][..],
        ),
        (
            json!({"turn_end_word": "sent"}),
            json!({"turn_end_word": "done"}),
            &["done"],
        ),
        (
            json!({"turn_end_word": "sent"}),
            json!({"turn_end_word": null}),
            &["no word"],
        ),
        // The run started under an earlier build, which didn't keep what its plan says.
        (json!({}), json!({"turn_end_word": null}), &["no word"]),
    ] {
        let (mut target, step) = plans(current, next).await;
        let before = Cursor::new(target.next_seq() - 1, 0);
        let mut fan = fanout(&mut target);
        let live = subscribe(&mut fan, &target, AttachFrom::Live);
        target.append(&[step], true).await.unwrap();
        let apply_seq = target.append(&[apply(Some(2))], true).await.unwrap();
        let late = subscribe(&mut fan, &target, AttachFrom::Live);
        let replay = subscribe(
            &mut fan,
            &target,
            AttachFrom::Cursor(FromCursor::After(before)),
        );
        words(&fan);
        let order = until_words(live).await;
        assert_eq!(
            until_words(late).await,
            order,
            "a reader that attached late"
        );
        assert_eq!(until_words(replay).await, order, "a reader that came back");
        assert!(order.iter().all(|(cursor, _)| cursor.wal_seq == apply_seq));
        assert!(order.windows(2).all(|pair| pair[0].0 < pair[1].0));
        let names: Vec<_> = order.iter().map(|(_, name)| *name).collect();
        let word_told = |name: &&str| served || *name == "change";
        let mut expected: Vec<_> = told.iter().copied().filter(word_told).collect();
        expected.push("start");
        assert_eq!(names, expected);
        // Without `turn_end_stamp` declared, the event is held back, but it keeps its place in the
        // numbering, so a cursor means the same in the build that declares it.
        let start = order.last().unwrap().0;
        assert_eq!(start.sub_index as usize, told.len());
    }
}

/// Nothing is told, and the step's start doesn't wait, when the word stays the same or when the
/// waiting plan was accepted by an earlier build, which kept nothing of it. Such a build has also
/// written logs whose steps carry no marker to wait for.
#[tokio::test]
async fn an_unchanged_or_unknown_end_of_turn_word_holds_no_step_back() {
    for next in [json!({"turn_end_word": "sent"}), json!({})] {
        let (mut target, step) = plans(json!({"turn_end_word": "sent"}), next).await;
        let mut fan = fanout(&mut target);
        let mut live = subscribe(&mut fan, &target, AttachFrom::Live);
        let step_seq = target.append(&[step], true).await.unwrap();
        let started = async {
            while let Some(delivery) = live.recv().await {
                if let Delivery::Control(event) = delivery {
                    if matches!(event.1, Some(ControlUnit::StepStarted { .. })) {
                        return event.0;
                    }
                }
            }
            panic!("subscription closed before the step started");
        };
        let started = broca_test_support::event_timeout(
            "the step starts before the waiting plan is decided",
            started,
            || "the step's start was held back".into(),
        );
        assert_eq!(started.await.unwrap().wal_seq, step_seq);
        target.append(&[apply(Some(2))], true).await.unwrap();
        words(&fan);
        assert_eq!(until_words(live).await, []);
    }
}
