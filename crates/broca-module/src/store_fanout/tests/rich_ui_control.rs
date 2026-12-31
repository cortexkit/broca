use super::*;
use broca_protocol::display::DisplayEvent;
use broca_session_store::record::{RefreshApplied, SessionRefresh};
use cortexkit_role_llm_runner::live::LiveEvent;
use serde_json::{json, Value};

fn stamp() -> Value {
    json!({"dialect":"1.0", "catalog_digest":"b".repeat(64)})
}

async fn before_apply(rich_ui: Option<Value>) -> Session<&'static MemoryBackend> {
    let (mut before, step) = before_step_two().await;
    for record in &mut before {
        if let Record::RunStart(start) = record {
            start.run_choices = Some(json!({"config":{"mid_run_apply":true}}));
        }
    }
    let mut target = session().await;
    target.append(&before, true).await.unwrap();
    target
        .append(
            &[
                Record::SessionRefresh(SessionRefresh {
                    generation: 1,
                    policy: broca_core::plan_notes::NOTES_UNTIL_REBUILD.into(),
                    run_in_progress: true,
                    applies_from_next_run: false,
                    setup: vec![],
                    manifest: rich_ui.map(|stamp| json!({"rich_ui":stamp})),
                    selection: None,
                    refetch: vec![],
                    system_note: None,
                    accepted_at_ms: None,
                    model_timing: None,
                }),
                step,
            ],
            true,
        )
        .await
        .unwrap();
    target
}

pub(super) fn apply(step: Option<u64>) -> Record {
    Record::RefreshApplied(RefreshApplied {
        generation: 1,
        applied_by: "fold".into(),
        manifest_digest: "next".into(),
        composition_digest: None,
        absent_items: vec![],
        reason: None,
        at_step: step,
        removals: Vec::new(),
    })
}

pub(super) fn subscribe(
    fanout: &mut StoreFanout<&'static MemoryBackend>,
    session: &Session<&'static MemoryBackend>,
    from: AttachFrom,
) -> mpsc::Receiver<Delivery> {
    let (sink, subscriber) = mpsc::channel(64);
    fanout.attach(session, from, sink);
    subscriber
}

async fn stamp_before_words(mut subscriber: mpsc::Receiver<Delivery>) -> Vec<Cursor> {
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        let mut stamps = Vec::new();
        let mut last = None;
        while let Some(delivery) = subscriber.recv().await {
            match delivery {
                Delivery::Control(event) => {
                    assert!(last.is_none_or(|last| last < event.0), "{event:?}");
                    last = Some(event.0);
                    if let Some(LiveEvent::RichUiChanged(change)) = &event.2 {
                        assert!(event.1.is_none());
                        assert_eq!(
                            serde_json::to_value(change).unwrap(),
                            json!({"rich_ui":stamp()})
                        );
                        stamps.push(event.0);
                    }
                }
                Delivery::Display(event)
                    if matches!(event.as_ref(), DisplayEvent::TextDelta { .. }) =>
                {
                    return stamps;
                }
                Delivery::Error(error) => panic!("the subscription failed: {error}"),
                _ => {}
            }
        }
        panic!("the subscription ended before the step's words");
    })
    .await
    .expect("the subscription reaches the step's words")
}

pub(super) fn words(fanout: &StoreFanout<&'static MemoryBackend>) {
    let mid = fanout
        .publisher
        .lock()
        .unwrap()
        .display_mid
        .lock()
        .unwrap()
        .clone();
    let _ = fanout.display.send(Arc::new(DisplayEvent::TextDelta {
        mid: mid.or_else(|| Some("step-two".into())),
        part: Some(0),
        message_id: broca_protocol::MessageId("step-two".into()),
        tool_call_id: None,
        delta: "new words".into(),
    }));
}

#[tokio::test]
async fn live_and_cursor_attaches_get_the_apply_once_before_step_words() {
    let mut target = before_apply(Some(stamp())).await;
    let readers = *target.backend();
    let gate = Arc::new(Notify::new());
    let mut fanout = StoreFanout::held(
        &mut target,
        Arc::new(move || readers),
        Arc::clone(&gate),
        Default::default(),
    );
    let before = Cursor::new(target.next_seq() - 1, 0);
    let live = subscribe(&mut fanout, &target, AttachFrom::Live);
    let seq = target.append(&[apply(Some(2))], true).await.unwrap();
    let late = subscribe(&mut fanout, &target, AttachFrom::Live);
    let replay = subscribe(
        &mut fanout,
        &target,
        AttachFrom::Cursor(FromCursor::After(before)),
    );
    // Both live snapshots and cursor catch-up can race apply publication while the seed is held.
    words(&fanout);
    gate.notify_one();
    let live = stamp_before_words(live).await;
    let [cursor] = live.as_slice() else {
        panic!("expected one apply: {live:?}")
    };
    assert_eq!(cursor.wal_seq, seq);
    assert_eq!(cursor.sub_index, 0);
    assert!(cursor.store_identity().is_some());
    assert_eq!(stamp_before_words(late).await, live);
    assert_eq!(stamp_before_words(replay).await, live);
}

#[tokio::test]
async fn unchanged_or_run_start_apply_has_no_rich_ui_control() {
    for (stamp, step) in [(None, Some(2)), (Some(stamp()), None)] {
        let mut target = before_apply(stamp).await;
        let mut fanout = fanout(&mut target);
        let live = subscribe(&mut fanout, &target, AttachFrom::Live);
        target.append(&[apply(step)], true).await.unwrap();
        assert_eq!(
            target.operations.plan.as_ref().unwrap().applied_generation,
            1
        );
        words(&fanout);
        assert!(stamp_before_words(live).await.is_empty());
    }
}

#[tokio::test]
async fn seeding_a_retried_step_keeps_the_original_apply_cursor() {
    let mut target = before_apply(Some(stamp())).await;
    let (_, step) = target.open_log_records().await.unwrap().pop().unwrap();
    assert!(matches!(step, Record::StepStart(_)));
    let seq = target.append(&[apply(Some(2))], true).await.unwrap();
    target.append(&[step], true).await.unwrap();

    let mut fanout = fanout(&mut target);
    let live = subscribe(&mut fanout, &target, AttachFrom::Live);
    words(&fanout);
    let stamps = stamp_before_words(live).await;
    let [cursor] = stamps.as_slice() else {
        panic!("expected one apply: {stamps:?}")
    };
    assert_eq!(cursor.wal_seq, seq);
}

#[tokio::test]
async fn only_a_durable_apply_projects_even_if_the_appender_loses_its_reply_reader() {
    use broca_session_loop::shared::{ActorWriter, Request};
    use broca_session_loop::writer::RidingRefresh;

    for commits in [false, true] {
        let mut target = before_apply(Some(stamp())).await;
        let mut fanout = fanout(&mut target);
        let live = subscribe(&mut fanout, &target, AttachFrom::Live);
        let (_writer, mut link) = ActorWriter::new(&target, None);
        let run_id = target.operations.run.as_ref().unwrap().run_id.clone();
        let Record::RefreshApplied(applied) = apply(Some(2)) else {
            unreachable!()
        };
        let (reply, cancelled) = oneshot::channel();
        drop(cancelled);
        if !commits {
            target.backend().crash_after(Some(0));
        }
        link.serve(
            &mut target,
            Request::CommitRidingRefresh {
                refresh: RidingRefresh {
                    run_id,
                    policy: broca_core::plan_notes::NOTES_UNTIL_REBUILD.into(),
                    applied,
                },
                reply,
            },
        )
        .await;
        assert_eq!(
            target.operations.plan.as_ref().unwrap().applied_generation,
            u64::from(commits)
        );
        words(&fanout);
        assert_eq!(stamp_before_words(live).await.len(), usize::from(commits));
    }
}
