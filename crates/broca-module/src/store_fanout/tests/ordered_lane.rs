//! The ordered display lane's subscribers: display and control delivered in the order they were
//! published, recovery after falling behind, and the attach point shared with the control lane.

use super::*;
use broca_protocol::DisplayEvent;

fn announcement(order: u32) -> DisplayEvent {
    DisplayEvent::BlockStarted {
        mid: Some("m1".into()),
        order,
        kind: "text".into(),
        tool_call_id: None,
        name: None,
    }
}

fn text(part: u64) -> DisplayEvent {
    DisplayEvent::TextDelta {
        mid: Some("m1".into()),
        part: Some(part),
        message_id: broca_protocol::MessageId("m".into()),
        tool_call_id: None,
        delta: "x".into(),
    }
}

fn publish_ordered(fanout: &StoreFanout<&'static MemoryBackend>, event: DisplayEvent) {
    fanout.publisher.lock().unwrap().publish_ordered(event);
}

/// Attaches an ordered subscriber live, with a sink of `capacity`, and waits for its attach
/// reset.
async fn ordered_subscriber(
    session: &Session<&'static MemoryBackend>,
    fanout: &mut StoreFanout<&'static MemoryBackend>,
    capacity: usize,
) -> mpsc::Receiver<Delivery> {
    let (sink, mut deliveries) = mpsc::channel(capacity);
    fanout.attach_ordered(session, AttachFrom::Live, sink, true);
    before_reset(&mut deliveries).await;
    deliveries
}

fn kind(delivery: &Delivery) -> String {
    match delivery {
        Delivery::Control(event) => match &event.2 {
            Some(cortexkit_role_llm_runner::live::LiveEvent::MessageFinished(_)) => {
                "finish".to_owned()
            }
            _ => "C".to_owned(),
        },
        Delivery::Display(event) => match &**event {
            DisplayEvent::BlockStarted { order, mid, .. } => match mid.as_deref() {
                Some("m1") | None => format!("start {order}"),
                Some(mid) => format!("start {order} {mid}"),
            },
            DisplayEvent::TextDelta { part, .. } => format!("text {}", part.unwrap_or(0)),
            DisplayEvent::DisplayReset => "reset".into(),
            DisplayEvent::DisplayGap { .. } => "gap".into(),
            other => format!("{other:?}"),
        },
        other => format!("{other:?}"),
    }
}

/// What `deliveries` holds until it stays quiet.
async fn kinds(deliveries: &mut mpsc::Receiver<Delivery>) -> Vec<String> {
    let mut out = Vec::new();
    while let Ok(Some(delivery)) =
        tokio::time::timeout(std::time::Duration::from_millis(300), deliveries.recv()).await
    {
        out.push(kind(&delivery));
    }
    out
}

/// A step's start may stay unpublished while the step streams: its live announcements and words
/// go out at once, without waiting for it.
#[tokio::test(flavor = "current_thread")]
async fn a_step_streams_live_while_its_start_is_unpublished() {
    let mut session = session().await;
    let mut fanout = fanout(&mut session);
    let mut deliveries = ordered_subscriber(&session, &mut fanout, 64).await;
    session.append(&[step_start(1)], false).await.unwrap();
    publish_ordered(&fanout, announcement(0));
    publish_ordered(&fanout, text(0));
    assert_eq!(
        kinds(&mut deliveries).await,
        vec!["start 0".to_owned(), "text 0".to_owned()]
    );
}

/// A delta goes out after exactly the control events published before it, even when a later
/// `rich_ui_changed` control (which moves the position plain display deltas wait for) is
/// published before the subscriber reads it: no control published after the delta overtakes it.
#[tokio::test(flavor = "current_thread")]
async fn a_later_stamp_lets_no_control_overtake_an_ordered_delta() {
    let mut session = session().await;
    let mut fanout = fanout(&mut session);
    let mut deliveries = ordered_subscriber(&session, &mut fanout, 64).await;
    publish_ordered(&fanout, announcement(0));
    publish_ordered(&fanout, text(0));
    session.append(&[step_start(1)], true).await.unwrap();
    {
        let mut publisher = fanout.publisher.lock().unwrap();
        let end = publisher.ring.position();
        if let Live::Seeded(projection) = &mut publisher.live {
            projection.last_stamp_position = end;
        }
    }
    let delivered = kinds(&mut deliveries).await;
    let first_control = delivered.iter().position(|kind| kind == "C").unwrap();
    let delta = delivered.iter().position(|kind| kind == "text 0").unwrap();
    assert!(delta < first_control, "{delivered:?}");
}

/// A producer that keeps the display lane full doesn't hold control events back: with at most
/// a queue's worth of display taken ahead, a control event published before the next burst goes
/// out before it.
#[tokio::test(flavor = "current_thread")]
async fn controls_go_out_while_a_producer_keeps_the_display_lane_full() {
    let mut session = session().await;
    let mut fanout = fanout(&mut session);
    let mut deliveries = ordered_subscriber(&session, &mut fanout, 1).await;
    session.append(&[step_start(1)], true).await.unwrap();
    for round in 0..8 {
        for part in 0..(ORDERED_QUEUE as u64 + 1) {
            publish_ordered(&fanout, text(part));
        }
        let delivery = tokio::time::timeout(std::time::Duration::from_secs(5), deliveries.recv())
            .await
            .expect("the stream delivers")
            .expect("the stream is open");
        if matches!(delivery, Delivery::Control(_)) {
            assert!(round < 8);
            return;
        }
    }
    panic!("no control event went out while the display lane stayed full");
}

/// A subscriber that falls behind gets a gap, then a recovery that announces again every message
/// not finished yet: a later step's start finishes nothing.
#[tokio::test(flavor = "current_thread")]
async fn a_recovery_announces_an_unfinished_message_again() {
    let mut session = session().await;
    let mut fanout = fanout(&mut session);
    let mut deliveries = ordered_subscriber(&session, &mut fanout, 4096).await;
    publish_ordered(&fanout, announcement(0));
    for _ in 0..(crate::fanout::DISPLAY_RING_CAPACITY + 8) {
        publish_ordered(&fanout, text(0));
    }
    session.append(&[step_start(2)], true).await.unwrap();
    let delivered = kinds(&mut deliveries).await;
    let recovered = after_gap(&delivered);
    assert_eq!(
        recovered.first().map(String::as_str),
        Some("reset"),
        "{delivered:?}"
    );
    assert!(
        recovered.contains(&"start 0".to_owned()),
        "the unfinished message was not announced again: {delivered:?}"
    );
}

/// The ordered lane registers at the attach point: a step that starts, announces and ends while
/// the subscriber's task hasn't run yet still reaches it in order, its announcement before its
/// end.
#[tokio::test(flavor = "current_thread")]
async fn a_step_published_before_the_stream_runs_keeps_its_announcements() {
    let mut session = session().await;
    let mut fanout = fanout(&mut session);
    // Seeded before the attach, so the stream starts from the attach point.
    let _ = ordered_subscriber(&session, &mut fanout, 64).await;
    let (sink, mut deliveries) = mpsc::channel(64);
    fanout.attach_ordered(&session, AttachFrom::Live, sink, true);
    publish_ordered(&fanout, announcement(0));
    session.append(&[step_start(1)], true).await.unwrap();
    let delivered = kinds(&mut deliveries).await;
    let start = delivered.iter().position(|kind| kind == "start 0");
    let control = delivered.iter().position(|kind| kind == "C");
    assert!(
        matches!((start, control), (Some(start), Some(control)) if start < control),
        "{delivered:?}"
    );
}

/// A subscriber whose opening replay hasn't all gone out isn't caught up: the session can't park
/// it as delivered.
#[tokio::test(flavor = "current_thread")]
async fn a_subscriber_is_not_caught_up_before_its_opening_replay() {
    let mut session = session().await;
    let mut fanout = fanout(&mut session);
    let _ = ordered_subscriber(&session, &mut fanout, 64).await;
    publish_ordered(&fanout, announcement(0));
    publish_ordered(&fanout, text(0));
    let (sink, _deliveries) = mpsc::channel(1);
    fanout.attach_ordered(&session, AttachFrom::Live, sink, true);
    for _ in 0..20 {
        tokio::task::yield_now().await;
    }
    assert!(
        fanout.try_park().await.is_none(),
        "a subscriber blocked in its opening replay was parked"
    );
}

/// The plain lane's subscribers never see the ordered lane: its events take no room in their
/// ring and reach none of them.
#[tokio::test(flavor = "current_thread")]
async fn a_plain_subscriber_never_sees_the_ordered_lane() {
    let mut session = session().await;
    let mut fanout = fanout(&mut session);
    let (sink, mut deliveries) = mpsc::channel(1024);
    fanout.attach(&session, AttachFrom::Live, sink);
    before_reset(&mut deliveries).await;
    for order in 0..(crate::fanout::DISPLAY_RING_CAPACITY as u32 + 8) {
        publish_ordered(&fanout, announcement(order));
    }
    let _ = fanout
        .display
        .send(Arc::new(DisplayEvent::DisplayGap { dropped: 7 }));
    assert_eq!(kinds(&mut deliveries).await, vec!["gap".to_owned()]);
}

/// The records of one synthetic run after the session's own opening: its start, its first step's
/// start, that step's stored answer and end, a tool batch, and its second step and end.
async fn synthetic_run() -> Vec<Record> {
    let mut source = session().await;
    let shape = broca_session_store::synthetic::Shape {
        runs: 1,
        ..broca_session_store::synthetic::Shape::production(3)
    };
    broca_session_store::synthetic::write(&mut source, &shape)
        .await
        .unwrap();
    source
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .map(|(_, record)| record)
        .filter(|record| !matches!(record, Record::WriterOpened(_)))
        .collect()
}

/// The run's opening through its first step's start.
fn first_step_start(run: &[Record]) -> Vec<Record> {
    let start = run
        .iter()
        .position(|record| matches!(record, Record::StepStart(_)))
        .unwrap();
    run[..=start].to_vec()
}

/// The first step's attempt, stored answer, end and the facts after them.
fn first_step_end(run: &[Record]) -> Vec<Record> {
    let start = run
        .iter()
        .position(|record| matches!(record, Record::StepStart(_)))
        .unwrap();
    let end = run
        .iter()
        .position(|record| matches!(record, Record::StepEnd(_)))
        .unwrap();
    run[start + 1..=end + 1].to_vec()
}

/// The first step's message, as its start names it.
fn first_mid(run: &[Record]) -> String {
    run.iter()
        .find_map(|record| match record {
            Record::StepStart(start) => start.mid.clone(),
            _ => None,
        })
        .unwrap()
}

/// `event`, named as a part of message `mid`.
fn of(mid: &str, mut event: DisplayEvent) -> DisplayEvent {
    event.set_mid(Some(mid.to_owned()));
    event
}

/// More ordered events than the ring holds, of a message nothing finishes, ending in `last`.
fn overrun(fanout: &StoreFanout<&'static MemoryBackend>, last: DisplayEvent) {
    for _ in 0..crate::fanout::DISPLAY_RING_CAPACITY + 8 {
        publish_ordered(fanout, of("m-filler", text(0)));
    }
    publish_ordered(fanout, last);
}

/// The display events after the last gap in `delivered`.
fn after_gap(delivered: &[String]) -> &[String] {
    let gap = delivered
        .iter()
        .rposition(|kind| kind == "gap")
        .map_or(0, |gap| gap + 1);
    &delivered[gap..]
}

/// A step's start may be published while the step streams (a barrier the run sets for another
/// reason): the step's announcements stay live, and a subscriber attaching afterwards gets them.
#[tokio::test(flavor = "current_thread")]
async fn a_start_published_mid_stream_keeps_the_step_announced() {
    let run = synthetic_run().await;
    let mid = first_mid(&run);
    let mut session = session().await;
    let mut fanout = fanout(&mut session);
    let _first = ordered_subscriber(&session, &mut fanout, 64).await;
    session
        .append(&first_step_start(&run), false)
        .await
        .unwrap();
    publish_ordered(&fanout, of(&mid, announcement(0)));
    publish_ordered(&fanout, of(&mid, text(0)));
    // The step's attempt is appended with a barrier, which publishes its start.
    let attempt = first_step_end(&run)[0].clone();
    session.append(&[attempt], true).await.unwrap();
    let mut later = ordered_subscriber_seeing_reset(&session, &mut fanout).await;
    let delivered = kinds(&mut later).await;
    assert!(
        delivered.contains(&format!("start 0 {mid}")),
        "the live step's announcement was lost: {delivered:?}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_step_start_made_durable_after_live_attach_follows_the_snapshot() {
    use cortexkit_role_llm_runner::live::LiveEvent;

    let run = synthetic_run().await;
    let mid = first_mid(&run);
    let boundary = first_step_start(&run);
    let (start, before) = boundary.split_last().unwrap();
    let mut session = session().await;
    let mut fanout = fanout(&mut session);
    let _original = ordered_subscriber(&session, &mut fanout, 64).await;

    session.append(before, true).await.unwrap();
    session
        .append(std::slice::from_ref(start), false)
        .await
        .unwrap();
    let announcement = |order| of(&mid, announcement(order));
    let text = |part| of(&mid, text(part));
    let snapshot = [announcement(0), announcement(1), text(0), text(1)];
    for event in [announcement(0), text(0), announcement(1), text(1)] {
        publish_ordered(&fanout, event);
    }

    // Take the attach cut before the barrier. Both blocks are visible, but their message start
    // is not yet a durable control event the subscriber could replay.
    let mut attached = ordered_subscriber_seeing_reset(&session, &mut fanout).await;
    assert!(before_reset(&mut attached).await.is_empty());
    let recv = async |attached: &mut mpsc::Receiver<Delivery>| {
        broca_test_support::wait_until("ordered attach delivery", || {
            std::future::ready(attached.try_recv().map_err(|error| error.to_string()))
        })
        .await
    };
    for expected in snapshot {
        let Delivery::Display(actual) = recv(&mut attached).await else {
            panic!("expected a display snapshot frame");
        };
        assert_eq!(*actual, expected);
    }

    session.sync().await.unwrap();
    let Delivery::Control(live) = recv(&mut attached).await else {
        panic!("the barrier must publish the step's start");
    };
    assert!(matches!(&live.2, Some(LiveEvent::MessageStarted(start)) if start.mid == mid));

    let mut after = ordered_subscriber_seeing_reset(&session, &mut fanout).await;
    let replayed = before_reset(&mut after).await;
    assert_eq!(replayed.len(), 1);
    assert_eq!(replayed[0].0, live.0);
}

/// Attaches an ordered subscriber live and returns its deliveries, the opening reset included.
async fn ordered_subscriber_seeing_reset(
    session: &Session<&'static MemoryBackend>,
    fanout: &mut StoreFanout<&'static MemoryBackend>,
) -> mpsc::Receiver<Delivery> {
    let (sink, deliveries) = mpsc::channel(64);
    fanout.attach_ordered(session, AttachFrom::Live, sink, true);
    deliveries
}

/// A subscriber that keeps falling behind, each burst ending in a reset, still gets the control
/// event that is ready: a recovery waits for the controls published before it, and a new one
/// replaces the last instead of queueing behind it.
#[tokio::test(flavor = "current_thread")]
async fn repeated_overruns_never_hold_a_ready_control_back() {
    let mut session = session().await;
    let mut fanout = fanout(&mut session);
    let mut deliveries = ordered_subscriber(&session, &mut fanout, 1).await;
    session.append(&[step_start(1)], true).await.unwrap();
    let mut seen = Vec::new();
    for _ in 0..6 {
        overrun(&fanout, DisplayEvent::DisplayReset);
        let delivery = tokio::time::timeout(std::time::Duration::from_secs(5), deliveries.recv())
            .await
            .expect("the stream delivers")
            .expect("the stream is open");
        seen.push(kind(&delivery));
        if matches!(delivery, Delivery::Control(_)) {
            assert!(
                seen.iter().filter(|kind| *kind == "gap").count() <= 1,
                "recoveries queued up: {seen:?}"
            );
            return;
        }
    }
    panic!("the ready control never went out: {seen:?}");
}

/// A message that finished between what a subscriber was given and the head it recovers at gets
/// its finish, and is never announced again after it.
#[tokio::test(flavor = "current_thread")]
async fn a_recovery_never_announces_a_finished_message_again() {
    let run = synthetic_run().await;
    let mid = first_mid(&run);
    let mut session = session().await;
    let mut fanout = fanout(&mut session);
    let mut deliveries = ordered_subscriber(&session, &mut fanout, 1).await;
    session.append(&first_step_start(&run), true).await.unwrap();
    publish_ordered(&fanout, of(&mid, announcement(0)));
    publish_ordered(&fanout, of(&mid, text(0)));
    session.append(&first_step_end(&run), true).await.unwrap();
    overrun(&fanout, of("m-filler", text(1)));
    let delivered = kinds(&mut deliveries).await;
    assert!(delivered.contains(&"finish".to_owned()), "{delivered:?}");
    assert!(
        !after_gap(&delivered).contains(&format!("start 0 {mid}")),
        "the finished message was announced again: {delivered:?}"
    );
}

/// An unordered message's last words are still in the run's channel when the run asks to store
/// it: the session flushes the channel first, so the words reach both lanes before the message's
/// finish.
#[tokio::test(flavor = "current_thread")]
async fn a_flush_puts_a_message_s_last_words_before_its_finish() {
    let run = synthetic_run().await;
    let mid = first_mid(&run);
    let mut session = session().await;
    let mut fanout = fanout(&mut session);
    let mut ordered = ordered_subscriber(&session, &mut fanout, 64).await;
    let (sink, mut plain) = mpsc::channel(64);
    fanout.attach(&session, AttachFrom::Live, sink);
    before_reset(&mut plain).await;
    session.append(&first_step_start(&run), true).await.unwrap();
    let (out, events) = mpsc::channel(4);
    drain_display(events, fanout.display());
    // The run's last delta: mirrored on the ordered lane as it is sent, and on its way through
    // the plain lane's channel, which the drain hasn't read yet.
    let sink = OrderedSink(fanout.display().1);
    broca_core::output_events::OrderedDisplaySink::publish(&sink, of(&mid, text(0)));
    out.try_send(broca_core::OutputEvent::Display(of(&mid, text(0))))
        .unwrap();
    // The run asks to store its answer: the session's end of the run flushes first.
    let (mut writer, mut link) = broca_session_loop::shared::ActorWriter::new(&session, None);
    link.flushing_display(out.clone());
    let end = first_step_end(&run);
    let append = async {
        broca_session_loop::Writer::append(&mut writer, &end, true)
            .await
            .unwrap()
    };
    let serve = async {
        let request = link.next().await.unwrap();
        link.serve(&mut session, request).await;
    };
    tokio::join!(append, serve);
    for (lane, deliveries) in [("ordered", &mut ordered), ("plain", &mut plain)] {
        let delivered = kinds(deliveries).await;
        // The stored answer's finish is the last one; the user's input has its own before it.
        let words = delivered.iter().position(|kind| kind == "text 0");
        let finish = delivered.iter().rposition(|kind| kind == "finish");
        assert!(
            matches!((words, finish), (Some(words), Some(finish)) if words < finish),
            "{lane}: {delivered:?}"
        );
    }
}

/// An ordered subscriber attaching while the session's projection is being seeded waits for the
/// seeding: a step that finishes meanwhile reaches it as finished, never announced after its
/// finish.
#[tokio::test(flavor = "current_thread")]
async fn an_attach_during_seeding_gets_no_finished_step_announced() {
    let run = synthetic_run().await;
    let mid = first_mid(&run);
    let mut session = session().await;
    let gate = Arc::new(tokio::sync::Notify::new());
    let backend = *session.backend();
    let mut fanout = StoreFanout::held(
        &mut session,
        Arc::new(move || backend),
        Arc::clone(&gate),
        Default::default(),
    );
    session.append(&first_step_start(&run), true).await.unwrap();
    publish_ordered(&fanout, of(&mid, announcement(0)));
    let (sink, mut deliveries) = mpsc::channel(64);
    fanout.attach_ordered(&session, AttachFrom::Live, sink, true);
    session.append(&first_step_end(&run), true).await.unwrap();
    gate.notify_one();
    let delivered = kinds(&mut deliveries).await;
    let finish = delivered.iter().position(|kind| kind == "finish");
    assert!(finish.is_some(), "{delivered:?}");
    assert!(
        !delivered[finish.unwrap()..].contains(&format!("start 0 {mid}")),
        "a finished step was announced after its finish: {delivered:?}"
    );
}

/// Many messages finishing while a subscriber falls behind leave nothing of theirs in the live
/// state, and the one still streaming keeps every announcement: the recovery announces it whole.
#[tokio::test(flavor = "current_thread")]
async fn finished_messages_leave_the_live_state_and_the_live_one_stays_announced() {
    let run = synthetic_run().await;
    let step_end = run
        .iter()
        .find(|record| matches!(record, Record::StepEnd(_)))
        .unwrap()
        .clone();
    let mut session = session().await;
    let mut fanout = fanout(&mut session);
    let mut deliveries = ordered_subscriber(&session, &mut fanout, 1).await;
    for step in 1..=10 {
        session.append(&[step_start(step)], true).await.unwrap();
        publish_ordered(&fanout, of(&format!("m{step}"), announcement(0)));
        session
            .append(&[end_of(&step_end, "r1", step)], true)
            .await
            .unwrap();
    }
    session.append(&[step_start(11)], true).await.unwrap();
    publish_ordered(&fanout, of("m11", announcement(0)));
    publish_ordered(&fanout, of("m11", announcement(1)));
    assert_eq!(fanout.display.ordered_messages(), 1);
    overrun(&fanout, of("m11", text(1)));
    let delivered = kinds(&mut deliveries).await;
    let recovered = after_gap(&delivered);
    assert!(
        recovered.contains(&"start 0 m11".to_owned())
            && recovered.contains(&"start 1 m11".to_owned()),
        "{delivered:?}"
    );
    assert!(
        !recovered
            .iter()
            .any(|kind| kind.starts_with("start") && !kind.ends_with("m11")),
        "{delivered:?}"
    );
}

/// The plain lane's channel is full when the session asks to flush it: the drain publishes every
/// event before the flush in order, answers the flush, and the flush itself is no frame.
#[tokio::test(flavor = "current_thread")]
async fn a_flush_through_a_full_channel_adds_no_plain_frame() {
    let mut session = session().await;
    let mut fanout = fanout(&mut session);
    let (sink, mut plain) = mpsc::channel(64);
    fanout.attach(&session, AttachFrom::Live, sink);
    before_reset(&mut plain).await;
    let (out, events) = mpsc::channel(2);
    let input = |delta: &str| DisplayEvent::ToolInputDelta {
        mid: Some("m1".into()),
        part: Some(0),
        tool_call_id: broca_protocol::ToolCallId("c1".into()),
        tool_name: Some("echo".into()),
        delta: delta.into(),
    };
    out.try_send(broca_core::OutputEvent::Display(text(0)))
        .unwrap();
    out.try_send(broca_core::OutputEvent::Display(input("{\"a\"")))
        .unwrap();
    assert!(out
        .try_send(broca_core::OutputEvent::Display(text(1)))
        .is_err());
    drain_display(events, fanout.display());
    let (ack, acked) = broca_core::output_events::FlushAck::new();
    out.send(broca_core::OutputEvent::Flush(ack)).await.unwrap();
    acked.await.unwrap();
    let mut frames = Vec::new();
    while let Ok(Some(delivery)) =
        tokio::time::timeout(std::time::Duration::from_millis(300), plain.recv()).await
    {
        if let Delivery::Display(event) = delivery {
            frames.push((*event).clone());
        }
    }
    assert_eq!(frames, [text(0), input("{\"a\"")]);
}

/// A refused answer withdrawn by a reset, then its fallback's answer under the same message, with
/// a recovery in between: each order is announced once after the last reset, the fallback's.
#[tokio::test(flavor = "current_thread")]
async fn a_fallback_after_a_withdrawn_refusal_announces_each_order_once() {
    let run = synthetic_run().await;
    let mid = first_mid(&run);
    let mut session = session().await;
    let mut fanout = fanout(&mut session);
    let mut deliveries = ordered_subscriber(&session, &mut fanout, 1).await;
    session
        .append(&first_step_start(&run), false)
        .await
        .unwrap();
    publish_ordered(&fanout, of(&mid, announcement(0)));
    publish_ordered(&fanout, of(&mid, announcement(1)));
    // The refusal is recorded with a barrier, which publishes the step's start, and the refused
    // answer is withdrawn.
    let attempt = first_step_end(&run)[0].clone();
    session.append(&[attempt], true).await.unwrap();
    fanout.publisher.lock().unwrap().reset_display();
    publish_ordered(&fanout, of(&mid, announcement(0)));
    overrun(&fanout, of("m-filler", text(1)));
    let delivered = kinds(&mut deliveries).await;
    let reset = delivered.iter().rposition(|kind| kind == "reset").unwrap();
    let starts: Vec<_> = delivered[reset..]
        .iter()
        .filter(|kind| *kind == &format!("start 0 {mid}") || *kind == &format!("start 1 {mid}"))
        .collect();
    assert_eq!(starts, [&format!("start 0 {mid}")], "{delivered:?}");
}

/// `end`, as the end of step `step` of run `run`.
fn end_of(end: &Record, run: &str, step: u64) -> Record {
    let Record::StepEnd(end) = end else {
        panic!("not a step end: {end:?}");
    };
    Record::StepEnd(broca_session_store::record::StepEnd {
        run_id: run.into(),
        step_id: step,
        ..end.clone()
    })
}

/// Waits until the fanout's seeding, if any, is over.
async fn seeding_over(fanout: &StoreFanout<&'static MemoryBackend>) {
    broca_test_support::wait_until("the seeding to end", || async {
        if matches!(fanout.publisher.lock().unwrap().live, Live::Seeding { .. }) {
            Err("still seeding".to_owned())
        } else {
            Ok(())
        }
    })
    .await;
}

/// A seeding that fails drops the batches that waited for it, but a message one of them
/// finished is over on the ordered lane all the same: a subscriber attaching afterwards is never
/// given its announcements.
#[tokio::test(flavor = "current_thread")]
async fn a_failed_seed_still_finishes_the_messages_it_dropped() {
    let run = synthetic_run().await;
    let mid = first_mid(&run);
    let mut session = session().await;
    let backend = *session.backend();
    let empty: &'static MemoryBackend = Box::leak(Box::default());
    let failing = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let gate = Arc::new(tokio::sync::Notify::new());
    let readers = {
        let failing = Arc::clone(&failing);
        Arc::new(move || {
            if failing.load(std::sync::atomic::Ordering::SeqCst) {
                empty
            } else {
                backend
            }
        })
    };
    let mut fanout =
        StoreFanout::held(&mut session, readers, Arc::clone(&gate), Default::default());
    session.append(&first_step_start(&run), true).await.unwrap();
    publish_ordered(&fanout, of(&mid, announcement(0)));
    session.append(&first_step_end(&run), true).await.unwrap();
    gate.notify_one();
    seeding_over(&fanout).await;
    failing.store(false, std::sync::atomic::Ordering::SeqCst);
    let mut later = ordered_subscriber_seeing_reset(&session, &mut fanout).await;
    gate.notify_one();
    let delivered = kinds(&mut later).await;
    assert!(
        !delivered.contains(&format!("start 0 {mid}")),
        "a message a dropped batch finished was announced: {delivered:?}"
    );
}

/// A history that is replaced (a revert) takes the ordered lane's live state with it. The state
/// is emptied before any subscriber is detached, so no stream sends one more event of the
/// replaced history ahead of its detach. An existing subscriber is detached, and attaching again
/// is how it recovers: a subscriber attaching afterwards is given none of the replaced history's
/// messages.
#[tokio::test(flavor = "current_thread")]
async fn a_replaced_history_empties_the_ordered_lane() {
    let mut session = session().await;
    let mut fanout = fanout(&mut session);
    let mut first = ordered_subscriber(&session, &mut fanout, 64).await;
    publish_ordered(&fanout, announcement(0));
    fanout
        .publisher
        .lock()
        .unwrap()
        .appended(broca_session_store::session::Appended::Replaced);
    assert_eq!(
        fanout.publisher.lock().unwrap().epochs_at_detach,
        [fanout.display.ordered_epoch()],
        "subscribers were detached before the ordered lane was emptied"
    );
    let delivered = kinds(&mut first).await;
    assert_eq!(
        delivered.last().map(String::as_str),
        Some("Detached"),
        "{delivered:?}"
    );
    let mut later = ordered_subscriber_seeing_reset(&session, &mut fanout).await;
    let delivered = kinds(&mut later).await;
    assert!(
        !delivered.contains(&"start 0".to_owned()),
        "a replaced message was announced: {delivered:?}"
    );
}

fn pause(run: &str) -> Record {
    Record::Pause(broca_session_store::record::Pause {
        run_id: run.into(),
        reason: broca_protocol::PauseReason::AccountLimit,
        ts_ms: Some(1),
        error: None,
        account_limit: None,
        spend_limit: None,
        unsettled: None,
        routing_admission: None,
    })
}

/// A fanout whose seeding waits for `gate`, over `session`.
fn held_fanout(
    session: &mut Session<&'static MemoryBackend>,
    gate: &Arc<tokio::sync::Notify>,
) -> StoreFanout<&'static MemoryBackend> {
    let backend = *session.backend();
    StoreFanout::held(
        session,
        Arc::new(move || backend),
        Arc::clone(gate),
        Default::default(),
    )
}

/// A run's pause, published late (it waited for a seeding), finishes only the messages whose
/// step started before it: the same run, resumed meanwhile, keeps its new step's message
/// announced.
#[tokio::test(flavor = "current_thread")]
async fn a_pause_finishes_only_the_messages_started_before_it() {
    let mut session = session().await;
    let gate = Arc::new(tokio::sync::Notify::new());
    let mut fanout = held_fanout(&mut session, &gate);
    session.append(&[step_start(1)], true).await.unwrap();
    publish_ordered(&fanout, announcement(0));
    session.append(&[pause("r1")], true).await.unwrap();
    // The run resumes before the pause is published.
    session.append(&[step_start(2)], true).await.unwrap();
    publish_ordered(&fanout, of("m2", announcement(0)));
    gate.notify_one();
    seeding_over(&fanout).await;
    let mut later = ordered_subscriber_seeing_reset(&session, &mut fanout).await;
    let delivered = kinds(&mut later).await;
    assert!(
        delivered.contains(&"start 0 m2".to_owned()),
        "the resumed step's message lost its announcement: {delivered:?}"
    );
    assert!(
        !delivered.contains(&"start 0".to_owned()),
        "the paused step's message was announced: {delivered:?}"
    );
}

/// A step resumed after a pause that isn't published yet starts its message again under the
/// same id: the ordered lane withdraws the earlier attempt's announcements, and the message
/// keeps only the new attempt's, each order once.
#[tokio::test(flavor = "current_thread")]
async fn a_resumed_step_replaces_its_earlier_attempt() {
    let mut session = session().await;
    let gate = Arc::new(tokio::sync::Notify::new());
    let mut fanout = held_fanout(&mut session, &gate);
    session.append(&[step_start(1)], true).await.unwrap();
    publish_ordered(&fanout, announcement(0));
    publish_ordered(&fanout, announcement(1));
    session.append(&[pause("r1")], true).await.unwrap();
    session.append(&[step_start(1)], true).await.unwrap();
    publish_ordered(&fanout, announcement(0));
    gate.notify_one();
    seeding_over(&fanout).await;
    let mut later = ordered_subscriber_seeing_reset(&session, &mut fanout).await;
    let delivered = kinds(&mut later).await;
    let starts: Vec<_> = delivered
        .iter()
        .filter(|kind| kind.starts_with("start"))
        .collect();
    assert_eq!(starts, ["start 0"], "{delivered:?}");
}

/// The end of one run, published late (it waited for a seeding), finishes only that run's
/// messages: a later run's message streaming meanwhile stays announced.
#[tokio::test(flavor = "current_thread")]
async fn a_run_s_end_finishes_only_its_own_messages() {
    let run = synthetic_run().await;
    let mut session = session().await;
    let backend = *session.backend();
    let gate = Arc::new(tokio::sync::Notify::new());
    let mut fanout = StoreFanout::held(
        &mut session,
        Arc::new(move || backend),
        Arc::clone(&gate),
        Default::default(),
    );
    // The whole first run, through its end, waits for the seed.
    session.append(&run, true).await.unwrap();
    // A later run's step starts and announces its message.
    session.append(&[step_start(7)], true).await.unwrap();
    publish_ordered(&fanout, of("m7", announcement(0)));
    gate.notify_one();
    seeding_over(&fanout).await;
    let mut later = ordered_subscriber_seeing_reset(&session, &mut fanout).await;
    let delivered = kinds(&mut later).await;
    assert!(
        delivered.contains(&"start 0 m7".to_owned()),
        "the later run's live message lost its announcement: {delivered:?}"
    );
}

/// Shutting a stopped run's display down publishes whatever the run left in its display channel
/// before the reset that withdraws it: no stale word lands after the withdrawal.
#[tokio::test(flavor = "current_thread")]
async fn a_stopped_run_s_words_are_published_before_its_withdrawal() {
    let mut session = session().await;
    let mut fanout = fanout(&mut session);
    let (sink, mut plain) = mpsc::channel(64);
    fanout.attach(&session, AttachFrom::Live, sink);
    before_reset(&mut plain).await;
    let (out, events) = mpsc::channel(4);
    drain_display(events, fanout.display());
    let (_writer, mut link) = broca_session_loop::shared::ActorWriter::new(&session, None);
    link.flushing_display(out.clone());
    // The run's last word, still in the channel the drain hasn't read, when the run is stopped.
    out.try_send(broca_core::OutputEvent::Display(text(0)))
        .unwrap();
    drop(out);
    crate::store_actor::withdraw_stopped_display(Some(&fanout), &link).await;
    let delivered = kinds(&mut plain).await;
    let words = delivered.iter().position(|kind| kind == "text 0");
    let reset = delivered.iter().position(|kind| kind == "reset");
    assert!(
        matches!((words, reset), (Some(words), Some(reset)) if words < reset),
        "{delivered:?}"
    );
}

/// A producer on another thread that keeps the ordered lane full never holds a ready control
/// back: the subscriber takes a bounded number of events per turn, and none after a recovery.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refilling_producer_never_holds_a_ready_control_back() {
    let mut session = session().await;
    let mut fanout = fanout(&mut session);
    let mut deliveries = ordered_subscriber(&session, &mut fanout, 1).await;
    // A large live message, so each recovery's replay takes a while to build.
    for part in 0..1000u64 {
        publish_ordered(&fanout, of("m-big", text(part)));
    }
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let producers: Vec<_> = (0..3)
        .map(|_| {
            let publisher = Arc::clone(&fanout.publisher);
            let stop = Arc::clone(&stop);
            std::thread::spawn(move || {
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    publisher
                        .lock()
                        .unwrap()
                        .publish_ordered(of("m-big", text(0)));
                }
            })
        })
        .collect();
    session.append(&[step_start(1)], true).await.unwrap();
    let control = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while let Some(delivery) = deliveries.recv().await {
            if matches!(delivery, Delivery::Control(_)) {
                return true;
            }
        }
        false
    })
    .await;
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    for producer in producers {
        producer.join().unwrap();
    }
    assert_eq!(control, Ok(true), "the ready control was held back");
}
