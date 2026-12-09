//! The store subscription's parts on their own: the barrier on the live stream and the hook
//! that ends streams when read access is taken away.

use std::sync::Arc;

use broca_protocol::caller::ControlUnit;
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::session::Session;
use tokio::sync::mpsc;

use super::*;

async fn session() -> Session<&'static MemoryBackend> {
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    Session::create(
        backend,
        SessionAddr("0123456789abcdef".into()),
        SessionTriple {
            project_root: "/project".into(),
            harness: "store-fanout".into(),
            session: "s1".into(),
        },
        &DeploymentKey::new(1, &[7; 32]),
        false,
    )
    .await
    .unwrap()
}

fn fanout(session: &mut Session<&'static MemoryBackend>) -> StoreFanout<&'static MemoryBackend> {
    let backend = *session.backend();
    StoreFanout::new(session, Arc::new(move || backend), Default::default())
}

/// A unit as the live projection publishes it, at `seq`.
fn unit(seq: u64) -> LiveItem {
    LiveItem::Unit(Arc::new((
        Cursor::new(seq, 0),
        ControlUnit::StepStarted {
            step_id: broca_protocol::StepId(seq),
        },
        None,
    )))
}

fn publish(fanout: &StoreFanout<&'static MemoryBackend>, item: LiveItem) {
    fanout.publisher.lock().unwrap().ring.send(item);
}

/// The control deliveries `deliveries` holds until it ends or stays quiet, display left out.
async fn controls(deliveries: &mut mpsc::Receiver<Delivery>) -> Vec<Delivery> {
    let mut out = Vec::new();
    while let Ok(Some(delivery)) =
        tokio::time::timeout(std::time::Duration::from_millis(500), deliveries.recv()).await
    {
        if !matches!(delivery, Delivery::Display(_)) {
            out.push(delivery);
        }
    }
    out
}

fn seqs(deliveries: &[Delivery]) -> Vec<u64> {
    deliveries
        .iter()
        .filter_map(|delivery| match delivery {
            Delivery::Control(event) => Some(event.0.wal_seq),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn mid_run_apply_announces_the_stamp_before_releasing_step_cursors() {
    let mut session = session().await;
    let fanout = fanout(&mut session);
    broca_test_support::wait_until("the subscription projector is seeded", || {
        let seeded = fanout.head().is_some();
        async move { seeded.then_some(()).ok_or_else(|| "not seeded".into()) }
    })
    .await;
    let hold = fanout.hold_step_frames("run".into(), 2).unwrap();
    let mut receiver = {
        let mut publisher = fanout.publisher.lock().unwrap();
        let Live::Seeded(projection) = &mut publisher.live else {
            panic!("expected a seeded projector")
        };
        let LiveItem::Unit(first) = unit(8) else {
            unreachable!()
        };
        let LiveItem::Unit(second) = unit(9) else {
            unreachable!()
        };
        let ticket = projection.next_hold.take().unwrap().ticket;
        projection.held_step = Some(HeldStep {
            ticket,
            last_published: Some(Cursor::new(7, 0)),
            units: vec![first, second],
        });
        publisher.ring.subscribe()
    };
    hold.release(Some(None));
    let LiveItem::Lifecycle(event) = receiver.try_recv().unwrap() else {
        panic!("step cursor preceded the stamp")
    };
    assert_eq!(
        serde_json::to_value(event.as_ref()).unwrap(),
        serde_json::json!({"type":"rich_ui_changed","rich_ui":null})
    );
    for seq in [8, 9] {
        let LiveItem::Unit(event) = receiver.try_recv().unwrap() else {
            panic!("the step cursor was not released")
        };
        assert_eq!(event.0, Cursor::new(seq, 0));
    }
}

async fn before_step_two() -> (Vec<Record>, Record) {
    let mut source = session().await;
    let shape = broca_session_store::synthetic::Shape {
        runs: 1,
        ..broca_session_store::synthetic::Shape::production(12)
    };
    broca_session_store::synthetic::write(&mut source, &shape)
        .await
        .unwrap();
    let records: Vec<_> = source
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .map(|(_, record)| record)
        .collect();
    let at = records
        .iter()
        .position(|record| matches!(record, Record::StepStart(start) if start.step_id == 2))
        .unwrap();
    (records[..at].to_vec(), records[at].clone())
}

mod hold_failure;
mod refresh_commit;

#[tokio::test]
async fn a_fork_or_program_with_a_pending_refresh_does_not_hold_frames() {
    use broca_session_store::fold::operations::{PendingChange, Plan};
    let (before, _) = before_step_two().await;
    let mut target = session().await;
    target.append(&before, true).await.unwrap();
    for kind in ["fork", "code_mode"] {
        let mut operations = target.operations.clone();
        let start = operations.run.as_mut().unwrap().start.as_mut().unwrap();
        start.origin = Some(serde_json::json!({"kind":kind}));
        start.run_choices = Some(serde_json::json!({"config":{"mid_run_apply":true}}));
        operations.plan = Some(Plan {
            pending: Some(PendingChange {
                generation: 1,
                policy: broca_core::plan_notes::NOTES_UNTIL_REBUILD.into(),
                ..Default::default()
            }),
            ..Default::default()
        });
        assert!(
            !broca_session_loop::run::tests_mid_run_refresh(&operations, 2),
            "{kind} held its next step's frames"
        );
    }
}

#[tokio::test]
async fn attaching_during_seeding_gets_the_stamp_before_the_queued_step() {
    let (before, step) = before_step_two().await;
    let mut target = session().await;
    target.append(&before, true).await.unwrap();
    let readers = *target.backend();
    let gate = Arc::new(tokio::sync::Notify::new());
    let mut fanout = StoreFanout::held(
        &mut target,
        Arc::new(move || readers),
        Arc::clone(&gate),
        Default::default(),
    );
    // Let the attach take its barrier while the seed is still blocked.
    let (sink, mut subscriber) = mpsc::channel(64);
    fanout.attach(&target, AttachFrom::Live, sink);
    let Record::StepStart(start) = &step else {
        unreachable!()
    };
    let hold = fanout
        .hold_step_frames(start.run_id.clone(), start.step_id)
        .unwrap();
    target.append(&[step], true).await.unwrap();
    hold.release(Some(None));
    gate.notify_one();
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        let mut announced = false;
        while let Some(delivery) = subscriber.recv().await {
            match delivery {
                Delivery::Live(event) if serde_json::to_value(event.as_ref()).unwrap()["type"] == "rich_ui_changed" => announced = true,
                Delivery::Control(event) if matches!(event.1, ControlUnit::StepStarted { step_id } if step_id.0 == 2) => {
                    assert!(announced, "the queued StepStart overtook the stamp change");
                    return;
                }
                _ => {}
            }
        }
        panic!("the seeded subscriber ended before step two");
    }).await.expect("the seeded subscriber reaches the queued step");
}

#[tokio::test]
async fn abandoned_step_preparations_release_the_seeded_subscribers_frames() {
    let (before, step) = before_step_two().await;
    let Record::StepStart(start) = &step else {
        unreachable!()
    };
    for failure in [
        "compaction unavailable",
        "overflow ride unanswered",
        "context ceiling",
        "signed floor read failed",
        "injected error",
    ] {
        let mut target = session().await;
        target.append(&before, true).await.unwrap();
        let fanout = fanout(&mut target);
        broca_test_support::wait_until("the subscription projector is seeded", || {
            let seeded = fanout.head().is_some();
            async move { seeded.then_some(()).ok_or_else(|| "not seeded".into()) }
        })
        .await;
        let mut ring = fanout.publisher.lock().unwrap().ring.subscribe();
        let early_return = async {
            let _hold = fanout
                .hold_step_frames(start.run_id.clone(), start.step_id)
                .unwrap();
            target
                .append(std::slice::from_ref(&step), true)
                .await
                .unwrap();
            assert!(matches!(
                ring.try_recv(),
                Err(broadcast::error::TryRecvError::Empty)
            ));
            if failure == "injected error" {
                Err(failure)?;
            }
            Err::<(), _>(failure)
        };
        assert_eq!(early_return.await, Err(failure));
        let LiveItem::Unit(event) = ring
            .try_recv()
            .expect("ending preparation released StepStart")
        else {
            panic!("the abandoned step announced a new stamp")
        };
        assert!(matches!(event.1, ControlUnit::StepStarted { step_id } if step_id.0 == 2));
    }
}

/// A unit published live after a subscriber attached, but recorded at or before its barrier,
/// came with its catch-up: it isn't delivered again. One recorded after the barrier is.
#[tokio::test]
async fn a_live_unit_at_or_before_the_barrier_is_not_delivered_again() {
    let mut session = session().await;
    let mut fanout = fanout(&mut session);
    let head = session.next_seq() - 1;
    let (sink, mut deliveries) = mpsc::channel(64);
    fanout.attach(&session, AttachFrom::Live, sink);
    publish(&fanout, unit(head));
    publish(&fanout, unit(head + 1));
    assert_eq!(seqs(&controls(&mut deliveries).await), [head + 1]);
}

/// The read-access hook ends every stream where it is called: the units published before it
/// are delivered, then the refusal, and nothing published after it.
#[tokio::test]
async fn ending_read_access_ends_the_stream_with_the_refusal_and_nothing_after() {
    let mut session = session().await;
    let mut fanout = fanout(&mut session);
    let head = session.next_seq() - 1;
    let (sink, mut deliveries) = mpsc::channel(64);
    fanout.attach(&session, AttachFrom::Live, sink);
    let refusal = broca_core::ScopeRefusal::OwnerMismatch(Box::new(
        broca_core::OwnerMismatch::FirstPrincipal {
            first: broca_protocol::BindPrincipal::Direct,
            presented_principal: Some(broca_protocol::BindPrincipal::Unverified),
        },
    ));
    publish(&fanout, unit(head + 1));
    fanout.end_read_access(refusal.clone());
    publish(&fanout, unit(head + 2));
    let delivered = controls(&mut deliveries).await;
    assert_eq!(seqs(&delivered), [head + 1]);
    assert!(
        matches!(delivered.last(), Some(Delivery::AccessEnded(ended)) if **ended == refusal),
        "{delivered:?}"
    );
    assert!(deliveries.recv().await.is_none(), "the stream ended");
}

#[tokio::test]
async fn queued_access_changes_precede_ready_display_deltas() {
    let mut session = session().await;
    let mut fanout = fanout(&mut session);
    let (sink, mut deliveries) = mpsc::channel(8);
    fanout.attach(&session, AttachFrom::Live, sink);
    broca_test_support::wait_for(
        "fanout attached",
        async {
            let Some(Delivery::Display(event)) = deliveries.recv().await else {
                panic!("expected the attach display reset");
            };
            assert!(matches!(
                *event,
                broca_protocol::display::DisplayEvent::DisplayReset
            ));
        },
        || "waiting for display reset".into(),
    )
    .await;

    // Queue all three before letting this task yield to the forwarder.
    fanout
        .display()
        .0
        .send(Arc::new(
            broca_protocol::display::DisplayEvent::DisplayGap { dropped: 1 },
        ))
        .unwrap();
    fanout.recheck_read_access();
    fanout.end_read_access(broca_core::ScopeRefusal::SenderNotOwner);
    broca_test_support::wait_for(
        "fanout ends before displaying another delta",
        async {
            assert!(matches!(
                deliveries.recv().await,
                Some(Delivery::AdmissionChanged)
            ));
            assert!(matches!(
                deliveries.recv().await,
                Some(Delivery::AccessEnded(_))
            ));
            assert!(deliveries.recv().await.is_none());
        },
        || "waiting for access change and close".into(),
    )
    .await;
}

async fn before_reset(deliveries: &mut mpsc::Receiver<Delivery>) -> Vec<Arc<ControlEvent>> {
    let mut controls = Vec::new();
    loop {
        let delivery = broca_test_support::wait_until("live attach snapshot", || {
            std::future::ready(deliveries.try_recv().map_err(|error| format!("{error:?}")))
        })
        .await;
        match delivery {
            Delivery::Control(event) => controls.push(event),
            Delivery::Display(event)
                if matches!(*event, broca_protocol::DisplayEvent::DisplayReset) =>
            {
                return controls
            }
            other => panic!("unexpected attach delivery: {other:?}"),
        }
    }
}

fn step_start(step: u64) -> Record {
    Record::StepStart(broca_session_store::record::StepStart {
        run_id: "r1".into(),
        step_id: step,
        mid: Some(format!("m{step}")),
        started_at_ms: None,
        account_ref: None,
    })
}

#[tokio::test]
async fn catch_up_reads_a_long_open_log_once_after_sealed_history() {
    let mut session = session().await;
    let steps = 40 * CATCH_UP_CHUNK;
    let split = 4 * CATCH_UP_CHUNK;
    let sealed: Vec<_> = (1..=split).map(step_start).collect();
    let first = session.append(&sealed, true).await.unwrap();
    session.seal(None, 0).await.unwrap();
    // One record per append, as a session's writer appends them: a read of part of the open log
    // reads whole batches, so the smallest part it reads is one batch.
    let open_first = session.next_seq();
    for step in split + 1..=steps {
        session.append(&[step_start(step)], true).await.unwrap();
    }
    let head = session.next_seq() - 1;
    let open_len = session.position().len as usize;
    let backend = session.backend().snapshot();
    let before = backend.log_bytes_read();
    let runtime = tokio::runtime::Handle::current();
    let reader = session.stored_records(&backend);
    let identity = CursorIdentity::of(&session);
    let (tx, mut rx) = mpsc::channel(1);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            catch_up(
                &runtime,
                &reader,
                first,
                head,
                AttachFrom::Cursor(FromCursor::Start),
                &identity,
                Default::default(),
                &tx,
            );
        });
        let actual = futures::executor::block_on(async {
            let mut actual = Vec::new();
            loop {
                match rx.recv().await.unwrap() {
                    CatchUp::Units(units) => {
                        actual.extend(units.into_iter().map(|unit| unit.0.wal_seq))
                    }
                    CatchUp::Done => break,
                    CatchUp::CursorExpired => panic!("a start attach has no cursor to expire"),
                    CatchUp::Failed(why) => panic!("catch-up failed: {why}"),
                }
            }
            actual
        });
        let expected: Vec<_> = (first..first + split).chain(open_first..=head).collect();
        assert_eq!(actual, expected);
    });
    // The open log is read whole once, to learn where its records lie, and then each chunk reads
    // only the bytes holding it: not the whole log once per chunk.
    let read = backend.log_bytes_read() - before;
    assert!(
        read <= 2 * open_len + open_len / 4,
        "the catch-up read {read} log bytes of an open log of {open_len}"
    );
}

#[tokio::test]
async fn live_attaches_between_steps_and_after_a_boundary_keep_no_previous_controls() {
    let mut session = session().await;
    let mut fanout = fanout(&mut session);
    session.append(&[step_start(1)], true).await.unwrap();
    let (sink, mut deliveries) = mpsc::channel(64);
    fanout.attach(&session, AttachFrom::Live, sink);
    let first = before_reset(&mut deliveries).await;
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].0.wal_seq, session.next_seq() - 1);
    assert_eq!(
        first[0].1,
        ControlUnit::StepStarted {
            step_id: broca_protocol::StepId(1)
        }
    );

    session
        .append(
            &[Record::BatchEnd(broca_session_store::record::BatchEnd {
                run_id: "r1".into(),
                batch_id: "b1".into(),
            })],
            true,
        )
        .await
        .unwrap();
    let (sink, mut deliveries) = mpsc::channel(64);
    fanout.attach(&session, AttachFrom::Live, sink);
    assert!(before_reset(&mut deliveries).await.is_empty());

    session.append(&[step_start(2)], true).await.unwrap();
    let (sink, mut deliveries) = mpsc::channel(64);
    fanout.attach(&session, AttachFrom::Live, sink);
    let next = before_reset(&mut deliveries).await;
    assert_eq!(next.len(), 1);
    assert_eq!(next[0].0.wal_seq, session.next_seq() - 1);
    assert_eq!(
        next[0].1,
        ControlUnit::StepStarted {
            step_id: broca_protocol::StepId(2)
        }
    );
    assert_ne!(next[0].0, first[0].0);
}

#[tokio::test]
async fn queued_live_attaches_fail_when_seeding_fails_or_the_session_closes() {
    for close in [false, true] {
        let mut session = session().await;
        let backend = *session.backend();
        let gate = Arc::new(tokio::sync::Notify::new());
        let mut fanout = StoreFanout::held(
            &mut session,
            Arc::new(move || backend),
            Arc::clone(&gate),
            Default::default(),
        );
        let (sink, mut deliveries) = mpsc::channel(64);
        fanout.attach(&session, AttachFrom::Live, sink);
        if close {
            drop(fanout);
        } else {
            fanout.publisher.lock().unwrap().seeded(1, None);
        }
        let delivered = controls(&mut deliveries).await;
        assert!(
            matches!(delivered.as_slice(), [Delivery::Error(error)] if error == SEED_FAILED),
            "{delivered:?}"
        );
        assert!(deliveries.recv().await.is_none());
        gate.notify_one();
    }
}
