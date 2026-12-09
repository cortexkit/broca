use super::*;
use broca_session_loop::shared::{ActorWriter, Request};
use broca_session_loop::writer::{RidingRefresh, StepFrameHold};
use broca_session_store::record::{RefreshApplied, SessionRefresh};

mod replay_batch;

#[tokio::test]
async fn committed_stamp_precedes_step_frames_even_if_the_reply_has_no_reader() {
    check_commit(true).await;
}

#[tokio::test]
async fn a_failed_refresh_write_releases_under_the_previous_stamp() {
    check_commit(false).await;
}

#[tokio::test]
async fn a_resumed_step_announces_its_recovered_stamp_once_before_its_frames() {
    let (before, step) = before_step_two().await;
    let Record::StepStart(start) = &step else {
        unreachable!()
    };
    let mut target = session().await;
    target.append(&before, true).await.unwrap();
    target
        .append(
            &[
                Record::SessionRefresh(pending_refresh()),
                step.clone(),
                Record::RefreshApplied(applied_refresh()),
            ],
            true,
        )
        .await
        .unwrap();
    let backend = *target.backend();
    let addr = target.address().clone();
    drop(target);
    let mut resumed = Session::load(
        backend,
        addr,
        &SessionTriple {
            project_root: "/project".into(),
            harness: "store-fanout".into(),
            session: "s1".into(),
        },
        &DeploymentKey::new(1, &[7; 32]),
    )
    .await
    .unwrap();
    assert_eq!(
        resumed.operations.plan.as_ref().unwrap().applied_generation,
        1
    );
    let fanout = fanout(&mut resumed);
    wait_for_projection(&fanout).await;
    let mut receiver = fanout.publisher.lock().unwrap().ring.subscribe();
    let held = fanout
        .hold_step_frames(start.run_id.clone(), 2)
        .unwrap()
        .with_durable_stamp(Some(None));
    resumed.append(&[step], true).await.unwrap();
    assert!(matches!(
        receiver.try_recv(),
        Err(broadcast::error::TryRecvError::Empty)
    ));
    drop(held);
    assert_stamp(&mut receiver);
    assert_step(&mut receiver);
}

fn pending_refresh() -> SessionRefresh {
    SessionRefresh {
        generation: 1,
        policy: broca_core::plan_notes::NOTES_UNTIL_REBUILD.into(),
        run_in_progress: true,
        applies_from_next_run: false,
        setup: Vec::new(),
        manifest: None,
        selection: None,
        refetch: Vec::new(),
        system_note: None,
        accepted_at_ms: None,
    }
}

fn applied_refresh() -> RefreshApplied {
    RefreshApplied {
        generation: 1,
        applied_by: "fold".into(),
        manifest_digest: "next".into(),
        composition_digest: None,
        absent_items: Vec::new(),
        reason: None,
        at_step: Some(2),
    }
}

async fn wait_for_projection(fanout: &StoreFanout<&'static MemoryBackend>) {
    broca_test_support::wait_until("the subscription projector is seeded", || {
        let seeded = fanout.head().is_some();
        async move { seeded.then_some(()).ok_or_else(|| "not seeded".into()) }
    })
    .await;
}

fn assert_stamp(receiver: &mut broadcast::Receiver<LiveItem>) {
    let LiveItem::Lifecycle(event) = receiver.try_recv().unwrap() else {
        panic!("the step cursor preceded the committed stamp")
    };
    assert_eq!(
        serde_json::to_value(event.as_ref()).unwrap(),
        serde_json::json!({"type":"rich_ui_changed","rich_ui":null})
    );
}

fn assert_step(receiver: &mut broadcast::Receiver<LiveItem>) {
    let LiveItem::Unit(event) = receiver.try_recv().unwrap() else {
        panic!("the step's frames were not released under its durable stamp")
    };
    assert!(matches!(event.1, ControlUnit::StepStarted { step_id } if step_id.0 == 2));
    assert!(matches!(
        receiver.try_recv(),
        Err(broadcast::error::TryRecvError::Empty)
    ));
}

async fn check_commit(succeeds: bool) {
    let (before, step) = before_step_two().await;
    let Record::StepStart(start) = &step else {
        unreachable!()
    };
    let mut target = session().await;
    target.append(&before, true).await.unwrap();
    target
        .append(&[Record::SessionRefresh(pending_refresh())], true)
        .await
        .unwrap();
    let fanout = fanout(&mut target);
    wait_for_projection(&fanout).await;
    let mut receiver = fanout.publisher.lock().unwrap().ring.subscribe();
    let hold = fanout.hold_step_frames(start.run_id.clone(), 2).unwrap();
    target
        .append(std::slice::from_ref(&step), true)
        .await
        .unwrap();
    assert!(matches!(
        receiver.try_recv(),
        Err(broadcast::error::TryRecvError::Empty)
    ));
    let (_writer, mut link) = ActorWriter::new(&target, None);
    let (reply, run_task) = tokio::sync::oneshot::channel();
    let release = StepFrameHold::new(move |changed| {
        // The journal append has settled, but the actor has not sent its reply yet.
        drop(run_task);
        hold.release(changed);
    });
    if !succeeds {
        target.backend().crash_after(Some(0));
    }
    link.serve(
        &mut target,
        Request::CommitRidingRefresh {
            refresh: RidingRefresh {
                run_id: start.run_id.clone(),
                applied: applied_refresh(),
                stamp_change: Some(None),
            },
            hold: release,
            reply,
        },
    )
    .await;
    assert_eq!(
        target.operations.plan.as_ref().unwrap().applied_generation,
        u64::from(succeeds)
    );
    if succeeds {
        assert_stamp(&mut receiver);
    }
    assert_step(&mut receiver);
}
