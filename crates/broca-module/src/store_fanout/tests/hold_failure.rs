use super::*;

#[tokio::test]
async fn a_declaring_step_cannot_silently_run_without_an_actor_hold() {
    use broca_session_loop::Writer;
    let (mut before, _) = before_step_two().await;
    let start = before
        .iter_mut()
        .find_map(|record| match record {
            Record::RunStart(start) => Some(start),
            _ => None,
        })
        .unwrap();
    start.run_choices = Some(serde_json::json!({"config":{"mid_run_apply":true}}));
    let run_id = start.run_id.clone();
    let mut target = session().await;
    target.append(&before, true).await.unwrap();
    assert!(
        target.hold_step_frames(&run_id, 2, None).await.is_err(),
        "a plain store writer cannot reserve live subscription frames"
    );
}

#[tokio::test]
async fn an_existing_step_frame_reservation_is_an_error_not_an_absent_hold() {
    let mut target = session().await;
    let fanout = fanout(&mut target);
    let _first = fanout.hold_step_frames("run".into(), 2).unwrap();
    assert!(fanout.hold_step_frames("run".into(), 2).is_err());
}

#[tokio::test]
async fn a_poisoned_step_frame_publisher_returns_an_explicit_error() {
    let mut target = session().await;
    let fanout = fanout(&mut target);
    wait_for_projection(&fanout).await;
    let publisher = &fanout.publisher;
    assert!(std::panic::catch_unwind(|| {
        let _publisher = publisher.lock().unwrap();
        panic!("poison the test publisher lock");
    })
    .is_err());
    let result = fanout.hold_step_frames("run".into(), 2);
    fanout.publisher.clear_poison();
    assert!(result.is_err());
}

async fn wait_for_projection(fanout: &StoreFanout<&'static MemoryBackend>) {
    broca_test_support::wait_until("the subscription projector is seeded", || {
        let seeded = fanout.head().is_some();
        async move { seeded.then_some(()).ok_or_else(|| "not seeded".into()) }
    })
    .await;
}
