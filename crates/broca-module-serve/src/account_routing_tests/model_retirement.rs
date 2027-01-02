use super::*;

#[tokio::test]
async fn mid_run_model_retirement_replays_the_live_body_after_acknowledgment() {
    let routing = FakeRouting::answering(Ok(Ok(b"{\"result\":{}}".to_vec())));
    let history = next_session_id();
    let admission = "fixture-run:0123456789abcdef";
    let reporter = RunReporter::start(
        Arc::new(client(&routing)),
        admission.into(),
        "fixture-run".into(),
        None,
        Arc::new(AtomicU64::new(100)),
        history.clone(),
    );
    let observed = attempt(
        Some(200),
        AttemptAccountObservation {
            ratelimit_headers: headers(&[("x-ratelimit-remaining", "12")]),
            ..Default::default()
        },
    );
    broca_core::AccountReporter::attempt_recorded(reporter.as_ref(), 5, &observed);
    let finished = reporter.finish_placement(6);
    assert!(finished.await.unwrap());
    drop(reporter);
    let recovered = client(&routing);
    let body = model_placement_finished_body(&format!("{history}:6"), admission, "fixture-run");
    assert!(recovered.observe_model_placement_finished(body).await);
    let calls = routing.request_bytes.lock().unwrap();
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[1], calls[2]);
    let body = &routing.observed()[1];
    assert_eq!(body["kind"], "run_finished");
    assert!(body.get("headers").is_none());
}

#[tokio::test]
async fn mid_run_model_retirement_rejects_an_unacknowledged_finish() {
    let routing = FakeRouting::refusing("routing_not_ready", json!({"retry_after_ms": 1000}));
    assert!(
        !client(&routing)
            .observe_model_placement_finished(model_placement_finished_body(
                "fixture-history:9",
                "fixture-placement",
                "fixture-run"
            ),)
            .await
    );
    assert_eq!(routing.observed().len(), 1);
}
