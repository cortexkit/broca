use super::*;

async fn with_ride(ride: Ride, run: impl std::future::Future<Output = Outcome>) -> Outcome {
    LAYOUT
        .scope(
            Some(broca_core::compaction_v2::conditions::RECORDED_PLAN_VERSION),
            COMPACTION.scope(
                Some(Arc::new(CompactionScript {
                    context_limit: 100_000,
                    rides: vec![ride],
                })),
                Box::pin(run),
            ),
        )
        .await
}

fn ride_request(run: &Outcome) -> Value {
    let mut rides = run
        .calls
        .iter()
        .filter_map(|call| call.strip_prefix("compaction.ride "));
    let params = rides.next().expect("the request rode");
    assert!(rides.next().is_none(), "expected exactly one ride");
    serde_json::from_str(params).expect("the ride parameters are JSON")
}

#[tokio::test(start_paused = true)]
async fn a_length_refusal_with_a_silent_ride_ends_without_resending() {
    let mut refusal = too_long(123_456, 120_000);
    if let NormalizedEvent::Control(ProviderControl::Error { retries_used, .. }) = &mut refusal {
        *retries_used = 2;
    }
    let scenario = compacted_scenario(vec![vec![refusal], text_step("a1", "must not send")]);
    let run = with_ride(Ride::Silent, new_loop(&scenario)).await;
    let ride = ride_request(&run);
    assert_eq!(ride["causes"], json!(["over_limit"]));
    assert_eq!(ride["request_tokens"], 123_456);
    assert_eq!(run.requests.len(), 1, "model dispatches after ride silence");

    let end = &run.records.last().expect("the run ended")["RunEnd"];
    assert_eq!(end["reason"], "error");
    assert_eq!(end["retries_used"], 2);
    assert_eq!(
        end["error"],
        json!({
            "class": "context_overflow",
            "message": "prompt is too long: 123456 tokens > 120000 maximum",
            "provider_code": "context_overflow",
            "status": 400,
        }),
    );
}

#[tokio::test(start_paused = true)]
async fn a_length_refusal_with_a_smaller_view_resends_once() {
    let scenario = compacted_scenario(vec![
        text_step("a1", "earlier answer"),
        vec![too_long(123_456, 120_000)],
        text_step("a2", "done"),
    ]);
    let run = with_ride(
        Ride::Cut(2),
        drive_runs(
            scenario,
            &[
                ("r1", vec![user("earlier turn")]),
                ("r2", vec![user("new turn")]),
            ],
            |_, _| {},
        ),
    )
    .await;
    assert_eq!(ride_request(&run)["causes"], json!(["over_limit"]));
    // The setup run sent once. The run under test sent, then retried with less history.
    let [_, refused, retried] = run.requests.as_slice() else {
        panic!(
            "expected two dispatches after the setup run, got {} total",
            run.requests.len()
        );
    };
    assert!(retried.prompt.len() < refused.prompt.len());
    assert!(run
        .records
        .iter()
        .any(|record| record["ViewApplied"]["version"] == 1));
    assert_eq!(run.records.last().unwrap()["RunEnd"]["reason"], "completed");
}

#[tokio::test(start_paused = true)]
async fn a_silent_cache_rewrite_ride_still_sends() {
    let scenario = compacted_scenario(vec![
        text_step("a1", "earlier answer"),
        text_step("a2", "done"),
    ]);
    let run = with_ride(
        Ride::Silent,
        drive_runs(
            scenario,
            &[
                ("r1", vec![user("earlier turn")]),
                ("r2@m2", vec![user("new turn")]),
            ],
            |_, _| {},
        ),
    )
    .await;
    assert_eq!(ride_request(&run)["causes"], json!(["model_change"]));
    assert_eq!(run.requests.len(), 2, "one dispatch per run");
    assert_eq!(run.records.last().unwrap()["RunEnd"]["reason"], "completed");
}
