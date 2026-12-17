use super::*;

#[tokio::test]
async fn held_calls_warm_the_recorded_request_until_the_policy_cap() {
    use broca_core::keep_warm::{STOP_BUDGET, STOP_COUNT_CAP};

    for (policy, limit, stop) in [
        (json!("auto"), 2, STOP_BUDGET),
        (json!("tool_waits"), 2, STOP_BUDGET),
        (json!("always"), 24, STOP_COUNT_CAP),
        (
            json!({"hours": {"from": "00:01", "to": "23:59", "tz": "UTC"}}),
            24,
            STOP_COUNT_CAP,
        ),
        (json!("off"), 0, "keep_warm_off"),
    ] {
        let cipher = Cipher::None;
        let side = super::super::super::side(cipher).await;
        // Start at 00:30 UTC so all 24 hourly warm deadlines fall inside the window.
        let now = 1_893_457_800_000;
        let mut history = converted_at("open-tool-wait", now);
        for record in &mut history.records {
            match record {
                Record::RunStart(start) => start.keep_warm = Some(policy.clone()),
                Record::ToolOutcome(outcome) => {
                    // The preceding batch has a recorded answer. An unknown outcome would
                    // keep the run from parking on the newly held call.
                    outcome.outcome = broca_session_store::record::CallOutcome::Completed;
                }
                _ => {}
            }
        }
        let Some(Record::BatchStart(batch)) = history.records.last() else {
            panic!("the recorded request opened a tool batch");
        };
        let batch_id = batch.batch_id.clone();
        let tool_call_id = batch.planned[0].clone();
        history.records.push(Record::ToolIntent(
            broca_session_store::record::ToolIntent {
                run_id: "r1".into(),
                batch_id: batch_id.clone(),
                tool_call_id: tool_call_id.clone(),
                tool_name: Some("read".into()),
                module_id: Some("test-tools".into()),
                args_digest: broca_session_store::codec::Digest(
                    broca_core::render::request_digest(b"{}"),
                ),
                args: None,
                call_key: Some("synthetic-held-call".into()),
                approval_digest: None,
                dispatched_at_ms: Some(now),
                schema_pin: None,
                hooks: None,
                key_derived: None,
                tool_route: None,
                wake_at_ms: None,
            },
        ));
        history
            .records
            .push(Record::ToolHeld(broca_session_store::record::ToolHeld {
                batch_id,
                tool_call_id,
                call_key: "synthetic-held-call".into(),
                module: "test-tools".into(),
                reason: "pending".into(),
                detail_digest: None,
                held_at_ms: now,
                sequential: false,
            }));
        let expected = history.recorded_sha256.clone().unwrap();
        let clock = Arc::new(AtomicU64::new(now));
        let executor = Arc::new(Warming {
            clock: Some(clock.clone()),
            ..Default::default()
        });
        let mut actor = head(&side, cipher, executor.clone(), history, clock.clone()).await;
        assert!(actor.park_held().await);
        assert_eq!(
            actor.paused().unwrap().1,
            broca_protocol::PauseReason::ToolHeld
        );
        let registry = side.registry.handle();
        actor.arm_idle_warm().await;

        for _ in 0..limit {
            let due = registry
                .idle_warm_due_ms(&bind())
                .expect("a held call should arm its next warm before the policy cap");
            // Deliver the timer command at its due time with no passage of wall time.
            clock.store(due, Ordering::SeqCst);
            assert!(matches!(
                warm(&mut actor).await,
                crate::actor::WarmOutcome::Warmed(_)
            ));
        }
        assert_eq!(actor.idle_warm_due().await.unwrap_err(), stop);
        assert!(!registry.has_idle_warm(&bind()));
        assert!(
            matches!(warm(&mut actor).await, crate::actor::WarmOutcome::Error(reason) if reason == stop)
        );
        let digests: Vec<_> = executor
            .sent
            .lock()
            .unwrap()
            .iter()
            .map(|body| broca_core::render::request_digest_hex(body))
            .collect();
        assert_eq!(digests, vec![expected; limit]);
        assert_eq!(
            actor.paused().unwrap().1,
            broca_protocol::PauseReason::ToolHeld
        );
        side.registry.stop_and_seal().await;
    }
}
