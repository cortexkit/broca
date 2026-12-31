//! A restart while a run's step waits for a network with nothing sent: the restart doesn't wait
//! for the network, and the run goes on afterwards however often that happens.

use super::*;

/// The record of an attempt that found no connection.
pub(super) fn unconnected_attempt(request_sha256: &str) -> broca_protocol::ModelAttempt {
    serde_json::from_value(serde_json::json!({
        "attempt": 0, "request_body_len": 512, "request_body_sha256": request_sha256,
        "response_body_len": 0,
        "response_body_sha256": broca_core::render::request_digest_hex(b""),
        "outcome": "connect_failed", "ts_ms": 1_100,
    }))
    .unwrap()
}

fn offline() -> Cutting {
    Cutting::new(1, Vec::new(), Vec::new()).on_seal(OnSeal::WaitsForNetwork)
}

impl Rig {
    /// A restart's accepting drain, which ends once no run is in flight. Its deadline is far.
    async fn drain(&self) {
        self.registry.begin_accepting_drain(u64::MAX);
        broca_test_support::wait_until("the drain finishes without the network", || async {
            match self.registry.slot_counts().runs_in_flight {
                0 => Ok(()),
                runs => Err(format!("{runs} runs in flight")),
            }
        })
        .await;
    }
}

#[tokio::test]
async fn a_restart_does_not_wait_for_the_network_and_the_run_waits_on_after_it() {
    let mut rig = Rig::new(offline()).await;
    rig.send_and_hang(request("hello")).await;
    let sent = rig.provider.sent();
    // Four restarts in one outage. A step cut that often while its request was out would end.
    for restart in 0..4 {
        if restart % 2 == 0 {
            rig.drain().await;
        } else {
            // The drain of an older daemon, which stops admission at once.
            rig.registry.begin_stop();
            broca_test_support::wait_until("the run pauses at once", || async {
                match rig.registry.slot_counts().runs_in_flight {
                    0 => Ok(()),
                    runs => Err(format!("{runs} runs in flight")),
                }
            })
            .await;
        }
        {
            let view = rig.view().await;
            let run = view.operations.run.as_ref().unwrap();
            assert_eq!(run.finished, None, "{run:?}");
            assert_eq!(run.paused, Some(broca_protocol::PauseReason::Restart));
        }
        rig.stop().await;
        let next = rig.restarted(offline()).await;
        next.provider.hung().await;
        assert_eq!(next.provider.sent(), sent, "the same request bytes");
        rig = next;
    }
    // Then a restart cuts the step for real, which is its first cut that counts.
    rig.drain().await;
    rig.stop().await;
    let cut = rig.restarted(Cutting::new(1, Vec::new(), Vec::new())).await;
    cut.provider.hung().await;
    cut.stop().await;
    let online = cut
        .restarted(Cutting::new(0, Vec::new(), whole_answer()))
        .await;
    online.ended().await;
    assert_eq!(online.status().await["state"], "completed");
    assert_eq!(online.replies().await, ["the whole answer"]);
    let story = online.story().await;
    let count = |entry: &str| story.iter().filter(|found| *found == entry).count();
    assert_eq!(
        count("attempt 1"),
        5,
        "one attempt for each start: {story:?}"
    );
    assert_eq!(count("pause Restart"), 6, "{story:?}");
    online.stop().await;
}

/// Only the pause of a step that waits unsent is free. Once the step was sent again and cut, that
/// is a cut, although an earlier attempt of the same step couldn't connect: the third one ends
/// the run, as it does for a step that never was offline.
#[tokio::test]
async fn cuts_after_an_outage_count_although_an_earlier_attempt_never_connected() {
    for crashes in [false, true] {
        let first = Rig::new(offline()).await;
        first.send_and_hang(request("hello")).await;
        first.drain().await;
        first.stop().await;
        let mut processes = vec![first];
        for cut in 1..=3 {
            let sending = processes
                .last()
                .unwrap()
                .restarted(Cutting::new(1, Vec::new(), Vec::new()))
                .await;
            sending.provider.hung().await;
            assert_eq!(sending.provider.sent().len(), 1, "send {cut}");
            if !crashes {
                sending.stop().await;
            }
            // A crash leaves the state root as it lies now, with the request still out.
            processes.push(sending);
        }
        let last = processes
            .last()
            .unwrap()
            .restarted(Cutting::new(1, Vec::new(), Vec::new()))
            .await;
        let story = last.story().await;
        let status = last.status().await;
        assert_eq!(
            status["reason"], "restart_loop",
            "crashes: {crashes}; three cuts of a sent request weren't all counted: {status}, \
             {story:?}"
        );
        assert!(last.provider.sent().is_empty(), "no fourth send");
        let count = |entry: &str| story.iter().filter(|found| *found == entry).count();
        // The wait for the network, and the first two cuts.
        assert_eq!(count("pause Restart"), 3, "crashes: {crashes}; {story:?}");
        last.stop().await;
        for process in processes.iter().filter(|_| crashes).skip(1) {
            process.stop().await;
        }
    }
}

/// A one-shot run's caller waits in a call with a deadline of its own.
#[tokio::test]
async fn a_one_shot_run_keeps_the_plain_time_limit() {
    for one_shot in [false, true] {
        let rig = Rig::new(Cutting::new(0, Vec::new(), whole_answer())).await;
        let outcome = rig
            .registry
            .route_submission(
                &rig.key,
                crate::session_cmd::ActorSend {
                    opening_agent_id: None,
                    list_wait: Default::default(),
                    session_class: None,
                    retention: None,
                    stop_sequences_named: false,
                    conversation_key: None,
                    title: None,
                    run_id: Some(RunId("r1".into())),
                    request: Box::new(request("hello")),
                    kind: RunKind::FreshOrResume,
                    key: SendKey::SendId("k1".into()),
                    skip_materialization: one_shot,
                    delivery: broca_protocol::Delivery::Queue,
                    plan: None,
                    order: None,
                },
            )
            .await
            .unwrap();
        assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
        rig.ended().await;
        assert_eq!(*rig.provider.waits_out_outages.lock().unwrap(), [!one_shot]);
        rig.stop().await;
    }
}
