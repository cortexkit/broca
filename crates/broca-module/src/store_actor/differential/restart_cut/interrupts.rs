//! Interrupts that wait for the restart in an idle chat, and one that is sent again after it.

use super::*;

/// Sends `text` as the run `run_id` under the send id `key`, to stop whatever runs.
async fn interrupt(rig: &Rig, run_id: &str, key: &str, text: &str) -> SendOutcome {
    rig.registry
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
                run_id: Some(RunId(run_id.into())),
                request: Box::new(super::super::super::tests::untooled(text)),
                kind: RunKind::FreshOrResume,
                key: SendKey::SendId(key.into()),
                skip_materialization: false,
                delivery: broca_protocol::Delivery::Interrupt,
                plan: None,
                order: None,
            },
        )
        .await
        .unwrap()
}

/// Two interrupts come for an idle chat while the module stops. After the restart the first one's
/// turn runs. The app didn't hear that the second one was taken and sends it again: it still
/// waits, and the turn, which it was never about, goes on until the module stops once more.
#[tokio::test]
async fn a_repeated_interrupt_does_not_stop_a_turn_that_started_after_it() {
    let step = super::super::super::tests::text_step("a1", "one");
    let original = Rig::new(Cutting::new(0, Vec::new(), vec![step])).await;
    let first = original.send(request("hello")).await;
    assert!(matches!(first, SendOutcome::Active { .. }), "{first:?}");
    original.ended().await;
    original.registry.begin_accepting_drain(u64::MAX);
    for (run_id, key, text) in [("r2", "k2", "stop"), ("r3", "k3", "stop again")] {
        let waits = interrupt(&original, run_id, key, text).await;
        assert!(matches!(waits, SendOutcome::Pending { .. }), "{waits:?}");
    }
    original.stop().await;

    let restarted = original
        .restarted(Cutting::new(1, Vec::new(), Vec::new()))
        .await;
    restarted.provider.hung().await;
    let waits = interrupt(&restarted, "r3", "k3", "stop again").await;
    assert!(matches!(waits, SendOutcome::Pending { .. }), "{waits:?}");
    restarted.stop().await;
    let view = restarted.view().await;
    // Only a turn that still runs when the module stops is paused for the restart; the repeat would
    // have ended it without that. The pause then ends for the interrupt that waits, as every pause
    // does except one for a held call.
    let run = view.operations.run.as_ref().unwrap();
    assert_eq!(run.run_id, "r2");
    let records = view.open_log_records().await.unwrap();
    let paused = records.iter().any(|(_, record)| {
        matches!(record, Record::Pause(pause)
            if pause.run_id == "r2" && pause.reason == broca_protocol::PauseReason::Restart)
    });
    assert!(paused, "{records:?}");
    assert_eq!(view.operations.queue.len(), 1);
}
