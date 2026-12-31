use super::super::harness_freeze::{freeze, seed};
use super::*;
use broca_session_store::record::{Record, Resumed};

/// The process that took up a run stopped by a restart ended before the run's next step. The next
/// one takes the run to its end under the freeze, exactly as without it.
#[tokio::test]
async fn harness_freeze_finishes_a_resumed_run_cut_before_its_step() {
    let original = paused(true).await;
    assert!(original.registry.stop_and_seal().await);
    let frozen = original.restarted().await;
    let mut records = vec![Record::Resumed(Resumed {
        run_id: "r1".into(),
        resumed_from_seq: super::super::cancel::position(&frozen).await - 1,
        messages: 0,
        model_steps: 0,
        tool_results: 0,
        redone: vec![],
        indeterminate: vec![],
        terminal_batch: None,
    })];
    let control = original.restarted().await;
    seed(&control, &records).await;
    records.push(freeze());
    seed(&frozen, &records).await;
    let before = story(&frozen).await;
    assert!(before.last().unwrap().starts_with("resume r1"));

    control.registry.enable_restart_resumes();
    resume_command(&control).await;
    ended_without_reading(&control, "r1").await;
    assert_eq!(control.executor.provider.inner.calls().len(), 1);
    assert_eq!(control.status().await["state"], "completed");
    assert!(control.registry.stop_and_seal().await);

    frozen.registry.enable_restart_resumes();
    resume_command(&frozen).await;
    ended_without_reading(&frozen, "r1").await;
    assert_eq!(frozen.executor.provider.inner.calls().len(), 1);
    assert_eq!(story(&frozen).await, story(&control).await);
    assert!(frozen.registry.stop_and_seal().await);
}

/// An interrupt accepted before the freeze waits behind a run stopped by a restart. It ends that
/// run and starts after it, with or without the freeze.
#[tokio::test]
async fn harness_freeze_lets_a_waiting_interrupt_end_a_restart_pause_and_run() {
    let original = paused(true).await;
    assert!(original.registry.stop_and_seal().await);
    let mut endings = Vec::new();
    for frozen in [false, true] {
        let side = original.restarted().await;
        seed_queued_delivery(&side, Some(broca_protocol::Delivery::Interrupt)).await;
        if frozen {
            seed(&side, &[freeze()]).await;
        }
        side.registry.enable_restart_resumes();
        resume_command(&side).await;
        ended_without_reading(&side, "r2").await;
        assert_eq!(side.status().await["state"], "cancelled");
        assert!(side.pending().await.is_empty());
        assert_eq!(side.executor.provider.inner.calls().len(), 1);
        let records = story(&side).await;
        assert_eq!(
            records
                .iter()
                .filter(|item| item.starts_with("start "))
                .count(),
            2
        );
        assert_eq!(
            records
                .iter()
                .filter(|item| item.starts_with("end "))
                .count(),
            2
        );
        assert!(records.iter().all(|item| !item.starts_with("resume r1")));
        endings.push(records);
        assert!(side.registry.stop_and_seal().await);
    }
    assert_eq!(endings[0], endings[1]);
}
