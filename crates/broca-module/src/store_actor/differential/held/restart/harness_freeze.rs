use super::super::harness_freeze::{freeze, seed, thaw};
use super::*;
use broca_session_store::record::{Record, Resumed};

#[tokio::test]
async fn harness_freeze_reopens_the_resumed_before_step_cut_twice() {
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

    let mut side = frozen;
    for pass in 0..2 {
        side.registry.enable_restart_resumes();
        resume_command(&side).await;
        assert_eq!(side.status().await["state"], "paused", "reopen {pass}");
        assert_eq!(story(&side).await, before, "reopen {pass}");
        assert!(side.executor.provider.inner.calls().is_empty());
        assert_eq!(side.executor.tools.0.load(Ordering::SeqCst), 0);
        assert!(side.registry.stop_and_seal().await);
        side = side.restarted().await;
    }
    seed(&side, &[thaw()]).await;
    side.registry.enable_restart_resumes();
    resume_command(&side).await;
    ended_without_reading(&side, "r1").await;
    assert_eq!(side.executor.provider.inner.calls().len(), 1);
    assert_eq!(story(&side).await, story(&control).await);
    assert!(side.registry.stop_and_seal().await);
}

#[tokio::test]
async fn harness_freeze_waiting_interrupt_runs_only_after_thaw() {
    let original = paused(true).await;
    assert!(original.registry.stop_and_seal().await);
    let mut endings = Vec::new();
    for frozen in [false, true] {
        let mut side = original.restarted().await;
        seed_queued_delivery(&side, Some(broca_protocol::Delivery::Interrupt)).await;
        if frozen {
            seed(&side, &[freeze()]).await;
            let before = story(&side).await;
            side.registry.enable_restart_resumes();
            resume_command(&side).await;
            assert_eq!(side.status().await["state"], "paused");
            assert_eq!(side.pending().await, ["sub-r2"]);
            assert_eq!(story(&side).await, before);
            assert!(side.executor.provider.inner.calls().is_empty());
            assert!(side.registry.stop_and_seal().await);
            side = side.restarted().await;
            seed(&side, &[thaw()]).await;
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
