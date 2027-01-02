use super::super::harness_freeze::{freeze, freeze_live, seed, thaw};
use super::*;

#[tokio::test]
async fn harness_freeze_unrouted_sign_in_waits_for_a_retry_even_after_thaw() {
    let original = Side::new(true, Cipher::None, Vec::new()).await;
    original
        .executor
        .sign_in_fixture
        .store(true, Ordering::SeqCst);
    original.executor.signed_out.store(true, Ordering::SeqCst);
    retry(&original).await;
    assert_paused(&original, 0).await;
    assert!(original.registry.stop_and_seal().await);

    for frozen in [false, true] {
        let mut side = original.restarted().await;
        if frozen {
            seed(&side, &[freeze()]).await;
        }
        side.registry.enable_restart_resumes();
        let sweep = side.registry.recover_store_crash_orphans().await.unwrap();
        assert!(sweep.failed.is_empty(), "{sweep:?}");
        side.idle().await;
        assert_paused(&side, 0).await;
        if frozen {
            let before = record_meaning(&side).await;
            side.executor.sign_in_fixture.store(true, Ordering::SeqCst);
            assert_eq!(retry_send(&side).await, SendOutcome::HarnessFrozen);
            assert_paused(&side, 0).await;
            assert_eq!(record_meaning(&side).await, before);
            assert!(side.registry.stop_and_seal().await);
            side = side.restarted().await;
            seed(&side, &[thaw()]).await;
            side.registry.enable_restart_resumes();
            side.registry.recover_store_crash_orphans().await.unwrap();
            side.idle().await;
            assert_paused(&side, 0).await;
        }
        side.executor.sign_in_fixture.store(true, Ordering::SeqCst);
        retry(&side).await;
        assert_eq!(side.status().await["state"], "completed");
        assert_eq!(side.executor.provider.inner.calls().len(), 1);
        assert_eq!(side.executor.tools.0.load(Ordering::SeqCst), 0);
        let records = record_meaning(&side).await;
        assert_eq!(
            records
                .iter()
                .filter(|record| record["resume"] == "r1")
                .count(),
            1
        );
        assert_eq!(
            records
                .iter()
                .filter(|record| record["end"] == "completed")
                .count(),
            1
        );
        assert!(side.registry.stop_and_seal().await);
    }
}

/// The person signed in and the run was taken up again, but the process ended before the run's next
/// step, and then the chat was frozen. The freeze keeps the run, so every read says that it is
/// paused for the sign-in, before and after the next open, and not that it is going on.
#[tokio::test]
async fn harness_freeze_keeps_a_sign_in_pause_whose_resume_was_cut() {
    use broca_session_store::record::{Record, Resumed};
    let original = Side::new(true, Cipher::None, Vec::new()).await;
    original
        .executor
        .sign_in_fixture
        .store(true, Ordering::SeqCst);
    original.executor.signed_out.store(true, Ordering::SeqCst);
    retry(&original).await;
    assert_paused(&original, 0).await;
    assert!(original.registry.stop_and_seal().await);

    let side = original.restarted().await;
    let resumed = Record::Resumed(Resumed {
        run_id: "r1".into(),
        resumed_from_seq: super::super::cancel::position(&side).await - 1,
        messages: 0,
        model_steps: 0,
        tool_results: 0,
        redone: vec![],
        indeterminate: vec![],
        terminal_batch: None,
    });
    seed(&side, &[resumed, freeze()]).await;
    assert_paused(&side, 0).await;
    side.registry.enable_restart_resumes();
    side.registry.actor_for(&side.key).await.unwrap();
    side.idle().await;
    assert_paused(&side, 0).await;
    assert!(side.registry.stop_and_seal().await);
}

/// A tool answered one of a batch's two held calls, and the run could not go on because it was signed
/// out or had reached a spending limit. The other call is still held. What the run needs first is the
/// person, so an open of the frozen chat leaves that pause as it is, and the freeze names it.
#[tokio::test]
async fn harness_freeze_keeps_a_persons_pause_while_a_tools_call_is_held() {
    use super::super::release;
    use broca_protocol::PauseReason;
    use broca_session_store::record::{Pause, Record};
    let steps = vec![release::two_reads("m1")];
    let source = Side::new(true, Cipher::None, steps).await;
    source
        .executor
        .sign_in_fixture
        .store(true, Ordering::SeqCst);
    source.send().await;
    source.idle().await;
    let answered = source.restarted().await;
    answered
        .executor
        .sign_in_fixture
        .store(true, Ordering::SeqCst);
    answered.executor.signed_out.store(true, Ordering::SeqCst);
    let call = ToolCallId("c1".into());
    let synced = answered.executor.slots.deposit(
        &answered.key,
        &call,
        &release::held_key(&source, "c1"),
        ToolResult {
            tool_call_id: call.clone(),
            output: ToolOutput::Text {
                text: "late answer".into(),
            },
            cut: None,
            provider_error_code: None,
            refused: false,
            is_error: false,
        },
    );
    let wake = answered.registry.resume_for_late_result(&answered.key);
    wake.await.unwrap();
    broca_test_support::wait_for("the answer is in the log", synced, || "not yet".into())
        .await
        .unwrap();
    answered.idle().await;
    assert!(answered.registry.stop_and_seal().await);

    for reason in [PauseReason::AuthRequired, PauseReason::SpendLimit] {
        let side = answered.restarted().await;
        side.executor.sign_in_fixture.store(true, Ordering::SeqCst);
        let mut records = vec![freeze()];
        if reason == PauseReason::SpendLimit {
            let pause = Pause {
                run_id: "r1".into(),
                reason,
                ts_ms: Some(1),
                error: None,
                account_limit: None,
                spend_limit: Some(spend_limit()),
                unsettled: None,
                routing_admission: None,
            };
            records.insert(0, Record::Pause(pause));
        }
        seed(&side, &records).await;
        let before = super::super::cancel::position(&side).await;
        for open in [false, true] {
            if open {
                side.registry.enable_restart_resumes();
                side.registry.actor_for(&side.key).await.unwrap();
                side.idle().await;
            }
            let status = side.status().await;
            assert_eq!(status["state"], "paused", "{status}");
            assert_eq!(status["reason"], reason.as_str(), "{status}");
            assert_eq!(status["held_calls"].as_array().unwrap().len(), 1);
            // Asking a closed chat doesn't open it: an open would change nothing it says.
            let opened = u64::from(open);
            assert_eq!(super::super::cancel::position(&side).await, before + opened);
        }
        let actor = side.registry.actor_for(&side.key).await.unwrap();
        let answer = freeze_live(&actor).await;
        assert_eq!(answer.paused.as_deref(), Some(reason.as_str()));
        // Only the open itself is in the log.
        assert_eq!(super::super::cancel::position(&side).await, before + 1);
        assert!(side.registry.stop_and_seal().await);
    }
    assert!(source.registry.stop_and_seal().await);
}
