use super::super::harness_freeze::{freeze, seed, thaw};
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
