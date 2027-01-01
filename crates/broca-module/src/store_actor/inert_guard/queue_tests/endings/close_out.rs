use super::*;
use broca_session_loop::Writer;
use std::sync::Mutex;

use crate::executor::{RunExecutor, StoreRunEnd, StoreRunJob};
use crate::store_actor::sign_in_probe_tests::registry_over;
use crate::store_billing::StoreBilling;

struct InspectCloseOut {
    runner: Arc<LoopExecutor>,
    resources: Mutex<Option<(bool, bool)>>,
}

#[async_trait::async_trait]
impl RunExecutor for InspectCloseOut {
    async fn execute_on_store(
        &self,
        job: StoreRunJob,
        out: mpsc::Sender<broca_core::OutputEvent>,
    ) -> StoreRunEnd {
        *self.resources.lock().unwrap() = Some((job.media.is_some(), job.keep_warm.is_some()));
        job.writer.set_attempt_evidence(true);
        self.runner.execute_on_store(job, out).await
    }
}

#[tokio::test]
async fn marked_close_out_leaves_media_keep_warm_and_step_exports_alone() {
    let (rig, mut actor, mut start) = ordinary_start(Cipher::None).await;
    paid_start(&mut start);
    start.keep_warm = Some(json!("tool_waits"));
    append(
        &mut actor,
        &[Record::RunStart(start), step_start(), refusal()],
    )
    .await;

    let executor = Arc::new(InspectCloseOut {
        runner: rig.executor.clone(),
        resources: Mutex::new(None),
    });
    let registry = registry_over("marked-close-out", executor.clone());
    actor.executor = executor.clone();
    actor.registry = Some(registry.handle());
    let billing = StoreBilling {
        index: Arc::new(broca_store::SqliteStore::open_in_memory().unwrap()),
    };
    let mut actor = actor.with_billing(billing.clone());
    // An ordinary resume would reuse this projection. The executor's write to its flag
    // detects whether the cancelled job was given that projection's evidence.
    let evidence = actor
        .step_exports
        .as_ref()
        .unwrap()
        .start(
            &actor.session,
            &billing,
            &actor.key,
            &actor.parts,
            RUN,
            false,
        )
        .await
        .unwrap();

    assert!(!actor.media.opened());
    assert!(matches!(
        stop(&mut actor, RunCancelAt::Now).await,
        CancelOutcome::Ack
    ));
    actor.run_to_end().await;
    let run = actor.session.operations().run.as_ref().unwrap();
    assert_eq!(run.finished, Some(RunFinishReason::Cancelled));
    assert_eq!(rig.calls(), 0);
    assert_eq!(
        (
            actor.media.opened(),
            *executor.resources.lock().unwrap(),
            evidence.load(Ordering::Acquire)
        ),
        (false, Some((false, false)), false),
        "media index opened, job received media or keep-warm, or step exports received evidence"
    );
    actor.session.close().await.unwrap();
}
