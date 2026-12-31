use super::*;
use broca_core::OutputEvent;
use broca_module::executor::{SendListCheck, StoreRunEnd, StoreRunJob, StoreRunMode};
use broca_module::serve::CancelResponse;
use broca_protocol::caller::RunFinishReason;
use broca_session_loop::spend_limit::BudgetOwner;
use broca_session_store::backend::SessionBackend;
use broca_session_store::checkpoint::Checkpoint;
use broca_session_store::codec::Message as _;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::log::{self, ChainBase, LogEnd, ReadLog};
use broca_session_store::record::SpendLimitPause;

const ABANDONED: &str = "before-spending-pause";
const STARTED: &str = "started-paid-run";

/// A fresh job can see cancellation before it writes its first batch. Inject that signal at
/// the job boundary, without cancelling the send's list wait or skipping real admission.
struct CancelBeforeFirstBatch(LiveLoopExecutor);

#[async_trait::async_trait]
impl RunExecutor for CancelBeforeFirstBatch {
    fn spend_budget(&self) -> Option<Arc<dyn BudgetOwner>> {
        self.0.spend_budget()
    }

    fn send_list_check(&self) -> Option<Arc<dyn SendListCheck>> {
        self.0.send_list_check()
    }

    async fn withdraw_spend_limit(&self, pause: &SpendLimitPause) {
        self.0.withdraw_spend_limit(pause).await;
    }

    async fn execute_on_store(
        &self,
        mut job: StoreRunJob,
        out: mpsc::Sender<OutputEvent>,
    ) -> StoreRunEnd {
        if job.req.run_id.0 == ABANDONED {
            assert_eq!(job.mode, StoreRunMode::Fresh);
            assert!(job.list_wait.is_some());
            job.control.cancel.get_or_insert_default().cancel();
        }
        self.0.execute_on_store(job, out).await
    }
}

async fn committed_batches(broca: &Broca) -> ReadLog {
    let view = broca
        .runtime
        .current_view(&session())
        .await
        .unwrap()
        .unwrap();
    let backend = view.backend();
    let addr = view.address();
    let (stored, _) = backend.read_head(addr).await.unwrap().unwrap();
    let key = DeploymentKey::new(1, &[7; 32]);
    let (head, data_key) = broca_session_store::head::open(&stored, &key).unwrap();
    let open = head.open_log.unwrap();
    let end = backend.log_end(addr, &open.change).await.unwrap();
    let bytes = backend.read_log(addr, &open.change, 0..end).await.unwrap();
    let bind = [head.session_id.0, open.change.0].concat();
    log::read(
        &bytes,
        &data_key.frame_key(),
        &bind,
        open.synced_len,
        |body| {
            let checkpoint = Checkpoint::decode(body).map_err(|error| error.to_string())?;
            Ok(ChainBase {
                transcript: checkpoint.transcript_base,
                ledger: checkpoint.ledger_base,
            })
        },
    )
    .unwrap()
}

#[tokio::test]
async fn cancellation_before_a_spending_pause_releases_only_the_unstarted_question() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::final_check::cancelled_card::cancellation_before_a_spending_pause_releases_only_the_unstarted_question",
    ) {
        return;
    }
    let _list = install_catalog(list(Some(A), 1111));
    let computer = Computer::new("cancel-before-spending-pause").await;
    let mut model = Model::start().await;
    let router = Arc::<Router>::default();
    let (broca, _lists) = start_with(&computer, &model.url, verified(A), &router, |executor| {
        CancelBeforeFirstBatch(executor.with_spend_budget(Arc::new(NoVerdicts)))
    })
    .await;

    router.refuse_next(at_a_spending_limit());
    broca
        .start_run(ABANDONED, "blocked by the spending limit")
        .await;
    broca.status_in(ABANDONED, &["cancelled"]).await;
    let log = committed_batches(&broca).await;
    assert_eq!(log.end, LogEnd::Clean);
    assert!(
        log.batches.iter().any(|range| {
            let batch = &log.records[range.clone()];
            batch.iter().any(|(_, record)| {
                matches!(record, Record::RunStart(start)
            if start.run_id == ABANDONED && start.abandoned_routing_admission() == Some(ABANDONED))
            }) && batch.iter().any(|(_, record)| {
                matches!(record, Record::RunEnd(end)
                if end.run_id == ABANDONED && end.reason == RunFinishReason::Cancelled)
            })
        }),
        "RunStart and cancelled RunEnd must share a batch: {:?}",
        log.batches
    );
    assert!(!log
        .records
        .iter()
        .any(|(_, record)| matches!(record, Record::Pause(pause) if pause.run_id == ABANDONED)));
    model.assert_no_request();

    // The question was recorded with the start, not as a wait for a person.
    broca_test_support::wait_until("release of the abandoned admission", || async {
        let log = router.log();
        (log == [
            format!("asked {ABANDONED}"),
            format!("released {ABANDONED}"),
        ])
        .then_some(())
        .ok_or_else(|| format!("{log:?}"))
    })
    .await;
    assert!(router.0.lock().unwrap().cards.is_empty());

    // The same executor cancels a real paid-key model call without taking back its admission.
    broca.start_run(STARTED, "already sent to the model").await;
    let sent = model.next().await;
    assert_eq!(sent.texts().last(), Some(&"already sent to the model"));
    router
        .assert_only_live(&broca, STARTED, "apikey:deepseek")
        .await;
    assert_eq!(
        broca
            .registry
            .cancel(&session(), RunId(STARTED.into()))
            .await
            .unwrap(),
        CancelResponse::Ack
    );
    broca.status_in(STARTED, &["cancelled"]).await;
    drop(sent);
    model.assert_no_request();
    stop(broca).await;
    broca_test_support::wait_until("routing tasks finish", || async {
        (Arc::strong_count(&router) == 1)
            .then_some(())
            .ok_or_else(|| format!("routing tasks still own the router: {:?}", router.log()))
    })
    .await;
    assert_eq!(
        router.log(),
        [
            format!("asked {ABANDONED}"),
            format!("released {ABANDONED}"),
            format!("asked {STARTED}"),
            format!("finished {STARTED}")
        ]
    );
}
