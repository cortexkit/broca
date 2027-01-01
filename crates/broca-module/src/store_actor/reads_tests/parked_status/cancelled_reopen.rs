use super::*;
use crate::store_actor::tests::untooled;
use broca_protocol::RunFinishReason;
use broca_records::session_storage::StorageClass;
use broca_session_loop::queue;
use broca_session_store::record::{CancelPoint, CancelRequest, StepStart};
use serde_json::json;

#[tokio::test]
async fn recorded_stop_after_reopen_reports_cancelled_and_drains_the_next_send() {
    let executor = Arc::new(executor(
        vec![
            text_step("seed", "seed answer"),
            text_step("next", "next answer"),
        ],
        None,
    ));
    let m = module_with(|_| executor.clone()).await;
    active(m.send("seed", "seed input").await);
    m.ended("seed", "completed").await;
    m.close().await;

    let mut writer = m.writer().await;
    let mut start = writer
        .operations
        .run
        .as_ref()
        .unwrap()
        .start
        .clone()
        .unwrap();
    start.run_id = "stopped".into();
    start.submission_id = None;
    start.send_id = None;
    let mut parts = m
        .runtime()
        .parts_for(StorageClass::Ordinary, writer.head().cipher())
        .clone();
    let next = queue::queued_send(
        "sub-next",
        Some("next"),
        &untooled("next input"),
        &queue::Receipt::default(),
        queue::Queued::default(),
        None,
        &mut parts,
    )
    .unwrap();
    // Leave the writer just after it recorded the person's stop, before the run ended.
    writer
        .append(
            &[
                Record::RunStart(Box::new(start)),
                Record::StepStart(StepStart {
                    answer_check: None,
                    run_id: "stopped".into(),
                    step_id: 1,
                    mid: None,
                    started_at_ms: None,
                    account_ref: None,
                    steers: Vec::new(),
                }),
                Record::QueuedSend(next),
                Record::CancelRequest(CancelRequest {
                    run_id: "stopped".into(),
                    at: CancelPoint::Now,
                    reason: None,
                }),
            ],
            true,
        )
        .await
        .unwrap();
    writer.close().await.unwrap();
    assert!(m.registry.slot_state(&m.key).is_none());

    *executor.next_render_config.lock().unwrap() = Some(json!({"provider":"changed"}));
    m.ended("stopped", "cancelled").await;
    m.ended("next", "completed").await;
    assert_eq!(executor.provider.inner.calls().len(), 2);
    m.close().await;
    let writer = m.writer().await;
    let records = writer.open_log_records().await.unwrap();
    let terminal = records
        .iter()
        .find_map(|(seq, record)| match record {
            Record::RunEnd(end) if end.run_id == "stopped" => Some((*seq, end.reason)),
            _ => None,
        })
        .unwrap();
    assert_eq!(terminal.1, RunFinishReason::Cancelled);
    let next_starts: Vec<_> = records
        .iter()
        .filter_map(|(seq, record)| match record {
            Record::RunStart(start) if start.run_id == "next" => Some(*seq),
            _ => None,
        })
        .collect();
    let [next_start] = next_starts.as_slice() else {
        panic!("the queued follower starts once")
    };
    assert!(*next_start > terminal.0);
    assert!(!records.iter().any(|(_, record)| matches!(record,
        Record::Resumed(resumed) if resumed.run_id == "stopped"
    )));
    writer.close().await.unwrap();
}
