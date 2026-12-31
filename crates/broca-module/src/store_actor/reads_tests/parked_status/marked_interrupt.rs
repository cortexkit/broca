use broca_protocol::{Delivery, PauseReason, RunFinishReason};
use broca_records::session_storage::StorageClass;
use broca_session_loop::queue;
use broca_session_store::record::{CancelPoint, CancelRequest, Pause};

use super::*;
use crate::store_actor::tests::{auth_failure, untooled};

#[tokio::test]
async fn marked_interrupt_cold_status_recovers_only_the_ordinary_interrupt() {
    for reason in [PauseReason::Restart, PauseReason::AccountLimit] {
        for (marked, ordinary) in [(true, false), (true, true), (false, true)] {
            let m = module_with(|_| {
                Arc::new(executor(
                    vec![auth_failure(), text_step("next", "answer")],
                    None,
                ))
            })
            .await;
            active(m.send("r1", "hello").await);
            m.ended("r1", "paused").await;
            m.close().await;

            let mut writer = m.writer().await;
            let mut parts = m
                .runtime()
                .parts_for(StorageClass::Ordinary, writer.head().cipher())
                .clone();
            let mut records = vec![Record::Pause(Pause {
                run_id: "r1".into(),
                reason,
                ts_ms: broca_core::clock::epoch_millis(),
                error: None,
                account_limit: None,
                spend_limit: None,
                routing_admission: None,
            })];
            for (id, is_marked, present) in
                [("marked", true, marked), ("ordinary", false, ordinary)]
            {
                if present {
                    let mut send = queue::queued_send(
                        &format!("sub-{id}"),
                        Some(id),
                        &untooled(id),
                        &queue::Receipt::default(),
                        queue::Queued {
                            delivery: Some(Delivery::Interrupt),
                            ..queue::Queued::default()
                        },
                        None,
                        &mut parts,
                    )
                    .unwrap();
                    send.refuse_spend_limit = is_marked.then_some(true);
                    records.push(Record::QueuedSend(send));
                }
            }
            // Leave just the durable enqueue, without running any post-enqueue actor work.
            writer.append(&records, true).await.unwrap();
            assert_eq!(
                super::super::super::pause_interrupt_waits(&writer.operations),
                ordinary
            );
            writer.close().await.unwrap();
            assert_eq!(m.registry.slot_state(&m.key), None);

            let request = StoreReadRequest::RunStatusReply(RunId("r1".into()));
            let StoreReadReply::RunStatusReply(Ok(before_open)) = m.fresh(&request).await else {
                panic!("the stored pause is readable");
            };
            assert_eq!(
                serde_json::to_value(before_open).unwrap()["state"],
                "paused"
            );
            if ordinary {
                // The public status read opens the actor for recovery. A status read directly
                // from the stored view does not predict cancellation for an ordinary pause.
                m.ended("r1", "cancelled").await;
                if marked {
                    let status = m.status("ordinary").await;
                    assert_eq!(status["state"], "pending", "{status}");
                } else {
                    m.ended("ordinary", "completed").await;
                }
            } else {
                assert_eq!(m.status("r1").await["state"], "paused");
            }
            if m.registry.slot_state(&m.key).is_some() {
                m.close().await;
            }

            let writer = m.writer().await;
            let records = writer.open_log_records().await.unwrap();
            let ends: Vec<_> = records
                .iter()
                .filter_map(|(_, record)| match record {
                    Record::RunEnd(end) if end.run_id == "r1" => Some(end.reason),
                    _ => None,
                })
                .collect();
            if ordinary {
                assert_eq!(ends, [RunFinishReason::Cancelled]);
            } else {
                assert!(ends.is_empty());
            }
            let queued: Vec<_> = writer
                .operations
                .queue
                .iter()
                .map(|pending| pending.submission_id.as_str())
                .collect();
            assert_eq!(
                queued,
                match (marked, ordinary) {
                    (true, true) => vec!["sub-marked", "sub-ordinary"],
                    (true, false) => vec!["sub-marked"],
                    (false, true) => vec![],
                    _ => unreachable!(),
                }
            );
            writer.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn recorded_cancel_of_ordinary_pause_is_applied_by_the_served_status_read() {
    let m = module_with(|_| Arc::new(executor(vec![auth_failure()], None))).await;
    active(m.send("r1", "hello").await);
    m.ended("r1", "paused").await;
    m.close().await;

    let mut writer = m.writer().await;
    let mut parts = m
        .runtime()
        .parts_for(StorageClass::Ordinary, writer.head().cipher())
        .clone();
    let mut send = queue::queued_send(
        "sub-held",
        Some("held"),
        &untooled("held"),
        &queue::Receipt::default(),
        queue::Queued {
            delivery: Some(Delivery::Interrupt),
            ..Default::default()
        },
        None,
        &mut parts,
    )
    .unwrap();
    send.refuse_spend_limit = Some(true);
    writer
        .append(
            &[
                Record::QueuedSend(send),
                Record::CancelRequest(CancelRequest {
                    run_id: "r1".into(),
                    at: CancelPoint::Now,
                    reason: None,
                }),
            ],
            true,
        )
        .await
        .unwrap();
    writer.close().await.unwrap();
    assert_eq!(m.registry.slot_state(&m.key), None);

    let request = StoreReadRequest::RunStatusReply(RunId("r1".into()));
    let StoreReadReply::RunStatusReply(Ok(before_open)) = m.fresh(&request).await else {
        panic!("the ordinary pause is readable before recovery");
    };
    assert_eq!(
        serde_json::to_value(before_open).unwrap()["state"],
        "paused"
    );

    m.ended("r1", "cancelled").await;
    m.close().await;
    let writer = m.writer().await;
    assert_eq!(writer.operations.queue[0].submission_id, "sub-held");
    let records = writer.open_log_records().await.unwrap();
    assert_eq!(records.iter().filter(|(_, record)| matches!(record,
        Record::RunEnd(end) if end.run_id == "r1" && end.reason == RunFinishReason::Cancelled
    )).count(), 1);
    writer.close().await.unwrap();
}
