use super::*;
use crate::store_status::{SettledRuns, StoreRead};
use broca_protocol::RunId;
use broca_session_store::record::{Delivery, QueuedSend, Record};
use broca_session_store::synthetic::{self, Shape};

#[tokio::test]
async fn closed_send_status_keeps_at_most_the_receipt_capacity() {
    const CAPACITY: usize = 2;
    let root = state_root("receipt-cache");
    let key = key(&root, "delivered-sends");
    let mut runtime = runtime(&root).await;
    Arc::get_mut(&mut runtime).unwrap().settled = Arc::new(SettledRuns::new(CAPACITY));
    let (opener, registry) = module(&root, Arc::clone(&runtime));
    let address = SessionAddr(broca_core::session_addr(&key));
    let mut writer = Session::create(
        runtime.backend(StorageClass::Ordinary),
        address,
        triple(&key),
        &deployment(),
        false,
    )
    .await
    .unwrap();
    let mut shape = Shape::production(6);
    shape.runs = 1;
    synthetic::write(&mut writer, &shape).await.unwrap();

    let sends = ["first", "second", "third"];
    for id in sends {
        let submission_id = format!("sub-{id}");
        writer
            .append(
                &[
                    Record::QueuedSend(QueuedSend {
                        wait_for_account: None,
                        replaces_send_id: None,
                        refuse_spend_limit: None,
                        submission_id: submission_id.clone(),
                        send_id: Some(id.into()),
                        input: Vec::new(),
                        setup: Vec::new(),
                        ts_ms: None,
                        written_at_ms: None,
                        request: None,
                        receipt: None,
                        delivery: None,
                        message_marks: None,
                        named_speaker: None,
                        kept_notice: None,
                        media: Vec::new(),
                    }),
                    Record::Delivery(Delivery {
                        submission_id,
                        run_id: "run-0000".into(),
                        mode: "steer".into(),
                        input: Vec::new(),
                        tool_call_id: None,
                        appended_text: None,
                        written_at_ms: None,
                        tags_v1: None,
                        input_listed: None,
                        message: None,
                    }),
                ],
                true,
            )
            .await
            .unwrap();
    }
    writer.close().await.unwrap();

    let read = StoreRead::new(&runtime, &key, &registry);
    for (i, id) in sends.into_iter().chain([sends[0]]).enumerate() {
        let reply = read
            .send_status(Some(RunId(id.into())), id, None)
            .await
            .unwrap();
        let reply = serde_json::to_value(reply).unwrap();
        assert_eq!(
            reply["delivered"],
            serde_json::json!({"as": "step", "ref": "run-0000"})
        );
        assert_eq!(
            runtime.settled_runs().kept_receipts(),
            (i + 1).min(CAPACITY),
            "after reading {id}"
        );
    }
    assert!(registry.slot_state(&key).is_none());
    drop(registry);
    drop(opener);
    drop(runtime);
    broca_test_support::remove_rig_dir(&root);
}
