use super::*;

mod cancelled_reopen;
mod marked_interrupt;
mod projection;
mod replaced_chat;

async fn closed_run() -> Module {
    closed_run_with_view_cap(1).await
}

async fn closed_run_with_view_cap(bytes: u64) -> Module {
    let m = module_with_runtime(
        |gate| Arc::new(executor(vec![text_step("a1", "one")], Some(gate))),
        |runtime| runtime.with_view_bytes_for_test(bytes),
    )
    .await;
    active(
        m.send_keyed("r1", "hello", SendKey::SendId("first".into()))
            .await,
    );
    m.gate.notify_one();
    m.ended("r1", "completed").await;
    m.close().await;
    m
}

#[tokio::test]
async fn closed_run_admission_repeat_does_not_load_whole_view() {
    let m = closed_run().await;
    let request = StoreReadRequest::RunAdmission(RunId("r1".into()));
    let bytes = |reply| match reply {
        StoreReadReply::RunAdmission(Ok(Some(admission))) => {
            serde_json::to_vec(&admission).unwrap()
        }
        _ => panic!("expected a frozen admission"),
    };
    let fresh = bytes(m.fresh(&request).await);
    assert_eq!(bytes(m.served(&request).await), fresh);
    let runtime = m.runtime();
    let before = runtime.views().memory(|_| 0).loads.unwrap();
    assert_eq!(bytes(m.served(&request).await), fresh);
    let after = runtime.views().memory(|_| 0).loads.unwrap();
    assert_eq!(after, before, "repeat admission loaded the whole view");
}

#[tokio::test]
async fn closed_run_status_repeat_does_not_load_whole_view() {
    let m = closed_run().await;
    let request = StoreReadRequest::RunStatusReply(RunId("r1".into()));
    let bytes = |reply| match reply {
        StoreReadReply::RunStatusReply(Ok(status)) => serde_json::to_vec(&status).unwrap(),
        _ => panic!("expected a run status"),
    };
    let fresh = bytes(m.fresh(&request).await);
    let runtime = m.runtime();
    let before = runtime.views().memory(|_| 0).loads.unwrap();
    assert_eq!(bytes(m.served(&request).await), fresh);
    assert_eq!(bytes(m.served(&request).await), fresh);
    let after = runtime.views().memory(|_| 0).loads.unwrap();
    assert_eq!(
        after, before,
        "first or repeat run status loaded the whole view"
    );
    let internal = StoreReadRequest::RunStatus(RunId("r1".into()));
    let internal_bytes = |reply| match reply {
        StoreReadReply::RunStatus(Ok(status)) => serde_json::to_vec(&status).unwrap(),
        _ => panic!("expected an internal run status"),
    };
    assert_eq!(
        internal_bytes(m.served(&internal).await),
        internal_bytes(m.fresh(&internal).await)
    );
    assert_eq!(runtime.views().memory(|_| 0).loads.unwrap(), before);
}

#[tokio::test]
async fn closed_run_status_provisional_ids_match_fresh_bytes() {
    use broca_session_store::record::{Delivery, Retraction};

    let m = closed_run().await;
    let mut writer = m.writer().await;
    writer
        .append(
            &[
                Record::Delivery(Delivery {
                    submission_id: "sub-provisional-delivered".into(),
                    run_id: "r1".into(),
                    mode: "steer".into(),
                    input: Vec::new(),
                    tool_call_id: None,
                    appended_text: None,
                    written_at_ms: None,
                    tags_v1: None,
                    input_listed: None,
                    message: None,
                }),
                Record::Retraction(Retraction {
                    submission_id: "sub-provisional-retracted".into(),
                    failure: None,
                    ended: None,
                }),
            ],
            true,
        )
        .await
        .unwrap();
    writer.close().await.unwrap();
    for (id, state) in [
        ("provisional-delivered", "completed"),
        ("provisional-retracted", "retracted"),
        ("not-a-run", "unknown"),
    ] {
        let request = StoreReadRequest::RunStatusReply(RunId(id.into()));
        let bytes = |reply| match reply {
            StoreReadReply::RunStatusReply(Ok(status)) => serde_json::to_vec(&status).unwrap(),
            _ => panic!("expected a run status for {id}"),
        };
        let fresh = bytes(m.fresh(&request).await);
        let value: Value = serde_json::from_slice(&fresh).unwrap();
        assert_eq!(value["state"], state);
        if id == "provisional-delivered" {
            assert_eq!(value["delivered"]["ref"], "r1");
        }
        for _ in 0..2 {
            assert_eq!(bytes(m.served(&request).await), fresh);
        }
    }
}

#[tokio::test]
async fn closed_send_status_repeat_does_not_load_whole_view() {
    let m = closed_run().await;
    let request = StoreReadRequest::SendStatus {
        assigned: None,
        send_id: "first".into(),
        principal: None,
        include_replaced: false,
        recheck_access: false,
    };
    let bytes = |reply| match reply {
        StoreReadReply::SendStatus(Ok(status)) => serde_json::to_vec(&status).unwrap(),
        _ => panic!("expected a send status"),
    };
    let fresh = bytes(m.fresh(&request).await);
    let runtime = m.runtime();
    let before = runtime.views().memory(|_| 0).loads.unwrap();
    assert_eq!(bytes(m.served(&request).await), fresh);
    assert_eq!(bytes(m.served(&request).await), fresh);
    let after = runtime.views().memory(|_| 0).loads.unwrap();
    assert_eq!(
        after, before,
        "first or repeat send status loaded the whole view"
    );
    let counts = m
        .registry
        .memory_report()
        .await
        .kept_heads
        .unwrap()
        .parked_send_status
        .unwrap();
    assert_eq!((counts.hits, counts.misses), (2, 0));
    assert!(counts.held.counted_bytes.unwrap() > 0);

    let other_caller = StoreReadRequest::SendStatus {
        assigned: None,
        send_id: "first".into(),
        principal: Some(broca_protocol::BindPrincipal::Reserved {
            module_id: "other".into(),
        }),
        include_replaced: false,
        recheck_access: false,
    };
    let is_unknown = |reply| {
        matches!(
            reply,
            StoreReadReply::SendStatus(Err(crate::serve::ServeError::UnknownSend))
        )
    };
    assert!(is_unknown(m.fresh(&other_caller).await));
    assert!(is_unknown(m.served(&other_caller).await));

    let mut writer = m.writer().await;
    writer
        .append(
            &[Record::Retraction(
                broca_session_store::record::Retraction {
                    submission_id: "sub-unrelated".into(),
                    failure: None,
                    ended: None,
                },
            )],
            true,
        )
        .await
        .unwrap();
    writer.close().await.unwrap();
    let fresh = bytes(m.fresh(&request).await);
    let before = runtime.views().memory(|_| 0).loads.unwrap();
    let counts_before = runtime.parked_send_status_memory();
    assert_eq!(bytes(m.served(&request).await), fresh);
    assert_eq!(bytes(m.served(&request).await), fresh);
    assert_eq!(runtime.views().memory(|_| 0).loads.unwrap(), before);
    let counts = runtime.parked_send_status_memory();
    assert_eq!(counts.hits, counts_before.hits + 1);
    assert_eq!(
        counts.misses,
        counts_before.misses + 1,
        "the changed cut must miss"
    );
}
