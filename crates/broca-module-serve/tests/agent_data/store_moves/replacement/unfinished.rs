use super::*;
use broca_session_store::{
    codec::Digest,
    record::{BatchStart, QueuedSend, ToolIntent},
};

pub(super) async fn freeze(source: &Rig, session: &BindIdentity, wire: &mut Wire, params: Value) {
    let addr = address(session);
    let mut seeded = seed_history(false);
    let run_id = seeded
        .records
        .iter()
        .find_map(|record| match record {
            Record::RunStart(start) => Some(start.run_id.clone()),
            _ => None,
        })
        .unwrap();
    let call = broca_protocol::ToolCallId("unfinished-call".into());
    let batch = "unfinished-batch";
    seeded.records.extend([
        Record::BatchStart(BatchStart {
            run_id: run_id.clone(),
            batch_id: batch.into(),
            step_id: 0,
            planned: vec![call.clone()],
            mid: None,
            shown_tags: vec![],
        }),
        Record::ToolIntent(ToolIntent {
            run_id,
            batch_id: batch.into(),
            tool_call_id: call,
            tool_name: Some("read_file".into()),
            module_id: Some("aft".into()),
            args_digest: Digest([0; 32]),
            args: None,
            call_key: Some("unfinished-key".into()),
            approval_digest: None,
            dispatched_at_ms: Some(2),
            schema_pin: None,
            hooks: None,
            key_derived: None,
            tool_route: None,
            wake_at_ms: None,
        }),
        Record::QueuedSend(QueuedSend {
            wait_for_account: None,
            replaces_send_id: None,
            refuse_spend_limit: None,
            submission_id: "unfinished-queue".into(),
            send_id: None,
            input: vec![serde_json::from_value(json!({
                "role": "user", "content": [{"type": "text", "text": "queued before the cut"}],
            }))
            .unwrap()],
            setup: vec![],
            written_at_ms: None,
            ts_ms: None,
            request: None,
            receipt: None,
            delivery: None,
            media: vec![],
            message_marks: None,
            named_speaker: None,
            kept_notice: None,
        }),
    ]);
    store_session_with(source, session, seeded, StorageClass::Durable).await;
    broca_core::SessionRefIndex::record_session(source.index.as_ref(), &addr.0, session).unwrap();

    // A real move refuses outstanding work. Only this disposable store is forced to have a cut.
    assert_code(wire.call("prepare", params).await, "busy");
    let runtime = source.registry.store_runtime().unwrap();
    let key = runtime.deployment();
    let backend = LocalBackend::for_state_root(class_root(&source.root), &source.root);
    let view = Session::view(&backend, addr.clone(), &triple(session), key)
        .await
        .unwrap();
    let run = view.operations.run.as_ref().unwrap();
    assert!(!run.seeded);
    assert!(run.finished.is_none());
    let calls = &run.open_batch.as_ref().unwrap().calls;
    assert_eq!(calls.len(), 1);
    assert!(calls[0].intent && calls[0].terminal.is_none());
    assert_eq!(view.operations.queue.len(), 1);
    drop(view);
    let (_, version) = backend.read_head(&addr).await.unwrap().unwrap();
    moves::freeze(&backend, &addr, version, CUT, key)
        .await
        .unwrap();
}
