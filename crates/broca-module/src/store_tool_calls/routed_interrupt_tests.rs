use super::*;
use broca_protocol::{
    content::{Message, ToolCall, ToolOutput, ToolResult},
    MessageId, ToolCallId,
};
use broca_session_store::{
    codec::Digest,
    record::{Assistant, BatchEnd, BatchStart, ToolIntent, ToolOutcome},
};
use serde_json::json;
use std::sync::Arc;

#[test]
fn tool_routes_unsent_interrupted_call_keeps_result_bytes_and_clears_target() {
    let id = ToolCallId("next".into());
    let key = "lineage:10";
    let record = vec![
        Record::Assistant(Assistant {
            run_id: "run".into(),
            step_id: 1,
            provider_message_id: MessageId("asked".into()),
            message: Arc::new(Message::assistant_from(
                vec![ContentBlock::ToolCall(ToolCall {
                    tool_call_id: id.clone(),
                    tool_name: "read".into(),
                    input: json!({"machine":"laptop"}).into(),
                    thought_signature: None,
                    provider_state: None,
                })],
                broca_protocol::ModelHandle {
                    provider_module_id: "p".into(),
                    model_id: "m".into(),
                },
            )),
            usage: None,
            written_at_ms: None,
            last_content_at_ms: None,
            budget_finalize: None,
            tags_v1: None,
            pruned: Vec::new(),
            fallback_reasoning: Vec::new(),
        }),
        Record::BatchStart(BatchStart {
            run_id: "run".into(),
            batch_id: "batch".into(),
            step_id: 1,
            planned: vec![id.clone()],
            mid: None,
            shown_tags: Vec::new(),
        }),
        Record::ToolIntent(ToolIntent {
            run_id: "run".into(),
            batch_id: "batch".into(),
            tool_call_id: id.clone(),
            tool_name: Some("read".into()),
            module_id: Some("fed:pair:aft".into()),
            args_digest: Digest([0; 32]),
            args: Some(json!({}).into()),
            call_key: Some(key.into()),
            approval_digest: None,
            dispatched_at_ms: None,
            schema_pin: None,
            hooks: None,
            key_derived: None,
            tool_route: Some(json!({"argument":"machine","value":"laptop"}).into()),
            wake_at_ms: None,
        }),
        Record::ToolReply(ToolReply {
            run_id: "run".into(),
            batch_id: Some("batch".into()),
            result: ToolResult {
                tool_call_id: id.clone(),
                output: ToolOutput::error("not run: interrupted"),
                cut: None,
                provider_error_code: None,
                refused: false,
                is_error: true,
            },
            finished_at_ms: None,
            tags_v1: None,
            media: Vec::new(),
        }),
        Record::ToolOutcome(ToolOutcome {
            run_id: "run".into(),
            batch_id: "batch".into(),
            tool_call_id: id,
            outcome: CallOutcome::Interrupted,
            result_digest: Digest([0; 32]),
            is_error: true,
            reason: None,
            finished_at_ms: None,
            detail: None,
            hooks: None,
            call_key: None,
            yielded_by: None,
            unsent_intent_key: Some(key.into()),
            display_fact: None,
            activity_watermark_ms: None,
        }),
        Record::BatchEnd(BatchEnd {
            run_id: "run".into(),
            batch_id: "batch".into(),
        }),
    ];
    let records: Vec<_> = (1..).zip(record).collect();
    let calls = walk(&records, "run", true, Some(2)).unwrap();
    assert_eq!(calls.len(), 1);
    let call = &calls[0].call;
    assert_eq!(call.outcome, outcomes::NOT_EXECUTED);
    assert!(call.result_bytes.is_some_and(|size| size > 0));
    assert!(call.dispatched_to.is_none());
    assert!(call.tool_route.is_none());
    assert_eq!(call.call_key.as_deref(), Some(key));
}
