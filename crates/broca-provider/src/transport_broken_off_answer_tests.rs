//! Answers that a provider breaks off and says so with a finish reason, on an HTTP 200 stream.

use super::gemini_finish::{answers_at_the_second_try, run};
use super::*;
use crate::families::bedrock_converse::test_event_stream_message;
use broca_protocol::caller::RunFinishReason;
use broca_session_store::record::Record;
use serde_json::json;

fn events(records: &[Value]) -> Vec<u8> {
    let mut body = String::new();
    for record in records {
        body.push_str(&format!("data: {record}\n\n"));
    }
    body.into_bytes()
}

fn chat(reason: &str, text: &str) -> Vec<u8> {
    let mut body = events(&[
        json!({"id": "c1", "choices": [{"index": 0, "delta": {"content": text}}]}),
        json!({"id": "c1", "choices": [{"index": 0, "delta": {}, "finish_reason": reason}]}),
        json!({"id": "c1", "choices": [], "usage": {"prompt_tokens": 11, "completion_tokens": 7}}),
    ]);
    body.extend_from_slice(b"data: [DONE]\n\n");
    body
}

fn bedrock(reason: &str, text: &str) -> Vec<u8> {
    [
        ("messageStart", json!({"role": "assistant"})),
        (
            "contentBlockDelta",
            json!({"contentBlockIndex": 0, "delta": {"text": text}}),
        ),
        ("contentBlockStop", json!({"contentBlockIndex": 0})),
        ("messageStop", json!({"stopReason": reason})),
        (
            "metadata",
            json!({"usage": {"inputTokens": 11, "outputTokens": 7}}),
        ),
    ]
    .iter()
    .flat_map(|(kind, payload)| test_event_stream_message(kind, payload.to_string().as_bytes()))
    .collect()
}

/// A Responses reply that ended incomplete for `reason`.
fn incomplete_response(reason: &str, text: &str) -> Vec<u8> {
    events(&[
        json!({"type": "response.created", "response": {"id": "r1"}}),
        json!({
            "type": "response.output_text.delta", "output_index": 0, "content_index": 0,
            "delta": text
        }),
        json!({"type": "response.incomplete", "response": {
            "id": "r1", "status": "incomplete", "incomplete_details": {"reason": reason},
            "usage": {"input_tokens": 11, "output_tokens": 7}
        }}),
    ])
}

fn reply(body: Vec<u8>) -> ScriptResponse {
    ScriptResponse::Http {
        status: 200,
        headers: Vec::new(),
        body: body.leak(),
    }
}

#[tokio::test]
async fn a_chat_answer_the_provider_broke_off_is_asked_for_again() {
    for reason in ["insufficient_system_resource", "aborted", "network_error"] {
        let replies = [
            reply(chat(reason, "failed partial")),
            reply(chat("stop", "second answer")),
        ];
        answers_at_the_second_try(OpenAiChat, WireFamilyId::OpenAiChat, replies, reason).await;
    }
}

#[tokio::test]
async fn a_bedrock_answer_the_model_could_not_form_is_asked_for_again() {
    for reason in ["malformed_model_output", "malformed_tool_use"] {
        let replies = [
            reply(bedrock(reason, "failed partial")),
            reply(bedrock("end_turn", "second answer")),
        ];
        let id = WireFamilyId::BedrockConverse;
        answers_at_the_second_try(BedrockConverse, id, replies, reason).await;
    }
}

/// A step with this one reply completes, and keeps `the answer` that the reply holds.
async fn ends_after<F: WireFamily + 'static>(family: F, id: WireFamilyId, body: Vec<u8>) {
    let server = ScriptedServer::start(vec![reply(body)]).await;
    let (run, _, waits) = run(family, id, &server).await;
    assert_eq!(run.finished.reason, RunFinishReason::Completed, "{id:?}");
    assert!(waits.is_empty(), "{id:?}");
    assert_eq!(server.request_bodies().len(), 1, "{id:?}");
    let answer = run.records.iter().find_map(|record| match record {
        Record::Assistant(reply) => Some(reply.message.content.as_slice()),
        _ => None,
    });
    assert!(
        matches!(answer, Some([ContentBlock::Text { text }]) if text.as_str() == "the answer"),
        "{id:?}: {answer:?}"
    );
}

/// A finish reason that no provider documents as a failure still ends the step with the answer. For
/// the Responses families that holds for every reason of an incomplete reply.
#[tokio::test]
async fn an_unknown_finish_reason_keeps_the_answer() {
    let text = "the answer";
    let body = chat("something_new", text);
    ends_after(OpenAiChat, WireFamilyId::OpenAiChat, body).await;
    let body = bedrock("something_new", text);
    ends_after(BedrockConverse, WireFamilyId::BedrockConverse, body).await;
    let deadline = crate::persistent_reasoning::DEADLINE_EXCEEDED_INCOMPLETE_REASON;
    for reason in [deadline, "something_new"] {
        let body = incomplete_response(reason, text);
        ends_after(OpenAiResponses, WireFamilyId::OpenAiResponses, body).await;
    }
}
