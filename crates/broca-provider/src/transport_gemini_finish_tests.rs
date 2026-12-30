use super::*;
use crate::attempt_policy::MAX_ATTEMPTS;
use crate::session_loop_rig::{RigRun, RigSession};
use broca_core::{OutputEvent, StubToolPlane};
use broca_protocol::{caller::RunFinishReason, BindIdentity};
use broca_session_store::record::{Attempt, Record};
use serde_json::json;

fn script_reply(id: WireFamilyId, reason: &str, parts: Vec<Value>) -> ScriptResponse {
    let response = json!({
        "candidates": [{"content": {"role": "model", "parts": parts}, "finishReason": reason}],
        "usageMetadata": {"promptTokenCount": 11, "candidatesTokenCount": 7}
    });
    let response = if id == WireFamilyId::GoogleCodeAssist {
        json!({"response": response})
    } else {
        response
    };
    ScriptResponse::Http {
        status: 200,
        headers: vec![("content-type", "text/event-stream")],
        body: Box::leak(format!("data: {response}\n\n").into_boxed_str()).as_bytes(),
    }
}

pub(super) async fn run<F: WireFamily + 'static>(
    family: F,
    id: WireFamilyId,
    server: &ScriptedServer,
) -> (RigRun, Vec<OutputEvent>, Vec<Duration>) {
    let mut frozen = frozen_config_for_family(id, "gemini-model");
    frozen.base_url = Some(server.url.clone());
    frozen.project_id = Some("test-project".into());
    let waits = Arc::new(Mutex::new(Vec::new()));
    let mut provider = LiveProvider::new(family, frozen, AuthHandle::None);
    provider.retry_clock.virtual_waits = Some(Arc::clone(&waits));

    let bind = BindIdentity::new("/synthetic/gemini", "gemini-finish", "chat");
    let model = ModelHandle::new("google", "gemini-model");
    let mut request = super::model_switch::send(&bind, "run", model, "Look it up.");
    let plane = StubToolPlane::new().with_canned_text("lookup", "lookup ran");
    let mut session = RigSession::new(&bind).await;
    let (tx, mut rx) = mpsc::channel(512);
    let drain = tokio::spawn(async move {
        let mut events = Vec::new();
        while let Some(event) = rx.recv().await {
            events.push(event);
        }
        events
    });
    let run = session.run(&mut request, &provider, &plane, &tx).await;
    drop(tx);
    let events = drain.await.unwrap();
    let waits = waits.lock().unwrap().clone();
    (run, events, waits)
}

fn attempts(run: &RigRun) -> Vec<&Attempt> {
    run.records
        .iter()
        .filter_map(|record| match record {
            Record::Attempt(attempt) => Some(attempt.as_ref()),
            _ => None,
        })
        .collect()
}

fn assert_failed_usage(attempt: &Attempt) {
    assert_eq!(attempt.outcome, "eof_before_completion");
    assert_eq!(attempt.http_status, Some(200));
    let usage = attempt
        .stopped_usage
        .expect("failed attempt keeps its usage");
    assert_eq!(usage.input_tokens, Some(11));
    assert_eq!(usage.output_tokens, Some(7));
    assert!(attempt.estimated.is_empty());
}

async fn retries_then_answers<F: WireFamily + 'static>(family: F, id: WireFamilyId, reason: &str) {
    let failed = script_reply(id, reason, vec![json!({"text": "failed partial"})]);
    let whole = script_reply(id, "STOP", vec![json!({"text": "second answer"})]);
    answers_at_the_second_try(family, id, [failed, whole], reason).await;
}

/// Runs a step whose first reply streams `failed partial` and breaks off for `reason`, and whose
/// second one is `second answer`. Each reports 11 tokens of input and 7 of output.
pub(super) async fn answers_at_the_second_try<F: WireFamily + 'static>(
    family: F,
    id: WireFamilyId,
    replies: [ScriptResponse; 2],
    reason: &str,
) {
    let server = ScriptedServer::start(replies.into()).await;
    let (run, events, waits) = run(family, id, &server).await;
    assert_eq!(run.finished.reason, RunFinishReason::Completed, "{reason}");
    assert_eq!(run.finished.retries_used, 1, "{reason}");
    let [failed, success] = *attempts(&run).as_slice() else {
        panic!("expected a failure and success in {reason}");
    };
    assert_failed_usage(failed);
    assert_eq!(success.step_id, failed.step_id);
    assert_eq!(success.outcome, "complete");
    assert_eq!(run.finished.usage.unwrap().input_tokens, Some(22));
    assert_eq!(waits.len(), 1);
    let bodies = server.request_bodies();
    assert_eq!(bodies.len(), 2);
    assert_eq!(bodies[0], bodies[1], "the retry sends the same step");
    let answers = run
        .records
        .iter()
        .filter_map(|record| match record {
            Record::Assistant(reply) => match reply.message.content.as_slice() {
                [ContentBlock::Text { text }] => Some(text.as_str()),
                _ => panic!("expected one text block"),
            },
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(answers, ["second answer"]);
    let partial = events.iter().position(|event| {
        matches!(event, OutputEvent::Display(DisplayEvent::TextDelta { delta, .. }) if delta == "failed partial")
    });
    let reset = events
        .iter()
        .position(|event| matches!(event, OutputEvent::Display(DisplayEvent::DisplayReset)));
    assert!(
        matches!((partial, reset), (Some(partial), Some(reset)) if partial < reset),
        "failed text streams before the ordinary retry reset"
    );
}

async fn exhausts_retries(reason: &str) {
    let id = WireFamilyId::Gemini;
    let server = ScriptedServer::start(vec![script_reply(id, reason, vec![]); MAX_ATTEMPTS]).await;
    let (run, _, waits) = run(Gemini, id, &server).await;
    assert_eq!(run.finished.reason, RunFinishReason::Error, "{reason}");
    assert_eq!(run.finished.retries_used as usize, MAX_ATTEMPTS - 1);
    assert_eq!(waits.len(), MAX_ATTEMPTS - 1);
    assert_eq!(server.request_bodies().len(), MAX_ATTEMPTS);
    let attempts = attempts(&run);
    assert_eq!(attempts.len(), MAX_ATTEMPTS);
    for attempt in attempts {
        assert_failed_usage(attempt);
    }
    let error = run.records.iter().find_map(|record| match record {
        Record::RunEnd(end) => end.error.as_ref(),
        _ => None,
    });
    let error: ProviderError = serde_json::from_value(error.expect("run error").parse()).unwrap();
    assert_eq!(error.class, ErrorClass::Transient);
    assert_eq!(error.provider_code.as_deref(), Some(reason));
}

macro_rules! check_finish_reason {
    ($group:ident, $reason:literal) => {
        mod $group {
            use super::*;

            #[tokio::test]
            async fn retry_completes_with_second_answer() {
                retries_then_answers(Gemini, WireFamilyId::Gemini, $reason).await;
            }

            #[tokio::test]
            async fn exhaustion_is_transient_with_provider_code() {
                exhausts_retries($reason).await;
            }
        }
    };
}

check_finish_reason!(malformed_function_call, "MALFORMED_FUNCTION_CALL");
check_finish_reason!(unexpected_tool_call, "UNEXPECTED_TOOL_CALL");
check_finish_reason!(too_many_tool_calls, "TOO_MANY_TOOL_CALLS");
check_finish_reason!(missing_thought_signature, "MISSING_THOUGHT_SIGNATURE");
check_finish_reason!(malformed_response, "MALFORMED_RESPONSE");
check_finish_reason!(no_image, "NO_IMAGE");

#[tokio::test]
async fn code_assist_retries_the_wrapped_failed_candidate() {
    retries_then_answers(
        GoogleCodeAssist,
        WireFamilyId::GoogleCodeAssist,
        "MALFORMED_FUNCTION_CALL",
    )
    .await;
}

#[tokio::test]
async fn a_valid_call_beside_the_failed_finish_reason_still_runs() {
    let id = WireFamilyId::Gemini;
    let reason = "MALFORMED_FUNCTION_CALL";
    let server = ScriptedServer::start(vec![
        script_reply(id, reason, vec![]),
        script_reply(
            id,
            reason,
            vec![json!({"functionCall": {"name": "lookup", "args": {"key": "item"}}})],
        ),
        script_reply(id, "STOP", vec![json!({"text": "finished after lookup"})]),
    ])
    .await;
    let (run, _, waits) = run(Gemini, id, &server).await;
    assert_eq!(run.finished.reason, RunFinishReason::Completed);
    assert_eq!(run.steps, 2, "the valid call must lead to a second step");
    assert_eq!(
        waits.len(),
        1,
        "only the candidate without a call needs retry"
    );
    assert_eq!(attempts(&run).len(), 3);
    assert!(run.records.iter().any(|record| matches!(
        record,
        Record::ToolReply(reply) if !reply.result.is_error
    )));
    let requests = server.request_bodies();
    assert_eq!(requests.len(), 3);
    let after_tool = std::str::from_utf8(&requests[2]).unwrap();
    assert!(after_tool.contains("functionResponse") && after_tool.contains("lookup ran"));
}
