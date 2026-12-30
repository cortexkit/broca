//! Whole runs on OpenAI Chat replies that give two tool calls the same id.

use super::gemini_finish::run;
use super::*;
use broca_protocol::caller::RunFinishReason;
use broca_session_store::record::Record;
use serde_json::json;

fn reply(deltas: &[Value], reason: &str) -> ScriptResponse {
    let mut body = String::new();
    for delta in deltas {
        let chunk = json!({"id": "c1", "choices": [{"index": 0, "delta": delta}]});
        body.push_str(&format!("data: {chunk}\n\n"));
    }
    let end = json!({"id": "c1", "choices": [{"index": 0, "delta": {}, "finish_reason": reason}]});
    body.push_str(&format!("data: {end}\n\ndata: [DONE]\n\n"));
    ScriptResponse::Http {
        status: 200,
        headers: Vec::new(),
        body: body.leak().as_bytes(),
    }
}

/// The name and arguments of every call the replies made, and the result of each.
fn calls_and_results(records: &[Record]) -> (Vec<(String, Value)>, Vec<String>) {
    let calls = records
        .iter()
        .filter_map(|record| match record {
            Record::Assistant(reply) => Some(&reply.message.content),
            _ => None,
        })
        .flatten()
        .filter_map(|block| match block {
            ContentBlock::ToolCall(call) => Some((call.tool_name.clone(), call.input.parse())),
            _ => None,
        })
        .collect();
    let results = records
        .iter()
        .filter_map(|record| match record {
            Record::ToolReply(reply) => Some(serde_json::to_string(&reply.result).unwrap()),
            _ => None,
        })
        .collect();
    (calls, results)
}

fn call(index: u64, name: &str, arguments: &str) -> Value {
    json!({"index": index, "id": "x", "type": "function",
        "function": {"name": name, "arguments": arguments}})
}

/// The first of two calls with one id runs with its own name and arguments, and the second is
/// answered with an error. The provider may stream them together or one after the other, give both
/// one index, or give the same tool twice.
#[tokio::test]
async fn the_first_of_two_calls_with_one_id_runs_and_the_second_does_not() {
    let first = call(0, "lookup", r#"{"key":"item"}"#);
    let seconds = [
        call(1, "preview", ""),
        call(1, "preview", "{}"),
        call(0, "preview", ""),
        call(1, "lookup", r#"{"key":"other"}"#),
        call(0, "lookup", r#"{"key":"other"}"#),
    ];
    for second in seconds {
        for together in [true, false] {
            let deltas = if together {
                vec![json!({"tool_calls": [first, second]})]
            } else {
                vec![
                    json!({"tool_calls": [first]}),
                    json!({"tool_calls": [second]}),
                ]
            };
            let server = ScriptedServer::start(vec![
                reply(&deltas, "tool_calls"),
                reply(&[json!({"content": "done"})], "stop"),
            ])
            .await;
            let (run, _, waits) = run(OpenAiChat, WireFamilyId::OpenAiChat, &server).await;
            assert_eq!(run.finished.reason, RunFinishReason::Completed, "{second}");
            assert!(waits.is_empty(), "{second}");

            let (calls, results) = calls_and_results(&run.records);
            let name = second["function"]["name"].as_str().unwrap().to_owned();
            let arguments = second["function"]["arguments"].as_str().unwrap();
            let input = serde_json::from_str(arguments).unwrap_or(json!({}));
            let expected = [("lookup".to_owned(), json!({"key": "item"})), (name, input)];
            assert_eq!(calls, expected, "{second}");

            let [ran, refused] = results.as_slice() else {
                panic!("{second}: {results:?}");
            };
            assert!(ran.contains("lookup ran"), "{second}: {ran}");
            assert!(
                refused.contains("duplicate tool_call_id"),
                "{second}: {refused}"
            );
        }
    }
}

/// Two calls of one tool under one id start before either has arguments, in one list or one after
/// the other. Each gets only the arguments that come under its index, so the call that runs is the
/// one the model made.
#[tokio::test]
async fn two_calls_that_start_without_arguments_keep_their_own() {
    let one_list = [json!({"tool_calls": [call(0, "lookup", ""), call(1, "lookup", "")]})];
    let one_by_one = [0, 1].map(|index| json!({"tool_calls": [call(index, "lookup", "")]}));
    keeps_their_own_arguments(&one_list).await;
    keeps_their_own_arguments(&one_by_one).await;
}

/// `starts` are the deltas that start both calls.
async fn keeps_their_own_arguments(starts: &[Value]) {
    let piece = |index: u64, id: bool, arguments: &str| {
        let mut piece = json!({"index": index, "function": {"arguments": arguments}});
        if id {
            piece["id"] = json!("x");
        }
        piece
    };
    let first = r#"{"key":"item"}"#;
    let second = r#"{"key":"other"}"#;
    for id in [true, false] {
        // The arguments come in pieces, the second call's first.
        let apart = vec![
            json!({"tool_calls": [piece(1, id, &second[..8])]}),
            json!({"tool_calls": [piece(0, id, first)]}),
            json!({"tool_calls": [piece(1, id, &second[8..])]}),
        ];
        let together = vec![json!({"tool_calls": [piece(0, id, first), piece(1, id, second)]})];
        // The first call has no arguments. It must not get those of the second.
        let empty_first = vec![json!({"tool_calls": [piece(1, id, second)]})];
        for (deltas, expected) in [
            (apart, json!({"key": "item"})),
            (together, json!({"key": "item"})),
            (empty_first, json!({})),
        ] {
            let deltas = [starts, &deltas].concat();
            let server = ScriptedServer::start(vec![
                reply(&deltas, "tool_calls"),
                reply(&[json!({"content": "done"})], "stop"),
            ])
            .await;
            let (run, _, _) = run(OpenAiChat, WireFamilyId::OpenAiChat, &server).await;
            assert_eq!(
                run.finished.reason,
                RunFinishReason::Completed,
                "{deltas:?}"
            );
            let (calls, results) = calls_and_results(&run.records);
            assert_eq!(
                calls,
                [
                    ("lookup".to_owned(), expected),
                    ("lookup".to_owned(), json!({"key": "other"})),
                ],
                "{deltas:?}"
            );
            let [_, refused] = results.as_slice() else {
                panic!("{deltas:?}: {results:?}");
            };
            assert!(
                refused.contains("duplicate tool_call_id"),
                "{deltas:?}: {refused}"
            );
        }
    }
}
