//! The contract's samples of the end-of-turn word, served by this module's own readers.

use super::*;
use broca_protocol::turn_end_stamp::{stored, TurnEndStamp};
use broca_session_store::{
    backend::{MemoryBackend, SessionAddr},
    head::SessionTriple,
    keys::DeploymentKey,
    record::Record,
    synthetic::{Runs, Shape},
};
use serde_json::{json, Value};

/// A chat of one message and its reply, stored as `sample` describes the reply.
async fn chat(sample: &Value) -> Session<MemoryBackend> {
    let triple = SessionTriple {
        project_root: "/project".into(),
        harness: "test".into(),
        session: "end-of-turn-word".into(),
    };
    let addr = SessionAddr("0123456789abcdef".into());
    let key = DeploymentKey::new(1, &[7; 32]);
    let mut session = Session::create(MemoryBackend::default(), addr, triple, &key, true)
        .await
        .unwrap();
    let mut runs = Runs::new(&Shape::production(0), 0);
    let batches = [runs.start("r1"), runs.finish("r1", 1)].concat();
    for mut batch in batches {
        let mut is_reply = false;
        for record in &mut batch {
            match record {
                Record::Assistant(reply) => {
                    is_reply = true;
                    let text = sample.pointer("/text").or(sample.pointer("/message/text"));
                    std::sync::Arc::make_mut(&mut reply.message).content =
                        vec![broca_protocol::ContentBlock::Text {
                            text: text.unwrap().as_str().unwrap().into(),
                        }];
                }
                Record::EntryFacts(facts) if is_reply => {
                    let facts = std::sync::Arc::make_mut(facts);
                    let method = sample.get("reply_method").and_then(Value::as_str);
                    facts.reply_method = method.map(Into::into);
                    facts.turn_end_word = sample.get("turn_end_word").map(|word| {
                        let stamp: TurnEndStamp = serde_json::from_value(word.clone()).unwrap();
                        stored(&stamp).into()
                    });
                }
                _ => {}
            }
        }
        session.append(&batch, true).await.unwrap();
    }
    session
}

async fn page(
    session: &Session<MemoryBackend>,
    asked: bool,
) -> Vec<broca_wire::SessionReadMessage> {
    let key = broca_protocol::BindIdentity::new("/project", "test", "end-of-turn-word");
    let mut request = crate::serve::SessionReadRequest::new(key, None, None);
    request.include_reply_method = asked;
    request.include_turn_end_word = asked;
    let parts = broca_session_loop::parts::MemoryParts::default();
    let page = serve_view(session, &parts, &request).await.unwrap();
    page.messages
}

#[tokio::test]
async fn stored_replies_are_read_and_shown_as_the_contracts_samples() {
    let file = cortexkit_role_llm_runner::vectors::file("turn-end-stamp.json").unwrap();
    let samples: Value = serde_json::from_str(file).unwrap();
    let mut seen = 0;
    for (group, member) in [("read_entries", "entry"), ("display_rows", "row")] {
        for case in samples[group].as_array().unwrap() {
            let sample = &case[member];
            let session = chat(sample).await;
            let messages = page(&session, true).await;
            let [prompt, reply] = messages.as_slice() else {
                panic!("a message and its reply: {messages:?}");
            };
            let read = json!(reply);
            assert_eq!(read["role"], "assistant");
            assert_eq!(read.get("turn_end_word"), sample.get("turn_end_word"));
            assert_eq!(read["message"].get("turn_end_word"), None);
            assert_eq!(json!(prompt).get("turn_end_word"), None);

            let row = json!(crate::history::display_row(reply, false, None));
            for name in ["role", "text", "reply_method", "turn_end_word"] {
                let sampled = sample.get(name).or_else(|| sample["message"].get(name));
                assert_eq!(row.get(name), sampled, "{name} of {}", case["name"]);
            }
            let row = json!(crate::history::display_row(prompt, false, None));
            assert_eq!(row.get("turn_end_word"), None);

            // Who doesn't ask gets the bytes of a chat that never had a stamp.
            let mut unstamped = sample.clone();
            for name in ["reply_method", "turn_end_word"] {
                unstamped.as_object_mut().unwrap().remove(name);
            }
            let unstamped = page(&chat(&unstamped).await, false).await;
            assert_eq!(
                serde_json::to_vec(&page(&session, false).await).unwrap(),
                serde_json::to_vec(&unstamped).unwrap()
            );
            seen += 1;
        }
    }
    assert_eq!(seen, 6);
}
