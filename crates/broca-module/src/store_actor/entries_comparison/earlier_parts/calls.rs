//! Part numbers that a tool call of an earlier part asks for, and what a closed row that belongs to
//! a call is read with.

use broca_protocol::content::{Message, Role};
use broca_session_store::head::EarlierPart;
use broca_session_store::record::{CallFacts, TurnFacts};
use cortexkit_role_llm_runner::errors::{UNKNOWN_CALL, UNKNOWN_TAG};

use super::named::{code, tag_read};
use super::references::{first_run, of_a_later_store};
use super::*;

/// The key of the first call that message `ordinal` made.
async fn call_key(side: &Side, key: &BindIdentity, ordinal: u64) -> String {
    let read = read_one(side, key, ordinal).await;
    let call = read["tool_times"][0]["call_key"].as_str();
    call.unwrap_or_else(|| panic!("{read}")).to_owned()
}

/// What another runner's request showed isn't known, so its call can prove no number as shown,
/// whichever part the number is in. Only a read with the history window finds it.
#[test]
fn a_call_of_a_closed_row_proves_no_number() {
    on_a_large_stack("a_call_of_a_closed_row_proves_no_number", || async {
        let chat = chat(vec![]).await;
        let (side, key) = (&chat.side, &chat.side.key);
        // The call that moved into the first archive, and the sample's last.
        let moved = call_key(side, key, chat.held(1).start() + 3).await;
        for call in [moved.as_str(), "write/1"] {
            for number in 1..=chat.parts[2].part.through.tag_checkpoint {
                let shown = tag_read(side, key, number, call, false).await;
                assert_eq!(code(&shown.unwrap_err()), UNKNOWN_TAG, "{number}, {call}");
            }
            for number in [1, 5, chat.parts[1].part.tag_before + 1] {
                let held = tag_read(side, key, number, call, true).await;
                assert!(held.is_ok(), "{number}, {call}: {held:?}");
            }
        }
    });
}

/// Two messages of a part made calls with one key, so the key doesn't say which request is meant.
/// It is refused like a key that nobody has, and the part's other calls are found.
#[test]
fn a_key_that_two_messages_share_names_no_call() {
    on_a_large_stack("a_key_that_two_messages_share_names_no_call", || async {
        let mut chat = chat(vec![text_step("c1", "Done.")]).await;
        let before = &chat.parts[0].part;
        let mut rows = chat::shifted_sample(before);
        let asking = rows[0].rows[4].turn.as_mut().unwrap();
        assert_eq!(asking.calls[0].call_key, "ask/1");
        asking.calls[0].call_key = "look/1".into();
        let twice = chat::archive(&chat.archives(), "twice", before, rows).await;
        let parts = [chat.parts[0].clone(), twice];
        chat.side.key = chat::continuing(&chat.side, &parts, "s3").await;
        let (side, key) = (&chat.side, &chat.side.key);
        first_run(side, "x1", "go on", compacting_manifest(true)).await;
        for history in [true, false] {
            let shared = tag_read(side, key, 1, "look/1", history).await;
            assert_eq!(code(&shared.unwrap_err()), UNKNOWN_CALL, "{history}");
        }
        for call in ["look/2", "read/1"] {
            let found = tag_read(side, key, 1, call, true).await.unwrap();
            assert_eq!(found["entry"]["ordinal"], 1, "{call}");
        }
        chat.side.key = chat.old.clone();
    });
}

/// A part's session can hold the dispatch of a call whose message lies after the part. The call is
/// then the next part's, and while that one can't be read, nobody knows the call to be gone.
#[test]
fn a_call_after_a_part_is_the_next_parts() {
    on_a_large_stack("a_call_after_a_part_is_the_next_parts", || async {
        let steps = vec![text_step("c1", "Done."), text_step("c2", "Done.")];
        let mut chat = chat(steps).await;
        let call = call_key(&chat.side, &chat.old, 4).await;
        let own = EarlierPart {
            store: crate::chat_parts::OWN_STORE.into(),
            part: chat::part_through(&chat.side, &chat.parts[0].part, 3).await,
        };
        chat.side.key = chat.old.clone();
        let rest = chat::moved_rows_of(&chat.side, 4, 2).await;
        let rest = chat::archive(&chat.archives(), "rest", &own.part, vec![rest]).await;
        for (name, rest, readable) in [
            ("readable", rest.clone(), true),
            ("unreadable", of_a_later_store(&rest), false),
        ] {
            chat.side.key = chat::continuing(&chat.side, &[own.clone(), rest], name).await;
            let (side, key) = (&chat.side, &chat.side.key);
            first_run(side, name, "go on", compacting_manifest(true)).await;
            let answer = tag_read(side, key, 1, &call, true).await;
            if readable {
                assert_eq!(answer.unwrap()["entry"]["ordinal"], 1);
                continue;
            }
            match answer.unwrap_err() {
                ServeError::SealedPartUnreadable { through, .. } => {
                    assert_eq!(through.ordinal, 5);
                }
                other => panic!("{other:?}"),
            }
        }
        chat.side.key = chat.old.clone();
    });
}

/// A number can name what a host wrote into a message, and the answer says so, with the host's
/// code when the row has one: such words are nobody's to cite.
#[test]
fn a_number_on_a_hosts_words_says_so() {
    on_a_large_stack("a_number_on_a_hosts_words_says_so", || async {
        let mut chat = chat(vec![tool_step("c1"), text_step("c2", "Read it.")]).await;
        let before = &chat.parts[0].part;
        let (first, numbers) = (before.through.ordinal + 1, before.through.tag_checkpoint);
        let mut rows = chat::plain(first, numbers, 3, 3);
        for (at, host) in [
            (1, json!({"part": "0"})),
            (2, json!({"part": "0", "host_code": "answer_prefix"})),
        ] {
            let display = broca_protocol::json::Json::from_value(&json!({"host_parts": [host]}));
            rows[0].rows[at].facts.imported_display = Some(Box::new(display));
        }
        let host = chat::archive(&chat.archives(), "host", before, rows).await;
        let parts = [chat.parts[0].clone(), host];
        chat.side.key = chat::continuing(&chat.side, &parts, "s3").await;
        let (side, key) = (&chat.side, &chat.side.key);
        first_run(side, "x1", "read a", compacting_manifest(true)).await;
        let call = call_key(side, key, first + 4).await;
        for (at, host, host_code) in [
            (0, Value::Null, Value::Null),
            (1, json!(true), Value::Null),
            (2, json!(true), json!("answer_prefix")),
        ] {
            let answer = tag_read(side, key, numbers + 1 + at, &call, true).await;
            let answer = answer.unwrap();
            assert_eq!(answer["entry"]["ordinal"], first + at);
            assert_eq!(answer["host"], host, "{answer}");
            assert_eq!(answer["host_code"], host_code, "{answer}");
        }
        chat.side.key = chat.old.clone();
    });
}

/// A message that went out with a tool's result names the call that carried it, however far the
/// call lies before the page.
#[test]
fn a_page_after_a_call_still_names_it() {
    on_a_large_stack("a_page_after_a_call_still_names_it", || async {
        const ROWS: u64 = 40;
        let mut chat = chat(vec![]).await;
        let before = &chat.parts[0].part;
        let first = before.through.ordinal + 1;
        let mut rows = chat::plain(first, before.through.tag_checkpoint, ROWS, ROWS);
        let rows_of = &mut rows[0].rows;
        let block = |value: Value| -> ContentBlock { serde_json::from_value(value).unwrap() };
        rows_of[1].message = Message::new(
            Role::Assistant,
            vec![block(json!({
                "type": "tool_call", "tool_call_id": "c", "tool_name": "read", "input": {},
            }))],
        );
        rows_of[1].turn = Some(TurnFacts {
            ordinal: first + 1,
            calls: vec![CallFacts {
                tool_call_id: broca_protocol::ToolCallId("c".into()),
                call_key: "the/call".into(),
                schema_pin: None,
                carrier: Some("a-runner".into()),
                dispatched_to: None,
                dispatched_at_ms: None,
                finished_at_ms: None,
                unanswered: None,
                tool_route: None,
                display_fact: None,
            }],
        });
        rows_of[2].message = Message::new(
            Role::Tool,
            vec![block(json!({
                "type": "tool_result", "tool_call_id": "c",
                "output": {"kind": "text", "text": "an answer"}, "is_error": false,
            }))],
        );
        // One right after the result, and one that no single step back reaches the call from.
        let carried = [3, ROWS - 1];
        for at in carried {
            let facts = &mut rows_of[at as usize].facts;
            facts.delivery_mode = Some("tool_result".into());
            facts.delivery_tool_call_id = Some("c".into());
        }
        let part = chat::archive(&chat.archives(), "carried", before, rows).await;
        let parts = [chat.parts[0].clone(), part];
        let key = &chat::started(&mut chat, &parts, "s3").await;
        let side = &chat.side;
        for at in carried {
            let ordinal = first + at;
            let read = read_one(side, key, ordinal).await;
            assert_eq!(read["message"]["content"][0]["text"], format!("line {at}"));
            assert_eq!(read["delivered_as"]["call_key"], "the/call", "{read}");
            let mid = json!({"by": "mids", "mids": [read["mid"]]});
            let page = entries(side, key, mid).await.unwrap();
            assert_eq!(by_number(&page, "entries")[0].0, ordinal);
        }
    });
}
