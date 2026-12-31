//! A history page that goes back is read in steps from its newest end. It is the page that reading
//! its whole range from the oldest message makes.

use broca_protocol::content::{Message, Role};
use broca_session_store::backend::LocalBackend;
use broca_session_store::record::{CallFacts, TurnFacts};
use broca_session_store::session::{PageDirection, SealedPart};

use super::super::tag_map_tests::writer;
use super::sample::source::Import;
use super::*;
use crate::history::back::shrinking_ranges;

/// What `request` is answered in session `key`: the page, or the refusal as text.
async fn answer(side: &Side, key: &BindIdentity, request: &Value) -> Result<Value, String> {
    let request = serde_json::from_value(request.clone()).expect("a history request");
    let page = crate::history::read(&side.registry, key, &request).await;
    page.map_err(|error| format!("{error:?}"))
}

/// Refuses a `request` that isn't answered with the bytes that reading the whole range gives.
async fn same_page(side: &Side, key: &BindIdentity, request: &Value) {
    shrinking_ranges::USED.set(true);
    let expected = answer(side, key, request).await;
    shrinking_ranges::USED.set(false);
    let served = answer(side, key, request).await;
    let text = |answer: Result<Value, String>| answer.map(|page| page.to_string());
    let (expected, served) = (text(expected), text(served));
    // A page can be megabytes long, so a failure doesn't print it.
    assert!(served == expected, "{request}: {:?}", served.err());
}

/// Every page of `sizes` messages back from any message through `newest`, in both forms.
async fn same_pages(side: &Side, key: &BindIdentity, newest: u64, sizes: &[u64]) {
    for before in (2..=newest).map(Some).chain([None]) {
        for size in sizes {
            for form in ["raw", "display"] {
                let mut request = json!({"form": form, "limit": size, "include_sealed": true});
                if let Some(before) = before {
                    request["before_ordinal"] = json!(before);
                }
                same_page(side, key, &request).await;
            }
        }
    }
}

/// Begins session `name` after the chat's first part with the messages of `import`, which came
/// along with the chat. The chat's side names the new session afterwards.
async fn brought(chat: &mut Chat, name: &str, import: Import) {
    chat.side.key = chat::continuing(&chat.side, &chat.parts[..1], name).await;
    let ids = import.rows.iter();
    let ids = ids.map(|row| (row.facts.mid.clone(), row.facts.ordinal));
    let (records, media) = import.records();
    let mut session = writer(&chat.side).await;
    let receipt = import.receipt();
    let imported = session.append_import(&records, media, ids.collect(), &receipt);
    imported.await.unwrap();
    session.close().await.unwrap();
}

/// One message of plain text for each of `sizes`, that long, after the chat's first part.
fn texts(chat: &Chat, sizes: &[usize]) -> Import {
    let through = &chat.parts[0].part.through;
    let rows = sizes.len() as u64;
    let mut import = chat::plain(through.ordinal + 1, through.tag_checkpoint, rows, rows).remove(0);
    for (row, size) in import.rows.iter_mut().zip(sizes) {
        let text = "x".repeat(*size).into();
        row.message = Message::new(Role::User, vec![ContentBlock::Text { text }]);
    }
    import
}

/// Over a chat's borders, with messages that were never listed, tool turns that a step cuts, and
/// a caller that doesn't read closed rows.
#[test]
fn pages_back_over_a_chats_parts_are_those_of_the_whole_range() {
    on_a_large_stack("pages_back_over_a_chats_parts", || async {
        let chat = chat(vec![]).await;
        let (side, key) = (&chat.side, &chat.side.key);
        same_pages(side, key, chat.first() + 5, &[2, 5, 50]).await;
        for before in 2..=chat.first() + 1 {
            let request = json!({"before_ordinal": before, "limit": 50});
            same_page(side, key, &request).await;
            let request = json!({
                "before_ordinal": before, "limit": 50, "include_sealed": true, "max_bytes": 1500,
            });
            same_page(side, key, &request).await;
        }
    });
}

#[test]
fn earlier_part_pages_serve_the_active_chats_identity() {
    on_a_large_stack(
        "earlier_part_pages_serve_the_active_chats_identity",
        || async {
            let chat = chat(vec![]).await;
            let (side, key) = (&chat.side, &chat.side.key);
            let border = chat.first() - 1;
            let old_reference = chat.parts.last().unwrap().part.clone();
            assert_eq!(old_reference.through.ordinal, border);
            let previous = side.registry.head(key).await.unwrap();
            let identity =
                crate::store_actor::history_identity_tests::mark(&side.registry, key).await;
            let current = side.registry.head(key).await.unwrap();
            assert_eq!(current.incarnation, identity);
            assert_eq!(current.history_version, previous.history_version);
            assert_ne!(previous.incarnation, identity);
            for part in &chat.parts {
                assert_ne!(part.part.incarnation, previous.incarnation);
                assert_ne!(part.part.incarnation, identity);
            }

            let mut next = border - 1;
            for first in [border - 1, border + 1] {
                let mut request = SessionReadRequest::new(key.clone(), Some(next), Some(2));
                request.include_sealed = true;
                let page = side.registry.read(request).await.unwrap();
                let ordinals: Vec<_> = page
                    .messages
                    .iter()
                    .map(|message| message.ordinal)
                    .collect();
                assert_eq!(ordinals, [first, first + 1]);
                assert_eq!(page.incarnation, current.incarnation);
                assert_eq!(page.history_version, current.history_version);
                next = page.next_from_ordinal.unwrap();
            }

            for form in ["raw", "display"] {
                let mut request = json!({"from_ordinal": border - 1});
                for first in [border - 1, border + 1] {
                    request["form"] = json!(form);
                    request["limit"] = json!(2);
                    request["include_sealed"] = json!(true);
                    let page = history(side, key, request).await;
                    let ordinals: Vec<_> = by_number(&page, "messages")
                        .into_iter()
                        .map(|(ordinal, _)| ordinal)
                        .collect();
                    assert_eq!(ordinals, [first, first + 1]);
                    assert_eq!(page["incarnation"], current.incarnation);
                    assert_eq!(page["history_version"], current.history_version);
                    request = json!({"cursor": page["newer"]});
                }
            }

            let part = SealedPart::open(
                LocalBackend::new(chat.archives()),
                &chat::deployment(),
                &old_reference,
            )
            .await
            .unwrap();
            let entries = part
                .entries(border, PageDirection::Forward, 1)
                .await
                .unwrap();
            assert_eq!(part.reference(), &old_reference);
            assert_eq!(entries.len(), 1);
            assert_eq!(entries[0].ordinal, border);
        },
    );
}

/// A message that came along can name a call that was made long before it, with other replies in
/// between. The page names the call's key when it reaches back to the call, wherever its steps
/// are cut.
#[test]
fn a_step_names_a_call_that_its_page_holds() {
    on_a_large_stack("a_step_names_a_call_that_its_page_holds", || async {
        const ROWS: u64 = 20;
        let mut chat = chat(vec![]).await;
        let through = chat.parts[0].part.through.clone();
        let first = through.ordinal + 1;
        let mut import = chat::plain(first, through.tag_checkpoint, ROWS, ROWS).remove(0);
        let block = |value: Value| -> ContentBlock { serde_json::from_value(value).unwrap() };
        import.rows[1].message = Message::new(
            Role::Assistant,
            vec![block(json!({
                "type": "tool_call", "tool_call_id": "c", "tool_name": "read", "input": {},
            }))],
        );
        import.rows[1].turn = Some(TurnFacts {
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
        import.rows[2].message = Message::new(
            Role::Tool,
            vec![block(json!({
                "type": "tool_result", "tool_call_id": "c",
                "output": {"kind": "text", "text": "an answer"}, "is_error": false,
            }))],
        );
        let reply = block(json!({"type": "text", "text": "a reply"}));
        import.rows[9].message = Message::new(Role::Assistant, vec![reply]);
        for at in [3, ROWS - 1] {
            let facts = &mut import.rows[at as usize].facts;
            facts.delivery_mode = Some("tool_result".into());
            facts.delivery_tool_call_id = Some("c".into());
            let display = broca_protocol::json::Json::from_value(&json!({"part_keys": ["0"]}));
            facts.imported_display = Some(Box::new(display));
        }
        brought(&mut chat, "brought", import).await;

        let (side, key) = (&chat.side, &chat.side.key);
        let last = first + ROWS - 1;
        let page = answer(side, key, &json!({"limit": 50})).await.unwrap();
        let read = by_number(&page, "messages");
        assert_eq!(
            read.first().unwrap().0,
            first,
            "the page ends at the border"
        );
        let (at, carried) = read.last().unwrap();
        assert_eq!(*at, last);
        assert_eq!(carried["delivered_as"]["call_key"], "the/call", "{carried}");
        same_pages(side, key, last, &[3, 50]).await;
    });
}

/// Messages from a few bytes to more than a page: one that alone is larger than a page is served
/// whole, and one that no reply can carry refuses the page.
#[test]
fn pages_back_over_messages_of_every_size_are_those_of_the_whole_range() {
    on_a_large_stack("pages_back_over_messages_of_every_size", || async {
        let mut chat = chat(vec![]).await;
        let sizes = [
            20, 4_300_000, 30, 1_100_000, 3_300_000, 10, 900_000, 1_300_000, 1_000_000, 40, 50_000,
        ];
        let import = texts(&chat, &sizes);
        brought(&mut chat, "sizes", import).await;
        let (side, key) = (&chat.side, &chat.side.key);
        let first = chat.parts[0].part.through.ordinal + 1;
        // Back from each message, on pages that reach the one no reply can carry only when nothing
        // before it fills them.
        for (at, size) in (1..=sizes.len() as u64).zip([1, 2, 3, 2, 3, 3, 4, 5, 6, 7, 8]) {
            for form in ["raw", "display"] {
                let request = json!({"form": form, "before_ordinal": first + at, "limit": size});
                if at < sizes.len() as u64 {
                    same_page(side, key, &request).await;
                }
            }
        }
        same_page(side, key, &json!({"limit": 8})).await;
        let request = json!({"before_ordinal": first + 3, "limit": 3});
        let refused = answer(side, key, &request).await.unwrap_err();
        assert!(refused.contains("ReplyTooLarge"), "{refused}");
        let request = json!({"before_ordinal": first + 5, "limit": 1});
        let page = answer(side, key, &request).await.unwrap();
        assert_eq!(by_number(&page, "messages").len(), 1, "it is served whole");
    });
}

/// A message that no reply can carry refuses the page that reaches it. A page that newer messages
/// fill is served, though its limit covers that message too.
#[test]
fn a_message_too_large_for_a_reply_refuses_the_page_that_reaches_it() {
    on_a_large_stack("a_message_too_large_for_a_reply", || async {
        let mut chat = chat(vec![]).await;
        let import = texts(&chat, &[20, 4_300_000, 1_600_000, 1_700_000, 30]);
        brought(&mut chat, "too-large", import).await;
        let (side, key) = (&chat.side, &chat.side.key);
        let first = chat.parts[0].part.through.ordinal + 1;
        let page = answer(side, key, &json!({})).await.unwrap();
        let read: Vec<u64> = by_number(&page, "messages").iter().map(|at| at.0).collect();
        assert_eq!(read, [first + 3, first + 4]);
        let request = json!({"cursor": page["older"]});
        let refused = answer(side, key, &request).await.unwrap_err();
        let named = format!("ordinal: {}", first + 1);
        assert!(
            refused.contains("ReplyTooLarge") && refused.contains(&named),
            "{refused}"
        );
    });
}

/// A page builds each of its messages once, and none before the one that shows it is full.
#[test]
fn a_page_back_builds_no_message_twice() {
    on_a_large_stack("a_page_back_builds_no_message_twice", || async {
        let mut chat = chat(vec![]).await;
        let import = texts(&chat, &[200_000; 60]);
        brought(&mut chat, "large", import).await;
        let (side, key) = (&chat.side, &chat.side.key);
        let built = || crate::store_read::PAGE_MESSAGES_BUILT.with(|count| count.replace(0));
        built();
        let page = answer(side, key, &json!({"limit": 60})).await.unwrap();
        let built = built();
        let served = by_number(&page, "messages").len();
        assert_eq!(served, 15);
        assert_eq!(built, served + 1);
    });
}
