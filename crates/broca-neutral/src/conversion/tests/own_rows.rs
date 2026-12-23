//! Results in rows of their own: the model finds every result, and the source's messages come
//! back as they were.

use cortexkit_role_compaction::move_list::{
    self, EntryRef, MoveContext, MoveList, MoveRow, SourceEntry, SourcePart,
};
use cortexkit_role_compaction::read::{Cursor, SessionRef};
use cortexkit_role_compaction::rules::{EditCost, ProviderRules, SignedParts};
use cortexkit_role_compaction::setup::ModelRef;
use cortexkit_role_compaction::SealedThrough;

use super::generated::{chat, seen, Dice};
use super::*;
use crate::{restore, restore_source, BlockPlace, Converted, NewCallId};

pub(super) fn own_rows(
    messages: Vec<NeutralMessage>,
    first: u64,
    tag_before: u64,
) -> Result<Converted, ConvertError> {
    let options = Options {
        first,
        tag_before,
        results: Results::OwnRow {
            id: &mut |row, mid| format!("results-{row}-{mid}"),
        },
        signatures: Signatures::Drop,
        unstored: Unstored::Refuse,
    };
    convert(messages, options)
}

/// Convert, and check that the source's messages come back.
fn back(messages: Vec<NeutralMessage>) -> Converted {
    let expected: Vec<_> = messages
        .iter()
        .map(|message| normalize(message.clone()).unwrap())
        .collect();
    let page = own_rows(messages, 1, 0).unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(restore_source(&page.rows, &page.places).unwrap(), expected);
    page
}

fn mids(page: &Converted) -> Vec<&str> {
    page.rows.iter().map(|row| row.facts.mid.as_str()).collect()
}

fn at(row: u64, block: usize) -> BlockPlace {
    BlockPlace { row, block }
}

/// The list by which a compaction provider follows its edits into the new session.
pub(super) fn move_list(page: &Converted) -> MoveList {
    let places = &page.places.messages;
    let rows = restore(&page.rows).unwrap().into_iter().map(|row| {
        let listed = places
            .iter()
            .filter(|place| place.listed_with == row.entry.ordinal);
        let sources = listed.map(|place| {
            let parts = place.parts.iter().map(|part| {
                // A part that was left out is named with nothing to point to.
                let block = part.block.map(|block| {
                    assert_eq!(block.row, row.entry.ordinal);
                    block.block.to_string()
                });
                SourcePart::new(&part.part, Vec::from_iter(block))
            });
            SourceEntry::new(EntryRef::new(place.source, &place.mid), parts.collect())
        });
        let sources: Vec<_> = sources.collect();
        MoveRow::new(row.entry, (!sources.is_empty()).then_some(sources))
    });
    let rows: Vec<_> = rows.collect();
    let newest = &rows.last().unwrap().entry;
    let newest: Cursor = serde_json::from_value(json!({
        "ordinal": newest.ordinal, "mid": newest.mid, "digest": newest.digest,
    }))
    .unwrap();
    let last = places.last().unwrap();
    MoveList::new(
        MoveContext {
            session: SessionRef::new("runner", "harness", "new"),
            source_harness: "harness".into(),
            source_session: "old".into(),
            preset: "preset".into(),
            project: None,
            model: ModelRef::new("provider", "model"),
            context_window: 8192,
            output_reserve: 1024,
            rules: ProviderRules::new(SignedParts::None, EditCost::Suffix),
            now: 700,
            tag_floor: None,
        },
        SealedThrough::new(places[0].source - 1, "border", 0),
        EntryRef::new(last.source, &last.mid),
        newest,
        rows,
    )
}

/// A reply with two answered calls, the second one with a picture in its result, and words
/// around them.
fn reply_with_results() -> NeutralMessage {
    let mut reply = full_reply();
    let file = FileMedia::inline("application/pdf", None);
    let shown = done("lookup-3", "seen")
        .with_attachments(vec![Attachment::new("shot", AttachmentItem::File(file))]);
    reply.entry.parts.push(call("4", shown).with_tag(9));
    reply.entry.parts.push(text("5", "Done.").with_tag(10));
    reply.media.push(Medium {
        part: "4".into(),
        attachment: Some("shot".into()),
        mime: "application/pdf".into(),
        bytes: b"%PDF".to_vec().into(),
    });
    let keys: Vec<_> = (0..6).map(|key| key.to_string()).collect();
    let orders = keys.iter().zip([0, 2, 3, 9, 10, 11]);
    let orders = orders.map(|(part, order)| json!({"part": part, "order": order}));
    let orders: Vec<_> = orders.collect();
    set(
        &mut reply,
        json!({"part_orders": orders,
            "host_parts": [{"part": "5", "host_code": "server_fallback"}]}),
    );
    let calls = reply.facts["tool_calls"].as_array_mut().unwrap();
    calls.push(item("lookup-3", json!({"call_key": "k-3"})));
    reply
}

#[test]
fn a_reply_gives_its_results_to_the_row_after_it() {
    let next = row(2, 10, Role::User, vec![text("0", "thanks").with_tag(11)]);
    let page = back(vec![reply_with_results(), next]);
    let shape: Vec<_> = page
        .rows
        .iter()
        .map(|row| (row.message.role, kinds(row)))
        .collect();
    assert_eq!(
        shape,
        [
            (
                StoredRole::Assistant,
                vec!["reasoning", "text", "call", "call", "call", "text"]
            ),
            (StoredRole::Tool, vec!["result", "result"]),
            (StoredRole::User, vec!["text"]),
        ]
    );
    assert_eq!(mids(&page), ["m1-x", "results-2-m1-x", "m2-x"]);

    let reply = &page.places.messages[0];
    assert_eq!(
        (reply.row, reply.added_row, reply.listed_with),
        (Some(1), Some(2), 1)
    );
    let places: Vec<_> = reply
        .parts
        .iter()
        .map(|part| (part.block.unwrap(), part.result, part.tag))
        .collect();
    assert_eq!(
        places,
        [
            (at(1, 0), None, None),
            (at(1, 1), None, Some(5)),
            (at(1, 2), Some(at(2, 0)), Some(6)),
            (at(1, 3), None, Some(8)),
            (at(1, 4), Some(at(2, 1)), Some(9)),
            (at(1, 5), None, Some(10)),
        ]
    );
    assert_eq!(page.places.messages[1].row, Some(3));
    assert_eq!(page.tag_through, 11);

    // Facts that name a part use its new position, and a result took its notices and files along.
    let stored = marks(&page.rows[0]);
    assert_eq!(stored["part_numbers"], json!([null, 5, 6, 8, 9, 10]));
    assert_eq!(stored["host_parts"][0]["part"], "5");
    assert_eq!(stored["part_orders"][4], json!({"part": "4", "order": 10}));
    let results = &page.rows[1];
    assert_eq!(results.facts.tag_base, 10);
    assert_eq!(results.media[0].block, 1);
    assert_eq!(results.facts.notices.len(), 2);
    assert!(results.facts.notices.iter().all(|notice| notice.part == 0));
    assert!(page.rows[0].facts.notices.is_empty());
    let keys = &page.rows[0].turn.as_ref().unwrap().calls;
    let keys: Vec<_> = keys.iter().map(|call| call.call_key.as_str()).collect();
    assert_eq!(keys, ["k-1", "k-2", "k-3"]);
    // The results' row ends the run now.
    assert_eq!(stored["run"]["final"], false);
    let shown = marks(results);
    assert_eq!(
        shown["run"],
        json!({"run_id": "run-1", "episode": "1", "final": true})
    );
    assert_eq!(results.facts.written_at_ms, Some(501));
    // They were there when the host was done with the reply, if that was later.
    let mut slow = reply_with_results();
    set(&mut slow, json!({"completed_at": 640}));
    let slow = back(vec![slow]);
    let times = slow.rows.iter().map(|row| row.facts.written_at_ms);
    assert_eq!(times.collect::<Vec<_>>(), [Some(501), Some(640)]);

    // From the rows alone, the results are those of an earlier message.
    let read = restore(&page.rows).unwrap();
    assert!(!read[0].results_inline);
    assert_eq!(
        read[1].results,
        [place(1, "lookup-1", 0), place(1, "lookup-3", 1)]
    );
}

#[test]
fn texts_that_rode_on_a_result_are_answered_for_the_model() {
    let mut reply = reply_with_results();
    let PartBody::Tool(tool) = &mut reply.entry.parts[2].body else {
        unreachable!()
    };
    let sent = Delivered::new("example-module", "a reminder")
        .with_send_id("s-1")
        .with_template("remind");
    tool.delivered_mut()[0] = sent.clone();
    let page = back(vec![reply]);
    let rides: Vec<_> = page
        .rides
        .iter()
        .map(|ride| {
            (
                ride.part.as_str(),
                ride.call_id.as_str(),
                ride.call,
                ride.result,
                ride.index,
            )
        })
        .collect();
    assert_eq!(
        rides,
        [
            ("2", "lookup-1", at(1, 2), at(2, 0), 0),
            ("2", "lookup-1", at(1, 2), at(2, 0), 1),
        ]
    );
    assert_eq!(page.rides[0].sent, sent);
    assert_eq!(page.rides[0].notice.as_ref().unwrap()["send_id"], "s-1");
    assert_eq!(page.rides[0].notice.as_ref().unwrap()["call_key"], "k-1");
    assert_eq!(page.rides[1].sent.text.as_ref().unwrap().as_str(), "a note");
    assert_eq!(
        page.rides[1].notice.as_ref().unwrap()["delivered_as"],
        "turn_system"
    );
}

/// Two calls, a person's words around the second one's result, and the first one's result after
/// them. A request reads results up to the first row without any, so the words come last.
#[test]
fn words_wait_for_every_result_of_their_turn() {
    let reply = row(
        1,
        0,
        Role::Assistant,
        vec![
            call("a", done("a", "one")).with_tag(1),
            call("b", done("b", "two")).with_tag(2),
        ],
    );
    let words = vec![
        text("0", "first").with_tag(3),
        text("2", "last").with_tag(4),
    ];
    let mut mixed = row(2, 2, Role::User, words);
    mixed.results = vec![place(1, "b", 1)];
    set(
        &mut mixed,
        json!({"sender": "example-module", "send_id": "s", "part_keys": ["0", "1", "2"],
            "run": {"run_id": "run-1", "episode": "1", "final": true}}),
    );
    let mut later = row(3, 7, Role::User, Vec::new());
    later.results = vec![place(1, "a", 0)];
    let after = row(4, 7, Role::User, vec![text("0", "next").with_tag(8)]);

    // Without the later result, only one row is added.
    let mut alone = reply.clone();
    alone.entry.parts.remove(0);
    alone.entry.parts[0].tag = Some(1);
    let page = back(vec![alone, mixed.clone()]);
    assert_eq!(mids(&page), ["m1-x", "results-2-m2-x", "m2-x"]);
    assert_eq!(move_list::check(&move_list(&page)), Ok(()));

    let page = back(vec![reply, mixed, later, after]);
    let shape: Vec<_> = page
        .rows
        .iter()
        .map(|row| (row.message.role, kinds(row)))
        .collect();
    assert_eq!(
        shape,
        [
            (StoredRole::Assistant, vec!["call", "call"]),
            (StoredRole::Tool, vec!["result"]),
            (StoredRole::Tool, vec!["result"]),
            (StoredRole::User, vec!["text", "text"]),
            (StoredRole::User, vec!["text"]),
        ]
    );
    assert_eq!(
        mids(&page),
        ["m1-x", "results-2-m2-x", "results-3-m3-x", "m2-x", "m4-x"]
    );
    let places = &page.places.messages;
    let rows: Vec<_> = places
        .iter()
        .map(|place| (place.row, place.added_row, place.listed_with))
        .collect();
    assert_eq!(
        rows,
        [
            (Some(1), None, 1),
            (Some(4), Some(2), 4),
            (None, Some(3), 4),
            (Some(5), None, 5),
        ]
    );
    assert_eq!(
        (places[1].results[0].index, places[1].results[0].block),
        (1, at(2, 0))
    );
    assert_eq!(places[2].results[0].block, at(3, 0));
    assert_eq!(places[0].parts[0].result, Some(at(3, 0)));
    assert_eq!(places[2].tag_base, Some(7));
    // The words end the run, and not the results that now stand before them.
    let ends = |row: &Row| marks(row)["run"]["final"].clone();
    assert_eq!(ends(&page.rows[1]), json!(false));
    assert_eq!(ends(&page.rows[3]), json!(true));
    // The person's facts stay with the person's words.
    assert_eq!(page.rows[1].facts.sender, None);
    assert_eq!(page.rows[3].facts.send_id.as_deref(), Some("s"));
    assert_eq!(page.rows[2].facts.tag_base, 2);

    let list = move_list(&page);
    assert_eq!(move_list::check(&list), Ok(()));
    let named: Vec<Option<Vec<u64>>> = list
        .messages
        .iter()
        .map(|row| {
            Some(
                row.source
                    .as_ref()?
                    .iter()
                    .map(|entry| entry.ordinal)
                    .collect(),
            )
        })
        .collect();
    assert_eq!(
        named,
        [Some(vec![1]), None, None, Some(vec![2, 3]), Some(vec![4])]
    );
    // Naming each message with its own row instead would go back from message 3 to 2.
    let mut crossed = list.clone();
    let moved = crossed.messages[3].source.as_mut().unwrap().remove(1);
    crossed.messages[2].source = Some(vec![moved]);
    let words = crossed.messages[3].source.clone().unwrap();
    crossed.messages[1].source = Some(vec![SourceEntry::new(EntryRef::new(2, "m2-x"), Vec::new())]);
    assert_eq!(words[0].ordinal, 2);
    assert_eq!(
        move_list::check(&crossed),
        Err(move_list::CheckError::SourceIncomplete { row: Some(3) })
    );
}

#[test]
fn a_repeated_call_id_gets_a_free_one_and_its_key_stays() {
    let mut reply = row(
        1,
        0,
        Role::Assistant,
        vec![
            call("0", done("same", "one")).with_tag(1),
            call("1", running("same")).with_tag(2),
            call("2", done("same", "three")).with_tag(3),
        ],
    );
    reply.results_inline = true;
    let calls = ["k-1", "k-2", "k-3"];
    let calls = calls.map(|key| item("same", json!({"call_key": key})));
    set(&mut reply, json!({"tool_calls": calls}));
    // This call already has the id that the reply's second call would get.
    let other = row(
        2,
        3,
        Role::Assistant,
        vec![call("same-2", running("same-2")).with_tag(4)],
    );
    let page = back(vec![reply.clone(), other.clone()]);
    let new = |part: &str, new: &str| NewCallId {
        source: 1,
        part: part.into(),
        old: "same".into(),
        new: new.into(),
    };
    assert_eq!(
        page.places.new_call_ids,
        [new("1", "same-2-2"), new("2", "same-3")]
    );
    let stored = &page.rows[0].turn.as_ref().unwrap().calls;
    let stored: Vec<_> = stored
        .iter()
        .map(|call| (call.tool_call_id.0.as_str(), call.call_key.as_str()))
        .collect();
    assert_eq!(
        stored,
        [("same", "k-1"), ("same-2-2", "k-2"), ("same-3", "k-3")]
    );
    let answers = page.rows[1]
        .message
        .content
        .iter()
        .map(|block| match block {
            ContentBlock::ToolResult(result) => result.tool_call_id.0.as_str(),
            _ => panic!("the row holds only results"),
        });
    assert_eq!(answers.collect::<Vec<_>>(), ["same", "same-3"]);
    assert_eq!(move_list::check(&move_list(&page)), Ok(()));

    // Where a result stands beside its call, the ids stay.
    let rows = encode_page(vec![reply, other]).unwrap();
    assert_eq!(
        restore(&rows).unwrap()[0].facts["tool_calls"][2]["tool_call_id"],
        "same"
    );
}

#[test]
fn an_added_row_needs_an_id_of_its_own() {
    let options = Options {
        first: 1,
        tag_before: 0,
        results: Results::OwnRow {
            id: &mut |_, mid| mid.to_owned(),
        },
        signatures: Signatures::Drop,
        unstored: Unstored::Refuse,
    };
    let refused = convert(vec![full_reply()], options)
        .unwrap_err()
        .to_string();
    assert!(
        refused.contains("message 1") && refused.contains("taken"),
        "{refused}"
    );
}

/// An error names the message at the source, whatever number its row would have got.
#[test]
fn a_refusal_names_the_source_message() {
    let lost = Part::new(
        "0",
        PartBody::Reasoning {
            text: None,
            text_bytes: Some(4),
        },
    );
    let page = vec![full_reply(), row(2, 8, Role::Assistant, vec![lost])];
    match own_rows(page, 700, 0) {
        Err(ConvertError::Unsupported { ordinal, .. }) => assert_eq!(ordinal, 2),
        other => panic!("expected a refusal, got {other:?}"),
    }
}

#[test]
fn messages_without_numbers_are_counted_on_from_the_page_before() {
    let mut page = vec![
        row(
            1,
            0,
            Role::User,
            vec![text("0", "one"), text("1", ""), text("2", "two")],
        ),
        row(2, 0, Role::System, vec![text("0", "a rule")]),
        row(
            3,
            0,
            Role::Assistant,
            vec![call("0", done("a", "x")), text("1", "three")],
        ),
    ];
    page[2].results_inline = true;
    for message in &mut page {
        message.tag_base = None;
    }
    let converted = own_rows(page.clone(), 901, 40).unwrap();
    let tags: Vec<Vec<_>> = converted
        .places
        .messages
        .iter()
        .map(|place| place.parts.iter().map(|part| part.tag).collect())
        .collect();
    assert_eq!(
        tags,
        [
            vec![Some(41), None, Some(42)],
            vec![None],
            vec![Some(43), Some(44)]
        ]
    );
    assert_eq!(converted.tag_through, 44);
    // The store counts the same way, so no row lists its numbers.
    assert!(converted
        .rows
        .iter()
        .all(|row| marks(row).get("part_numbers").is_none()));
    let bases: Vec<_> = converted
        .rows
        .iter()
        .map(|row| row.facts.tag_base)
        .collect();
    assert_eq!(bases, [40, 42, 42, 44]);
    let source = restore_source(&converted.rows, &converted.places).unwrap();
    assert!(source.iter().all(|message| message.tag_base.is_none()));

    let numbered = own_rows(vec![row(1, 39, Role::User, Vec::new())], 901, 40);
    assert!(numbered.unwrap_err().to_string().contains("backwards"));
    page[0].entry.parts[0].tag = Some(41);
    let half = own_rows(page, 901, 40).unwrap_err().to_string();
    assert!(
        half.contains("message 1") && half.contains("number"),
        "{half}"
    );
}

/// Every chat that a sealed file can hold can also go on, with every result where a request
/// looks for it.
#[test]
fn a_generated_chat_goes_on_with_all_its_results() {
    let mut dice = Dice(0x2212_2026);
    let (mut same, mut refused, mut crossed, mut mixed, mut rides, mut renamed) =
        (0, 0, 0, 0, 0, 0);
    for round in 0..1_200 {
        let mut chat = chat(&mut dice, round % 4 == 3);
        let repeated = dice.one_in(4);
        if repeated {
            // OpenCode can store one call id more than once in a message.
            for message in chat.iter_mut().filter(|message| message.results_inline) {
                same_call_ids(message);
            }
        }
        let inline = encode_page(chat.clone());
        let page = own_rows(chat.clone(), 1, 0);
        let (inline, page) = match (inline, page) {
            (Ok(inline), Ok(page)) => (inline, page),
            // The words of a turn are looked at last, so the reasons can differ.
            (Err(_), Err(_)) => {
                refused += 1;
                continue;
            }
            // Calls with one id and no result are told apart only where they get new ids.
            (Err(_), Ok(_)) if repeated => continue,
            (inline, page) => panic!("round {round}: {:?}, {:?}", inline.err(), page.err()),
        };
        same += 1;
        let source = restore_source(&page.rows, &page.places).unwrap();
        // Both forms give back the same messages, and those are what a reader saw before.
        assert_eq!(source, restore(&inline).unwrap(), "round {round}");
        if !repeated {
            // `seen` finds the facts of a call by its id.
            assert_eq!(seen(&source), seen(&chat), "round {round}");
        }
        assert_eq!(move_list::check(&move_list(&page)), Ok(()), "round {round}");
        found_by_a_request(&page);

        let given: Vec<_> = chat
            .iter()
            .flat_map(|message| &message.entry.parts)
            .filter_map(|part| match &part.body {
                PartBody::Tool(tool) => tool.delivered(),
                _ => None,
            })
            .flatten()
            .collect();
        assert_eq!(
            given,
            page.rides.iter().map(|ride| &ride.sent).collect::<Vec<_>>()
        );
        rides += given.len();
        renamed += page.places.new_call_ids.len();
        for place in &page.places.messages {
            crossed += usize::from(place.row.is_none());
            mixed += usize::from(!place.results.is_empty() && !place.parts.is_empty());
        }
        for (one, other) in inline
            .iter()
            .flat_map(calls)
            .zip(page.rows.iter().flat_map(calls))
        {
            assert_eq!(one.unanswered, other.unanswered);
            assert_eq!(one.carrier, other.carrier);
            if !crate::is_minted(&one.call_key) {
                assert_eq!(one.call_key, other.call_key);
            }
        }
    }
    println!("{same} came back, {refused} were refused");
    for (what, count) in [
        ("same", same / 10),
        ("refused", refused),
        ("crossed", crossed),
        ("mixed", mixed),
        ("rides", rides),
        ("renamed", renamed),
    ] {
        assert!(count > 20, "only {count} {what}");
    }
}

fn calls(row: &Row) -> &[broca_session_store::record::CallFacts] {
    row.turn.as_deref().map_or(&[], |turn| &turn.calls)
}

fn same_call_ids(message: &mut NeutralMessage) {
    for part in &mut message.entry.parts {
        if let PartBody::Tool(tool) = &mut part.body {
            tool.call_id = "same".into();
        }
    }
    for list in ["tool_calls", "tool_times"] {
        let items = message.facts.get_mut(list).and_then(Value::as_array_mut);
        for item in items.into_iter().flatten() {
            item["tool_call_id"] = json!("same");
        }
    }
}

/// Each answered call finds its result in the rows of results that directly follow its message,
/// and no other row has one.
pub(super) fn found_by_a_request(page: &Converted) {
    for (at, row) in page.rows.iter().enumerate() {
        assert_eq!(row.facts.ordinal, 1 + at as u64);
        let results = |row: &Row| {
            let blocks = row.message.content.iter();
            let results = blocks.filter_map(|block| match block {
                ContentBlock::ToolResult(result) => Some(result.tool_call_id.0.clone()),
                _ => None,
            });
            results.collect::<Vec<_>>()
        };
        let is_tool = row.message.role == StoredRole::Tool;
        assert_eq!(
            results(row).len(),
            if is_tool {
                row.message.content.len()
            } else {
                0
            }
        );
        if row.message.role != StoredRole::Assistant {
            continue;
        }
        let following: Vec<_> = page.rows[at + 1..]
            .iter()
            .map(|row| Message::clone(&row.message))
            .collect();
        let rows = broca_protocol::tool_turn::result_rows(&row.message, &following);
        let answers: usize = page.rows[at + 1..at + 1 + rows]
            .iter()
            .map(|row| results(row).len())
            .sum();
        let place = page.places.messages.iter();
        let place = place
            .clone()
            .find(|place| place.row == Some(row.facts.ordinal))
            .unwrap();
        let answered = place.parts.iter().filter(|part| part.result.is_some());
        assert_eq!(answered.count(), answers);
        for part in &place.parts {
            let (Some(result), Some(block)) = (part.result, part.block) else {
                continue;
            };
            let ContentBlock::ToolCall(call) = &row.message.content[block.block] else {
                panic!("only a call has a result");
            };
            let holds = &page.rows[(result.row - 1) as usize].message.content[result.block];
            assert!(
                matches!(holds, ContentBlock::ToolResult(found) if found.tool_call_id == call.tool_call_id)
            );
        }
    }
}
