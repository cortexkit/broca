//! Several sends that a host wrote into one stored message. The list of them says which bytes of the
//! message's texts are whose words, so it has to follow the texts wherever they go.

use super::own_rows::own_rows;
use super::*;
use crate::restore_source;

const ONE: &str = "Größer, bitte.\n\nAnd the lamp?";
const FRAMED: &str = "<w>Is it on?</w>";

/// A call, and the message that answers it. After the result stand a text with two sends and a
/// framed one with a third.
pub(super) fn joined() -> Vec<NeutralMessage> {
    let look = call("c", done("c", "a lamp")).with_tag(1);
    let calling = row(1, 0, Role::Assistant, vec![look]);
    let words = vec![
        text("first", ONE).with_tag(2),
        text("framed", FRAMED).with_tag(3),
    ];
    let mut answer = row(2, 1, Role::User, words);
    answer.results.push(place(1, "c", 0));
    set(
        &mut answer,
        json!({
            "sender": "app",
            "client_message_id": "app-1",
            "send_id": "s-1",
            "host_frames": [{"part": "framed", "code": "x", "head_bytes": 3, "tail_bytes": 4}],
            "joined_sends": [
                {"part": "first", "start": 0, "end": 16, "sender": "app", "send_id": "s-1",
                    "client_message_id": "app-1"},
                {"part": "first", "start": 18, "end": 31, "sender": "app",
                    "client_message_id": "app-2"},
                {"part": "framed", "start": 3, "end": 12, "sender": "other", "notice": true,
                    "speaks_for": {"agent_id": "agent", "name": "Clock"}},
            ],
        }),
    );
    vec![calling, answer]
}

/// Whose words the list of `message` says are where.
pub(super) fn sends(message: &NeutralMessage) -> Vec<(String, String)> {
    let said = |send: &Value| {
        let part = match &send["part"] {
            Value::String(id) => id.clone(),
            number => number.to_string(),
        };
        let mut parts = message.entry.parts.iter();
        let part = parts.find(|named| named.id == part).unwrap();
        let PartBody::Text { text } = &part.body else {
            panic!("{part:?} is no text");
        };
        let at = |name: &str| send[name].as_u64().unwrap() as usize;
        let words = text.as_str()[at("start")..at("end")].to_owned();
        (send["sender"].as_str().unwrap().to_owned(), words)
    };
    let sends = message.facts["joined_sends"].as_array().unwrap();
    sends.iter().map(said).collect()
}

pub(super) fn expected() -> Vec<(String, String)> {
    let sends = [
        ("app", "Größer, bitte."),
        ("app", "And the lamp?"),
        ("other", "Is it on?"),
    ];
    let sends = sends.map(|(sender, words)| (sender.to_owned(), words.to_owned()));
    sends.into()
}

/// The parts that the stored list of `row` names.
fn blocks(row: &Row) -> Vec<u64> {
    let display = row.facts.imported_display.as_deref().unwrap().parse();
    let sends = display["joined_sends"].as_array().unwrap().iter();
    sends.map(|send| send["part"].as_u64().unwrap()).collect()
}

/// The list without the names of the parts, which converting changes.
fn whole(message: &NeutralMessage) -> Value {
    let mut sends = message.facts["joined_sends"].clone();
    for send in sends.as_array_mut().unwrap() {
        send.as_object_mut().unwrap().remove("part");
    }
    sends
}

#[test]
fn the_list_comes_back_with_the_same_words() {
    let messages = joined();
    assert_eq!(sends(&messages[1]), expected());
    // In a sealed row the result stays before the texts.
    let rows = round_trip(messages.clone());
    assert_eq!(blocks(&rows[1]), [1, 1, 2]);
    let read = decode_page(&rows).unwrap();
    assert_eq!(sends(&read[1]), expected());
    assert_eq!(whole(&read[1]), whole(&messages[1]));
    assert_reads_closed(&rows, &read);

    // In a chat that goes on the result gets a row of its own, and the texts move up.
    let page = own_rows(messages.clone(), 1, 0).unwrap();
    assert_eq!(page.rows.len(), 3);
    assert!(page.rows[1].facts.imported_display.is_none());
    assert_eq!(blocks(&page.rows[2]), [0, 0, 1]);
    let read = decode_page(&page.rows).unwrap();
    assert_eq!(sends(&read[2]), expected());
    assert_eq!(whole(&read[2]), whole(&messages[1]));
    let source = restore_source(&page.rows, &page.places).unwrap();
    assert_eq!(sends(&source[1]), expected());

    // A chat that moves on from here takes the list along again.
    let mut served = Map::new();
    crate::add_imported_facts(&page.rows[2].closed(), &[], &mut served).unwrap();
    assert_eq!(served["joined_sends"], read[2].facts["joined_sends"]);
}

/// A range that isn't exactly some send's words is refused with the message's number, never moved.
#[test]
fn a_range_that_does_not_fit_its_text_is_refused() {
    for (send, start, end, reason) in [
        (1, 18, 32, "block 1: contradicts"),
        (0, 0, 3, "block 1: contradicts"),
        (1, 15, 31, "two ranges overlap"),
        (2, 3, 11, "block 2: contradicts"),
        (2, 4, 12, "block 2: contradicts"),
    ] {
        let mut messages = joined();
        let sends = &mut messages[1].facts["joined_sends"];
        (sends[send]["start"], sends[send]["end"]) = (json!(start), json!(end));
        match encode_page(messages) {
            Err(ConvertError::Unsupported {
                ordinal: 2,
                reason: said,
            }) => assert!(said.contains(reason), "{said:?} instead of {reason:?}"),
            other => panic!("{other:?} instead of {reason:?}"),
        }
    }
    let mut messages = joined();
    set(&mut messages[1], json!({"send_id": "s-2"}));
    assert!(refusal(messages).contains("joined_sends: contradicts another stored fact"));
    let mut messages = joined();
    messages[1].facts["joined_sends"][0]["part"] = json!("nobody");
    assert!(refusal(messages).contains("names a missing part"));
}

/// The id under which a reply was streamed comes back from a sealed row, from a chat that goes on,
/// and from a package. It names no part, so nothing changes in it.
#[test]
fn the_id_of_the_live_words_stays_with_the_message() {
    let mut messages = joined();
    set(&mut messages[0], json!({"live_id": "live-1"}));
    let rows = round_trip(messages.clone());
    let stored = rows[0].facts.imported_display.as_deref().unwrap().parse();
    assert_eq!(stored["live_id"], "live-1");
    let page = own_rows(messages.clone(), 1, 0).unwrap();
    for (rows, others) in [(&rows, 1), (&page.rows, 2)] {
        let read = decode_page(rows).unwrap();
        assert_eq!(read[0].facts["live_id"], "live-1");
        assert_eq!(read.len(), 1 + others);
        assert!(read[1..].iter().all(|at| !at.facts.contains_key("live_id")));
        let mut served = Map::new();
        crate::add_imported_facts(&rows[0].closed(), &[], &mut served).unwrap();
        assert_eq!(served["live_id"], "live-1");
    }
    let mut messages = joined();
    set(&mut messages[0], json!({"live_id": "live 1"}));
    assert!(refusal(messages).contains("live_id: a value the member doesn't take"));
}
