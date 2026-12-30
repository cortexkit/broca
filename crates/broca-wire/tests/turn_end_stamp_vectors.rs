//! The contract's samples of `turn_end_stamp`, decoded and written by Broca's own wire types.

use cortexkit_role_llm_runner::{capabilities, describe::check_describe, vectors};
use serde::{de::DeserializeOwned, Serialize};
use serde_json::{json, Value};

fn vectors() -> Value {
    serde_json::from_str(vectors::file("turn-end-stamp.json").unwrap()).unwrap()
}

fn cases(vectors: &Value, group: &str) -> Vec<Value> {
    let cases = vectors[group].as_array().unwrap().clone();
    assert!(!cases.is_empty(), "{group}");
    cases
}

fn round_trip<T: DeserializeOwned + Serialize>(vectors: &Value, group: &str, member: &str) {
    for case in cases(vectors, group) {
        let item: T = serde_json::from_value(case[member].clone()).unwrap();
        assert_eq!(json!(item), case[member], "{}", case["name"]);
    }
}

#[test]
fn the_group_is_declared_exactly_when_it_is_served() {
    for writer in [false, true] {
        let describe =
            broca_wire::role::broca_role_describe_with_writers("test", writer, writer, writer);
        let describe = check_describe(&json!(describe)).unwrap();
        assert_eq!(
            describe.declares(capabilities::TURN_END_STAMP),
            broca_protocol::TURN_END_STAMP_SERVED
        );
    }
}

#[test]
fn heads_and_read_requests_follow_the_published_samples() {
    let vectors = vectors();
    round_trip::<broca_wire::HeadResponse>(&vectors, "heads", "answer");
    round_trip::<broca_wire::ReadParams>(&vectors, "read_requests", "request");
}

/// A sample's message is only an outline, so each stamp is put beside a message of Broca's own.
#[test]
fn read_entries_carry_the_published_stamps() {
    for case in cases(&vectors(), "read_entries") {
        let mut entry = case["entry"].clone();
        entry["message"] = json!({"role": "assistant", "content": [
            {"type": "text", "text": case["entry"]["message"]["text"]}]});
        let read: broca_wire::SessionReadMessage = serde_json::from_value(entry.clone()).unwrap();
        assert_eq!(json!(read), entry, "{}", case["name"]);
    }
}

#[test]
fn a_malformed_word_reads_as_not_known_and_another_type_is_refused() {
    let read = |word: Value| {
        serde_json::from_value::<broca_wire::SessionReadMessage>(json!({
            "ordinal": 2, "mid": "m1", "turn_end_word": word,
            "message": {"role": "assistant", "content": []},
        }))
        .map(|entry| entry.turn_end_word)
    };
    for malformed in [json!(""), json!(" sent"), json!("s".repeat(33))] {
        assert_eq!(read(malformed).unwrap(), None);
    }
    for refused in [json!(1), json!({"word": "sent"})] {
        assert!(read(refused).is_err());
    }
}
