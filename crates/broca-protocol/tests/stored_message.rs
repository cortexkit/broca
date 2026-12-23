use broca_protocol::{
    caller_message::{served, Served, ServedMedia},
    display::row,
    Message,
};
use cortexkit_role_llm_runner::{display::Limits, read::descriptors::DESCRIPTOR_MESSAGE_MAX};
use serde_json::{json, Value};

// Expected values are fixed literals, never derived by the implementation under test. Keeping
// the stored inputs beside them makes every comparison independent of that implementation.
const BASE_VECTORS: &str = include_str!("fixtures/stored-message-base-vectors.json");

fn vectors() -> Value {
    serde_json::from_str(BASE_VECTORS).unwrap()
}

fn served_json(served: Served) -> Value {
    json!({
        "message": served.message,
        "digest": served.digest,
        "part_digests": served.part_digests,
    })
}

#[test]
fn served_messages_match_base_literals_in_every_mode() {
    let modes = [
        ("inline", ServedMedia::Inline),
        ("blocks", ServedMedia::Blocks),
        ("blocks_with_identity", ServedMedia::BlocksWithIdentity),
        ("refs", ServedMedia::Refs { tool_media: false }),
        (
            "refs_with_tool_media",
            ServedMedia::Refs { tool_media: true },
        ),
        // These small messages are far from the descriptor budget. The exact envelope boundary is
        // pinned separately below.
        (
            "descriptors",
            ServedMedia::Descriptors {
                envelope_bytes: 239,
            },
        ),
    ];
    for case in vectors()["messages"].as_array().unwrap() {
        let name = case["name"].as_str().unwrap();
        let message: Message = serde_json::from_value(case["message"].clone()).unwrap();
        for (mode_name, mode) in modes {
            let actual = served(&message, 4, mode).unwrap();
            assert_eq!(
                served_json(actual),
                case["served"][mode_name],
                "message {name}, mode {mode_name}"
            );
        }
    }
}

#[test]
fn display_rows_match_base_literals_with_and_without_limits() {
    let limits = Limits::new(9, 10, 11);
    for case in vectors()["messages"].as_array().unwrap() {
        let name = case["name"].as_str().unwrap();
        let message: Message = serde_json::from_value(case["message"].clone()).unwrap();
        for (limit_name, limits) in [("unlimited", None), ("limited", Some(&limits))] {
            let actual = serde_json::to_value(row(&message, 4, None, limits)).unwrap();
            assert_eq!(
                actual, case["row"][limit_name],
                "message {name}, limits {limit_name}"
            );
        }
    }
}

#[test]
fn display_row_prefers_supplied_part_keys_and_retains_ordinal_fallback() {
    let message: Message = serde_json::from_value(json!({"role":"assistant","content":[
        {"type":"text","text":"first"},
        {"type":"text","text":"second"}
    ]}))
    .unwrap();
    let supplied = vec!["stored-a".to_owned(), "stored-b".to_owned()];
    let projected = row(&message, 4, Some(&supplied), None);
    let keys: Vec<_> = projected.parts.iter().map(|part| part.part()).collect();
    assert_eq!(keys, ["stored-a", "stored-b"]);

    let short = vec!["stored-a".to_owned()];
    let projected = row(&message, 4, Some(&short), None);
    let keys: Vec<_> = projected.parts.iter().map(|part| part.part()).collect();
    assert_eq!(keys, ["stored-a", "m3#1"]);
}

#[test]
fn descriptor_envelope_boundary_matches_the_base_result() {
    let border = &vectors()["descriptor_border"];
    let data_bytes = border["data_bytes"].as_u64().unwrap() as usize;
    let envelope_bytes = border["envelope_bytes"].as_u64().unwrap();
    assert_eq!(data_bytes, 3_145_384);
    assert_eq!(envelope_bytes, 239);
    let message: Message = serde_json::from_value(json!({"role":"assistant","content":[{
        "type":"provider_item","provider_format":"open_ai_responses","data":"x".repeat(data_bytes)
    }]}))
    .unwrap();

    let fits = served(&message, 4, ServedMedia::Descriptors { envelope_bytes }).unwrap();
    assert_eq!(
        serde_json::to_vec(&fits.message).unwrap().len(),
        DESCRIPTOR_MESSAGE_MAX - envelope_bytes as usize
    );
    assert_eq!(fits.part_digests.as_ref().unwrap().len(), 1);
    assert_eq!(fits.part_digests.as_ref().unwrap()[0].part, "m3#0");
    assert_eq!(fits.digest.as_ref().unwrap().len(), 64);

    let too_large = served(
        &message,
        4,
        ServedMedia::Descriptors {
            envelope_bytes: envelope_bytes + 1,
        },
    );
    assert_eq!(too_large, Err(4));
}
