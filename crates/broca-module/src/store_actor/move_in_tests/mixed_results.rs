//! A message with some results at its calls and others in later messages.

use super::*;

fn entry(number: u64, role: &str, parts: Value) -> Entry {
    let entry = json!({"source_entry": number, "source_mid": format!("source-{number}"),
        "role": role, "at_ms": number, "parts": parts});
    serde_json::from_value(entry).unwrap()
}

fn call(id: &str, output: &str, place: Option<(u64, u64)>) -> Value {
    let mut part = json!({"kind": "tool", "id": id, "call_id": format!("call-{id}"),
        "name": "find", "input": {}, "status": "completed", "output": output,
        "output_format": "text"});
    if let Some((entry, index)) = place {
        part["result_entry"] = json!(entry);
        part["result_index"] = json!(index);
    }
    part
}

fn text(words: &str) -> Value {
    json!({"kind": "text", "id": "text", "text": words})
}

#[tokio::test]
async fn a_chat_with_results_in_both_places_moves_in_whole() {
    let entries = [
        entry(1, "user", json!([text("look")])),
        entry(
            2,
            "assistant",
            json!([
                call("a", "beside", None),
                call("b", "one later", Some((3, 0))),
                call("c", "two later", Some((4, 1))),
            ]),
        ),
        entry(3, "tool", json!([])),
        entry(4, "user", json!([text("and this")])),
        entry(5, "assistant", json!([text("found")])),
    ];
    let packed = Packed::of(&entries, &BTreeMap::new(), json!({}));
    let (actor, _) = taken_in(packed, None).await;
    // Every call has its own result, whichever message had it, and leaves with it again. Now all of
    // them stand in later messages.
    let leaves = entries_of(&actor.session).await;
    let calls = leaves.iter().flat_map(|entry| &entry.parts);
    let calls: Vec<_> = calls
        .filter_map(|part| match part {
            Part::Tool(tool) => {
                let output = tool.output.as_deref();
                Some((tool.call_id.as_str(), output, tool.result_entry.is_some()))
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        calls,
        [
            ("call-a", Some("beside"), true),
            ("call-b", Some("one later"), true),
            ("call-c", Some("two later"), true),
        ]
    );
}

#[tokio::test]
async fn an_empty_answer_keeps_its_own_message() {
    let calls = json!([
        call("a", "one", Some((3, 0))),
        call("b", "", None),
        call("c", "three", Some((5, 0))),
    ]);
    let entries = [
        entry(1, "user", json!([text("look")])),
        entry(2, "assistant", calls),
        entry(3, "tool", json!([])),
        entry(4, "user", json!([])),
        entry(5, "tool", json!([])),
        entry(6, "assistant", json!([text("found")])),
    ];
    let packed = Packed::of(&entries, &BTreeMap::new(), json!({}));
    let (actor, _) = taken_in(packed, None).await;
    let leaves = entries_of(&actor.session).await;
    let numbers: Vec<_> = leaves.iter().map(|entry| entry.source_entry).collect();
    assert_eq!(numbers, [1, 2, 3, 4, 5, 6]);
    let places: Vec<_> = leaves[1]
        .parts
        .iter()
        .map(|part| match part {
            Part::Tool(tool) => tool.result_entry,
            _ => None,
        })
        .collect();
    assert_eq!(places, [Some(3), Some(4), Some(5)]);
}

/// Takes the package in the file `BROCA_PACKAGE_FILE` in, and says only numbers and codes. For a
/// real chat that was refused: run it on the computer that the chat is on, with a copy.
#[tokio::test]
#[ignore = "needs a package file"]
async fn a_package_file_moves_in() {
    let path = std::env::var_os("BROCA_PACKAGE_FILE").expect("BROCA_PACKAGE_FILE");
    let bytes = std::fs::read(path).unwrap();
    let end = bytes.iter().position(|byte| *byte == b'\n').unwrap();
    let header: Value = serde_json::from_slice(&bytes[..end]).unwrap();
    println!(
        "package of {} bytes, {} entries",
        bytes.len(),
        header["entries"]
    );
    let packed = Arc::new(Packed {
        header,
        bytes,
        media: BTreeMap::new(),
        fault: Mutex::new(Some(Fault::MediaGone)),
        reads: Mutex::new(Vec::new()),
    });
    let model = packed.header["source"]["model"].clone();
    let model = ModelHandle::new(
        model["provider"].as_str().unwrap(),
        model["model"].as_str().unwrap(),
    );
    for form in [None, Some(SignatureForm::Anthropic)] {
        let mut actor = empty(form).await;
        let request = packed.request_for(&model);
        let outcome = asked(&mut actor, command(&packed, request, Told::default())).await;
        match outcome {
            StoreOutcome::MovedIn(_) => {
                let stored = entries_of(&actor.session).await;
                println!("taken in: {} messages", stored.len());
            }
            StoreOutcome::Refused(refusal) => {
                panic!("refused: {} {:?}", refusal.code, refusal.detail)
            }
            _ => panic!("another outcome"),
        }
    }
}
