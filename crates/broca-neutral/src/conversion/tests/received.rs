//! Packages that others wrote: one of each harness that Thalamus runs, and the contract's own
//! sample. Each is taken in as a chat that goes on, and given out again. `moved` says everything
//! that may differ then.

use std::collections::HashMap;
use std::path::Path;

use broca_protocol::request::ModelHandle;
use cortexkit_role_llm_runner::harness_move::{DecodedEntry, Decoder, OriginalSlot};
use cortexkit_role_llm_runner::vectors::harness_move_facts;

use super::package::travel;
use super::*;
use crate::package::{from_package, to_package};
use crate::{restore_source, Fetch, LeftOutKind, SignatureForm, Unstored};

/// An entry as it is after it was taken in and given out again.
fn moved(
    entry: &DecodedEntry,
    place: &crate::MessagePlace,
    carriers: &HashMap<Value, Value>,
) -> Value {
    let slots = &entry.slots;
    let mut entry = json!(entry.entry);
    let left_out = |id: &Value| {
        let parts = place.parts.iter();
        parts
            .clone()
            .any(|part| part.block.is_none() && *id == *part.part)
    };
    let signed = |id: &Value| {
        place
            .parts
            .iter()
            .any(|part| part.signed && *id == *part.part)
    };

    // Parts are named by their places among the message's blocks. A result that stands in its call
    // is a block after it there, and has no number in the package.
    let mut parts = std::mem::take(&mut entry["parts"])
        .as_array()
        .unwrap()
        .clone();
    // The fact and the part have one name of a file between them.
    for named in entry["facts"]["file_names"]
        .as_array()
        .into_iter()
        .flatten()
    {
        if let OriginalSlot::Part(part) = slots[named["part"].as_u64().unwrap() as usize] {
            parts[part]["name"] = named["name"].clone();
        }
    }
    let stands_inline = |part: &Value| {
        let answered = part["status"] == "completed" || part.get("output").is_some();
        part["kind"] == "tool" && answered && part.get("result_entry").is_none()
    };
    let (mut ids, mut numbers) = (HashMap::new(), HashMap::new());
    let mut block = 0;
    for (at, slot) in slots.iter().enumerate() {
        if let OriginalSlot::Part(part) = slot {
            let part = &parts[*part];
            if left_out(&part["id"]) {
                continue;
            }
            ids.insert(part["id"].as_str().unwrap().to_owned(), block.to_string());
            block += usize::from(stands_inline(part));
        }
        block += 1;
        numbers.insert(at as u64, numbers.len());
    }
    // An opaque part, and reasoning that neither shows a word nor keeps its signature.
    parts.retain(|part| !left_out(&part["id"]));

    let is_result = |slot: &OriginalSlot| matches!(slot, OriginalSlot::Result(_));
    if parts.is_empty() && slots.iter().any(is_result) {
        // A message that holds only results is a tool's.
        entry["role"] = json!("tool");
    }
    if let Some(run) = entry["facts"]["run"].get("run_id").cloned() {
        entry["run"] = run;
    }
    if entry.get("at_ms").is_none() {
        // The harness gave no time, so the runner's stands for it.
        if let Some(at) = entry["facts"].get("written_at").cloned() {
            entry["at_ms"] = at;
        }
    }
    let tool_facts = ["tool_calls", "tool_times"].map(|name| entry["facts"][name].clone());
    let tool_facts = tool_facts.iter().filter_map(Value::as_array).flatten();
    let tool_facts: Vec<_> = tool_facts.cloned().collect();
    for part in &mut parts {
        let is_signed = signed(&part["id"]);
        let new = &ids[part["id"].as_str().unwrap()];
        let part = part.as_object_mut().unwrap();
        part.insert("id".into(), json!(new));
        if !is_signed {
            // Another model's signature, or a seal without what was sealed.
            part.remove("signature");
            part.remove("seal");
        } else if part.get("summary").is_some() {
            // A seal says what the kept payload is, also where the source didn't say it.
            part.insert("seal".into(), json!("encrypted"));
        }
        // A row finds the texts that went out with a result by the key of the call. Those of a call
        // without a key are told only beside the converted rows.
        let its = |call: &&Value| Some(&call["tool_call_id"]) == part.get("call_id");
        if !tool_facts
            .iter()
            .filter(its)
            .any(|call| call.get("call_key").is_some())
        {
            part.remove("delivered");
        }
        // How a text went out with a result is told beside the converted rows.
        let rides = part.get_mut("delivered").and_then(Value::as_array_mut);
        for ride in rides.into_iter().flatten() {
            for name in ["send_id", "template", "forms"] {
                ride.as_object_mut().unwrap().remove(name);
            }
        }
        // A person's approval, and a length that nobody measures again.
        part.remove("approval");
        part.remove("duration_ms");
        if part["kind"] == "tool" {
            // Nothing of a chat that moves still runs.
            if part["status"] == "running" {
                part.insert("status".into(), json!("error"));
            }
            // A completed call has a result, if only an empty one.
            if part["status"] == "completed" && part.get("output").is_none() {
                part.insert("output".into(), json!(""));
                part.insert("output_format".into(), json!("text"));
            }
            if let Some(output) = part.get("output").and_then(Value::as_str) {
                let bytes = output.len();
                part.insert("output_bytes".into(), json!(bytes));
            }
        }
        // A file is named by its bytes and its type.
        let name = |file: &mut Value| {
            if let Some(sha256) = file.get("sha256").and_then(Value::as_str) {
                let mime = file["mime"].as_str().unwrap();
                file["media_ref"] = json!(format!("{sha256}:{mime}"));
            }
        };
        for file in part
            .get_mut("attachments")
            .into_iter()
            .flat_map(|files| files.as_array_mut().unwrap())
        {
            name(file);
        }
        let mut whole = Value::Object(std::mem::take(part));
        name(&mut whole);
        *part = whole.as_object().unwrap().clone();
    }

    let facts = entry.get_mut("facts").and_then(Value::as_object_mut);
    if let Some(facts) = facts {
        // No row has a place for the mark of where another agent's name ends in the text.
        facts.remove("attribution");
        // The two members are two versions of one fact.
        if let Some(frame) = facts.remove("host_frame") {
            facts.insert("host_frames".into(), json!([frame]));
        }
        for (name, fact) in facts.iter_mut() {
            for item in fact.as_array_mut().into_iter().flatten() {
                let part = item.get("part").cloned();
                match part {
                    Some(Value::String(id)) => item["part"] = json!(ids[&id]),
                    Some(number) => item["part"] = json!(numbers[&number.as_u64().unwrap()]),
                    None => {}
                }
                let named = item.get("call_key").and_then(|key| carriers.get(key));
                if let (Some(carrier), "notices") = (named, name.as_str()) {
                    // Where only the call says who minted its key, the notice says it as well.
                    item["call_carrier"] = carrier.clone();
                }
                if name == "tool_times" {
                    // What the call's part says, and the reason that a call without a result has
                    // when nothing else is known.
                    let time = item.as_object_mut().unwrap();
                    let calls = parts.iter().filter(|part| part["kind"] == "tool");
                    let is_its = |call: &&Value| call["call_id"] == time["tool_call_id"];
                    let call = calls.clone().find(is_its).unwrap();
                    let status = match call["status"].as_str().unwrap() {
                        "completed" => "ok",
                        status => status,
                    };
                    if time.get("outcome") == Some(&json!(status)) {
                        time.remove("outcome");
                    }
                    if time.get("output_bytes") == call.get("output_bytes") {
                        time.remove("output_bytes");
                    }
                    if time.get("provider_executed") == call.get("provider_executed") {
                        time.remove("provider_executed");
                    }
                    if time.get("unanswered") == Some(&json!("interrupted")) {
                        time.remove("unanswered");
                    }
                }
            }
        }
        // Either list has an item for each call, if only with the call's own names.
        for name in ["tool_calls", "tool_times"] {
            let items = facts.get_mut(name).and_then(Value::as_array_mut);
            for item in items.into_iter().flatten() {
                // Nobody minted a key that isn't there.
                if item.get("call_key").is_none() {
                    item.as_object_mut().unwrap().remove("call_carrier");
                }
            }
        }
        let calls = parts.iter().filter(|part| part["kind"] == "tool");
        let calls: Vec<_> = calls.map(|call| call["call_id"].clone()).collect();
        if !calls.is_empty() {
            let both = ["tool_calls", "tool_times"].map(|name| {
                let items = facts.get(name).and_then(Value::as_array);
                items.cloned().unwrap_or_default()
            });
            for (name, mine, other) in [("tool_calls", 0, 1), ("tool_times", 1, 0)] {
                let items = calls.iter().enumerate().map(|(at, id)| {
                    let its = |items: &[Value]| {
                        let placed = items.get(at).filter(|item| item["tool_call_id"] == *id);
                        placed.cloned().unwrap_or_else(|| json!({}))
                    };
                    let mut item = its(&both[mine]);
                    item["tool_call_id"] = id.clone();
                    for shared in ["call_key", "call_carrier"] {
                        if let Some(value) = its(&both[other]).get(shared) {
                            item[shared] = value.clone();
                        }
                    }
                    if mine == 0 && item.get("indeterminate").is_none() {
                        item["indeterminate"] = json!(false);
                    }
                    item
                });
                facts.insert(name.into(), items.collect());
            }
        }
    }
    entry["parts"] = json!(parts);
    entry
}

/// Take the package in with its own model going on, and give it out again. Answers what was left
/// out, by message and part. `media` reads the file of a `media_ref`.
fn taken_in(package: &str, form: SignatureForm, media: Fetch) -> Vec<(u64, String, LeftOutKind)> {
    let mut decoder = Decoder::new(package.as_bytes()).unwrap();
    let model = decoder.header().source.model.clone();
    let mut entries = Vec::new();
    while let Some(entry) = decoder.next_entry().unwrap() {
        entries.push(entry);
    }
    decoder.finish().unwrap();

    let files = move |reference: &str| -> Fetch {
        let (media, reference) = (Arc::clone(&media), reference.to_owned());
        Arc::new(move |_| media(&reference))
    };
    let own = entries.iter().map(|entry| entry.entry.clone()).collect();
    let options = Options {
        first: 12,
        tag_before: 40,
        results: Results::OwnRow {
            id: &mut |row, _| format!("x.{row}"),
        },
        signatures: Signatures::Keep {
            model: ModelHandle::new(model.provider.as_str(), model.model.as_str()),
            form,
        },
        unstored: Unstored::LeaveOut,
    };
    let page = convert(from_package(own, &files).unwrap(), options).unwrap();
    for row in &page.rows {
        let holds_results = kinds(row).contains(&"result");
        assert_eq!(holds_results, row.message.role == StoredRole::Tool);
    }

    let source = restore_source(&page.rows, &page.places).unwrap();
    let again = travel(to_package(&source).unwrap());
    assert_eq!(again.len(), entries.len());
    let mut carriers = HashMap::new();
    for entry in &entries {
        let calls = json!(entry.entry)["facts"]["tool_calls"].clone();
        for call in calls.as_array().into_iter().flatten() {
            if let (Some(key), Some(carrier)) = (call.get("call_key"), call.get("call_carrier")) {
                carriers.insert(key.clone(), carrier.clone());
            }
        }
    }
    for ((again, entry), place) in again.iter().zip(&entries).zip(&page.places.messages) {
        assert_eq!(json!(again), moved(entry, place, &carriers));
    }
    let left_out = page.left_out.into_iter();
    left_out
        .map(|left| (left.source, left.part, left.kind))
        .collect()
}

#[test]
fn a_package_of_each_harness_comes_back() {
    let samples = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/move-packages/thalamus-v1.1");
    for harness in ["antigravity", "claude-code", "opencode2", "pi"] {
        println!("{harness}");
        let package = std::fs::read_to_string(samples.join(harness).join("package.jsonl")).unwrap();
        let media = samples.join(harness).join("media");
        let media: Fetch = Arc::new(move |name| std::fs::read(media.join(name)));
        let left_out = taken_in(&package, SignatureForm::Anthropic, media);
        // Every one of their thoughts shows a word or keeps its signature.
        assert_eq!(left_out, []);
    }
}

#[test]
fn the_contracts_sample_of_facts_comes_back() {
    let files = harness_move_facts::FILES;
    let package = files.iter().find(|file| file.0 == "package.jsonl").unwrap();
    // The bytes have no file of their own. Their digest is that of the text "abc".
    let left_out = taken_in(
        package.1,
        SignatureForm::OpenAiResponses,
        Arc::new(|_| Ok(b"abc".to_vec())),
    );
    let expected = [
        (1, "p-words".into(), LeftOutKind::Attribution),
        (4, "p-search".into(), LeftOutKind::CallCarrier),
        (6, "p-inline".into(), LeftOutKind::Ride),
    ];
    assert_eq!(left_out, expected);
}
