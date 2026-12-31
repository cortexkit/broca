//! Messages as package entries: the contract's own encoder takes them, and they come back.

use std::collections::BTreeMap;

use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use broca_protocol::request::ModelHandle;
use cortexkit_role_compaction::part::{Opaque, Transport};
use cortexkit_role_compaction::read::StepUsage;
use cortexkit_role_llm_runner::harness_move::{
    self, Attachment as PackageAttachment, Decoder, Encoder, Header, MediaTotals,
    Part as PackagePart, ResultPart,
};

use super::generated::{chat, with_forms, Dice};
use super::left_out::leaving_out;
use super::*;
use crate::normalize::normalize_for;
use crate::package::{from_package, to_package};
use crate::{
    restore, restore_source, Fetch, ResultCut, ResultForm, ResultItem, Signature, SignatureForm,
    Unstored,
};

/// Reads the generated files, which hold the name of their own type.
fn files(reference: &str) -> Fetch {
    let mime = reference.split_once(':').unwrap().1.to_owned();
    Arc::new(move |_| Ok(mime.clone().into_bytes()))
}

/// A number in a package's facts counts the message as it is rebuilt from the slots of its results. So
/// the list of the sends in a message still names their texts, and the bytes in them.
#[test]
fn the_sends_in_one_message_travel_with_their_places() {
    use super::joined_sends::{expected, joined, sends};
    let rows = encode_page(joined()).unwrap();
    let messages = restore(&rows).unwrap();
    let packed = travel(to_package(&messages).unwrap());
    let facts = json!(packed[1].facts);
    let numbers = facts["joined_sends"].as_array().unwrap().iter();
    let numbers: Vec<_> = numbers.map(|send| send["part"].clone()).collect();
    assert_eq!(numbers, [1, 1, 2], "the result counts as the first");
    let back = from_package(packed, &files).unwrap();
    assert_eq!(sends(&back[1]), expected());
    // Into a sealed row again, and into a chat that goes on, where the result stands apart.
    let sealed = encode_page(back.clone()).unwrap();
    assert_eq!(sends(&restore(&sealed).unwrap()[1]), expected());
    let page = leaving_out(back).unwrap();
    assert_eq!(sends(&restore(&page.rows).unwrap()[2]), expected());
}

/// The entries after the contract's encoder and decoder, which check them.
pub(super) fn travel(entries: Vec<harness_move::Entry>) -> Vec<harness_move::Entry> {
    let mut media = BTreeMap::new();
    let mut add = |reference: &str, bytes: u64| {
        media.insert(reference.to_owned(), bytes);
    };
    for part in entries.iter().flat_map(|entry| &entry.parts) {
        match part {
            PackagePart::File(file) => add(&file.media_ref, file.bytes),
            PackagePart::Tool(tool) => {
                for file in tool.attachments.iter().flatten() {
                    if let PackageAttachment::File(file) = file {
                        add(&file.media_ref, file.bytes);
                    }
                }
                for file in tool.output_parts.iter().flatten() {
                    if let ResultPart::File(file) = file {
                        add(&file.media_ref, file.bytes);
                    }
                }
            }
            _ => {}
        }
    }
    let last = entries.last().unwrap();
    let header = Header::new(
        "package".into(),
        harness_move::Source::new(
            "runner".into(),
            "harness".into(),
            "session".into(),
            harness_move::Model::new("provider".into(), "model".into()),
        ),
        harness_move::Through::new(last.source_mid.clone(), last.source_entry),
        entries.len() as u64,
        MediaTotals::new(media.len() as u64, media.values().sum()),
        1,
    );
    let mut encoder = Encoder::new(Vec::new(), header).unwrap();
    for entry in &entries {
        encoder.write_entry(entry).unwrap();
    }
    let bytes = encoder.finish().unwrap();
    let mut decoder = Decoder::new(bytes.as_slice()).unwrap();
    let mut read = Vec::new();
    for sent in entries {
        let decoded = decoder.next_entry().unwrap().unwrap();
        assert_eq!(decoded.entry, sent);
        read.push(decoded.entry);
    }
    decoder.finish().unwrap();
    read
}

/// What comes back of a message, by the rules of the package and not by its code.
fn expected(message: &NeutralMessage) -> NeutralMessage {
    let mut message = message.clone();
    message.tag_base = None;
    if message.facts.contains_key("host_frames") {
        // Made again from the frames when the message is stored.
        if let Some(Value::Array(marks)) = message.facts.get_mut("host_parts") {
            marks.retain(|mark| !mark["part"].as_str().unwrap().contains('#'));
        }
    }
    message.facts.retain(|_, fact| *fact != json!([]));
    if let Some(Value::Array(times)) = message.facts.get_mut("tool_times") {
        for time in times {
            time.as_object_mut().unwrap().remove("reason");
        }
    }
    if let Some(Value::Array(calls)) = message.facts.get_mut("tool_calls") {
        for call in calls {
            // The contract's type always says it.
            let call = call.as_object_mut().unwrap();
            call.entry("indeterminate").or_insert(json!(false));
        }
    }
    let named = |part: &Part| matches!(&part.body, PartBody::File(file) if file.name.is_some());
    // A name of a file is a fact there, and none here.
    let any = message.entry.parts.iter().any(named) || !message.facts.is_empty();
    if !any && message.listed {
        let at = message.entry.written_at;
        set(&mut message, json!({ "written_at": at }));
    }
    let sender = message.facts.get("sender").and_then(Value::as_str);
    let is_user = message.entry.role == Role::User;
    message.entry.notice = sender
        .filter(|_| is_user)
        .map(|sender| serde_json::from_value(json!({"sender": sender})).unwrap());
    let entry = &mut message.entry;
    (entry.usage, entry.generated_under) = (None, None);
    entry.numbers_unknown = false;
    for part in &mut entry.parts {
        part.tag = None;
        match &mut part.body {
            PartBody::Tool(tool) => {
                if tool.status == ToolStatus::Running {
                    tool.status = ToolStatus::Error;
                }
                let output = tool.output.as_ref().map_or("", |text| text.as_str());
                if serde_json::from_str::<Value>(output).is_err() {
                    tool.output_format = OutputFormat::Text;
                }
            }
            PartBody::File(file) => {
                file.transport = Transport::Reference;
                let medium = message.media.iter().find(|m| m.part == part.id);
                file.size = medium.map(|medium| medium.bytes.size());
            }
            _ => {}
        }
        if let PartBody::Tool(tool) = &mut part.body {
            let mut attachments = tool.attachments().to_vec();
            // In an ordered result a file is named by its place.
            let mut forms = message.result_forms.iter_mut();
            let mut places = std::collections::HashMap::new();
            if let Some(form) = forms.find(|form| form.part == part.id) {
                for (at, item) in form.order.iter_mut().enumerate() {
                    if let ResultItem::File(id) = item {
                        places.insert(std::mem::replace(id, at.to_string()), at.to_string());
                    }
                }
            }
            let place = |id: &String| places.get(id).unwrap_or(id).clone();
            for medium in message.media.iter_mut().filter(|m| m.part == part.id) {
                medium.attachment = medium.attachment.as_ref().map(place);
            }
            for attachment in &mut attachments {
                attachment.id = place(&attachment.id);
            }
            for attachment in &mut attachments {
                if let AttachmentItem::File(file) = &mut attachment.item {
                    file.transport = Transport::Reference;
                    let is_its = |m: &&Medium| {
                        m.part == part.id && m.attachment.as_ref() == Some(&attachment.id)
                    };
                    let medium = message.media.iter().find(is_its);
                    file.size = medium.map(|medium| medium.bytes.size());
                }
            }
            tool.set_attachments(attachments);
        }
        part.digest = body_digest(part.seal.clone(), &part.body);
    }
    // An entry is given its checksum when it is normalized.
    entry.digest = Entry::new(1, "", entry.role.clone(), 0, Vec::new()).digest;
    let answered = |part: &Part| matches!(&part.body, PartBody::Tool(t) if t.output.is_some());
    message.results_inline &= entry.parts.iter().any(answered);
    if message.listed {
        // One for each block of the row that a sealed file would have.
        // Contradicting facts are refused later than here.
        let mut bare = message.clone();
        bare.facts.clear();
        let row = normalize(bare).unwrap();
        let mut blocks = vec![None; row.entry.parts.len() + message.results.len()];
        for (new, old) in row.entry.parts.iter().zip(&message.entry.parts) {
            let at: usize = new.id.parse().unwrap();
            blocks.resize(blocks.len().max(at + 1), None);
            blocks[at] = Some(old.id.clone());
            if message.results_inline && answered(old) {
                blocks.resize(blocks.len().max(at + 2), None);
            }
        }
        let keys = blocks.into_iter().enumerate();
        let keys = keys.map(|(at, key)| json!(key.unwrap_or(at.to_string())));
        message.facts.insert("part_keys".into(), keys.collect());
    }
    message
}

fn there_and_back(messages: &[NeutralMessage]) -> Vec<NeutralMessage> {
    from_package(travel(to_package(messages).unwrap()), &files).unwrap()
}

/// Every chat that a sealed file can hold can also travel, and a runner can store what arrives.
#[test]
fn a_generated_chat_travels_and_is_stored() {
    let mut dice = Dice(0x2412_2026);
    let (mut stored, mut formed) = (0, 0);
    for round in 0..1_200 {
        let mut chat = chat(&mut dice, round % 4 == 3);
        let sealed = encode_page(chat.clone()).is_ok();
        if !dice.one_in(4) {
            with_forms(&mut dice, &mut chat);
        }
        let entries = to_package(&chat);
        if chat.iter().any(|m| m.facts.contains_key("later_member")) {
            let refused = entries.unwrap_err().to_string();
            assert!(refused.contains("later_member doesn't fit"), "{refused}");
            continue;
        }
        let entries = entries.unwrap();
        let arrived = from_package(travel(entries), &files).unwrap();
        for (arrived, sent) in arrived.iter().zip(&chat) {
            assert_eq!(*arrived, expected(sent), "round {round}");
        }
        assert_eq!(arrived.len(), chat.len());
        if !sealed {
            continue;
        }
        let page = leaving_out(arrived.clone()).unwrap_or_else(|e| panic!("round {round}: {e}"));
        let source = restore_source(&page.rows, &page.places).unwrap();
        for ((source, arrived), place) in source.iter().zip(&arrived).zip(&page.places.messages) {
            let kept = place.parts.iter().filter(|part| part.block.is_some());
            assert_eq!(source.entry.parts.len(), kept.count());
            if page.left_out.iter().all(|left| left.source != place.source) {
                let expected =
                    normalize_for(arrived.clone(), &Signatures::Drop, Unstored::LeaveOut);
                assert_eq!(*source, expected.unwrap());
                formed += source.result_forms.len();
            }
        }
        stored += 1;
    }
    assert!(stored > 600, "only {stored} chats were stored");
    assert!(formed > 200, "only {formed} results had a cut or an order");
}

/// The places that differ between the two forms, spelled out.
#[test]
fn the_entries_say_what_the_contract_wants() {
    let hidden = r#"{"type":"reasoning","id":"rs_1","summary":[],"encrypted_content":"x"}"#;
    let signature = |part: &str, text: &str| PartSignature {
        part: part.into(),
        signature: Signature::new("provider".into(), "model".into(), STANDARD.encode(text)),
    };
    let withheld = PartBody::Reasoning {
        text: None,
        text_bytes: None,
    };
    let file = |mime: &str| AttachmentItem::File(FileMedia::inline(mime, None));
    let seen = done("a", "one\ntwo").with_attachments(vec![Attachment::new("9", file("a/b"))]);
    let shown = done("b", "").with_attachments(vec![Attachment::new("0", file("a/c"))]);
    let ride = Delivered::new("example-module", "a reminder")
        .with_send_id("s-1")
        .with_template("remind")
        .with_forms(vec![RideForm::ToolResult, RideForm::TurnSystem]);
    let marker = Opaque::new("provider.marker").with_size(7);
    let mut reply = row(
        4,
        10,
        Role::Assistant,
        vec![
            Part::new("0", withheld).with_seal(Seal::Encrypted),
            call("2", seen).with_tag(11),
            call("3", shown.with_delivered(vec![ride])).with_tag(12),
            call(
                "4",
                ToolPart::new("c", "catalog", json!({}), ToolStatus::Error),
            )
            .with_tag(13),
            Part::new("7", PartBody::Opaque(marker)),
        ],
    );
    reply.entry.usage = Some(StepUsage::new());
    reply.signatures = vec![signature("0", hidden)];
    let medium = |part: &str, id: &str, mime: &str| Medium {
        part: part.into(),
        attachment: Some(id.into()),
        mime: mime.into(),
        bytes: b"same".to_vec().into(),
    };
    reply.media = vec![medium("2", "9", "a/b"), medium("3", "0", "a/c")];
    let words = |words: &str| ResultItem::Text(words.into());
    reply.result_forms = vec![ResultForm {
        part: "2".into(),
        cut: Some(ResultCut::new(1, 20)),
        order: vec![words("one"), ResultItem::File("9".into()), words("two")],
    }];
    set(
        &mut reply,
        json!({
            "run": {"run_id": "run-1", "episode": "run-1", "final": false},
            "reasoning_summaries": [{"part": 0, "text": "in short"}],
            "tool_calls": [item("b", json!({"call_key": "k-b"}))],
            "tool_times": [item("c", json!({"unanswered": "denied"}))],
        }),
    );
    let mut results = row(5, 13, Role::User, Vec::new());
    results.results = vec![place(4, "b", 0), place(4, "a", 1)];
    set(
        &mut results,
        json!({"part_keys": ["0", "1"],
        "notices": [{"part": 0, "call_key": "k-b", "send_id": "s-1", "sender": "example-module",
            "text": "a reminder", "delivered_as": "tool_result"}]}),
    );
    let mut note = row(6, 13, Role::User, vec![text("0", "wake up").with_tag(14)]);
    set(&mut note, json!({"sender": "core", "notice": true}));
    note.entry.notice = Some(NoticeOrigin::new("core"));
    let mut own = row(7, 14, Role::User, vec![text("0", "budget").with_tag(15)]);
    own.entry.notice = Some(NoticeOrigin::new("broca"));
    set(&mut own, json!({"written_at": 507}));
    let mut person = row(8, 15, Role::User, vec![text("0", "hello").with_tag(16)]);
    set(&mut person, json!({"sender": "core"}));
    person.entry.notice = Some(NoticeOrigin::new("core"));
    person.entry.written_at = 0;
    let page = vec![reply, results, note, own, person];

    let entries = travel(to_package(&page).unwrap());
    let lines: Vec<_> = entries
        .iter()
        .map(|entry| {
            let mut entry = entry.clone();
            entry.facts = None;
            json!(entry)
        })
        .collect();
    let sha256 = page[0].media[0].bytes.sha256();
    assert_eq!(
        lines[0],
        json!({
            "source_entry": 4, "source_mid": "m4-x", "role": "assistant",
            "at_ms": 504, "run": "run-1",
            "parts": [
                {"kind": "reasoning", "id": "0", "seal": "encrypted", "summary": "in short",
                 "signature": {"provider": "provider", "model": "model",
                    "data": STANDARD.encode(hidden)}},
                {"kind": "tool", "id": "2", "call_id": "a", "name": "catalog",
                 "input": {"item": 7}, "status": "completed",
                 "cut": {"lines_omitted": 1, "bytes_omitted": 20},
                 "output_parts": [
                    {"kind": "text", "text": "one"},
                    {"kind": "file", "media_ref": format!("{sha256}:a/b"), "mime": "a/b",
                     "bytes": 4, "sha256": sha256},
                    {"kind": "text", "text": "two"}],
                 "result_entry": 5, "result_index": 1},
                {"kind": "tool", "id": "3", "call_id": "b", "name": "catalog",
                 "input": {"item": 7}, "status": "completed",
                 "attachments": [{"kind": "file", "id": "0", "media_ref": format!("{sha256}:a/c"),
                    "mime": "a/c", "bytes": 4, "sha256": sha256}],
                 "delivered": [{"sender": "example-module", "template": "remind",
                    "text": "a reminder", "text_bytes": 10, "send_id": "s-1",
                    "forms": ["tool_result", "turn_system"]}],
                 "result_entry": 5, "result_index": 0},
                {"kind": "tool", "id": "4", "call_id": "c", "name": "catalog", "input": {},
                 "status": "denied"},
                {"kind": "opaque", "id": "7", "provider_kind": "provider.marker", "size": 7}],
        })
    );
    assert_eq!(
        lines[1],
        json!({"source_entry": 5, "source_mid": "m5-x", "role": "tool", "at_ms": 505,
            "parts": []})
    );
    let host = |line: &Value| line["parts"][0].get("host_written").cloned();
    assert_eq!(host(&lines[2]), Some(json!(true)));
    assert_eq!(host(&lines[3]), Some(json!(true)));
    // A module sends the person's own words too, and nothing says that these are a notice.
    assert_eq!(host(&lines[4]), None);
    assert_eq!(lines[4].get("at_ms"), None);

    let back = from_package(entries.clone(), &files).unwrap();
    assert!(!back[0].results_inline);
    assert_eq!(back[0].result_forms[0].order.len(), 3);
    assert_eq!(back[1].results, page[1].results);
    assert_eq!(back[2].entry.notice, page[2].entry.notice);
    assert_eq!(back[2].facts["sender"], "core");
    assert_eq!(back[2].facts["part_keys"], json!(["0"]));
    assert_eq!(back[1].facts["part_keys"], json!(["0", "1"]));
    // Its own runner's name isn't known elsewhere, so the note is a host's.
    assert_eq!(back[3].entry.notice, None);
    assert_eq!(back[3].facts["host_parts"], json!([{"part": "0"}]));
    assert_eq!(back[4].entry.notice, page[4].entry.notice);
    let again = json!(to_package(&back).unwrap()[3]);
    assert_eq!(host(&again), Some(json!(true)));

    let keep = Signatures::Keep {
        model: ModelHandle::new("provider", "model"),
        form: SignatureForm::OpenAiResponses,
    };
    let options = Options {
        first: 31,
        tag_before: 0,
        results: Results::OwnRow {
            id: &mut |row, mid| format!("results-{row}-{mid}"),
        },
        signatures: keep,
        unstored: Unstored::LeaveOut,
    };
    let stored = convert(back, options).unwrap();
    assert_eq!(stored.left_out.len(), 1);
    assert_eq!(kinds(&stored.rows[0]), ["redacted", "call", "call", "call"]);
    assert_eq!(stored.rides[0].sent.template.as_deref(), Some("remind"));
    assert_eq!(marks(&stored.rows[3])["host_parts"], json!([{"part": "0"}]));
}

/// A result can stand inline, with nothing in it, or without the call's side saying anything.
#[test]
fn a_result_of_another_runner_is_understood() {
    let entry = |parts: Value| {
        let entry = json!({
            "source_entry": 1, "source_mid": "m", "role": "assistant", "parts": parts});
        serde_json::from_value::<harness_move::Entry>(entry).unwrap()
    };
    let tool = |id: &str, more: Value| {
        let mut tool = json!({"kind": "tool", "id": id, "call_id": id, "name": "n", "input": {}});
        let more = more.as_object().unwrap().clone();
        tool.as_object_mut().unwrap().extend(more);
        tool
    };
    let page = |parts: Value| from_package(vec![entry(parts)], &files);
    let message = page(json!([
        tool("a", json!({"status": "completed"})),
        tool("b", json!({"status": "error", "output": "{}", "output_format": "json"})),
        tool("c", json!({"status": "error"})),
        {"kind": "reasoning", "id": "r", "summary": "in short"},
    ]))
    .unwrap()
    .remove(0);
    assert!(message.results_inline && !message.listed);
    let outputs: Vec<_> = message
        .entry
        .parts
        .iter()
        .filter_map(|part| match &part.body {
            PartBody::Tool(tool) => Some(tool.output.as_ref().map(|text| text.to_string())),
            _ => None,
        })
        .collect();
    assert_eq!(outputs, [Some("".into()), Some("{}".into()), None]);
    assert!(
        matches!(&message.entry.parts[3].body, PartBody::Reasoning { text: Some(words), .. } if words.as_str() == "in short")
    );

    let refused = |parts: Value| page(parts).unwrap_err().to_string();
    let slot = json!({"status": "completed", "result_entry": 2, "result_index": 0});
    let nowhere = refused(json!([tool("a", slot.clone())]));
    assert!(nowhere.contains("isn't in the page"), "{nowhere}");
    let mixed = refused(json!([
        tool("a", slot),
        tool("a", json!({"status": "completed"}))
    ]));
    assert!(mixed.contains("the same id"), "{mixed}");
    let half = refused(json!([tool(
        "a",
        json!({"status": "error", "result_index": 0})
    )]));
    assert!(half.contains("incomplete"), "{half}");
    // The contract's reader refuses this too. Here it stands for a caller that skipped the reader:
    // the result would be looked for in a message that is done.
    for at in [0, 1] {
        let slot = json!({"status": "completed", "result_entry": at, "result_index": 0});
        let before = refused(json!([tool("a", slot)]));
        assert!(before.contains("stands before its call"), "{before}");
    }
}

/// Antigravity keeps the result of one call beside it and the next one's in a message of its own.
/// The store has no such mixture, so the results at their calls join the first of the others.
#[test]
fn results_at_their_calls_join_those_in_a_later_message() {
    let result = |id: &str, call_id: &str, more: Value| {
        let mut part = json!({"kind": "tool", "id": id, "call_id": call_id, "name": "find",
            "input": {}, "status": "completed"});
        let more = more.as_object().unwrap().clone();
        part.as_object_mut().unwrap().extend(more);
        part
    };
    let said = |words: &str| json!({"output": words, "output_format": "text"});
    let apart = |words: &str, entry: u64, index: u64| {
        json!({"output": words, "output_format": "text", "result_entry": entry,
            "result_index": index})
    };
    let entry = |number: u64, role: &str, parts: Value| {
        let entry = json!({"source_entry": number, "source_mid": format!("m{number}"),
            "role": role, "at_ms": number, "parts": parts});
        serde_json::from_value::<harness_move::Entry>(entry).unwrap()
    };
    let entries = vec![
        entry(
            1,
            "user",
            json!([{"kind": "text", "id": "q", "text": "look"}]),
        ),
        entry(
            2,
            "assistant",
            json!([
                result("0", "here", said("beside")),
                result("1", "last", apart("two later", 4, 0)),
                // Completed without a word: its empty result stands beside it, too.
                result("2", "silent", json!({})),
                result("3", "next", apart("one later", 3, 1)),
            ]),
        ),
        // The first of the others has words of its own as well.
        entry(
            3,
            "user",
            json!([{"kind": "text", "id": "w", "text": "and this"}]),
        ),
        entry(4, "tool", json!([])),
    ];
    let messages = from_package(entries, &|_| unreachable!("no media")).unwrap();
    assert!(!messages[1].results_inline);
    let places = |at: usize| {
        let places = messages[at].results.iter();
        let places = places.map(|place| (place.call, place.call_id.as_str(), place.index));
        places.collect::<Vec<_>>()
    };
    assert_eq!(
        places(2),
        [(2, "next", 1), (2, "here", 2), (2, "silent", 3)]
    );
    assert_eq!(places(3), [(2, "last", 0)]);

    let mut id = |row: u64, _: &str| format!("added-{row}");
    let options = Options {
        first: 1,
        tag_before: 0,
        results: Results::OwnRow { id: &mut id },
        signatures: Signatures::Drop,
        unstored: Unstored::Refuse,
    };
    let converted = convert(messages, options).unwrap();
    let results: Vec<_> = converted
        .rows
        .iter()
        .flat_map(|row| &row.message.content)
        .filter_map(|block| match block {
            ContentBlock::ToolResult(result) => Some(result.tool_call_id.0.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(results, ["next", "here", "silent", "last"]);
    // Each call knows where its result went.
    let calls = &converted.places.messages[1].parts;
    assert!(calls.iter().all(|part| part.result.is_some()), "{calls:?}");
}

/// Antigravity keeps an empty answer as a message with nothing in it, in its place among those of
/// the other calls, and names it nowhere. The empty result goes there, because a row without any
/// result between the others would end them.
#[test]
fn an_empty_answer_at_its_call_goes_to_its_own_empty_message() {
    let call = |id: &str, more: Value| {
        let mut part = json!({"kind": "tool", "id": id, "call_id": id, "name": "find",
            "input": {}, "status": "completed", "output_format": "text"});
        let more = more.as_object().unwrap().clone();
        part.as_object_mut().unwrap().extend(more);
        part
    };
    let apart = |entry: u64| json!({"output": "x", "result_entry": entry, "result_index": 0});
    let here = || json!({"output": "", "output_bytes": 0});
    let entry = |number: u64, role: &str, parts: Value| {
        let entry = json!({"source_entry": number, "source_mid": format!("m{number}"),
            "role": role, "at_ms": number, "parts": parts});
        serde_json::from_value::<harness_move::Entry>(entry).unwrap()
    };
    let calls = |parts: Value| entry(2, "assistant", parts);
    let page = |calls: harness_move::Entry, empty: &[u64], next: Value| {
        let question = json!([{"kind": "text", "id": "q", "text": "look"}]);
        let mut entries = vec![entry(1, "user", question), calls];
        entries.extend((3..=5).map(|number| {
            let role = if empty.contains(&number) {
                "user"
            } else {
                "tool"
            };
            entry(number, role, json!([]))
        }));
        entries.push(entry(6, "assistant", next));
        from_package(entries, &|_| unreachable!("no media")).unwrap()
    };
    let places = |messages: &[NeutralMessage]| -> Vec<Vec<String>> {
        let places = messages[2..5].iter();
        places
            .map(|message| message.results.iter().map(|r| r.call_id.clone()).collect())
            .collect()
    };
    let done = || json!([{"kind": "text", "id": "t", "text": "done"}]);
    // Between two others, as the first of all, and behind the last.
    let between = json!([call("a", apart(3)), call("b", here()), call("c", apart(5))]);
    let first = json!([call("a", here()), call("b", apart(4)), call("c", apart(5))]);
    let last = json!([call("a", apart(3)), call("b", apart(4)), call("c", here())]);
    for (parts, empty) in [(between, 4), (first, 3), (last, 5)] {
        let messages = page(calls(parts), &[empty], done());
        assert_eq!(places(&messages), [["a"], ["b"], ["c"]], "{empty}");
        assert!(messages[2..5]
            .iter()
            .all(|message| message.results[0].index == 0));

        let mut id = |row: u64, _: &str| format!("added-{row}");
        let options = Options {
            first: 1,
            tag_before: 0,
            results: Results::OwnRow { id: &mut id },
            signatures: Signatures::Drop,
            unstored: Unstored::Refuse,
        };
        let converted = convert(messages, options).unwrap();
        // Every message keeps its number, and none is added.
        let rows = converted.places.messages.iter();
        let rows: Vec<_> = rows.map(|place| (place.row, place.added_row)).collect();
        assert_eq!(rows, (1..=6).map(|n| (Some(n), None)).collect::<Vec<_>>());
    }
    // An empty message that isn't in the place of the answer is none.
    let parts = json!([call("a", here()), call("b", apart(3)), call("c", apart(4))]);
    let messages = page(calls(parts), &[5], done());
    assert_eq!(places(&messages), [vec!["b", "a"], vec!["c"], vec![]]);
}

/// The package names a result's place at its call. Without the call in the page, the result would
/// be gone without a word.
#[test]
fn a_result_whose_call_is_not_in_the_page_is_refused() {
    let reply = row(1, 0, Role::Assistant, vec![call("0", done("t-1", "one"))]);
    let mut results = row(2, 0, Role::User, Vec::new());
    results.results = vec![place(1, "t-1", 0)];
    let alone = to_package(std::slice::from_ref(&results)).unwrap_err();
    let alone = alone.to_string();
    assert!(alone.contains("names no call of this page"), "{alone}");
    // The call is there, but another one is named beside it.
    results.results.push(place(1, "t-2", 1));
    let other = to_package(&[reply, results]).unwrap_err().to_string();
    assert!(other.contains("names no call of this page"), "{other}");
}

/// Two calls share an id, and each finds its own result by the place in the package.
#[test]
fn a_repeated_call_id_travels() {
    let calls = vec![
        call("0", done("same", "one")),
        call("1", running("same")),
        call("2", done("same", "three")),
    ];
    let reply = row(1, 0, Role::Assistant, calls);
    let mut results = row(2, 0, Role::User, Vec::new());
    results.results = vec![place(1, "same", 0), place(1, "same", 1)];
    let page = [reply, results];
    let entries = travel(to_package(&page).unwrap());
    let mut slots = Vec::new();
    for part in &entries[0].parts {
        if let PackagePart::Tool(tool) = part {
            slots.push(tool.result_slot().unwrap().map(|slot| slot.index));
        }
    }
    assert_eq!(slots, [Some(0), None, Some(1)]);
    let back = there_and_back(&page);
    assert_eq!(back[1].results, page[1].results);
}

/// Numbers in the facts count what the package's message holds: its parts and the results it
/// carries, but no result that stands inside its call.
#[test]
fn numbers_in_the_facts_are_counted_as_the_package_counts() {
    let mut reply = full_reply();
    reply.entry.parts.push(thought_part("9"));
    set(
        &mut reply,
        json!({"reasoning_summaries": [{"part": 5, "text": "in short"}]}),
    );
    reply.facts.remove("part_orders");
    let normal = normalize(reply.clone()).unwrap();
    let entries = travel(to_package(&[reply]).unwrap());
    let facts = &json!(entries[0].facts);
    assert_eq!(facts["reasoning_summaries"][0]["part"], 4);
    assert_eq!(facts["notices"][0]["part"], 2);
    assert_eq!(facts["notices"][1]["part"], 2);
    // From a normalized message it is the same. Its notices name the block of the result.
    assert_eq!(normal.facts["notices"][1]["part"], 3);
    let again = to_package(std::slice::from_ref(&normal)).unwrap();
    let again = json!(again[0].facts);
    assert_eq!(again["notices"], facts["notices"]);
    assert_eq!(again["reasoning_summaries"], facts["reasoning_summaries"]);
    let back = from_package(entries, &files).unwrap().remove(0);
    assert_eq!(back.facts["notices"][0]["part"], "2");
    let back = normalize(back).unwrap();
    assert_eq!(back.facts["notices"], normal.facts["notices"]);
    assert_eq!(back.facts["notices"][0]["part"], 3);
    assert_eq!(back.facts["reasoning_summaries"][0]["part"], 5);

    // Words around a result, with a frame around the last ones and a name for the file.
    let caller = row(1, 0, Role::Assistant, vec![call("a", done("a", "x"))]);
    let file = PartBody::File(FileMedia::inline("application/pdf", None));
    let parts = vec![Part::new("one", file), text("two", "hello")];
    let mut words = row(2, 0, Role::User, parts);
    words.results = vec![place(1, "a", 1)];
    words.media = vec![Medium {
        part: "one".into(),
        attachment: None,
        mime: "application/pdf".into(),
        bytes: b"application/pdf".to_vec().into(),
    }];
    let frame = json!({"code": "queued_message", "head_bytes": 1, "tail_bytes": 1});
    let mut framed = frame.clone();
    framed["part"] = json!("two");
    let edges = json!([{"part": "two#host_frame:head", "host_code": "queued_message"},
        {"part": "two#host_frame:tail", "host_code": "queued_message"}]);
    set(
        &mut words,
        json!({"host_frames": [framed], "host_parts": edges, "sender": "core"}),
    );
    let entries = travel(to_package(&[caller, words]).unwrap());
    let facts = json!(entries[1].facts);
    assert_eq!(facts["host_frames"][0]["part"], 2);
    // The frame's marks name no part. Whoever shows the message makes them from the frame.
    assert_eq!(facts.get("host_parts"), None);
    let with = |more: Value| {
        let mut entries = entries.clone();
        let mut facts = facts.as_object().unwrap().clone();
        facts.extend(more.as_object().unwrap().clone());
        entries[1].facts = Some(serde_json::from_value(facts.into()).unwrap());
        entries
    };
    let wrong = |fact: Value| from_package(with(fact), &files).unwrap_err().to_string();
    // Only a notice names a result.
    let result = wrong(json!({"file_names": [{"part": 1, "name": "a"}]}));
    assert!(
        result.contains("message 2") && result.contains("file_names"),
        "{result}"
    );
    let notice = json!({"part": 3, "send_id": "s", "sender": "core", "call_key": "k",
        "text": "x", "delivered_as": "tool_result"});
    let nothing = wrong(json!({ "notices": [notice] }));
    assert!(nothing.contains("missing part"), "{nothing}");

    let more = json!({"file_names": [{"part": 0, "name": "a.pdf"}]});
    let mut entries = with(more);
    // The words of the host are marked beside the frame.
    let PackagePart::File(file) = &entries[1].parts[0] else {
        panic!("a file")
    };
    assert_eq!(file.name, None);
    let mut note = harness_move::TextPart::new("three".into(), "a note".into());
    note.host_written = true;
    entries[1].parts.push(PackagePart::Text(note));
    let back = from_package(entries, &files).unwrap();
    assert!(matches!(&back[1].entry.parts[0].body,
        PartBody::File(file) if file.name.as_deref() == Some("a.pdf")));
    assert!(back[1].facts.get("file_names").is_none());
    assert_eq!(
        back[1].facts["part_keys"],
        json!(["one", "1", "two", "three"])
    );
    let page = leaving_out(back).unwrap();
    assert_eq!(page.left_out, []);
    let stored = marks(&page.rows[2]);
    assert_eq!(stored["host_frames"][0]["part"], 1);
    assert_eq!(stored["host_parts"], json!([{"part": "2"}]));
    let shown = json!([{"part": "1#host_frame:head", "host_code": "queued_message"},
        {"part": "1#host_frame:tail", "host_code": "queued_message"}, {"part": "2"}]);
    assert_eq!(restore(&page.rows).unwrap()[2].facts["host_parts"], shown);
    assert_eq!(stored["file_names"], json!([{"part": 0, "name": "a.pdf"}]));
}

fn thought_part(id: &str) -> Part {
    let text = Some("so".into());
    let text_bytes = Some(2);
    Part::new(id, PartBody::Reasoning { text, text_bytes })
}

/// What only a part says is added to the facts, in the form in which a read serves it.
#[test]
fn what_only_a_part_says_becomes_a_fact() {
    let entry = |role: &str, parts: Value, facts: Value| {
        let entry = json!({"source_entry": 1, "source_mid": "m", "role": role, "parts": parts,
            "facts": facts});
        let entry = serde_json::from_value::<harness_move::Entry>(entry).unwrap();
        from_package(travel(vec![entry]), &files).unwrap().remove(0)
    };
    let words = |id: &str, by_host: bool| json!({"kind": "text", "id": id, "text": "x", "host_written": by_host});
    let parts = json!([words("a", true), words("b", false), words("c", true)]);
    let marks = json!([{"part": "c", "host_code": "interrupted"}]);
    let message = entry("user", parts, json!({"written_at": 1, "host_parts": marks}));
    let expected = json!([{"part": "a"}, {"part": "c", "host_code": "interrupted"}]);
    assert_eq!(message.facts["host_parts"], expected);

    let call = |id: &str, status: &str| {
        json!({"kind": "tool", "id": id, "call_id": id, "name": "n", "input": {},
            "status": status})
    };
    let parts = json!([call("a", "error"), call("b", "denied")]);
    let times = json!([{"tool_call_id": "a", "started_at": 5}]);
    let message = entry(
        "assistant",
        parts,
        json!({"written_at": 1, "tool_times": times}),
    );
    let expected = json!([{"tool_call_id": "a", "started_at": 5},
        {"tool_call_id": "b", "unanswered": "denied"}]);
    assert_eq!(message.facts["tool_times"], expected);
}

/// A plan without a closing word stays distinct from a reply whose plan is unknown.
#[test]
fn a_package_preserves_all_three_closing_word_choices() {
    let words = [Some(json!("sent")), Some(Value::Null), None];
    let page: Vec<_> = (1..)
        .zip(&words)
        .map(|(ordinal, word)| {
            // A move carries no part numbers. With one text per message, the destination
            // counts from one again and should reconstruct these exact entries.
            let part = text("0", "Done.").with_tag(ordinal);
            let mut reply = row(ordinal, ordinal - 1, Role::Assistant, vec![part]);
            let written_at = reply.entry.written_at;
            set(
                &mut reply,
                json!({"written_at": written_at, "part_keys": ["0"], "tool_calls": []}),
            );
            if let Some(word) = word {
                set(&mut reply, json!({"turn_end_word": word}));
            }
            reply
        })
        .collect();
    let said = |messages: &[NeutralMessage]| -> Vec<Option<Value>> {
        let facts = messages.iter().map(|message| &message.facts);
        facts
            .map(|facts| facts.get("turn_end_word").cloned())
            .collect()
    };

    let told = from_package(travel(to_package(&page).unwrap()), &files).unwrap();
    assert_eq!(said(&told), words);
    let rows = encode_page(told).unwrap();
    let stored: Vec<_> = rows
        .iter()
        .map(|row| row.facts.reply().turn_end_word.map(|stamp| json!(stamp)))
        .collect();
    assert_eq!(stored, words);
    assert_reads_closed(&rows, &page);
    assert_eq!(said(&decode_page(&rows).unwrap()), words);

    for (entry, expected) in to_package(&page).unwrap().iter().zip(&words) {
        assert_eq!(json!(entry.facts).get("turn_end_word"), expected.as_ref());
    }
    assert_eq!(said(&there_and_back(&page)), words);
}

#[test]
fn a_user_message_never_has_a_closing_word() {
    for word in [json!("sent"), Value::Null] {
        let mut user = row(1, 0, Role::User, vec![text("0", "sent")]);
        set(&mut user, json!({"written_at": 1}));
        assert!(encode_page(vec![user.clone()]).is_ok());
        set(&mut user, json!({"turn_end_word": word}));
        assert!(encode_page(vec![user]).is_err());
    }
}
