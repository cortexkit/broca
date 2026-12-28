//! Generated chats: each comes back as it was, or is refused by name.
//!
//! `encode_page` compares what it wrote with what it was given, after both went through
//! `normalize`. A loss inside `normalize` would pass that comparison, so this test has its own
//! account of what a reader can ask for ([`seen`]) and takes it from the messages as they came.

use std::collections::BTreeMap;

use cortexkit_role_compaction::part::Opaque;

use super::*;
use crate::{ResultCut, ResultForm, ResultItem};

/// A small generator of repeatable choices (xorshift).
pub(super) struct Dice(pub(super) u64);

impl Dice {
    fn roll(&mut self, sides: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % sides
    }

    pub(super) fn one_in(&mut self, sides: u64) -> bool {
        self.roll(sides) == 0
    }

    fn pick<T: Clone>(&mut self, from: &[T]) -> T {
        from[self.roll(from.len() as u64) as usize].clone()
    }
}

/// A chat of a few turns. With `odd`, some messages have what no stored form exists for.
pub(super) fn chat(dice: &mut Dice, odd: bool) -> Vec<NeutralMessage> {
    let mut chat = Vec::new();
    let mut tag = dice.roll(3);
    while chat.len() < 5 {
        let ordinal = chat.len() as u64 + 1;
        let inline = dice.one_in(2);
        let mut message = match dice.roll(4) {
            0 | 1 => reply(dice, ordinal, inline, odd),
            2 => row(ordinal, 0, Role::System, vec![text("0", "a rule")]),
            _ => prompt(dice, ordinal),
        };
        facts(dice, &mut message, odd);
        number(dice, &mut message, &mut tag, odd);
        let waiting: Vec<_> = message
            .entry
            .parts
            .iter()
            .filter_map(|part| match &part.body {
                PartBody::Tool(tool) if tool.output.is_some() && !message.results_inline => {
                    Some(tool.call_id.clone())
                }
                _ => None,
            })
            .collect();
        chat.push(message);
        if !waiting.is_empty() {
            results(dice, &mut chat, waiting, ordinal, &mut tag, odd);
        }
    }
    chat
}

/// Give some results of `chat` a cut and an order of texts around their files, and some messages an
/// opaque part at their end.
pub(super) fn with_forms(dice: &mut Dice, chat: &mut [NeutralMessage]) {
    for message in chat {
        for part in &mut message.entry.parts {
            let PartBody::Tool(tool) = &mut part.body else {
                continue;
            };
            let Some(output) = tool.output.as_ref().map(|output| output.to_string()) else {
                continue;
            };
            let mut form = ResultForm {
                part: part.id.clone(),
                cut: dice.one_in(3).then(|| ResultCut::new(2, 30)),
                order: Vec::new(),
            };
            if tool.output_format == OutputFormat::Text && dice.one_in(3) {
                form.order.push(ResultItem::Text(output.as_str().into()));
                let files = tool.attachments().iter();
                form.order
                    .extend(files.map(|file| ResultItem::File(file.id.clone())));
                form.order.push(ResultItem::Text("the end".into()));
                let output = format!("{output}\nthe end");
                tool.output_bytes = Some(output.len() as u64);
                tool.output = Some(output.into());
            }
            if form.cut.is_some() || !form.order.is_empty() {
                message.result_forms.push(form);
            }
            part.digest = body_digest(part.seal.clone(), &part.body);
        }
        let orders = message.facts.contains_key("part_orders");
        if message.entry.role == Role::Assistant && !orders && dice.one_in(4) {
            let marker = Opaque::new("provider.marker").with_size(dice.roll(9));
            let part = Part::new("marker", PartBody::Opaque(marker));
            message.entry.parts.push(part);
        }
    }
}

fn reply(dice: &mut Dice, ordinal: u64, inline: bool, odd: bool) -> NeutralMessage {
    let mut parts = Vec::new();
    let mut media = Vec::new();
    for at in 0..dice.roll(6) {
        // Pi and Claude Code name a call's part by the call, OpenCode by its position.
        let id = at.to_string();
        let call_id = format!("call-{at}");
        parts.push(match dice.roll(5) {
            0 => text(&id, dice.pick(&["", "words", "§ more words"])),
            1 => {
                let words = dice.pick(&[Some("a thought"), None]);
                let text_bytes = match words {
                    Some(words) => Some(words.len() as u64),
                    None if odd && dice.one_in(3) => Some(3),
                    None => dice.pick(&[Some(0), None]),
                };
                let text = words.map(Into::into);
                let seal = dice.pick(&[Seal::None, Seal::Signed, Seal::Encrypted]);
                Part::new(id, PartBody::Reasoning { text, text_bytes }).with_seal(seal)
            }
            2 => call(if inline { &id } else { &call_id }, running(&call_id)),
            _ => {
                let mut statuses = vec![ToolStatus::Completed, ToolStatus::Error];
                statuses.push(ToolStatus::Denied);
                let output = dice.pick(&["", "found", r#"{"a":1}"#, r#"{ "a": 1.0 }"#]);
                let format = dice.pick(&[OutputFormat::Text, OutputFormat::Json]);
                let mut tool = answered(&call_id, dice.pick(&statuses), output)
                    .with_output_format(format)
                    .with_provider_executed(dice.one_in(5));
                let id = if inline { id } else { call_id };
                if dice.one_in(4) {
                    let mime = dice.pick(&["image/svg+xml", "application/pdf"]);
                    let file = FileMedia::inline(mime, None);
                    let item = AttachmentItem::File(file);
                    tool.set_attachments(vec![Attachment::new("7", item)]);
                    media.push(medium(&id, Some("7"), mime));
                }
                if odd && dice.one_in(6) {
                    tool.set_approval(Some(Approval::new(true)));
                }
                call(&id, tool)
            }
        });
    }
    let mut message = row(ordinal, 0, Role::Assistant, parts);
    message.media = media;
    message.results_inline = inline;
    if dice.one_in(3) {
        message.entry.generated_under = Some(AppliedView::new(2, "b".repeat(64)));
    }
    message
}

fn prompt(dice: &mut Dice, ordinal: u64) -> NeutralMessage {
    let mut parts = vec![text("text", dice.pick(&["please", "", "go on"]))];
    let mut media = Vec::new();
    for at in 0..dice.roll(3) {
        let id = format!("file:{at}");
        let mime = dice.pick(&["application/pdf", "image/svg+xml", "text/csv"]);
        let mut file = FileMedia::inline(mime, None);
        file.name = dice.pick(&[None, Some("report".into()), Some("ü".repeat(520))]);
        media.push(medium(&id, None, mime));
        parts.push(Part::new(id, PartBody::File(file)));
    }
    let mut message = row(ordinal, 0, Role::User, parts);
    message.media = media;
    message
}

fn medium(part: &str, attachment: Option<&str>, mime: &str) -> Medium {
    Medium {
        part: part.into(),
        attachment: attachment.map(str::to_owned),
        mime: mime.into(),
        bytes: mime.as_bytes().to_vec().into(),
    }
}

/// What the harness recorded beside the message.
fn facts(dice: &mut Dice, message: &mut NeutralMessage, odd: bool) {
    if dice.one_in(8) {
        message.listed = false;
        return;
    }
    let ordinal = message.entry.ordinal;
    let mut maybe = |name: &str, value: Value| {
        if dice.one_in(3) {
            message.facts.insert(name.into(), value);
        }
    };
    maybe("created_at", json!(ordinal));
    maybe("completed_at", json!(ordinal + 1));
    maybe("sender", json!("example-module"));
    maybe("send_id", json!("send"));
    maybe("client_message_id", json!("client"));
    maybe("reply_method", json!("say"));
    let word = match ordinal % 2 {
        0 => json!("sent"),
        _ => Value::Null,
    };
    if message.entry.role == Role::Assistant {
        maybe("turn_end_word", word);
    }
    maybe("delivered_as", json!({"mode": "steer"}));
    maybe(
        "run",
        json!({"run_id": "run", "episode": "1", "final": ordinal.is_multiple_of(2)}),
    );
    maybe("runner_entry", json!({"code": "host_stored_no_reply"}));
    if message.entry.role == Role::Assistant {
        maybe(
            "model_fallback",
            json!({"requested": "one", "answered": "two"}),
        );
    }
    if odd {
        maybe("later_member", json!(1));
    }
    // An entry that a runner wrote itself has no model.
    let by_model =
        message.entry.role == Role::Assistant && !message.facts.contains_key("runner_entry");
    if by_model && dice.one_in(3) {
        let model = json!({"provider": "example-provider", "model": "vendor/model"});
        message.facts.insert("reply_model".into(), model);
    }
    let mut calls = Vec::new();
    let mut times = Vec::new();
    for part in &message.entry.parts {
        let PartBody::Tool(tool) = &part.body else {
            continue;
        };
        let id = &tool.call_id;
        let mut call = item(id, json!({}));
        let mut time = item(id, json!({}));
        if !dice.one_in(4) {
            call["call_key"] = json!(format!("m{ordinal}/{id}"));
        }
        if dice.one_in(3) {
            call["call_carrier"] = json!("elsewhere");
        }
        if dice.one_in(3) {
            call["dispatched_to"] = json!("example-tools");
        }
        for name in ["started_at", "finished_at", "schema_pin", "name"] {
            if dice.one_in(3) {
                time[name] = match name {
                    "schema_pin" => json!("tp1.pin"),
                    "name" => json!("search"),
                    _ => json!(ordinal * 10),
                };
            }
        }
        let words = ["denied", "not_executed", "cancelled", "interrupted", "lost"];
        if dice.one_in(3) {
            time["unanswered"] = json!(words[dice.roll(if odd { 5 } else { 3 }) as usize]);
            if dice.one_in(2) {
                time["reason"] = json!("arguments_incomplete");
            }
        } else if tool.output.is_none() && dice.one_in(3) {
            call["indeterminate"] = json!(true);
        }
        if odd && dice.one_in(8) {
            time["output_bytes"] = json!(5);
        }
        calls.push(call);
        if !dice.one_in(5) {
            times.push(time);
        }
    }
    if dice.one_in(2) {
        times.reverse();
    }
    if !calls.is_empty() {
        set(message, json!({"tool_calls": calls, "tool_times": times}));
    }
}

/// Give the parts their numbers, as a harness does, or leave them out where it can't know them.
fn number(dice: &mut Dice, message: &mut NeutralMessage, tag: &mut u64, odd: bool) {
    *tag += dice.pick(&[0, 0, 3]);
    message.tag_base = Some(*tag);
    let entry = &mut message.entry;
    entry.numbers_unknown = dice.one_in(10);
    for part in &mut entry.parts {
        part.omitted = dice.one_in(10) || !message.listed;
        let numbered = match &part.body {
            PartBody::Text { .. } => entry.role != Role::System,
            PartBody::Tool(tool) => !tool.provider_executed,
            _ => false,
        };
        if numbered && !part.omitted && !entry.numbers_unknown {
            *tag += dice.pick(&[1, 1, 1, 2]);
            part.tag = Some(*tag);
        }
        if odd && dice.one_in(40) {
            part.tag = Some(1);
        }
    }
    let numbers = message.entry.parts.iter().filter_map(|part| part.tag);
    *tag = numbers.max().unwrap_or(0).max(*tag);
}

/// The messages that carry the results of reply `caller`'s calls, with a person's words in some,
/// and notices that rode on them.
fn results(
    dice: &mut Dice,
    chat: &mut Vec<NeutralMessage>,
    mut waiting: Vec<String>,
    caller: u64,
    tag: &mut u64,
    odd: bool,
) {
    if dice.one_in(2) {
        waiting.reverse();
    }
    while !waiting.is_empty() {
        let ordinal = chat.len() as u64 + 1;
        let taken = 1 + dice.roll(waiting.len() as u64) as usize;
        let words = dice.one_in(3);
        let parts = Vec::from_iter(words.then(|| text("0", "and this")));
        let mut message = row(ordinal, 0, Role::User, parts);
        let mut notices = Vec::new();
        for (at, call_id) in waiting.drain(..taken).enumerate() {
            let index = at + usize::from(words);
            message.results.push(place(caller, &call_id, index));
            let reply = &mut chat[caller as usize - 1];
            let calls = reply.facts.get("tool_calls").and_then(Value::as_array);
            let made = |call: &&Value| call["tool_call_id"] == json!(call_id);
            let call = calls.and_then(|calls| calls.iter().find(made)).cloned();
            let Some(key) = call.as_ref().and_then(|call| call.get("call_key")) else {
                continue;
            };
            if !dice.one_in(3) {
                continue;
            }
            let mut notice = json!({"part": index, "call_key": key, "send_id": "s",
                "sender": "example-module", "text": "a reminder",
                "delivered_as": dice.pick(&["tool_result", "turn_system"])});
            if let Some(carrier) = call.as_ref().and_then(|call| call.get("call_carrier")) {
                notice["call_carrier"] = carrier.clone();
            }
            if odd && dice.one_in(4) {
                notice["call_carrier"] = json!("someone");
            }
            notices.push(notice);
            for part in &mut reply.entry.parts {
                if let PartBody::Tool(tool) = &mut part.body {
                    if tool.call_id == call_id {
                        let ride = Delivered::new("example-module", "a reminder");
                        tool.set_delivered(vec![ride.with_forms(vec![RideForm::ToolResult])]);
                    }
                }
            }
        }
        if !notices.is_empty() {
            set(&mut message, json!({"notices": notices}));
        }
        number(dice, &mut message, tag, odd);
        chat.push(message);
    }
}

/// What a reader can ask of a chat, without the names of parts, which sealing gives anew.
pub(super) fn seen(chat: &[NeutralMessage]) -> Vec<Value> {
    chat.iter()
        .map(|message| {
            let entry = &message.entry;
            let parts: Vec<_> = entry
                .parts
                .iter()
                .map(|part| {
                    let (words, call) = match &part.body {
                        PartBody::Text { text } => (json!(text), Value::Null),
                        PartBody::Reasoning { text, text_bytes } => {
                            (json!([text, text_bytes]), Value::Null)
                        }
                        PartBody::File(file) => {
                            let name = file.name.as_deref().map(|name| {
                                let whole = name
                                    .char_indices()
                                    .filter(|(at, c)| at + c.len_utf8() <= 1024);
                                whole.map(|(_, c)| c).collect::<String>()
                            });
                            (json!([file.mime, name]), Value::Null)
                        }
                        PartBody::Tool(tool) => (json!(tool.output), seen_call(tool)),
                        other => panic!("not generated: {other:?}"),
                    };
                    let empty = matches!(&part.body, PartBody::Text { text } if text.is_empty());
                    json!([words, call, part.omitted, part.tag.filter(|_| !empty)])
                })
                .collect();
            let places: Vec<_> = message
                .results
                .iter()
                .map(|place| json!([place.call, place.call_id, place.index]))
                .collect();
            let media: BTreeMap<_, _> = message
                .media
                .iter()
                .enumerate()
                .map(|(at, medium)| (at, (&medium.mime, medium.bytes.size())))
                .collect();
            json!([
                entry.ordinal,
                entry.mid,
                entry.role,
                entry.written_at,
                entry.numbers_unknown,
                entry.generated_under,
                parts,
                places,
                media,
                message.tag_base,
                message.listed,
                seen_facts(message),
            ])
        })
        .collect()
}

fn seen_call(tool: &ToolPart) -> Value {
    let rides = tool.delivered().unwrap_or_default().iter();
    let rides: Vec<_> = rides.map(|ride| json!([ride.sender, ride.text])).collect();
    // A closed call without a result has ended, also where the harness still says that it runs.
    let status = match tool.status {
        ToolStatus::Running => &ToolStatus::Error,
        ref status => status,
    };
    json!([
        tool.call_id,
        tool.name,
        tool.input.parse(),
        tool.provider_executed,
        status,
        tool.output_format,
        tool.output_bytes,
        tool.attachments().len(),
        rides,
    ])
}

/// The facts by name, those of the calls by call. What is absent and what says nothing are one, and
/// so is what the call's own part says.
fn seen_facts(message: &NeutralMessage) -> Value {
    let mut facts = message.facts.clone();
    facts.remove("written_at");
    let bytes = |id: &str| {
        let mut parts = message.entry.parts.iter();
        parts.find_map(|part| match &part.body {
            PartBody::Tool(tool) if tool.call_id == id => Some(json!(tool.output_bytes)),
            _ => None,
        })
    };
    let mut calls = BTreeMap::<String, Map<String, Value>>::new();
    for list in ["tool_calls", "tool_times"] {
        let items = facts.remove(list);
        for item in items.iter().flat_map(|items| items.as_array().unwrap()) {
            let id = item["tool_call_id"].as_str().unwrap();
            let call = calls.entry(id.to_owned()).or_default();
            for (name, value) in item.as_object().unwrap() {
                let follows = match name.as_str() {
                    "tool_call_id" => true,
                    "indeterminate" => value == &json!(false),
                    "output_bytes" => Some(value) == bytes(id).as_ref(),
                    _ => false,
                };
                if !follows {
                    call.insert(name.clone(), value.clone());
                }
            }
        }
    }
    calls.retain(|_, known| !known.is_empty());
    json!([facts, calls])
}

#[test]
fn a_generated_chat_comes_back_or_is_refused_by_name() {
    let mut dice = Dice(0x1222_2026);
    let (mut same, mut refused) = (0, 0);
    let mut stored = std::collections::BTreeSet::new();
    let mut reasons = BTreeMap::<String, usize>::new();
    for round in 0..4_000 {
        let odd = round % 2 == 1;
        let chat = chat(&mut dice, odd);
        match encode_page(chat.clone()) {
            Ok(rows) => {
                let read = decode_page(&rows).unwrap();
                assert_reads_closed(&rows, &read);
                for (read, chat) in seen(&read).iter().zip(seen(&chat)) {
                    let fields = read.as_array().unwrap().iter();
                    for (at, (read, chat)) in fields.zip(chat.as_array().unwrap()).enumerate() {
                        assert_eq!(read, chat, "round {round}, field {at}");
                    }
                }
                same += 1;
                for row in &rows {
                    if let Value::Object(members) = marks(row) {
                        stored.extend(members.keys().cloned());
                    }
                }
            }
            Err(ConvertError::Unsupported { ordinal, reason }) => {
                assert!((1..=chat.len() as u64).contains(&ordinal), "{reason}");
                refused += 1;
                *reasons.entry(reason).or_default() += 1;
            }
            Err(other) => panic!("round {round}: {other}"),
        }
    }
    println!("{same} came back, {refused} were refused: {reasons:#?}");
    // Both ways out are really taken, and the chats have what the test is about.
    assert!(same > 1_000 && refused > 300, "{same} and {refused}");
    for member in [
        "completed_at",
        "file_names",
        "listed",
        "model_fallback",
        "notice_modes",
        "numbers_unknown",
        "omitted",
        "part_numbers",
        "run",
        "runner_entry",
        "tools",
    ] {
        assert!(stored.contains(member), "no chat stored {member}");
    }
}
