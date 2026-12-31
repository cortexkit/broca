//! What a person reads of a chat is the same after a move as before it, message for message.
//!
//! [`stay_the_same`] says so of any chat, and the scenarios of other test modules call it on the
//! chats they make. The test here makes one that has everything a message can have beside it.
//!
//! # What may differ
//!
//! [`moved`] and [`sealed`] are the only places that let something differ. Nearly all of it stands
//! in the message itself, not beside it. It either says how a request is built or has no place in
//! the package that a chat moves in:
//!
//! - `turn_system` of a system message says where the next request puts it. A system message that
//!   came along stays at its place.
//! - Two calls of one message can share an id. The later one gets an id of its own, since a
//!   result finds its call by the id.
//! - Which module failed and with what code (`code`, `module`, `detail`, `nothing_sent`). The
//!   package has one text for a result, the one that the model got, and that says all of them.
//! - The text of a failed result is stored as an error's text (`kind`). The package says that the
//!   call failed and what came back, not whether its tool or this module said so.
//! - `is_error` of a denied call. Every record of one says that it failed.
//! - A block that nobody but the provider can read, when no request can send it back any more:
//!   its note that it went on with another model, its own items, an encrypted thought without a
//!   summary. The converter has no row for it. The parts after it move up, and so do their names.
//!
//! A seal empties what a provider signed or encrypted, in a chat that never moved as well.

use broca_protocol::content::{EncryptedReasoningFormat, MediaKind, MediaRef};
use broca_protocol::{RunFinishReason, ToolCallId};
use broca_session_store::record::{
    CallDisplayFact, EntryFacts, Notice, PartKind, ReasoningSummary, Record, ResultAppend, RichUi,
    RideEnvelope, RideForm, RideNotice, TurnFacts, Unanswered,
};
use broca_session_store::session::{Carry, Cold, NewInputMedia};
use broca_session_store::synthetic::{self, Runs, Shape};

use super::*;

/// Everything that reads say of one message, by where they say it.
type Said = BTreeMap<&'static str, Value>;

/// What reads say of every message of `session`, by its number.
async fn said<B: SessionBackend>(session: &Session<B>, parts: &dyn Parts) -> BTreeMap<u64, Said> {
    said_on_pages_of(None, session, parts).await
}

/// [`said`], read in pages of at most `limit` messages.
async fn said_on_pages_of<B: SessionBackend>(
    limit: Option<u64>,
    session: &Session<B>,
    parts: &dyn Parts,
) -> BTreeMap<u64, Said> {
    let Served { first, newest } = Served::of(session);
    let mut said = BTreeMap::<u64, Said>::new();
    let mut note = |ordinal: u64, place, value| {
        said.entry(ordinal).or_default().insert(place, value);
    };
    for (place, everything) in [("plain", false), ("read", true)] {
        let mut from = first;
        while from <= newest {
            let mut request = crate::serve::SessionReadRequest::new(bind(), Some(from), limit);
            request.include_display_facts = everything;
            request.include_rich_ui = everything;
            request.include_reply_method = everything;
            request.include_turn_end_word = everything;
            let page = crate::store_read::serve_view(session, parts, &request).await;
            let page = page.unwrap();
            from = page.messages.last().unwrap().ordinal + 1;
            for message in &page.messages {
                note(message.ordinal, place, json!(message));
                if everything {
                    // Both forms of the history are made of this page.
                    let row = crate::history::display_row(message, false, None);
                    note(message.ordinal, "display", json!(row));
                    let at = message.written_at.unwrap_or_default();
                    let raw = crate::history::raw_entry(message, at);
                    note(message.ordinal, "raw", raw);
                }
            }
        }
    }
    said
}

/// The members `names` of `value` taken out, wherever they stand.
fn without(value: &mut Value, names: &[&str]) {
    match value {
        Value::Object(members) => {
            members.retain(|name, _| !names.contains(&name.as_str()));
            members.values_mut().for_each(|value| without(value, names));
        }
        Value::Array(items) => items.iter_mut().for_each(|item| without(item, names)),
        _ => {}
    }
}

fn blocks(said: &Said) -> impl Iterator<Item = &Value> {
    said["plain"]["message"]["content"]
        .as_array()
        .unwrap()
        .iter()
}

fn repeats_an_id(said: &Said) -> bool {
    let mut ids = BTreeSet::new();
    let mut calls = blocks(said).filter(|block| block["type"] == "tool_call");
    calls.any(|call| !ids.insert(call["tool_call_id"].as_str()))
}

/// The kinds of blocks that nobody but the provider can read.
const PROVIDERS_OWN: [&str; 3] = ["provider_fallback", "provider_item", "redacted_reasoning"];

fn is_providers_own(kind: &Value) -> bool {
    kind.as_str()
        .is_some_and(|kind| PROVIDERS_OWN.contains(&kind))
}

/// Takes out of what is said of one message, before and after a move, what a move may change.
/// `twins` says that a message of the chat makes two calls with one id.
fn moved(before: &mut Said, after: &mut Said, twins: bool) {
    let cut = blocks(before).count() != blocks(after).count();
    let mut names = BTreeSet::new();
    assert_eq!(
        before["read"].get("turn_end_word"),
        after["read"].get("turn_end_word")
    );
    for (own, came) in blocks(before).zip(blocks(after)).filter(|_| !cut) {
        let text = |block: &Value| block["output"]["message"].as_str().map(str::to_owned);
        if own["output"]["code"].is_string() {
            let (own_text, whole) = (text(own).unwrap(), text(came).unwrap());
            assert!(whole.starts_with(&own_text), "{whole}");
            for name in ["code", "module", "detail"] {
                let said = own["output"][name].as_str().unwrap_or_default();
                assert!(whole.contains(said), "{said} isn't in {whole}");
            }
            names.extend(["code", "module", "detail", "nothing_sent"]);
        }
        if own["is_error"] != came["is_error"] {
            assert_eq!(own["output"]["kind"], "denied", "{own}");
            assert_eq!(came["is_error"], true);
            names.insert("is_error");
        }
    }
    let failed = names.contains("code");
    if before["plain"]["role"] == "system" {
        names.insert("turn_system");
    }
    if twins {
        names.insert("tool_call_id");
    }
    if cut {
        names.extend(["part", "part_keys", "part_orders"]);
    }
    let names: Vec<_> = names.into_iter().collect();
    for value in before.values_mut().chain(after.values_mut()) {
        let blocks = value.pointer_mut("/message/content");
        if let Some(blocks) = blocks.and_then(Value::as_array_mut) {
            if cut {
                blocks.retain(|block| !is_providers_own(&block["type"]));
            }
            for block in blocks.iter_mut() {
                let is_error = block["is_error"] == true;
                let Some(output) = block.get_mut("output") else {
                    continue;
                };
                if is_error && output["kind"] == "text" {
                    *output = json!({"kind": "error", "message": output["text"]});
                }
                if failed {
                    without(output, &["message"]);
                }
            }
        }
        if let Some(parts) = value.get_mut("parts").and_then(Value::as_array_mut) {
            if cut {
                parts.retain(|part| !is_providers_own(&part["kind"]));
            }
        }
        without(value, &names);
    }
}

/// Takes out what a seal empties.
fn sealed(before: &mut Said, after: &mut Said, _twins: bool) {
    let hides = blocks(before).any(|block| block["type"] == "redacted_reasoning");
    for value in before.values_mut().chain(after.values_mut()) {
        without(value, &["signature", "thought_signature", "data"]);
        // A display row takes the words of an encrypted thought from its block. The page still has
        // them in `reasoning_summaries`.
        if let Some(parts) = value.get_mut("parts").and_then(Value::as_array_mut) {
            if hides {
                parts.retain(|part| part["type"] != "reasoning" && part["type"] != "other");
            }
        }
    }
}

type Forgive = fn(&mut Said, &mut Said, bool);

/// Compares what was said `before` with what is said `after`, of each message that was there.
fn same(when: &str, before: &BTreeMap<u64, Said>, after: &BTreeMap<u64, Said>, forgive: Forgive) {
    let twins = before
        .values()
        .any(|said| said.contains_key("plain") && repeats_an_id(said));
    let mut differ = Vec::new();
    for (ordinal, before) in before {
        let mut before = before.clone();
        let mut after = after[ordinal].clone();
        forgive(&mut before, &mut after, twins);
        for (place, before) in &before {
            let mut names: BTreeSet<_> = before.as_object().unwrap().keys().collect();
            names.extend(after[place].as_object().unwrap().keys());
            for name in names {
                let [before, after] = [&before[name], &after[place][name]];
                if before != after {
                    let what = format!("{name} of message {ordinal} on a {place} page");
                    differ.push(format!("{what}: {before} became {after}"));
                }
            }
        }
    }
    assert!(differ.is_empty(), "{when}:\n{}", differ.join("\n"));
}

/// Another runner can seal rows that this module wrote, and then hands the chat back. Its rows have
/// a reader of their own. `open` is what a page says of the rows of `session` while they are open,
/// and that reader says the same of them, on the page and in the display row. The other comparisons
/// can't tell when an open row never says something, since it is missing before and after a move.
async fn same_when_closed<B: SessionBackend>(session: &Session<B>, open: &BTreeMap<u64, Said>) {
    let entries = session.entries(1, open.len()).await.unwrap();
    let rows = entries.iter().map(|entry| broca_neutral::ClosedRow {
        message: &entry.message,
        facts: entry.state.facts.as_deref().unwrap(),
        turn: entry.state.turn.as_deref(),
    });
    let mut rows = broca_neutral::read_closed(&rows.collect::<Vec<_>>())
        .unwrap()
        .into_iter();
    // A page of closed rows is made the same way, up to what its rows say.
    let mut request = crate::store_reads::PageRequest {
        from_ordinal: Some(1),
        include_display_facts: true,
        include_rich_ui: true,
        include_reply_method: true,
        include_turn_end_word: true,
        without_imported_facts: true,
        ..Default::default()
    };
    let nothing = MemoryParts::default();
    let mut closed = BTreeMap::new();
    while closed.len() < open.len() {
        let page = crate::store_read::page(session, &nothing, None, &request, Some(None)).await;
        for mut message in page.unwrap().response.messages {
            let row = rows.next().unwrap();
            crate::chat_parts::closed_rows::set_closed(
                &mut message,
                row.facts,
                &row.entry,
                &request,
            )
            .unwrap();
            request.from_ordinal = Some(message.ordinal + 1);
            let row = crate::history::display_row(&message, true, None);
            let said = Said::from([("read", json!(message)), ("display", json!(row))]);
            closed.insert(message.ordinal, said);
        }
    }
    let open = open.iter().map(|(ordinal, said)| {
        let said = ["read", "display"].map(|place| (place, said[place].clone()));
        (*ordinal, Said::from(said))
    });
    same("closed", &open.collect(), &closed, |open, closed, _| {
        // A call that ended without an answer, and without a word for why, was interrupted. The page
        // of an open row says so, and that of a closed one leaves it to its reader.
        for said in [open, closed]
            .into_iter()
            .flat_map(|said| said.values_mut())
        {
            for calls in ["tool_times", "parts"] {
                let calls = said.get_mut(calls).and_then(Value::as_array_mut);
                for call in calls.into_iter().flatten() {
                    let call = call.as_object_mut().unwrap();
                    if call.get("unanswered") == Some(&json!("interrupted")) {
                        call.remove("unanswered");
                    }
                }
            }
        }
    });
}

/// Checks that a chat which came in with the entries `came` and is still open leaves with them again:
/// each message carries on what it brought beside it, for the reader after the next one.
fn carried_on(came: &[Entry], leaves: &[Entry]) {
    let leaves: BTreeMap<_, _> = leaves
        .iter()
        .map(|entry| (&entry.source_mid, entry))
        .collect();
    for came in came {
        // A message with nothing in it that can be stored has no row.
        let Some(leaves) = leaves.get(&came.source_mid) else {
            assert!(came.parts.iter().all(|part| !matches!(part, Part::Text(_))));
            continue;
        };
        let whole = came.parts.len() == leaves.parts.len();
        let own_row = |part: &Part| matches!(part, Part::Tool(tool) if tool.result_entry.is_some());
        let split = leaves.parts.iter().any(own_row) && !came.parts.iter().any(own_row);
        let [mut came, mut leaves] = [came, leaves].map(|entry| json!(entry.facts));
        assert_eq!(came.get("turn_end_word"), leaves.get("turn_end_word"));
        if split {
            // The results got a row of their own, which is the run's last one now.
            for facts in [&mut came, &mut leaves] {
                without(facts, &["final"]);
            }
        }
        for name in [
            "run",
            "completed_at",
            "created_at",
            "part_orders",
            "delivered_as",
            "rich_ui",
            "reply_method",
            "reply_model",
            "model_fallback",
            "runner_entry",
            "host_frames",
            "joined_sends",
            "notices",
        ] {
            // The parts are named anew when one was left out, and the notices go with the results
            // that get a row of their own.
            let anew = match name {
                "part_orders" => !whole,
                "notices" => !whole || split,
                _ => false,
            };
            if came[name].is_null() || anew {
                continue;
            }
            assert!(!leaves[name].is_null(), "{name} is gone: {came}");
            if name != "notices" {
                assert_eq!(leaves[name], came[name], "{name}");
            }
        }
    }
}

/// Moves the whole chat of `session` into a new session. From there it goes to another runner,
/// which has a turn with it and hands it back into a third. Every message is read as before after
/// each move, and once its row is sealed.
pub(super) async fn stay_the_same<B: SessionBackend>(
    session: &Session<B>,
    parts: &dyn Parts,
    media: &BTreeMap<String, Vec<u8>>,
    form: Option<SignatureForm>,
    model: &ModelHandle,
) {
    // The parts that the runs of the first session name are nowhere else.
    let nothing = MemoryParts::default();
    let before = said(session, parts).await;
    let newest = Served::of(session).newest;
    let out = neutral_messages(session, parts, 0, newest, &unread()).await;
    let out = to_package(&out.unwrap()).unwrap();
    let mut here = super::moved(&out, media, false, form, model).await;
    let after = said(&here.session, &nothing).await;
    same("after a move", &before, &after, moved);
    // A page can start at the results of a call, or at a message that went out with one.
    if before.len() < 30 {
        let alone = said_on_pages_of(Some(1), &here.session, &nothing).await;
        same("on a page of its own", &after, &alone, |_, _, _| {});
    }

    same_when_closed(&here.session, &after).await;

    let mut out_again = entries_of(&here.session).await;
    carried_on(&out, &out_again);
    let last = out_again.last().unwrap().source_entry;
    for (n, role) in [(1, "user"), (2, "assistant")] {
        let entry = json!({
            "source_entry": last + n, "source_mid": format!("elsewhere-{n}"), "role": role,
            "parts": [{"kind": "text", "id": "0", "text": "elsewhere"}], "at_ms": 5_000 + n,
        });
        out_again.push(serde_json::from_value(entry).unwrap());
    }
    let mut back = super::moved(&out_again, media, false, form, model).await;
    carried_on(&out_again, &entries_of(&back.session).await);
    let again = said(&back.session, &nothing).await;
    same("after coming back", &after, &again, |_, _, _| {});

    for (when, session, open) in [
        ("sealed after a move", &mut here.session, &after),
        ("sealed after coming back", &mut back.session, &again),
    ] {
        let cold = session.cold(u64::MAX, 1, &Carry::default()).await;
        assert!(matches!(cold, Ok(Cold::Applied { .. })), "{cold:?}");
        same(when, open, &said(session, &nothing).await, sealed);
    }
}

/// Messages of another runner with what only its rows have beside them.
fn from_another_runner(picture: &[u8]) -> Vec<Entry> {
    use cortexkit_role_llm_runner::attribution::host_frames::{
        CLAUDE_CODE_MID_TURN as FRAME, CLAUDE_CODE_MID_TURN_HEAD as HEAD,
        CLAUDE_CODE_MID_TURN_TAIL as TAIL,
    };
    let framed = format!("{HEAD}look at this{TAIL}");
    let entries = json!([
        {"role": "user", "parts": [{"kind": "text", "id": "0", "text": "One.\n\nTwo."}],
            "facts": {"written_at": 1, "created_at": 1, "sender": "example-app",
                "delivered_as": {"mode": "idle_start"},
                "client_message_id": "app-1", "joined_sends": [
                    {"part": 0, "start": 0, "end": 4, "sender": "example-app",
                        "client_message_id": "app-1"},
                    {"part": 0, "start": 6, "end": 10, "sender": "another-app",
                        "speaks_for": {"agent_id": "agent-2", "name": "Bo"}}]}},
        {"role": "user", "parts": [
                {"kind": "text", "id": "0", "text": framed},
                {"kind": "file", "id": "1", "media_ref": "picture", "mime": "image/png",
                    "bytes": picture.len(), "sha256": hex(picture), "width": 1, "height": 1,
                    "name": "photo.png"}],
            "facts": {"written_at": 2, "sender": "example-app", "file_names":
                    [{"part": 1, "name": "photo.png"}],
                "host_frames": [{"part": 0, "code": FRAME, "head_bytes": HEAD.len(),
                    "tail_bytes": TAIL.len()}]}},
        {"role": "assistant", "parts": [
                {"kind": "tool", "id": "0", "call_id": "t-1", "name": "search", "input": {"q": 1},
                    "status": "completed", "provider_executed": true, "output": "found",
                    "output_format": "text", "output_bytes": 5,
                    "delivered": [{"sender": "example-module", "text": "a reminder", "text_bytes": 10,
                        "send_id": "s-2"}]},
                {"kind": "tool", "id": "1", "call_id": "t-2", "name": "read", "input": {},
                    "status": "error"},
                {"kind": "text", "id": "2", "text": "I looked."}],
            "facts": {"written_at": 3, "completed_at": 4, "turn_end_word": "sent",
                "run": {"run_id": "their-run", "episode": "their-run", "final": true},
                "part_orders": [{"part": "0", "order": 0}, {"part": "1", "order": 1},
                    {"part": "2", "order": 2}],
                "host_parts": [{"part": "2", "host_code": "server_fallback"}],
                "notices": [{"part": 0, "call_key": "k-1", "call_carrier": "their-runner",
                    "send_id": "s-2", "sender": "example-module", "text": "a reminder",
                    "delivered_as": "turn_system"}],
                "tool_calls": [
                    {"tool_call_id": "t-1", "call_key": "k-1", "call_carrier": "their-runner"},
                    {"tool_call_id": "t-2", "indeterminate": true}],
                "tool_times": [
                    {"tool_call_id": "t-1", "name": "find", "started_at": 2, "finished_at": 3},
                    {"tool_call_id": "t-2", "started_at": 3}]}},
        {"role": "user", "parts": [{"kind": "text", "id": "0", "text": "One more thing."}],
            "facts": {"written_at": 5, "sender": "example-module", "delivered_as":
                {"mode": "tool_result", "call_key": "k-1", "call_carrier": "their-runner"}}},
        {"role": "assistant", "parts": [{"kind": "text", "id": "0", "text": "Stopped."}],
            "facts": {"written_at": 6, "turn_end_word": null,
                "runner_entry": {"code": "host_stored_no_reply"}}},
    ]);
    let numbered = entries.as_array().unwrap().iter().zip(1..);
    let numbered = numbered.map(|(entry, number)| {
        let mut entry = entry.clone();
        entry["source_entry"] = json!(number);
        entry["source_mid"] = json!(format!("source-{number}"));
        entry["at_ms"] = json!(number);
        serde_json::from_value(entry).unwrap()
    });
    numbered.collect()
}

/// The facts of the only message that `batch` places.
fn facts(batch: &mut [Record]) -> &mut EntryFacts {
    let mut found = batch.iter_mut().filter_map(|record| match record {
        Record::EntryFacts(facts) => Some(Arc::make_mut(facts)),
        _ => None,
    });
    found.next().expect("the batch places a message")
}

fn content(batch: &mut [Record]) -> &mut Message {
    let mut found = batch.iter_mut().filter_map(|record| match record {
        Record::Input(input) => Some(Arc::make_mut(&mut input.message)),
        Record::Assistant(reply) => Some(Arc::make_mut(&mut reply.message)),
        _ => None,
    });
    found.next().expect("the batch places a message")
}

/// Two runs of this module's own, with everything beside their messages that its runs record. The
/// first one's input shows `picture`.
fn own_runs(
    placed: u64,
    setup: broca_session_store::record::PartRef,
    picture: MediaRef,
) -> Vec<Vec<Record>> {
    let shape = Shape {
        tool_result_bytes: 40,
        assistant_text_bytes: 30,
        input_text_bytes: 20,
        ..Shape::production(0)
    };
    let mut runs = Runs::new(&shape, placed);
    let mut start = runs.start("own-1");
    let input = &mut start[1];
    content(input).content.push(ContentBlock::Media(picture));
    let its = facts(input);
    its.created_at_ms = Some(7);
    its.send_id = Some("send-1".into());
    its.client_message_id = Some("app-7".into());
    its.marks = Some(json!({"speaks_for": {"agent_id": "agent-1", "name": "Ada"}}).into());
    its.named_speaker = Some(true);

    // Thought about, made for rich display, with two calls: one took its time, one was stopped.
    let mut looks = runs.tool_step("own-1", 1, 2);
    content(&mut looks[0]).content.insert(
        0,
        ContentBlock::RedactedReasoning {
            data: r#"{"id":"rs_1","type":"reasoning","encrypted_content":"abc","summary":[{"type":"summary_text","text":"in short"}]}"#.into(),
            provider_format: Some(EncryptedReasoningFormat::OpenAiResponses),
        },
    );
    let its = facts(&mut looks[0]);
    its.reasoning_summaries = vec![ReasoningSummary {
        part: 0,
        text: "in short".into(),
    }];
    let stamp = RichUi {
        dialect: "1.0".into(),
        catalog_digest: "ab".repeat(32),
    };
    its.rich_ui = Some(stamp.into());
    let mut key = String::new();
    for record in &mut looks[2] {
        if let Record::TurnFacts(turn) = record {
            let turn: &mut TurnFacts = Arc::make_mut(turn);
            key.clone_from(&turn.calls[0].call_key);
            let end = |outcome: &str, bytes| {
                Some(Box::new(CallDisplayFact {
                    finished_at_ms: None,
                    outcome: Some(outcome.into()),
                    output_bytes: Some(bytes),
                }))
            };
            turn.calls[0].display_fact = end("ok", 20);
            turn.calls[1].display_fact = end("cancelled", 90);
            turn.calls[1].unanswered = Some(Unanswered::Cancelled);
        }
        if let Record::ToolReply(reply) = record {
            reply.result.is_error = reply.result.tool_call_id.0.ends_with("-1");
        }
    }
    // A note rode on the first result. The model gets it from one record, readers from another.
    let speaks_for = Some(json!({"agent_id": "agent-3"}));
    let sender = "example-module";
    let ride = Record::ResultAppend(ResultAppend {
        run_id: "own-1".into(),
        tool_call_id: ToolCallId("call-own-1-1-0".into()),
        text: "a reminder".into(),
        notice: Some(Notice {
            sender: sender.into(),
            template: None,
            answer_check: None,
        }),
        written_at_ms: None,
        send_id: Some("send-2".into()),
        ride: Some(RideEnvelope {
            call_key: key.clone(),
            sender: sender.into(),
            forms: vec!["tool_result".into()],
            form: RideForm::Append,
            speaks_for: speaks_for.clone(),
            named_speaker: None,
        }),
    });
    let ends = |record: &Record| matches!(record, Record::BatchEnd(_));
    let end = looks[2].iter().position(ends).unwrap();
    looks[2].insert(end, ride);
    facts(&mut looks[2]).notices = vec![RideNotice {
        part: 0,
        send_id: "send-2".into(),
        sender: sender.into(),
        call_key: key,
        text: "a reminder".into(),
        speaks_for,
        named_speaker: None,
    }];

    // A person's words into the running turn, and a notice that is a message of its own.
    let mut steer = runs.steered("own-1", "And this.", None);
    let its = facts(&mut steer);
    its.delivery_mode = Some("steer".into());
    its.client_message_id = Some("app-8".into());
    let mut notice = runs.steered("own-1", "The build is done.", None);
    let its = facts(&mut notice);
    its.delivery_mode = Some("steer".into());
    its.sender = Some("example-module".into());
    its.marks = Some(json!({"notice": true, "keep": true}).into());
    its.kept_notice = Some(true);
    let origin = Notice {
        sender: "example-module".into(),
        template: None,
        answer_check: None,
    };
    its.notice = Some(origin.into());

    let more = runs.tool_step("own-1", 2, 1);
    // The model asked for refused, and another one answered, to be spoken.
    let mut answer = runs.finish("own-1", 3);
    let other = ModelHandle::new(&synthetic::model().provider_module_id, "another-model");
    content(&mut answer[0]).origin = Some(other.clone());
    facts(&mut answer[0]).reply_method = Some("say".into());
    for record in &mut answer[0] {
        if let Record::StepEnd(end) = record {
            let route = json!({"route": {"model": other, "reason": "refusal"},
                "refusal_fallback": {"category": "test_category"}});
            end.fallback = Some(broca_protocol::json::Json::from_value(&route));
        }
    }

    // The second run was stopped in the middle of its reply.
    let mut second = runs.start("own-2");
    let mut stopped = runs.finish("own-2", 1);
    for record in stopped.iter_mut().flatten() {
        match record {
            Record::StepEnd(end) => end.finish_reason = None,
            Record::RunEnd(end) => {
                end.reason = RunFinishReason::Cancelled;
                end.interrupt_reason = Some("user".into());
            }
            _ => {}
        }
    }
    for batch in [&mut start[0], &mut second[0]] {
        let Record::RunStart(start) = &mut batch[0] else {
            panic!("a run starts with its start");
        };
        start.setup = vec![setup.clone()];
    }
    let steps = [
        start,
        looks,
        vec![steer],
        vec![notice],
        more,
        answer,
        second,
        stopped,
    ];
    steps.concat()
}

/// The chat came from another runner and had two turns here. Whatever a read can say of a message,
/// it says of one of these.
#[tokio::test]
async fn a_moved_chat_reads_as_it_did() {
    let picture = [b"\x89PNG\r\n\x1a\n".as_slice(), &[0; 40]].concat();
    let media = BTreeMap::from([(hex(&picture), picture.clone())]);
    let theirs = from_another_runner(&picture);
    let packed = Packed::of(&theirs, &media, header(false));
    let form = Some(SignatureForm::OpenAiResponses);
    let (mut actor, _) = taken_in(packed, form).await;
    // Nothing has run here yet, and the chat could go straight back. Their pages are the measure.
    let leaves = entries_of(&actor.session).await;
    carried_on(&theirs, &leaves);
    let stamps: Vec<_> = leaves
        .iter()
        .filter_map(|entry| json!(entry.facts).get("turn_end_word").cloned())
        .collect();
    assert_eq!(stamps, [json!("sent"), Value::Null]);
    let taken = said(&actor.session, &MemoryParts::default()).await;
    let first = &taken[&1]["read"];
    assert_eq!(first["delivered_as"], json!({"mode": "idle_start"}));
    let reply = &taken[&3]["read"];
    assert_eq!(reply["run"]["run_id"], "their-run");
    assert_eq!(reply["completed_at"], 4);
    // Read from the package: a word, a plan without one, and nothing recorded.
    let word = |ordinal: u64, place| taken[&ordinal][place].get("turn_end_word");
    let by_the_host = |said: &&Said| said["read"].get("runner_entry").is_some();
    let by_the_host = taken.values().find(by_the_host).unwrap();
    for place in ["read", "display"] {
        assert_eq!(word(3, place), Some(&json!("sent")));
        assert_eq!(by_the_host[place].get("turn_end_word"), Some(&Value::Null));
        assert_eq!(word(1, place), None);
    }
    assert_eq!(word(3, "plain"), None);
    assert_eq!(reply["part_orders"][2], json!({"part": "m2#2", "order": 2}));

    let mut parts = MemoryParts::default();
    let config = broca_provider::families::anthropic_apikey_frozen_config("claude-opus-5-5");
    let setup = parts.put(PartKind::RenderConfig, &json!(config)).unwrap();
    let shown = MediaRef {
        kind: MediaKind::Image,
        mime: "image/png".into(),
        byte_size: picture.len() as u64,
        sha256: hex(&picture),
        width: Some(1),
        height: Some(1),
    };
    let placed = Served::of(&actor.session).newest;
    for batch in own_runs(placed, setup, shown) {
        let shows = |record: &Record| match record {
            Record::Input(input) => input.message.content.len() > 1,
            _ => false,
        };
        let media = batch.iter().position(shows).map(|record| NewInputMedia {
            record,
            message: 0,
            block: 1,
            part: None,
            bytes: picture.clone(),
        });
        let media = media.into_iter().collect();
        actor
            .session
            .append_input_media(&batch, media, true)
            .await
            .unwrap();
    }

    // The chat has what this test is about, or it would compare nothing.
    let pages = said(&actor.session, &parts).await;
    let read: Vec<_> = pages.values().map(|said| &said["read"]).collect();
    for member in [
        "/run",
        "/completed_at",
        "/part_orders",
        "/model_fallback/category",
        "/rich_ui",
        "/reply_method",
        "/reply_model",
        "/reasoning_summaries",
        "/runner_entry",
        "/host_parts",
        "/host_frames",
        "/file_names",
        "/joined_sends/1/speaks_for",
        "/created_at",
        "/client_message_id",
        "/send_id",
        "/speaks_for/name",
        "/notice",
        "/keep",
        "/notices/0/speaks_for",
        "/notices/0/call_carrier",
        "/delivered_as/call_carrier",
        "/tool_calls/0/dispatched_to",
        "/tool_calls/1/indeterminate",
        "/tool_times/0/name",
        "/tool_times/0/provider_executed",
        "/tool_times/0/outcome",
        "/tool_times/1/output_bytes",
        "/tool_times/1/unanswered",
    ] {
        let says = |message: &&&Value| {
            let said = message.pointer(member);
            said.is_some_and(|said| *said != json!(false))
        };
        assert!(read.iter().any(|message| says(&message)), "{member}");
    }
    let carried = read.iter().filter(|message| message["role"] == "tool");
    let notices = carried.map(|message| message["notices"].as_array().map_or(0, Vec::len));
    assert_eq!(
        notices.collect::<Vec<_>>(),
        [1, 1, 0],
        "a notice is told once"
    );

    stay_the_same(&actor.session, &parts, &media, form, &synthetic::model()).await;
}
