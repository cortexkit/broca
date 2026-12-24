//! A reply whose runner showed thinking beside it. While the chat runs there, the thinking is no part
//! of the message, so a compaction provider never sees it. The closed row holds it as a block, and
//! `session.entries` has to serve the message as it was: a provider that finds another digest takes
//! the history for changed, and the whole prompt cache is written again.

use broca_core::compaction_v2::protocol::part::{self, Part, PartBody};
use broca_core::compaction_v2::protocol::read::{entry_digest, Entry, Role};
use broca_neutral::{NeutralMessage, Options, ResultPlace, Results, Signatures, Unstored};
use broca_protocol::content::Message;
use broca_session_store::head::EarlierPart;
use broca_session_store::record::{EntryFacts, Record};

use super::super::tag_map_tests::{note_a_tool, writer};
use super::sample::source::{Import, Medium, Row};
use super::*;
use crate::move_in::PartStores;

/// The first message after the two that every chat here begins with, and the number before it.
const FIRST: u64 = 3;
const TAG_BEFORE: u64 = 2;
const LAST: u64 = FIRST + 3;
const PICTURE: &[u8] = b"a picture of two lamps";

/// The runner showed `words` beside its reply.
const BESIDE: [&str; 3] = ["I can look.", "Which one is it?", "That was easy."];

fn text(id: &str, words: &str, tag: u64) -> Part {
    let text = words.into();
    Part::new(id, PartBody::Text { text }).with_tag(tag)
}

fn thought(id: &str, words: &str) -> Part {
    let body = PartBody::Reasoning {
        text: Some(words.into()),
        text_bytes: Some(words.len() as u64),
    };
    Part::new(id, body)
}

fn message(at: u64, role: Role, base: u64, parts: Vec<Part>) -> NeutralMessage {
    let ordinal = FIRST + at;
    let written = 1_000 + ordinal;
    NeutralMessage {
        entry: Entry::new(ordinal, format!("lamps/{ordinal}"), role, written, parts),
        left_out: Default::default(),
        tag_base: Some(base),
        facts: serde_json::Map::from_iter([("written_at".into(), json!(written))]),
        results: Vec::new(),
        results_inline: false,
        result_forms: Vec::new(),
        media: Vec::new(),
        signatures: Vec::new(),
        listed: true,
    }
}

/// A question with a picture, a reply that makes a call, the result, and the answer. With `beside`,
/// both replies have the thinking that was shown beside them.
fn messages(beside: bool) -> Vec<NeutralMessage> {
    let picture = part::FileMedia::inline("application/pdf", Some(PICTURE.len() as u64));
    let mut question = message(
        0,
        Role::User,
        TAG_BEFORE,
        vec![
            text("words", "Which lamp is on?", 3),
            Part::new("picture", PartBody::File(picture)),
        ],
    );
    question.media.push(broca_neutral::Medium {
        part: "picture".into(),
        attachment: None,
        mime: "application/pdf".into(),
        bytes: PICTURE.to_vec().into(),
    });
    let look = part::ToolPart::new("c1", "look", json!({}), part::ToolStatus::Completed);
    let look = look.with_output("the left one").with_output_bytes(12);
    let mut reply = message(
        1,
        Role::Assistant,
        3,
        vec![
            thought("beside-1", BESIDE[0]),
            text("words", "Let me look.", 4),
            thought("own", "This is in the message."),
            thought("beside-2", BESIDE[1]),
            Part::new("call", PartBody::Tool(look)).with_tag(5),
        ],
    );
    let call = json!([{"tool_call_id": "c1", "call_key": "lamps/look", "call_carrier": "other"}]);
    reply.facts.insert("tool_calls".into(), call.clone());
    reply.facts.insert("tool_times".into(), call);
    let mut result = message(2, Role::User, 5, Vec::new());
    result.results.push(ResultPlace {
        call: FIRST + 1,
        call_id: "c1".into(),
        index: 0,
    });
    let answer = vec![
        text("words", "The left one.", 6),
        thought("beside-3", BESIDE[2]),
    ];
    let answer = message(3, Role::Assistant, 5, answer);
    let mut messages = vec![question, reply, result, answer];
    for message in &mut messages {
        let parts = &mut message.entry.parts;
        if beside {
            let ids = parts.iter().map(|part| part.id.clone());
            message.left_out = ids.filter(|id| id.starts_with("beside")).collect();
        } else {
            parts.retain(|part| !part.id.starts_with("beside"));
        }
    }
    messages
}

fn import(name: &'static str, messages: Vec<NeutralMessage>, results: Results<'_>) -> Import {
    let options = Options {
        first: FIRST,
        tag_before: TAG_BEFORE,
        results,
        signatures: Signatures::Drop,
        unstored: Unstored::Refuse,
    };
    let converted = broca_neutral::convert(messages, options).unwrap();
    let rows = converted.rows.into_iter().map(|row| {
        let media = row.media.iter().map(|medium| Medium {
            block: medium.block,
            part: medium.part,
            bytes: medium.bytes.read().unwrap().to_vec(),
        });
        Row {
            media: media.collect(),
            message: Message::clone(&row.message),
            facts: EntryFacts::clone(&row.facts),
            turn: row.turn.as_deref().cloned(),
        }
    });
    Import {
        name,
        rows: rows.collect(),
    }
}

/// The chat in three sessions, each with two runs after it.
struct Chats {
    side: Side,
    /// Its messages came along and are in use, without the thinking.
    in_use: BindIdentity,
    /// They are closed, and the rows say which blocks aren't the messages' own.
    closed: BindIdentity,
    /// They are closed, and the rows don't say it, as a runner that doesn't know the mark writes them.
    unmarked: BindIdentity,
    /// The part of `closed`.
    part: EarlierPart,
}

impl Chats {
    async fn new() -> Self {
        let runs = ["in-use", "closed", "unmarked"];
        let steps = runs.iter().flat_map(|_| {
            [
                text_step("a1", "Done."),
                tool_step("a2"),
                text_step("a3", "It says $$tc(5)."),
            ]
        });
        let mut side = side(steps.collect(), false, true).await;
        let archives = side.dir.join("closed-history");
        let deployment = chat::deployment();
        let plain = chat::plain(1, 0, 2, 2);
        let start = chat::archive_locked(&archives, "start", (1, 0), plain, &deployment).await;

        let mut keys = Vec::new();
        let mut parts = Vec::new();
        for name in runs {
            let mut id = |row: u64, _: &str| format!("results/{row}");
            let mut before = vec![start.clone()];
            let mut own = None;
            match name {
                "in-use" => {
                    let rows = Results::OwnRow { id: &mut id };
                    own = Some(import(name, messages(false), rows));
                }
                name => {
                    let mut messages = messages(true);
                    if name == "unmarked" {
                        messages.iter_mut().for_each(|at| at.left_out.clear());
                    }
                    let rows = vec![import(name, messages, Results::Inline)];
                    let part = chat::archive(&archives, name, &start.part, rows).await;
                    parts.push(part.clone());
                    before.push(part);
                }
            }
            side.key = chat::continuing(&side, &before, name).await;
            if let Some(import) = own {
                let ids = import.rows.iter();
                let ids = ids.map(|row| (row.facts.mid.clone(), row.facts.ordinal));
                let (mut records, media) = import.records();
                if let Record::RunStart(start) = &mut records[0] {
                    start.principal = Some(serde_json::to_value(chat::owner()).unwrap());
                }
                let mut session = writer(&side).await;
                let receipt = import.receipt();
                let imported = session.append_import(&records, media, ids.collect(), &receipt);
                imported.await.unwrap();
                session.close().await.unwrap();
            }
            let sends = ["1", "q", "2"].map(|run| format!("{name}-{run}"));
            note_a_tool(&side, [&sends[0], &sends[1], &sends[2]]).await;
            keys.push(side.key.clone());
        }
        let [in_use, closed, unmarked] = keys.try_into().unwrap();
        Self {
            side,
            in_use,
            closed,
            unmarked,
            part: parts.swap_remove(0),
        }
    }

    /// What each operation answers about each message of the chat before its runs in `key`.
    async fn alone(&self, key: &BindIdentity) -> Alone {
        let mut alone = Alone::default();
        for ordinal in 1..=LAST {
            alone.ask(&self.side, key, ordinal).await;
        }
        alone
    }
}

fn entry(value: &Value) -> Entry {
    serde_json::from_value(value.clone()).unwrap()
}

/// The one difference that the contract allows is what the parts are called: a closed row names
/// them by the blocks' positions, and the blocks that aren't the message's have positions too.
#[test]
fn a_reply_has_the_same_entry_in_use_and_closed() {
    on_a_large_stack("a_reply_has_the_same_entry_in_use_and_closed", || async {
        let chats = Chats::new().await;
        let in_use = chats.alone(&chats.in_use).await.entries;
        let closed = chats.alone(&chats.closed).await.entries;
        let unmarked = chats.alone(&chats.unmarked).await.entries;
        assert_eq!(in_use.len() as u64, LAST);
        let names = |entries: &BTreeMap<u64, Value>, ordinal: u64| {
            let parts = entry(&entries[&ordinal]).parts;
            parts.into_iter().map(|part| part.id).collect::<Vec<_>>()
        };
        let reply = FIRST + 1;
        assert_eq!(names(&in_use, reply), ["0", "1", "2"]);
        assert_eq!(names(&closed, reply), ["1", "2", "4"]);
        assert_eq!(names(&unmarked, reply), ["0", "1", "2", "3", "4"]);
        for (ordinal, was) in &in_use {
            let (mut was, is) = (entry(was), entry(&closed[ordinal]));
            assert_eq!(was.parts.len(), is.parts.len(), "message {ordinal}");
            let renamed = *ordinal == reply;
            if was.parts.is_empty() {
                // The message that only answers a call is a tool's here and a person's in every
                // archive, whatever stands in the other messages.
                was.role = Role::User;
            } else {
                assert_eq!(was.digest == is.digest, !renamed, "message {ordinal}");
            }
            for (was, is) in was.parts.iter_mut().zip(&is.parts) {
                assert_eq!(was.digest, is.digest, "message {ordinal}");
                if renamed {
                    was.id.clone_from(&is.id);
                }
            }
            was.digest = entry_digest(was.role.clone(), was.notice.as_ref(), &was.parts);
            assert_eq!(was, is, "message {ordinal}");
        }
        // Without the mark both replies read as if somebody had changed them.
        for ordinal in [reply, LAST] {
            assert_ne!(
                closed[&ordinal]["digest"], unmarked[&ordinal]["digest"],
                "message {ordinal}"
            );
        }

        // The message at the border, as a chat that moves in after it tells its provider.
        let store = chats.side.registry.store_runtime().unwrap();
        let opened = PartStores::open(&*store, &chats.part).await.unwrap();
        let newest = opened.newest().await.unwrap();
        let last = entry(&in_use[&LAST]);
        assert_eq!(
            (newest.ordinal, newest.mid.as_str(), &newest.digest),
            (LAST, last.mid.as_str(), &last.digest)
        );
        assert!(opened.holds("lamps/4").await.unwrap());
        assert!(!opened.holds("nobody has this").await.unwrap());
    });
}

/// `session.entries` never has the thinking, however it is asked. Every other read is the same,
/// byte for byte, whether the row has the mark or not.
#[test]
fn only_entries_leave_the_thinking_out() {
    on_a_large_stack("only_entries_leave_the_thinking_out", || async {
        let chats = Chats::new().await;
        let (side, key, unmarked) = (&chats.side, &chats.closed, &chats.unmarked);
        let mids: Vec<String> = (FIRST..=LAST).map(|at| format!("lamps/{at}")).collect();
        for select in [
            json!({"by": "after", "after_ordinal": FIRST - 1}),
            json!({"by": "mids", "mids": mids}),
            json!({"by": "tags", "tags": [4, 5, 6]}),
        ] {
            let read = |key| entries(side, key, select.clone());
            let page = read(key).await.unwrap().to_string();
            let before = read(unmarked).await.unwrap().to_string();
            assert!(page.contains("This is in the message."), "{select}");
            for words in BESIDE {
                assert!(!page.contains(words), "{select}: {words}");
                assert!(before.contains(words), "{select}: {words}");
            }
        }

        let (now, before) = (chats.alone(key).await, chats.alone(unmarked).await);
        let whole = |kept: &BTreeMap<u64, Value>| json!(kept).to_string();
        assert_eq!(whole(&now.read), whole(&before.read));
        assert_eq!(whole(&now.raw), whole(&before.raw));
        let mut displays = (now.display, before.display);
        for display in [&mut displays.0, &mut displays.1] {
            for row in display.values_mut() {
                without(row, &["output_refs"]);
            }
        }
        assert_eq!(whole(&displays.0), whole(&displays.1));
        assert_eq!(now.map, before.map);
        for (kept, at, names) in [
            (&now.read, "/message/content", ["0", "3", "1"]),
            (&now.raw, "/message/content", ["0", "3", "1"]),
            (&displays.0, "/row/parts", ["m3#0", "m3#3", "m5#1"]),
        ] {
            for ((ordinal, words), name) in [FIRST + 1, FIRST + 1, LAST]
                .into_iter()
                .zip(BESIDE)
                .zip(names)
            {
                let parts = kept[&ordinal].pointer(at).unwrap().as_array().unwrap();
                let found = parts.iter().position(|part| part["text"] == words);
                let found = found.unwrap_or_else(|| panic!("{words} isn't in {parts:?}"));
                assert_eq!(parts[found]["type"], "reasoning");
                let named = parts[found]["part"].as_str();
                assert_eq!(named.map_or(found.to_string(), str::to_owned), name);
            }
        }
    });
}

/// What a question names by a part number, a call key, a picture or an output is in the same
/// place as without the mark.
#[test]
fn what_a_question_names_is_found_where_it_was() {
    on_a_large_stack("what_a_question_names_is_found_where_it_was", || async {
        let chats = Chats::new().await;
        let side = &chats.side;
        let mut answers = Vec::new();
        for key in [&chats.closed, &chats.unmarked] {
            let call = read_one(side, key, LAST + 4).await;
            let call = call["tool_times"][0]["call_key"]
                .as_str()
                .unwrap()
                .to_owned();
            let mut found = Vec::new();
            for (tag, citing) in [
                (3, &*call),
                (4, &call),
                (5, &call),
                (6, &call),
                (3, "lamps/look"),
            ] {
                let mut read = named::tag_read(side, key, tag, citing, true).await.unwrap();
                found.push((read["entry"]["ordinal"].clone(), read["part"].clone()));
                without(&mut read, &["incarnation"]);
                found.push((read, Value::Null));
            }
            let places = found.iter().step_by(2);
            let places: Vec<_> = places.map(|(at, part)| json!([at, part])).collect();
            assert_eq!(
                places,
                [
                    json!([3, 0]),
                    json!([4, 1]),
                    json!([4, 4]),
                    json!([6, 0]),
                    json!([3, 0])
                ]
            );
            let picture = named::picture(side, key, PICTURE).await.unwrap();
            assert_eq!(picture, PICTURE);
            let cited = named::cited(side, key, LAST + 6).await;
            assert_eq!(cited.len(), 1);
            assert_eq!(cited[0].1.as_deref(), Some("the left one"));
            answers.push(found);
        }
        assert_eq!(answers[0], answers[1]);
    });
}
