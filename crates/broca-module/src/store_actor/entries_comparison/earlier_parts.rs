//! Reads of a chat whose older messages lie in earlier parts of it (see `chat_parts`).

use std::collections::BTreeMap;
use std::future::Future;

use broca_wire::tag_map::TagMapParams;

use super::tag_map_tests::closed;
use super::*;
use crate::serve::{ServeError, ServeHandler, SessionReadRequest};
use crate::store_read::reply_model::tests::Served;

mod calls;
mod chat;
mod cuts;
mod formats;
mod head;
mod joined_sends;
mod left_out;
mod moved_in;
mod named;
mod opened;
mod recorded;
mod references;
mod reply_model;
#[allow(dead_code, unused_imports)]
#[path = "../../../../broca-session-store/examples/sealed-archive/sample/mod.rs"]
mod sample;
mod shown;
mod unreadable;
mod written_under;

use chat::{chat, read_one, Chat};

/// Runs `test` on a stack that holds the futures of a whole chat's runs in a test build.
pub(in crate::store_actor) fn on_a_large_stack<F: Future<Output = ()>>(
    name: &str,
    test: impl FnOnce() -> F + Send + 'static,
) {
    let thread = std::thread::Builder::new()
        .stack_size(32 << 20)
        .name(name.into());
    let run = move || {
        let mut runtime = tokio::runtime::Builder::new_current_thread();
        let runtime = runtime.enable_all().build().unwrap();
        runtime.block_on(Box::pin(test()));
    };
    if let Err(failure) = thread.spawn(run).unwrap().join() {
        std::panic::resume_unwind(failure);
    }
}

async fn history(side: &Side, key: &BindIdentity, request: Value) -> Value {
    let named = request.to_string();
    let request = serde_json::from_value(request).expect("a history request");
    crate::history::read(&side.registry, key, &request)
        .await
        .unwrap_or_else(|error| panic!("{named}: {error:?}"))
}

async fn entries(side: &Side, key: &BindIdentity, select: Value) -> Result<Value, Value> {
    let params = json!({"select": select, "detail": "full"});
    let params = serde_json::value::to_raw_value(&params).unwrap();
    let registry = &side.registry;
    let answer =
        registry.route_compaction_v2(key, Some("ck-mc".into()), "session.entries".into(), params);
    match answer.await {
        Ok(page) => Ok(serde_json::from_str(page.get()).unwrap()),
        Err(refusal) => Err(serde_json::to_value(refusal).unwrap()),
    }
}

/// The messages or entries of `page`, by number.
fn by_number(page: &Value, member: &str) -> Vec<(u64, Value)> {
    let items = page[member].as_array().unwrap().iter();
    items
        .map(|item| (item["ordinal"].as_u64().unwrap(), item.clone()))
        .collect()
}

/// What each operation answers about each message when it is asked for that message alone.
#[derive(Default)]
struct Alone {
    read: BTreeMap<u64, Value>,
    raw: BTreeMap<u64, Value>,
    display: BTreeMap<u64, Value>,
    entries: BTreeMap<u64, Value>,
    map: BTreeMap<u64, Vec<Value>>,
}

impl Alone {
    /// Asks session `key` about message `ordinal`.
    async fn ask(&mut self, side: &Side, key: &BindIdentity, ordinal: u64) {
        let mut request = SessionReadRequest::new(key.clone(), Some(ordinal), Some(1));
        request.include_display_facts = true;
        request.include_rich_ui = true;
        request.include_reply_method = true;
        request.include_sealed = true;
        let page = side.registry.read(request).await.unwrap();
        let page = serde_json::to_value(page).unwrap();
        self.read.extend(by_number(&page, "messages"));
        for (form, kept) in [("raw", &mut self.raw), ("display", &mut self.display)] {
            let request = json!({
                "form": form, "from_ordinal": ordinal, "limit": 1, "include_sealed": true,
            });
            let page = history(side, key, request).await;
            kept.extend(
                by_number(&page, "messages")
                    .into_iter()
                    .filter(|(at, _)| *at == ordinal),
            );
        }
        let select = json!({"by": "after", "after_ordinal": ordinal - 1, "limit": 1});
        let page = entries(side, key, select).await.unwrap();
        self.entries.extend(by_number(&page, "entries"));
        let params = TagMapParams {
            after_ordinal: Some(ordinal - 1),
            limit: Some(1),
        };
        let page = side.registry.tag_map(key, &params).await.unwrap().unwrap();
        let rows = page
            .rows
            .iter()
            .map(|row| serde_json::to_value(row).unwrap());
        self.map.insert(ordinal, rows.collect());
    }
}

/// The first place where `one` and `other` differ.
fn difference(one: &Value, other: &Value, at: &str) -> Option<String> {
    match (one, other) {
        (Value::Object(a), Value::Object(b)) => {
            let names: std::collections::BTreeSet<_> = a.keys().chain(b.keys()).collect();
            names.into_iter().find_map(|name| {
                let (a, b) = (a.get(name), b.get(name));
                let null = Value::Null;
                difference(
                    a.unwrap_or(&null),
                    b.unwrap_or(&null),
                    &format!("{at}.{name}"),
                )
            })
        }
        (Value::Array(a), Value::Array(b)) if a.len() == b.len() => a
            .iter()
            .zip(b)
            .enumerate()
            .find_map(|(n, (a, b))| difference(a, b, &format!("{at}[{n}]"))),
        _ => (one != other).then(|| format!("{at}: {one} is {other}")),
    }
}

fn same(what: &str, one: &BTreeMap<u64, Value>, other: &BTreeMap<u64, Value>) {
    let numbers = |map: &BTreeMap<u64, Value>| map.keys().copied().collect::<Vec<_>>();
    assert_eq!(numbers(one), numbers(other), "{what}");
    for (ordinal, answer) in one {
        if let Some(difference) = difference(answer, &other[ordinal], what) {
            panic!("message {ordinal}: {difference}");
        }
    }
}

/// What the archive's rules change in a message that moved there: it has another id, a call names
/// the runner that made it, a note that rode on a result keeps only its sender and text, an entry
/// doesn't say when its message was finished, and one that only answers calls is a person's. What a
/// reply cites isn't in the row at all, and how a call ended and how long its output is only in the
/// result itself. Which model wrote a reply is there if reads said it (`says_model`) when the chat
/// moved. The digests of entries are those of what is left.
fn as_moved(alone: &mut Alone, says_model: bool) {
    fn name(value: &mut Value) {
        match value {
            Value::Object(members) => {
                if let (Some(ordinal), true) = (
                    members.get("ordinal").and_then(Value::as_u64),
                    members.contains_key("mid"),
                ) {
                    members.insert("mid".into(), json!(chat::moved_mid(ordinal)));
                }
                chat::name_carrier(members);
                members.values_mut().for_each(name);
            }
            Value::Array(items) => items.iter_mut().for_each(name),
            _ => {}
        }
    }
    let answers = [
        &mut alone.read,
        &mut alone.raw,
        &mut alone.display,
        &mut alone.entries,
    ];
    answers
        .into_iter()
        .flat_map(|kept| kept.values_mut())
        .chain(alone.map.values_mut().flatten())
        .for_each(name);
    for row in alone.display.values_mut() {
        without(row, &["output_refs"]);
        if !says_model {
            without(row, &["model"]);
        }
        for part in row["row"]["parts"].as_array_mut().unwrap() {
            if part.get("call_key").is_some() {
                part["call_carrier"] = json!("broca");
            }
        }
    }
    let rows = [&mut alone.read, &mut alone.raw, &mut alone.display];
    for row in rows.into_iter().flat_map(|kept| kept.values_mut()) {
        without(row, &["outcome", "output_bytes"]);
    }
    if !says_model {
        for row in alone.read.values_mut().chain(alone.raw.values_mut()) {
            row["message"].as_object_mut().unwrap().remove("origin");
        }
    }
    for entry in alone.entries.values_mut() {
        entry.as_object_mut().unwrap().remove("completed_at");
        if entry["parts"] == json!([]) {
            entry["role"] = json!("user");
        }
        for part in entry["parts"].as_array_mut().unwrap() {
            let rides = part.get_mut("delivered").and_then(Value::as_array_mut);
            for ride in rides.into_iter().flatten() {
                *ride = json!({"sender": ride["sender"], "text": ride["text"]});
            }
        }
        without(entry, &["digest"]);
    }
}

/// The ids of what a reply cites are one session's, so they change when the chat gets another.
fn without_namespaces(alone: &mut Alone) {
    for row in alone.display.values_mut() {
        if let Some(id) = row["row"].pointer_mut("/output_refs/set_id") {
            let (_, message) = id.as_str().unwrap().split_once('/').unwrap();
            *id = json!(message);
        }
    }
}

/// Takes the members `names` off every object in `value`.
fn without(value: &mut Value, names: &[&str]) {
    match value {
        Value::Object(members) => {
            members.retain(|name, _| !names.contains(&name.as_str()));
            members.values_mut().for_each(|value| without(value, names));
        }
        Value::Array(items) => items.iter_mut().for_each(|value| without(value, names)),
        _ => {}
    }
}

/// Every operation answers for a message of an earlier part what it answers in the session that
/// the message never left.
#[test]
fn a_message_reads_as_in_a_chat_that_never_moved() {
    for says_model in [false, true] {
        reads_as_never_moved(says_model);
    }
}

/// `says_model` says whether reads say which model wrote a reply, while the chat moves and after.
fn reads_as_never_moved(says_model: bool) {
    on_a_large_stack(
        "a_message_reads_as_in_a_chat_that_never_moved",
        move || async move {
            let _served = Served::set(says_model);
            let chat = chat(vec![]).await;
            for part in [0, 1] {
                let (mut before, mut now) = (Alone::default(), Alone::default());
                for ordinal in chat.held(part) {
                    before.ask(&chat.side, &chat.old, ordinal).await;
                    now.ask(&chat.side, &chat.side.key, ordinal).await;
                }
                if part == 1 {
                    as_moved(&mut before, says_model);
                    let entries = now.entries.values_mut();
                    entries.for_each(|entry| without(entry, &["digest"]));
                }
                without_namespaces(&mut before);
                without_namespaces(&mut now);
                assert_eq!(before.read.len(), chat.held(part).count());
                let wrote = json!({"provider": "stub", "model": "m"});
                for (ordinal, row) in &now.read {
                    let is_reply = row["role"] == "assistant";
                    let expected = (says_model && is_reply).then_some(&wrote);
                    assert_eq!(row.get("reply_model"), expected, "message {ordinal}");
                    assert!(now.raw[ordinal].get("reply_model").is_none());
                    // The rows in part 0 are this module's own, and those always name the model.
                    let shown = (is_reply && (says_model || part == 0)).then(|| json!("stub/m"));
                    let row = &now.display[ordinal]["row"];
                    assert_eq!(row.get("model").cloned(), shown, "message {ordinal}");
                }
                same("session.read", &before.read, &now.read);
                same("session.history", &before.raw, &now.raw);
                same("session.history display", &before.display, &now.display);
                same("session.entries", &before.entries, &now.entries);
                assert_eq!(before.map, now.map);
            }
        },
    );
}

/// Pages of every size, in both directions, hold each message of the chat once and as it is read
/// alone, never cross a border, and say which rows they hold.
#[test]
fn pages_of_every_size_go_over_the_borders() {
    on_a_large_stack("pages_of_every_size_go_over_the_borders", || async {
        let chat = chat(vec![]).await;
        let newest = chat.first() + 5;
        let mut alone = Alone::default();
        for ordinal in 1..=newest {
            alone.ask(&chat.side, &chat.side.key, ordinal).await;
        }
        // The sample's stopped run was never listed.
        let unlisted = chat.parts[2].part.first + 7;
        assert_eq!(alone.read.len() as u64, newest - 1);
        assert!(!alone.read.contains_key(&unlisted));
        assert_eq!(alone.entries.len() as u64, newest);
        for limit in 1..=50 {
            pages(&chat, &alone, limit).await;
        }
    });
}

/// Refuses a page that holds messages of two places, or that says the wrong thing about them.
fn check_place(chat: &Chat, page: &Value, member: &str, shapes: bool) {
    let numbers: Vec<u64> = by_number(page, member)
        .into_iter()
        .map(|(at, _)| at)
        .collect();
    let place = |at: &u64| chat.borders().partition_point(|border| border < at);
    let (Some(first), Some(last)) = (numbers.first(), numbers.last()) else {
        return;
    };
    assert_eq!(place(first), place(last), "one page holds {numbers:?}");
    let closed = shapes && matches!(place(first), 1 | 2);
    let shape = page.get("row_shape").and_then(Value::as_str);
    assert_eq!(shape, closed.then_some("broca"), "the rows of {numbers:?}");
}

async fn pages(chat: &Chat, alone: &Alone, limit: u64) {
    let (side, key) = (&chat.side, &chat.side.key);
    let what = format!("pages of {limit}");

    let mut read = BTreeMap::new();
    let mut next = Some(1);
    while let Some(from) = next {
        let mut request = SessionReadRequest::new(key.clone(), Some(from), Some(limit));
        request.include_display_facts = true;
        request.include_rich_ui = true;
        request.include_reply_method = true;
        request.include_sealed = true;
        let page = side.registry.read(request).await.unwrap();
        next = page.next_from_ordinal;
        assert!(next.is_none_or(|next| next > from), "{what} stay at {from}");
        let page = serde_json::to_value(page).unwrap();
        check_place(chat, &page, "messages", true);
        for (ordinal, message) in by_number(&page, "messages") {
            assert!(read.insert(ordinal, message).is_none(), "{ordinal} twice");
        }
    }
    same(&format!("session.read, {what}"), &alone.read, &read);

    for (form, expected) in [("raw", &alone.raw), ("display", &alone.display)] {
        for (first, on) in [(json!({"from_ordinal": 1}), "newer"), (json!({}), "older")] {
            let mut read = BTreeMap::new();
            let mut request = first;
            loop {
                request["form"] = json!(form);
                request["limit"] = json!(limit);
                request["include_sealed"] = json!(true);
                let page = history(side, key, request).await;
                check_place(chat, &page, "messages", form == "raw");
                for (ordinal, message) in by_number(&page, "messages") {
                    assert!(read.insert(ordinal, message).is_none(), "{ordinal} twice");
                }
                match page.get(on) {
                    Some(cursor) => request = json!({"cursor": cursor}),
                    None => break,
                }
            }
            same(
                &format!("session.history {form} {on}, {what}"),
                expected,
                &read,
            );
        }
    }

    let mut read = BTreeMap::new();
    let mut after = Some(0);
    while let Some(from) = after {
        let select = json!({"by": "after", "after_ordinal": from, "limit": limit});
        let page = entries(side, key, select).await.unwrap();
        check_place(chat, &page, "entries", false);
        assert_eq!(page["head"]["newest"]["ordinal"], alone.entries.len());
        read.extend(by_number(&page, "entries"));
        after = page["next_after"].as_u64();
    }
    same(&format!("session.entries, {what}"), &alone.entries, &read);

    let mut read: Vec<Value> = Vec::new();
    let mut after = Some(0);
    while let Some(from) = after {
        let params = TagMapParams {
            after_ordinal: Some(from),
            limit: Some(limit),
        };
        let page = side.registry.tag_map(key, &params).await.unwrap().unwrap();
        assert!(page.numbered);
        read.extend(
            page.rows
                .iter()
                .map(|row| serde_json::to_value(row).unwrap()),
        );
        after = page.next_after_ordinal;
    }
    let expected: Vec<Value> = alone.map.values().flatten().cloned().collect();
    assert_eq!(read, expected, "session.tag_map, {what}");
}

/// A page of rows that another module wrote is served only to a reader that says it knows them,
/// and the refusal says where they end. Everybody else's pages are as before.
#[test]
fn closed_rows_have_to_be_asked_for() {
    on_a_large_stack("closed_rows_have_to_be_asked_for", || async {
        let chat = chat(vec![]).await;
        let last = &chat.parts[2].part.through;
        for ordinal in 1..=chat.first() {
            let request = SessionReadRequest::new(chat.side.key.clone(), Some(ordinal), Some(50));
            let page = chat.side.registry.read(request).await;
            let closed = chat.held(1).contains(&ordinal) || chat.held(2).contains(&ordinal);
            match page {
                Ok(page) => {
                    assert!(!closed, "message {ordinal}");
                    assert_eq!(page.row_shape, None);
                    assert_eq!(page.messages[0].ordinal, ordinal);
                }
                Err(ServeError::SealedHistoryNotRequested { through }) => {
                    assert!(closed, "message {ordinal}");
                    assert_eq!((through.ordinal, &through.mid), (last.ordinal, &last.mid));
                }
                Err(error) => panic!("message {ordinal}: {error:?}"),
            }
        }
        for form in ["raw", "display"] {
            let request = json!({"form": form, "before_ordinal": chat.first(), "limit": 3});
            let request = serde_json::from_value(request).unwrap();
            let page = crate::history::read(&chat.side.registry, &chat.side.key, &request).await;
            assert!(
                matches!(
                    page,
                    Err(crate::history::HistoryError::Serve(
                        ServeError::SealedHistoryNotRequested { .. }
                    ))
                ),
                "{page:?}"
            );
        }
    });
}

/// A chat whose newest messages all lie in a part shows them, not an empty page.
#[test]
fn a_session_without_messages_shows_the_last_part() {
    on_a_large_stack("a_session_without_messages_shows_the_last_part", || async {
        let mut chat = chat(vec![]).await;
        for parts in [1, 3] {
            let parts = chat.parts[..parts].to_vec();
            let last = parts.last().unwrap().part.through.ordinal;
            let key = chat::started(&mut chat, &parts, &format!("empty-{last}")).await;
            let mut request = SessionReadRequest::new(key.clone(), None, Some(3));
            request.include_sealed = true;
            let page = chat.side.registry.read(request).await.unwrap();
            let read: Vec<u64> = page
                .messages
                .iter()
                .map(|message| message.ordinal)
                .collect();
            assert_eq!(read, [last - 2, last - 1, last]);
            assert_eq!(page.next_from_ordinal, None);
            let page = history(
                &chat.side,
                &key,
                json!({"limit": 2, "include_sealed": true}),
            )
            .await;
            let read: Vec<u64> = by_number(&page, "messages").iter().map(|at| at.0).collect();
            assert_eq!(read, [last - 1, last]);
            assert!(page.get("newer").is_none());

            // A compaction provider reads the same messages, and the head names the last of them.
            let mut newest = None;
            for limit in [1, 4, 100] {
                let (mut read, mut after) = (BTreeMap::new(), Some(0));
                while let Some(from) = after {
                    let select = json!({"by": "after", "after_ordinal": from, "limit": limit});
                    let page = entries(&chat.side, &key, select).await.unwrap();
                    read.extend(by_number(&page, "entries"));
                    after = page["next_after"].as_u64();
                    newest = Some(page["head"]["newest"].clone());
                }
                let mut all = BTreeMap::new();
                let mut after = Some(0);
                while let Some(from) = after.filter(|from| *from < last) {
                    let select = json!({"by": "after", "after_ordinal": from});
                    let page = entries(&chat.side, &chat.side.key, select).await.unwrap();
                    all.extend(by_number(&page, "entries"));
                    after = page["next_after"].as_u64();
                }
                all.retain(|ordinal, _| *ordinal <= last);
                same("session.entries", &all, &read);
            }
            let newest = newest.unwrap();
            assert_eq!(newest["ordinal"], last);
            assert_eq!(newest["mid"], parts.last().unwrap().part.through.mid);
            for (select, found) in [
                (json!({"by": "after", "after_ordinal": last}), json!([])),
                (
                    json!({"by": "mids", "mids": ["nobody has this"]}),
                    json!([]),
                ),
            ] {
                let page = entries(&chat.side, &key, select).await.unwrap();
                assert_eq!(page["entries"], found);
                assert_eq!(page["head"]["newest"], newest);
                assert!(page.get("next_after").is_none(), "{page}");
            }
        }
        chat.side.key = chat.old.clone();
    });
}

/// A run that goes on after the border isn't over at the border.
#[test]
fn a_run_goes_on_over_a_border() {
    on_a_large_stack("a_run_goes_on_over_a_border", || async {
        let mut chat = chat(vec![]).await;
        // The second run's tool turn, and its answer.
        let last = chat.held(0).end() - 2;
        let own = chat::part_through(&chat.side, &chat.parts[0].part, last).await;
        let new = std::mem::replace(&mut chat.side.key, chat.old.clone());
        let rest = chat::moved_rows_of(&chat.side, last + 1, 1).await;
        let rest = chat::archive(&chat.archives(), "rest", &own, vec![rest]).await;
        let own = broca_session_store::head::EarlierPart {
            store: crate::chat_parts::OWN_STORE.into(),
            part: own,
        };
        let key = chat::continuing(&chat.side, &[own, rest], "mid-run").await;
        for ordinal in 1..=last {
            let before = read_one(&chat.side, &chat.old, ordinal).await;
            let now = read_one(&chat.side, &key, ordinal).await;
            assert_eq!(before, now, "message {ordinal}");
        }
        let run = |message: Value| message["run"].clone();
        let at_the_border = run(read_one(&chat.side, &key, last).await);
        assert_eq!(at_the_border["final"], false, "{at_the_border}");
        let after = run(read_one(&chat.side, &key, last + 1).await);
        assert_eq!(after["run_id"], at_the_border["run_id"]);
        chat.side.key = new;
    });
}

/// The messages in use that a chat brought along keep its own numbers, so a citation finds them.
/// Those of an import that starts a chat are another chat's.
#[test]
fn a_number_on_a_message_that_was_brought_along_is_found() {
    on_a_large_stack(
        "a_number_on_a_message_that_was_brought_along_is_found",
        || async {
            let steps = vec![
                text_step("c1", "Done."),
                tool_step("c2"),
                text_step("c3", "It says file contents."),
            ];
            let mut chat = chat(steps).await;
            let through = chat.parts[2].part.through.clone();
            chat.side.key = chat::continuing(&chat.side, &chat.parts, "brought").await;
            let first = through.ordinal + 1;
            let import = chat::plain(first, through.tag_checkpoint, 2, 2).remove(0);
            let ids = import.rows.iter();
            let ids = ids.map(|row| (row.facts.mid.clone(), row.facts.ordinal));
            let (mut records, media) = import.records();
            // The import is the owner's, as a move's is.
            let owner = chat::first_start(&chat).await.principal.clone();
            if let broca_session_store::record::Record::RunStart(start) = &mut records[0] {
                start.principal = owner;
            }
            let mut session = super::tag_map_tests::writer(&chat.side).await;
            let receipt = import.receipt();
            let imported = session.append_import(&records, media, ids.collect(), &receipt);
            imported.await.unwrap();
            session.close().await.unwrap();
            super::tag_map_tests::note_a_tool(&chat.side, ["b1", "bq", "b2"]).await;
            let (side, key) = (&chat.side, &chat.side.key);
            let call = read_one(side, key, first + 5).await;
            let call = call["tool_times"][0]["call_key"].as_str().unwrap();
            for at in 0..2 {
                let tag = through.tag_checkpoint + 1 + at;
                let answer = named::tag_read(side, key, tag, call, true).await.unwrap();
                assert_eq!(answer["entry"]["ordinal"], first + at);
                assert!(answer.get("row_shape").is_none());
            }
        },
    );
}

/// A closed session whose own messages are sealed too serves its pages without being loaded. Such
/// a page is one of its own messages: what lies before them is read from the parts all the same.
#[test]
fn a_parked_session_serves_its_parts() {
    on_a_large_stack("a_parked_session_serves_its_parts", || async {
        let chat = chat(vec![text_step("b4", "Fourth.")]).await;
        let (side, key) = (&chat.side, &chat.side.key);
        super::tag_map_tests::seal_before(side, "s2", "read a").await;
        super::tag_map_tests::later_run(side, "s3", "go on").await;
        closed(side).await;
        let store = chat.store();
        let counts = || store.parked_pages().memory();
        let hits = counts().hits;
        let own = read_one(side, key, chat.first()).await;
        assert_eq!(own["message"]["content"][0]["text"], "first");
        assert_eq!(counts().hits, hits + 1, "{:?}", counts().misses);
        for (part, closed_rows) in [(0, false), (1, true), (2, true)] {
            for ordinal in [*chat.held(part).start(), *chat.held(part).end()] {
                let mut request = SessionReadRequest::new(key.clone(), Some(ordinal), Some(1));
                request.include_sealed = true;
                let page = side.registry.read(request).await.unwrap();
                assert_eq!(page.messages[0].ordinal, ordinal);
                assert_eq!(page.row_shape.is_some(), closed_rows, "{ordinal}");
            }
        }
        assert_eq!(counts().hits, hits + 1);
    });
}

/// A session that was left answers nobody any more, and its messages are read through the session
/// that goes on.
#[test]
fn a_left_session_is_read_through_the_one_that_goes_on() {
    use broca_records::move_fence::left::{write_left, Left, LeftSession};
    on_a_large_stack(
        "a_left_session_is_read_through_the_one_that_goes_on",
        || async {
            let chat = chat(vec![]).await;
            let (side, key) = (&chat.side, &chat.side.key);
            let last = *chat.held(0).end();
            let before = read_one(side, &chat.old, last).await;
            let triple = chat::triple(&chat.old);
            let left = LeftSession {
                project_root: triple.project_root,
                harness: triple.harness,
                session: triple.session,
            };
            let incarnation = chat.parts[0].part.incarnation.clone();
            let mark = Left::new(left, "move-one", "leave-one", 1, incarnation, true);
            write_left(&side.dir, &broca_core::session_addr(&chat.old), &mark).unwrap();

            let itself = SessionReadRequest::new(chat.old.clone(), Some(last), Some(1));
            let refused = side.registry.read(itself).await.unwrap_err();
            assert!(matches!(refused, ServeError::SessionLeft), "{refused:?}");
            assert_eq!(read_one(side, key, last).await, before);
            let picture = named::picture(side, key, chat::PHOTO).await;
            assert_eq!(picture.unwrap(), chat::PHOTO);
        },
    );
}
