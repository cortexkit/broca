//! A chat's way from one runner to the other and back, and what each of them serves of it.

use super::*;
use broca_core::compaction_v2::protocol::move_list::{self, MoveList};
use cortexkit_role_llm_runner::sealed::{check_successor, SealedPart};

/// A picture of one pixel. `shade` makes each one another file.
fn picture(shade: u8) -> Vec<u8> {
    fn chunk(kind: &[u8; 4], data: &[u8]) -> Vec<u8> {
        let mut crc = flate2::Crc::new();
        crc.update(kind);
        crc.update(data);
        let mut chunk = (data.len() as u32).to_be_bytes().to_vec();
        chunk.extend_from_slice(kind);
        chunk.extend_from_slice(data);
        chunk.extend_from_slice(&crc.sum().to_be_bytes());
        chunk
    }
    use std::io::Write as _;
    let mut pixel = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
    pixel.write_all(&[0, shade]).unwrap();
    let mut png = b"\x89PNG\r\n\x1a\n".to_vec();
    png.extend(chunk(b"IHDR", &[0, 0, 0, 1, 0, 0, 0, 1, 8, 0, 0, 0, 0]));
    png.extend(chunk(b"IDAT", &pixel.finish().unwrap()));
    png.extend(chunk(b"IEND", &[]));
    png
}

/// What a runner serves of a whole chat.
pub(super) struct Served {
    /// `session.read`.
    messages: Vec<Value>,
    /// `session.history`, as display rows.
    rows: Vec<Value>,
    /// `session.entries`, or none while the session doesn't have a plan yet: only the provider that
    /// the applied plan names may ask, and in Model Runner a moved chat gets its plan with its first
    /// message.
    entries: Vec<Value>,
}

impl Both {
    pub(super) async fn served(&self, chat: &Chat) -> Served {
        let mut served = self.pages_of(chat).await;
        served.entries = self.entries(chat).await;
        served
    }

    /// The pages of `chat`, without its entries. Both name the model that wrote each reply,
    /// whichever runner it was written in. [`known_faults`] has the one exception.
    async fn pages_of(&self, chat: &Chat) -> Served {
        let served = Served {
            messages: self.messages(chat).await,
            rows: self.rows(chat).await,
            entries: Vec::new(),
        };
        let replies = served.messages.iter().zip(&served.rows);
        for (message, row) in replies.filter(|(message, _)| message["role"] == "assistant") {
            let shown = &row["row"]["model"];
            assert!(shown.is_string(), "{}: {row}", chat.session);
            let model = &message["reply_model"];
            if model.is_null() && chat.runner == OPENCODE && message["row_shape"] == "broca" {
                continue;
            }
            let name = |member: &str| model[member].as_str().unwrap_or("nobody");
            let named = format!("{}/{}", name("provider"), name("model"));
            assert_eq!(*shown, named, "{}: {message}", chat.session);
        }
        served
    }

    /// [`Both::served`] before the session `chat` got its first message.
    async fn served_at_first(&self, chat: &Chat) -> Served {
        if chat.runner != MODEL_RUNNER {
            return self.served(chat).await;
        }
        self.pages_of(chat).await
    }

    /// The id of the chat's newest message.
    async fn newest(&self, chat: &Chat) -> String {
        let entries = self.entries(chat).await;
        entries.last().unwrap()["mid"].as_str().unwrap().to_owned()
    }
}

/// `before` and `after` in one list, where they differ.
fn differences(at: &str, before: &Value, after: &Value, found: &mut Vec<String>) {
    match (before, after) {
        (Value::Object(old), Value::Object(new)) => {
            let names: std::collections::BTreeSet<_> = old.keys().chain(new.keys()).collect();
            for name in names {
                let (old, new) = (&before[name], &after[name]);
                differences(&format!("{at}.{name}"), old, new, found);
            }
        }
        (Value::Array(old), Value::Array(new)) if old.len() == new.len() => {
            for (n, (old, new)) in old.iter().zip(new).enumerate() {
                differences(&format!("{at}[{n}]"), old, new, found);
            }
        }
        _ if before == after => {}
        _ => found.push(format!("{at}: {before} became {after}")),
    }
}

/// How a call ended is only told by a runner that declares `call_outcomes`, and the other runner
/// doesn't.
const OF_CALL_OUTCOMES: [&str; 2] = ["outcome", "output_bytes"];

/// Leaves out of a message what the contract lets change when the message is closed, or lets a
/// runner say or not.
fn lasting(mut message: Value, runner: Runner) -> Value {
    let number = message["ordinal"].as_u64().unwrap();
    let members = message.as_object_mut().unwrap();
    // The stored form with its digests, the clock of the harness, and the list of the part names.
    for name in [
        "message",
        "digest",
        "part_digests",
        "time",
        "row_shape",
        "part_keys",
    ] {
        members.remove(name);
    }
    if members.get("tool_calls") == Some(&json!([])) {
        members.remove("tool_calls");
    }
    let times = message.get_mut("tool_times").and_then(Value::as_array_mut);
    for time in times.into_iter().flatten() {
        for name in OF_CALL_OUTCOMES {
            time.as_object_mut().unwrap().remove(name);
        }
    }
    name_carriers(&mut message, runner);
    name_parts_by_position(&mut message, number);
    message
}

/// Leaves out of a display row what a runner may say or not, and what is known only where a reply
/// was written: what it cites.
fn lasting_row(mut row: Value, runner: Runner) -> Value {
    let number = row["ordinal"].as_u64().unwrap();
    row.as_object_mut().unwrap().remove("part_keys");
    let shown = row["row"].as_object_mut().unwrap();
    shown.remove("output_refs");
    for part in shown["parts"].as_array_mut().unwrap() {
        // A result is a part of its own, or belongs to the part of its call.
        if part["type"] == "tool_result" {
            part.as_object_mut().unwrap().remove("part");
        }
        for name in OF_CALL_OUTCOMES {
            part.as_object_mut().unwrap().remove(name);
        }
        if let Some(media) = part.get_mut("media").and_then(Value::as_object_mut) {
            for name in ["part", "width", "height"] {
                media.remove(name);
            }
        }
    }
    name_carriers(&mut row, runner);
    name_parts_by_position(&mut row, number);
    row
}

/// Two compaction entries of one message without what depends on the runner that serves it: how
/// its tokens are counted. A closed message's parts are named by their positions, and its files are
/// there by reference. The digests that cover a name or a file change with them, and no other.
fn lasting_entries(mut before: Value, mut after: Value) -> (Value, Value) {
    let names = |entry: &Value| {
        let parts = entry["parts"].as_array().unwrap().iter();
        parts.map(|part| part["id"].clone()).collect::<Vec<_>>()
    };
    let renamed = names(&before) != names(&after);
    for entry in [&mut before, &mut after] {
        for (position, part) in entry["parts"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .enumerate()
        {
            let is_file = part["kind"] == "file";
            let part = part.as_object_mut().unwrap();
            part.remove("tokens");
            part.insert("id".into(), json!(position.to_string()));
            if is_file {
                part.remove("transport");
                part.remove("digest");
            }
        }
        let entry = entry.as_object_mut().unwrap();
        entry.remove("reasoning_tokens");
        if renamed {
            entry.remove("digest");
        }
    }
    (before, after)
}

/// Names the carrier of each call. Only a runner that isn't the carrier has to.
fn name_carriers(value: &mut Value, runner: Runner) {
    match value {
        Value::Array(items) => items
            .iter_mut()
            .for_each(|item| name_carriers(item, runner)),
        Value::Object(members) => {
            if members.contains_key("call_key") && !members.contains_key("call_carrier") {
                members.insert("call_carrier".into(), json!(runner.module));
            }
            members
                .values_mut()
                .for_each(|member| name_carriers(member, runner));
        }
        _ => {}
    }
}

/// Names the parts of the message `number` by their positions, as `session.entries` does, where
/// the other reads put the message's number before it.
fn name_parts_by_position(value: &mut Value, number: u64) {
    match value {
        Value::Array(items) => {
            let each = items.iter_mut();
            each.for_each(|item| name_parts_by_position(item, number));
        }
        Value::Object(members) => {
            let prefix = format!("m{}#", number - 1);
            for (name, member) in members {
                let named = member
                    .as_str()
                    .and_then(|named| named.strip_prefix(&prefix));
                match named.map(str::to_owned) {
                    Some(position) if name == "part" => *member = json!(position),
                    _ => name_parts_by_position(member, number),
                }
            }
        }
        _ => {}
    }
}

/// Whether another runner than `is` wrote the closed message `number` into one of `parts`.
fn is_foreign(parts: &Value, number: u64, is: Runner) -> bool {
    let mut parts = parts.as_array().unwrap().iter();
    let part = parts.find(|part| number <= part["through"]["ordinal"].as_u64().unwrap());
    part.is_some_and(|part| part["store"] != is.module)
}

/// Every closed message of `parts`, as served by the runner that had it and by the one that has it
/// now: where the two differ.
fn closed_differences(
    before: &Served,
    was: Runner,
    after: &Served,
    is: Runner,
    parts: &Value,
) -> Vec<String> {
    let border = last_closed(parts);
    let mut found = Vec::new();
    let through = |list: &[Value]| {
        let closed = list
            .iter()
            .filter(|one| one["ordinal"].as_u64().unwrap() <= border);
        closed.cloned().collect::<Vec<_>>()
    };
    let each = |list: &[Value], keep: &dyn Fn(Value) -> Value| {
        json!(through(list).into_iter().map(keep).collect::<Vec<_>>())
    };
    let mut old = each(&before.messages, &|one| lasting(one, was));
    let new = each(&after.messages, &|one| lasting(one, is));
    // The order of the parts serves to join a live reply with the stored one. The contract lets a
    // runner leave it out of a closed message that another one wrote, because it can't know it.
    let pairs = old.as_array_mut().unwrap().iter_mut();
    for (old, new) in pairs.zip(new.as_array().unwrap()) {
        let number = old["ordinal"].as_u64().unwrap();
        if new["part_orders"].is_null() && is_foreign(parts, number, is) {
            old.as_object_mut().unwrap().remove("part_orders");
        }
    }
    differences("read", &old, &new, &mut found);
    let old = each(&before.rows, &|one| lasting_row(one, was));
    let new = each(&after.rows, &|one| lasting_row(one, is));
    differences("display", &old, &new, &mut found);
    if !after.entries.is_empty() {
        let pairs = through(&before.entries).into_iter();
        let pairs = pairs.zip(through(&after.entries));
        let pairs = pairs.map(|(mut old, mut new)| {
            let number = old["ordinal"].as_u64().unwrap();
            if is_foreign(parts, number, is) && only_answers_calls(before, number) {
                // Once closed, such an entry has the role that the shared library gives it. Its
                // digest changes with the role this one time.
                old["role"] = json!("user");
                for entry in [&mut old, &mut new] {
                    entry.as_object_mut().unwrap().remove("digest");
                }
            }
            lasting_entries(old, new)
        });
        let (old, new): (Vec<_>, Vec<_>) = pairs.unzip();
        differences("entries", &json!(old), &json!(new), &mut found);
    }
    found
}

/// Whether message `number` holds only results of tools, so that its entry has no parts.
fn only_answers_calls(served: &Served, number: u64) -> bool {
    let mut messages = served.messages.iter();
    let message = messages.find(|message| message["ordinal"] == number);
    message.unwrap()["role"] == "tool"
}

/// What Third-Party Harnesses doesn't say yet of the messages that a run of this module wrote and
/// this module sealed, as [`closed_differences`] says it. `before` is what this module served of
/// the chat that then went back there with `parts`, and the messages up to `came_along` had come
/// from there while they were in use.
///
/// - Its `session.read` doesn't say which model wrote a reply.
/// - An entry that only answers calls still has the role it had while it was open.
fn known_faults(before: &Served, parts: &Value, came_along: u64) -> Vec<String> {
    let mut known = Vec::new();
    for message in &before.messages {
        let number = message["ordinal"].as_u64().unwrap();
        if !(came_along + 1..=last_closed(parts)).contains(&number) {
            continue;
        }
        let (at, model) = (number - 1, &message["reply_model"]);
        if !model.is_null() {
            known.push(format!("read[{at}].reply_model: {model} became null"));
        }
        if only_answers_calls(before, number) {
            known.push(format!("entries[{at}].role: \"user\" became \"assistant\""));
        }
    }
    known
}

/// The number of the last closed message, or 0 when nothing is closed.
fn last_closed(parts: &Value) -> u64 {
    let last = parts.as_array().unwrap().last();
    last.map_or(0, |part| part["through"]["ordinal"].as_u64().unwrap())
}

/// Which closed messages a read gives the order of their parts for. Within one session, a closed
/// message always has it or never.
fn ordered(served: &Served, parts: &Value) -> Vec<(u64, bool)> {
    let rows = served.messages.iter();
    let rows = rows.map(|row| {
        (
            row["ordinal"].as_u64().unwrap(),
            !row["part_orders"].is_null(),
        )
    });
    rows.filter(|(number, _)| *number <= last_closed(parts))
        .collect()
}

/// The role and the digest of each closed message. A compaction provider compares the digest of the
/// message that its view cuts through, and would take another one for changed history. So within one
/// session a closed message has the same ones whenever it's read.
fn closed_digests(served: &Served, parts: &Value) -> Vec<Value> {
    let closed = served.entries.iter();
    let closed = closed.filter(|entry| entry["ordinal"].as_u64().unwrap() <= last_closed(parts));
    closed
        .map(|entry| json!([entry["ordinal"], entry["role"], entry["digest"]]))
        .collect()
}

/// Everything that was said in the chat, in order, whichever messages hold it: each text, file,
/// call and result with its role, its time and the model that wrote it. The carrier of a call is
/// left out, because only a runner that isn't it has to name it. So are the measures of a picture
/// and the outcome of a call, which not every runner tells.
pub(super) fn said(served: &Served) -> Vec<Value> {
    let mut said = Vec::new();
    for row in &served.rows {
        let shown = &row["row"];
        for part in shown["parts"].as_array().unwrap() {
            let mut part = part.clone();
            for name in ["part", "call_carrier", "outcome", "output_bytes"] {
                part.as_object_mut().unwrap().remove(name);
            }
            if let Some(media) = part.get_mut("media").and_then(Value::as_object_mut) {
                for name in ["part", "width", "height"] {
                    media.remove(name);
                }
            }
            let result = part["type"] == "tool_result";
            said.push(match result {
                true => part,
                false => json!({"role": shown["role"], "at": row["written_at"],
                    "model": shown["model"], "part": part}),
            });
        }
    }
    said
}

fn assert_said_alike(before: &Served, after: &Served) {
    let mut found = Vec::new();
    let (old, new) = (json!(said(before)), json!(said(after)));
    differences("said", &old, &new, &mut found);
    assert!(
        found.is_empty(),
        "the chat reads otherwise:\n{}",
        found.join("\n")
    );
}

/// A move of a chat that has got as far as the new session.
pub(super) struct Moved {
    pub(super) id: String,
    pub(super) frozen: Value,
    pub(super) taken: Value,
}

impl Moved {
    pub(super) fn parts(&self) -> &Value {
        &self.frozen["sealed"]["parts"]
    }

    /// The number of the last closed message, or 0 when nothing is closed.
    fn border(&self) -> u64 {
        last_closed(self.parts())
    }
}

impl Both {
    pub(super) async fn freeze(&self, chat: &Chat, id: &str, to: Runner) -> Value {
        let freeze = json!({"move_id": id, "request_key": format!("{id}/freeze"),
            "sealed": {"to": {"harness": to.named, "model": to.model()}}});
        broca_test_support::wait_until("the chat to be frozen and idle", || async {
            let frozen = self
                .answer(chat, ops::HARNESS_MOVE_FREEZE, freeze.clone())
                .await;
            match frozen["idle"].as_bool() {
                Some(true) => Ok(frozen),
                _ => Err(frozen.to_string()),
            }
        })
        .await
    }

    pub(super) async fn export(
        &self,
        chat: &Chat,
        id: &str,
        frozen: &Value,
        reader: Runner,
    ) -> Value {
        let export = json!({"move_id": id, "through_mid": frozen["through"]["mid"],
            "reader": reader.module, "request_key": format!("{id}/export"), "sealed": true});
        self.answer(chat, ops::HARNESS_MOVE_EXPORT, export).await
    }

    pub(super) fn import_request(
        from: &Chat,
        to: &Chat,
        id: &str,
        frozen: &Value,
        package: &Value,
    ) -> Value {
        json!({
            "package": {"runner_module": from.runner.module, "package_id": package["package_id"],
                "bytes": package["bytes"], "sha256": package["sha256"]},
            "move_id": id, "to": to.runner.named, "model": to.runner.model(),
            "session_name": to.session, "request_key": format!("{id}/import"),
            "sealed": {"parts": frozen["sealed"]["parts"]},
        })
    }

    /// Freezes the chat, whose list of parts was `kept`, and brings it into the session `to`.
    pub(super) async fn bring(&self, from: &Chat, to: &Chat, id: &str, kept: &Value) -> Moved {
        let frozen = self.freeze(from, id, to.runner).await;
        let parts = |list: &Value| -> Vec<SealedPart> {
            serde_json::from_value(list.clone()).unwrap_or_else(|error| panic!("{error}: {list}"))
        };
        check_successor(&parts(kept), &parts(&frozen["sealed"]["parts"]))
            .unwrap_or_else(|error| panic!("{error}: {kept} became {frozen}"));
        let exported = self.export(from, id, &frozen, to.runner).await;
        let import = Self::import_request(from, to, id, &frozen, &exported);
        let taken = self.answer(to, ops::HARNESS_MOVE_IMPORT, import).await;
        Moved {
            id: id.into(),
            frozen,
            taken,
        }
    }

    /// The list of the move, read by the compaction provider and checked by its contract.
    async fn move_list(&self, to: &Chat, moved: &Moved) -> MoveList {
        let mut bytes = Vec::new();
        loop {
            let read = json!({"list_id": moved.taken["list"]["id"], "offset": bytes.len(),
                "limit": 1 << 20});
            let page = self.provider_ask(to, "harness_move.list_page", read).await;
            let data = page["data_base64"].as_str().unwrap();
            bytes.extend(STANDARD.decode(data).unwrap());
            if page["next_offset"].is_null() {
                break;
            }
        }
        assert_eq!(moved.taken["list"]["bytes"], bytes.len());
        assert_eq!(moved.taken["list"]["sha256"], sha256(&bytes));
        let list = String::from_utf8(bytes).unwrap();
        self.record("provider", to, "the move list", &Value::Null, &json!(list));
        let list: MoveList =
            serde_json::from_str(&list).unwrap_or_else(|error| panic!("{error}: {list}"));
        move_list::check(&list).unwrap_or_else(|error| panic!("{error:?}: {list:?}"));
        list
    }

    /// Starts the session that the move made, with the view that the chat had, and ends the old one.
    pub(super) async fn start_moved(&self, from: &Chat, to: &Chat, moved: &Moved) {
        let list = self.move_list(to, moved).await;
        let list = serde_json::to_value(&list).unwrap();
        let edits = match cut_in_new_session(&list) {
            Some(mid) => summary_through(1, &mid),
            None => Vec::new(),
        };
        let mut install = json!({"view": View::seal(1, edits)});
        if !list["tag_floor"].is_null() {
            install["tag_checkpoint"] = list["tag_floor"].clone();
        }
        self.answer(to, "session.install_view", install).await;
        self.begin(to).await;
        let leave = json!({"move_id": moved.id, "request_key": format!("{}/leave", moved.id)});
        let left = self.answer(from, ops::SEALED_HISTORY_LEAVE, leave).await;
        assert_eq!(left, json!({}));
    }

    /// The whole move, after which the chat goes on in `to`.
    pub(super) async fn switch(&self, from: &Chat, to: &Chat, id: &str, kept: &Value) -> Moved {
        let moved = self.bring(from, to, id, kept).await;
        self.start_moved(from, to, &moved).await;
        moved
    }

    /// The first turns of a chat: a question, a picture, something looked up, both again, and one
    /// more question. With `cut`, a view hides the first three turns from then on. Answers the id
    /// of their last message.
    pub(super) async fn first_turns(&self, chat: &Chat, cut: bool) -> String {
        self.begin(chat).await;
        self.turn(chat, "Tell me about apples", vec![]).await;
        let pears = self.upload(chat, "image/png", &picture(10)).await;
        self.turn(chat, "This is a picture of pears", vec![pears])
            .await;
        self.turn(chat, "Look up plums", vec![]).await;
        let closed = self.newest(chat).await;
        let cherries = self.upload(chat, "image/png", &picture(20)).await;
        self.turn(chat, "Look up cherries", vec![cherries]).await;
        if cut {
            self.cut(chat, 1, &closed).await;
        }
        self.turn(chat, "Tell me about dates", vec![]).await;
        closed
    }
}

/// The message of the new session that the old view's cut ends at.
fn cut_in_new_session(list: &Value) -> Option<String> {
    let edits = list["view"]["edits"].as_array()?;
    let cut = edits.iter().find(|edit| edit["op"] == "cut")?;
    if cut["through"] == list["sealed_through"]["mid"] {
        return cut["through"].as_str().map(str::to_owned);
    }
    let mut rows = list["messages"].as_array().unwrap().iter();
    let takes = |row: &&Value| {
        let source = row["source"].as_array();
        source.is_some_and(|source| source.iter().any(|one| one["mid"] == cut["through"]))
    };
    let last = rows.rfind(takes).unwrap();
    last["entry"]["mid"].as_str().map(str::to_owned)
}

/// The numbers of the messages run from 1 on without a gap, and no id is there twice.
pub(super) fn assert_whole(served: &Served) {
    for (what, list) in [
        ("read", &served.messages),
        ("display", &served.rows),
        ("entries", &served.entries),
    ] {
        if what == "entries" && list.is_empty() {
            continue;
        }
        let mids: std::collections::BTreeSet<_> = list
            .iter()
            .map(|one| one["mid"].as_str().unwrap())
            .collect();
        assert_eq!(mids.len(), list.len(), "{what}: an id is there twice");
        let numbers: Vec<_> = list.iter().map(|one| one["ordinal"].as_u64()).collect();
        let counted: Vec<_> = (1..=list.len() as u64).map(Some).collect();
        assert_eq!(numbers, counted, "{what}");
    }
}

/// The numbered texts that one of the model's requests shows, in order: each `§N§` with the words
/// after it.
fn numbered(request: &Value) -> Vec<(u64, String)> {
    let mut texts: Vec<String> = Vec::new();
    for message in request["messages"].as_array().unwrap() {
        match &message["content"] {
            Value::Array(blocks) => {
                texts.extend(blocks.iter().map(|block| texts_of(&json!([block]))));
            }
            content => texts.push(texts_of(content)),
        }
    }
    let read = |text: String| {
        let (number, words) = text.strip_prefix('§')?.split_once('§')?;
        Some((number.parse().ok()?, words.trim().to_owned()))
    };
    texts.into_iter().filter_map(read).collect()
}

/// How many pictures a request shows, in either provider's form.
fn pictures(request: &Value) -> usize {
    let messages = request["messages"].as_array().unwrap().iter();
    let blocks = messages.filter_map(|message| message["content"].as_array());
    let shown = |block: &&Value| block["type"] == "image" || block["type"] == "image_url";
    blocks.flatten().filter(shown).count()
}

/// The numbered texts of the messages after the number `cut`, as `session.entries` has them.
fn in_use(entries: &[Value], cut: u64) -> Vec<(u64, String)> {
    let after = entries
        .iter()
        .filter(|entry| entry["ordinal"].as_u64().unwrap() > cut);
    let parts = after.flat_map(|entry| entry["parts"].as_array().unwrap());
    let read = |part: &Value| {
        let words = part["text"].as_str().or(part["output"].as_str())?;
        Some((part["tag"].as_u64()?, words.trim().to_owned()))
    };
    parts.filter_map(read).collect()
}

fn number_of(entries: &[Value], mid: &str) -> u64 {
    let entry = entries.iter().find(|entry| entry["mid"] == mid).unwrap();
    entry["ordinal"].as_u64().unwrap()
}

impl Both {
    /// One more question, whose request shows the model exactly the messages after `cut`: each
    /// once, in order, under the number it has.
    async fn asks_with_what_is_in_use(&self, chat: &Chat, prompt: &str, cut: u64) {
        let seen = self.asked();
        self.turn(chat, prompt, vec![]).await;
        let asked = self.asked_since(seen);
        let [(_, request)] = asked.as_slice() else {
            panic!("one request answers {prompt:?}: {asked:?}");
        };
        let entries = self.entries(chat).await;
        // The newest message is the answer to this very request.
        let shown = in_use(&entries[..entries.len() - 1], cut);
        assert!(shown.last().unwrap().1.ends_with(prompt), "{shown:?}");
        assert_eq!(numbered(request), shown, "{request}");
        let files = entries
            .iter()
            .filter(|entry| entry["ordinal"].as_u64().unwrap() > cut);
        let files = files.flat_map(|entry| entry["parts"].as_array().unwrap());
        let files = files.filter(|part| part["kind"] == "file").count();
        assert_eq!(pictures(request), files, "{request}");
    }

    /// The pictures and the cited tool outputs of the messages `before`, read once more.
    async fn assert_reads(&self, chat: &Chat, before: &Served) {
        let found = files_of(&before.rows);
        assert!(!found.is_empty());
        for digest in found {
            assert_eq!(sha256(&self.file(chat, &digest).await), digest);
        }
        // Each number still names the message that had it.
        let entries = &before.entries;
        for entry in entries {
            let tags: Vec<_> = entry["parts"].as_array().unwrap().iter().collect();
            let tags: Vec<_> = tags
                .iter()
                .filter_map(|part| part["tag"].as_u64())
                .collect();
            if tags.is_empty() {
                continue;
            }
            let select = json!({"detail": "full", "select": {"by": "tags", "tags": tags}});
            let read = self.provider_ask(chat, "session.entries", select).await;
            let named = read["entries"].as_array().unwrap();
            assert_eq!(named.len(), 1, "{tags:?}: {read}");
            assert_eq!(tagged_texts(&named[0]), tagged_texts(entry));
        }
    }

    /// Which message each number through the message `last` is on, as `session.tag_map` says it.
    /// Only the operator may ask for it.
    async fn tag_map(&self, chat: &Chat, last: u64) -> Vec<Value> {
        let operator = SubcConnection::connect(&self.rig.connection_file).await;
        let operator = operator.unwrap();
        let mut rows: Vec<Value> = Vec::new();
        let mut read = json!({"limit": 4});
        loop {
            let place = chat.place();
            let page = ask(
                &self.rig,
                &operator,
                place,
                None,
                "session.tag_map",
                read.clone(),
            );
            let page = page.await.unwrap();
            rows.extend(page["rows"].as_array().unwrap().iter().cloned());
            if page["next_after_ordinal"].is_null() {
                break;
            }
            read["after_ordinal"] = page["next_after_ordinal"].clone();
        }
        rows.retain(|row| row["ordinal"].as_u64().unwrap() <= last);
        let kept = |row: &Value| json!([row["tag"], row["mid"], row["ordinal"], row["role"]]);
        rows.iter().map(kept).collect()
    }

    /// Every tool output that the chat's replies cite: its number, its digest and its text.
    async fn cited(&self, chat: &Chat, rows: &[Value]) -> Vec<Value> {
        let mut cited = Vec::new();
        for row in rows {
            let set = &row["row"]["output_refs"];
            if set["count"].as_u64().unwrap_or(0) == 0 {
                continue;
            }
            let read = json!({"set_id": set["set_id"]});
            let page = self.answer(chat, "session.output_refs", read).await;
            for record in page["records"].as_array().unwrap() {
                let read = json!({"ref_id": record["ref_id"], "offset": 0, "length": 1000});
                let output = self.answer(chat, "session.output_ref_read", read).await;
                let text = STANDARD.decode(output["data"].as_str().unwrap()).unwrap();
                cited.push(json!({"mid": row["mid"], "tag": record["tag"],
                    "state": record["state"], "sha256": record["sha256"],
                    "call_key": record["call_key"], "tool": record["tool"],
                    "text": String::from_utf8(text).unwrap()}));
            }
        }
        cited
    }
}

fn tagged_texts(entry: &Value) -> Vec<(u64, String)> {
    in_use(std::slice::from_ref(entry), 0)
}

/// The digests of all files that the display rows show.
fn files_of(rows: &[Value]) -> std::collections::BTreeSet<String> {
    let parts = rows
        .iter()
        .flat_map(|row| row["row"]["parts"].as_array().unwrap());
    let digests = parts.filter_map(|part| part["media"]["sha256"].as_str());
    digests.map(str::to_owned).collect()
}

/// The whole way: a chat of OpenCode is summarized, goes to Model Runner, is summarized once more,
/// and goes back. Each side reads all of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_chat_goes_to_model_runner_and_back() {
    let Some(both) = Both::start().await else {
        return;
    };
    let first = Chat::new(OPENCODE, FIRST_OF_OPENCODE);
    let closed = both.first_turns(&first, true).await;
    let before = both.served(&first).await;
    assert_whole(&before);
    let cited = both.cited(&first, &before.rows).await;
    assert_eq!(cited.len(), 2, "{cited:?}");
    let cherries = &cited[1];

    let second = Chat::new(MODEL_RUNNER, "second-chat");
    let out = both.switch(&first, &second, "out", &json!([])).await;
    assert!(out.border() > 0, "{}", out.frozen);
    let head = both.answer(&second, "session.head", json!({})).await;
    let after = both.served_at_first(&second).await;
    let newest = after.messages.last().unwrap();
    assert_eq!(head["last_ordinal"], newest["ordinal"], "{head}");
    let came_along = newest["ordinal"].as_u64().unwrap();
    assert_whole(&after);
    let found = closed_differences(&before, OPENCODE, &after, MODEL_RUNNER, out.parts());
    both.expect_only(vec![], found);
    assert_said_alike(&before, &after);
    let hidden = number_of(&before.entries, &closed);
    both.asks_with_what_is_in_use(&second, "Tell me about elderberries", hidden)
        .await;
    let at_first = ordered(&after, out.parts());
    let after = both.served(&second).await;
    assert_eq!(ordered(&after, out.parts()), at_first);
    let found = closed_differences(&before, OPENCODE, &after, MODEL_RUNNER, out.parts());
    both.expect_only(vec![], found);
    both.assert_reads(&second, &before).await;
    // The other runner has no tag map. Its entries say where its numbers are.
    let numbered = before.entries.iter().flat_map(|entry| {
        let tags = entry["parts"].as_array().unwrap().iter();
        let tags = tags.filter_map(|part| part["tag"].as_u64());
        tags.map(move |tag| json!([tag, entry["mid"], entry["ordinal"], entry["role"]]))
    });
    let closed = numbered.filter(|row| row[2].as_u64().unwrap() <= out.border());
    let closed: Vec<_> = closed.collect();
    assert!(!closed.is_empty());
    assert_eq!(both.tag_map(&second, out.border()).await, closed);
    // A reply of this runner cites an output of the other one.
    both.turn(
        &second,
        &format!("Cite {}", cherries["tag"].as_str().unwrap()),
        vec![],
    )
    .await;
    let rows = both.rows(&second).await;
    let newest = &both.cited(&second, &rows[rows.len() - 1..]).await[0];
    for name in ["tag", "state", "sha256", "text", "tool", "call_key"] {
        assert_eq!(newest[name], cherries[name], "{name}: {newest}");
    }

    let figs = both.upload(&second, "image/png", &picture(30)).await;
    both.turn(&second, "Look up figs", vec![figs]).await;
    let closed = both.newest(&second).await;
    both.turn(&second, "Tell me about grapes", vec![]).await;
    both.cut(&second, 2, &closed).await;
    let hidden = number_of(&both.entries(&second).await, &closed);
    both.asks_with_what_is_in_use(&second, "Tell me about hazelnuts", hidden)
        .await;
    let before = both.served(&second).await;
    let digests = closed_digests(&before, out.parts());
    assert_eq!(digests, closed_digests(&after, out.parts()));

    let third = Chat::new(OPENCODE, "third-chat");
    let back = both.switch(&second, &third, "back", out.parts()).await;
    let stores = back.parts().as_array().unwrap().iter();
    let stores: Vec<_> = stores.map(|part| part["store"].as_str().unwrap()).collect();
    assert_eq!(stores, [THALAMUS, "broca"]);
    let after = both.served(&third).await;
    assert_whole(&after);
    let found = closed_differences(&before, MODEL_RUNNER, &after, OPENCODE, back.parts());
    both.expect_only(known_faults(&before, back.parts(), came_along), found);
    assert_said_alike(&before, &after);
    both.assert_reads(&third, &before).await;
    let hidden = number_of(&after.entries, &closed);
    both.asks_with_what_is_in_use(&third, "Tell me about kiwis", hidden)
        .await;
    let last = both.served(&third).await;
    assert_eq!(ordered(&last, back.parts()), ordered(&after, back.parts()));
    let digests = closed_digests(&last, back.parts());
    assert_eq!(digests, closed_digests(&after, back.parts()));
    assert_eq!(digests.len() as u64, back.border());
    assert_whole(&last);
    assert_eq!(said(&last)[..said(&before).len()], said(&before));
    both.finish();
}

/// A chat that was never summarized moves with an empty list of parts, all of its messages in use.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_chat_that_was_never_summarized_goes_to_opencode_and_back() {
    let Some(both) = Both::start().await else {
        return;
    };
    let first = Chat::new(MODEL_RUNNER, "first-chat");
    both.first_turns(&first, false).await;
    let mut before = both.served(&first).await;
    assert_whole(&before);
    let places = [
        (
            Chat::new(OPENCODE, "second-chat"),
            "Tell me about elderberries",
        ),
        (Chat::new(MODEL_RUNNER, "third-chat"), "Tell me about figs"),
    ];
    let mut from = first;
    for (to, question) in places {
        let id = format!("to-{}", to.session);
        let moved = both.switch(&from, &to, &id, &json!([])).await;
        assert_eq!(moved.parts(), &json!([]));
        let after = both.served_at_first(&to).await;
        assert_whole(&after);
        assert_said_alike(&before, &after);
        both.asks_with_what_is_in_use(&to, question, 0).await;
        both.assert_reads(&to, &before).await;
        before = both.served(&to).await;
        from = to;
    }
    both.finish();
}
