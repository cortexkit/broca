//! Every read of a session whose chat begins at a later message answers what it answers when the
//! chat begins at message 1, with its message and part numbers moved by the same amount.
//!
//! The first test asks each operation of one chat at each step of its life, at both starts. Tests
//! of single operations run at both starts too, through `chat_start::at_each_start`:
//!
//! | Operation | Where |
//! |---|---|
//! | `session.read` pages, display facts, tools | here; `the_map_names…`, `each_number_the_calls…` |
//! | `session.history`, its cursors, display form | here; `finished_runs…`, `failed_and_paused_runs…`, `cancelled_and_queued_runs…`, `reads_clean_replies…` |
//! | `session.tag_map` | here; `tag_map_tests` |
//! | `session.read {tag, call_key}` | here; `tag_read_tests` |
//! | `run.tool_calls`, `run.status`, `run.result` | here |
//! | `session.output_refs`, `session.output_ref_read` | here |
//! | `session.media_read`, the media index | `store_media::tests` |
//! | `session.head`, `session.baseline` | here |
//! | `session.entries`, `session.applied_view` | here; `the_compaction_route…`, `a_byte_capped_entries_read…` |
//! | `session.apply_view` | here; `an_idle_apply_view…`, `a_view_applied_after_a_seal…`, `store_actor::apply_view::tests` |
//! | a send that names a part number | `a_keyed_template…`, `a_template_on_a_sealed_session…` |
//! | revert, seal, reopen | here; `numbers_before_a_cut…`, `history_resolves_a_tag…` |
//! | recovery of a damaged log | here |
//! | an import, its repeat, the view it installs | here; `import_move_edits_tests` (the sealed move list), `an_installed_cut_is_looked_back_from…` |
//! | what a read of a short chat costs | here; `a_short_chat_costs_a_check…` |
//! | runs, their requests, notices and records, and a crash after each record | `broca-session-loop`'s `differential` tests |
//! | the session's head, its earlier parts, and what keeps them | `broca-session-store`'s `archive_tests` |

use std::cell::RefCell;

use cortexkit_role_llm_runner::errors::{UNKNOWN_CALL, UNKNOWN_TAG};

use super::tag_map_tests::{
    closed, later_run, map_page, noted_session, revert_third_run, seal_before_second_run, writer,
    OWNER,
};
use super::tag_read_tests::{
    mover, movers_run, plain_export, published_exports, refusal_code, session_to_import, stored,
    tag_read, the_call, Exported,
};
use super::*;
use crate::serve::{ServeHandler, SessionReadRequest};
use crate::store_reads::{StoreReadReply, StoreReadRequest};

/// What each request was answered, in order, by a label naming it.
#[derive(Default)]
struct Answers {
    kept: Vec<(String, Value)>,
    /// The ids the session minted, each with the place it was first seen in.
    minted: std::collections::HashMap<String, usize>,
}

impl Answers {
    /// Keeps `answer` with its numbers moved back, and with what each session mints for itself
    /// replaced: its ids by the order they are first seen in, and its cursors and times.
    async fn keep(&mut self, side: &Side, label: String, answer: Value) {
        let mut answer = chat_start::value(answer);
        self.mask(&mut answer);
        let text = answer.to_string();
        let text = text.replace(&side.dir.display().to_string(), "<dir>");
        // The number a reply names an output by is the model's own text.
        let named = 5 + chat_start::current().tag_before;
        let text = text.replace(&format!("$$tc({named})"), "$$tc(5)");
        // A refusal names the number it was asked for in its message.
        const NUMBER: &str = "part number ";
        let mut parts = text.split(NUMBER);
        let mut text = parts.next().unwrap().to_owned();
        for part in parts {
            let digits = part.len() - part.trim_start_matches(|c: char| c.is_ascii_digit()).len();
            let (number, rest) = part.split_at(digits);
            let number = number.parse().map(chat_start::tag);
            let number = number.map_or(String::new(), |number: u64| number.to_string());
            text.push_str(&format!("{NUMBER}{number}{rest}"));
        }
        let answer = serde_json::from_str(&text).unwrap();
        self.kept.push((label, answer));
    }

    fn mask(&mut self, value: &mut Value) {
        match value {
            Value::Object(members) => {
                // A text that names a number by itself has another digest under another number.
                let names = |text: &Value| text.as_str().is_some_and(|text| text.contains("$$tc("));
                if members.get("text").is_some_and(names) && members.contains_key("digest") {
                    members.insert("digest".into(), json!("<of its text>"));
                }
                for (key, member) in members.iter_mut() {
                    // An output reference keeps its number as text.
                    if let ("tag", Some(Ok(tag))) = (key.as_str(), member.as_str().map(str::parse))
                    {
                        *member = json!(chat_start::tag(tag).to_string());
                        continue;
                    }
                    let cursor = matches!(key.as_str(), "older" | "newer" | "next")
                        && member.is_string()
                        || member.get("wal_seq").is_some();
                    let time = member.is_number() && (key.ends_with("_at") || key.ends_with("_ms"));
                    // A view's checksum covers the ids it names, and a pause's age is its text.
                    let own = key == "checksum"
                        || member
                            .as_str()
                            .is_some_and(|text| text.contains(" s ago; "));
                    if cursor || time || own {
                        *member = json!("<set>");
                    } else {
                        self.mask(member);
                    }
                }
            }
            Value::Array(items) => items.iter_mut().for_each(|item| self.mask(item)),
            Value::String(text) => *text = self.named(text),
            _ => {}
        }
    }

    /// `text` with each run of hex digits a session mints (its incarnation, or the writer a
    /// message or call id names), and the record number after it, replaced.
    fn named(&mut self, text: &str) -> String {
        // An output set's id names the session, the set's version and its message's position.
        if let Some((set, message)) = text.strip_prefix("h1.").and_then(|id| id.split_once("/m")) {
            let digits = message
                .trim_start_matches(|c: char| c.is_ascii_digit())
                .len();
            let (position, rest) = message.split_at(message.len() - digits);
            let position = chat_start::ordinal(position.parse().unwrap());
            let version = set.split_once('.').unwrap().1;
            return format!("<set {version}/m{position}{rest}>");
        }
        let mut out = String::new();
        let mut rest = text;
        while let Some(at) = rest.find(|c: char| c.is_ascii_hexdigit()) {
            out.push_str(&rest[..at]);
            rest = &rest[at..];
            let hex = |c: char| c.is_ascii_hexdigit();
            let run = rest.len() - rest.trim_start_matches(hex).len();
            let mut end = run;
            if let (true, Some(after)) =
                (run == 16 || run == 32, rest[run..].strip_prefix(['.', ':']))
            {
                let digit = |c: char| c.is_ascii_digit();
                end += 1 + after.len() - after.trim_start_matches(digit).len();
            }
            let (id, after) = rest.split_at(end);
            if run == 16 || run == 32 {
                let next = self.minted.len();
                let place = *self.minted.entry(id.to_owned()).or_insert(next);
                out.push_str(&format!("<minted {place}>"));
            } else {
                out.push_str(id);
            }
            rest = after;
        }
        out.push_str(rest);
        out
    }
}

/// An answer or refusal as JSON.
fn told<T: serde::Serialize, E: std::fmt::Debug>(answer: Result<T, E>) -> Value {
    match answer {
        Ok(answer) => serde_json::to_value(answer).unwrap(),
        Err(refusal) => json!({ "refused": format!("{refusal:?}") }),
    }
}

/// Every id under `key` anywhere in `value`.
fn ids(value: &Value, key: &str) -> Vec<String> {
    match value {
        Value::Object(members) => members
            .iter()
            .flat_map(|(name, member)| match member.as_str() {
                Some(id) if name == key => vec![id.to_owned()],
                _ => ids(member, key),
            })
            .collect(),
        Value::Array(items) => items.iter().flat_map(|item| ids(item, key)).collect(),
        _ => Vec::new(),
    }
}

/// Asks everything a reader can ask of the session, at the moment `when`.
async fn ask(side: &Side, when: &str, runs: &[&str], answers: &mut Answers) {
    let registry = &side.registry;
    for (from, limit) in [
        (None, None),
        (None, Some(2)),
        (Some(1), Some(3)),
        (Some(3), Some(2)),
        (Some(4), None),
        (Some(99), None),
    ] {
        for opted in [false, true] {
            let from = from.map(chat_start::asked_ordinal);
            let mut request = SessionReadRequest::new(side.key.clone(), from, limit);
            request.include_display_facts = opted;
            request.include_tools = opted;
            request.include_rich_ui = opted;
            let page = told(registry.read(request).await);
            let label = format!("{when}: session.read {from:?} {limit:?} {opted}");
            answers.keep(side, label, page).await;
        }
    }
    let mut sets: Vec<String> = Vec::new();
    for request in [
        json!({}),
        json!({"limit": 2}),
        json!({"from_ordinal": 2, "limit": 2}),
        json!({"before_ordinal": 4, "limit": 2}),
        json!({"form": "display"}),
        json!({"form": "display", "from_ordinal": 1, "limit": 3}),
    ] {
        let page = side.history(request.clone()).await;
        let page = page.unwrap_or_else(|error| panic!("{when}: {request}: {error:?}"));
        for set in ids(&page, "set_id") {
            if !sets.contains(&set) {
                sets.push(set);
            }
        }
        if let Some(older) = page["older"].as_str() {
            let older = side.history(json!({"cursor": older, "limit": 1})).await;
            let label = format!("{when}: session.history before {request}");
            answers.keep_moved(side, label, older.unwrap()).await;
        }
        let label = format!("{when}: session.history {request}");
        answers.keep_moved(side, label, page).await;
    }
    let mids = entry_mids(side).await;
    for (method, params) in [
        (
            "session.entries",
            json!({"select": {"by": "after"}, "detail": "full"}),
        ),
        (
            "session.entries",
            json!({"select": {"by": "after", "after_ordinal": 2, "limit": 2}, "detail": "compact"}),
        ),
        (
            "session.entries",
            json!({"select": {"by": "mids", "mids": [mids[&3], "nobody", mids[&1]]}, "detail": "full"}),
        ),
        (
            "session.entries",
            json!({"select": {"by": "tags", "tags": [1, 5, 99]}, "detail": "full"}),
        ),
        ("session.applied_view", json!({})),
    ] {
        let named = params["select"]["by"].to_string();
        let answer = side.compaction(Some("ck-mc"), method, params).await;
        let label = format!("{when}: {method} by {named}");
        answers.keep_moved(side, label, told(answer)).await;
    }
    for after in [None, Some(2)] {
        let page = map_page(side, after, Some(3)).await;
        let label = format!("{when}: session.tag_map after {after:?}");
        answers.keep_moved(side, label, json!(page)).await;
    }
    let (call, shown) = the_call(side).await;
    for tag in shown.iter().copied().chain([99]) {
        let answer = told(tag_read(side, tag, &call).await);
        let label = format!("{when}: tag {tag} as the call was shown it");
        answers.keep_moved(side, label, answer).await;
    }
    for tag in [1, 5, 99] {
        let named = tag + chat_start::current().tag_before;
        let place = registry.tag_location(&side.key, named).await.unwrap();
        let place = place.unwrap().found;
        let place = place.map(|(position, part)| json!({"ordinal": position, "part": part}));
        let label = format!("{when}: where part number {tag} is");
        answers.keep(side, label, json!(place)).await;
    }
    let owner = owner();
    // Each reply and call has a set of the outputs it names, most of them empty.
    for set in sets {
        let list = cortexkit_role_llm_runner::output_refs::ListRequest::new(set);
        let list = told(registry.output_refs(&side.key, &list).await.unwrap());
        for named in ids(&list, "ref_id") {
            let read = cortexkit_role_llm_runner::output_refs::ReadRequest::new(named, 0, 100);
            let read = told(registry.output_ref_read(&side.key, &read).await.unwrap());
            let label = format!("{when}: session.output_ref_read");
            answers.keep(side, label, read).await;
        }
        let label = format!("{when}: session.output_refs");
        answers.keep(side, label, list).await;
    }
    let plain = broca_protocol::SendScope::Unstamped;
    let mut head = told(registry.head_for(&side.key, Some(&owner), &plain).await);
    // Only the chat starting after message 1 records a starting offset. Check its
    // extra format separately, then compare every other format and head field.
    let formats = head["sealed_formats"]["broca"].as_array_mut().unwrap();
    let offset = json!(broca_records::floor::SEALED_IMPORT_FEATURE);
    if chat_start::current().first > 1 {
        assert_eq!(formats.pop().as_ref(), Some(&offset), "{when}");
    }
    assert!(!formats.contains(&offset), "{when}");
    let label = format!("{when}: session.head");
    answers.keep(side, label, head).await;
    let baseline = told(registry.baseline(&side.key, Some(&owner), &plain).await);
    let label = format!("{when}: session.baseline");
    answers.keep(side, label, baseline).await;
    for run in runs {
        let id = || RunId((*run).into());
        let calls = cortexkit_role_llm_runner::tool_calls::ToolCallsRequest::new(*run);
        for (method, answer) in [
            (
                "run.status",
                told(registry.run_status_reply(&side.key, id()).await),
            ),
            (
                "run.result",
                told(registry.run_result(&side.key, id()).await),
            ),
            (
                "run.tool_calls",
                told(registry.run_tool_calls(&side.key, calls).await),
            ),
        ] {
            answers
                .keep(side, format!("{when}: {method} {run}"), answer)
                .await;
        }
    }
}

impl Answers {
    /// [`Self::keep`] for an answer whose numbers its helper has moved back already.
    async fn keep_moved(&mut self, side: &Side, label: String, answer: Value) {
        chat_start::moved_already(self.keep(side, label, answer)).await;
    }
}

fn owner() -> broca_protocol::BindPrincipal {
    broca_protocol::BindPrincipal::Reserved {
        module_id: OWNER.into(),
    }
}

/// A chat with a tool turn whose result carries a note, and a reply that names the tool's
/// output, asked while it is new, after a compaction cut sealed its beginning, after a view the
/// provider applied, after a revert, and after its log was damaged and repaired.
async fn a_chats_answers() -> Vec<(String, Value)> {
    let names_the_output = format!(
        "It says $$tc({}).",
        // The person's text, the reply, the person's text, the model's own text, the call.
        5 + chat_start::current().tag_before
    );
    let side = Box::pin(noted_session(vec![
        text_step("a4", &names_the_output),
        text_step("a5", "Fourth."),
        text_step("a6", "Fifth."),
    ]))
    .await;
    let mut answers = Answers::default();
    later_run(&side, "r3", "third").await;
    Box::pin(ask(&side, "new", &["r1", "r2", "r3"], &mut answers)).await;

    seal_before_second_run(&side).await;
    Box::pin(ask(&side, "sealed", &["r1", "r2", "r3"], &mut answers)).await;

    use broca_core::compaction_v2::protocol::view::{Edit, EditOp, View};
    let mids = entry_mids(&side).await;
    let through = mids[&4].clone();
    let view = View::seal(1, vec![Edit::new(1, EditOp::Cut { through })]);
    let applied = side
        .compaction(Some("ck-mc"), "session.apply_view", json!({ "view": view }))
        .await;
    assert_eq!(applied, Ok(json!({"answer": "accepted"})));
    let call = later_run(&side, "r4", "fourth").await;
    let sent = serde_json::to_value(&side.sent()[call].prompt).unwrap();
    answers
        .keep_moved(&side, "the request under the view".into(), sent)
        .await;
    Box::pin(ask(&side, "viewed", &["r1", "r3", "r4"], &mut answers)).await;

    revert_third_run(&side).await;
    Box::pin(ask(&side, "reverted", &["r1", "r2", "r9"], &mut answers)).await;

    damage_the_logs_end(&side).await;
    Box::pin(ask(&side, "repaired", &["r1", "r2", "r9"], &mut answers)).await;
    let read = |(label, _): &(String, Value)| label.contains("output_ref_read");
    assert!(answers.kept.iter().any(read), "a reply names an output");
    answers.kept
}

/// A chat imported into the session: the import's reply and its repeat, before and after the view
/// that comes with it cuts and seals the beginning, a run that shows imported numbers, and a
/// revert of the run after it.
async fn an_imported_chats_answers(export: Exported) -> Vec<(String, Value)> {
    use crate::store_import::{InstallViewCommand, StoreCommand, StoreOutcome};
    use broca_core::compaction_v2::protocol::view::{Edit, EditOp, View};
    let (side, import) = session_to_import(
        vec![
            tool_step("b1"),
            text_step("b2", "Read it."),
            text_step("b3", "Third."),
        ],
        export,
    )
    .await;
    let mut answers = Answers::default();
    let serve = |command: StoreCommand| async {
        let outcome = side.registry.route_store_command(&side.key, command);
        outcome.await.unwrap()
    };
    let reply = |outcome: StoreOutcome| match outcome {
        StoreOutcome::Imported(reply) => reply,
        other => panic!("not imported: {other:?}"),
    };
    let first = reply(serve(import()).await);
    let again = reply(serve(import()).await);
    assert_eq!(first, again);
    answers.keep(&side, "the import".into(), json!(first)).await;
    let mut other = import();
    if let StoreCommand::Import(command) = &mut other {
        command.params.import_id = "imp-2".into();
    }
    let refused = format!("{:?}", serve(other).await);
    assert!(refused.contains("session_exists"), "{refused}");

    // The cut goes before a person's message, so that it parts no call from its result.
    let first = stored(&side).await.first_ordinal();
    let entries = stored(&side).await.entries(first, 100).await.unwrap();
    let asked = entries.iter().skip(2);
    let mut asked = asked.filter(|entry| entry.message.role == broca_protocol::content::Role::User);
    let before = (asked.next().unwrap().ordinal - first - 1) as usize;
    let through = entries[before].state.facts.as_ref().unwrap().mid.clone();
    let view = View::seal(1, vec![Edit::new(1, EditOp::Cut { through })]);
    let installed = serve(StoreCommand::InstallView(Box::new(InstallViewCommand {
        tag_checkpoint: None,
        view: serde_json::value::to_raw_value(&view).unwrap(),
        principal: mover().0,
    })))
    .await;
    let StoreOutcome::ViewInstalled(installed) = installed else {
        panic!("not installed: {installed:?}");
    };
    let label = "the installed view".into();
    answers.keep(&side, label, json!(installed)).await;
    let sealed = reply(serve(import()).await);
    let label = "the import, once its beginning is sealed".into();
    answers.keep(&side, label, json!(sealed)).await;

    movers_run(&side, "r1", "read a", Some(compacting_manifest(true))).await;
    let sent = serde_json::to_value(&side.sent()[0].prompt).unwrap();
    let label = "the first run's request".into();
    answers.keep_moved(&side, label, sent).await;
    Box::pin(ask(&side, "imported", &["r1"], &mut answers)).await;
    movers_run(&side, "r3", "third", None).await;
    revert_third_run(&side).await;
    Box::pin(ask(&side, "undone", &["r1", "r9"], &mut answers)).await;
    answers.kept
}

/// Damages a record near the end of the session's log that was never synced, with a whole one
/// after it, as storage damage would: the next read repairs the log.
async fn damage_the_logs_end(side: &Side) {
    closed(side).await;
    let mut session = writer(side).await;
    let (log, end) = session.open_log();
    let name = broca_session_store::codec::hex(&log.0);
    for at in 0..2 {
        let event =
            broca_session_store::record::Record::Event(broca_session_store::record::Event {
                name: format!("damaged-{at}"),
                run_id: None,
                body: None,
            });
        session.append(&[event], false).await.unwrap();
    }
    std::mem::drop(session);
    let mut folders = vec![side.dir.join(broca_records::SESSION_STORAGE_DIR)];
    let mut found = None;
    while let Some(folder) = folders.pop() {
        for entry in std::fs::read_dir(folder).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() {
                folders.push(entry.path());
            } else if entry.file_name().to_string_lossy().contains(&name) {
                found = Some(entry.path());
            }
        }
    }
    let path = found.expect("the open log's file");
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[end as usize + 20] ^= 0x40;
    std::fs::write(path, bytes).unwrap();
}

#[test]
fn every_read_answers_alike_wherever_the_chat_begins() {
    on_a_large_stack(|| answers_alike(a_chats_answers, 200));
}

#[test]
fn an_imported_chat_answers_alike_wherever_it_begins() {
    on_a_large_stack(|| async {
        answers_alike(|| an_imported_chats_answers(plain_export()), 60).await;
        for (at, (name, _)) in published_exports().iter().enumerate() {
            println!("{name}");
            let export = || published_exports().swap_remove(at).1;
            answers_alike(|| an_imported_chats_answers(export()), 60).await;
        }
    });
}

/// Runs `test` on a thread of its own: one future asks every operation, too large in a test build
/// for a test thread's stack.
fn on_a_large_stack<F: std::future::Future<Output = ()> + 'static>(test: fn() -> F) {
    let thread = std::thread::Builder::new().stack_size(16 << 20);
    // `broca_test_support::pins` knows a test by its thread's name.
    let thread = thread.name(std::thread::current().name().unwrap().to_owned());
    let ran = thread.spawn(move || {
        let mut runtime = tokio::runtime::Builder::new_current_thread();
        let runtime = runtime.enable_all().build().unwrap();
        runtime.block_on(test());
    });
    if let Err(failure) = ran.unwrap().join() {
        std::panic::resume_unwind(failure);
    }
}

/// Holds every answer `chat` gathers at the later start against the one it gathers at message 1.
/// It has to gather more than `least`.
async fn answers_alike<F>(chat: impl Fn() -> F, least: usize)
where
    F: std::future::Future<Output = Vec<(String, Value)>>,
{
    let all = RefCell::new(Vec::new());
    chat_start::at_each_start(|| async {
        let answers = chat().await;
        all.borrow_mut().push(answers);
    })
    .await;
    let all = all.into_inner();
    let [at_one, later] = all.as_slice() else {
        panic!("one chat at each start");
    };
    assert_eq!(at_one.len(), later.len());
    let mut asked = std::collections::BTreeSet::new();
    let mut differing = Vec::new();
    for ((label, before), (_, after)) in at_one.iter().zip(later) {
        asked.insert(label);
        if before == after {
            continue;
        }
        let lines = |answer: &Value| -> Vec<String> {
            let text = serde_json::to_string_pretty(answer).unwrap();
            text.lines().map(str::to_owned).collect()
        };
        let (before, after) = (lines(before), lines(after));
        let at = before.iter().zip(&after).position(|(a, b)| a != b);
        let at = at.unwrap_or(before.len().min(after.len()));
        let shown =
            |lines: &[String]| lines[at.saturating_sub(2)..lines.len().min(at + 3)].join("\n");
        differing.push(format!(
            "{label}\n{}\n-- is --\n{}",
            shown(&before),
            shown(&after)
        ));
    }
    assert!(differing.is_empty(), "{}", differing.join("\n\n"));
    assert!(asked.len() > least, "{} answers", asked.len());
}

/// A read of what is before the session's first message, which another session's sealed parts
/// hold: a page starts at the first message, as one asked for before message 1 does, and a
/// lookup finds nothing.
#[tokio::test]
async fn a_read_before_the_first_message_starts_at_it_or_finds_nothing() {
    chat_start::at_later_start(async {
        let side = noted_session(vec![text_step("a4", "Noted.")]).await;
        let chat_start::Start { first, tag_before } = chat_start::current();
        for below in [0, 1, first - 1] {
            let page = |from| {
                let request = SessionReadRequest::new(side.key.clone(), Some(from), Some(2));
                async { json!(side.registry.read(request).await.unwrap().messages) }
            };
            let read = page(below).await;
            assert_eq!(read, page(first).await, "session.read from {below}");
            assert_eq!(read[0]["ordinal"], json!(first));

            let history = |from| {
                let request = json!({"from_ordinal": from, "limit": 2});
                let request = serde_json::from_value(request).unwrap();
                let (registry, key) = (&side.registry, &side.key);
                async move { crate::history::read(registry, key, &request).await.unwrap() }
            };
            if below > 0 {
                let page = history(below).await;
                assert_eq!(page, history(first).await, "session.history from {below}");
                assert_eq!(page["messages"][0]["ordinal"], json!(first));
                assert_eq!(page["older"], Value::Null, "nothing is served before it");
            }

            let params = broca_wire::tag_map::TagMapParams {
                after_ordinal: Some(below),
                limit: Some(1),
            };
            let map = side.registry.tag_map(&side.key, &params).await.unwrap();
            let rows = map.unwrap().rows;
            assert_eq!((rows[0].ordinal, rows[0].tag), (first, tag_before + 1));
        }
        let entries = |select: Value| {
            side.registry.route_compaction_v2(
                &side.key,
                Some("ck-mc".into()),
                "session.entries".into(),
                serde_json::value::to_raw_value(&json!({"select": select, "detail": "full"}))
                    .unwrap(),
            )
        };
        for after in [json!(0), json!(first - 1), Value::Null] {
            let select = json!({"by": "after", "after_ordinal": after, "limit": 1});
            let page: Value = serde_json::from_str(entries(select).await.unwrap().get()).unwrap();
            assert_eq!(page["entries"][0]["ordinal"], json!(first));
        }
        for tag in [1, tag_before] {
            let page = entries(json!({"by": "tags", "tags": [tag]})).await.unwrap();
            let page: Value = serde_json::from_str(page.get()).unwrap();
            assert_eq!(page["entries"], json!([]), "part number {tag}");
            let place = side.registry.tag_location(&side.key, tag).await.unwrap();
            assert_eq!(place.unwrap().found, None, "part number {tag}");
        }
        let (call, _) = the_call(&side).await;
        let older = cortexkit_role_llm_runner::tag_read::TagReadRequest::new(tag_before, &call);
        let plain = broca_protocol::SendScope::Unstamped;
        let refused =
            ServeHandler::tag_read(&side.registry, &side.key, &older, Some(&owner()), &plain)
                .await
                .map(Option::unwrap);
        assert_eq!(refusal_code(refused), UNKNOWN_TAG);
        assert_eq!(
            refusal_code(tag_read(&side, 1, "a-call-of-an-earlier-part").await),
            UNKNOWN_CALL
        );
        let head = side
            .registry
            .store_runtime()
            .unwrap()
            .read(
                &side.registry,
                &side.key,
                StoreReadRequest::HistoryHead {
                    mid: Some("a-message-of-an-earlier-part".into()),
                },
            )
            .await
            .unwrap()
            .unwrap();
        let StoreReadReply::HistoryHead(head) = head else {
            panic!("another read's reply");
        };
        let head = head.unwrap();
        assert_eq!((head.first_ordinal, head.mid_ordinal), (first, None));
    })
    .await;
}

/// A chat with nothing sealed is held whole in memory, wherever it begins. A template that names a
/// part reads the messages there, without looking up any that its views name, and the closed
/// session leaves nothing behind for reads of sealed pages.
#[tokio::test]
async fn a_chat_with_nothing_sealed_is_read_as_one_wherever_it_begins() {
    use crate::store_entries::WHOLE_READS;
    chat_start::at_each_start(|| {
        Box::pin(async {
            let side = pointer_session(vec![text_step("a4", "seen")]).await;
            let (mid, part, _) = numbered_part(&side, 2).await;
            let order = pointer_order(json!(["idle_start"]), &mid, &part);
            WHOLE_READS.with(|reads| reads.set(0));
            let sent = side.send_ordered("t1", untexted(), order).await;
            assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
            assert_ne!(WHOLE_READS.with(std::cell::Cell::get), 0);

            let side = noted_session(vec![text_step("a4", "Third.")]).await;
            let kept = || {
                let runtime = side.registry.store_runtime().unwrap();
                runtime.parked_pages().memory().held.entries
            };
            closed(&side).await;
            assert_eq!(kept(), 0, "nothing is sealed");
            seal_before_second_run(&side).await;
            later_run(&side, "r3", "third").await;
            closed(&side).await;
            assert_eq!(kept(), 1, "the first run is sealed");
        })
    })
    .await;
}

/// A chat of which only the first message is sealed is read as one with sealed history, wherever it
/// begins. A newer view that cuts through that message again is applied to the next request. A long
/// read from the first message goes to storage, and a template that names a part reads only the
/// window and what the views name. The closed session is kept for reads of its sealed page.
#[tokio::test]
async fn a_chat_with_only_its_first_message_sealed_is_read_as_one_wherever_it_begins() {
    chat_start::at_each_start(|| {
        Box::pin(a_chat_with_only_its_first_message_sealed_is_read_as_one_wherever_it_begins_at())
    })
    .await;
}

async fn a_chat_with_only_its_first_message_sealed_is_read_as_one_wherever_it_begins_at() {
    use crate::store_entries::WHOLE_READS;
    use broca_core::compaction_v2::protocol::read::Role;
    use broca_core::compaction_v2::protocol::view::{
        Edit, EditOp, InsertAt, InsertedMessage, View,
    };
    let steps = vec![text_step("a4", "Third."), text_step("a5", "Fourth.")];
    let side = pointer_session(steps).await;
    let mids = entry_mids(&side).await;
    // The first run applies its view and seals the message as it starts. The second one finds it
    // sealed, and applies a view that keeps the cut and replaces the summary.
    let summaries = ["What came before.", "It was a greeting."];
    for (at, (run, text)) in [("r3", "third"), ("r4", "fourth")].into_iter().enumerate() {
        let version = at as u64 + 1;
        let through = mids[&1].clone();
        let id = format!("summary-{version}");
        let summary = InsertedMessage::new(id, Role::User, vec![summaries[at].into()]);
        let insert = EditOp::Insert {
            at: InsertAt::Before(mids[&2].clone()),
            message: summary,
        };
        let edits = vec![
            Edit::new(1, EditOp::Cut { through }),
            Edit::new(version, insert),
        ];
        let view = View::seal(version, edits);
        let applied = side
            .compaction(Some("ck-mc"), "session.apply_view", json!({ "view": view }))
            .await;
        assert_eq!(applied, Ok(json!({"answer": "accepted"})), "{run}");

        let call = side.provider.calls().len();
        let plan = Some(planned("plan-1", None));
        side.send_request(run, owned(text), plan).await;
        side.settled(run).await;
        side.assert_completed(run).await;
        let shown: Vec<String> = side.sent()[call]
            .prompt
            .iter()
            .flat_map(|message| &message.content)
            .filter_map(|block| match block {
                broca_protocol::content::ContentBlock::Text { text } => Some(text.to_string()),
                _ => None,
            })
            .collect();
        let has = |part: &str| shown.iter().any(|text| text.contains(part));
        assert!(has(summaries[at]), "{run}: {shown:?}");
        assert!(!has(summaries[1 - at]), "{run}: {shown:?}");
        assert!(has("Done.") && has(text), "{run}: {shown:?}");
        assert!(!has("first"), "{run}: {shown:?}");
    }
    let runtime = side.registry.store_runtime().unwrap();
    let stored = runtime.current_view(&side.key).await.unwrap().unwrap();
    let window = stored.conversation.window_start();
    assert_eq!(chat_start::ordinal(window), 2, "only one message is sealed");

    // More entries than an actor reads from storage itself.
    let request = StoreReadRequest::Entries {
        from: chat_start::asked_ordinal(1),
        limit: 33,
    };
    let actor = side.registry.open_handle(&side.key).expect("an open actor");
    let (reply, answer) = tokio::sync::oneshot::channel();
    let command = crate::actor::LineageCmd::StoreRead {
        request: Box::new(request),
        reply,
    };
    assert!(actor.send(command).await.is_ok());
    assert!(matches!(
        answer.await.unwrap(),
        crate::store_reads::StoreReadOutcome::Stored { .. }
    ));

    // The actor closes after a minute with nothing to do.
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(60)).await;
    tokio::time::resume();
    closed(&side).await;
    assert_eq!(runtime.parked_pages().memory().held.entries, 1);

    let (mid, part, _) = numbered_part(&side, 2).await;
    let order = pointer_order(json!(["tool_result"]), &mid, &part);
    WHOLE_READS.with(|reads| reads.set(0));
    let sent = side.send_ordered("t1", untexted(), order).await;
    assert!(matches!(sent, SendOutcome::Pending { .. }), "{sent:?}");
    assert_eq!(WHOLE_READS.with(std::cell::Cell::get), 0);
}
