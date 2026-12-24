//! Runs tests on a chat that begins at a later message number.
//!
//! A session can continue a chat whose older messages another session holds. Its first message
//! then has a number above 1 and its part numbers go on from the older messages', and nothing
//! else about its runs may differ: what a run sends, records and asks its compaction provider is
//! what the same run does in a chat that begins at 1, with those numbers moved.
//!
//! So a test run through [`at_each_start`] runs once more with its sessions beginning at [`START`]
//! ([`create`]). Each value it pins or compares then has its numbers moved back first
//! ([`request`], [`value`]), and each number it asks for is moved there ([`asked`]), so it is held
//! against the same recorded expectations. A number that was not moved makes a value differ from
//! them, or is too small to move back, which panics.
//!
//! The run loop's comparisons and `broca-module`'s tests of its reads both use this file.

use std::cell::RefCell;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use broca_core::compaction_v2::protocol::read::Entry;
use broca_protocol::request::CallOptions;
use broca_session_store::backend::SessionAddr;
use broca_session_store::fold::conversation::Conversation;
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::session::{Session, SessionError};
use serde_json::{json, Value};

/// The number of the chat's first message here, and the highest part number before it. The part
/// numbers stay below 1,000: each then takes as many tokens as a number of one digit, so the
/// token counts a comparison pins stay as they are. In a longer chat ([`LONG`]) the text the
/// model is shown is a little longer, and so are the counts of it.
pub(super) const START: Start = Start {
    first: 1_401,
    tag_before: 400,
};

/// Where a chat with thousands of numbered parts before its first message begins.
pub(super) const LONG: Start = Start {
    first: 1_401,
    tag_before: 9_311,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Start {
    pub(super) first: u64,
    pub(super) tag_before: u64,
}

pub(super) const AT_ONE: Start = Start {
    first: 1,
    tag_before: 0,
};

tokio::task_local! {
    static CHAT_START: Start;
    static MOVED: ();
    static ALONE: ();
}

/// Where the chats of the comparison running in this task begin.
pub(super) fn current() -> Start {
    CHAT_START.try_with(|start| *start).unwrap_or(AT_ONE)
}

std::thread_local! {
    /// The values a comparison saw at message 1 that a later start changes by more than moving
    /// them, in the order they were seen (see [`seen_at_one`]).
    static SEEN: RefCell<VecDeque<(String, u64)>> = const { RefCell::new(VecDeque::new()) };
    /// The digests of compaction entries a comparison saw at message 1, in the order it saw
    /// them, and the one each digest at a later start stood in the place of. An entry's digest
    /// covers its part numbers, so it can't be moved, only recognised.
    static DIGESTS: RefCell<(VecDeque<String>, HashMap<String, String>)> = RefCell::default();
}

/// Runs `body` with its chats beginning at message 1 and again with them beginning at [`START`].
/// What the second run pins, its numbers moved back, must be what the first one pinned.
pub(super) async fn at_each_start<F: std::future::Future<Output = ()>>(body: impl Fn() -> F) {
    SEEN.take();
    DIGESTS.take();
    let checked = broca_test_support::pins::checked();
    // A test's future is large; kept on the heap, the test thread's stack holds it.
    Box::pin(body()).await;
    broca_test_support::pins::repeat_from(checked);
    CHAT_START.scope(START, Box::pin(body())).await;
    broca_test_support::pins::repeated();
}

/// Runs `body` only with its chats beginning at [`START`], so there is no run at message 1 to
/// compare with.
pub(super) async fn at_later_start<F: std::future::Future>(body: F) -> F::Output {
    beginning_at(START, body).await
}

/// [`at_later_start`], beginning at `start`.
pub(super) async fn beginning_at<F: std::future::Future>(start: Start, body: F) -> F::Output {
    let body = ALONE.scope((), Box::pin(body));
    CHAT_START.scope(start, body).await
}

/// Runs `body` with every number left as it is, for a value whose numbers were moved back
/// before.
pub(super) async fn moved_already<F: std::future::Future>(body: F) -> F::Output {
    MOVED.scope((), body).await
}

/// Keeps `number`, `key`'s value in the run at message 1, for [`seen_at_one`].
fn saw(key: &str, number: u64) {
    SEEN.with_borrow_mut(|seen| seen.push_back((key.to_owned(), number)));
}

/// A highest number so far that isn't shown (see [`seen_at_one`]), as the run at message 1 had
/// it.
fn unshown(key: &str, number: u64) -> u64 {
    if later() {
        seen_at_one(key, back(number, current().tag_before, key))
    } else {
        saw(key, number);
        number
    }
}

/// The value the run at message 1 had in the place of `moved`, `key`'s value with its number
/// already moved back, after checking that it is one a later start may change to `moved`:
///
/// - The size of a request, or of its texts, grows with the length of the numbers shown in it.
/// - The highest number so far, as a run or message keeps it that shows none. A session that
///   starts its chat keeps the highest one shown there, or 0. One that continues a chat always
///   keeps the highest number any part has, shown or not.
fn seen_at_one(key: &str, moved: u64) -> u64 {
    if ALONE.try_with(|()| ()).is_ok() {
        return moved;
    }
    let (at, before) = SEEN
        .with_borrow_mut(VecDeque::pop_front)
        .expect("the run at message 1 had as many values");
    assert_eq!(at, key, "the run at message 1 had another value here");
    let most = match key {
        "tag_base" | "base" | "checkpoint" => u64::MAX,
        _ => before + 64,
    };
    let allowed = (before..=most).contains(&moved);
    assert!(allowed, "{key} is {before} at message 1 and {moved} here");
    before
}

/// `Session::create`, for a chat that begins where this comparison's chats do.
pub(super) async fn create<B: broca_session_store::backend::SessionBackend>(
    backend: B,
    addr: SessionAddr,
    triple: SessionTriple,
    deployment: &DeploymentKey,
    appends_in_conversation: bool,
) -> Result<Session<B>, SessionError> {
    let Start { first, tag_before } = current();
    let appends = appends_in_conversation;
    if current() == AT_ONE {
        return Box::pin(Session::create(backend, addr, triple, deployment, appends)).await;
    }
    Box::pin(Session::create_at_ordinal(
        backend, addr, triple, deployment, appends, first, tag_before,
    ))
    .await
}

/// Whether this comparison's chats begin later than at message 1.
pub(super) fn later() -> bool {
    current() != AT_ONE
}

/// The fold of a session created by [`create`], before its first record.
pub(super) fn conversation() -> Conversation {
    if current() == AT_ONE {
        return Conversation::new(false);
    }
    let mut session =
        broca_session_store::fold::conversation::SessionFacts::from_message(current().first);
    session.archive = true;
    Conversation::starting(false, session)
}

/// The number a chat that begins at 1 gives the message this comparison's chat numbers
/// `ordinal`.
pub(super) fn ordinal(ordinal: u64) -> u64 {
    back(ordinal, current().first - 1, "a message's number")
}

/// The number this comparison's chat gives the message a chat that begins at 1 numbers
/// `ordinal`.
pub(super) fn asked_ordinal(ordinal: u64) -> u64 {
    ordinal + current().first - 1
}

/// The part number a chat that begins at 1 has in the place of `tag`.
pub(super) fn tag(tag: u64) -> u64 {
    back(tag, current().tag_before, "a part number")
}

/// A request's parameters, written for a chat that begins at 1, with the message and part
/// numbers they name moved to where this comparison's chat has them.
pub(super) fn asked(mut params: Value) -> Value {
    fn walk(value: &mut Value) {
        match value {
            Value::Object(members) => {
                for (key, member) in members.iter_mut() {
                    match (key.as_str(), member.as_u64()) {
                        (
                            "ordinal" | "from_ordinal" | "before_ordinal" | "after_ordinal",
                            Some(number),
                        ) => *member = json!(asked_ordinal(number)),
                        ("tag", Some(number)) => *member = json!(number + current().tag_before),
                        ("tags", None) => {
                            for tag in member.as_array_mut().into_iter().flatten() {
                                *tag = json!(tag.as_u64().unwrap() + current().tag_before);
                            }
                        }
                        _ => walk(member),
                    }
                }
            }
            Value::Array(items) => items.iter_mut().for_each(walk),
            _ => {}
        }
    }
    walk(&mut params);
    params
}

/// Text a scripted model writes with part numbers in it, as a model copies the ones it was
/// shown, moved to where this comparison's chat has them.
pub(super) fn written(held: &str) -> String {
    text(held, |number| number + current().tag_before)
}

/// `entries` with their numbers moved back, and each digest checked against its entry's parts.
pub(super) fn entries(entries: &[Entry]) -> Vec<Entry> {
    let moved = value(serde_json::to_value(entries).expect("entries serialize"));
    let moved: Vec<Entry> = serde_json::from_value(moved).expect("moved entries read back");
    for entry in &moved {
        let digest = broca_core::compaction_v2::protocol::read::entry_digest(
            entry.role.clone(),
            entry.notice.as_ref(),
            &entry.parts,
        );
        assert_eq!(entry.digest, digest, "the digest covers the entry's parts");
    }
    moved
}

/// The digest the comparison at message 1 had where this one has `digest`: always the same one
/// for the same digest.
fn digest_at_one(digest: &str) -> String {
    DIGESTS.with_borrow_mut(|(seen, known)| {
        if ALONE.try_with(|()| ()).is_ok() {
            return digest.to_owned();
        }
        if !later() {
            seen.push_back(digest.to_owned());
            return digest.to_owned();
        }
        let before = seen
            .pop_front()
            .expect("the run at message 1 had as many entries");
        let known = known.entry(digest.to_owned()).or_insert(before.clone());
        assert_eq!(*known, before, "one digest is of entries that differed");
        before
    })
}

fn back(number: u64, by: u64, what: &str) -> u64 {
    number
        .checked_sub(by)
        .unwrap_or_else(|| panic!("{what} {number} was not moved with its chat"))
}

/// `text` with each part number the model is shown in it (`§N§`) as `moved` gives it.
fn text(text: &str, moved: impl Fn(u64) -> u64) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(at) = rest.find('§') {
        let (before, after) = rest.split_at(at + '§'.len_utf8());
        out.push_str(before);
        rest = after;
        let digits = rest.len() - rest.trim_start_matches(|c: char| c.is_ascii_digit()).len();
        if let (Ok(number), true) = (rest[..digits].parse(), rest[digits..].starts_with('§')) {
            out.push_str(&moved(number).to_string());
            out.push('§');
            rest = &rest[digits + '§'.len_utf8()..];
        }
    }
    out.push_str(rest);
    out
}

/// A record, entry or provider call as JSON, with its numbers moved back.
pub(super) fn value(mut moved: Value) -> Value {
    if MOVED.try_with(|()| ()).is_err() {
        walk(&mut moved);
    }
    moved
}

fn walk(value: &mut Value) {
    match value {
        Value::Object(members) => {
            // The numbers a run starts above. A run that shows none never uses it.
            let numbered = members.get("render_tags").and_then(Value::as_bool);
            let shows = numbered == Some(true);
            if let (false, Some(computed)) = (shows, members.get_mut("computed_tags")) {
                if let Some(number) = computed["checkpoint"].as_u64() {
                    computed["checkpoint"] = json!(unshown("checkpoint", number));
                }
            }
            let entry = members.contains_key("mid");
            for (key, member) in members.iter_mut() {
                if let ("digest", true, Value::String(digest)) = (key.as_str(), entry, &*member) {
                    *member = json!(digest_at_one(digest));
                    continue;
                }
                if key == "computed_tags" && !shows {
                    continue;
                }
                if let ("request_tokens" | "size" | "tag_base", Some(number)) =
                    (key.as_str(), member.as_u64())
                {
                    *member = json!(match (key.as_str(), later()) {
                        ("tag_base", _) => unshown(key, number),
                        (_, false) => {
                            saw(key, number);
                            number
                        }
                        (_, true) => seen_at_one(key, number),
                    });
                    continue;
                }
                if let ("runner_tag_base", Some(false), Some(number)) =
                    (key.as_str(), numbered, member.as_u64())
                {
                    *member = json!(unshown(key, number));
                    continue;
                }
                // A chat that no view cuts starts at 1, wherever its session does.
                if key == "first_ordinal" && member.as_u64() == Some(1) {
                    continue;
                }
                let by = match key.as_str() {
                    // `entry` is a number only in a move list, whose rows name what they became.
                    "ordinal" | "entry" | "first_kept_ordinal" | "first_ordinal"
                    | "last_ordinal" | "through_ordinal" | "result_ordinal" | "from_ordinal"
                    | "next_from_ordinal" | "next_after" | "next_after_ordinal" | "anchor" => {
                        current().first - 1
                    }
                    "tag" | "runner_tag_base" | "checkpoint" | "tag_high" | "tag_floor"
                    | "tag_checkpoint" => current().tag_before,
                    "shown_tags" => {
                        for range in member.as_array_mut().into_iter().flatten() {
                            for end in ["first", "last"] {
                                let number = range[end].as_u64().expect("a range of numbers");
                                range[end] = json!(back(number, current().tag_before, end));
                            }
                        }
                        continue;
                    }
                    _ => {
                        walk(member);
                        continue;
                    }
                };
                match member.as_u64() {
                    Some(number) => *member = json!(back(number, by, key)),
                    None => walk(member),
                }
            }
        }
        Value::Array(items) => items.iter_mut().for_each(walk),
        Value::String(held) if block_position(held).is_some() => {
            let (position, block) = block_position(held).expect("checked");
            let position = back(position, current().first - 1, "a block's message");
            *held = format!("m{position}#{block}");
        }
        Value::String(held) if current() != AT_ONE && held.contains('§') => {
            *held = text(held, tag)
        }
        _ => {}
    }
}

/// A block id made of its message's position and its own (`m<position>#<block>`).
fn block_position(id: &str) -> Option<(u64, &str)> {
    let (position, block) = id.strip_prefix('m')?.split_once('#')?;
    block.parse::<u64>().ok()?;
    Some((position.parse().ok()?, block))
}

/// The number before the first part of a message that shows the model none. It goes into no
/// request, so two chats may differ in it (see [`seen_at_one`]).
fn unshown_base(tags: Option<&broca_protocol::tags::PartTags>) -> Option<u64> {
    tags?
        .computed
        .filter(|computed| !computed.render)
        .map(|computed| computed.base)
}

/// `request` with the numbers of its chat moved back: each message's position and part numbers,
/// the numbers shown in its text, and where its runs start.
pub(super) fn request(mut request: CallOptions) -> CallOptions {
    if current() == AT_ONE {
        for message in &request.prompt {
            if let Some(base) = unshown_base(message.part_tags()) {
                saw("base", base);
            }
        }
        return request;
    }
    let first = current().first - 1;
    let position = |at: usize| back(at as u64, first, "a run's position") as usize;
    for message in &mut request.prompt {
        message.ordinal = message
            .ordinal
            .map(|at| back(at, first, "a message's position"));
        if let Some(tags) = message.part_tags() {
            let mut tags = tags.clone();
            for tag in tags.parts.iter_mut().flatten() {
                *tag = back(*tag, current().tag_before, "a part's number");
            }
            if let Some(base) = unshown_base(Some(&tags)) {
                // A prompt that shows no numbers may count its messages from 0.
                let base = match base {
                    0 => seen_at_one("base", 0),
                    base => unshown("base", base),
                };
                tags.computed.as_mut().expect("computed tags").base = base;
            } else if let Some(computed) = &mut tags.computed {
                computed.base = back(computed.base, current().tag_before, "a message's tag base");
            }
            let rendered = message.tags.is_rendered();
            message.set_tags(Some(Arc::new(tags)));
            if rendered {
                // The text already shows its numbers: only the mark that it does is put back.
                let content = std::mem::take(&mut message.content);
                broca_protocol::tags::render_tags_into(
                    std::slice::from_mut(message),
                    Default::default(),
                );
                message.content = content;
            }
        }
        for block in &mut message.content {
            if format!("{block:?}").contains('§') {
                let moved = value(serde_json::to_value(&*block).expect("a block serializes"));
                *block = serde_json::from_value(moved).expect("a moved block reads back");
            }
        }
    }
    let mut history = (*request.render_episodes).clone();
    for episode in &mut history.episodes {
        episode.prompt_start = position(episode.prompt_start);
        episode.first_user = episode.first_user.map(position);
    }
    for boundary in [
        &mut history.signed_floor,
        &mut history.compaction_prefix_len,
    ] {
        *boundary = boundary.map(|at| back(at, first, "a boundary"));
    }
    request.render_episodes = Arc::new(history);
    request
}
