//! The check of `EntryFacts::imported_display`: the display facts of a message sealed from another
//! runner that no other stored field holds.
//!
//! The value is one JSON object whose members form a closed list ([`Member`]). Everything it may
//! say is stated here and nowhere else: a member this file doesn't know is refused at every depth,
//! so nothing is stored that a reader would later leave out without a word. The nested objects are
//! those of the runner contract (`RunAttribution`, `RunnerEntry`, `HostPart`, `HostFrame`,
//! `PartOrder`, `ModelFallback`, `JoinedSend`); their rules are written out here because the contract's own
//! types skip members they don't know when they decode.
//!
//! [`check`] takes the caller's text rather than a parsed value: a parsed JSON object has already
//! lost a member that was written twice.
//!
//! Two rules need more than the value and its message. [`check_own_send`] compares the list of
//! joined sends with the message's other facts. How `part_numbers` continue the numbering that
//! `EntryFacts::tag_base` stands for depends on the messages before this one, and is left to the
//! writer.

use std::cell::Cell;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::ops::Range;

use broca_protocol::content::{ContentBlock, Message, Role};
use broca_protocol::json::Json;
use broca_protocol::tags::compaction::{numbered_parts_of, NumberingKind};
use serde::de::{DeserializeSeed, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Value};

use crate::record::{EntryFacts, RideNotice, TurnFacts, Unanswered};

/// The most bytes a stored `imported_display` takes, measured on its canonical text.
pub const MAX_BYTES: usize = 1 << 20;

/// The most items any array in it holds.
pub const MAX_ITEMS: usize = 65_535;

/// The most bytes a file's name in it holds.
pub const MAX_FILE_NAME_BYTES: usize = 1024;

/// How a riding notice went out when `notice_modes` says nothing about it.
const DEFAULT_NOTICE_MODE: &str = "tool_result";

macro_rules! members {
    ($($(#[$doc:meta])* $variant:ident => $name:literal,)+) => {
        /// The members an `imported_display` can have.
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        pub enum Member {
            $($(#[$doc])* $variant,)+
        }

        impl Member {
            pub const ALL: &'static [Member] = &[$(Member::$variant,)+];

            /// The member's name in the JSON object.
            pub fn as_str(self) -> &'static str {
                match self {
                    $(Member::$variant => $name,)+
                }
            }
        }
    };
}

members! {
    /// When the source's host finished the message, in Unix milliseconds.
    CompletedAt => "completed_at",
    /// The key of every block: its position, as a canonical decimal string.
    PartKeys => "part_keys",
    /// The run that wrote the message at its source. Shown, never looked up.
    Run => "run",
    /// The source's runner wrote the message itself.
    RunnerEntry => "runner_entry",
    /// The id under which the source streamed the message before its host named it. Shown, never
    /// looked up in place of the message's id.
    LiveId => "live_id",
    /// `false`: the source never listed the message to a person.
    Listed => "listed",
    /// The blocks the source's host left out of its model requests.
    Omitted => "omitted",
    /// The blocks that never belonged to the message: thinking that its runner only showed beside
    /// the reply. An omitted block, in contrast, does belong to it.
    LeftOut => "left_out",
    /// Each block's part number, or null for a block without one.
    PartNumbers => "part_numbers",
    /// `true`: the message's part numbers can't be established.
    NumbersUnknown => "numbers_unknown",
    /// The blocks the source's host wrote, not the person or the model.
    HostParts => "host_parts",
    /// The host's fixed text around a person's words in a text block.
    HostFrames => "host_frames",
    /// The sends that the source's host wrote into this one message: which bytes of its texts are
    /// whose words.
    JoinedSends => "joined_sends",
    /// The order each block was announced in while the reply was live.
    PartOrders => "part_orders",
    /// The model that answered in place of the requested one.
    ModelFallback => "model_fallback",
    /// How each of the message's riding notices went to the model, or null for one that went out
    /// with the tool result it rode on.
    NoticeModes => "notice_modes",
    /// The names of the message's attached files. Shown, never opened as a path.
    FileNames => "file_names",
    /// What the message's calls and results say beyond their blocks and `TurnFacts`.
    Tools => "tools",
}

impl Member {
    fn from_name(name: &str) -> Option<Self> {
        Self::ALL.iter().copied().find(|m| m.as_str() == name)
    }
}

/// Why a value was refused. It names members of the closed list and block positions only, never
/// anything the caller wrote, so it is safe to log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ImportedDisplayError {
    /// The member at fault, or `None` for a problem of the whole object.
    pub member: Option<Member>,
    /// The nested member at fault, when the problem is one inside `member`.
    pub field: Option<&'static str>,
    /// The position of the block it is about, when it is about one.
    pub block: Option<usize>,
    pub problem: Problem,
}

/// What is wrong.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Problem {
    /// The text isn't one JSON value.
    NotJson,
    /// The value isn't an object, or it is an empty one.
    NotAnObject,
    /// The canonical text is longer than [`MAX_BYTES`].
    TooLarge,
    /// An object has two members of the same name.
    DuplicateMember,
    /// An object has a member that isn't in the list.
    UnknownMember,
    /// A required member is absent.
    MissingMember,
    /// The value has another type or a value the member doesn't take.
    BadValue,
    /// The array holds nothing, or only nulls that say nothing, which says the same as leaving the member out.
    Empty,
    /// The array holds one item where only several say anything.
    TooFew,
    /// The array holds more than [`MAX_ITEMS`] items.
    TooMany,
    /// The array doesn't have one item for each block it must cover.
    WrongLength,
    /// The message has no block at the position named.
    NoSuchBlock,
    /// The block at the position named is of another kind than the member is about.
    WrongBlock,
    /// Two items name the same block.
    Repeated,
    /// The items aren't in ascending order.
    NotAscending,
    /// Two items name the same bytes of a text.
    Overlap,
    /// The member isn't allowed on a message of this role.
    WrongRole,
    /// The value contradicts another member, or the call's `TurnFacts`.
    Contradiction,
}

impl fmt::Display for ImportedDisplayError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("imported_display")?;
        if let Some(member) = self.member {
            write!(f, ".{}", member.as_str())?;
        }
        if let Some(field) = self.field {
            write!(f, ".{field}")?;
        }
        if let Some(block) = self.block {
            write!(f, " at block {block}")?;
        }
        f.write_str(match self.problem {
            Problem::NotJson => ": not one JSON value",
            Problem::NotAnObject => ": not an object with members",
            Problem::TooLarge => ": longer than 1 MiB",
            Problem::DuplicateMember => ": a member is written twice",
            Problem::UnknownMember => ": a member isn't in the list",
            Problem::MissingMember => ": a required member is absent",
            Problem::BadValue => ": a value the member doesn't take",
            Problem::Empty => ": an empty list",
            Problem::TooFew => ": fewer than two items",
            Problem::TooMany => ": more than 65,535 items",
            Problem::WrongLength => ": not one item for each block",
            Problem::NoSuchBlock => ": the message has no such block",
            Problem::WrongBlock => ": the block is of another kind",
            Problem::Repeated => ": a block is named twice",
            Problem::NotAscending => ": not in ascending order",
            Problem::Overlap => ": two ranges overlap",
            Problem::WrongRole => ": not allowed on a message of this role",
            Problem::Contradiction => ": contradicts another stored fact",
        })
    }
}

impl std::error::Error for ImportedDisplayError {}

type Checked<T = ()> = Result<T, ImportedDisplayError>;

/// Checks `text` as the `imported_display` of `message` and returns the value to store. `turn` has
/// the facts of the message's calls, `notices` the notices its `EntryFacts` hold.
///
/// A writer that already holds a [`Json`] passes its text: the check is the same, except that a
/// member written twice was lost when that value was built.
pub fn check(
    text: &str,
    message: &Message,
    turn: Option<&TurnFacts>,
    notices: &[RideNotice],
) -> Checked<Json> {
    refuse_duplicates(text)?;
    let value: Value = serde_json::from_str(text).map_err(|_| whole(Problem::NotJson))?;
    let members = value
        .as_object()
        .filter(|members| !members.is_empty())
        .ok_or(whole(Problem::NotAnObject))?;
    let json = Json::from_value(&value);
    if json.text().len() > MAX_BYTES {
        return Err(whole(Problem::TooLarge));
    }
    let row = Row {
        role: message.role,
        blocks: &message.content,
        turn,
        notices: notices.len(),
        members,
    };
    for (name, value) in members {
        let member = Member::from_name(name).ok_or(whole(Problem::UnknownMember))?;
        row.member(At::new(member), value)?;
    }
    Ok(json)
}

fn whole(problem: Problem) -> ImportedDisplayError {
    ImportedDisplayError {
        member: None,
        field: None,
        block: None,
        problem,
    }
}

/// Whether `display`, a checked value, has a member that a build which knows only the first version
/// of an archive's format (`SEALED_IMPORT_FEATURE`) can't read.
pub(crate) fn needs_second_version(display: &Json) -> bool {
    [Member::LeftOut, Member::JoinedSends, Member::LiveId]
        .into_iter()
        .any(|member| get(display, member).is_some())
}

/// The value of `member` in `display`, a checked value. Most rows don't have the rarer members' names
/// anywhere, and then the value isn't parsed.
pub fn get(display: &Json, member: Member) -> Option<Value> {
    let name = member.as_str();
    if !display.text().contains(name) {
        return None;
    }
    display.parse().get(name).cloned()
}

/// Checks that a message with a list of joined sends names one of them itself, in its own sender,
/// ids and marks. A reader that doesn't know the list shows the whole message as that send, so it
/// must be one that exists.
pub fn check_own_send(facts: &EntryFacts) -> Checked {
    let display = facts.imported_display.as_deref();
    let Some(Value::Array(items)) = display.and_then(|value| get(value, Member::JoinedSends))
    else {
        return Ok(());
    };
    let mark = |name: &str| {
        facts
            .marks
            .as_ref()
            .and_then(|marks| marks.get(name))
            .cloned()
    };
    let own = [
        ("sender", facts.sender.as_deref().map(Value::from)),
        ("send_id", facts.send_id.as_deref().map(Value::from)),
        (
            "client_message_id",
            facts.client_message_id.as_deref().map(Value::from),
        ),
        ("notice", mark("notice").filter(|mark| *mark == true)),
        ("speaks_for", mark("speaks_for")),
    ];
    let is_own = |item: &Value| {
        own.iter()
            .all(|(name, own)| item.get(*name) == own.as_ref())
    };
    if items.iter().any(is_own) {
        Ok(())
    } else {
        At::new(Member::JoinedSends).refuse(Problem::Contradiction)
    }
}

/// One of the sends that a host wrote into one stored message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JoinedSend {
    /// The block whose text holds the send's words, and their bytes in it.
    pub block: usize,
    pub words: Range<usize>,
    pub sender: String,
    /// The id that the sender's app gave the message.
    pub client_message_id: Option<String>,
}

impl JoinedSend {
    /// The send's words in `message`, the one that holds it.
    pub fn words_in<'m>(&self, message: &'m Message) -> Option<&'m str> {
        text_of(message.content.get(self.block)?)?.get(self.words.clone())
    }
}

/// The sends that the message of `facts` holds, in the order of their words. Empty for a message
/// that is one send or none.
pub fn joined_sends(facts: &EntryFacts) -> Vec<JoinedSend> {
    let display = facts.imported_display.as_deref();
    let Some(Value::Array(items)) = display.and_then(|value| get(value, Member::JoinedSends))
    else {
        return Vec::new();
    };
    let words = |item: &Value, name: &str| item[name].as_str().map(str::to_owned);
    let sends = items.iter().map(|item| {
        Some(JoinedSend {
            block: position(&item["part"])? as usize,
            words: offset(&item["start"])?..offset(&item["end"])?,
            sender: words(item, "sender")?,
            client_message_id: words(item, "client_message_id"),
        })
    });
    // The values were checked before they were stored.
    sends.flatten().collect()
}

/// The place in the value that is being checked.
#[derive(Clone, Copy)]
struct At {
    member: Member,
    field: Option<&'static str>,
    block: Option<usize>,
}

impl At {
    fn new(member: Member) -> Self {
        Self {
            member,
            field: None,
            block: None,
        }
    }

    fn field(self, field: &'static str) -> Self {
        Self {
            field: Some(field),
            ..self
        }
    }

    fn block(self, block: usize) -> Self {
        Self {
            block: Some(block),
            ..self
        }
    }

    fn error(self, problem: Problem) -> ImportedDisplayError {
        ImportedDisplayError {
            member: Some(self.member),
            field: self.field,
            block: self.block,
            problem,
        }
    }

    fn refuse(self, problem: Problem) -> Checked {
        Err(self.error(problem))
    }

    /// `value` as an array of at most [`MAX_ITEMS`] items.
    fn array(self, value: &Value) -> Checked<&[Value]> {
        let items = value.as_array().ok_or(self.error(Problem::BadValue))?;
        if items.len() > MAX_ITEMS {
            return Err(self.error(Problem::TooMany));
        }
        Ok(items)
    }

    /// [`Self::array`], for a list that says nothing when it is empty.
    fn list(self, value: &Value) -> Checked<&[Value]> {
        let items = self.array(value)?;
        if items.is_empty() {
            return Err(self.error(Problem::Empty));
        }
        Ok(items)
    }

    /// `value` as an object with no member outside `allowed`.
    fn object<'v>(self, value: &'v Value, allowed: &[&str]) -> Checked<&'v Map<String, Value>> {
        let object = value.as_object().ok_or(self.error(Problem::BadValue))?;
        if object.keys().any(|name| !allowed.contains(&name.as_str())) {
            return Err(self.error(Problem::UnknownMember));
        }
        Ok(object)
    }

    /// The required member `name` of `object`, as `read` takes it.
    fn required<'v, T>(
        self,
        object: &'v Map<String, Value>,
        name: &'static str,
        read: impl Fn(&'v Value) -> Option<T>,
    ) -> Checked<T> {
        self.optional(object, name, read)?
            .ok_or(self.field(name).error(Problem::MissingMember))
    }

    /// The optional member `name` of `object`, as `read` takes it. A null is a value no member
    /// takes, not an absent member.
    fn optional<'v, T>(
        self,
        object: &'v Map<String, Value>,
        name: &'static str,
        read: impl Fn(&'v Value) -> Option<T>,
    ) -> Checked<Option<T>> {
        object
            .get(name)
            .map(|value| read(value).ok_or(self.field(name).error(Problem::BadValue)))
            .transpose()
    }
}

/// The message the value belongs to.
struct Row<'a> {
    role: Role,
    blocks: &'a [ContentBlock],
    turn: Option<&'a TurnFacts>,
    /// How many notices rode on the message's results.
    notices: usize,
    /// Every member of the value, for the rules that tie two of them together.
    members: &'a Map<String, Value>,
}

impl Row<'_> {
    fn member(&self, at: At, value: &Value) -> Checked {
        let is = |wanted: bool| {
            if wanted {
                Ok(())
            } else {
                at.refuse(Problem::BadValue)
            }
        };
        match at.member {
            Member::CompletedAt => is(value.is_u64()),
            Member::Listed => is(value == &Value::Bool(false)),
            Member::NumbersUnknown => is(value == &Value::Bool(true)),
            Member::PartKeys => self.part_keys(at, value),
            Member::Run => {
                let run = at.object(value, &["run_id", "episode", "final"])?;
                at.required(run, "run_id", Value::as_str)?;
                at.required(run, "episode", Value::as_str)?;
                at.required(run, "final", Value::as_bool)?;
                Ok(())
            }
            Member::RunnerEntry => {
                let entry = at.object(value, &["code"])?;
                at.required(entry, "code", code)?;
                Ok(())
            }
            Member::LiveId => is(value.as_str().is_some_and(|id| {
                (1..=128).contains(&id.len()) && id.bytes().all(|b| (0x21..=0x7e).contains(&b))
            })),
            Member::Omitted => {
                let mut seen = HashSet::new();
                for item in at.list(value)? {
                    let block =
                        self.block(at, position(item).ok_or(at.error(Problem::BadValue))?)?;
                    if !seen.insert(block) {
                        return at.block(block).refuse(Problem::Repeated);
                    }
                }
                Ok(())
            }
            Member::LeftOut => self.left_out(at, value),
            Member::PartNumbers => self.part_numbers(at, value),
            Member::HostParts => self.host_parts(at, value),
            Member::HostFrames => self.host_frames(at, value),
            Member::JoinedSends => self.joined_sends(at, value),
            Member::PartOrders => self.part_orders(at, value),
            Member::ModelFallback => self.model_fallback(at, value),
            Member::NoticeModes => {
                let modes = at.list(value)?;
                if modes.len() != self.notices {
                    return at.refuse(Problem::WrongLength);
                }
                let named = |mode: &Value| code(mode).is_some_and(|m| m != DEFAULT_NOTICE_MODE);
                if modes.iter().all(Value::is_null) {
                    return at.refuse(Problem::Empty);
                }
                is(modes.iter().all(|mode| mode.is_null() || named(mode)))
            }
            Member::FileNames => {
                let mut last = None;
                for item in at.list(value)? {
                    let item = at.object(item, &["part", "name"])?;
                    let block = self.block(at, at.required(item, "part", position)?)?;
                    let at = at.block(block);
                    ascending(at, &mut last, block)?;
                    if !matches!(self.blocks[block], ContentBlock::Media(_)) {
                        return at.refuse(Problem::WrongBlock);
                    }
                    at.required(item, "name", |value| {
                        nonempty(value).filter(|name| name.len() <= MAX_FILE_NAME_BYTES)
                    })?;
                }
                Ok(())
            }
            Member::Tools => self.tools(at, value),
        }
    }

    /// `position` as an index of the message's blocks.
    fn block(&self, at: At, position: u32) -> Checked<usize> {
        let block = position as usize;
        if block >= self.blocks.len() {
            return Err(at.block(block).error(Problem::NoSuchBlock));
        }
        Ok(block)
    }

    /// The block whose key is `item`'s `part`.
    fn keyed_block(&self, at: At, item: &Map<String, Value>) -> Checked<usize> {
        let position = at.required(item, "part", |value| {
            let key = value.as_str()?;
            let position: u32 = key.parse().ok()?;
            // "07" and "+7" parse too, but only one spelling names a block.
            (position.to_string() == key).then_some(position)
        })?;
        self.block(at, position)
    }

    /// An assistant message holds a call's result right after the call. Its reader sees the two
    /// as one part, the call's.
    fn is_inline_result(&self, block: usize) -> bool {
        self.role == Role::Assistant && matches!(self.blocks[block], ContentBlock::ToolResult(_))
    }

    fn only_roles(&self, at: At, roles: &[Role]) -> Checked {
        if roles.contains(&self.role) {
            Ok(())
        } else {
            at.refuse(Problem::WrongRole)
        }
    }

    fn part_keys(&self, at: At, value: &Value) -> Checked {
        let keys = at.array(value)?;
        if keys.len() != self.blocks.len() {
            return at.refuse(Problem::WrongLength);
        }
        for (block, key) in keys.iter().enumerate() {
            if key.as_str() != Some(block.to_string().as_str()) {
                return at.block(block).refuse(Problem::BadValue);
            }
        }
        Ok(())
    }

    /// The blocks that `omitted` names.
    fn omitted(&self) -> HashSet<u64> {
        let omitted = self.members.get(Member::Omitted.as_str());
        let blocks = omitted.and_then(Value::as_array).into_iter().flatten();
        blocks.filter_map(Value::as_u64).collect()
    }

    /// Such a block is only words to show: a signature, a part number or the mark of an omitted
    /// block would say that it is a part of the message all the same.
    fn left_out(&self, at: At, value: &Value) -> Checked {
        self.only_roles(at, &[Role::Assistant])?;
        let omitted = self.omitted();
        let numbers = self.members.get(Member::PartNumbers.as_str());
        let mut last = None;
        for item in at.list(value)? {
            let block = self.block(at, position(item).ok_or(at.error(Problem::BadValue))?)?;
            let at = at.block(block);
            ascending(at, &mut last, block)?;
            let ContentBlock::Reasoning {
                signature: None, ..
            } = &self.blocks[block]
            else {
                return at.refuse(Problem::WrongBlock);
            };
            let number = numbers.and_then(|numbers| numbers.get(block));
            if number.is_some_and(|number| !number.is_null()) || omitted.contains(&(block as u64)) {
                return at.refuse(Problem::Contradiction);
            }
        }
        Ok(())
    }

    fn part_numbers(&self, at: At, value: &Value) -> Checked {
        let numbers = at.array(value)?;
        if numbers.len() != self.blocks.len() {
            return at.refuse(Problem::WrongLength);
        }
        let unknown = self.members.contains_key(Member::NumbersUnknown.as_str());
        let omitted = self.omitted();
        let mut last = 0;
        for (block, number) in numbers.iter().enumerate() {
            let at = at.block(block);
            if number.is_null() {
                continue;
            }
            let number = number
                .as_u64()
                .filter(|number| *number > 0)
                .ok_or(at.error(Problem::BadValue))?;
            if number <= last {
                return at.refuse(Problem::NotAscending);
            }
            last = number;
            if numbered_parts_of(self.role, [NumberingKind::of(&self.blocks[block])]) == 0 {
                return at.refuse(Problem::WrongBlock);
            }
            if unknown || omitted.contains(&(block as u64)) {
                return at.refuse(Problem::Contradiction);
            }
        }
        Ok(())
    }

    fn host_parts(&self, at: At, value: &Value) -> Checked {
        self.only_roles(at, &[Role::User, Role::Assistant])?;
        let mut last = None;
        for item in at.list(value)? {
            let item = at.object(item, &["part", "host_code"])?;
            let block = self.keyed_block(at, item)?;
            let at = at.block(block);
            ascending(at, &mut last, block)?;
            if self.is_inline_result(block) {
                return at.refuse(Problem::WrongBlock);
            }
            at.optional(item, "host_code", code)?;
        }
        Ok(())
    }

    fn host_frames(&self, at: At, value: &Value) -> Checked {
        self.only_roles(at, &[Role::User, Role::Assistant])?;
        let mut last = None;
        for item in at.list(value)? {
            let item = at.object(item, &["part", "code", "head_bytes", "tail_bytes"])?;
            let block = self.block(at, at.required(item, "part", position)?)?;
            let at = at.block(block);
            ascending(at, &mut last, block)?;
            at.required(item, "code", code)?;
            let head = at.required(item, "head_bytes", position)? as usize;
            let tail = at.required(item, "tail_bytes", position)? as usize;
            let text = text_of(&self.blocks[block]).ok_or(at.error(Problem::WrongBlock))?;
            // A reader cuts both off the text to show only the person's words.
            let framed = text.len().checked_sub(tail);
            if framed.and_then(|end| text.get(head..end)).is_none() {
                return at.refuse(Problem::Contradiction);
            }
        }
        Ok(())
    }

    /// A reader draws each item as a message of its own, so a wrong range would show one sender's
    /// words as another's.
    fn joined_sends(&self, at: At, value: &Value) -> Checked {
        self.only_roles(at, &[Role::User])?;
        let items = at.list(value)?;
        if items.len() < 2 {
            return at.refuse(Problem::TooFew);
        }
        let mut names = vec!["part", "start", "end", "sender", "send_id"];
        names.extend(["client_message_id", "speaks_for", "notice"]);
        let mut ranges: Vec<(usize, Range<usize>)> = Vec::with_capacity(items.len());
        for item in items {
            let item = at.object(item, &names)?;
            let block = self.block(at, at.required(item, "part", position)?)?;
            let at = at.block(block);
            let text = text_of(&self.blocks[block]).ok_or(at.error(Problem::WrongBlock))?;
            let start = at.required(item, "start", offset)?;
            let end = at.required(item, "end", offset)?;
            if start >= end {
                return at.field("end").refuse(Problem::BadValue);
            }
            if text.get(start..end).is_none() {
                return at.refuse(Problem::Contradiction);
            }
            if let Some((before, words)) = ranges.last() {
                if (block, start) < (*before, words.start) {
                    return at.refuse(Problem::NotAscending);
                }
                if block == *before && start < words.end {
                    return at.refuse(Problem::Overlap);
                }
            }
            ranges.push((block, start..end));
            at.required(item, "sender", nonempty)?;
            at.optional(item, "send_id", nonempty)?;
            at.optional(item, "client_message_id", |value| {
                nonempty(value).filter(|id| {
                    id.len() <= 64
                        && id
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
                })
            })?;
            at.optional(item, "notice", |value| {
                (value == &Value::Bool(true)).then_some(())
            })?;
            if let Some(speaker) = item.get("speaks_for") {
                let at = at.field("speaks_for");
                let speaker = at.object(speaker, &["agent_id", "name"])?;
                at.required(speaker, "agent_id", |value| printable(value, 128))?;
                at.optional(speaker, "name", |value| printable(value, 64))?;
            }
        }
        // The words inside a frame are one person's message, whole.
        let frames = self.members.get(Member::HostFrames.as_str());
        for frame in frames.and_then(Value::as_array).into_iter().flatten() {
            let named = [&frame["part"], &frame["head_bytes"], &frame["tail_bytes"]].map(offset);
            let [Some(part), Some(head), Some(tail)] = named else {
                continue;
            };
            let Some(text) = self.blocks.get(part).and_then(text_of) else {
                continue;
            };
            let words = head..text.len().saturating_sub(tail);
            let mut of_part = ranges.iter().filter(|(block, _)| *block == part);
            if of_part.next().map(|(_, range)| range) != Some(&words) || of_part.next().is_some() {
                return at.block(part).refuse(Problem::Contradiction);
            }
        }
        Ok(())
    }

    fn part_orders(&self, at: At, value: &Value) -> Checked {
        self.only_roles(at, &[Role::Assistant])?;
        let mut listed = (0..self.blocks.len()).filter(|block| !self.is_inline_result(*block));
        let mut last = None;
        for item in at.list(value)? {
            let item = at.object(item, &["part", "order"])?;
            let block = self.keyed_block(at, item)?;
            let at = at.block(block);
            if listed.next() != Some(block) {
                return at.refuse(Problem::WrongBlock);
            }
            let order = at.required(item, "order", position)?;
            ascending(at, &mut last, order as usize)?;
        }
        if listed.next().is_some() {
            return at.refuse(Problem::WrongLength);
        }
        Ok(())
    }

    fn model_fallback(&self, at: At, value: &Value) -> Checked {
        self.only_roles(at, &[Role::Assistant])?;
        let names = ["requested", "answered", "by", "category", "cause"];
        let fallback = at.object(value, &names)?;
        let requested = at.required(fallback, "requested", nonempty)?;
        let answered = at.required(fallback, "answered", nonempty)?;
        if requested == answered {
            return at.refuse(Problem::Contradiction);
        }
        let one_of = |names: &'static [&'static str]| {
            move |value: &Value| value.as_str().filter(|v| names.contains(v)).map(drop)
        };
        let by = at.optional(fallback, "by", one_of(&["client", "provider"]))?;
        let cause = at.optional(fallback, "cause", one_of(&["refused_here", "round"]))?;
        let category = at.optional(fallback, "category", |value| {
            word(value, |byte| matches!(byte, b'_' | b'-'))
        })?;
        // Who fell back and why come together, and a category only with them.
        if by.is_some() != cause.is_some() || (category.is_some() && by.is_none()) {
            return at.refuse(Problem::Contradiction);
        }
        Ok(())
    }

    /// Why each unanswered call has no answer from its tool, by the call's block.
    ///
    /// `TurnFacts` names a call by its model ID. A message may use one ID for several calls; its
    /// facts then list every call in block order, and only the position tells them apart.
    fn stored_reasons(&self) -> HashMap<usize, Unanswered> {
        let facts = self.turn.map_or(&[][..], |turn| &turn.calls);
        let calls: Vec<_> = self
            .blocks
            .iter()
            .enumerate()
            .filter_map(|(block, content)| match content {
                ContentBlock::ToolCall(call) => Some((block, &call.tool_call_id)),
                _ => None,
            })
            .collect();
        let by_id: HashMap<_, _> = facts
            .iter()
            .map(|fact| (&fact.tool_call_id, fact))
            .collect();
        let distinct: HashSet<_> = calls.iter().map(|(_, id)| id).collect();
        let repeated = distinct.len() < calls.len();
        calls
            .iter()
            .enumerate()
            .filter_map(|(index, (block, id))| {
                let fact = if repeated {
                    facts.get(index).filter(|fact| &fact.tool_call_id == *id)
                } else {
                    by_id.get(id).copied()
                };
                Some((*block, fact?.unanswered?))
            })
            .collect()
    }

    fn tools(&self, at: At, value: &Value) -> Checked {
        let is_tool = |block: &ContentBlock| {
            matches!(
                block,
                ContentBlock::ToolCall(_) | ContentBlock::ToolResult(_)
            )
        };
        if !self.blocks.iter().any(is_tool) {
            return at.refuse(Problem::NoSuchBlock);
        }
        const OF_A_CALL: [&str; 4] = ["name", "provider_executed", "indeterminate", "unanswered"];
        const OF_A_RESULT: &str = "output_format";
        let mut names = vec!["part", OF_A_RESULT];
        names.extend(OF_A_CALL);
        let stored = self.stored_reasons();
        let mut seen = HashSet::new();
        for item in at.list(value)? {
            let item = at.object(item, &names)?;
            let block = self.block(at, at.required(item, "part", position)?)?;
            let at = at.block(block);
            if !seen.insert(block) {
                return at.refuse(Problem::Repeated);
            }
            // An item with only its position says nothing.
            if item.len() == 1 {
                return at.refuse(Problem::MissingMember);
            }
            match &self.blocks[block] {
                ContentBlock::ToolCall(_) => {}
                ContentBlock::ToolResult(_) => {
                    if let Some(name) = OF_A_CALL.iter().find(|name| item.contains_key(**name)) {
                        return at.field(name).refuse(Problem::WrongBlock);
                    }
                    at.required(item, OF_A_RESULT, |value| {
                        value.as_str().filter(|v| matches!(*v, "text" | "json"))
                    })?;
                    continue;
                }
                _ => return at.refuse(Problem::WrongBlock),
            }
            if item.contains_key(OF_A_RESULT) {
                return at.field(OF_A_RESULT).refuse(Problem::WrongBlock);
            }
            let only_true = |value: &Value| (value == &Value::Bool(true)).then_some(());
            at.optional(item, "name", nonempty)?;
            at.optional(item, "provider_executed", only_true)?;
            let indeterminate = at.optional(item, "indeterminate", only_true)?;
            let unanswered = at.optional(item, "unanswered", |value| {
                code(value).filter(|word| Unanswered::from_name(word).is_none())
            })?;
            let stored = stored.get(&block);
            if indeterminate.is_some() && stored != Some(&Unanswered::Interrupted) {
                return at.field("indeterminate").refuse(Problem::Contradiction);
            }
            if unanswered.is_some() && stored.is_none() {
                return at.field("unanswered").refuse(Problem::Contradiction);
            }
        }
        Ok(())
    }
}

/// Refuses `value` unless it is above every one before it.
fn ascending(at: At, last: &mut Option<usize>, value: usize) -> Checked {
    match last.replace(value) {
        Some(last) if last == value => at.refuse(Problem::Repeated),
        Some(last) if last > value => at.refuse(Problem::NotAscending),
        _ => Ok(()),
    }
}

/// A u32, as positions, byte counts and orders are written.
fn position(value: &Value) -> Option<u32> {
    u32::try_from(value.as_u64()?).ok()
}

/// A place in a text, or its length.
fn offset(value: &Value) -> Option<usize> {
    usize::try_from(value.as_u64()?).ok()
}

fn text_of(block: &ContentBlock) -> Option<&str> {
    match block {
        ContentBlock::Text { text } | ContentBlock::TextWithState { text, .. } => Some(text),
        _ => None,
    }
}

/// 1 to `most` bytes of printable ASCII, as an agent's id and name are.
fn printable(value: &Value, most: usize) -> Option<&str> {
    nonempty(value)
        .filter(|text| text.len() <= most && text.bytes().all(|b| (0x20..=0x7e).contains(&b)))
}

fn nonempty(value: &Value) -> Option<&str> {
    value.as_str().filter(|text| !text.is_empty())
}

/// An open code of the runner contract: 1 to 64 bytes of lowercase ASCII letters, digits or `_`.
fn code(value: &Value) -> Option<&str> {
    word(value, |byte| byte == b'_')
}

fn word(value: &Value, mark: impl Fn(u8) -> bool) -> Option<&str> {
    value.as_str().filter(|word| {
        (1..=64).contains(&word.len())
            && word
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || mark(byte))
    })
}

/// Refuses `text` when any object in it has two members of the same name, however the names are
/// spelled. It builds no value, so it compares the names a parser would see.
fn refuse_duplicates(text: &str) -> Checked {
    let found = Cell::new(None);
    let mut reader = serde_json::Deserializer::from_str(text);
    let read = Unique {
        found: &found,
        member: None,
        top: true,
    }
    .deserialize(&mut reader)
    .and_then(|()| reader.end());
    match (found.get(), read) {
        (Some(error), _) => Err(error),
        (None, Err(_)) => Err(whole(Problem::NotJson)),
        (None, Ok(())) => Ok(()),
    }
}

/// Reads any JSON value and records the first repeated member name.
#[derive(Clone, Copy)]
struct Unique<'a> {
    found: &'a Cell<Option<ImportedDisplayError>>,
    /// The member of the closed list that the value is inside.
    member: Option<Member>,
    top: bool,
}

impl<'de> DeserializeSeed<'de> for Unique<'_> {
    type Value = ();

    fn deserialize<D: serde::Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Unique<'_> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a JSON value")
    }

    fn visit_bool<E>(self, _: bool) -> Result<(), E> {
        Ok(())
    }

    fn visit_i64<E>(self, _: i64) -> Result<(), E> {
        Ok(())
    }

    fn visit_u64<E>(self, _: u64) -> Result<(), E> {
        Ok(())
    }

    fn visit_f64<E>(self, _: f64) -> Result<(), E> {
        Ok(())
    }

    fn visit_str<E>(self, _: &str) -> Result<(), E> {
        Ok(())
    }

    fn visit_unit<E>(self) -> Result<(), E> {
        Ok(())
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut items: A) -> Result<(), A::Error> {
        while items
            .next_element_seed(Unique { top: false, ..self })?
            .is_some()
        {}
        Ok(())
    }

    fn visit_map<A: MapAccess<'de>>(self, mut members: A) -> Result<(), A::Error> {
        let mut names = HashSet::new();
        while let Some(name) = members.next_key::<String>()? {
            let member = if self.top {
                Member::from_name(&name)
            } else {
                self.member
            };
            if !names.insert(name) {
                self.found.set(Some(ImportedDisplayError {
                    member,
                    field: None,
                    block: None,
                    problem: Problem::DuplicateMember,
                }));
                return Err(serde::de::Error::custom("a member is written twice"));
            }
            members.next_value_seed(Unique {
                member,
                top: false,
                ..self
            })?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
