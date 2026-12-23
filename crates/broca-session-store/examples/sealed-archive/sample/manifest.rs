//! The manifest beside a sample's archives: what a reader of them must find.
//!
//! `manifest.json` in the sample's folder is one JSON object:
//!
//! ```text
//! format     "sealed-archive-sample/1"
//! archives   one object for each archive:
//!   store            the archive's own folder, beside the manifest: a session store's root
//!   encrypted        whether the archive's files are encrypted
//!   address          the session's address in the store, 16 hex digits
//!   triple           {project_root, harness, session}: the session's identity
//!   deployment_key   {id, secret}: the key that opens the archive; the secret is 64 hex digits
//!   part             the reference that names all of the archive (`PartRef`):
//!                    {locator, incarnation, position, first, tag_before,
//!                     through: {ordinal, mid, tag_checkpoint}}
//!   rows             the archive's messages in order, each with
//!     ordinal          its number in the whole chat
//!     mid              its id
//!     role             "user", "assistant" or "tool"
//!     origin           the model that wrote it, or null
//!     blocks           its content blocks, as `ContentBlock` serializes
//!     entry_facts      its `EntryFacts`, as they serialize
//!     turn_facts       its `TurnFacts`, as they serialize, or null
//!     media            the bytes of its media: {block, part, bytes}. `block` is the position of
//!                      the content block, `part` the position in a tool result's parts, or
//!                      null when the block is the medium itself. The bytes are hex digits.
//! ```
//!
//! The writer fills in the rows from what it meant to store, never from what a read of the
//! archive gave back. Every other value is the library's own answer.
//!
//! In `entry_facts` and `turn_facts`, a member that is null means the same as one that is
//! absent: a library version that knows one fact more writes it as null for every message
//! without it, and that is no difference between two archives.

use broca_protocol::content::Message;
use broca_session_store::record::{EntryFacts, TurnFacts};
use broca_session_store::session::{PartRef, PartThrough};
use serde_json::{json, Value};

pub const FORMAT: &str = "sealed-archive-sample/1";
pub const FILE: &str = "manifest.json";

/// Why a sample can't be written, or what differs from its manifest.
pub type Outcome<T = ()> = Result<T, String>;

/// A message as the manifest holds it, without its media.
pub fn row(
    ordinal: u64,
    message: &Message,
    facts: &EntryFacts,
    turn: Option<&TurnFacts>,
) -> Outcome<Value> {
    let failed = |error: serde_json::Error| format!("message {ordinal} doesn't serialize: {error}");
    Ok(json!({
        "ordinal": ordinal,
        "mid": facts.mid,
        "role": serde_json::to_value(message.role).map_err(failed)?,
        "origin": serde_json::to_value(&message.origin).map_err(failed)?,
        "blocks": serde_json::to_value(&message.content).map_err(failed)?,
        "entry_facts": serde_json::to_value(facts).map_err(failed)?,
        "turn_facts": serde_json::to_value(turn).map_err(failed)?,
    }))
}

pub fn part_to_json(part: &PartRef) -> Value {
    json!({
        "locator": part.locator,
        "incarnation": part.incarnation,
        "position": part.position,
        "first": part.first,
        "tag_before": part.tag_before,
        "through": {
            "ordinal": part.through.ordinal,
            "mid": part.through.mid,
            "tag_checkpoint": part.through.tag_checkpoint,
        },
    })
}

pub fn part_from_json(part: &Value) -> Outcome<PartRef> {
    let through = &part["through"];
    Ok(PartRef {
        locator: text(part, "locator")?,
        incarnation: text(part, "incarnation")?,
        position: text(part, "position")?,
        first: number(part, "first")?,
        tag_before: number(part, "tag_before")?,
        through: PartThrough {
            ordinal: number(through, "ordinal")?,
            mid: text(through, "mid")?,
            tag_checkpoint: number(through, "tag_checkpoint")?,
        },
    })
}

pub fn text(object: &Value, name: &str) -> Outcome<String> {
    let value = object[name].as_str();
    value
        .map(str::to_owned)
        .ok_or_else(|| format!("the manifest has no text `{name}` where one belongs"))
}

pub fn number(object: &Value, name: &str) -> Outcome<u64> {
    object[name]
        .as_u64()
        .ok_or_else(|| format!("the manifest has no number `{name}` where one belongs"))
}

pub fn list<'a>(object: &'a Value, name: &str) -> Outcome<&'a Vec<Value>> {
    object[name]
        .as_array()
        .ok_or_else(|| format!("the manifest has no list `{name}` where one belongs"))
}

pub fn to_hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

pub fn from_hex(digits: &str) -> Outcome<Vec<u8>> {
    let pairs = digits.as_bytes().chunks(2);
    let bytes: Option<Vec<u8>> = pairs
        .map(|pair| {
            let digit = |at: usize| char::from(*pair.get(at)?).to_digit(16);
            Some((digit(0)? * 16 + digit(1)?) as u8)
        })
        .collect();
    bytes.ok_or_else(|| "the manifest has bytes that aren't hex digits".into())
}
