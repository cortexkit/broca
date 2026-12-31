use std::collections::BTreeSet;

use broca_protocol::content::{ToolOutput, ToolOutputPart, ToolResult};
use broca_protocol::ids::ToolCallId;

use super::MediaObject;
use crate::codec::{DecodeError, DecodeErrorKind};

crate::message! {
    /// The source of a harness move is frozen, identified by the move and the freeze request.
    #[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
    pub struct HarnessFrozen {
        1 req move_id: String,
        2 req request_key: String,
    } => validate_frozen
}

crate::message! {
    /// The source of a harness move was thawed by an abort request for that move.
    #[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
    pub struct HarnessThawed {
        1 req move_id: String,
        2 req request_key: String,
    } => validate_thawed
}

crate::message! {
    /// The messages a frozen session has in use were exported as a package for another runner,
    /// or such a package was released.
    ///
    /// The package's bytes aren't stored. They follow from the frozen session and this receipt,
    /// so they are made again whenever a page of them is read, and the receipt's digest tells
    /// whether they still are the ones that were answered.
    #[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
    pub struct HarnessExported {
        1 req package_id: String,
        /// What was exported, or `None` when the package was released: its pages are gone for
        /// good, although the request that made it is still answered as before.
        2 opt [must] receipt: HarnessPackage,
    } => validate_exported
}

crate::message! {
    /// What an export was asked for and what it answered.
    #[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
    pub struct HarnessPackage {
        1 req request_key: String,
        /// The module that may read the pages beside the session's owner.
        2 req reader: String,
        /// The session's newest message, which the package goes through.
        3 req through_mid: String,
        /// The number of the last sealed message, which the package begins after, or 0 for a
        /// package of the whole chat.
        4 req after: u64,
        /// The package's length and its digest in lowercase hex.
        5 req bytes: u64,
        6 req sha256: String,
        /// How many messages it holds, and how many files they name with how many bytes.
        7 req entries: u64,
        8 req media: u64,
        9 req media_bytes: u64,
        10 req created_at_ms: u64,
        /// `Some(true)` when the export was asked to leave the sealed messages where they are, also
        /// if the chat has none. A receipt from before this was recorded has none, and then `after`
        /// alone says it: a chat without sealed messages could only be exported as a whole.
        11 opt sealed: bool,
    }
}

impl HarnessPackage {
    /// Whether the export was asked to leave the sealed messages where they are.
    pub fn leaves_sealed(&self) -> bool {
        self.sealed.unwrap_or(self.after > 0)
    }
}

/// The longest texts of a receipt, in characters. A checkpoint carries receipts, so they are
/// bounded.
const MAX_PACKAGE_ID: usize = 128;
const MAX_READER: usize = 256;
const MAX_THROUGH_MID: usize = 1_024;

crate::message! {
    /// What the post-tool hooks did with a saved late result, for the call's outcome.
    #[derive(Debug, Clone, Default, PartialEq, serde::Serialize)]
    pub struct HookedHeldResult {
        /// The outcome's reason when a hook that had to answer was unavailable and the result is
        /// withheld.
        #[serde(skip_serializing_if = "Option::is_none")]
        1 opt reason: String,
        /// The hooks' operations, in the form of `ToolOutcome.hooks`.
        #[serde(skip_serializing_if = "Option::is_none")]
        2 opt hooks: broca_protocol::json::Json,
        /// `Some(true)` when the result isn't an answer of the call's own provider, as the text of
        /// the hooks no longer tells.
        #[serde(skip_serializing_if = "Option::is_none")]
        3 opt unanswered: bool,
    }
}

crate::message! {
    /// A late result saved during a harness freeze or session hold, without settling the call.
    #[derive(Clone, PartialEq, serde::Serialize)]
    pub struct HarnessHeldResult {
        1 req run_id: String,
        2 req batch_id: String,
        3 req tool_call_id: ToolCallId,
        4 req module: String,
        5 req call_key: String,
        6 req event_id: String,
        /// Only the store codec carries the payload; diagnostic record dumps do not.
        #[serde(skip_serializing)]
        7 req result: ToolResult,
        /// Present when `result` is ready to place as-is on replay, without running post-tool hooks
        /// or applying output limits again.
        /// Absent for an unknown outcome and for results saved before post-tool processing.
        #[serde(skip_serializing_if = "Option::is_none")]
        8 opt [must] hooked: HookedHeldResult,
        /// Private object locations for media in the settled result, published only by its reply.
        #[serde(skip_serializing)]
        9 rep [must] media: MediaObject,
    } => validate_held_result
}

impl std::fmt::Debug for HarnessHeldResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HarnessHeldResult")
            .field("run_id", &self.run_id)
            .field("batch_id", &self.batch_id)
            .field("tool_call_id", &self.tool_call_id)
            .field("module", &self.module)
            .field("call_key", &self.call_key)
            .field("event_id", &self.event_id)
            .field("hooked", &self.hooked.is_some())
            .finish_non_exhaustive()
    }
}

pub(crate) fn validate_held_result(saved: &HarnessHeldResult) -> Result<(), DecodeError> {
    if saved.result.tool_call_id != saved.tool_call_id {
        return Err(DecodeError::new(
            "HarnessHeldResult.result",
            DecodeErrorKind::BadValue("result tool call id does not match the saved call"),
        ));
    }
    if saved.media.is_empty() {
        return Ok(());
    }
    let invalid = |why| DecodeError::new("HarnessHeldResult.media", DecodeErrorKind::BadValue(why));
    if saved.hooked.is_none() {
        return Err(invalid("media requires a settled result"));
    }
    let ToolOutput::Parts { parts } = &saved.result.output else {
        return Err(invalid("the pointer does not name a media part"));
    };
    let mut seen = BTreeSet::new();
    for object in &saved.media {
        if !matches!(
            parts.get(object.part as usize),
            Some(ToolOutputPart::Media { .. })
        ) {
            return Err(invalid("the pointer does not name a media part"));
        }
        if !seen.insert(object.part) {
            return Err(invalid("more than one pointer names the same part"));
        }
    }
    Ok(())
}

fn validate_frozen(record: &HarnessFrozen) -> Result<(), DecodeError> {
    validate_move_keys(&record.move_id, &record.request_key)
}

fn validate_thawed(record: &HarnessThawed) -> Result<(), DecodeError> {
    validate_move_keys(&record.move_id, &record.request_key)
}

pub(crate) fn validate_exported(record: &HarnessExported) -> Result<(), DecodeError> {
    check_length("package_id", &record.package_id, MAX_PACKAGE_ID)?;
    let Some(receipt) = &record.receipt else {
        return Ok(());
    };
    check_length("request_key", &receipt.request_key, MAX_REQUEST_KEY)?;
    check_length("reader", &receipt.reader, MAX_READER)?;
    check_length("through_mid", &receipt.through_mid, MAX_THROUGH_MID)?;
    if !is_digest(&receipt.sha256) {
        return Err(DecodeError::new(
            "sha256",
            DecodeErrorKind::BadValue("a package's digest isn't 64 lowercase hex digits"),
        ));
    }
    Ok(())
}

fn is_digest(text: &str) -> bool {
    text.len() == 64
        && text
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

pub(crate) fn validate_move_keys(move_id: &str, request_key: &str) -> Result<(), DecodeError> {
    check_length("move_id", move_id, MAX_MOVE_ID)?;
    check_length("request_key", request_key, MAX_REQUEST_KEY)
}

const MAX_MOVE_ID: usize = 128;
const MAX_REQUEST_KEY: usize = 256;

fn check_length(field: &'static str, text: &str, max: usize) -> Result<(), DecodeError> {
    if text.is_empty() || text.chars().nth(max).is_some() {
        return Err(DecodeError::new(
            field,
            DecodeErrorKind::BadValue("harness move field length is out of bounds"),
        ));
    }
    Ok(())
}
