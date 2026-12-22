use broca_protocol::content::ToolResult;
use broca_protocol::ids::ToolCallId;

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
    /// A late result saved for a frozen call, without placing a reply or settling the call.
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
    Ok(())
}

fn validate_frozen(record: &HarnessFrozen) -> Result<(), DecodeError> {
    validate_move_keys(&record.move_id, &record.request_key)
}

fn validate_thawed(record: &HarnessThawed) -> Result<(), DecodeError> {
    validate_move_keys(&record.move_id, &record.request_key)
}

pub(crate) fn validate_move_keys(move_id: &str, request_key: &str) -> Result<(), DecodeError> {
    for (field, text, max) in [("move_id", move_id, 128), ("request_key", request_key, 256)] {
        if text.is_empty() || text.chars().nth(max).is_some() {
            return Err(DecodeError::new(
                field,
                DecodeErrorKind::BadValue("harness move field length is out of bounds"),
            ));
        }
    }
    Ok(())
}
