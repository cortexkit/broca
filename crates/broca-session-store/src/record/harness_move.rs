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
