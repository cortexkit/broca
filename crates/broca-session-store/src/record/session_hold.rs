use crate::codec::{DecodeError, DecodeErrorKind};
use serde::Serialize;

crate::message! {
    /// A revisioned session hold. Its timestamp is not chat activity.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize)]
    pub struct SessionHold {
        1 req on: bool,
        2 req rev: u64,
        3 opt reason: String,
        4 req at_ms: u64,
    } => SessionHold::validate
}

impl SessionHold {
    pub(crate) fn validate(&self) -> Result<(), DecodeError> {
        validate_hold_reason(self.reason.as_deref(), "SessionHold.reason")
    }
}

pub(crate) fn validate_hold_reason(
    reason: Option<&str>,
    at: &'static str,
) -> Result<(), DecodeError> {
    if reason.is_some_and(|reason| {
        !(1..=64).contains(&reason.len())
            || !reason
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
    }) {
        return Err(DecodeError::new(
            at,
            DecodeErrorKind::BadValue(
                "expected 1–64 lowercase ASCII letters, digits or underscores",
            ),
        ));
    }
    Ok(())
}
