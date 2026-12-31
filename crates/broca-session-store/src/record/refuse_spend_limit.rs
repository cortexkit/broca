use super::{Record, RunStart};
use crate::codec::{DecodeError, DecodeErrorKind};

pub(crate) fn validate_spend_mode(mode: Option<bool>, at: &'static str) -> Result<(), DecodeError> {
    if mode == Some(false) {
        return Err(DecodeError::new(
            at,
            DecodeErrorKind::BadValue("must be true or absent"),
        ));
    }
    Ok(())
}

impl RunStart {
    pub(super) fn validate_spend_mode(&self) -> Result<(), DecodeError> {
        validate_spend_mode(self.refuse_spend_limit, "RunStart.refuse_spend_limit")
    }
}

pub(crate) fn record_spend_mode(record: &Record) -> Option<(Option<bool>, &'static str)> {
    match record {
        Record::RunStart(start) => Some((start.refuse_spend_limit, "RunStart.refuse_spend_limit")),
        Record::QueuedSend(send) => {
            Some((send.refuse_spend_limit, "QueuedSend.refuse_spend_limit"))
        }
        _ => None,
    }
}
