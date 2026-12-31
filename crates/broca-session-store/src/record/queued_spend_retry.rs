use std::fmt;

use serde::Serialize;

use super::AccountQuestion;
use crate::codec::{DecodeError, DecodeErrorKind};

const MAX_WAIT_MS: u64 = 30_000;

crate::message! {
    private fields;
    @closed
    /// Private evidence tying a queued send to the exact account question it may retry.
    #[derive(Clone, PartialEq, Eq, Serialize)]
    pub struct QueuedSpendRetry {
        1 req submission_id: String,
        #[serde(skip_serializing)]
        2 req question: Box<AccountQuestion>,
        #[serde(skip_serializing)]
        3 req choice: String,
        4 req first_wait_ms: u64,
        5 req deadline_ms: u64,
        6 req next_ms: u64,
    } => QueuedSpendRetry::validate
}

impl QueuedSpendRetry {
    /// Save a retry of the same question. Saving this evidence grants no permission to ask the
    /// router again or spend.
    pub fn new(
        submission_id: String,
        question: AccountQuestion,
        choice: String,
        first_wait_ms: u64,
        deadline_ms: u64,
        next_ms: u64,
    ) -> Result<Self, DecodeError> {
        let retry = Self {
            submission_id,
            question: Box::new(question),
            choice,
            first_wait_ms,
            deadline_ms,
            next_ms,
        };
        retry.validate()?;
        Ok(retry)
    }

    pub fn submission_id(&self) -> &str {
        &self.submission_id
    }

    pub fn question(&self) -> &AccountQuestion {
        &self.question
    }

    pub fn choice(&self) -> &str {
        &self.choice
    }

    pub fn first_wait_ms(&self) -> u64 {
        self.first_wait_ms
    }

    pub fn deadline_ms(&self) -> u64 {
        self.deadline_ms
    }

    pub fn next_ms(&self) -> u64 {
        self.next_ms
    }

    pub(crate) fn continues(&self, current: &Self) -> bool {
        self.submission_id == current.submission_id
            && self.question == current.question
            && self.choice == current.choice
            && self.first_wait_ms == current.first_wait_ms
            && self.deadline_ms == current.deadline_ms
            && self.next_ms >= current.next_ms
    }

    pub(crate) fn validate(&self) -> Result<(), DecodeError> {
        let bad = |at, why| DecodeError::new(at, DecodeErrorKind::BadValue(why));
        self.question
            .validate_submission(&self.submission_id)
            .map_err(|_| {
                bad(
                    "QueuedSpendRetry.question",
                    "invalid account question for submission",
                )
            })?;
        if !(1..=256).contains(&self.choice.len())
            || !self
                .choice
                .bytes()
                .all(|byte| (0x20..=0x7e).contains(&byte))
        {
            return Err(bad(
                "QueuedSpendRetry.choice",
                "expected printable ASCII within the size limit",
            ));
        }
        if !(self.first_wait_ms <= self.next_ms
            && self.next_ms <= self.deadline_ms
            && self.deadline_ms <= self.first_wait_ms.saturating_add(MAX_WAIT_MS))
        {
            return Err(bad("QueuedSpendRetry", "invalid time range"));
        }
        Ok(())
    }
}

impl fmt::Debug for QueuedSpendRetry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QueuedSpendRetry")
            .field("first_wait_ms", &self.first_wait_ms)
            .field("deadline_ms", &self.deadline_ms)
            .field("next_ms", &self.next_ms)
            .finish_non_exhaustive()
    }
}
