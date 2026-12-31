use std::fmt;

use serde::Serialize;

use super::account_question::AccountQuestionIdentity;
use super::routing_admission::is_queued_admission_id;
use super::AccountQuestion;
use crate::codec::{DecodeError, DecodeErrorKind};

crate::message! {
    @closed
    /// Conditionally install or replace the private question of a queued send.
    #[derive(Clone, PartialEq, Eq, Serialize)]
    pub struct QueuedAdmission {
        1 req submission_id: String,
        /// The current admission id required for replacement. Absent for an initial install.
        #[serde(skip_serializing)]
        2 opt previous_id: String,
        #[serde(skip_serializing)]
        3 req question: Box<AccountQuestion>,
    } => QueuedAdmission::validate
}

impl QueuedAdmission {
    fn validate(&self) -> Result<(), DecodeError> {
        self.identity().map(|_| ())
    }

    pub(crate) fn identity(&self) -> Result<AccountQuestionIdentity, DecodeError> {
        let identity = self
            .question
            .validate_submission(&self.submission_id)
            .map_err(|_| {
                DecodeError::new(
                    "QueuedAdmission.question",
                    DecodeErrorKind::BadValue("invalid account question for submission"),
                )
            })?;
        if self
            .previous_id
            .as_deref()
            .is_some_and(|id| !is_queued_admission_id(&self.submission_id, id))
        {
            return Err(DecodeError::new(
                "QueuedAdmission.previous_id",
                DecodeErrorKind::BadValue("invalid predecessor id for submission"),
            ));
        }
        Ok(identity)
    }
}

impl fmt::Debug for QueuedAdmission {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QueuedAdmission")
            .field("submission_id", &self.submission_id)
            .finish()
    }
}
