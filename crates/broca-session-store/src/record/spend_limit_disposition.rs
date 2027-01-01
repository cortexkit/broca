use broca_protocol::{SpendDeclined, SpendLimitReached};

use super::{SpendLimitPause, SpendLimitQuestion};

/// An answer either leaves a question open, or ends the turn without another question.
pub enum SpendLimitDisposition {
    Pause(Box<SpendLimitPause>),
    End(SpendDeclined),
}

impl SpendLimitDisposition {
    pub fn from_answer(
        detail: SpendLimitReached,
        question: impl FnOnce() -> (String, SpendLimitQuestion),
    ) -> Self {
        Self::for_policy(detail, false, question)
    }

    pub fn for_policy(
        detail: SpendLimitReached,
        refuse_at_limit: bool,
        question: impl FnOnce() -> (String, SpendLimitQuestion),
    ) -> Self {
        match SpendDeclined::for_policy(&detail, refuse_at_limit) {
            Some(declined) => Self::End(declined),
            None => {
                let (request_id, question) = question();
                Self::Pause(Box::new(SpendLimitPause {
                    detail,
                    request_id,
                    question,
                }))
            }
        }
    }
}
