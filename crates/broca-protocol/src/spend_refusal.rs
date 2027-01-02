use crate::spend_budget::{RefuseReason, SpendLimitReached, SPEND_LIMIT_REACHED};
use serde_json::{json, Value};

/// Recognize a decline of this request's card while preserving unfamiliar reasons.
pub trait SpendLimitReachedExt {
    fn declined(&self) -> bool;
}

impl SpendLimitReachedExt for SpendLimitReached {
    fn declined(&self) -> bool {
        matches!(self.limit.effective_reason(), RefuseReason::Declined)
    }
}

/// Keep the same spending detail in durable pauses and terminal errors.
pub fn stored_spend_limit_detail(mut detail: SpendLimitReached) -> SpendLimitReached {
    detail.limit.held_nanos = None;
    detail.causes = None;
    detail
}

/// A refusal of the current request, rather than a limit that might lift by itself.
#[derive(Debug)]
pub struct SpendDeclined(Box<SpendLimitReached>);

impl SpendDeclined {
    pub fn from_answer(detail: &SpendLimitReached) -> Option<Self> {
        Self::for_policy(detail, false)
    }

    /// An opted-in run ends at any confirmed limit, even if the budget owner filed a card
    /// because no-card requests are unsupported.
    pub fn for_policy(detail: &SpendLimitReached, refuse_at_limit: bool) -> Option<Self> {
        (refuse_at_limit || detail.declined())
            .then(|| Self(Box::new(stored_spend_limit_detail(detail.clone()))))
    }

    pub fn with_keys_exhausted(mut self, keys_exhausted: bool) -> Self {
        self.0.keys_exhausted = keys_exhausted;
        self
    }

    pub fn error(&self) -> Value {
        json!({
            "class": "permanent",
            "provider_code": SPEND_LIMIT_REACHED,
            "message": if self.0.declined() {
                "The person declined spending for this request; no model request was sent for it."
            } else {
                "The spending limit was reached; no model request was sent for this step."
            },
            "detail": self.0,
        })
    }

    /// An end can preserve the budget answer without adding a field to the end record.
    pub fn detail_from_error(error: &Value) -> Option<&Value> {
        let detail = error.get("detail")?;
        (error["provider_code"] == SPEND_LIMIT_REACHED && detail["limit"]["reason"] == "declined")
            .then_some(detail)
    }

    pub fn limit_from_error(error: &Value) -> Option<&Value> {
        if let Some(detail) = Self::detail_from_error(error) {
            return Some(detail);
        }
        let detail = error.get("detail")?;
        if error["provider_code"] != SPEND_LIMIT_REACHED {
            return None;
        }
        serde_json::from_value::<SpendLimitReached>(detail.clone()).ok()?;
        Some(detail)
    }
}
