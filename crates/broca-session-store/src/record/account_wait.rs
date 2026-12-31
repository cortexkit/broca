use super::QueuedSend;
use crate::codec::{DecodeError, DecodeErrorKind};
use serde::Serialize;

crate::values! {
    /// Why an opted-in send is waiting for an account.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
    #[serde(rename_all = "snake_case")]
    pub enum AccountWaitReason {
        1 AccountLimit,
        2 AccountFree,
        3 ConcurrencyFull,
        4 RoutingHold,
        5 AuthRequired,
    }
}

/// Who can advance an account wait. This is derived, not stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccountWaitParty {
    Runner,
    PersonSignIn,
}

impl AccountWaitReason {
    pub fn party(self) -> AccountWaitParty {
        match self {
            Self::AccountLimit | Self::AccountFree | Self::ConcurrencyFull | Self::RoutingHold => {
                AccountWaitParty::Runner
            }
            Self::AuthRequired => AccountWaitParty::PersonSignIn,
        }
    }

    pub(crate) fn validate_next_ms(
        self,
        next_ms: Option<u64>,
        field: &'static str,
    ) -> Result<(), DecodeError> {
        if self == Self::AuthRequired && next_ms.is_some() {
            return Err(bad_value(field, "auth_required has no timed check"));
        }
        Ok(())
    }
}

crate::message! {
    /// An account wait observed for a send that is still in the queue.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize)]
    pub struct AccountWait {
        1 req submission_id: String,
        2 req since_ms: u64,
        3 req cause_since_ms: u64,
        4 req reason: AccountWaitReason,
        5 opt next_ms: u64,
        /// Routing's display snapshot, not an input to scheduling.
        #[serde(skip_serializing_if = "Option::is_none")]
        6 opt pool_reset: broca_protocol::json::Json,
    } => AccountWait::validate
}

impl AccountWait {
    pub(crate) fn validate(&self) -> Result<(), DecodeError> {
        self.reason
            .validate_next_ms(self.next_ms, "AccountWait.next_ms")
    }
}

impl QueuedSend {
    pub(crate) fn validate_account_opt_in(&self) -> Result<(), DecodeError> {
        validate_account_opt_in(self.wait_for_account, "QueuedSend.wait_for_account")?;
        if self.wait_for_account.is_some() && self.send_id.as_deref().is_none_or(str::is_empty) {
            return Err(bad_value(
                "QueuedSend.send_id",
                "required for wait_for_account",
            ));
        }
        Ok(())
    }
}

pub(crate) fn validate_account_opt_in(
    opt_in: Option<bool>,
    field: &'static str,
) -> Result<(), DecodeError> {
    if opt_in == Some(false) {
        return Err(bad_value(field, "must be true or absent"));
    }
    Ok(())
}

fn bad_value(field: &'static str, why: &'static str) -> DecodeError {
    DecodeError::new(field, DecodeErrorKind::BadValue(why))
}
