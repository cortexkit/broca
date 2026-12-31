use super::{Operations, Pending};
use crate::codec::{DecodeError, DecodeErrorKind};
use crate::record::{validate_account_opt_in, AccountWait, AccountWaitReason};

crate::message! {
    /// The one account wait kept for an opted-in queue entry.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct AccountWaitState {
        1 req since_ms: u64,
        2 req cause_since_ms: u64,
        3 req reason: AccountWaitReason,
        4 opt next_ms: u64,
        5 opt pool_reset: broca_protocol::json::Json,
    } => AccountWaitState::validate
}

impl AccountWaitState {
    /// Rebuild the same wait for the queue and its notices. Only the clocks carry
    /// over: even when the reason stays the same, this answer replaces the last hint.
    pub fn record(slot: &mut Option<Box<Self>>, wait: &AccountWait) {
        let state = slot.get_or_insert_with(|| {
            Box::new(Self {
                since_ms: wait.since_ms,
                cause_since_ms: wait.cause_since_ms,
                reason: wait.reason,
                next_ms: wait.next_ms,
                pool_reset: None,
            })
        });
        if state.reason != wait.reason {
            state.cause_since_ms = wait.cause_since_ms;
        }
        state.reason = wait.reason;
        state.next_ms = wait.next_ms;
        state.pool_reset.clone_from(&wait.pool_reset);
    }

    fn validate(&self) -> Result<(), DecodeError> {
        self.reason
            .validate_next_ms(self.next_ms, "AccountWaitState.next_ms")
    }
}

impl Pending {
    pub(super) fn validate_account_wait(&self) -> Result<(), DecodeError> {
        validate_account_opt_in(self.wait_for_account, "Pending.wait_for_account")?;
        if self.account_wait.is_some() && self.wait_for_account.is_none() {
            return Err(DecodeError::new(
                "Pending.account_wait",
                DecodeErrorKind::BadValue("requires wait_for_account"),
            ));
        }
        Ok(())
    }
}

impl Operations {
    pub(crate) fn account_wait_entry(&self, submission_id: &str) -> Option<usize> {
        // A submission id need not be unique. Check the first matching entry, not the first
        // eligible entry: both replay and the write gate must address the same send.
        let index = self
            .queue
            .iter()
            .position(|p| p.submission_id == submission_id)?;
        (self.queue[index].wait_for_account == Some(true)).then_some(index)
    }

    pub(super) fn apply_account_wait(&mut self, wait: &AccountWait) {
        let Some(index) = self.account_wait_entry(&wait.submission_id) else {
            return;
        };
        AccountWaitState::record(&mut self.queue[index].account_wait, wait);
    }
}
