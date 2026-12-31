use super::Pending;
use crate::record::{SendWaitReason, SendWaiting};

/// Both the queue and its notification index replay these records. A service's
/// first refusal fixes its deadline even when the other service interrupts it.
#[derive(Clone, Copy, Default)]
pub struct ServiceWaits {
    vault: Option<u64>,
    spending: Option<u64>,
    active: Option<SendWaitReason>,
}

impl From<&Pending> for ServiceWaits {
    fn from(entry: &Pending) -> Self {
        Self {
            vault: entry.first_refused_ms,
            spending: entry.first_spend_check_ms,
            active: if entry.waits_for_vault == Some(true) {
                Some(SendWaitReason::CredentialVaultUnavailable)
            } else if entry.waits_for_spend_check == Some(true) {
                Some(SendWaitReason::SpendCheck)
            } else {
                None
            },
        }
    }
}

impl ServiceWaits {
    pub fn apply(&mut self, wait: &SendWaiting) {
        let first = match wait.reason {
            SendWaitReason::CredentialVaultUnavailable => &mut self.vault,
            SendWaitReason::SpendCheck => &mut self.spending,
        };
        first.get_or_insert(wait.first_refused_ms);
        if wait.waiting {
            self.active = Some(wait.reason);
        } else if self.active == Some(wait.reason) {
            self.active = None;
        }
    }

    pub fn clear_active(&mut self) {
        self.active = None;
    }

    pub fn active(&self) -> Option<(SendWaitReason, u64)> {
        let reason = self.active?;
        let first = match reason {
            SendWaitReason::CredentialVaultUnavailable => self.vault,
            SendWaitReason::SpendCheck => self.spending,
        };
        Some((reason, first?))
    }

    pub fn ever_waited(&self) -> bool {
        self.vault.is_some() || self.spending.is_some()
    }

    pub(super) fn write_to(self, pending: &mut Pending) {
        pending.first_refused_ms = self.vault;
        pending.first_spend_check_ms = self.spending;
        pending.waits_for_vault =
            (self.active == Some(SendWaitReason::CredentialVaultUnavailable)).then_some(true);
        pending.waits_for_spend_check =
            (self.active == Some(SendWaitReason::SpendCheck)).then_some(true);
    }
}
