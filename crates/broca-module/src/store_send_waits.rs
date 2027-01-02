//! Read the current wait of a send that is still in the durable queue.

use broca_protocol::{DeliveryMode, DeliveryOrder};
use broca_session_store::fold::operations::{
    AccountWaitState, Operations, Pending, ServiceWaits, SessionHoldState,
};
use broca_session_store::record::{AccountWaitParty, AccountWaitReason, Record, SendWaitReason};
use cortexkit_role_llm_runner::awaits::{AwaitAction, AwaitParty, AwaitPerson, RunAwaits};
use cortexkit_role_llm_runner::run::RunReason;

pub(crate) const SPEND_CHECK_WAIT_MS: u64 = 60_000;

#[cfg(test)]
mod tests;

pub(crate) struct WaitContext<'a> {
    pub(crate) hold: Option<&'a SessionHoldState>,
    pub(crate) going_run: Option<&'a str>,
}

impl<'a> From<&'a Operations> for WaitContext<'a> {
    fn from(operations: &'a Operations) -> Self {
        Self {
            hold: operations.session_hold(),
            going_run: operations
                .run
                .as_ref()
                .filter(|_| operations.run_going)
                .map(|run| run.run_id.as_str()),
        }
    }
}

pub(crate) struct PendingWaits<'a> {
    pub(crate) ordered: bool,
    pub(crate) waits_for_run: bool,
    pub(crate) promoted_into: Option<&'a str>,
    pub(crate) services: ServiceWaits,
    pub(crate) account_wait: Option<&'a AccountWaitState>,
    pub(crate) unsettled: Option<(u64, u64)>,
}

impl<'a> From<&'a Pending> for PendingWaits<'a> {
    fn from(pending: &'a Pending) -> Self {
        Self {
            ordered: pending.ordered,
            waits_for_run: pending.waits_for_run == Some(true),
            promoted_into: pending.promoted_into.as_deref(),
            services: ServiceWaits::from(pending),
            account_wait: pending.account_wait.as_deref(),
            unsettled: pending
                .spend_retry
                .as_ref()
                .map(|retry| (retry.first_wait_ms(), retry.deadline_ms())),
        }
    }
}

impl PendingWaits<'_> {
    pub(crate) fn unpromoted_order_can_join(&self, order_can_join: bool) -> bool {
        // Without idle_start, an ordered send can be delivered only into a going run.
        self.ordered && (self.waits_for_run || order_can_join)
    }
}

impl<'a> WaitContext<'a> {
    /// Only sends that might start a run need their mode list to distinguish an idle-only
    /// order from one that can also join a going run.
    pub(crate) fn needs_order(&self, pending: &PendingWaits<'_>) -> bool {
        pending.unsettled.is_none()
            && self.going_run.is_some()
            && pending.ordered
            && pending.promoted_into.is_none()
            && !pending.waits_for_run
            && (self.hold.is_some_and(|hold| hold.on)
                || (pending.account_wait.is_some()
                    && !matches!(
                        pending.services.active(),
                        Some((SendWaitReason::CredentialVaultUnavailable, _))
                    )))
    }

    pub(crate) fn active_wait<'b>(
        &self,
        pending: &PendingWaits<'b>,
        order_can_join: bool,
        restart: Option<&'b RunAwaits>,
    ) -> Option<ActiveWait<'b>>
    where
        'a: 'b,
    {
        if let Some((since, deadline)) = pending.unsettled {
            return Some(ActiveWait::Unsettled(since, deadline));
        }
        let joins = self
            .going_run
            .is_some_and(|run| match pending.promoted_into {
                Some(promoted) => promoted == run,
                None => pending.unpromoted_order_can_join(order_can_join),
            });
        if !joins && !pending.waits_for_run {
            if let Some(hold) = self.hold.filter(|hold| hold.on) {
                if let Some(since) = hold.since_ms {
                    return Some(ActiveWait::Hold(since, hold.reason.as_deref()));
                }
            }
        }
        match pending.services.active() {
            Some((SendWaitReason::CredentialVaultUnavailable, since)) => {
                return Some(ActiveWait::Vault(since))
            }
            // An account wait owns the retry clock, even while a service is unavailable.
            Some((SendWaitReason::SpendCheck, since)) if pending.account_wait.is_none() => {
                return Some(ActiveWait::Spending(since))
            }
            _ => {}
        }
        if !joins {
            if let Some(account) = pending.account_wait {
                return Some(ActiveWait::Account(account));
            }
        }
        // Even a cleared service wait supersedes the restart named by the queued record.
        restart
            .filter(|_| !pending.services.ever_waited())
            .map(ActiveWait::Restart)
    }
}

pub(crate) enum ActiveWait<'a> {
    Account(&'a AccountWaitState),
    Hold(u64, Option<&'a str>),
    Vault(u64),
    Spending(u64),
    Unsettled(u64, u64),
    Restart(&'a RunAwaits),
}

impl ActiveWait<'_> {
    pub(crate) fn into_awaits(self, now_ms: u64) -> RunAwaits {
        let account = match self {
            Self::Account(account) => account,
            Self::Hold(since, reason) => {
                return RunAwaits::session_hold(
                    since,
                    reason.map(|reason| reason.to_owned().into()),
                );
            }
            Self::Vault(since) => return RunAwaits::credential_vault_unavailable(since),
            Self::Spending(since) => {
                let mut wait = RunAwaits::new(AwaitParty::Runner, since);
                wait.reason = Some("spend_check".to_owned().into());
                wait.deadline_ms = Some(since.saturating_add(SPEND_CHECK_WAIT_MS));
                return wait;
            }
            Self::Unsettled(since, deadline) => {
                return crate::store_awaits::spending_unsettled(since, deadline)
            }
            Self::Restart(awaits) => return awaits.clone(),
        };
        let party = match account.reason.party() {
            AccountWaitParty::Runner => AwaitParty::Runner,
            AccountWaitParty::PersonSignIn => AwaitParty::Person,
        };
        let mut awaits = RunAwaits::new(party, account.cause_since_ms);
        awaits.reason = Some(match account.reason {
            AccountWaitReason::AccountLimit => RunReason::AccountLimit,
            AccountWaitReason::AccountFree => RunReason::AccountFree,
            AccountWaitReason::ConcurrencyFull => RunReason::ConcurrencyFull,
            AccountWaitReason::RoutingHold => RunReason::RoutingHold,
            AccountWaitReason::AuthRequired => RunReason::AuthRequired,
        });
        if awaits.party == AwaitParty::Runner {
            awaits.next_ms = account.next_ms.filter(|&next| next > now_ms);
            if matches!(
                account.reason,
                AccountWaitReason::AccountFree | AccountWaitReason::AccountLimit
            ) {
                awaits.pool_reset = account
                    .pool_reset
                    .as_ref()
                    .and_then(|raw| serde_json::from_str(raw.text()).ok());
            }
        } else {
            awaits.person = Some(AwaitPerson::new(AwaitAction::SignIn));
        }
        awaits
    }
}

pub(crate) fn joins_a_run(order: &DeliveryOrder) -> bool {
    order.modes.iter().any(|mode| {
        matches!(
            mode,
            DeliveryMode::Steer | DeliveryMode::ToolResult | DeliveryMode::TurnSystem
        )
    })
}

/// Interpret the order already read from the submission-id index, not its current delivery mode.
pub(crate) fn recorded_order_can_join(
    records: &[(u64, Record)],
    submission_id: &str,
) -> Result<bool, String> {
    let records = if Record::queued_records_have_mode(
        records.iter().map(|(_, record)| record),
        submission_id,
    ) {
        Record::current_queued_records(records, submission_id)
    } else {
        records
    };
    let order = records.iter().find_map(|(_, record)| match record {
        Record::DeliveryOrdered(ordered) if ordered.submission_id == submission_id => {
            Some(&ordered.order)
        }
        _ => None,
    });
    let order = order
        .ok_or_else(|| format!("the queued send {submission_id} has no delivery order record"))?;
    let order = serde_json::from_value(order.clone())
        .map_err(|error| format!("the queued send {submission_id}'s order: {error}"))?;
    Ok(joins_a_run(&order))
}
