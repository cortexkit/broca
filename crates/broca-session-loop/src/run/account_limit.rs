use super::{run_state, Admission, LoopError, Seams, Writer};

/// The account the run uses: the one routing gives it now, else the one it froze at admission.
pub(crate) fn run_selection<'a, P, T>(
    seams: &'a Seams<'_, P, T>,
    admission: &'a Admission,
) -> Option<&'a broca_records::record::AuthSelection> {
    seams
        .auth_selection
        .as_ref()
        .or(admission.auth_selection.as_ref())
}
use broca_core::account_limit_pause::{FailedAccountLimitAttempt, PauseBudget};
use broca_core::provider::Provider;
use broca_protocol::{PauseReason, ProviderError, StepId};
use broca_records::{
    account_identity::{same_account, selection_uses_oauth},
    record::{AccountLimitPause, AuthSelection},
};
use broca_session_store::record::Record;

/// The timed account-limit pause the run's state holds, if it is paused on one.
pub(super) fn account_limit_of<W: Writer>(
    writer: &W,
) -> Result<Option<AccountLimitPause>, LoopError> {
    run_state(writer)
        .account_limit_pause
        .clone()
        .map(serde_json::from_value)
        .transpose()
        .map_err(|e| LoopError::Parts(format!("account-limit pause: {e}")))
}

/// The pause records its source step, so resuming or restarting does not renew its wait.
pub(super) async fn waited_for_routing<W: Writer>(
    writer: &W,
    run_id: &str,
    step_id: u64,
    credential: Option<&str>,
) -> Result<bool, LoopError> {
    Ok(writer
        .open_log_records()
        .await?
        .iter()
        .rev()
        .any(|(_, record)| {
            let Record::Pause(pause) = record else {
                return false;
            };
            if pause.run_id != run_id || pause.reason != PauseReason::AccountLimit {
                return false;
            }
            let Some(limit) = pause.account_limit.as_ref().map(|limit| limit.parse()) else {
                return false;
            };
            limit["failed_step"].as_u64() == Some(step_id)
                && credential.is_none_or(|id| limit["credential_id"].as_str() == Some(id))
                && pause.error.as_ref().is_some_and(|error| {
                    let error = error.parse();
                    error["account_continue"]["routing_code"] == "no_route"
                        && error["account_continue"]["reason"] == "concurrency_full"
                })
        }))
}

/// A wait for the spent account's own reset requires consent at admission and a reset within
/// both the boot cap and the remaining lifetime of that account's cache.
pub(super) async fn account_limit_pause<W: Writer, P: Provider, T>(
    writer: &W,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    step_id: u64,
    limited: Option<&FailedAccountLimitAttempt>,
    error: &ProviderError,
) -> Result<Option<Box<AccountLimitPause>>, LoopError> {
    let Some(limited) = limited else {
        return Ok(None);
    };
    let selection = run_selection(seams, admission);
    let setting = if admission.account_limit_pause {
        seams.max_same_account_wait
    } else {
        broca_core::SameAccountWait::Minutes(0)
    };
    let now = (seams.now_ms)();
    let account = limited
        .attempt
        .served_account_ref
        .as_deref()
        .or_else(|| selection.and_then(|selection| selection.account_ref.as_deref()));
    let budget = PauseBudget {
        setting,
        cache_expiry_ms: if setting.enabled() {
            account_cache_expiry(
                writer,
                seams.provider,
                account,
                admission.auth_selection.as_ref(),
                &admission.render_config,
                now,
            )
            .await?
        } else {
            None
        },
    };
    Ok(limited.pause(StepId(step_id), now, error, selection, &budget))
}

async fn account_cache_expiry<W: Writer, P: Provider>(
    writer: &W,
    provider: &P,
    account: Option<&str>,
    frozen_selection: Option<&AuthSelection>,
    render_config: &serde_json::Value,
    now_ms: u64,
) -> Result<Option<u64>, LoopError> {
    if let Some(account) = account {
        if frozen_selection
            .filter(|selection| selection_uses_oauth(selection))
            .and_then(|selection| selection.account_ref.as_deref())
            .is_some_and(|frozen| frozen != account && same_account(frozen, account))
        {
            // A cold resume may have loaded evidence under the old spelling only. Load the
            // new spelling from the ledger rather than borrowing a timestamp whose actual
            // served organization is unknown.
            crate::transport::seed(writer, provider, Some(account), render_config, now_ms).await?;
        }
    }
    let accepted = account.and_then(|account| provider.last_accepted_at_ms(account));
    Ok(broca_core::session_account_cache_expiry_ms(
        accepted,
        render_config,
    ))
}

#[cfg(test)]
#[path = "account_limit_tests.rs"]
mod tests;
