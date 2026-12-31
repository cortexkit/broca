use super::{chatgpt_account, AuthHandle, ErrorClass, ProviderError};
use crate::credential_refresh::RefreshedCredential;
use broca_records::account_identity::same_account;

pub(super) fn changed_vault_account<'a>(
    frozen: &str,
    served: Option<&'a str>,
    oauth: bool,
) -> Option<&'a str> {
    served.filter(|served| {
        if oauth {
            !same_account(frozen, served)
        } else {
            frozen != *served
        }
    })
}

pub(super) fn account_changed_error(frozen: &str, served: &str) -> ProviderError {
    ProviderError {
        provider_details: None,
        cause: None,
        provider_subcode: None,
        refusal: None,
        class: ErrorClass::Auth,
        message: format!(
            "credential account changed: frozen account {frozen}, served account {served}; \
             re-admission required"
        ),
        provider_code: Some("account_changed".into()),
        status: None,
        retry_after_secs: None,
        resets_at_ms: None,
        resets_at_source: None,
        limit_window: None,
        account_ref: None,
        credential_id: None,
        affordable_max_tokens: None,
        account_continue: None,
        media_failure: None,
        pool_reset: None,
    }
}

/// ChatGPT carries a separate account claim in its headers. The header must stay an exact
/// match even if the vault record has no account, as a re-login can change the claim.
pub(super) fn refreshed_account_changed_error(
    frozen: Option<&str>,
    sent_auth: &AuthHandle,
    refreshed: &RefreshedCredential,
    oauth: bool,
) -> Option<ProviderError> {
    let sent_account = chatgpt_account(sent_auth);
    let frozen = frozen.or(sent_account)?;
    let changed =
        changed_vault_account(frozen, refreshed.account_ref.as_deref(), oauth).or_else(|| {
            sent_account.and_then(|_| {
                // An absent JWT claim shapes an empty account header and must also be refused.
                let served = chatgpt_account(&refreshed.auth).unwrap_or("");
                (served != frozen).then_some(served)
            })
        })?;
    Some(account_changed_error(frozen, changed))
}
