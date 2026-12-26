//! Access to the cached vault listing for account admission and read-only heads.

use super::{AuthMethod, LiveLoopExecutor, RunError, VaultAuth, FALLBACK_METHOD};
use broca_core::refusal_fallback::RefusalFallbackMode;
use broca_module_serve::auth_routing::{credential_row, resolve_credential_id};
use broca_records::account_identity::same_account;
use broca_subc::vault::ScopedList;
use std::sync::Arc;

/// List the vault's credentials now and keep the answer as the latest listing.
pub async fn refresh_listing(vault: &VaultAuth) -> Option<Arc<ScopedList>> {
    let ticket = vault.listing.list_ticket();
    match vault.client.list_scoped().await {
        Ok(listing) => Some(vault.listing.store_listed(ticket, listing)),
        Err(error) => {
            tracing::warn!(
                target: "accounts",
                error = %error,
                "credential.list_scoped failed; account candidates keep the previous listing",
            );
            None
        }
    }
}

/// Return cached rows immediately, refreshing in the background if absent or stale.
pub(super) async fn latest_listing(vault: Arc<VaultAuth>) -> Option<Arc<ScopedList>> {
    match vault.listing.get() {
        Some((listing, stale)) => {
            if stale && vault.listing.begin_refresh() {
                tokio::spawn(async move {
                    refresh_listing(&vault).await;
                    vault.listing.end_refresh();
                });
            }
            Some(listing)
        }
        None => {
            if vault.listing.begin_refresh() {
                tokio::spawn(async move {
                    refresh_listing(&vault).await;
                    vault.listing.end_refresh();
                });
            }
            None
        }
    }
}

/// The login that a run waits for when routing says that `provider` needs a sign-in and no usable
/// login is listed: the one that ran out. Without any login there is nothing to wait for.
pub(super) fn login_to_wait_for(
    vault: &VaultAuth,
    provider: &str,
    pinned: Option<AuthMethod>,
) -> Result<(String, AuthMethod), RunError> {
    vault
        .listing
        .get()
        .and_then(|(listing, _)| {
            broca_module_serve::auth_routing::login_that_ran_out(&listing, provider, pinned)
        })
        .ok_or_else(|| {
            RunError::ProviderNotSignedIn(broca_core::run::ProviderNotSignedIn {
                provider: provider.to_owned(),
                model: None,
            })
        })
}

pub(super) async fn vault_login_is_missing(vault: &Arc<VaultAuth>, id: &str) -> bool {
    if vault.listing.get().is_none() {
        let _ = latest_listing(Arc::clone(vault)).await;
        return false;
    }
    // The cached rows can still be used for routing, but never to end a run. An empty
    // scoped view or a failed refresh cannot prove the credential is gone either.
    refresh_listing(vault).await.is_some_and(|listing| {
        !listing.credentials.is_empty()
            && !listing
                .credentials
                .iter()
                .any(|row| row.id == id && !matches!(row.state.as_str(), "retired" | "removed"))
    })
}

impl LiveLoopExecutor {
    pub(super) fn head_fallback_round_ended(
        &self,
        provider: &str,
        account: Option<&str>,
        resolved_credential: Option<&str>,
        live: bool,
    ) -> bool {
        // A running run keeps the settings it froze at admission. A new run uses the current mode.
        if !live && self.anthropic_fallbacks.mode != RefusalFallbackMode::Client {
            return true;
        }
        let (Some(vault), Some(account)) = (&self.vault, account) else {
            return false;
        };
        let Some((listing, _)) = vault
            .listing
            .get()
            .filter(|(list, _)| !list.credentials.is_empty())
        else {
            return false;
        };
        if resolved_credential.is_some_and(|id| {
            listing
                .credentials
                .iter()
                .find(|row| row.id == id)
                .is_none_or(|row| {
                    row.state != "active"
                        || row
                            .account_id
                            .as_deref()
                            .is_some_and(|current| !same_account(account, current))
                })
        }) {
            return true;
        }
        // A parked chat's next routed account is not known until admission. Keep showing the
        // round unless there is recorded evidence of a move or sign-out. The next step checks
        // the actual account and ends the round before sending if it has changed.
        if live || self.routing.is_some() || self.provider_base_url.is_some() {
            return false;
        }
        let key = resolve_credential_id(provider, None, None, &vault.methods, FALLBACK_METHOD);
        credential_row(&listing, &key)
            .ok()
            .flatten()
            .and_then(|row| row.account_id.as_deref())
            .is_some_and(|current| !same_account(account, current))
    }
}
