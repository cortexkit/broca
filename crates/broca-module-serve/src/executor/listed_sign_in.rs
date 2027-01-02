//! A run reads its sign-in from the vault once, when it starts, and an API key never expires. So
//! when somebody removes a key, because it leaked for example, the run would go on with the copy it
//! holds until it ends. This looks before each request of the run at the vault's listing, which the
//! process keeps current anyway, and stops the run from sending with a sign-in that was taken away.
//!
//! The run then does what it does when its sign-in is lost for good: it asks routing for another
//! account, and otherwise pauses until somebody signs in. Replacing a key in place is different:
//! the account stays the same, and the next attempt reads that same key at its new version.
//!
//! Only the run's own provider needs this. The models a run falls back to after a refusal belong to
//! the same provider and use the same sign-in, and a side question to a chat reads its sign-in from
//! the vault each time.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use broca_provider::credential_refresh::{
    ExpiringRefresh, ExpiringRefreshFuture, RefreshFuture, RefreshedSecret, SecretRefresher,
    SharedSecretRefresher,
};
use broca_subc::vault::{ScopedCredential, ScopedList};

use super::{
    names_another, token_keeps_grant, AuthMethod, AuthResolution, LiveLoopExecutor, VaultAuth,
};

impl LiveLoopExecutor {
    /// How a run admitted with `resolution` renews its token, with the look at the vault's listing
    /// before each request. `None` when the vault gave the run no token.
    pub(super) fn run_refresher(
        &self,
        resolution: &AuthResolution,
    ) -> Option<SharedSecretRefresher> {
        let refresh = resolution.in_run_refresh.as_ref()?;
        let renews = refresh.refresher.clone();
        let selection = resolution.selection.as_ref();
        let credential_id = selection.and_then(|chosen| chosen.resolved_credential_id.clone());
        let (Some(vault), Some(credential_id)) = (&self.vault, credential_id) else {
            return Some(renews);
        };
        let at_start = vault.listing.get().map(|(listing, _)| listing);
        let incarnation = at_start.as_ref().and_then(|listing| {
            let row = listing
                .credentials
                .iter()
                .find(|row| row.id == credential_id);
            row.and_then(|row| row.incarnation.clone())
        });
        Some(SharedSecretRefresher(Arc::new(ListedSignIn {
            vault: Arc::clone(vault),
            credential_id,
            renews,
            granted_account: refresh.granted_account.clone(),
            served_version: Arc::clone(&refresh.served_version),
            at_start,
            incarnation: Mutex::new(incarnation),
        })))
    }
}

struct ListedSignIn {
    vault: Arc<VaultAuth>,
    credential_id: String,
    renews: SharedSecretRefresher,
    granted_account: Option<(String, AuthMethod)>,
    served_version: Arc<AtomicU64>,
    /// The listing at hand when the run got its token. The vault's answer with the token is newer,
    /// so this listing can't show that the sign-in was taken away since.
    at_start: Option<Arc<ScopedList>>,
    /// The vault's name for the very sign-in the token came from, once a listing told it. Another
    /// sign-in under the same id has another one.
    incarnation: Mutex<Option<String>>,
}

/// A renewal of an OAuth token is not a change of key. It has its own expiry check.
pub(super) fn key_version(row: &ScopedCredential) -> Option<u64> {
    matches!(row.auth_method.as_deref(), Some("apikey" | "gateway")).then_some(row.record_version)
}

enum Change {
    Lost(&'static str),
    Key(u64),
}

impl ListedSignIn {
    /// Only successful listings reach the cache. An empty one means the vault lets us see no
    /// sign-ins, not that it failed to answer. An old listing proves nothing about a removal.
    fn change(&self) -> Option<Change> {
        let (listing, old) = self.vault.listing.get()?;
        let same = |start: &Arc<ScopedList>| Arc::ptr_eq(start, &listing);
        if old || self.at_start.as_ref().is_some_and(same) {
            return None;
        }
        let row = listing
            .credentials
            .iter()
            .find(|row| row.id == self.credential_id);
        let Some(row) = row else {
            let known = self.vault.listing.was_listed(&self.credential_id);
            return known.then_some(Change::Lost("removed"));
        };
        if !row.operations.iter().any(|op| op == "read") {
            return Some(Change::Lost("no_read_grant"));
        }
        if matches!(row.state.as_str(), "retired" | "removed") {
            return Some(Change::Lost("retired"));
        }
        let mut held = self
            .incarnation
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if names_another(&held, &row.incarnation) {
            return Some(Change::Lost("replaced"));
        }
        if held.is_none() {
            held.clone_from(&row.incarnation);
        }
        // A restore can put a lower version back. The scoped read, not the version's order,
        // decides which key is current.
        key_version(row)
            .filter(|&version| version != self.served_version.load(Ordering::SeqCst))
            .map(Change::Key)
    }

    async fn replace_key(&self, version: u64) -> ExpiringRefresh<RefreshedSecret> {
        let vault = &self.vault;
        let id = &self.credential_id;
        let old = self.served_version.load(Ordering::SeqCst);
        vault.cache.evict_version(id, old);
        let got = vault.client.get_scoped(id, None).await;
        // Never send the old key if the replacement couldn't be read, or another change
        // overtook the read. The usual pause and account selection handle this loss.
        let Ok(token) = got.result else {
            return ExpiringRefresh::NeedsReauth {
                held_expires_at_ms: None,
            };
        };
        if token.record_version != version
            || !token_keeps_grant(&token, id, self.granted_account.as_ref())
            || token
                .resolved_credential_id
                .as_ref()
                .is_some_and(|served| served != id)
            || !matches!(self.change(), Some(Change::Key(current)) if current == version)
        {
            return ExpiringRefresh::NeedsReauth {
                held_expires_at_ms: None,
            };
        }
        vault.cache.insert(id.clone(), token.clone());
        self.served_version.store(version, Ordering::SeqCst);
        ExpiringRefresh::Token(RefreshedSecret {
            evidence: broca_protocol::CredentialRefresh {
                vault_op: broca_core::VaultReadOp::GetScoped.as_str().into(),
                min_ttl_ms: None,
                force_refresh: false,
                record_version: Some(version),
                reason: Some(broca_protocol::CredentialRefresh::REASON_REPLACED.into()),
            },
            account_ref: token.account_id,
            hosts: broca_provider::credential_hosts::CredentialHosts::from_record(
                token.hosts.as_deref(),
            ),
            secret: token.token,
        })
    }
}

impl SecretRefresher for ListedSignIn {
    fn refresh_rejected_secret(&self, status: u16) -> RefreshFuture<'_, RefreshedSecret> {
        self.renews.0.refresh_rejected_secret(status)
    }

    fn note_unrecovered_rejection(&self, status: u16) {
        self.renews.0.note_unrecovered_rejection(status);
    }

    fn refresh_expiring_secret(&self) -> ExpiringRefreshFuture<'_, RefreshedSecret> {
        let how = match self.change() {
            None => return self.renews.0.refresh_expiring_secret(),
            Some(Change::Key(version)) => return Box::pin(self.replace_key(version)),
            Some(Change::Lost(how)) => how,
        };
        // Another run can have cached the token of the sign-in that replaced this one. The cache
        // doesn't answer with a token of the old one, so an answer is that newer token.
        if how != "replaced" || self.vault.cache.get(&self.credential_id).is_none() {
            self.vault.cache.evict(&self.credential_id);
        }
        tracing::warn!(
            target: "credentials",
            vault_id = %self.credential_id,
            how,
            "a run's sign-in was taken out of the vault; its token isn't sent any more",
        );
        // Without an expiry the token isn't sent once more, as one would be that still has time.
        Box::pin(async {
            ExpiringRefresh::NeedsReauth {
                held_expires_at_ms: None,
            }
        })
    }
}
