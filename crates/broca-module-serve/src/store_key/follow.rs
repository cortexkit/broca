use std::collections::BTreeMap;
use std::future::{pending, Future};

use broca_core::clock::{wakes, SleepAwareInstant};
use futures::stream::{self, StreamExt};
use tokio::time::Instant;

use crate::account_routing::ListingCache;

use super::*;

impl KeyLoader {
    /// Shares the scoped listing with account routing and also refreshes it on idle machines,
    /// where no admissions would trigger discovery of a new grant. It is the one refresher the
    /// charge basis wakes when the vault's watch reports a change (see `listing_basis`).
    pub async fn run_following<F, Fut>(
        self,
        registry: broca_module::LineageRegistry,
        listing: Arc<ListingCache>,
        on_keys_loaded: F,
    ) where
        F: Fn() -> Fut,
        Fut: Future<Output = ()>,
    {
        let Some(source) = self.source.clone() else {
            self.recover_without_vault(&registry).await;
            return;
        };
        let stopping = registry.stopping_signal();
        let refresh = async {
            let mut delay = self.backoff.first;
            // A failed listing holds off the next attempt for its backoff, even when the
            // charge basis asks for a listing sooner.
            let mut not_before = SleepAwareInstant::now();
            // Every chat with an encrypted store waits for the vault to open, and the backoff can
            // have grown to a minute by then.
            let mut locked = false;
            let mut wakes = wakes();
            loop {
                let mut next = delay;
                let due_in = listing.refresh_due_in();
                let held_off = not_before.saturating_duration_since(SleepAwareInstant::now());
                if !due_in.is_zero() {
                    delay = self.backoff.first;
                    next = due_in;
                } else if !held_off.is_zero() {
                    next = held_off;
                } else if listing.begin_refresh() {
                    let ticket = listing.list_ticket();
                    let listed = tokio::select! {
                        biased;
                        _ = stopping.cancelled() => {
                            listing.end_refresh();
                            return;
                        }
                        listed = source.list() => listed,
                    };
                    locked = matches!(listed, Err(broca_subc::VaultError::VaultLocked));
                    if locked
                        || matches!(
                            listed,
                            Err(broca_subc::VaultError::NoConsumerIdentity { .. })
                        )
                    {
                        self.slot.first_keys_settled();
                    }
                    match listed {
                        Ok(listed) => {
                            listing.store_listed(ticket, listed);
                            delay = self.backoff.first;
                            // Early enough that the next listing lands before this one stops
                            // answering for the charge basis; at once when it was superseded.
                            next = listing.refresh_due_in();
                        }
                        Err(_) => {
                            // A malformed reply can contain credential data. Never echo it.
                            if locked {
                                self.slot.set_vault_locked(true);
                            }
                            not_before = SleepAwareInstant::now() + next;
                            delay = (delay * 2).min(self.backoff.max);
                        }
                    }
                    listing.end_refresh();
                }
                tokio::select! {
                    biased;
                    _ = stopping.cancelled() => return,
                    _ = tokio::time::sleep(next) => {}
                    _ = source.unlocked(), if locked => {
                        locked = false;
                        not_before = SleepAwareInstant::now();
                        delay = self.backoff.first;
                    }
                    _ = listing.listing_wanted() => {}
                    // The times above are worked out again, now with the sleep counted.
                    _ = wakes.changed() => {}
                }
            }
        };
        tokio::join!(
            refresh,
            self.follow_keys(registry, &listing, on_keys_loaded)
        );
    }

    async fn follow_keys<F, Fut>(
        &self,
        registry: broca_module::LineageRegistry,
        listing: &ListingCache,
        on_keys_loaded: F,
    ) where
        F: Fn() -> Fut,
        Fut: Future<Output = ()>,
    {
        let source = self.source.as_deref().expect("following requires a vault");
        let stopping = registry.stopping_signal();
        let ready = self.slot.open_without_key(&self.setup).await.is_ok();
        // Key reads and the first recovery sweep can run together. Later sweeps wait for the
        // preceding pass to finish so no two passes recover the same session at once.
        let mut first = Some(tokio::spawn({
            let registry = registry.clone();
            async move {
                let left = recover_sessions(&registry, None).await;
                // After recovery, so that it delays no session: only the release of an old
                // chat's messages waits for it.
                registry.complete_part_names().await;
                left
            }
        }));
        let mut left = Left::Everything;
        let mut changed = listing.watch();
        let mut retry = BTreeMap::<u16, (Instant, Duration)>::new();
        let mut selected = None;
        let mut warned_no_grants = false;
        'load: while !stopping.is_cancelled() {
            let current = listing.get();
            let granted = current
                .as_ref()
                .map_or_else(BTreeSet::new, |(rows, _)| granted_keys(rows));
            if current.is_some() {
                if granted.is_empty() {
                    self.slot.first_keys_settled();
                    // No read follows that could say whether the vault is still locked.
                    self.slot.set_vault_locked(false);
                    if !warned_no_grants {
                        warn_no_key(KeyUnavailable::NotFound);
                    }
                }
                warned_no_grants = granted.is_empty();
            }
            let mut runtime = self.slot.runtime();
            if let Some(runtime) = &runtime {
                runtime.deployment().set_granted(granted.clone());
            }
            log_selection_change(&mut selected, self.slot.key_id());
            let mut wanted = granted.clone();
            wanted.retain(|id| {
                !runtime
                    .as_ref()
                    .is_some_and(|r| r.deployment().has_key(*id))
            });
            retry.retain(|id, _| wanted.contains(id));
            let now = Instant::now();
            let due: Vec<_> = wanted
                .into_iter()
                .filter(|id| retry.get(id).is_none_or(|(at, _)| *at <= now))
                .collect();
            let mut reads = std::pin::pin!(stream::iter(due)
                .map(|id| async move { (id, read_key(source, id).await) })
                .buffer_unordered(4));
            let mut loaded = false;
            let mut answered = false;
            let mut listing_changed = false;
            while let Some((id, result)) = tokio::select! {
                biased;
                _ = stopping.cancelled() => break 'load,
                _ = changed.changed() => {
                    listing_changed = true;
                    None
                }
                read = reads.next() => read,
            } {
                let result = match result {
                    Ok(key) => self
                        .slot
                        .load_read_key(&self.setup, key)
                        .await
                        .map_err(|_| KeyUnavailable::Open),
                    Err(error) => Err(error),
                };
                answered |= !matches!(result, Err(KeyUnavailable::Unreachable));
                self.slot
                    .set_vault_locked(matches!(result, Err(KeyUnavailable::Locked)));
                match result {
                    Ok(()) => {
                        loaded = true;
                        retry.remove(&id);
                        if runtime.is_none() {
                            // Installing a key can open the runtime if it didn't open earlier.
                            runtime = self.slot.runtime();
                            if let Some(runtime) = &runtime {
                                runtime.deployment().set_granted(granted.clone());
                            }
                        }
                        log_selection_change(&mut selected, self.slot.key_id());
                    }
                    Err(reason) => {
                        let wait = match retry.get(&id) {
                            Some((_, wait)) => (*wait * 2).min(self.backoff.max),
                            None => {
                                warn_missing(id, reason);
                                self.backoff.first
                            }
                        };
                        retry.insert(id, (Instant::now() + wait, wait));
                    }
                }
            }
            if answered {
                self.slot.first_keys_settled();
            }
            if loaded {
                if let Some(pass) = first.take() {
                    let result = pass.await.unwrap_or(Left::Everything);
                    if ready {
                        left = result;
                    }
                }
                if stopping.is_cancelled() {
                    break;
                }
                left = match left {
                    Left::Nothing => Left::Nothing,
                    Left::Sessions(left) => recover_sessions(&registry, Some(&left)).await,
                    Left::Everything => recover_sessions(&registry, None).await,
                };
                // Recovery returns early once stopping begins; don't reopen sessions then.
                if stopping.is_cancelled() {
                    break;
                }
                self.reopen_refused(&registry).await;
                registry.complete_part_names().await;
                on_keys_loaded().await;
            }
            if listing_changed {
                continue;
            }
            let next = retry.values().map(|(at, _)| *at).min();
            tokio::select! {
                biased;
                _ = stopping.cancelled() => break,
                _ = changed.changed() => {},
                _ = async { if let Some(next) = next { tokio::time::sleep_until(next).await; } else { pending::<()>().await; } } => {},
            }
        }
        if let Some(pass) = first {
            let left = pass.await.unwrap_or(Left::Everything);
            if !matches!(left, Left::Nothing) {
                tracing::info!(target: "lifecycle", "store recovery deferred until next startup: module stopping before deployment key recovery");
            }
        }
    }

    async fn reopen_refused(&self, registry: &broca_module::LineageRegistry) {
        let refused = self.slot.take_refused();
        if refused.is_empty() {
            return;
        }
        let (opened, failed) = registry.reopen_key_deferred_sessions(refused, 4).await;
        tracing::info!(target: "session_storage", opened, failed = failed.len(),
            "retried sessions refused before their deployment key loaded");
        for (session, error) in failed {
            if broca_module::store_open::is_key_unavailable(&error) {
                self.slot.remember_refused(&session);
            } else if matches!(error, broca_module::registry::OpenError::ModuleStopping) {
                // Stopping can begin after the loader's last check. The session opens on demand
                // after the next start, so this is not a failure to report.
                tracing::info!(target: "session_storage", session = %session.session,
                    "a session refused before its deployment key loaded waits for the next start: the module is stopping");
            } else {
                tracing::warn!(
                    target: "session_storage",
                    session = %session.session,
                    error = %error,
                    "a session refused before its deployment key loaded could not be opened",
                )
            }
        }
    }
}

fn log_selection_change(previous: &mut Option<u16>, selected: Option<u16>) {
    if *previous == selected {
        return;
    }
    if let Some(key_id) = selected {
        tracing::info!(
            target: "session_storage",
            key_id,
            "new encrypted storage uses deployment key",
        )
    } else {
        tracing::info!(target: "session_storage", previous_key_id = *previous,
            "no deployment key is selected for new encrypted storage");
    }
    *previous = selected;
}
