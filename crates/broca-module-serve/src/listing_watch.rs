//! Following the vault's `auth.watch_scoped` so the shared listing is read again when the
//! vault's inventory changes, instead of only when it ages out.
//!
//! One task holds one watch at a time on a vault route of its own. It never lists anything
//! itself: a notice that the inventory changed invalidates the charge-basis snapshot and wakes
//! the one listing refresher that already keeps [`ListingCache`] current (see
//! `store_key::follow`), so every listing still goes through the same single-flight refresh and
//! the same failure handling. Account routing's rows are unaffected until that listing lands.
//!
//! How each ending is handled:
//!
//! - refused (`RESPONSE` with a refusal): the basis is invalidated and the watch is not opened
//!   again; the periodic listing carries on alone;
//! - `unknown_method` (a vault without the watch): not opened again; the periodic listing
//!   carries on alone, and a listing counts for the basis only while it is fresh;
//! - ended by the vault, or lost (route or connection gone, a malformed notice, a full local
//!   queue): the basis is invalidated and the watch reopens after a backoff that starts at half
//!   a second, doubles to a minute, and starts over once a watch delivers a notice;
//! - the module stopping: the watch is dropped, which closes its route, and the task returns.

use std::sync::Arc;

use async_trait::async_trait;
use broca_subc::vault::{ScopedWatch, ScopedWatchEvent, WatchTracker};
use broca_subc::VaultError;
use tokio::time::Duration;
use tokio_util::sync::CancellationToken;

use crate::account_routing::ListingCache;

/// The first wait before watching again after a watch ended or could not open.
const WATCH_RETRY_FIRST: Duration = Duration::from_millis(500);
/// The longest wait between attempts.
const WATCH_RETRY_MAX: Duration = Duration::from_secs(60);

/// Where the watch is opened: the vault client in production, a script in tests.
#[async_trait]
pub trait ScopedWatchSource: Send + Sync {
    async fn open(&self) -> Result<Box<dyn ScopedWatchFeed>, VaultError>;
}

/// One open watch. Dropping it ends the watch.
#[async_trait]
pub trait ScopedWatchFeed: Send {
    async fn next(&mut self) -> ScopedWatchEvent;
}

#[async_trait]
impl ScopedWatchSource for broca_subc::VaultClient {
    async fn open(&self) -> Result<Box<dyn ScopedWatchFeed>, VaultError> {
        Ok(Box::new(self.watch_scoped().await?))
    }
}

#[async_trait]
impl ScopedWatchFeed for ScopedWatch {
    async fn next(&mut self) -> ScopedWatchEvent {
        ScopedWatch::next(self).await
    }
}

/// Follow the vault's watch for `listing` until `stopping` fires or the vault says the watch
/// can't be served. Spawn it; it never blocks the caller's startup.
pub async fn follow_scoped_watch(
    source: Arc<dyn ScopedWatchSource>,
    listing: Arc<ListingCache>,
    stopping: CancellationToken,
) {
    let mut tracker = WatchTracker::default();
    let mut retry = WATCH_RETRY_FIRST;
    loop {
        let opened = tokio::select! {
            biased;
            _ = stopping.cancelled() => return,
            opened = source.open() => opened,
        };
        match opened {
            Ok(mut feed) => {
                tracker.opened();
                loop {
                    let event = tokio::select! {
                        biased;
                        _ = stopping.cancelled() => return,
                        event = feed.next() => event,
                    };
                    match event {
                        ScopedWatchEvent::Notice(notice) => {
                            listing.observe_watch_notice(&mut tracker, &notice);
                            retry = WATCH_RETRY_FIRST;
                        }
                        ScopedWatchEvent::Refused(error) => {
                            tracker.refused();
                            listing.invalidate_charge_basis();
                            tracing::warn!(
                                target: "accounts",
                                error = %error,
                                "the vault refused the scoped inventory watch; the listing is refreshed on its timer only",
                            );
                            return;
                        }
                        ScopedWatchEvent::Unsupported => {
                            tracker.unknown_method();
                            tracing::info!(target: "accounts",
                                "the vault does not serve auth.watch_scoped; the listing is refreshed on its timer only");
                            return;
                        }
                        ScopedWatchEvent::Ended => {
                            tracker.closed();
                            listing.invalidate_charge_basis();
                            break;
                        }
                        ScopedWatchEvent::Lost(reason) => {
                            tracker.route_lost();
                            listing.invalidate_charge_basis();
                            tracing::debug!(target: "accounts", %reason, "scoped inventory watch lost");
                            break;
                        }
                    }
                }
            }
            Err(VaultError::NoConsumerIdentity { .. }) => return,
            Err(error) => {
                tracing::debug!(target: "accounts", %error, "scoped inventory watch did not open");
            }
        }
        tokio::select! {
            biased;
            _ = stopping.cancelled() => return,
            _ = tokio::time::sleep(retry) => {}
        }
        retry = (retry * 2).min(WATCH_RETRY_MAX);
    }
}

#[cfg(test)]
#[path = "listing_watch_tests.rs"]
mod tests;
