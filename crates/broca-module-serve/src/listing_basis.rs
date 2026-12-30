//! The vault's charge basis per credential, and when it can be believed.
//!
//! `credential.list_scoped` says, for each row, whether the vault classifies that sign-in as
//! metered or covered by a plan ([`ScopedCredential::vault_charge_basis`]). Account routing
//! keeps whichever listing completed last; a basis can't be read that loosely, because a listing
//! that started before the vault changed a row can complete after a newer one and would put
//! the old basis back. So the basis is kept here as its own snapshot, with these rules:
//!
//! - Every list call takes a [`ListTicket`] when it starts. The ticket records how many
//!   invalidations had happened by then.
//! - An invalidation (the vault's watch reporting a changed inventory, a gap in its notices, or
//!   the watch ending or breaking) supersedes every ticket taken before it. A listing on a
//!   superseded ticket still updates account routing's rows, but never the basis snapshot.
//! - Of the listings that are not superseded, the one that started last wins, whatever order
//!   they complete in.
//! - A snapshot answers for [`LISTING_MAX_AGE`] after its list call started, and not after an
//!   invalidation, until a listing that started after it is consumed. Past that age the answer
//!   is unknown, so an outage never stretches an old answer. The time that the computer slept
//!   counts, so neither does a closed laptop.
//! - A plan-covered answer the vault gave an end time (`charge_basis_until_ms`) is unknown from
//!   that time on, read on the module's clock.
//!
//! Unknown is `None`, and the caller treats it as it would a vault that never classified the row.
//!
//! [`ScopedCredential::vault_charge_basis`]: broca_subc::vault::ScopedCredential::vault_charge_basis

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use broca_core::clock::SleepAwareInstant;
use broca_core::ChargeBasis;
use broca_subc::vault::{ScopedList, WatchAction, WatchNotice, WatchTracker};
use tokio::time::Duration;

use crate::account_routing::{ListingCache, LISTING_MAX_AGE};

/// When the listing refresher reads the basis again, measured from the start of the list call
/// that produced it: three quarters of [`LISTING_MAX_AGE`], so the next listing normally lands
/// before the current one stops answering.
pub(crate) const BASIS_REFRESH_AFTER: Duration =
    Duration::from_millis(LISTING_MAX_AGE.as_millis() as u64 * 3 / 4);

#[derive(Default)]
pub(crate) struct ListingBasis {
    state: Mutex<BasisState>,
    /// Wakes the listing refresher when the basis needs a listing that started after now.
    wanted: tokio::sync::Notify,
    /// The module's clock, which the vault's plan end times (`charge_basis_until_ms`, epoch
    /// milliseconds) are compared with. Until the module hands its clock over, the default
    /// clock reads real time.
    clock: Mutex<broca_core::Clock>,
}

#[derive(Default)]
struct BasisState {
    /// How many invalidations have happened.
    generation: u64,
    /// The next ticket's start order.
    next_order: u64,
    /// Set when the inventory may have changed and no list call has started since.
    reread: bool,
    snapshot: Option<Snapshot>,
}

struct Snapshot {
    generation: u64,
    order: u64,
    started: SleepAwareInstant,
    view: String,
    rows: HashMap<String, Option<RowBasis>>,
}

/// One row's recognized basis and the time the vault says it stops applying, if any.
#[derive(Clone, Copy)]
struct RowBasis {
    basis: ChargeBasis,
    until_ms: Option<u64>,
}

impl BasisState {
    /// The snapshot when no invalidation has superseded it, whatever its age.
    fn unsuperseded(&self) -> Option<&Snapshot> {
        self.snapshot
            .as_ref()
            .filter(|snapshot| snapshot.generation == self.generation)
    }
}

/// When a list call started, relative to the basis invalidations. Take it before sending the
/// call and hand it back with the call's listing.
#[derive(Clone, Copy, Debug)]
pub struct ListTicket {
    generation: u64,
    order: u64,
    started: SleepAwareInstant,
}

impl ListingBasis {
    fn want_listing(&self, state: &mut BasisState) {
        state.reread = true;
        self.wanted.notify_one();
    }
}

impl ListingCache {
    /// Start a list call: the ticket to hand to [`Self::store_listed`] with its listing. A list
    /// call started now also answers any earlier request for a new listing.
    pub fn list_ticket(&self) -> ListTicket {
        let mut state = self.basis.state.lock().unwrap();
        state.reread = false;
        state.next_order += 1;
        ListTicket {
            generation: state.generation,
            order: state.next_order,
            started: SleepAwareInstant::now(),
        }
    }

    /// Keep `listing`, read by the call `ticket` started, as the latest; it also becomes the
    /// charge-basis snapshot unless an invalidation or a later-started listing supersedes it.
    pub fn store_listed(&self, ticket: ListTicket, listing: ScopedList) -> Arc<ScopedList> {
        {
            let mut state = self.basis.state.lock().unwrap();
            let newer_held = state
                .unsuperseded()
                .is_some_and(|held| held.order > ticket.order);
            if ticket.generation == state.generation && !newer_held {
                state.snapshot = Some(Snapshot {
                    generation: ticket.generation,
                    order: ticket.order,
                    started: ticket.started,
                    view: listing.view.clone(),
                    rows: basis_rows(&listing),
                });
            }
        }
        self.store(listing)
    }

    /// Compare the vault's plan end times with `clock`, the clock the rest of the module keeps
    /// time by.
    pub fn use_clock(&self, clock: broca_core::Clock) {
        *self.basis.clock.lock().unwrap() = clock;
    }

    /// The vault's charge basis for the credential with exactly this vault id: `Some` only for
    /// a metered or plan-covered row of a current snapshot. `None` for an unknown, missing,
    /// duplicated or incoherent row, for a plan-covered answer whose end time has passed, and
    /// for every row while the snapshot is invalidated or older than [`LISTING_MAX_AGE`].
    pub fn charge_basis(&self, vault_id: &str) -> Option<ChargeBasis> {
        let row = {
            let state = self.basis.state.lock().unwrap();
            let snapshot = state.unsuperseded()?;
            if snapshot.started.elapsed() >= LISTING_MAX_AGE {
                // Right after a sleep the refresher hasn't noticed yet that its listing is old.
                self.basis.wanted.notify_one();
                return None;
            }
            snapshot.rows.get(vault_id).copied().flatten()?
        };
        match (row.basis, row.until_ms) {
            // A plan answer past its end time is no longer a confirmed plan-covered answer, so
            // the sign-in is treated as unclassified and gets its spending check. A metered
            // answer stays metered whatever its end time says: it never exempts anything.
            (ChargeBasis::SubscriptionIncluded, Some(until_ms))
                if self.basis.clock.lock().unwrap().now_ms() >= until_ms =>
            {
                None
            }
            (basis, _) => Some(basis),
        }
    }

    /// The inventory may have changed: no listing started before now may answer for the basis,
    /// and the refresher is asked for a new one.
    pub fn invalidate_charge_basis(&self) {
        let mut state = self.basis.state.lock().unwrap();
        state.generation += 1;
        self.basis.want_listing(&mut state);
    }

    /// Act on one watch notice. `tracker` belongs to the watch the notice came on. A first
    /// notice, a gap in the sequence, a new epoch or a view other than the current snapshot's
    /// invalidates the basis; a change of the keys digest alone asks for a listing without
    /// invalidating, because the basis is part of the view.
    pub(crate) fn observe_watch_notice(&self, tracker: &mut WatchTracker, notice: &WatchNotice) {
        let mut state = self.basis.state.lock().unwrap();
        let view = state.unsuperseded().map(|snapshot| snapshot.view.clone());
        let have_view = view.is_some();
        // Without a current snapshot no digest matches, so the notice always asks for a listing.
        tracker.inventory_read(view.unwrap_or_default());
        if let WatchAction::Reread { inventory, keys } = tracker.notice(notice) {
            if inventory {
                state.generation += 1;
            }
            if inventory || keys || !have_view {
                self.basis.want_listing(&mut state);
            }
            tracker.keys_read(notice.keys.clone());
        }
    }

    /// How long until the listing refresher should list again: zero when account routing's rows
    /// are missing or stale, or when the basis needs a listing (an invalidation, an unanswered
    /// request for one, no current snapshot); otherwise until the snapshot reaches
    /// [`BASIS_REFRESH_AFTER`].
    pub(crate) fn refresh_due_in(&self) -> Duration {
        if !matches!(self.get(), Some((_, false))) {
            return Duration::ZERO;
        }
        let state = self.basis.state.lock().unwrap();
        match state.unsuperseded() {
            Some(snapshot) if !state.reread => {
                BASIS_REFRESH_AFTER.saturating_sub(snapshot.started.elapsed())
            }
            _ => Duration::ZERO,
        }
    }

    /// Resolves when the basis asks for a new listing. A request made while nobody waits is
    /// kept for the next wait, and requests in between coalesce into one.
    pub(crate) async fn listing_wanted(&self) {
        self.basis.wanted.notified().await;
    }
}

/// Each row's basis by exact vault id. A duplicated id answers `None`: the vault named two rows
/// the same, and neither can be told to be the one a credential read resolves.
fn basis_rows(listing: &ScopedList) -> HashMap<String, Option<RowBasis>> {
    let mut rows = HashMap::with_capacity(listing.credentials.len());
    for row in &listing.credentials {
        rows.entry(row.id.clone())
            .and_modify(|basis| *basis = None)
            .or_insert_with(|| {
                row.vault_charge_basis().map(|basis| RowBasis {
                    basis,
                    until_ms: row.charge_basis_until_ms,
                })
            });
    }
    rows
}

#[cfg(test)]
#[path = "listing_basis_tests.rs"]
pub(crate) mod tests;
