//! The packages in memory, so that the pages of one are cut from bytes made once.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use broca_session_store::backend::SessionBackend;
use broca_session_store::record::HarnessPackage;
use broca_session_store::session::{Position, Session};
use tokio::time::Instant;

use super::{Package, MAX_BYTES};
use crate::memory_relief::note_large_free;

/// How long a package stays after its last page was read. A reader asks for the next page at
/// once, so one that didn't come by then is done or gone, and the package can be made again.
const IDLE: Duration = Duration::from_secs(5 * 60);

/// What a package is made from and a freeze can still change: where the messages in use begin, and
/// the view that applies to them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct MadeFrom {
    in_use_from: u64,
    view: Option<String>,
}

impl MadeFrom {
    pub fn of<B: SessionBackend>(session: &Session<B>) -> Self {
        let applied = session.operations.view_applied.as_ref();
        Self {
            in_use_from: session.conversation.window_start(),
            view: applied.map(|applied| applied.view.checksum.clone()),
        }
    }
}

/// A package and what it was made for.
#[derive(Clone)]
pub(crate) struct Held {
    pub package_id: String,
    pub receipt: HarnessPackage,
    pub package: Arc<Package>,
    pub made_from: MadeFrom,
    /// Where the session stood when it last said that the package is still there. While it stands
    /// there, nothing about the package can have changed.
    pub seen_at: Option<Position>,
}

struct Slot {
    held: Held,
    used: Instant,
}

/// At most one package for each session, by the session's address, and [`MAX_BYTES`] of them.
#[derive(Default)]
pub(crate) struct Packages {
    slots: Mutex<HashMap<String, Slot>>,
    /// Held while a package is made, so that one being made and those in memory stay within
    /// [`MAX_BYTES`], and two readers of one package don't both make it.
    pub making: tokio::sync::Mutex<()>,
    /// Held while a file is read for a page, so that at most one is read into memory at a time.
    pub reading: tokio::sync::Mutex<()>,
}

impl Packages {
    /// The package `package_id` of the session at `addr`, if it is in memory.
    pub fn get(&self, addr: &str, package_id: &str) -> Option<Held> {
        let mut slots = self.slots.lock().unwrap();
        let slot = slots.get_mut(addr)?;
        if slot.held.package_id != package_id {
            return None;
        }
        slot.used = Instant::now();
        Some(slot.held.clone())
    }

    /// Notes that the package `package_id` was still there when the session at `addr` stood at
    /// `position`.
    pub fn seen(&self, addr: &str, package_id: &str, position: Position) {
        let mut slots = self.slots.lock().unwrap();
        if let Some(slot) = slots.get_mut(addr) {
            if slot.held.package_id == package_id {
                slot.held.seen_at = Some(position);
            }
        }
    }

    /// Keeps `held` as the only package of the session at `addr`.
    pub fn keep(self: &Arc<Self>, addr: &str, held: Held) {
        self.make_room(held.package.held());
        let package_id = held.package_id.clone();
        let slot = Slot {
            held,
            used: Instant::now(),
        };
        let replaced = self.slots.lock().unwrap().insert(addr.to_owned(), slot);
        freed(replaced);
        tokio::spawn(drop_when_idle(
            Arc::downgrade(self),
            addr.to_owned(),
            package_id,
        ));
    }

    /// Drops the packages used longest ago until `bytes` more fit.
    pub fn make_room(&self, bytes: usize) {
        loop {
            let mut slots = self.slots.lock().unwrap();
            let held: usize = slots.values().map(|slot| slot.held.package.held()).sum();
            if held + bytes <= MAX_BYTES {
                return;
            }
            let oldest = slots.iter().min_by_key(|(_, slot)| slot.used);
            let Some(oldest) = oldest.map(|(addr, _)| addr.clone()) else {
                return;
            };
            let dropped = slots.remove(&oldest);
            drop(slots);
            freed(dropped);
        }
    }

    /// Drops what is kept of the session at `addr`: `package_id`, or whichever package it is.
    pub fn forget(&self, addr: &str, package_id: Option<&str>) {
        let mut slots = self.slots.lock().unwrap();
        let named = |slot: &Slot| package_id.is_none_or(|id| slot.held.package_id == id);
        if slots.get(addr).is_some_and(named) {
            let dropped = slots.remove(addr);
            drop(slots);
            freed(dropped);
        }
    }

    #[cfg(test)]
    pub fn kept(&self) -> usize {
        self.slots.lock().unwrap().len()
    }
}

/// Lets the allocator give the bytes of a dropped package back.
fn freed(slot: Option<Slot>) {
    if let Some(slot) = slot {
        let bytes = slot.held.package.held() as u64;
        drop(slot);
        note_large_free(bytes);
    }
}

async fn drop_when_idle(packages: Weak<Packages>, addr: String, package_id: String) {
    let mut at = Instant::now() + IDLE;
    loop {
        tokio::time::sleep_until(at).await;
        let Some(packages) = packages.upgrade() else {
            return;
        };
        let used = {
            let slots = packages.slots.lock().unwrap();
            let slot = slots.get(&addr);
            slot.filter(|slot| slot.held.package_id == package_id)
                .map(|slot| slot.used)
        };
        match used {
            None => return,
            Some(used) if used + IDLE <= Instant::now() => {
                packages.forget(&addr, Some(&package_id));
                return;
            }
            Some(used) => at = used + IDLE,
        }
    }
}
