//! Folder evidence at one exact run-index path and bind. Retirement excludes its live users.

use std::collections::{HashMap, HashSet};
use std::ffi::{OsStr, OsString};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, LazyLock, Mutex, Weak};
use std::time::{Duration, Instant};

use broca_protocol::BindIdentity;

pub(crate) mod retirement;

#[derive(Clone, Default, PartialEq, Eq, Hash)]
struct BindKey(OsString, String, String);

impl From<&BindIdentity> for BindKey {
    fn from(bind: &BindIdentity) -> Self {
        Self(
            bind.project_root.as_os_str().to_owned(),
            bind.harness.clone(),
            bind.session.clone(),
        )
    }
}

enum Slot {
    Claimed(Option<Weak<Fence>>),
    AfterFailure {
        generation: u64,
        pending: Option<Failure>,
        uncertain: bool,
    },
}

type Key = (OsString, BindKey);
#[derive(Default)]
struct Fences {
    slots: HashMap<Key, Slot>,
    closing: HashSet<Key>,
}
// Only a write failure needs state after the last ticket and writer leave.
static FENCES: LazyLock<Mutex<Fences>> = LazyLock::new(Mutex::default);
static RELEASED: Condvar = Condvar::new();

#[derive(Default)]
pub(super) struct Fence {
    pub(super) state: Mutex<BindState>,
    pub(super) closing: AtomicBool,
    pub(super) in_flight: std::sync::atomic::AtomicUsize,
    pub(super) abandoned: std::sync::atomic::AtomicUsize,
}

#[derive(Default)]
pub(super) struct BindState {
    // Only applied final invalidation closes the claim to further writes.
    pub(super) retired: bool,
    pub(super) generation: u64,
    pub(super) failure: Option<Failure>,
    pub(super) starts: std::collections::BTreeMap<u64, usize>,
    pub(super) uncertain: bool,
}

pub(super) struct Failure {
    heard_folder: bool,
}

impl BindState {
    pub(super) fn heard_folder(&self) -> bool {
        self.failure.as_ref().is_some_and(|mark| mark.heard_folder)
    }

    pub(super) fn fail(&mut self, heard_folder: bool) {
        self.failure = Some(Failure {
            heard_folder: heard_folder || self.heard_folder(),
        });
        self.generation = self
            .generation
            .checked_add(1)
            .expect("folder fence exhausted");
    }

    pub(super) fn absorb_abandoned(&mut self, fence: &Fence) {
        let flags = fence.abandoned.swap(0, std::sync::atomic::Ordering::AcqRel);
        if self.retired {
            return;
        }
        for _ in 0..(flags >> 1) {
            self.fail(flags & 1 != 0);
        }
    }
}

pub(crate) struct Claim {
    key: Key,
    pub(super) fence: Arc<Fence>,
}

impl Claim {
    pub(super) fn take(path: &OsStr, bind: &BindIdentity) -> Option<Self> {
        Self::acquire(path, bind, false)
    }

    pub(super) fn join(path: &OsStr, bind: &BindIdentity) -> Option<Self> {
        Self::acquire(path, bind, true)
    }

    fn acquire(path: &OsStr, bind: &BindIdentity, share: bool) -> Option<Self> {
        let key = (path.to_owned(), BindKey::from(bind));
        let mut entries = FENCES.lock().expect("folder fence registry poisoned");
        if entries.closing.contains(&key) {
            return None;
        }
        Self::acquire_slot(&mut entries.slots, key, share)
    }

    pub(super) fn take_after_live(
        path: &OsStr,
        bind: &BindIdentity,
        bound: Duration,
    ) -> Option<Self> {
        let key = (path.to_owned(), BindKey::from(bind));
        let until = Instant::now() + bound;
        let mut entries = FENCES.lock().expect("folder fence registry poisoned");
        if !entries.closing.insert(key.clone()) {
            return None;
        }
        Self::set_closing(&entries, &key, true);
        while let Some(Slot::Claimed(Some(_))) = entries.slots.get(&key) {
            let remaining = until.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                Self::set_closing(&entries, &key, false);
                entries.closing.remove(&key);
                return None;
            }
            entries = RELEASED
                .wait_timeout(entries, remaining)
                .expect("folder fence registry poisoned")
                .0;
        }
        entries.closing.remove(&key);
        Self::acquire_slot(&mut entries.slots, key, false)
    }

    fn set_closing(entries: &Fences, key: &Key, closing: bool) {
        if let Some(Slot::Claimed(Some(fence))) = entries.slots.get(key) {
            if let Some(fence) = fence.upgrade() {
                fence.closing.store(closing, Ordering::Release);
            }
        }
    }

    fn acquire_slot(entries: &mut HashMap<Key, Slot>, key: Key, share: bool) -> Option<Self> {
        let mut fence = Fence::default();
        if let Some(Slot::Claimed(existing)) = entries.get(&key) {
            let fence = share.then_some(existing.as_ref()).flatten()?.upgrade()?;
            return Some(Self { key, fence });
        }
        let prior = entries.remove(&key);
        match prior {
            Some(Slot::AfterFailure {
                generation,
                pending,
                uncertain,
            }) => {
                let state = fence.state.get_mut().expect("new fence");
                state.generation = generation;
                state.failure = pending;
                state.uncertain = uncertain;
            }
            None => {}
            Some(Slot::Claimed(_)) => unreachable!("checked the slot under the registry lock"),
        }
        let fence = Arc::new(fence);
        entries.insert(
            key.clone(),
            Slot::Claimed(share.then(|| Arc::downgrade(&fence))),
        );
        Some(Self { key, fence })
    }

    pub(super) fn is_for_path(&self, path: &OsStr) -> bool {
        self.key.0 == path
    }

    pub(super) fn is_for_bind(&self, bind: &BindIdentity) -> bool {
        self.key.1 == BindKey::from(bind)
    }
}

#[cfg(test)]
pub(super) fn registered(path: &OsStr, bind: &BindIdentity) -> bool {
    FENCES
        .lock()
        .expect("folder fence registry poisoned")
        .slots
        .contains_key(&(path.to_owned(), BindKey::from(bind)))
}

#[cfg(test)]
pub(super) fn closed_slot(path: &OsStr, bind: &BindIdentity) -> Option<(u64, Option<bool>)> {
    match FENCES
        .lock()
        .expect("folder fence registry poisoned")
        .slots
        .get(&(path.to_owned(), BindKey::from(bind)))
    {
        Some(Slot::AfterFailure {
            generation,
            pending,
            ..
        }) => Some((
            *generation,
            pending.as_ref().map(|failure| failure.heard_folder),
        )),
        Some(Slot::Claimed(_)) => panic!("folder bind still claimed"),
        None => None,
    }
}

impl Drop for Claim {
    fn drop(&mut self) {
        // Queued writes also own the observation claim, even when their waiters vanish.
        // The last owner needs no bind lock or I/O to hand off a pending failure.
        let mut entries = FENCES.lock().expect("folder fence registry poisoned");
        // Drop the strong reference under the registry lock: another claim cannot become
        // the last owner until this one has handed the entry back.
        let fence = std::mem::take(&mut self.fence);
        let Ok(fence) = Arc::try_unwrap(fence) else {
            return;
        };
        debug_assert_eq!(
            fence.in_flight.load(std::sync::atomic::Ordering::Relaxed),
            0
        );
        let mut state =
            std::mem::take(&mut *fence.state.lock().expect("folder bind lock poisoned"));
        state.absorb_abandoned(&fence);
        // Invalidation discards the old folder, not the failure generation. Only a fresh
        // observation on a live claim settles it. No ticket can outlive that claim.
        if state.failure.is_some() || state.uncertain || (state.retired && state.generation != 0) {
            entries.slots.insert(
                std::mem::take(&mut self.key),
                Slot::AfterFailure {
                    generation: state.generation,
                    pending: state.failure,
                    uncertain: state.uncertain,
                },
            );
        } else {
            entries.slots.remove(&self.key);
        }
        RELEASED.notify_all();
    }
}
