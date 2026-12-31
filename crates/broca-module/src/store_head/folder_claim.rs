//! Exclusive ownership of folder evidence at one exact run-index path and bind.

use std::collections::HashMap;
use std::ffi::{OsStr, OsString};
use std::sync::{LazyLock, Mutex};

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
    Claimed,
    AfterFailure {
        generation: u64,
        pending: Option<Failure>,
    },
}

type Key = (OsString, BindKey);
type Fences = HashMap<Key, Slot>;
// Only a write failure needs state after the last ticket and writer leave.
static FENCES: LazyLock<Mutex<Fences>> = LazyLock::new(Mutex::default);

#[derive(Default)]
pub(super) struct Fence {
    pub(super) state: Mutex<BindState>,
    #[cfg(test)]
    pub(super) in_flight: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    pub(super) abandoned: std::sync::atomic::AtomicUsize,
}

#[derive(Default)]
pub(super) struct BindState {
    // Only applied final invalidation closes the claim to further writes.
    pub(super) retired: bool,
    pub(super) generation: u64,
    pub(super) failure: Option<Failure>,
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

    #[cfg(test)]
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

pub(super) struct Claim {
    key: Key,
    pub(super) fence: Fence,
}

impl Claim {
    pub(super) fn take(path: &OsStr, bind: &BindIdentity) -> Option<Self> {
        let key = (path.to_owned(), BindKey::from(bind));
        let mut fence = Fence::default();
        let prior = FENCES
            .lock()
            .expect("folder fence registry poisoned")
            .insert(key.clone(), Slot::Claimed);
        match prior {
            Some(Slot::Claimed) => return None,
            Some(Slot::AfterFailure {
                generation,
                pending,
            }) => {
                let state = fence.state.get_mut().expect("new fence");
                state.generation = generation;
                state.failure = pending;
            }
            None => {}
        }
        Some(Self { key, fence })
    }

    #[cfg(test)]
    pub(super) fn is_for_path(&self, path: &OsStr) -> bool {
        self.key.0 == path
    }

    #[cfg(test)]
    pub(super) fn is_for_bind(&self, bind: &BindIdentity) -> bool {
        self.key.1 == BindKey::from(bind)
    }
}

#[cfg(test)]
pub(super) fn registered(path: &OsStr, bind: &BindIdentity) -> bool {
    FENCES
        .lock()
        .expect("folder fence registry poisoned")
        .contains_key(&(path.to_owned(), BindKey::from(bind)))
}

#[cfg(test)]
pub(super) fn closed_slot(path: &OsStr, bind: &BindIdentity) -> Option<(u64, Option<bool>)> {
    match FENCES
        .lock()
        .expect("folder fence registry poisoned")
        .get(&(path.to_owned(), BindKey::from(bind)))
    {
        Some(Slot::AfterFailure {
            generation,
            pending,
        }) => Some((
            *generation,
            pending.as_ref().map(|failure| failure.heard_folder),
        )),
        Some(Slot::Claimed) => panic!("folder bind still claimed"),
        None => None,
    }
}

impl Drop for Claim {
    fn drop(&mut self) {
        // Queued writes also own the observation claim, even when their waiters vanish.
        // The last owner needs no bind lock or I/O to hand off a pending failure.
        let fence = &mut self.fence;
        #[cfg(test)]
        debug_assert_eq!(*fence.in_flight.get_mut(), 0);
        let state = std::mem::take(fence.state.get_mut().expect("folder bind lock poisoned"));
        #[cfg(test)]
        let state = {
            let mut state = state;
            state.absorb_abandoned(fence);
            state
        };
        let mut entries = FENCES.lock().expect("folder fence registry poisoned");
        // Invalidation discards the old folder, not the failure generation. Only a fresh
        // observation on a live claim settles it. No ticket can outlive that claim.
        if state.failure.is_some() || (state.retired && state.generation != 0) {
            entries.insert(
                std::mem::take(&mut self.key),
                Slot::AfterFailure {
                    generation: state.generation,
                    pending: state.failure,
                },
            );
        } else {
            entries.remove(&self.key);
        }
    }
}
