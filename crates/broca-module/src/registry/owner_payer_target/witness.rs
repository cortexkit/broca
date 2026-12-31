use std::collections::HashMap;
use std::ops::Deref;
use std::sync::{Arc, Weak};

use super::{actor_target, Entry, LineageKey, LineageRegistry, OwnerPayerTarget};
use crate::registry::Inner;

#[derive(Default)]
pub(in crate::registry) struct Slots {
    entries: HashMap<LineageKey, Entry>,
    // Both maps use slot-key equality: an opening through a differently spelled path also
    // invalidates the witness, even though its on-disk address is different.
    witnesses: HashMap<LineageKey, Weak<()>>,
}

impl Deref for Slots {
    type Target = HashMap<LineageKey, Entry>;

    fn deref(&self) -> &Self::Target {
        &self.entries
    }
}

impl Slots {
    #[cfg(test)]
    pub(super) fn witnesses_kept(&self) -> usize {
        self.witnesses.len()
    }

    pub(in crate::registry) fn insert(&mut self, key: LineageKey, entry: Entry) -> Option<Entry> {
        self.witnesses.remove(&key);
        self.entries.insert(key, entry)
    }

    pub(in crate::registry) fn remove(&mut self, key: &LineageKey) -> Option<Entry> {
        let removed = self.entries.remove(key);
        if removed.is_some() {
            self.witnesses.remove(key);
        }
        removed
    }

    fn witness(&mut self, key: &LineageKey) -> Arc<()> {
        let entry = self.witnesses.entry(key.clone()).or_default();
        entry.upgrade().unwrap_or_else(|| {
            let lifetime = Arc::new(());
            *entry = Arc::downgrade(&lifetime);
            lifetime
        })
    }
}

#[doc(hidden)]
pub enum ClosedOwnerPayerSlot {
    // A slot can exist without a live actor whose session ID and store address are known.
    Present(Option<OwnerPayerTarget>),
    Closed(ClosedOwnerPayerTarget),
}

/// A bind's proof that no slot opened since capture, tied to this registry and literal address.
/// If the slot was already closing, the token never passes the missing-slot check.
#[doc(hidden)]
pub struct ClosedOwnerPayerTarget {
    registry: Weak<Inner>,
    key: LineageKey,
    witness: Option<Arc<()>>,
}

impl LineageRegistry {
    #[doc(hidden)]
    pub fn capture_closed_owner_payer_target(&self, key: &LineageKey) -> ClosedOwnerPayerSlot {
        let mut slots = self.inner.slots.lock().unwrap();
        let witness = match slots.get_key_value(key) {
            None => Some(slots.witness(key)),
            Some((_, Entry::Closing { .. })) => None,
            Some(entry) => return ClosedOwnerPayerSlot::Present(actor_target(entry, key)),
        };
        ClosedOwnerPayerSlot::Closed(ClosedOwnerPayerTarget {
            registry: Arc::downgrade(&self.inner),
            key: key.clone(),
            witness,
        })
    }
}

impl ClosedOwnerPayerTarget {
    #[doc(hidden)]
    pub fn key(&self) -> &LineageKey {
        &self.key
    }

    #[doc(hidden)]
    pub fn was_closing(&self) -> bool {
        self.witness.is_none()
    }

    #[doc(hidden)]
    pub fn is_current(&self, registry: &LineageRegistry) -> bool {
        self.belongs_to(registry) && self.is_current_in(&registry.inner.slots.lock().unwrap())
    }

    pub(super) fn belongs_to(&self, registry: &LineageRegistry) -> bool {
        std::ptr::eq(Arc::as_ptr(&registry.inner), self.registry.as_ptr())
    }

    pub(in crate::registry) fn is_current_in(&self, slots: &Slots) -> bool {
        !slots.contains_key(&self.key)
            && self.witness.as_ref().is_some_and(|witness| {
                slots
                    .witnesses
                    .get(&self.key)
                    .is_some_and(|kept| std::ptr::eq(kept.as_ptr(), Arc::as_ptr(witness)))
            })
    }
}

impl Drop for ClosedOwnerPayerTarget {
    fn drop(&mut self) {
        let (Some(registry), Some(witness)) = (self.registry.upgrade(), self.witness.take()) else {
            return;
        };
        let mut slots = registry.slots.lock().unwrap();
        if Arc::strong_count(&witness) == 1
            && slots
                .witnesses
                .get(&self.key)
                .is_some_and(|kept| std::ptr::eq(kept.as_ptr(), Arc::as_ptr(&witness)))
        {
            slots.witnesses.remove(&self.key);
        }
        // The last strong reference and its map entry disappear under the same lock.
        drop(witness);
    }
}
