use std::collections::HashMap;

use subc_control::{CatalogEntry, CatalogState};

pub(super) fn is_transitioning(entry: &CatalogEntry) -> bool {
    matches!(
        entry.state,
        Some(CatalogState::Starting | CatalogState::Restarting)
    )
}

/// Whether discovery should consider this module present. Route admission is decided by SubC.
pub fn catalog_entry_is_present(entry: &CatalogEntry) -> bool {
    entry.is_running() || is_transitioning(entry)
}

/// The last `running` catalog entry of each module, as seen on one authenticated socket, kept so a
/// module that reads `restarting` or `starting` keeps its declarations and trust marks for
/// discovery. Unlike the per-daemon tool-route policy cache, which deliberately outlives
/// disconnects, these entries carry trust marks, so they are dropped when the module is listed
/// as gone or omitted, and when the socket closes.
#[derive(Default)]
pub(super) struct CatalogHistory {
    generation: u64,
    running: HashMap<String, CatalogEntry>,
}

impl CatalogHistory {
    pub(super) fn generation(&self) -> u64 {
        self.generation
    }

    pub(super) fn observe(&mut self, generation: u64, modules: &mut [CatalogEntry]) {
        // Concurrent lists can finish out of order. An old reply must not replace the record of
        // what was present in the newer one or inherit that newer reply's running marks.
        let current = generation >= self.generation;
        let mut previous = if current {
            self.generation = generation;
            std::mem::take(&mut self.running)
        } else {
            HashMap::new()
        };

        for entry in modules {
            if entry.is_running() {
                if current {
                    self.running.insert(entry.module_id.clone(), entry.clone());
                }
            } else if is_transitioning(entry) {
                if let Some(running) = previous.remove(&entry.module_id) {
                    // The list describes current readiness, but the configured declarations
                    // can change before the new process registers. Keep the running ones.
                    let state = entry.state.take();
                    let ready = entry.ready;
                    let not_ready = entry.not_ready.take();
                    *entry = running.clone();
                    entry.state = state;
                    entry.ready = ready;
                    entry.not_ready = not_ready;
                    self.running.insert(running.module_id.clone(), running);
                } else {
                    // The configured roles can still be used to find the module. Discovery
                    // marks and the spawn's approved declarations require a running observation.
                    entry.nonce_verified = false;
                    entry.first_party = None;
                    entry.origin = None;
                    entry.incarnation = None;
                    entry.spawn = None;
                    entry.requested_declarations_digest = None;
                    entry.approved_declarations_digest = None;
                    entry.effective_declarations_digest = None;
                    entry.requested_declarations = None;
                    entry.approved_declarations = None;
                    entry.effective_declarations = None;
                }
            }
        }
    }
}
