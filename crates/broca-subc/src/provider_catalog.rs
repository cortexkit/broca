use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex, OnceLock,
};

use subc_control::CatalogEntry;

/// Read a module manifest's provided capabilities from the daemon catalog.
pub fn catalog_entry_provides(entry: &CatalogEntry, capability: &str) -> bool {
    entry.capabilities.as_ref().is_some_and(|capabilities| {
        capabilities
            .provides
            .iter()
            .any(|provided| provided == capability)
    })
}

pub(crate) const AFT_BACKGROUND_TASKS: &str = "scope-background-tasks/v1";

/// The catalog's entry for `module_id`, or, for a module that changed its id
/// ([`broca_protocol::RENAMED_MODULES`]), the entry under its other id when only that one is
/// listed. Frozen tools, plan items and held calls name the id the module had when they were
/// made, so this is how they find the module after its rename (and before it, for a plan that
/// already names the new id).
pub fn find_module<'a>(catalog: &'a [CatalogEntry], module_id: &str) -> Option<&'a CatalogEntry> {
    catalog
        .iter()
        .find(|entry| entry.module_id == module_id)
        .or_else(|| {
            let other = broca_protocol::other_module_name(module_id)?;
            catalog.iter().find(|entry| entry.module_id == other)
        })
}

/// The id `module_id` is listed under in `catalog` ([`find_module`]): `module_id` itself unless
/// only a renamed module's other id is listed.
pub fn live_module_id(catalog: &[CatalogEntry], module_id: &str) -> String {
    find_module(catalog, module_id)
        .map_or_else(|| module_id.to_owned(), |entry| entry.module_id.clone())
}

/// A catalog snapshot with access to the declarations learned on the daemon's other snapshots.
#[derive(Debug)]
pub(crate) struct ProviderCatalog {
    entries: Arc<Vec<CatalogEntry>>,
    pub(crate) aft_harness: Arc<AftHarness>,
    known: Option<Arc<RouteDeclarations>>,
}

impl From<Vec<CatalogEntry>> for ProviderCatalog {
    fn from(entries: Vec<CatalogEntry>) -> Self {
        Arc::new(entries).into()
    }
}

/// Shares a connection's catalog reply instead of copying it.
impl From<Arc<Vec<CatalogEntry>>> for ProviderCatalog {
    fn from(entries: Arc<Vec<CatalogEntry>>) -> Self {
        let accepts_broca = entries.iter().any(|entry| {
            entry.module_id == "aft" && catalog_entry_provides(entry, AFT_BACKGROUND_TASKS)
        });
        Self {
            entries,
            aft_harness: Arc::new(AftHarness(AtomicBool::new(accepts_broca))),
            known: None,
        }
    }
}

impl ProviderCatalog {
    pub(crate) fn observe(entries: Vec<CatalogEntry>, known: Arc<RouteDeclarations>) -> Self {
        let mut snapshot = Self::from(entries);
        {
            let mut state = known.state.lock().unwrap();
            for entry in snapshot
                .iter()
                .filter(|entry| entry.is_running() && entry.capabilities.is_some())
            {
                // A conclusive entry ends the outage; the next gap gets its own warning.
                state.logged.remove(&entry.module_id);
                state.by_module.insert(
                    entry.module_id.clone(),
                    RouteDeclaration {
                        declares_role: catalog_entry_provides(
                            entry,
                            cortexkit_role_tool_provider::PROVIDES,
                        ),
                        aft_harness: (entry.module_id == "aft")
                            .then(|| Arc::clone(&snapshot.aft_harness)),
                    },
                );
            }
        }
        snapshot.known = Some(known);
        snapshot
    }

    pub(crate) fn entries(&self) -> Arc<Vec<CatalogEntry>> {
        Arc::clone(&self.entries)
    }

    pub(crate) fn declaration(
        &self,
        module: &str,
    ) -> (RouteDeclaration, Option<RetainedDeclaration>) {
        let cause = match find_module(self, module) {
            Some(entry) if entry.capabilities.is_some() => {
                return (
                    RouteDeclaration {
                        declares_role: catalog_entry_provides(
                            entry,
                            cortexkit_role_tool_provider::PROVIDES,
                        ),
                        aft_harness: (module == "aft").then(|| Arc::clone(&self.aft_harness)),
                    },
                    None,
                );
            }
            Some(_) => "capabilities_missing",
            None => "module_absent",
        };
        if let Some(known) = &self.known {
            let state = known.state.lock().unwrap();
            if let Some((id, declaration)) = state.by_module.get_key_value(module).or_else(|| {
                state
                    .by_module
                    .get_key_value(broca_protocol::other_module_name(module)?)
            }) {
                return (
                    declaration.clone(),
                    Some(RetainedDeclaration {
                        known: Arc::clone(known),
                        module_id: id.clone(),
                        cause,
                    }),
                );
            }
        }
        (RouteDeclaration::default(), None)
    }
}

/// All consumer connections to one daemon share this memory, including the connection used for
/// plan fetches and the one used for dispatch. Socket reconnects do not forget declarations.
#[derive(Debug, Default)]
pub(crate) struct RouteDeclarations {
    state: Mutex<KnownDeclarations>,
}

#[derive(Debug, Default)]
struct KnownDeclarations {
    by_module: HashMap<String, RouteDeclaration>,
    logged: HashSet<String>,
}

impl RouteDeclarations {
    pub(crate) fn for_daemon(path: &Path) -> Arc<Self> {
        static DAEMONS: OnceLock<Mutex<HashMap<PathBuf, Arc<RouteDeclarations>>>> = OnceLock::new();
        Arc::clone(
            DAEMONS
                .get_or_init(Default::default)
                .lock()
                .unwrap()
                .entry(path.to_path_buf())
                .or_default(),
        )
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct RouteDeclaration {
    pub(crate) declares_role: bool,
    pub(crate) aft_harness: Option<Arc<AftHarness>>,
}

#[derive(Clone, Debug)]
pub(crate) struct RetainedDeclaration {
    known: Arc<RouteDeclarations>,
    module_id: String,
    cause: &'static str,
}

impl RetainedDeclaration {
    pub(crate) fn log(&self) {
        if self
            .known
            .state
            .lock()
            .unwrap()
            .logged
            .insert(self.module_id.clone())
        {
            tracing::warn!(target: "subc", module_id = %self.module_id, cause = self.cause,
                "tool route retained its last known declarations");
        }
    }
}

impl std::ops::Deref for ProviderCatalog {
    type Target = [CatalogEntry];

    fn deref(&self) -> &Self::Target {
        &self.entries
    }
}

#[derive(Debug)]
pub(crate) struct AftHarness(AtomicBool);

impl AftHarness {
    pub(crate) fn accepts_broca(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }

    /// Only a successful fallback to the `runner` harness establishes that binding as `runner`
    /// still works.
    pub(crate) fn remember_runner(&self) -> bool {
        self.0.swap(false, Ordering::AcqRel)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_catalog_miss_uses_declarations_observed_by_another_connection_to_the_daemon() {
        let path = Path::new("shared-tool-declarations-test/connection.json");
        let fetch = RouteDeclarations::for_daemon(path);
        let dispatch = RouteDeclarations::for_daemon(path);
        let miss = ProviderCatalog::observe(vec![], dispatch);
        let (cold, retained) = miss.declaration("provider");
        assert!(!cold.declares_role);
        assert!(retained.is_none());

        let mut provider = CatalogEntry::new("provider", vec![], vec![]);
        provider.capabilities = Some(
            serde_json::from_value(serde_json::json!({"provides": ["tool-provider/v1"]})).unwrap(),
        );
        ProviderCatalog::observe(vec![provider], Arc::clone(&fetch));
        let (known, retained) = miss.declaration("provider");
        assert!(known.declares_role);
        assert!(retained.is_some());

        let mut legacy = CatalogEntry::new("provider", vec![], vec![]);
        legacy.capabilities =
            Some(serde_json::from_value(serde_json::json!({"provides": []})).unwrap());
        ProviderCatalog::observe(vec![legacy], fetch);
        let (known, retained) = miss.declaration("provider");
        assert!(!known.declares_role);
        assert!(retained.is_some());
    }

    #[test]
    fn a_renamed_module_is_found_under_the_id_the_catalog_lists() {
        let after = vec![CatalogEntry::new("prefrontal", vec![], vec![])];
        assert_eq!(live_module_id(&after, "prefrontal-core"), "prefrontal");
        assert_eq!(live_module_id(&after, "prefrontal"), "prefrontal");
        let before = vec![CatalogEntry::new("prefrontal-core", vec![], vec![])];
        assert_eq!(live_module_id(&before, "prefrontal"), "prefrontal-core");
        // While both are listed, each id finds its own entry.
        let both = vec![
            CatalogEntry::new("prefrontal-core", vec![], vec![]),
            CatalogEntry::new("prefrontal", vec![], vec![]),
        ];
        assert_eq!(live_module_id(&both, "prefrontal-core"), "prefrontal-core");
        assert_eq!(live_module_id(&both, "prefrontal"), "prefrontal");
        // Other modules are found only by their own id; an unlisted one keeps it.
        assert!(find_module(&after, "prefrontal2").is_none());
        assert_eq!(live_module_id(&after, "aft"), "aft");
    }
}
