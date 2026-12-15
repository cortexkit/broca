use std::collections::{btree_map::Entry, BTreeMap, BTreeSet};

use broca_core::capability::AddedToolDispatch;
use broca_protocol::{other_module_name, session_change::ToolRemoval};
use broca_records::record::{FetchOutcome, PlanManifest};
use broca_session_loop::run::plan_notes::pending_refusals;
use broca_session_store::record::PlanNotes;
use serde::Deserialize;
use serde_json::Value;

use super::additions;

// Enable fresh removal decisions only after deployed versions can replay their ledger fields.
pub(super) const ORIGINATE_REMOVALS: bool = false;

#[derive(Clone, Copy)]
pub(super) struct Origin<'a> {
    provider: &'a str,
    preset: Option<&'a str>,
}

impl<'a> Origin<'a> {
    fn new(provider: &'a str, preset: Option<&'a str>) -> Option<Self> {
        (!provider.is_empty() && preset != Some("")).then_some(Self { provider, preset })
    }
}

#[derive(Deserialize)]
struct ToolItems {
    #[serde(default)]
    tool_items: Vec<ToolItem>,
}

#[derive(Deserialize)]
struct ToolItem {
    provider: String,
    preset: Option<String>,
    params: Option<Value>,
}

/// Only the plan members used for removal selection. Read them once for the whole change,
/// never again when individual calls are gated.
pub(super) struct Surface {
    items: BTreeMap<String, Option<ToolItem>>,
    codemode: bool,
}

fn module_key(provider: &str) -> &str {
    // Both ids of a renamed module share a key, as in `same_module`.
    other_module_name(provider).map_or(provider, |alias| provider.min(alias))
}

impl Surface {
    pub(super) fn read(manifest: &PlanManifest) -> Self {
        let mut fetched = BTreeMap::new();
        for fetch in &manifest.fetches {
            let answered = matches!(fetch.outcome, FetchOutcome::Answered { .. });
            fetched
                .entry(module_key(&fetch.provider))
                .and_modify(|unique| *unique = false)
                .or_insert(answered);
        }
        let mut items = BTreeMap::new();
        if let Ok(plan) = serde_json::from_str::<ToolItems>(manifest.plan.as_json_text()) {
            for item in plan.tool_items {
                let key = module_key(&item.provider);
                if fetched.get(key) == Some(&true) {
                    items
                        .entry(key.to_owned())
                        .and_modify(|unique| *unique = None)
                        .or_insert(Some(item));
                }
            }
        }
        Self {
            items,
            codemode: manifest.tools.iter().any(|tool| tool.name == "codemode"),
        }
    }

    fn item(&self, provider: &str) -> Option<&ToolItem> {
        self.items.get(module_key(provider))?.as_ref()
    }

    fn origin(&self, provider: &str) -> Option<Origin<'_>> {
        let item = self.item(provider)?;
        Origin::new(&item.provider, item.preset.as_deref())
    }

    pub(super) fn moved(&self, name: &str, origin: Option<Origin<'_>>) -> bool {
        self.codemode
            && origin.is_some_and(|origin| {
                self.item(origin.provider).is_some_and(|item| {
                    item.preset.as_deref() == origin.preset
                        && item
                            .params
                            .as_ref()
                            .and_then(Value::as_object)
                            .is_some_and(|params| {
                                cortexkit_role_llm_runner::plan_notes::program_only(params, name)
                            })
                })
            })
    }
}

/// The definitions in the old direct surface take precedence over inline declarations,
/// just as they do in the dispatch manifest. An inline origin comes from its frozen dispatch,
/// not from a later plan that happens to offer the same name.
pub(super) struct Offered<'a> {
    modules: BTreeMap<&'a str, Option<&'a str>>,
    inline: BTreeMap<&'a str, Option<AddedToolDispatch>>,
}

impl<'a> Offered<'a> {
    pub(super) fn new(current: Option<&'a PlanManifest>, delivered: &'a [PlanNotes]) -> Self {
        let modules: BTreeMap<_, _> = current
            .into_iter()
            .flat_map(|plan| plan.tools.iter())
            .map(|tool| (tool.name.as_str(), tool.module.as_deref()))
            .collect();
        let mut inline = BTreeMap::new();
        for (tool, note) in additions::delivered(delivered) {
            let name = tool.name.as_str();
            if !modules.contains_key(name) {
                inline.entry(name).or_insert_with(|| {
                    note.tool_dispatch
                        .as_deref()
                        .and_then(|dispatch| serde_json::from_str(dispatch).ok())
                });
            }
        }
        Self { modules, inline }
    }

    pub(super) fn names(&self) -> impl Iterator<Item = &'a str> + '_ {
        self.modules.keys().chain(self.inline.keys()).copied()
    }

    pub(super) fn origin<'b>(
        &'b self,
        name: &str,
        applied: Option<&'b Surface>,
    ) -> Option<Origin<'b>> {
        if let Some(module) = self.modules.get(name) {
            return applied?.origin((*module)?);
        }
        let dispatch = self.inline.get(name)?.as_ref()?;
        let transport = dispatch
            .provider
            .as_ref()
            .filter(|transport| transport.fetched)?;
        Origin::new(dispatch.module.as_deref()?, transport.preset.as_deref())
    }
}

/// Capture the old offered surface before clearing pending notes. An in-run apply continues
/// earlier entries even while their origin provider is absent; the caller supplies no earlier
/// snapshot at a new run's start.
pub(crate) fn snapshot(
    current: Option<&PlanManifest>,
    next: &PlanManifest,
    delivered: &[PlanNotes],
    earlier: &[ToolRemoval],
) -> Vec<ToolRemoval> {
    let pending = pending_refusals(delivered);
    if !ORIGINATE_REMOVALS && earlier.is_empty() && !pending.values().any(|gate| gate.was_moved) {
        return Vec::new();
    }

    let offered = Offered::new(current, delivered);
    let kept: BTreeSet<_> = next.tools.iter().map(|tool| tool.name.as_str()).collect();
    let selected = Surface::read(next);
    let mut removals = BTreeMap::new();
    for prior in earlier
        .iter()
        .filter(|prior| !kept.contains(prior.name.as_str()))
    {
        let origin = prior
            .provider
            .as_deref()
            .and_then(|provider| Origin::new(provider, prior.preset.as_deref()));
        removals.insert(
            prior.name.as_str(),
            ToolRemoval {
                moved: selected.moved(&prior.name, origin),
                ..prior.clone()
            },
        );
    }

    let applied = current.map(Surface::read);
    for name in offered.names().filter(|name| !kept.contains(name)) {
        let gate = pending.get(name).copied().unwrap_or_default();
        if !ORIGINATE_REMOVALS && !gate.was_moved {
            continue;
        }
        let Entry::Vacant(slot) = removals.entry(name) else {
            continue;
        };
        let origin = offered.origin(name, applied.as_ref());
        let moved = (ORIGINATE_REMOVALS || gate.moved) && selected.moved(name, origin);
        slot.insert(ToolRemoval {
            name: name.into(),
            provider: origin.map(|origin| origin.provider.to_owned()),
            preset: origin.and_then(|origin| origin.preset.map(str::to_owned)),
            moved,
        });
    }
    removals.into_values().collect()
}
