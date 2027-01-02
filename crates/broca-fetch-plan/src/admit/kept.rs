//! The answer that an optional provider keeps while it gives none to a refresh.
//!
//! A refresh asks every provider of the plan again. A provider that is away or broken at that
//! moment says nothing about its tools. Without its earlier answer the chat would lose them: the
//! model would be told that they are gone, and nobody would ask again until the plan changes.

use broca_protocol::{RichUiStamp, Tool};
use broca_records::record::{FetchOutcome, PlanManifest, ProviderFetch};
use serde_json::Value;

use crate::plan::Plan;

#[derive(Clone, Copy)]
pub(super) struct Kept<'a> {
    /// What the provider answered, as the earlier plan froze it.
    pub(super) fetch: &'a ProviderFetch,
    manifest: &'a PlanManifest,
}

impl<'a> Kept<'a> {
    /// The newest answer of `provider` in `earlier` that fits `plan`. With another wish or other
    /// tools an old answer doesn't fit.
    pub(super) fn find(plan: &Plan, earlier: &[&'a PlanManifest], provider: &str) -> Option<Self> {
        let now: Value = serde_json::from_str(&plan.text).ok()?;
        earlier.iter().find_map(|manifest| {
            let fetch = manifest
                .fetches
                .iter()
                .find(|fetch| fetch.provider == provider)?;
            if !matches!(fetch.outcome, FetchOutcome::Answered { .. }) {
                return None;
            }
            let before: Value = serde_json::from_str(manifest.plan.as_json_text()).ok()?;
            (asked_of(provider, &before) == asked_of(provider, &now))
                .then_some(Self { fetch, manifest })
        })
    }

    /// Its tools as the earlier plan offered them to the model, with their routing arguments.
    pub(super) fn tools(&self) -> impl Iterator<Item = &'a Tool> {
        let provider = self.fetch.provider.as_str();
        self.manifest
            .tools
            .iter()
            .filter(move |tool| tool.module.as_deref() == Some(provider))
    }

    pub(super) fn text(&self) -> Option<&'a str> {
        match &self.fetch.outcome {
            FetchOutcome::Answered { text, .. } => text.as_deref(),
            FetchOutcome::Absent { .. } | FetchOutcome::Unknown => None,
        }
    }

    /// The stamp of the earlier plan's texts. A manifest doesn't say which provider gave it.
    pub(super) fn rich_ui(&self) -> Option<&'a RichUiStamp> {
        self.manifest.rich_ui.as_ref()
    }
}

/// What `plan` asks of `provider`: its tool item, its system text item and its tools in the
/// composition. Whether an item is optional isn't asked of the provider, and the facts beside a text
/// are the composer's account of the chat, which may change from plan to plan.
fn asked_of(provider: &str, plan: &Value) -> [Option<Value>; 3] {
    let entry = |list: &Value| {
        let entries = list.as_array()?;
        let mut entry = entries
            .iter()
            .find(|entry| entry["provider"] == provider)?
            .clone();
        if let Some(members) = entry.as_object_mut() {
            members.remove("optional");
            members.remove("facts");
        }
        Some(entry)
    };
    [
        entry(&plan["tool_items"]),
        entry(&plan["system_text_items"]),
        entry(&plan["composition"]["providers"]),
    ]
}
