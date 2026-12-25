//! Tool-set assembly + the approval seam. Capability ≠ approval: the per-run
//! manifest = `requested ∩ harness-policy`, resolved ONCE and immutable for the
//! run (and persisted in the session's log, so a resume can't silently change the admitted
//! tools — avoids a time-of-check/time-of-use gap). Approval may NARROW a call,
//! never widen it.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use async_trait::async_trait;
use broca_protocol::{ApprovalResponse, Tool, ToolCall};

mod added_tool;
mod tool_routes;
pub use added_tool::{AddedToolDispatch, ProviderTransport};
pub use tool_routes::RoutedCall;

/// Default cap on a single tool call's serialized input (oversized-payload guard).
pub const DEFAULT_MAX_INPUT_BYTES: usize = 256 * 1024;

/// Why a tool call was refused at the capability gate (before any approval).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CapabilityViolation {
    /// The model called a tool not in the run's manifest.
    NotInManifest { tool_name: String },
    /// The serialized input exceeded the payload cap.
    OversizedInput { bytes: usize, max: usize },
}

impl std::fmt::Display for CapabilityViolation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CapabilityViolation::NotInManifest { tool_name } => {
                write!(
                    f,
                    "tool '{tool_name}' is not in this run's capability manifest"
                )
            }
            CapabilityViolation::OversizedInput { bytes, max } => {
                write!(f, "tool input {bytes} bytes exceeds the {max}-byte cap")
            }
        }
    }
}

/// The immutable per-run tool manifest.
#[derive(Debug, Clone)]
pub struct ToolManifest {
    tools: Arc<Vec<Tool>>,
    name_to_index: HashMap<String, usize>,
    max_input_bytes: usize,
    provider_presets: HashMap<String, String>,
    provider_routes: HashMap<String, cortexkit_role_llm_runner::tool_routes::ToolRoutes>,
    routed_catalog_params: HashMap<String, serde_json::Map<String, serde_json::Value>>,
    provider_replies:
        HashMap<String, HashMap<String, cortexkit_role_tool_provider::catalog::Reply>>,
    /// Per-tool result formats and session capabilities frozen for this run. A resume uses
    /// the run's recorded override, or its plan when the run recorded none.
    provider_declarations: HashMap<String, broca_records::record::FrozenProviderDeclarations>,
    /// The providers whose catalog the plan fetch answered at admission. Each was fetched over
    /// a route declaring `tool-provider: v1`, so its dispatch route declares the same role.
    fetched_providers: HashSet<String>,
    /// The session's compaction provider, from the plan's compaction item. Its tool route binds
    /// the session's own identity, so it sees the calls and the compaction as one session.
    compaction_provider: Option<String>,
    /// Hook routes bind the session's own identity; tools at those same modules must agree.
    hook_providers: HashSet<String>,
    /// The provider of a tool that opens the files in which the runner saves cut results.
    output_reader: Option<String>,
}

impl ToolManifest {
    /// Build a manifest from an already-resolved owned tool set, such as the authoritative
    /// `run_config.tools` on resume. The tools need no additional policy filtering.
    pub fn from_tools(tools: Vec<Tool>) -> Self {
        Self::from_shared_tools(Arc::new(tools))
    }

    /// Index a shared ordered tool set without cloning its declarations.
    pub fn from_shared_tools(tools: Arc<Vec<Tool>>) -> Self {
        // When names repeat, get() and execution-mode dispatch use the final declaration.
        let name_to_index = tools
            .iter()
            .enumerate()
            .map(|(index, tool)| (tool.name.clone(), index))
            .collect();
        Self {
            tools,
            name_to_index,
            max_input_bytes: DEFAULT_MAX_INPUT_BYTES,
            provider_presets: HashMap::new(),
            provider_routes: HashMap::new(),
            routed_catalog_params: HashMap::new(),
            provider_replies: HashMap::new(),
            provider_declarations: HashMap::new(),
            fetched_providers: HashSet::new(),
            compaction_provider: None,
            hook_providers: HashSet::new(),
            output_reader: None,
        }
    }

    /// Use only the plan frozen in the session's log manifest, not a later send or configuration.
    pub fn with_plan_manifest(
        mut self,
        manifest: &broca_records::record::PlanManifest,
    ) -> Result<Self, serde_json::Error> {
        let plan: serde_json::Value = serde_json::from_str(manifest.plan.as_json_text())?;
        self.compaction_provider = plan["compaction_item"]["provider"]
            .as_str()
            .map(str::to_owned);
        self.hook_providers = plan["step_transform_items"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|item| item["provider"].as_str().map(str::to_owned))
            .collect();
        self.output_reader = self.find_output_reader(&plan);
        if let Some(items) = plan["tool_items"].as_array() {
            for item in items {
                if let (Some(provider), Some(routes)) =
                    (item["provider"].as_str(), item.get("routes"))
                {
                    self.provider_routes
                        .insert(provider.to_owned(), serde_json::from_value(routes.clone())?);
                    if let Some(params) = item["params"].as_object() {
                        self.routed_catalog_params
                            .insert(provider.to_owned(), params.clone());
                    }
                }
                if let (Some(provider), Some(preset)) =
                    (item["provider"].as_str(), item["preset"].as_str())
                {
                    self.provider_presets
                        .insert(provider.to_owned(), preset.to_owned());
                }
            }
        }
        for fetch in &manifest.fetches {
            if matches!(
                fetch.outcome,
                broca_records::record::FetchOutcome::Answered { .. }
            ) {
                self.fetched_providers.insert(fetch.provider.clone());
            }
            if let broca_records::record::FetchOutcome::Answered {
                declarations_frozen: Some(declarations),
                ..
            } = &fetch.outcome
            {
                if !declarations.is_empty() {
                    self.provider_declarations
                        .insert(fetch.provider.clone(), declarations.as_ref().clone());
                }
            }
        }
        for fetch in &manifest.fetches {
            if let broca_records::record::FetchOutcome::Answered {
                reply: Some(replies),
                ..
            } = &fetch.outcome
            {
                for (name, reply) in replies {
                    if self.get(name).and_then(|tool| tool.module.as_deref())
                        == Some(fetch.provider.as_str())
                    {
                        self.provider_replies
                            .entry(fetch.provider.clone())
                            .or_default()
                            .insert(name.clone(), reply_from_frozen(reply));
                    }
                }
            }
        }
        Ok(self)
    }

    /// The provider of an offered tool with the tag `output.read/v1` whose calls run on this
    /// computer. A provider on another computer (`fed:`) couldn't open the runner's files.
    fn find_output_reader(&self, plan: &serde_json::Value) -> Option<String> {
        // The composition names the tags of each tool that the plan composer saw; admission
        // checked them against the provider's catalog.
        let providers = plan["composition"]["providers"].as_array()?;
        providers.iter().find_map(|item| {
            let provider = item["provider"].as_str()?;
            let opens = |tool: &serde_json::Value| {
                let tagged = tool["capabilities"].as_array().is_some_and(|tags| {
                    let tag = cortexkit_role_tool_provider::OUTPUT_READ_TOOL_TAG;
                    tags.iter().any(|named| named == tag)
                });
                let offered = tool["name"].as_str().and_then(|name| self.get(name));
                tagged
                    && offered
                        .and_then(|tool| tool.module.as_deref())
                        .is_some_and(|module| broca_protocol::same_module(module, provider))
            };
            let here = !provider.starts_with("fed:");
            (here && item["tools"].as_array()?.iter().any(opens)).then(|| provider.to_owned())
        })
    }

    /// The provider that can open the runner's saved outputs for this session, if the plan offers
    /// one ([`crate::saved_output`]).
    pub fn output_reader(&self) -> Option<&str> {
        self.output_reader.as_deref()
    }

    /// Apply a run's recorded transport facts without changing schema pins or request inputs.
    pub fn with_run_transport(
        mut self,
        transport: &std::collections::BTreeMap<
            String,
            broca_records::record::FrozenProviderDeclarations,
        >,
    ) -> Self {
        for (provider, facts) in transport {
            if !self.fetched_providers.contains(provider) {
                continue;
            }
            let frozen = self
                .provider_declarations
                .entry(provider.clone())
                .or_default();
            frozen.call_keepalive = facts.call_keepalive;
            frozen.late_results = facts.late_results;
            frozen.call_key = facts.call_key;
            frozen.result_formats.clone_from(&facts.result_formats);
            frozen.yield_tools.clone_from(&facts.yield_tools);
        }
        self
    }

    /// The provider's frozen declarations for this run: its recorded transport override over
    /// the session plan, or just the plan when there is no override.
    pub fn provider_declarations(
        &self,
        provider: &str,
    ) -> Option<&broca_records::record::FrozenProviderDeclarations> {
        by_module(&self.provider_declarations, provider)
    }

    /// The plan item's frozen catalog lets this tool be yielded: it declares late results,
    /// lists the tool in `yield_tools`, and gives it the `tool-result/v1` result format.
    pub fn tool_releases_hold(&self, provider: &str, tool: &str) -> bool {
        self.tool_hold_release_blocked(provider, tool).is_none()
    }

    pub fn tool_hold_release_blocked(&self, provider: &str, tool: &str) -> Option<&'static str> {
        let Some(declarations) = self.provider_declarations(provider) else {
            return Some("missing_provider_declarations");
        };
        if declarations.late_results != Some(true) {
            return Some("provider_lacks_late_results");
        }
        if declarations
            .yield_tools
            .as_ref()
            .is_none_or(|tools| !tools.contains(tool))
        {
            return Some("tool_not_yieldable");
        }
        if declarations
            .result_formats
            .as_ref()
            .and_then(|formats| formats.get(tool))
            .is_none_or(|format| format.0 != "tool-result/v1")
        {
            return Some("tool_lacks_result_v1");
        }
        None
    }

    /// Whether `provider` is the session's compaction provider, named by the plan's compaction
    /// item.
    pub fn is_compaction_provider(&self, provider: &str) -> bool {
        self.compaction_provider
            .as_deref()
            .is_some_and(|compaction| broca_protocol::same_module(compaction, provider))
    }

    /// Whether another role at this provider already binds the session's own identity.
    pub fn uses_session_identity(&self, provider: &str) -> bool {
        self.is_compaction_provider(provider)
            || self
                .hook_providers
                .iter()
                .any(|hook| broca_protocol::same_module(hook, provider))
    }

    /// Whether the session's plan fetch answered `provider`'s catalog at admission. False for a
    /// session admitted without a plan manifest.
    pub fn provider_fetched(&self, provider: &str) -> bool {
        self.fetched_providers.contains(provider)
            || broca_protocol::other_module_name(provider)
                .is_some_and(|other| self.fetched_providers.contains(other))
    }

    /// The frozen tool item's preset for the provider a call actually routes to.
    pub fn provider_preset(&self, provider: &str) -> Option<&str> {
        by_module(&self.provider_presets, provider).map(String::as_str)
    }

    /// The selected tool owner's reply declaration, read only from the frozen plan.
    pub fn provider_reply(
        &self,
        provider: &str,
        tool: &str,
    ) -> Option<&cortexkit_role_tool_provider::catalog::Reply> {
        by_module(&self.provider_replies, provider)?.get(tool)
    }

    /// The reply deadline the caller declared on the tool itself (`Tool::reply` on a
    /// `session.send` tool), read from the tools frozen at run start. Returned as the role's
    /// type so dispatch computes its deadline with the same arithmetic as a catalog tool's.
    pub fn declared_reply(
        &self,
        tool: &str,
    ) -> Option<cortexkit_role_tool_provider::catalog::Reply> {
        let reply = self.get(tool)?.reply?;
        Some(cortexkit_role_tool_provider::catalog::Reply::new(
            reply.max_ms,
        ))
    }

    pub fn get(&self, name: &str) -> Option<&Tool> {
        self.name_to_index
            .get(name)
            .map(|index| &self.tools[*index])
    }

    /// Validate a call against the manifest: membership + payload cap. (Full
    /// JSON-schema validation of args against `input_schema` is a later hardening
    /// follow-up; membership + payload cap cover the loop contract.)
    pub fn validate_call(&self, call: &ToolCall) -> Result<(), CapabilityViolation> {
        if !self.name_to_index.contains_key(&call.tool_name) {
            return Err(CapabilityViolation::NotInManifest {
                tool_name: call.tool_name.clone(),
            });
        }
        let bytes = serde_json::to_vec(&call.input)
            .map(|v| v.len())
            .unwrap_or(0);
        if bytes > self.max_input_bytes {
            return Err(CapabilityViolation::OversizedInput {
                bytes,
                max: self.max_input_bytes,
            });
        }
        Ok(())
    }
}

/// Runtime deadline arithmetic uses the role's types; durable bytes use the log's types.
/// The entry a provider-keyed map holds for `provider`. The maps are keyed by the provider id the
/// plan froze, while a call is routed to the id the module is listed under now; a module that
/// changed its id ([`broca_protocol::RENAMED_MODULES`]) is found under either one.
fn by_module<'a, V>(map: &'a HashMap<String, V>, provider: &str) -> Option<&'a V> {
    map.get(provider)
        .or_else(|| broca_protocol::other_module_name(provider).and_then(|other| map.get(other)))
}

fn reply_from_frozen(
    saved: &broca_records::record::FrozenReply,
) -> cortexkit_role_tool_provider::catalog::Reply {
    let reply = cortexkit_role_tool_provider::catalog::Reply::new(saved.max_ms);
    match &saved.hold_argument {
        Some(hold) => {
            reply.with_hold_argument(cortexkit_role_tool_provider::catalog::HoldArgument::new(
                hold.name.clone(),
                hold.default_ms,
                hold.grace_ms,
            ))
        }
        None => reply,
    }
}

/// The approval gate: a per-tool-call decision made before dispatch.
#[async_trait]
pub trait ApprovalPolicy: Send + Sync {
    async fn decide(&self, call: &ToolCall) -> ApprovalResponse;
}

/// Interactive default: allow every call. A real harness replaces this with a
/// control-lane round-trip that asks the user.
pub struct AllowAll;

#[async_trait]
impl ApprovalPolicy for AllowAll {
    async fn decide(&self, call: &ToolCall) -> ApprovalResponse {
        ApprovalResponse::Allow {
            tool_call_id: call.tool_call_id.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn frozen_reply_is_scoped_to_selected_owner_and_tool() {
        let selected = json!({"name":"read", "description":"", "input_schema":{}, "module":"selected", "execution_mode":"parallel"});
        let frozen: broca_records::record::PlanManifest = serde_json::from_value(json!({
            "plan":"{}", "plan_identity":"", "composition_digest":"", "fetches":[
                {"provider":"selected", "catalog_digest":"", "tools":[selected], "reply":{"read":{"max_ms":180000}, "unselected":{"max_ms":900000}}},
                {"provider":"other", "catalog_digest":"", "tools":[], "reply":{"read":{"max_ms":900000}}}
            ], "tools":[selected], "system_text":"", "system_digest":"", "join_version":1, "role_versions":{}
        })).unwrap();
        let legacy = ToolManifest::from_tools(frozen.tools.as_ref().clone());
        assert!(legacy.provider_reply("selected", "read").is_none());
        let loaded = legacy.with_plan_manifest(&frozen).unwrap();
        assert_eq!(
            loaded.provider_reply("selected", "read").unwrap().max_ms,
            180000
        );
        assert!(loaded.provider_reply("other", "read").is_none());
        assert!(loaded.provider_reply("selected", "unselected").is_none());
    }

    /// A saved output is worth writing only for a tool that this chat offers and that runs here.
    #[test]
    fn the_output_reader_is_an_offered_tool_that_runs_on_this_computer() {
        let reader = |provider: &str, tag: &str, offered: &str| {
            let tool = json!({"name": offered, "description": "", "input_schema": {},
                "module": provider, "execution_mode": "parallel"});
            let plan = json!({"composition": {"providers": [
                {"provider": "text", "tools": []},
                {"provider": provider, "tools": [{"name": "open", "capabilities": ["code.read/v1", tag]}]},
            ]}});
            let manifest: broca_records::record::PlanManifest = serde_json::from_value(json!({
                "plan": plan.to_string(), "plan_identity": "", "composition_digest": "",
                "fetches": [], "tools": [tool], "system_text": "", "system_digest": "",
                "join_version": 1, "role_versions": {}
            }))
            .unwrap();
            ToolManifest::from_tools(manifest.tools.to_vec())
                .with_plan_manifest(&manifest)
                .unwrap()
                .output_reader()
                .map(str::to_owned)
        };
        assert_eq!(
            reader("aft", "output.read/v1", "open").as_deref(),
            Some("aft")
        );
        assert_eq!(reader("aft", "other/v1", "open"), None);
        assert_eq!(reader("aft", "output.read/v1", "another"), None);
        assert_eq!(reader("fed:0123:aft", "output.read/v1", "open"), None);
    }

    #[test]
    fn a_send_declared_reply_is_read_from_the_frozen_tool() {
        let tools: Vec<Tool> = serde_json::from_value(json!([
            {"name":"research", "description":"", "input_schema":{}, "module":"prefrontal-core", "reply":{"max_ms":1800000}},
            {"name":"note", "description":"", "input_schema":{}}
        ]))
        .unwrap();
        let manifest = ToolManifest::from_tools(tools);
        assert_eq!(
            manifest.declared_reply("research"),
            Some(cortexkit_role_tool_provider::catalog::Reply::new(1_800_000))
        );
        assert_eq!(manifest.declared_reply("note"), None);
        assert_eq!(manifest.declared_reply("absent"), None);
        // A send-declared deadline is not a plan provider's declaration.
        assert!(manifest
            .provider_reply("prefrontal-core", "research")
            .is_none());
    }

    /// A send-declared tool's `reply.max_ms` accepts exactly the values the tool provider role
    /// accepts for a catalog tool's, so the same deadline is valid from either source.
    #[test]
    fn send_declared_reply_bounds_match_the_catalog_rule() {
        use cortexkit_role_tool_provider::catalog::{check_reply, CatalogTool, Reply};
        for max_ms in [
            0,
            1,
            2,
            120_000,
            1_800_000,
            86_399_999,
            86_400_000,
            86_400_001,
            u64::MAX,
        ] {
            let catalog = check_reply(
                &CatalogTool::new("t", "0".repeat(64), 1, json!({"type":"object"}))
                    .with_reply(Reply::new(max_ms)),
            )
            .is_ok();
            assert_eq!(
                broca_protocol::ToolReply::check_max_ms(max_ms).is_ok(),
                catalog,
                "max_ms {max_ms}"
            );
        }
    }
}
