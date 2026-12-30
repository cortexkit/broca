//! Where a request stops sending kept signed reasoning because a run's tools changed.
//!
//! Anthropic binds signed thinking to the request's tool set as well as to the bytes before it.
//! Adding, removing or renaming a tool, or changing a tool's description, input schema or
//! `strict` flag, invalidates every signed thinking block sent before that request, and the model provider
//! refuses a later request that still carries one. Only the set of tools counts: their order,
//! the tool choice and cache markers don't. A run freezes its tools when it starts, so the set
//! can only change where a run starts. The floor is the first message of the newest run whose
//! tool set differs from the run before it; a route whose reasoning is bound to its prefix sends
//! no signed reasoning from any message before it (`RenderHistory::signed_floor`), through the
//! same strip that drops reasoning before a compaction view.
//!
//! Everything here is computed from each run's start record (its frozen tools and render
//! config), so a resumed run and a request rebuilt offline find the floor the live run found.
//! Both run loops fold their run starts through [`SignedFloor::observe_run`], and the floor is
//! read from [`SignedFloor::floor`] alone.

use broca_protocol::anthropic_tool_schema::{reduce_root, ROOT_COMBINATOR_RENDERER_VERSION};
use broca_protocol::request::Tool;
use broca_protocol::structured_output::{
    FrozenStructuredOutput, Mode, SchemaDelivery, SUBMIT_RESULT_DESCRIPTION, SUBMIT_RESULT_TOOL,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// The first Anthropic renderer that drops signed reasoning from before the recorded history cut.
pub const ANTHROPIC_SIGNED_FLOOR_VERSION: u32 = 4;

/// The SHA-256 (lowercase hex) of the tools a run offers the model, as the model provider sees
/// them: each tool's model-visible name, description and input schema, as a set.
///
/// The set is sorted, so the order the caller declared the tools in (which the request keeps)
/// doesn't count, and a duplicate counts once. Broca-side metadata (the tool's module, execution
/// mode and reply deadline) is never sent, so it doesn't count either. From the run's frozen
/// render config come options that changed what the provider saw in that episode: a legacy
/// operator alias renamed a tool on the wire, and a run admitted with a `submit_tool` structured output offers
/// the `submit_result` tool besides its own, marked `strict` when its schema is delivered
/// strictly. Each run's admission decides that delivery from the model catalog's
/// `capability.structured_output` fact for the route: strict only when the fact says the route
/// enforces schemas. A catalog update between two runs can change the fact, so two runs of one
/// session with the same schema can still offer different submit tools. The Anthropic renderer
/// version also decides which schema keys are sent. Each tool is compared by its canonical JSON
/// (RFC 8785), so two storages that hold the same schema with its keys in another order agree.
pub fn tool_set_digest(tools: &[Tool], frozen_render_config: &Value) -> String {
    use sha2::Digest as _;
    let reduce_schema = frozen_render_config["family_id"] == "anthropic_messages"
        && frozen_render_config["renderer_version"]
            .as_u64()
            .is_some_and(|version| version >= u64::from(ROOT_COMBINATOR_RENDERER_VERSION));
    let aliases = frozen_render_config
        .get("tool_name_aliases")
        .and_then(Value::as_object);
    let wire_name = |name: &str| {
        aliases
            .and_then(|aliases| aliases.get(name))
            .and_then(Value::as_str)
            .unwrap_or(name)
            .to_owned()
    };
    let submit = FrozenStructuredOutput::from_frozen_render_config(Some(frozen_render_config))
        .filter(|frozen| frozen.mode == Mode::SubmitTool)
        .map(|frozen| {
            (
                SUBMIT_RESULT_TOOL,
                SUBMIT_RESULT_DESCRIPTION,
                frozen.schema(),
                frozen.delivery == SchemaDelivery::Strict,
            )
        });
    let shown = tools
        .iter()
        .map(|tool| {
            (
                tool.name.as_str(),
                tool.description.as_str(),
                tool.input_schema.parse(),
                false,
            )
        })
        .chain(submit)
        .map(|(name, description, mut schema, strict)| {
            if reduce_schema {
                reduce_root(&mut schema);
            }
            let mut shown = serde_json::json!({
                "name": wire_name(name),
                "description": description,
                "input_schema": schema,
            });
            // Only a strict tool carries the flag, so every other tool's digest is unchanged.
            if strict {
                shown["strict"] = Value::Bool(true);
            }
            serde_jcs::to_string(&shown).expect("a tool declaration is JSON")
        })
        .collect::<std::collections::BTreeSet<_>>();
    let bytes = serde_json::to_vec(&shown).expect("strings serialize");
    format!("{:x}", sha2::Sha256::digest(bytes))
}

/// Whether a run under the frozen render config `config` (its JSON form) leaves out the
/// reasoning made before the latest change to what came before it: a tool set, route, system
/// text or earlier-message change, a full plan apply that clears delivered plan notes, a
/// refreeze or a revert. The run loop's own cut and the compaction views' `signed_parts` both
/// follow it. The member `preserved_reasoning` holds the catalog's fact, frozen at admission:
/// - `false` never drops, on any family;
/// - `true` drops on Anthropic Messages with renderer version 4 or later, OpenAI Responses,
///   ChatGPT Responses and Bedrock Converse, the families broca knows how to drop on safely;
/// - absent (unknown) drops on Anthropic Messages with renderer version 4 or later only, which
///   is what every run did before the fact existed.
///
/// A member that isn't a boolean counts as absent. The renderers decide the same thing over
/// the typed config (`FrozenRenderConfig::drops_reasoning_before_change` in broca-provider).
pub fn drops_reasoning_before_change(config: &Value) -> bool {
    let family = config["family_id"].as_str();
    let anthropic_v4 = family == Some("anthropic_messages")
        && config["renderer_version"]
            .as_u64()
            .is_some_and(|version| version >= u64::from(ANTHROPIC_SIGNED_FLOOR_VERSION));
    match config["preserved_reasoning"].as_bool() {
        Some(false) => false,
        Some(true) => {
            anthropic_v4
                || matches!(
                    family,
                    Some("openai_responses" | "openai_responses_chatgpt" | "bedrock_converse")
                )
        }
        None => anthropic_v4,
    }
}

/// The catalog's preserved-reasoning fact a run froze in `config`, the JSON form of its render
/// config: `None` when the config states none.
pub fn preserved_reasoning(config: &Value) -> Option<bool> {
    config["preserved_reasoning"].as_bool()
}

/// The floor reached by folding a lineage's run starts in order, from its first run on.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SignedFloor {
    /// The tool-set digest of the newest run folded; absent before the first.
    last: Option<String>,
    /// See [`SignedFloor::floor`].
    floor: Option<u64>,
}

impl SignedFloor {
    /// Fold the lineage's next run: `start` is the ordinal of its first input message and
    /// `digest` its [`tool_set_digest`]. A run that differs from the one before it moves the
    /// floor to its start. Runs start in increasing order, so the floor only moves forward; a
    /// later run that brings back an earlier set moves it again rather than restoring the
    /// reasoning the change already dropped, which requests since then no longer carry.
    pub fn observe_run(&mut self, start: u64, digest: String) {
        if self.last.as_ref().is_some_and(|last| *last != digest) {
            self.floor = Some(self.floor.map_or(start, |floor| floor.max(start)));
        }
        self.last = Some(digest);
    }

    /// The ordinal of the first message whose signed reasoning a request may still send, or
    /// `None` when no run changed the tool set. Every message before it loses its signed
    /// reasoning on a route that binds reasoning to its prefix.
    ///
    /// This is the one place the floor is read: requests carry it as
    /// `RenderHistory::signed_floor`, and a compaction notice that reports the floor reads it
    /// here. Ordinals count from 0, so in the 1-based entry numbering of a session the same
    /// number names the last entry whose signed parts are dropped.
    pub fn floor(&self) -> Option<u64> {
        self.floor
    }
}

/// What a replay or a run knows about its lineage's floor.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum FloorFold {
    /// The fold didn't start at the lineage's first run (a replay of a log tail), so the tool
    /// sets of earlier runs are unknown. Never read as "no floor": a run on a route that
    /// binds reasoning to its prefix replays the whole log instead.
    #[default]
    Unknown,
    Known(SignedFloor),
}

impl FloorFold {}

/// The tool-set facts an admission checkpoint folds from its lineage's run starts, so an
/// append admitted from the checkpoint knows the floor without replaying the log. The
/// checkpoint counts no transcript messages, so it can't hold the floor's ordinal. It holds
/// the newest run's set and whether any run ever changed it, which is all an unchanged
/// lineage needs.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolSetHistoryV1 {
    /// The newest run's [`tool_set_digest`]; absent before the first run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last: Option<String>,
    /// Whether any run's tool set differed from the run before it. Once set it stays set.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub changed: bool,
}

/// An admission checkpoint's [`ToolSetHistoryV1`], or the fact that it has none.
///
/// Stored as the history itself, and omitted when unknown, so a checkpoint written before this
/// member existed reads as [`ToolSetHistory::Unknown`], never as an unchanged history.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "Option<ToolSetHistoryV1>", into = "Option<ToolSetHistoryV1>")]
pub enum ToolSetHistory {
    /// A checkpoint stored before the member existed, or folded from a log tail. Admission
    /// treats the checkpoint as incomplete and folds the complete log.
    #[default]
    Unknown,
    Known(ToolSetHistoryV1),
}

impl From<Option<ToolSetHistoryV1>> for ToolSetHistory {
    fn from(history: Option<ToolSetHistoryV1>) -> Self {
        history.map_or(Self::Unknown, Self::Known)
    }
}

impl From<ToolSetHistory> for Option<ToolSetHistoryV1> {
    fn from(history: ToolSetHistory) -> Self {
        match history {
            ToolSetHistory::Unknown => None,
            ToolSetHistory::Known(history) => Some(history),
        }
    }
}

impl ToolSetHistory {
    pub fn is_unknown(&self) -> bool {
        matches!(self, Self::Unknown)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use broca_protocol::request::ExecutionMode;
    use serde_json::json;

    fn tool(name: &str, description: &str) -> Tool {
        Tool {
            name: name.into(),
            description: description.into(),
            input_schema: json!({"type": "object", "properties": {"path": {"type": "string"}}})
                .into(),
            module: None,
            execution_mode: ExecutionMode::Parallel,
            reply: None,
        }
    }

    #[test]
    fn the_digest_counts_what_the_provider_sees_and_nothing_else() {
        let read = tool("read", "read a file");
        let grep = tool("grep", "search files");
        let base = tool_set_digest(&[read.clone(), grep.clone()], &Value::Null);
        // Order, duplicates and broca-side metadata don't count.
        assert_eq!(
            tool_set_digest(&[grep.clone(), read.clone(), read.clone()], &Value::Null),
            base
        );
        let mut dispatched = read.clone();
        dispatched.module = Some("fs".into());
        dispatched.execution_mode = ExecutionMode::Sequential;
        assert_eq!(
            tool_set_digest(&[dispatched, grep.clone()], &Value::Null),
            base
        );
        // A schema's key order doesn't count either: tools are compared canonically.
        let mut reordered = read.clone();
        reordered.input_schema = serde_json::from_str(
            r#"{"properties": {"path": {"type": "string"}}, "type": "object"}"#,
        )
        .unwrap();
        assert_eq!(
            tool_set_digest(&[reordered, grep.clone()], &Value::Null),
            base
        );
        // A changed description, schema or name, an added or a removed tool all count.
        let mut described = read.clone();
        described.description = "read a file, carefully".into();
        let mut schema = read.clone();
        schema.input_schema = json!({"type": "object"}).into();
        let mut renamed = read.clone();
        renamed.name = "view".into();
        for changed in [
            vec![described, grep.clone()],
            vec![schema, grep.clone()],
            vec![renamed, grep.clone()],
            vec![read.clone()],
            vec![read.clone(), grep.clone(), tool("ls", "list files")],
        ] {
            assert_ne!(tool_set_digest(&changed, &Value::Null), base);
        }
        // An operator alias renames a tool on the wire; the submit tool is offered too.
        assert_ne!(
            tool_set_digest(
                &[read.clone(), grep.clone()],
                &json!({"tool_name_aliases": {"read": "Read"}})
            ),
            base
        );
        let submit = json!({"structured_output": {
            "mode": "submit_tool", "name": "result", "schema_jcs": "{\"type\":\"object\"}",
            "enforcement": "enforced", "delivery": "strict",
        }});
        assert!(FrozenStructuredOutput::from_frozen_render_config(Some(&submit)).is_some());
        assert_ne!(
            tool_set_digest(&[read.clone(), grep.clone()], &submit),
            base
        );
        // The same submit tool without `strict` is another tool to the provider. A session's
        // runs admitted before and after the catalog's structured-output fact turned true for the
        // route offer it both ways. Only strict delivery renders the flag, so non-strict and
        // unconstrained delivery agree.
        let mut unconstrained = submit.clone();
        unconstrained["structured_output"]["delivery"] = json!("unconstrained");
        let mut non_strict = submit.clone();
        non_strict["structured_output"]["delivery"] = json!("non_strict");
        assert_ne!(
            tool_set_digest(&[read.clone(), grep.clone()], &unconstrained),
            tool_set_digest(&[read.clone(), grep.clone()], &submit)
        );
        assert_eq!(
            tool_set_digest(&[read.clone(), grep.clone()], &unconstrained),
            tool_set_digest(&[read, grep], &non_strict)
        );
    }

    #[test]
    fn anthropic_v5_digests_the_schemas_the_model_sees() {
        let legacy = json!({"family_id": "anthropic_messages", "renderer_version": 4});
        let current = json!({"family_id": "anthropic_messages", "renderer_version": 5});
        let read = tool("read", "Read a file.");
        let mut composed = read.clone();
        composed.input_schema = json!({
            "type": "object",
            "properties": {"path": {"type": "string"}},
            "anyOf": [{"required": ["path"]}],
        })
        .into();

        let unchanged = tool_set_digest(std::slice::from_ref(&read), &legacy);
        assert_eq!(tool_set_digest(&[read], &current), unchanged);
        assert_ne!(
            tool_set_digest(std::slice::from_ref(&composed), &legacy),
            unchanged
        );
        assert_eq!(tool_set_digest(&[composed], &current), unchanged);

        let mut reduced_submit = current;
        reduced_submit["structured_output"] = json!({
            "mode": "submit_tool", "name": "result",
            "schema_jcs": "{\"anyOf\":[{\"required\":[\"path\"]}],\"properties\":{\"path\":{\"type\":\"string\"}},\"type\":\"object\"}",
            "enforcement": "best_effort", "delivery": "non_strict",
        });
        let mut plain_submit = reduced_submit.clone();
        plain_submit["renderer_version"] = json!(4);
        plain_submit["structured_output"]["schema_jcs"] =
            json!("{\"properties\":{\"path\":{\"type\":\"string\"}},\"type\":\"object\"}");
        assert_eq!(
            tool_set_digest(&[], &reduced_submit),
            tool_set_digest(&[], &plain_submit)
        );
    }

    #[test]
    fn the_floor_moves_to_each_change_and_never_back() {
        let a = tool_set_digest(&[tool("read", "read a file")], &Value::Null);
        let b = tool_set_digest(&[tool("read", "read a file, carefully")], &Value::Null);
        let mut fold = SignedFloor::default();
        fold.observe_run(0, a.clone());
        fold.observe_run(4, a.clone());
        assert_eq!(
            fold.floor(),
            None,
            "an unchanged set keeps every run's reasoning"
        );
        fold.observe_run(9, b.clone());
        assert_eq!(fold.floor(), Some(9));
        fold.observe_run(15, b);
        assert_eq!(
            fold.floor(),
            Some(9),
            "a run with the same set keeps the floor"
        );
        // Back to the first set: the reasoning sent under B was signed under B, and A's was
        // already dropped, so the floor moves on rather than back.
        fold.observe_run(20, a);
        assert_eq!(fold.floor(), Some(20));
    }
}
