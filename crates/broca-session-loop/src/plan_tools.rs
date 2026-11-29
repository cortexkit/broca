//! A run at a prefix rebuild takes the current definition of a versioned tool whose provider
//! still serves the major the session froze (llm-runner's `tool_versions` group). The prompt is
//! written afresh there anyway, so the newer description or schema costs no extra rewrite.
//! The run's start then records the manifest and tools it froze, so its resume and the
//! session's later runs keep them. Like any change to the tools a request renders, it also
//! ends the reuse of earlier signed reasoning on routes that bind it to the request prefix:
//! later requests leave that reasoning out (see `crate::run::signed_floor`).

use std::sync::Arc;

use broca_core::capability::ToolManifest;
use broca_core::tool_plane::CompatibleTool;
use broca_protocol::request::Tool;
use broca_records::{record::FetchOutcome, record::PlanManifest};

/// `manifest` and `offered` (the run's tools, in the order the model sees them) with each tool
/// in `changes` given its current description and input schema, and its frozen pin replaced
/// by the current one. Everything else about the tool, and every other tool, stays as frozen.
/// `None` when nothing in `changes` names a tool of the manifest.
pub fn take_compatible_tools(
    manifest: &PlanManifest,
    offered: &Arc<Vec<Tool>>,
    changes: &[CompatibleTool],
) -> Option<(PlanManifest, Arc<Vec<Tool>>)> {
    if changes.is_empty() {
        return None;
    }
    let dispatch = if manifest.has_marked_tools() {
        Some(
            ToolManifest::from_shared_tools(Arc::clone(&manifest.tools))
                .with_plan_manifest(manifest)
                .ok()?,
        )
    } else {
        None
    };
    // A compatible minor can refresh the provider schema but cannot drop or take over the
    // runner's frozen routing field. Keep the old pin together with the old schema on a clash.
    let mut augmented = std::collections::HashMap::new();
    let changes = changes
        .iter()
        .filter(|change| {
            let Some(routes) = dispatch
                .as_ref()
                .and_then(|d| d.tool_routes(&change.tool.name))
            else {
                return true;
            };
            if let Some(tool) = manifest.tools.iter().find(|tool| {
                tool.name == change.tool.name
                    && tool.module.as_deref() == Some(change.provider.as_str())
            }) {
                let raw = manifest.raw_routed_tool(&change.provider, tool);
                let pin = dispatch
                    .as_ref()
                    .and_then(|d| d.provider_declarations(&change.provider))
                    .and_then(|d| d.schema_pins.as_ref())
                    .and_then(|pins| pins.get(&tool.name));
                if raw.description == change.tool.description
                    && raw.has_same_input_schema(&change.tool)
                    && pin == Some(&change.pin)
                {
                    return false;
                }
            }
            let schema = change.tool.input_schema.parse();
            if routes.check_schema(&schema, 0).is_err()
                || !schema.is_object()
                || schema
                    .get("properties")
                    .is_some_and(|properties| !properties.is_object())
            {
                return false;
            }
            augmented.insert(
                change.tool.name.as_str(),
                broca_protocol::json::Json::from(routes.offer(&schema)),
            );
            true
        })
        .collect::<Vec<_>>();
    let change_of = |provider: Option<&str>, name: &str| {
        changes
            .iter()
            .find(|change| Some(change.provider.as_str()) == provider && change.tool.name == name)
    };
    let take = |tools: &mut Vec<Tool>, provider: Option<&str>| {
        let mut took = false;
        for tool in tools {
            if let Some(change) = change_of(provider.or(tool.module.as_deref()), &tool.name) {
                tool.description.clone_from(&change.tool.description);
                let schema = if provider.is_none() {
                    augmented
                        .get(tool.name.as_str())
                        .unwrap_or(&change.tool.input_schema)
                } else {
                    &change.tool.input_schema
                };
                tool.input_schema.clone_from(schema);
                took = true;
            }
        }
        took
    };
    let mut manifest = manifest.clone();
    if !take(Arc::make_mut(&mut manifest.tools), None) {
        return None;
    }
    for fetch in &mut manifest.fetches {
        let FetchOutcome::Answered {
            tools,
            declarations_frozen,
            ..
        } = &mut fetch.outcome
        else {
            continue;
        };
        // A fetch's answered tools carry no module: the fetch is the provider's.
        take(Arc::make_mut(tools), Some(&fetch.provider));
        let pins = declarations_frozen
            .as_deref_mut()
            .and_then(|declarations| declarations.schema_pins.as_mut());
        for (name, pin) in pins.into_iter().flatten() {
            if let Some(change) = change_of(Some(&fetch.provider), name) {
                *pin = change.pin.clone();
            }
        }
    }
    let mut offered = Arc::clone(offered);
    take(Arc::make_mut(&mut offered), None);
    Some((manifest, offered))
}

#[cfg(test)]
mod tests {
    use super::*;
    use broca_records::{
        record::DispatchSchemaPin, record::FrozenProviderDeclarations, record::ProviderFetch,
    };
    use serde_json::json;

    fn tool(name: &str, module: Option<&str>, description: &str) -> Tool {
        let mut tool: Tool = serde_json::from_value(json!({
            "name": name,
            "description": description,
            "input_schema": {"type": "object"},
        }))
        .unwrap();
        tool.module = module.map(str::to_owned);
        tool
    }

    fn pin(digest: char, major: u64) -> DispatchSchemaPin {
        DispatchSchemaPin {
            schema_digest: digest.to_string().repeat(64),
            semantics: 1,
            major: Some(major),
        }
    }

    fn manifest() -> PlanManifest {
        PlanManifest {
            route_providers: Vec::new(),
            rich_ui: None,
            plan: broca_records::record::OpaqueJson::from_json_text(json!({}).to_string()).unwrap(),
            plan_identity: "plan-1".into(),
            composition_digest: "composition".into(),
            tools: Arc::new(vec![
                tool("read", Some("aft"), "Read a file."),
                tool("bash", Some("aft"), "Run a command."),
            ]),
            system_text: String::new(),
            system_digest: "system".into(),
            join_version: 1,
            role_versions: Default::default(),
            declarations: Vec::new(),
            fetches: vec![ProviderFetch {
                provider: "aft".into(),
                outcome: FetchOutcome::Answered {
                    catalog_digest: "one".into(),
                    tools: Arc::new(vec![
                        tool("read", None, "Read a file."),
                        tool("bash", None, "Run a command."),
                    ]),
                    text: None,
                    result_ops: None,
                    reply: None,
                    declarations_frozen: Some(Box::new(FrozenProviderDeclarations {
                        schema_pins: Some(
                            [("read".into(), pin('a', 2)), ("bash".into(), pin('b', 1))].into(),
                        ),
                        ..Default::default()
                    })),
                    reference_slots: None,
                },
            }],
        }
    }

    #[test]
    fn a_compatible_tool_takes_its_current_definition_and_pin_everywhere_it_is_frozen() {
        let manifest = manifest();
        let offered = Arc::new(vec![tool("read", Some("aft"), "Read a file.")]);
        let mut current = tool("read", Some("aft"), "Read a file, or part of one.");
        current.input_schema =
            json!({"type": "object", "properties": {"lines": {"type": "string"}}}).into();
        let change = CompatibleTool {
            provider: "aft".into(),
            tool: current.clone(),
            pin: pin('c', 2),
        };
        let (taken, offered) = take_compatible_tools(&manifest, &offered, &[change]).unwrap();
        assert_eq!(taken.tools[0], current);
        assert_eq!(taken.tools[1], manifest.tools[1]);
        assert_eq!(offered[0], current);
        let FetchOutcome::Answered {
            tools,
            declarations_frozen,
            ..
        } = &taken.fetches[0].outcome
        else {
            unreachable!()
        };
        assert_eq!(tools[0].description, current.description);
        assert_eq!(tools[0].module, None);
        let pins = declarations_frozen
            .as_ref()
            .unwrap()
            .schema_pins
            .as_ref()
            .unwrap();
        assert_eq!(pins["read"], pin('c', 2));
        assert_eq!(pins["bash"], pin('b', 1));
        assert_eq!(taken.plan_identity, manifest.plan_identity);
    }

    #[test]
    fn a_change_naming_no_frozen_tool_changes_nothing() {
        let manifest = manifest();
        let offered = Arc::clone(&manifest.tools);
        for change in [
            CompatibleTool {
                provider: "aft".into(),
                tool: tool("grep", Some("aft"), "Search."),
                pin: pin('d', 1),
            },
            CompatibleTool {
                provider: "other".into(),
                tool: tool("read", Some("other"), "Read elsewhere."),
                pin: pin('e', 2),
            },
        ] {
            assert_eq!(take_compatible_tools(&manifest, &offered, &[change]), None);
        }
    }

    #[test]
    fn tool_routes_compatible_minor_preserves_the_argument_and_clash_preserves_the_pin() {
        let mut manifest = manifest();
        manifest.route_providers.push("aft".into());
        manifest.plan = broca_records::record::OpaqueJson::from_json_text(json!({"tool_items":[{
            "provider":"aft", "params":{}, "routes":{"argument":"machine","description":"Pick a machine",
                "values":[{"value":"office","provider":"other"}]}
        }]}).to_string()).unwrap();
        let FetchOutcome::Answered {
            declarations_frozen: Some(frozen),
            ..
        } = &mut manifest.fetches[0].outcome
        else {
            panic!("missing frozen catalog")
        };
        frozen.routed_tools = Some(["read".into()].into());
        let property = json!({"type":"string","description":"Pick a machine"});
        Arc::make_mut(&mut manifest.tools)[0].input_schema =
            json!({"type":"object","properties":{"machine":property}}).into();
        // No taken shape means no advance of the signed floor at the prefix rebuild.
        assert!(take_compatible_tools(
            &manifest,
            &manifest.tools,
            &[CompatibleTool {
                provider: "aft".into(),
                tool: tool("read", Some("aft"), "Read a file."),
                pin: pin('a', 2)
            }]
        )
        .is_none());
        let mut newer = tool("read", Some("aft"), "Read a range.");
        newer.input_schema =
            json!({"type":"object","properties":{"start":{"type":"integer"}}}).into();
        let change = CompatibleTool {
            provider: "aft".into(),
            tool: newer.clone(),
            pin: pin('c', 2),
        };
        let (new, offered) = take_compatible_tools(&manifest, &manifest.tools, &[change]).unwrap();
        let expected =
            json!({"type":"object","properties":{"start":{"type":"integer"}, "machine":property}});
        assert_eq!(new.tools[0].input_schema.parse(), expected);
        assert_eq!(offered[0].input_schema.parse(), expected);
        let FetchOutcome::Answered {
            tools,
            declarations_frozen: Some(frozen),
            ..
        } = &new.fetches[0].outcome
        else {
            panic!("missing refreshed catalog")
        };
        assert_eq!(tools[0].input_schema, newer.input_schema);
        assert_eq!(frozen.schema_pins.as_ref().unwrap()["read"], pin('c', 2));

        newer.input_schema =
            json!({"type":"object","properties":{"machine":{"type":"integer"}}}).into();
        let clash = CompatibleTool {
            provider: "aft".into(),
            tool: newer,
            pin: pin('d', 2),
        };
        assert!(
            take_compatible_tools(&new, &offered, &[clash]).is_none(),
            "a clash must not take the new schema or pin"
        );
    }
}
