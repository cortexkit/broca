//! Storing a run's setup parts at admission: its tools, response format, system text, render
//! config and plan manifest, each once per deployment, and the run's identity kept apart from
//! the render config part so runs on one route share it.

use super::*;

pub(super) fn read_plan_part(
    members: &mut serde_json::Map<String, Value>,
    kind: PartKind,
    plan: Value,
) -> Result<(), String> {
    if kind == PartKind::RoutedPlan && !members.contains_key("route_providers") {
        // Older RoutedPlan parts don't include the provider list. Recover it from the plan.
        let text = plan
            .as_str()
            .ok_or("the routed plan part isn't JSON text")?;
        let parsed: Value = serde_json::from_str(text).map_err(|error| error.to_string())?;
        let mut providers = std::collections::BTreeSet::new();
        for item in parsed["tool_items"].as_array().into_iter().flatten() {
            if item.get("routes").is_some() {
                providers.insert(
                    item["provider"]
                        .as_str()
                        .ok_or("a routed item has no provider")?,
                );
            }
        }
        if providers.is_empty() {
            return Err("a routed plan part carries no routed item".into());
        }
        members.insert("route_providers".into(), serde_json::json!(providers));
    }
    members.insert("plan".into(), plan);
    Ok(())
}

#[test]
fn tool_routes_old_kind_nine_plan_backfills_provider_metadata_before_republication() {
    use broca_session_store::fold::operations::ManifestRef;
    use serde_json::json;
    let mut parts = crate::parts::MemoryParts::default();
    let plan = json!(
        r#"{"tool_items":[{"provider":"aft","routes":{"argument":"machine","description":"Paired computer","values":[{"value":"here","provider":"aft"}]}},{"provider":"other"}]}"#
    );
    let reference = ManifestRef {
        parts: vec![
            parts.put(PartKind::RoutedPlan, &plan).unwrap(),
            parts.put(PartKind::Tools, &json!([])).unwrap(),
            parts.put(PartKind::SystemText, &json!("")).unwrap(),
        ],
        rest: Some(
            json!({"plan_identity":"p","composition_digest":"c","system_digest":"s","join_version":1,"role_versions":{}}),
        ),
    };
    let manifest = stored_manifest(&reference, &parts).unwrap();
    assert_eq!(manifest.route_providers, ["aft"]);
    assert!(manifest.has_tool_routes());
    assert!(!manifest.has_marked_tools());
    let mut setup = Vec::new();
    manifest_parts(&manifest, &mut parts, &mut setup).unwrap();
    assert_eq!(setup[0], reference.parts[0]);
    let mut legacy = serde_json::Map::new();
    let opaque = json!("an opaque legacy plan part");
    read_plan_part(&mut legacy, PartKind::Plan, opaque.clone()).unwrap();
    assert_eq!(legacy["plan"], opaque);
    assert!(!legacy.contains_key("route_providers"));
}

/// Stores a plan manifest's shared members as setup parts, in a fixed order: the plan, each
/// provider's answer, the manifest's tools, its system text and its hook declarations. Returns
/// what remains of the manifest, or `None` when nothing does.
pub fn manifest_parts(
    manifest: &broca_records::record::PlanManifest,
    parts: &mut dyn Parts,
    setup: &mut Vec<broca_session_store::record::PartRef>,
) -> Result<Option<Value>, LoopError> {
    let Value::Object(mut members) =
        serde_json::to_value(manifest).map_err(|e| LoopError::Parts(e.to_string()))?
    else {
        return Err(LoopError::Parts("a manifest isn't an object".into()));
    };
    let mut put = |kind: PartKind, value: &Value| -> Result<(), LoopError> {
        setup.push(parts.put(kind, value).map_err(LoopError::Parts)?);
        Ok(())
    };
    if let Some(plan) = members.remove("plan") {
        let kind = if manifest.has_tool_routes() {
            PartKind::RoutedPlan
        } else {
            PartKind::Plan
        };
        put(kind, &plan)?;
    }
    // What the plan says about replies is copied beside the manifest reference, so live controls
    // and `session.head` read it without opening the opaque plan part. The plan itself remains the
    // source of the step's stamps on replay.
    if let Ok(Value::Object(reply)) = serde_json::to_value(manifest.reply()) {
        members.extend(reply);
    }
    if let Some(Value::Array(fetches)) = members.remove("fetches") {
        for fetch in &fetches {
            put(PartKind::ProviderAnswer, fetch)?;
        }
    }
    for (key, kind) in [
        ("tools", PartKind::Tools),
        ("system_text", PartKind::SystemText),
        ("declarations", PartKind::Declarations),
    ] {
        if let Some(value) = members.remove(key) {
            put(kind, &value)?;
        }
    }
    Ok((!members.is_empty()).then_some(Value::Object(members)))
}

/// The setup parts a run's start names, as [`store_setup`] stored them, what remains of its
/// manifest, which stays with the run's choices, and the run's identity, which its start keeps
/// beside the shared render config part.
pub(super) struct Setup {
    pub(super) parts: Vec<PartRef>,
    pub(super) manifest_rest: Option<Value>,
    /// The plan the run's hooks come from, when it isn't its own manifest.
    pub(super) hooks_manifest: Option<Value>,
    pub(super) render_identity: Option<Value>,
}

/// Stores the run's setup parts, then has the run hold their shared decoded values in place of
/// the ones its send gave: its tools, response format, system text, render config and manifest
/// with its tool list. Its resume and the session's next run (which inherits its tools) read
/// the same parts, so every request of the session renders the same values, and every run of
/// the process on the same parts holds one copy of each. The render config is stored without
/// the run's identity ([`broca_provider::render_identity`]), so runs on one route share its
/// part, and the run holds the part with its identity joined back on top, as its resume reads
/// it. A part that doesn't decode refuses the run.
pub(super) fn store_setup(
    parts: &mut dyn Parts,
    admission: &mut Admission,
) -> Result<Setup, LoopError> {
    let (render_config, render_identity) =
        broca_provider::render_identity::split(&admission.render_config);
    let mut setup = Vec::new();
    // A planned run's system text is part of its manifest; any other run's is its own part.
    let global_system = (admission.manifest.is_none() && !admission.global_system.is_empty())
        .then(|| serde_json::to_value(&admission.global_system))
        .transpose()
        .map_err(|e| LoopError::Parts(e.to_string()))?
        .unwrap_or(Value::Null);
    for (kind, value) in [
        (PartKind::Tools, serde_json::to_value(&admission.tools)),
        (
            PartKind::ResponseFormat,
            serde_json::to_value(&admission.response_format),
        ),
        (PartKind::GlobalSystem, Ok(global_system)),
        (PartKind::RenderConfig, Ok(render_config)),
    ] {
        let value = value.map_err(|e| LoopError::Parts(e.to_string()))?;
        if value.is_null() {
            continue;
        }
        setup.push(parts.put(kind, &value).map_err(LoopError::Parts)?);
    }
    // A manifest's shared members are setup parts after the run config's, in the order the
    // resume reads them back; what remains of it stays with the run's choices.
    let config_parts = setup.len();
    let manifest_rest = match &admission.manifest {
        Some(manifest) => manifest_parts(manifest, parts, &mut setup)?,
        None => None,
    };
    let hooks_manifest = (admission.hooks_manifest.as_ref())
        .map(|manifest| crate::queue::receipt_manifest(manifest, parts))
        .transpose()
        .map_err(LoopError::Parts)?;
    let parts = &*parts;
    fn decoded<T>(parts: &dyn Parts, part: &PartRef) -> Result<Arc<T>, LoopError>
    where
        T: serde::de::DeserializeOwned + Send + Sync + 'static,
    {
        crate::parts::shared(parts, part).map_err(|error| {
            LoopError::Parts(format!("the run's {:?} setup part: {error}", part.kind))
        })
    }
    for part in &setup[..config_parts] {
        match part.kind {
            PartKind::Tools => admission.tools = decoded(parts, part)?,
            PartKind::ResponseFormat => admission.response_format = decoded(parts, part)?,
            PartKind::GlobalSystem => admission.global_system = decoded(parts, part)?,
            PartKind::RenderConfig => {
                admission.render_config = broca_session_store::record::join_render_identity(
                    decoded(parts, part)?,
                    render_identity.as_ref(),
                )
                .map_err(|reason| LoopError::Parts(format!("the run's render config: {reason}")))?
            }
            _ => {}
        }
    }
    if admission.manifest.is_some() {
        // The reference the run's start makes to its manifest, as a later read takes it.
        let reference = broca_session_store::fold::operations::ManifestRef {
            parts: setup[config_parts..].to_vec(),
            rest: manifest_rest.clone(),
        };
        let manifest = stored_manifest(&reference, parts)?;
        // A planned run with a compaction plan version renders its manifest's system text, as
        // `global_system` decided before the manifest was read back.
        if admission.compaction_plan_version.is_some() {
            admission.global_system = manifest_system(&reference, &manifest, parts)?;
        }
        admission.manifest = Some(manifest);
    }
    Ok(Setup {
        parts: setup,
        manifest_rest,
        hooks_manifest,
        render_identity,
    })
}
