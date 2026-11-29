use super::*;

pub(super) const TARGET: &str = "conformance-route-target";
pub(super) type ObservedCalls = HashMap<String, Vec<(String, Value)>>;

pub(super) fn schema(clash: bool) -> Value {
    let mut schema =
        json!({"type":"object", "properties":{"marker":{"type":"string"}}, "required":["marker"]});
    if clash {
        schema["properties"]["machine"] = json!({"type":"string"});
    }
    schema
}

pub(super) fn pin() -> String {
    let digest = cortexkit_role_tool_provider::catalog::schema_digest(&schema(false)).unwrap();
    format!("tp1:{SCRIPTED_TOOL}:{digest}:1")
}

pub(super) fn plan_fields(
    subject: &BrocaSubject,
    session: &str,
    routes: &Value,
    clash: bool,
) -> Map<String, Value> {
    let mut fields = subject.send_fields(session, true);
    subject
        .shared
        .route_calls
        .lock()
        .unwrap()
        .entry(session.into())
        .or_default();
    let composition = json!({"providers":[{"provider":TOOL_MODULE,"tools":[{"name":SCRIPTED_TOOL,"capabilities":[]}]}],
        "step_transform_items":[]});
    let digest = cortexkit_role_tool_provider::catalog::composition_digest(&composition).unwrap();
    fields.remove("tools");
    fields.remove("system");
    fields.insert("plan".into(), json!({
        "tool_items":[{"provider":TOOL_MODULE,"preset":"conformance","params":{"routes_fixture":clash},"routes":routes}],
        "system_text_items":[{"provider":TOOL_MODULE,"preset":"conformance","params":{"session":session}}],
        "step_transform_items":[], "composition":composition, "composition_digest":digest,
    }));
    fields
}

pub(super) fn offered_schema(shared: &Shared, session: &str) -> Result<Value, HarnessError> {
    shared
        .bodies
        .lock()
        .unwrap()
        .get(session)
        .and_then(|bodies| bodies.first())
        .and_then(|body| body["tools"].as_array())
        .and_then(|tools| {
            tools
                .iter()
                .find(|tool| tool["function"]["name"] == SCRIPTED_TOOL)
        })
        .and_then(|tool| tool["function"].get("parameters"))
        .cloned()
        .ok_or_else(|| HarnessError::new("the model received no scripted tool schema"))
}
