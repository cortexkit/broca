//! The second text request, sent when an optional tool provider is absent.

use super::*;

/// A provider with a tool list of its own: it answers the tools a request names, and its default
/// list to a request that names none. Its text names the tools it was composed for. `later` is
/// what it answers to the second request instead of the tools named there.
#[derive(Default)]
struct WithDefaults {
    later: Option<Vec<&'static str>>,
    requests: std::sync::Mutex<Vec<Value>>,
}

const DEFAULTS: [&str; 3] = ["bash", "edit", "read"];

#[async_trait]
impl Fetcher for WithDefaults {
    async fn catalog(&self, provider: &str, request: &CatalogRequest) -> Result<Value, FetchError> {
        if provider == "optional" {
            return Err(FetchError::UnknownModule);
        }
        let request = serde_json::to_value(request).unwrap();
        let second = {
            let mut requests = self.requests.lock().unwrap();
            requests.push(request.clone());
            requests.len() == 2
        };
        let asked = request["params"]["tools"].as_array().map(|tools| {
            let names = tools.iter().map(|tool| tool.as_str().unwrap().to_owned());
            names.collect::<Vec<_>>()
        });
        let names = match &self.later {
            Some(later) if second => later.iter().map(|name| (*name).to_owned()).collect(),
            _ => asked.unwrap_or_else(|| DEFAULTS.map(str::to_owned).to_vec()),
        };
        let digest =
            cortexkit_role_tool_provider::catalog::composition_digest(&request["composition"])
                .unwrap();
        let schema = json!({"type": "object", "properties": {}});
        let tools: Vec<Value> = names
            .iter()
            .map(|name| {
                json!({
                    "name": name, "semantics": 1, "capabilities": [], "description": name,
                    "schema_digest":
                        cortexkit_role_tool_provider::catalog::schema_digest(&schema).unwrap(),
                    "input_schema": schema,
                })
            })
            .collect();
        let text = format!("how to use {}", names.join(", "));
        Ok(json!({
            "generation": "1", "catalog_digest": "catalog", "composition_digest": digest,
            "tools": tools,
            "system_text": {
                "text": text,
                "item_digest": cortexkit_role_tool_provider::catalog::system_text_digest(&text),
                "preflight_digest": "preflight", "composition_digest": digest, "tool_names": names
            }
        }))
    }
    async fn declare(&self, _: &str, _: &DeclareRequest) -> Result<Value, FetchError> {
        unreachable!()
    }
    async fn describe_compaction(&self, _: &str) -> Result<DescribeAnswer, FetchError> {
        unreachable!()
    }
}

/// A plan with `chosen`'s one tool, `read`, and its text, beside a provider that may be absent.
fn plan() -> Plan {
    let composition = json!({"providers": [
        {"provider": "chosen", "tools": [{"name": "read", "capabilities": []}]},
        {"provider": "optional", "tools": []},
    ], "step_transform_items": []});
    let plan = json!({
        "tool_items": [
            {"provider": "chosen", "preset": "head", "params": {"tools": ["read"]}},
            {"provider": "optional", "params": {}, "optional": true},
        ],
        "system_text_items": [{"provider": "chosen", "preset": "head", "params": {}}],
        "step_transform_items": [],
        "composition_digest":
            cortexkit_role_tool_provider::catalog::composition_digest(&composition).unwrap(),
        "composition": composition,
    });
    crate::parse_plan(&plan, crate::CompactionSupport::Unsupported).unwrap()
}

async fn admitted(provider: &WithDefaults) -> Result<Admitted, Refusal> {
    let session = broca_protocol::BindIdentity::new("/project", "test", "session");
    admit(&plan(), provider, &session, ADMISSION_DEADLINE).await
}

/// The second request names the same tools as the first, so the provider's text is about the
/// tools the model gets, and its other tools don't make the plan stale.
#[tokio::test]
async fn a_text_asked_for_again_is_written_for_the_planned_tools() {
    let provider = WithDefaults::default();
    let admitted = admitted(&provider).await.unwrap();
    let requests = provider.requests.lock().unwrap();
    let [first, second] = requests.as_slice() else {
        panic!("one planned round and one more for the text: {requests:?}");
    };
    for member in ["preset", "params", "system_text"] {
        assert_eq!(first[member], second[member], "{member}");
    }
    assert_ne!(first["composition"], second["composition"]);
    let tools: Vec<_> = admitted
        .manifest
        .tools
        .iter()
        .map(|tool| &*tool.name)
        .collect();
    assert_eq!(tools, ["read"]);
    assert_eq!(admitted.manifest.system_text, "how to use read");
}

/// A provider whose tools changed between the two requests wrote its text for other tools.
#[tokio::test]
async fn a_text_written_for_other_tools_makes_the_plan_stale() {
    for later in [vec!["read", "edit"], vec![]] {
        let provider = WithDefaults {
            later: Some(later.clone()),
            ..WithDefaults::default()
        };
        let refusal = admitted(&provider).await.unwrap_err();
        assert!(
            matches!(refusal, Refusal::PlanStale { .. }),
            "{later:?}: {refusal:?}"
        );
    }
}
