use std::path::Path;
use std::sync::Arc;

use serde_json::{json, Value};
use subc_client_rs::{HandlerOutcome, ModuleHandler, RequestCtx};
use subc_protocol::manifest::{
    Concurrency, ExecutionMode, IdentityScope, ManagementOperation, ManagementOperationKind,
    ModuleManifest, ProviderRole, Tool,
};
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use super::key_trial::KeyVault;
use super::model::{INPUT_NANOS, KEY, MODEL, OUTPUT_NANOS, TOOL};

pub(super) const ACCOUNT: &str = "fixture-metered-key";
const CREDENTIAL: &str = "apikey:openai:fixture-metered-key";
pub(super) const TOOL_MODULE: &str = "spend-wait-tools";
const TRUST_ID: &str = "7707e6a4389947b99871e28f44005047";

#[derive(Default)]
pub(super) struct ToolGate {
    pub arrived: Notify,
    pub release: Notify,
}

enum Peer {
    Vault(Option<Arc<KeyVault>>),
    Catalog(Value, bool),
    Tool(Arc<ToolGate>),
}

pub(super) struct Peers(Vec<JoinHandle<()>>);

impl Drop for Peers {
    fn drop(&mut self) {
        for task in &self.0 {
            task.abort();
        }
    }
}

impl Peers {
    pub(super) async fn register(
        file: &Path,
        model_url: &str,
        gate: Arc<ToolGate>,
        cards: bool,
        key_vault: Option<Arc<KeyVault>>,
    ) -> Self {
        let mut peers = Self(vec![]);
        let serves_planes = key_vault.is_some();
        peers.0.push(
            serve(
                file,
                broca_module_serve::consumer_routes::CREDENTIALS_MODULE_ID,
                ProviderRole::ManagementSurface {
                    operations: [
                        "credential.list_scoped",
                        "credential.get_scoped",
                        "auth.watch_scoped",
                    ]
                    .into_iter()
                    .map(|name| ManagementOperation {
                        name: name.into(),
                        kind: ManagementOperationKind::Query,
                        description: None,
                    })
                    .collect(),
                    config_schema: json!({}),
                    observability: vec![],
                    identity_scope: vec![],
                    concurrency: Concurrency::ModuleManaged,
                },
                Peer::Vault(key_vault),
            )
            .await,
        );
        for (module, names, handler) in [
            (
                "fusiform",
                &[
                    "catalog.status",
                    "catalog.get",
                    "catalog.history",
                    "plan.prices",
                ][..],
                Peer::Catalog(catalog(model_url, cards), serves_planes),
            ),
            (TOOL_MODULE, &[TOOL][..], Peer::Tool(gate)),
        ] {
            peers.0.push(
                serve(
                    file,
                    module,
                    ProviderRole::ToolProvider {
                        tools: names.iter().map(|name| tool(name)).collect(),
                        identity_scope: vec![IdentityScope::Project, IdentityScope::Session],
                        concurrency: Concurrency::ModuleManaged,
                        emits_push: false,
                        sub_supervises: false,
                    },
                    handler,
                )
                .await,
            );
        }
        peers
    }
}

fn tool(name: &str) -> Tool {
    Tool {
        name: name.into(),
        description: Some("A scripted trial tool.".into()),
        execution_mode: ExecutionMode::Pure,
        schema: json!({"type":"object"}),
    }
}

async fn serve(file: &Path, module: &str, role: ProviderRole, peer: Peer) -> JoinHandle<()> {
    let (_, serve) = subc_client_rs::serve_with_handle(
        file,
        ModuleManifest::builder(module, env!("CARGO_PKG_VERSION"))
            .provides(vec![role])
            .build(),
        peer,
    )
    .await
    .unwrap_or_else(|e| panic!("register {module}: {e}"));
    tokio::spawn(async move {
        let _ = serve.await;
    })
}

pub(super) fn catalog(url: &str, cards: bool) -> Value {
    let rate = |nanos: u64| {
        json!({"currency":"USD","exponent":9,"state":"priced","units":nanos * 1_000_000,
            "unit_provenance":{"kind":"stated"}})
    };
    // At a cent per input token, even a short prompt exceeds the card trial's day limit
    // before the runner has any reason to contact the model.
    let input = if cards { 10_000_000 } else { INPUT_NANOS };
    let output = if cards { 20_000_000 } else { OUTPUT_NANOS };
    json!({"source":"models.dev","resolved_at_ms":1,"catalog_version":1,"trust_id":TRUST_ID,
        "models":{format!("openai/{MODEL}"):{"existence":"present","limit.context":32000,
            "limit.output":1024,"capability.tool_call":true,"capability.reasoning":false,
            "wire.npm":{"value":"@ai-sdk/openai","from":"fixture"},
            "wire.api":{"value":url,"from":"fixture"},
            "wire.shape":{"value":"completions","from":"fixture"},
            "rate.input":rate(input),"rate.output":rate(output)}}})
}

#[async_trait::async_trait]
impl ModuleHandler for Peer {
    async fn handle(&self, context: RequestCtx, body: Vec<u8>) -> HandlerOutcome {
        let request: Value = serde_json::from_slice(&body).unwrap();
        let reply = match self {
            Self::Vault(Some(vault)) if request["method"] == "auth.watch_scoped" => {
                return vault.watch(context).await;
            }
            Self::Vault(Some(vault)) => vault.reply(&request),
            Self::Vault(None) if request["method"] == "credential.list_scoped" => json!({"result":{
                "credentials":[{"id":CREDENTIAL,"type":"apikey","categories":["llm-provider"],
                    "serves":["openai"],"provider_ids":["openai"],"auth_method":"apikey",
                    "state":"active","record_version":1,"operations":["read"],
                    "charge_basis":"metered_api","charge_basis_source":"override"}],
                "grants":1,"grant_tuples":[],"view":"spend-wait-trial"}}),
            Self::Vault(None)
                if request["method"] == "credential.get_scoped"
                    && request["params"]["credential_id"] == CREDENTIAL =>
            {
                json!({"result":{
                "payload":KEY.as_bytes(),"expires_at_ms":null,"record_version":1,
                "credential_id":CREDENTIAL,"hosts":["127.0.0.1"]}})
            }
            Self::Catalog(rows, serves_planes) if request["name"] == "catalog.get" => {
                let arguments = &request["arguments"];
                if *serves_planes && arguments["auth_method"].is_string() {
                    catalog_plane(rows, arguments)
                } else {
                    rows.clone()
                }
            }
            Self::Catalog(..) if request["name"] == "catalog.status" => json!({
                "source":"models.dev","catalog_version":1,"model_count":1,"models_priced":1,
                "era_count":2,"recent_polls":[],"rates_version":1,"history_begins_at_ms":1,
                "trust":{"format":"cortexkit-catalog-trust/v1","state":"verified","id":TRUST_ID,
                    "since_ms":1,"key_list_seq":0,"reason":"","proof_pending":false}}),
            Self::Catalog(..) if request["name"] == "plan.prices" => json!({
                "source":"models.dev","resolved_at_ms":1,"trust_id":TRUST_ID,"prices":[],
                "tier_vocabulary":"vendor","unit_policy":"fixture prices",
                "charge_basis":[{"provider_id":"openai","auth_method":"apikey","basis":"metered_api",
                    "established_at_ms":1,"source":{"ref":"https://example.invalid/fixture",
                    "quote":"The fixture bills per token."}}],"plan_charge_basis":[]}),
            Self::Catalog(rows, _) if request["name"] == "catalog.history" => {
                let arguments = &request["arguments"];
                let rates = &rows["models"][format!("openai/{MODEL}")];
                let mut answer = json!({"source":"models.dev","trust_id":TRUST_ID,
                    "provider_id":arguments["provider_id"],"model_id":arguments["model_id"],"eras":[]});
                if arguments["served"] == true {
                    let mut served = serde_json::Map::new();
                    if arguments["provider_id"] == "openai" && arguments["model_id"] == MODEL {
                        for key in ["rate.input", "rate.output"] {
                            served.insert(
                                key.to_owned(),
                                json!([{"from_ms":1,"until_ms":null,
                                "state":"value","source":"upstream","value":rates[key]}]),
                            );
                        }
                    }
                    answer["fact_prefix"] = arguments["fact_prefix"].clone();
                    answer["served_by_key"] = Value::Object(served);
                } else if let Some(key) = arguments["fact_key"].as_str() {
                    answer["fact_key"] = json!(key);
                    if !rates[key].is_null() {
                        answer["eras"] =
                            json!([{"boundary_at_ms":1,"boundary_kind":"seed","value":rates[key]}]);
                    }
                }
                answer
            }
            Self::Tool(gate) if request["name"] == TOOL => {
                gate.arrived.notify_one();
                gate.release.notified().await;
                json!({"content":[{"type":"text","text":"Trial tool finished."}]})
            }
            _ => {
                return HandlerOutcome::Error {
                    code: "unknown_method".into(),
                    message: "not a trial fixture operation".into(),
                }
            }
        };
        HandlerOutcome::Response(serde_json::to_vec(&reply).unwrap())
    }
}

fn catalog_plane(rows: &Value, arguments: &Value) -> Value {
    if arguments["provider_id"] != "openai" || arguments["auth_method"] != "apikey" {
        return json!({"error":{"code":"no_coverage","message":"not a trial billing plane"}});
    }
    let mut scoped = rows.clone();
    scoped["plane"] = json!({"provider_id":"openai","auth_method":"apikey","kind":"upstream"});
    scoped
}
