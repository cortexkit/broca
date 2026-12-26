use super::*;
use broca_catalog::{CatalogCache, CatalogSource, FusiformCatalogResponse};
use broca_module_serve::serves::GatewayListing;
use broca_subc::vault::{ScopedCredential, ScopedList};
use cortexkit_role_llm_runner::serves::{check_serves, decode_serves, Serves, ServesModels};
use serde_json::{json, value::RawValue, Value};
use std::collections::BTreeMap;
use std::sync::Mutex;

#[derive(Default)]
struct Vault(Mutex<Option<Arc<ScopedList>>>);

#[async_trait]
impl GatewayListing for Vault {
    async fn listing(self: Arc<Self>) -> Option<Arc<ScopedList>> {
        self.0.lock().unwrap().clone()
    }
}

impl Vault {
    fn set_gateway(&self, provider: &str) {
        *self.0.lock().unwrap() = Some(Arc::new(ScopedList {
            credentials: vec![ScopedCredential {
                id: "fixture-opaque-id".into(),
                categories: vec!["llm-gateway".into()],
                credential_type: "apikey".into(),
                serves: vec!["anthropic".into()],
                refresh_adapter: None,
                state: "active".into(),
                record_version: 1,
                operations: vec!["read".into()],
                account_id: None,
                email: None,
                org_name: None,
                provider_ids: vec![provider.into(), "openai".into()],
                auth_method: Some("gateway".into()),
                charge_basis: None,
                charge_basis_source: None,
                charge_basis_until_ms: None,
                incarnation: None,
            }],
            grants: 1,
            grant_tuples: vec![],
            view: provider.into(),
        }));
    }
}

fn catalog(cache: &CatalogCache, version: i64, extra_provider: bool) {
    fn row(npm: &str, api: Option<&str>) -> BTreeMap<String, Value> {
        let mut row = BTreeMap::from([
            ("existence".into(), json!("present")),
            ("limit.context".into(), json!(32_000)),
            ("capability.attachment".into(), json!(false)),
            ("capability.reasoning".into(), json!(false)),
            ("capability.tool_call".into(), json!(true)),
            ("wire.npm".into(), json!({"value": npm, "from": "test"})),
        ]);
        if let Some(api) = api {
            row.insert("wire.api".into(), json!({"value": api, "from": "test"}));
        }
        row
    }
    let anthropic = || row("@ai-sdk/anthropic", Some("https://anthropic.example/v1"));
    let templated_anthropic = row(
        "@ai-sdk/anthropic",
        Some("https://anthropic.example/${ACCOUNT}/v1"),
    );
    let openai = || row("@ai-sdk/openai", Some("https://openai.example/v1"));
    let gemini = || row("@ai-sdk/google", Some("https://gemini.example"));
    let mut antigravity = row("@ai-sdk/google", Some("https://gemini.example/${PROJECT}"));
    antigravity.insert(
        "route.reasoning_wire_ids".into(),
        json!({"low":"fixture-low"}),
    );
    antigravity.insert("route.reasoning_default".into(), json!("low"));
    let mut batch = openai();
    batch.insert("model.kind".into(), json!("decision"));
    // OpenCode Go's free models run through Thalamus, so broca lists them as exceptions.
    let mut go_free = anthropic();
    let zero = json!({"currency": "USD", "exponent": 9, "state": "priced", "units": 0});
    go_free.insert("rate.input".into(), zero.clone());
    go_free.insert("rate.output".into(), zero);
    let mut models = BTreeMap::from([
        ("anthropic/claude-fixture".into(), anthropic()),
        ("anthropic/templated".into(), templated_anthropic),
        (
            "cloudflare-workers-ai/@cf/deepseek-ai/deepseek-v4.1-flash-1017".into(),
            row(
                "@ai-sdk/openai-compatible",
                Some(
                    "https://api.cloudflare.com/client/v4/accounts/${CLOUDFLARE_ACCOUNT_ID}/ai/v1",
                ),
            ),
        ),
        (
            "cloudflare-workers-ai/gateway-templated".into(),
            row(
                "@ai-sdk/openai-compatible",
                Some("https://gateway.ai.cloudflare.com/v1/accounts/${CLOUDFLARE_ACCOUNT_ID}/${GATEWAY_ID}"),
            ),
        ),
        ("openai/gpt-fixture".into(), openai()),
        ("google/gemini-fixture".into(), gemini()),
        ("google/antigravity-fixture".into(), antigravity),
        ("google/no-endpoint".into(), row("@ai-sdk/google", None)),
        ("not-a-runner/clef".into(), batch.clone()),
        ("openai/decision-fixture".into(), batch),
        ("openai/login-only-fixture".into(), row("other-sdk", None)),
        (
            "not-supported/no-family".into(),
            row("other-sdk", Some("https://other.example")),
        ),
        ("opencode/hosted".into(), openai()),
        ("opencode-go/hosted".into(), anthropic()),
        ("opencode-go/hosted-free".into(), go_free),
        ("meta/muse-fixture".into(), row("other-sdk", None)),
        ("mixed/fixture".into(), openai()),
        (
            "mixed/templated".into(),
            row(
                "@ai-sdk/openai",
                Some("https://openai.example/${RESOURCE}/v1"),
            ),
        ),
        (
            "mixed/unsupported".into(),
            row("other-sdk", Some("https://other.example")),
        ),
    ]);
    if extra_provider {
        models.insert("added/model".into(), openai());
    }
    cache
        .install_for_test(
            FusiformCatalogResponse {
                trust_id: None,
                source: "test".into(),
                resolved_at_ms: version,
                catalog_version: version,
                models,
                withheld: vec![],
                uncertain: vec![],
                wire_corrections: vec![],
            },
            CatalogSource::Fusiform,
        )
        .unwrap();
}

#[derive(serde::Deserialize)]
struct Reply<'a> {
    #[serde(borrow)]
    result: &'a RawValue,
}

async fn describe<R: AsyncRead + Unpin, W: AsyncWrite + Unpin>(
    reader: &mut R,
    writer: &mut W,
    params: Value,
    corr: u64,
) -> Vec<u8> {
    write_req(
        writer,
        7,
        corr,
        json!({"method":"role.describe","params":params}),
    )
    .await;
    let reply = read_one(reader).await;
    assert_eq!(reply.header.corr, corr);
    assert_eq!(reply.header.ty, FrameType::Response);
    reply.body
}

fn serves(body: &[u8]) -> Serves {
    let reply: Reply<'_> = serde_json::from_slice(body).unwrap();
    let raw: Value = serde_json::from_str(reply.result.get()).unwrap();
    let declared = broca_module_serve::manifest::BROCA_HARNESSES.map(String::from);
    let result = decode_serves(&raw["serves"], Some(&declared)).unwrap();
    check_serves(&result, Some(&declared)).unwrap();
    result
}

fn save_samples(hello: &[u8], default: &[u8], with_serves: &[u8]) {
    let Some(dir) = std::env::var_os("BROCA_SERVES_SAMPLE_DIR") else {
        return;
    };
    #[derive(serde::Deserialize)]
    struct Hello<'a> {
        #[serde(borrow)]
        manifest: Manifest<'a>,
    }
    #[derive(serde::Deserialize)]
    struct Manifest<'a> {
        #[serde(borrow)]
        role_declarations: BTreeMap<String, &'a RawValue>,
    }
    let hello: Hello<'_> = serde_json::from_slice(hello).unwrap();
    let slot = hello.manifest.role_declarations[cortexkit_role_routing::ROLE_DECLARATIONS_KEY];
    let dir = std::path::PathBuf::from(dir);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("hello-routing-slot.json"), slot.get()).unwrap();
    for (name, body) in [
        ("role-describe.json", default),
        ("role-describe-serves.json", with_serves),
    ] {
        let reply: Reply<'_> = serde_json::from_slice(body).unwrap();
        std::fs::write(dir.join(name), reply.result.get()).unwrap();
    }
}

fn check_serves_golden(wire: &[u8]) {
    #[derive(serde::Deserialize)]
    struct Describe<'a> {
        #[serde(borrow)]
        serves: &'a RawValue,
    }
    let reply: Reply<'_> = serde_json::from_slice(wire).unwrap();
    let describe: Describe<'_> = serde_json::from_str(reply.result.get()).unwrap();
    let actual = describe.serves.get();
    if std::env::var_os("BROCA_UPDATE_GOLDEN").is_some() {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/golden/role_describe.serves.json");
        std::fs::write(path, format!("{actual}\n")).unwrap();
    } else {
        assert_eq!(
            actual,
            include_str!("../golden/role_describe.serves.json").trim_end()
        );
    }
}

#[test]
fn chatgpt_models_share_brocas_output_cap_harness() {
    use cortexkit_role_routing::declarations::parse_consumer_declarations_serving;
    use cortexkit_role_routing::placement::HarnessCapability;

    let manifest = broca_module_serve::manifest::manifest("broca");
    let slot = &manifest.role_declarations[cortexkit_role_routing::ROLE_DECLARATIONS_KEY];
    let runner =
        parse_consumer_declarations_serving(&Value::Object(slot.clone()), &super::ROUTER_GROUPS)
            .unwrap()
            .runner
            .unwrap();
    let limits = runner.typed_harness_limits().unwrap().unwrap();
    assert!(limits["broca"]
        .capabilities
        .as_ref()
        .unwrap()
        .contains(&HarnessCapability::OutputCap));

    let cache = CatalogCache::empty();
    catalog(&cache, 1, false);
    let listing = ScopedList {
        credentials: vec![],
        grants: 0,
        grant_tuples: vec![],
        view: "fixture".into(),
    };
    let serves =
        broca_module_serve::serves::snapshot_from_loaded(&cache.snapshot().unwrap(), &listing);
    let chatgpt = serves
        .list_for(Some("broca"))
        .unwrap()
        .iter()
        .find(|entry| entry.provider == "openai")
        .expect("the output-capable broca harness serves ChatGPT logins");
    assert_eq!(chatgpt.models, ServesModels::All);
    assert_eq!(chatgpt.except.as_deref().unwrap(), ["decision-fixture"]);
}

/// The served list built from `rows` alone, with no gateway, checked by the contract.
fn served_from(rows: Value) -> Serves {
    let cache = CatalogCache::empty();
    let response: FusiformCatalogResponse = serde_json::from_value(json!({
        "source": "test", "resolved_at_ms": 1, "catalog_version": 1, "models": rows,
    }))
    .unwrap();
    cache
        .install_for_test(response, CatalogSource::Fusiform)
        .unwrap();
    let listing = ScopedList {
        credentials: vec![],
        grants: 0,
        grant_tuples: vec![],
        view: "fixture".into(),
    };
    let serves =
        broca_module_serve::serves::snapshot_from_loaded(&cache.snapshot().unwrap(), &listing);
    let declared = broca_module_serve::manifest::BROCA_HARNESSES.map(String::from);
    check_serves(&serves, Some(&declared)).unwrap();
    serves
}

/// Routing must never place a chat on a model for live calls, whether or not the catalog still
/// names a request format for it.
#[test]
fn models_for_live_calls_are_left_out_of_the_served_list() {
    let chat = json!({
        "existence": "present",
        "wire.npm": {"value": "@ai-sdk/openai", "from": "test"},
        "wire.api": {"value": "https://openai.example/v1", "from": "test"},
    });
    let live = json!({
        "existence": "present",
        "model.type": "realtime",
        "wire.api": {"value": "https://openai.example/v1", "from": "test"},
    });
    let mut live_with_family = live.clone();
    live_with_family["wire.family"] = json!("openai.responses");
    let serves = served_from(json!({
        "openai/a-live": live,
        "openai/gpt-fixture": chat,
        "openai/gpt-live": live_with_family,
        "only-live/one": live,
        "only-live/two": live_with_family,
    }));
    let entries = serves.list_for(Some("broca")).unwrap();
    let excepts: BTreeMap<_, _> = entries
        .iter()
        .map(|entry| {
            assert_eq!(entry.models, ServesModels::All);
            (entry.provider.as_str(), entry.except.clone())
        })
        .collect();
    let live_models = Some(vec!["a-live".to_owned(), "gpt-live".to_owned()]);
    assert_eq!(
        excepts,
        BTreeMap::from([
            ("anthropic-platform", None),
            ("openai", live_models.clone()),
            ("openai-platform", live_models),
        ])
    );
}

/// A provider id may start with a digit. `served_from` checks the whole list with the contract.
#[test]
fn a_provider_whose_id_starts_with_a_digit_is_served() {
    let row = |npm: &str| {
        json!({
            "existence": "present",
            "wire.npm": {"value": npm, "from": "test"},
            "wire.api": {"value": "https://api.302.ai/v1", "from": "test"},
        })
    };
    let serves = served_from(json!({
        "302ai/kimi-k3": row("@ai-sdk/openai-compatible"),
        "302ai/unsupported": row("other-sdk"),
    }));
    let entry = &serves.list_for(Some("broca")).unwrap()[0];
    assert_eq!(entry.provider, "302ai");
    assert_eq!(entry.models, ServesModels::All);
    assert_eq!(entry.except.as_deref().unwrap(), ["unsupported"]);
}

#[tokio::test]
async fn role_describe_serves_tracks_complete_catalog_and_gateway_snapshots() {
    let dir = tmpdir("describe-serves");
    let registry = registry(&dir).await;
    let catalog_cache = Arc::new(CatalogCache::empty());
    let vault = Arc::new(Vault::default());
    let (client, server) = tokio::io::duplex(64 * 1024);
    let (mut reader, mut writer) = tokio::io::split(client);
    let (read_half, write_half) = tokio::io::split(server);
    let serve = tokio::spawn(broca_module_serve::serve::serve_connection_with_llm_tools(
        read_half,
        write_half,
        "broca",
        registry.clone(),
        registry,
        broca_module_serve::serve::VaultGauge::not_in_use(),
        Some(catalog_cache.clone()),
        Default::default(),
        None,
        None,
        None,
        None,
        None,
        None,
        Some(vault.clone()),
        None,
    ));
    let hello = read_one(&mut reader).await;
    assert_eq!(hello.header.ty, FrameType::Hello);
    let ack = Frame::build(
        FrameType::HelloAck,
        Flags::new(false, Priority::Passive, false),
        0,
        0,
        hello.header.corr,
        serde_json::to_vec(&ModuleHelloAckBody {
            resume_token: None,
            negotiated_ver: PROTOCOL_VERSION,
            subc_ops: vec![],
            subc_capabilities: vec![],
            storage: None,
            machine_id: None,
        })
        .unwrap(),
    )
    .unwrap();
    write_frame(&mut writer, &ack).await.unwrap();
    let bind = ModuleControlRequest::RouteBind {
        route_channel: 7,
        epoch: 1,
        target: RouteTarget::ManagementSurface {
            module_id: "broca".into(),
        },
        identity: SubcBindIdentity::new("broca", "describe"),
        principal: None,
        consumer_capabilities: None,
        admission_facts: None,
        scope: None,
        role_versions: None,
        call_mode: None,
    };
    write_req(&mut writer, 0, 1, serde_json::to_value(bind).unwrap()).await;
    assert_eq!(read_one(&mut reader).await.header.ty, FrameType::Response);

    let opt_in = || json!({"serves": true});
    let not_ready = serves(&describe(&mut reader, &mut writer, opt_in(), 2).await);
    assert_eq!(not_ready.harnesses, Some(BTreeMap::new()));

    catalog(&catalog_cache, 1, false);
    let no_vault = serves(&describe(&mut reader, &mut writer, opt_in(), 3).await);
    assert_eq!(no_vault.harnesses, Some(BTreeMap::new()));
    vault.set_gateway("anthropic-gw-acme");
    let default = describe(&mut reader, &mut writer, json!({}), 4).await;
    let reply: Reply<'_> = serde_json::from_slice(&default).unwrap();
    let default_result: Value = serde_json::from_str(reply.result.get()).unwrap();
    assert!(default_result.get("serves").is_none());
    let wire = describe(&mut reader, &mut writer, opt_in(), 5).await;
    let first = serves(&wire);
    let entries = first.list_for(Some("broca")).unwrap();
    assert_eq!(
        entries
            .iter()
            .map(|entry| entry.provider.as_str())
            .collect::<Vec<_>>(),
        [
            "anthropic",
            "anthropic-gw-acme",
            "anthropic-platform",
            "cloudflare-workers-ai",
            "google",
            "meta",
            "mixed",
            "openai",
            "openai-platform",
            "opencode-go",
        ]
    );
    let platform = entries
        .iter()
        .find(|entry| entry.provider == "openai-platform")
        .expect("routing can place OpenAI API keys on broca");
    assert_eq!(platform.models, ServesModels::All);
    assert_eq!(
        platform.except.as_deref().unwrap(),
        ["decision-fixture", "login-only-fixture"]
    );
    assert!(platform.includes(
        "gpt-fixture",
        &std::collections::BTreeSet::from(["gpt-fixture".into()])
    ));
    assert!(!entries.iter().any(|entry| entry.provider == "opencode"));
    assert_eq!(entries[0].except.as_deref().unwrap(), ["templated"]);
    assert_eq!(entries[1].models, ServesModels::All);
    assert!(
        entries[1].except.is_none(),
        "the gateway supplies its own URL"
    );
    assert_eq!(entries[2].except.as_deref().unwrap(), ["templated"]);
    assert_eq!(entries[3].models, ServesModels::All);
    assert_eq!(entries[3].except.as_deref().unwrap(), ["gateway-templated"]);
    assert_eq!(entries[4].except.as_deref().unwrap(), ["no-endpoint"]);
    assert_eq!(
        entries[6].except.as_deref().unwrap(),
        ["templated", "unsupported"]
    );
    assert_eq!(entries[9].except.as_deref().unwrap(), ["hosted-free"]);
    check_serves_golden(&wire);
    save_samples(&hello.body, &default, &wire);

    catalog(&catalog_cache, 2, false);
    let same = serves(&describe(&mut reader, &mut writer, opt_in(), 6).await);
    assert_eq!(same, first, "only changes to the lists advance generation");
    catalog(&catalog_cache, 3, true);
    let next = serves(&describe(&mut reader, &mut writer, opt_in(), 7).await);
    assert_ne!(next.generation, same.generation);
    assert_eq!(next.list_for(Some("broca")).unwrap()[0].provider, "added");
    vault.set_gateway("anthropic-gw-other");
    let other = serves(&describe(&mut reader, &mut writer, opt_in(), 8).await);
    assert_ne!(other.generation, next.generation);
    let entries = other.list_for(Some("broca")).unwrap();
    assert!(entries
        .iter()
        .any(|entry| entry.provider == "anthropic-gw-other"));
    assert!(!entries
        .iter()
        .any(|entry| entry.provider == "anthropic-gw-acme"));

    drop(writer);
    drop(reader);
    assert_eq!(serve.await.unwrap().unwrap(), ServeEnd::Eof);
    std::fs::remove_dir_all(dir).unwrap();
}
