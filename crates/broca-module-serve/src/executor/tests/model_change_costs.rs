use super::*;
use broca_catalog::{CatalogCache, CatalogSource};
use broca_module::{DefaultOpener, LineageRegistry, ServeHandler};
use broca_records::session_storage::StorageClass;
use broca_session_store::{
    backend::{LocalBackend, SessionAddr},
    keys::{Cipher, DeploymentKey},
    record,
    session::Session,
    synthetic::{Runs, Shape},
};
use cortexkit_role_llm_runner::head_selection::PlanModel;
use serde_json::{json, Value};

mod active;

const METHOD: &str = "session.model_change_costs";
const HOOK: &str = "BROCA_TEST_HOOKS_MID_RUN_MODEL_V1";

fn costs_child(name: &str) -> bool {
    run_catalog_drift_child_with(&format!("model_change_costs::{name}"), |command| {
        command.env(HOOK, "1");
    })
}

fn select(provider: &str, model: &str, variant: Option<&str>, tier: Option<&str>) -> Value {
    let mut value = json!({"provider": provider, "model": model});
    if let Some(variant) = variant {
        value["variant"] = json!(variant);
    }
    if let Some(tier) = tier {
        value["service_tier"] = json!(tier);
    }
    value
}

fn codes<'a>(result: &'a Value, timing: &str) -> Vec<&'a str> {
    result[timing]
        .as_array()
        .unwrap_or_else(|| panic!("missing {timing}: {result}"))
        .iter()
        .map(|effect| effect["code"].as_str().unwrap())
        .collect()
}

fn assert_basis(result: &Value, run: &str) {
    assert_eq!(result["run_id"], run, "{result}");
    assert!(
        result["basis"]
            .as_str()
            .is_some_and(|basis| !basis.is_empty()),
        "{result}"
    );
}

fn recorded_catalog() -> TestCatalog {
    let reasoning: Value = serde_json::from_str(include_str!(
        "../../../../broca-catalog/tests/fixtures/fusiform_reasoning_options.json"
    ))
    .unwrap();
    let served: Value = serde_json::from_str(include_str!(
        "../../../../broca-catalog/tests/fixtures/served-payloads.json"
    ))
    .unwrap();
    let mut models = reasoning["models"].as_object().unwrap().clone();
    for (sample, model) in [
        (
            "catalog.get — cache lifetimes anthropic/claude-opus-5-5",
            "anthropic/claude-opus-5-5",
        ),
        (
            "catalog.get — cache lifetimes openai/gpt-6.1-sol",
            "openai/gpt-6.1-sol",
        ),
        (
            "catalog.get — Gemini 4 Hydrogen full row",
            "google/gemini-4-hydrogen",
        ),
        (
            "apikey deepseek — cache-write fill",
            "deepseek/deepseek-flash",
        ),
    ] {
        let row = &served[sample]["response"]["models"][model];
        assert_eq!(row["existence"], "present", "{sample}: {model}");
        models.insert(model.into(), row.clone());
    }
    // The recorded DeepSeek sample contains just one model. Keep its actual facts and use a
    // test-only second row so this route can exercise changing model identity as well.
    let mut second = models["deepseek/deepseek-flash"].clone();
    second.as_object_mut().unwrap().remove("model.canonical_id");
    models.insert("deepseek/test-other".into(), second);
    let cache = Arc::new(CatalogCache::empty());
    cache
        .install_for_test(
            serde_json::from_value(json!({"source":"test", "resolved_at_ms":1,
                "catalog_version":1, "models":models}))
            .unwrap(),
            CatalogSource::Fusiform,
        )
        .unwrap();
    install_catalog(cache)
}

fn local_backend(root: &std::path::Path) -> LocalBackend {
    LocalBackend::for_state_root(StorageClass::Ordinary.store_root(root), root)
}

fn key(root: &std::path::Path, chat: &str) -> BindIdentity {
    BindIdentity::new(root.join("project"), "cost-preview", chat)
}

async fn preview_registry(
    root: &std::path::Path,
    executor: Arc<dyn RunExecutor>,
) -> LineageRegistry {
    use broca_module::store_open::{StoreRuntime, StoreSlot};
    let runtime = StoreRuntime::open(
        root,
        DeploymentKey::new(1, &[7; 32]),
        executor.clone(),
        Duration::from_secs(60),
    )
    .await
    .unwrap();
    LineageRegistry::new(Arc::new(DefaultOpener::new(
        Arc::new(broca_core::FileLeaseStore::new(root.join("leases"))),
        executor,
        Arc::new(StoreSlot::loaded(Arc::new(runtime))),
    )))
}

async fn stored_costs(registry: &LineageRegistry, key: &BindIdentity, model: Value) -> Value {
    let model: PlanModel = serde_json::from_value(model).unwrap();
    let result = registry.model_change_costs(key, None, model).await.unwrap();
    serde_json::to_value(result).unwrap()
}

// Reuse the store's run/step fixture. Only the frozen selection and the last request's
// content-free facts differ by case; no provider transport or request payload is needed.
async fn seed_run(
    root: &std::path::Path,
    key: &BindIdentity,
    cipher: Cipher,
    current: &Value,
    signed: bool,
) -> Session<LocalBackend> {
    let mut session = Session::create(
        local_backend(root),
        SessionAddr(broca_core::session_addr(key)),
        broca_module::store_open::triple(key),
        &DeploymentKey::new(1, &[7; 32]).creating(cipher),
        false,
    )
    .await
    .unwrap();
    let mut runs = Runs::new(&Shape::production(2), 0);
    let batches = runs
        .start("running")
        .into_iter()
        .chain(runs.tool_step("running", 1, 1));
    for mut batch in batches {
        for item in &mut batch {
            match item {
                record::Record::RunStart(start) => {
                    start.model = broca_protocol::ModelHandle::new(
                        current["provider"].as_str().unwrap(),
                        current["model"].as_str().unwrap(),
                    );
                    start.model_follow = Some(Box::new(record::ModelFollow { tier: None }));
                    start.run_choices = Some(json!({"config":{"variant":current["variant"]}}));
                    start.service_tier = current["service_tier"].as_str().map(str::to_owned);
                }
                record::Record::Attempt(attempt) => {
                    attempt.telemetry = Some(
                        json!({"request_facts": {
                            "signed_reasoning": signed, "turn_reasoning": false,
                            "pictures": 0, "documents": 0
                        }})
                        .into(),
                    );
                }
                _ => {}
            }
        }
        session.append(&batch, true).await.unwrap();
    }
    assert_eq!(session.operations.last_send_run.as_deref(), Some("running"));
    session
}

#[tokio::test]
async fn costs_compare_model_effort_and_applied_level_by_wire_family() {
    if !costs_child("costs_compare_model_effort_and_applied_level_by_wire_family") {
        return;
    }
    let _catalog = recorded_catalog();
    let root = fresh_vault_root("model-costs-wire-families");
    let vault = CapturingVaultDaemon::start(&root).await;
    let listing = Arc::new(broca_module_serve::account_routing::ListingCache::default());
    let live = Arc::new(
        executor_with_vault_addressing(
            &root,
            &vault,
            Duration::from_secs(2),
            Arc::clone(&listing),
            supervised_broca_identity(),
        )
        .await
        .with_routing(Arc::new(RoutingClient::new(
            Arc::new(OpenAiPlatformRouting::default()),
            Default::default(),
        ))),
    );
    let registry = preview_registry(&root, live.clone()).await;
    let row = |method: &str, provider: &str| {
        json!({
            "id":format!("{method}:{provider}"), "type":method, "state":"active",
            "categories":["llm-provider"], "auth_method":method, "provider_ids":[provider],
            "serves":[provider], "operations":["read"], "record_version":1,
            "account_id":"fixture"
        })
    };
    // Both Claude rows use the same catalog model but distinct credential methods. DeepSeek
    // only applies Standard; an explicit Standard must not look like a change from the default.
    for (chat, credential, provider, wire, model, other, tier, keeps_cache, signed) in [
        (
            "claude-login",
            row("oauth", "anthropic"),
            "anthropic",
            "anthropic.messages",
            "claude-opus-5-5",
            "claude-opus-4-6",
            Some("fast"),
            true,
            true,
        ),
        (
            "claude-key",
            row("apikey", "anthropic"),
            "anthropic",
            "anthropic.messages",
            "claude-opus-5-5",
            "claude-opus-4-6",
            Some("fast"),
            true,
            false,
        ),
        (
            "chatgpt",
            chatgpt_row(),
            "openai",
            "openai.chatgpt_responses",
            "gpt-6.1-sol",
            "gpt-5.6-luna",
            Some("fast"),
            true,
            true,
        ),
        (
            "openai-key",
            openai_alias_row(OPENAI_ALIAS, &["openai"]),
            OPENAI_ALIAS,
            "openai.responses",
            "gpt-6.1-sol",
            "gpt-5.6-luna",
            Some("fast"),
            true,
            true,
        ),
        (
            "gemini",
            row("apikey", "google"),
            "google",
            "google.generate_content",
            "gemini-4-hydrogen",
            "gemini-3.5-flash",
            Some("priority"),
            false,
            true,
        ),
        (
            "deepseek",
            row("apikey", "deepseek"),
            "deepseek",
            "openai.chat_completions",
            "deepseek-flash",
            "test-other",
            None,
            false,
            false,
        ),
    ] {
        list_rows(&listing, vec![credential], chat);
        let current = select(provider, model, Some("low"), None);
        let selection = serde_json::from_value(current.clone()).unwrap();
        assert_eq!(
            live.model_selection_wire(&selection).as_deref(),
            Some(wire),
            "{chat}"
        );
        let key = key(&root, chat);
        seed_run(&root, &key, Cipher::None, &current, signed)
            .await
            .close()
            .await
            .unwrap();
        for (label, target, loses_cache, loses_reasoning) in [
            (
                "model",
                select(provider, other, Some("low"), None),
                true,
                signed,
            ),
            (
                "effort",
                select(provider, model, Some("high"), None),
                !keeps_cache,
                false,
            ),
            (
                "level",
                select(provider, model, Some("low"), tier.or(Some("standard"))),
                tier.is_some(),
                false,
            ),
        ] {
            let result = stored_costs(&registry, &key, target).await;
            assert_basis(&result, "running");
            assert_eq!(result["current"], current, "{chat}/{label}: {result}");
            assert_eq!(
                result["ask"],
                loses_cache || loses_reasoning,
                "{chat}/{label}: {result}"
            );
            for timing in ["next_step", "next_run"] {
                let effects = codes(&result, timing);
                assert_eq!(
                    effects.contains(&"cache_lost"),
                    loses_cache,
                    "{chat}/{label}/{timing}: {result}"
                );
                assert_eq!(
                    effects.contains(&"reasoning_lost"),
                    loses_reasoning,
                    "{chat}/{label}/{timing}: {result}"
                );
                assert!(
                    !effects.contains(&"unavailable"),
                    "{chat}/{label}/{timing}: {result}"
                );
                assert!(
                    !effects.contains(&"effort_replaced"),
                    "{chat}/{label}/{timing}: {result}"
                );
                if loses_cache {
                    let cache = result[timing]
                        .as_array()
                        .unwrap()
                        .iter()
                        .find(|effect| effect["code"] == "cache_lost")
                        .unwrap();
                    assert_eq!(
                        cache["values"]["tokens_at_most"], 41_200,
                        "{chat}/{label}: {result}"
                    );
                }
            }
        }
    }
    assert!(registry.stop_and_seal().await);
    drop(registry);
    drop(live);
    vault.assert_healthy();
    drop(vault);
    broca_test_support::remove_rig_dir(&root);
}

#[tokio::test]
async fn costs_and_basis_survive_reopening_the_running_turn_in_both_ciphers() {
    if !costs_child("costs_and_basis_survive_reopening_the_running_turn_in_both_ciphers") {
        return;
    }
    let _catalog = recorded_catalog();
    for (cipher, chat) in [
        (Cipher::None, "plain"),
        (Cipher::XChaCha20Poly1305, "encrypted"),
    ] {
        let root = fresh_vault_root(chat);
        let (mut live, subc) = stand_in_executor(&root).await;
        live.provider_base_url = Some("http://unused.test/v1".into());
        let live: Arc<dyn RunExecutor> = Arc::new(live);
        let key = key(&root, chat);
        let current = select("anthropic", "claude-opus-5-5", Some("low"), None);
        let target = select("anthropic", "claude-opus-4-6", Some("low"), None);
        let mut writer = seed_run(&root, &key, cipher, &current, true).await;
        let registry = preview_registry(&root, live.clone()).await;
        let before = stored_costs(&registry, &key, target.clone()).await;
        assert_basis(&before, "running");
        assert!(
            codes(&before, "next_step").contains(&"reasoning_lost"),
            "{before}"
        );
        assert!(
            codes(&before, "next_step").contains(&"cache_lost"),
            "{before}"
        );
        drop(registry);

        writer.seal(None, 1_700_000_100_000).await.unwrap();
        writer.close().await.unwrap();
        let registry = preview_registry(&root, live.clone()).await;
        assert!(registry.slot_state(&key).is_none());
        let after = stored_costs(&registry, &key, target).await;
        assert_eq!(before, after, "{chat}");
        assert!(registry.stop_and_seal().await);
        drop(registry);
        drop(live);
        subc.abort();
        let _ = subc.await;
        broca_test_support::remove_rig_dir(&root);
    }
}
