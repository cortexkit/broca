//! What a move and a plan refresh learn about a model whose provider the catalog doesn't carry.

use super::*;
use broca_core::compaction_v2::host;
use broca_module::executor::ModelFactsError;
use broca_module::move_in::SignatureForm;
use broca_module_serve::account_routing::ListingCache;
use broca_module_serve::auth_routing::frozen_selection_credential;
use broca_protocol::ModelHandle;
use broca_subc::vault::ScopedList;
use cortexkit_role_llm_runner::head_selection::PlanModel;
use serde_json::{json, Value};

const MODEL: &str = "claude-haiku-4-5";
const GATEWAY: &str = "anthropic-gw-example";
const PLATFORM: &str = "anthropic-platform";

/// A key of `provider` that serves Anthropic's models and signs in with `method`.
fn key(provider: &str, method: &str) -> Value {
    json!({
        "id": format!("apikey:{provider}"), "type": "apikey", "categories": ["llm"],
        "serves": ["anthropic"], "state": "active", "record_version": 1,
        "operations": ["read", "list"], "auth_method": method, "provider_ids": [provider],
    })
}

fn listing(rows: Vec<Value>) -> ScopedList {
    serde_json::from_value(json!({
        "credentials": rows, "grants": 1, "grant_tuples": [], "view": "fixture",
    }))
    .unwrap()
}

fn move_to(provider: &str) -> broca_wire::head_import::SealMoveList {
    serde_json::from_value(json!({
        "reader": "synthetic-compactor", "preset": "head",
        "model": {"provider": provider, "model": MODEL},
    }))
    .unwrap()
}

/// The executor with a vault whose listing holds `rows`, and a stand-in for the model's host.
struct Rig {
    root: std::path::PathBuf,
    vault: CapturingVaultDaemon,
    server: ResumeHttpFixture,
    executor: LiveLoopExecutor,
}

impl Rig {
    async fn start(label: &str, rows: Vec<Value>) -> Self {
        let cache = Arc::new(ListingCache::default());
        cache.store(listing(rows));
        Self::with_listing(label, cache).await
    }

    async fn with_listing(label: &str, cache: Arc<ListingCache>) -> Self {
        let root = fresh_vault_root(label);
        let server = resume_http_fixture().await;
        let vault = CapturingVaultDaemon::start(&root).await;
        let host = server.url.trim_end_matches("/v1").to_owned();
        vault.record.lock().unwrap().credential_replies.insert(
            format!("apikey:{GATEWAY}"),
            [json!({"result": {
                "payload": "gateway-key".as_bytes(), "expires_at_ms": null, "record_version": 1,
                "credential_id": format!("apikey:{GATEWAY}"), "hosts": ["127.0.0.1"],
                "base_url": host, "auth": {"header": "authorization", "scheme": "bearer"},
                "headers": {}, "invalid_key": null,
            }})]
            .into(),
        );
        let executor = executor_with_vault_addressing(
            &root,
            &vault,
            Duration::from_secs(2),
            cache,
            supervised_broca_identity(),
        )
        .await
        .with_provider_overrides(
            broca_module_serve::provider_overrides::ProviderOverrides::parse(
                &json!({"providers": {"anthropic": {"base_url": server.url}}}).to_string(),
            )
            .unwrap(),
        );
        Self {
            root,
            vault,
            server,
            executor,
        }
    }

    /// Runs the first send of a session and returns what it froze.
    async fn first_send(&self, provider: &str) -> broca_records::record::RunConfig {
        let mut request = drift_request(&self.root);
        request.model = ModelHandle::new(provider, MODEL);
        request.input = vec![broca_protocol::Message::new(
            broca_protocol::Role::User,
            vec![broca_protocol::ContentBlock::Text {
                text: "hello".into(),
            }],
        )];
        let mut session = store_session().await;
        let parts = broca_session_loop::parts::SharedParts::new(Box::new(
            broca_session_loop::parts::MemoryParts::default(),
        ));
        let end = serve_store_run_with_control(
            &self.executor,
            &mut session,
            &parts,
            request,
            broca_module::executor::StoreRunMode::Fresh,
            Default::default(),
            None,
        )
        .await;
        let finished = end.result.unwrap_or_else(|error| panic!("{error:?}"));
        assert_eq!(finished.reason, RunFinishReason::Completed);
        let (writer, _link) = broca_session_loop::shared::ActorWriter::new(&session, None);
        let history = store_history(&writer, &parts).await.unwrap();
        history.prior_run.expect("the run started").config
    }

    fn stop(self) {
        self.vault.assert_healthy();
        let root = self.root;
        drop((self.executor, self.vault, self.server));
        std::fs::remove_dir_all(root).unwrap();
    }
}

/// The facts of a move onto `provider`'s model, its signature form and the limit that a plan
/// refresh is checked against are the ones that a first send with it freezes. Nothing is asked
/// of the vault or of the model's host for them.
async fn facts_are_the_first_sends(provider: &str, method: AuthMethod) {
    let rig = Rig::start(provider, vec![key(provider, method.as_token())]).await;
    let executor = &rig.executor;
    let setup = executor.move_setup(&move_to(provider)).await.unwrap();
    let form = executor
        .signature_form(&ModelHandle::new(provider, MODEL))
        .await
        .unwrap();
    let limit = executor
        .compaction_context_limit(&PlanModel::new(provider, MODEL))
        .await
        .unwrap();
    let first = executor.first_send_model(provider, MODEL).await.unwrap();
    assert!(rig.vault.requests().is_empty(), "no key is read");
    assert!(rig.server.requests.lock().unwrap().is_empty());

    let config = rig.first_send(provider).await;
    assert_eq!(config.model.provider_module_id, provider);
    assert_eq!(
        Some(first.provider.as_str()),
        config.served_provider.as_deref()
    );
    let selection = config.auth_selection.as_ref().unwrap();
    let (signed_in, _) = frozen_selection_credential(selection, provider).unwrap();
    assert_eq!((first.method, signed_in), (Some(method), method));
    let frozen = host::conditions_of(
        &host::Frozen {
            model: &config.model,
            variant: None,
            service_tier: None,
            frozen_render_config: &config.frozen_render_config,
            tools: &[],
            global_system: None,
            auth_selection: None,
            context_limit: config.context_limit,
            max_output_tokens: None,
        },
        &[],
        false,
        None,
        None,
        &|_| None,
        None,
    )
    .unwrap();
    assert!(setup.context_window > 0 && setup.output_reserve > 0);
    assert_eq!(setup.context_window, frozen.context_window);
    assert_eq!(setup.output_reserve, frozen.output_reserve);
    assert_eq!(
        serde_json::to_value(&setup.rules).unwrap(),
        serde_json::to_value(&frozen.rules).unwrap()
    );
    assert_eq!(limit, config.context_limit);
    assert_eq!(
        config.frozen_render_config["family_id"],
        "anthropic_messages"
    );
    assert_eq!(form, Some(SignatureForm::Anthropic));
    rig.stop();
}

#[tokio::test]
async fn a_move_onto_a_gateways_model_has_the_facts_its_first_send_freezes() {
    if !run_catalog_drift_child(
        "move_models::a_move_onto_a_gateways_model_has_the_facts_its_first_send_freezes",
    ) {
        return;
    }
    let _catalog = install_test_catalog();
    facts_are_the_first_sends(GATEWAY, AuthMethod::Gateway).await;
}

#[tokio::test]
async fn a_move_onto_a_paid_keys_borrowed_model_has_the_facts_its_first_send_freezes() {
    if !run_catalog_drift_child(
        "move_models::a_move_onto_a_paid_keys_borrowed_model_has_the_facts_its_first_send_freezes",
    ) {
        return;
    }
    let _catalog = install_test_catalog();
    facts_are_the_first_sends(PLATFORM, AuthMethod::ApiKey).await;
}

/// A provider that no key stands in for has no model here. The listing is loaded, so asking
/// again wouldn't help, and the refusal says so in the catalog's words.
#[tokio::test]
async fn a_move_onto_a_provider_without_a_key_is_refused_for_good() {
    if !run_catalog_drift_child(
        "move_models::a_move_onto_a_provider_without_a_key_is_refused_for_good",
    ) {
        return;
    }
    let _catalog = install_test_catalog();
    let mut serves_nothing = key("serves-nothing", "gateway");
    serves_nothing["serves"] = json!([]);
    let rig = Rig::start(
        "move-keyless",
        vec![key(GATEWAY, "gateway"), serves_nothing],
    )
    .await;
    for provider in ["nobody", "serves-nothing"] {
        let said = format!("catalog has no served model '{provider}/{MODEL}'");
        let model = ModelHandle::new(provider, MODEL);
        let setup = rig.executor.move_setup(&move_to(provider)).await;
        let form = rig.executor.signature_form(&model).await;
        for refused in [setup.err(), form.err()] {
            assert!(
                matches!(&refused, Some(ModelFactsError::NoSuchModel(text)) if text.starts_with(&said)),
                "{provider}: {refused:?}"
            );
        }
    }
    rig.stop();
}

/// Just after a start the vault hasn't listed its keys yet. The answer then says to ask again,
/// and the same process answers once they are listed.
#[tokio::test]
async fn a_move_waits_for_the_vaults_listing() {
    if !run_catalog_drift_child("move_models::a_move_waits_for_the_vaults_listing") {
        return;
    }
    let _catalog = install_test_catalog();
    let cache = Arc::new(ListingCache::default());
    let rig = Rig::with_listing("move-unlisted", cache.clone()).await;
    let release = Arc::new(tokio::sync::Notify::new());
    rig.vault.record.lock().unwrap().listing = Some(ListingReply::Listed {
        listing: Arc::new(listing(vec![key(GATEWAY, "gateway")])),
        release: Some(release.clone()),
    });
    let model = ModelHandle::new(GATEWAY, MODEL);
    let setup = rig.executor.move_setup(&move_to(GATEWAY)).await;
    let form = rig.executor.signature_form(&model).await;
    for later in [setup.err(), form.err()] {
        assert!(
            matches!(later, Some(ModelFactsError::NotYet(_))),
            "{later:?}"
        );
    }
    release.notify_one();
    broca_test_support::wait_until("the vault's listing", || async {
        cache.get().map(|_| ()).ok_or_else(|| "none yet".to_owned())
    })
    .await;
    assert!(rig.executor.move_setup(&move_to(GATEWAY)).await.is_ok());
    let form = rig.executor.signature_form(&model).await;
    assert_eq!(form, Ok(Some(SignatureForm::Anthropic)));
    rig.stop();
}
