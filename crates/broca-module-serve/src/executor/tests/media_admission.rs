use super::*;
use broca_protocol::request::SubmissionRequest;
use broca_protocol::{ContentBlock, MediaKind, MediaRef, Message, Role};
use broca_provider::media_profile::MediaProfileId;
use serde_json::json;

const ASTRA: &str = "gpt-6.3-astra";
const ANTHROPIC_ALIAS: &str = "anthropic-platform";
const CLAUDE: &str = "claude-media-fixture";

fn media_catalog() -> TestCatalog {
    let model = |npm, api, modalities| {
        json!({
            "existence": "present", "limit.context": 200000, "limit.output": 64000,
            "wire.npm": {"value": npm, "from": "model"},
            "wire.api": {"value": api, "from": "model"},
            "capability.input_modalities": modalities,
        })
    };
    let openai_api = "https://api.openai.com/v1";
    let catalog = json!({
        "source": "test", "resolved_at_ms": 0, "catalog_version": 1,
        "models": {
            (format!("openai/{ASTRA}")): model("@ai-sdk/openai", openai_api, &["text", "image"][..]),
            "openai/chat-media-fixture": model("@ai-sdk/openai-compatible", openai_api, &["text", "image"]),
            "openai/text-only-fixture": model("@ai-sdk/openai", openai_api, &["text"]),
            (format!("anthropic/{CLAUDE}")): model("@ai-sdk/anthropic", "https://api.anthropic.com/v1", &["text", "image"]),
        },
    });
    let cache = Arc::new(broca_catalog::CatalogCache::empty());
    cache
        .install_for_test(
            serde_json::from_value(catalog).unwrap(),
            broca_catalog::CatalogSource::Fusiform,
        )
        .unwrap();
    install_catalog(cache)
}

fn jpeg_submission(provider: &str, model: &str, count: usize) -> SubmissionRequest {
    let mut request: SubmissionRequest = serde_json::from_value(json!({
        "model": broca_protocol::ModelHandle::new(provider, model), "input": [],
    }))
    .unwrap();
    let jpeg = ContentBlock::Media(MediaRef {
        kind: MediaKind::Image,
        mime: "image/jpeg".into(),
        byte_size: 2048,
        sha256: "a".repeat(64),
        width: Some(64),
        height: Some(64),
    });
    request.input = vec![Message::new(Role::User, vec![jpeg; count])];
    request
}

#[tokio::test]
async fn fresh_paid_routes_accept_jpeg_using_the_catalog_they_serve() {
    if !run_catalog_drift_child(
        "media_admission::fresh_paid_routes_accept_jpeg_using_the_catalog_they_serve",
    ) {
        return;
    }
    let _catalog = media_catalog();
    let root = fresh_vault_root("media-paid-aliases");
    let daemon = CapturingVaultDaemon::start(&root).await;
    let listing = Arc::new(broca_module_serve::account_routing::ListingCache::default());
    list_rows(
        &listing,
        vec![
            // The catalog's own OpenAI sign-in would pick a different wire family.
            chatgpt_row(),
            openai_alias_row(OPENAI_ALIAS, &["openai"]),
            json!({
                "id": "apikey:anthropic:fixture", "type": "apikey", "categories": ["llm-provider"],
                "state": "active", "record_version": 1, "operations": ["read"],
                "auth_method": "apikey", "provider_ids": [ANTHROPIC_ALIAS], "serves": ["anthropic"],
            }),
        ],
        "media-fixture",
    );
    let live =
        executor_with_vault_addressing(&root, &daemon, Duration::from_secs(2), listing, None).await;
    for (provider, model, count, profile_id) in [
        (OPENAI_ALIAS, ASTRA, 9, MediaProfileId::OpenaiResponses),
        (
            OPENAI_ALIAS,
            "chat-media-fixture",
            1,
            MediaProfileId::OpenaiChat,
        ),
        (ANTHROPIC_ALIAS, CLAUDE, 1, MediaProfileId::Anthropic),
    ] {
        let label = format!("{provider}/{model}");
        let request = jpeg_submission(provider, model, count);
        let profile = live.media_profile(&request).await.unwrap();
        broca_module::person_media::check(profile.as_deref(), &label, &request.input).unwrap();
        assert_eq!(profile.unwrap().profile, profile_id, "{label}");
    }
    let request = jpeg_submission(OPENAI_ALIAS, "text-only-fixture", 1);
    let profile = live.media_profile(&request).await.unwrap().unwrap();
    let error = broca_module::person_media::check(
        Some(&profile),
        "openai-platform/text-only-fixture",
        &request.input,
    )
    .unwrap_err();
    assert!(matches!(error, RunError::MediaUnsupported(message)
        if message == "media_unsupported: image for model openai-platform/text-only-fixture: modality"));
    assert!(daemon.requests().is_empty());
    drop((live, daemon));
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn fresh_media_on_a_direct_provider_does_not_refresh_the_vault_listing() {
    if !run_catalog_drift_child(
        "media_admission::fresh_media_on_a_direct_provider_does_not_refresh_the_vault_listing",
    ) {
        return;
    }
    let _catalog = media_catalog();
    let root = fresh_vault_root("media-direct");
    let daemon = CapturingVaultDaemon::start(&root).await;
    let listing = Arc::new(broca_module_serve::account_routing::ListingCache::default());
    let live = executor_with_vault_addressing(
        &root,
        &daemon,
        Duration::from_secs(2),
        listing.clone(),
        None,
    )
    .await;
    let request = jpeg_submission("openai", ASTRA, 1);
    let profile = live.media_profile(&request).await.unwrap().unwrap();
    assert_eq!(profile.profile, MediaProfileId::OpenaiResponses);
    assert!(listing.get().is_none());
    assert!(
        listing.begin_refresh(),
        "the direct model started a listing refresh"
    );
    listing.end_refresh();
    assert!(daemon.requests().is_empty());
    drop((live, daemon));
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn fresh_media_refuses_unresolved_or_ambiguous_paid_routes() {
    if !run_catalog_drift_child(
        "media_admission::fresh_media_refuses_unresolved_or_ambiguous_paid_routes",
    ) {
        return;
    }
    let _catalog = media_catalog();
    let root = fresh_vault_root("media-unresolved");
    let daemon = CapturingVaultDaemon::start(&root).await;
    let listing = Arc::new(broca_module_serve::account_routing::ListingCache::default());
    let live = executor_with_vault_addressing(
        &root,
        &daemon,
        Duration::from_secs(2),
        listing.clone(),
        None,
    )
    .await;
    let request = jpeg_submission(OPENAI_ALIAS, ASTRA, 1);
    list_rows(
        &listing,
        vec![openai_alias_row("other-provider", &["openai"])],
        "fixture",
    );
    assert!(matches!(live.media_profile(&request).await,
        Err(RunError::ProviderNotSignedIn(refusal))
        if refusal.provider == OPENAI_ALIAS && refusal.model.as_deref() == Some(ASTRA)));
    for (rows, reason) in [
        (
            vec![openai_alias_row(OPENAI_ALIAS, &[])],
            "its credentials name no catalog provider",
        ),
        (
            vec![openai_alias_row(OPENAI_ALIAS, &["openai", "anthropic"])],
            "its credentials serve several catalog providers",
        ),
    ] {
        list_rows(&listing, rows, "media-fixture");
        let error = live.media_profile(&request).await.unwrap_err();
        assert!(
            matches!(error, RunError::Config(message) if message.contains(OPENAI_ALIAS) && message.contains(reason))
        );
    }
    assert!(daemon.requests().is_empty());
    drop((live, daemon));
    std::fs::remove_dir_all(root).unwrap();
}
