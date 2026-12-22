//! Catalog media limits are admission inputs, never resume-time render inputs.

mod gated {
    use std::{collections::BTreeMap, sync::Arc};

    use broca_catalog::live::{
        resolve_catalog_episode_with_client, AuthMethod, AuthMode, EpisodeRenderConfig,
        FrozenRenderConfig, ResolveOptions,
    };
    use broca_catalog::{CatalogCache, CatalogSource, FusiformCatalogResponse};
    use broca_protocol::{CallOptions, ContentBlock, Message, Role};
    use serde_json::json;

    fn catalog(version: i64, count: u32, media_facts: bool) -> FusiformCatalogResponse {
        let mut response = FusiformCatalogResponse {
            trust_id: None,
            source: "models.dev".into(),
            resolved_at_ms: version,
            catalog_version: version,
            models: BTreeMap::from([(
                "google/gemini-4-argon".into(),
                BTreeMap::from([
                    ("existence".into(), json!("present")),
                    (
                        "wire.npm".into(),
                        json!({"value":"@ai-sdk/google", "from":"provider"}),
                    ),
                    (
                        "wire.api".into(),
                        json!({"value":"https://generativelanguage.googleapis.com/v1beta", "from":"provider"}),
                    ),
                    ("limit.context".into(), json!(1_000_000)),
                    ("limit.output".into(), json!(64_000)),
                    ("limit.images_per_request".into(), json!(count)),
                    (
                        "limit.images_per_request.counted_kinds".into(),
                        json!(["image", "document"]),
                    ),
                    ("limit.request_bytes".into(), json!(20_000_000 + version)),
                    (
                        "limit.image_long_edge_px.above_images.20".into(),
                        json!(3000),
                    ),
                    (
                        "capability.input_modalities".into(),
                        json!(["text", "image"]),
                    ),
                    ("capability.attachment".into(), json!(true)),
                    ("capability.reasoning".into(), json!(false)),
                    ("capability.tool_call".into(), json!(true)),
                ]),
            )]),
            withheld: Vec::new(),
            uncertain: Vec::new(),
            wire_corrections: Vec::new(),
        };
        if !media_facts {
            let facts = response.models.get_mut("google/gemini-4-argon").unwrap();
            for key in [
                "limit.images_per_request.counted_kinds",
                "limit.request_bytes",
                "limit.image_long_edge_px.above_images.20",
            ] {
                facts.remove(key);
            }
        }
        response
    }

    #[test]
    fn resumed_episode_keeps_its_frozen_image_count_after_the_catalog_changes() {
        // This executable owns its global catalog, so parallel fixtures cannot replace it.
        let cache = Arc::new(CatalogCache::empty());
        cache
            .install_for_test(catalog(1, 3_600, false), CatalogSource::Fusiform)
            .unwrap();
        broca_catalog::install_global_catalog_cache(cache.clone());
        let resolve = |recorded: Option<&FrozenRenderConfig>, compaction_media_limits| {
            resolve_catalog_episode_with_client(
                "google/gemini-4-argon",
                None,
                &AuthMode::Secret("test-key".into()),
                &ResolveOptions {
                    auth_method: Some(AuthMethod::ApiKey),
                    media: true,
                    compaction_media_limits,
                    ..Default::default()
                },
                broca_provider::build_provider_http_client(),
                EpisodeRenderConfig {
                    recorded_config: recorded,
                    ..Default::default()
                },
            )
            .expect("the episode resolves")
        };
        let ordinary = resolve(None, false).provider.render_config_blob();
        assert_eq!(ordinary["media"]["request_cap_bytes"], 20_000_000);
        cache
            .install_for_test(catalog(2, 3_600, true), CatalogSource::Fusiform)
            .unwrap();
        let ordinary = resolve(None, false);
        let ordinary_config = ordinary.provider.render_config_blob();
        assert_eq!(ordinary_config["media"]["request_cap_bytes"], 20_000_002);
        assert!(ordinary_config["media"].get("compaction_limits").is_none());
        let ordinary_frozen = serde_json::from_value(ordinary_config.clone()).unwrap();
        let admitted = resolve(None, true);
        let recorded = admitted.provider.render_config_blob();
        assert_eq!(recorded["media"]["image"]["max_count"], 3_600);
        assert_eq!(
            recorded["media"]["compaction_limits"],
            json!({
                "count": {"max":3600,"kinds":["document","image"]},
                "long_edge_above": [{"above":20,"px":3000}],
            "request_bytes":20_000_002,
            }),
            "a conditional is independent of an unconditional per-item bound"
        );
        let frozen: FrozenRenderConfig = serde_json::from_value(recorded.clone()).unwrap();
        let call = CallOptions::new(vec![Message::new(
            Role::User,
            vec![ContentBlock::Text {
                text: "hello".into(),
            }],
        )]);
        let expected_bytes = admitted.provider.render_request(&call);

        cache
            .install_for_test(catalog(3, 50, true), CatalogSource::Fusiform)
            .unwrap();
        assert_eq!(
            resolve(None, true).provider.render_config_blob()["media"]["image"]["max_count"],
            50,
            "fresh admissions must observe the changed catalog"
        );
        assert_eq!(
            resolve(None, false).provider.render_config_blob()["media"]["request_cap_bytes"],
            20_000_003
        );
        let ordinary_resumed = resolve(Some(&ordinary_frozen), false);
        assert_eq!(
            ordinary_resumed.provider.render_config_blob(),
            ordinary_config
        );
        assert_eq!(
            ordinary_resumed.provider.render_request(&call),
            ordinary.provider.render_request(&call)
        );
        let resumed = resolve(Some(&frozen), false);
        assert_eq!(resumed.provider.render_config_blob(), recorded);
        assert_eq!(resumed.provider.render_request(&call), expected_bytes);

        let mut table_only = catalog(4, 1, false);
        table_only
            .models
            .get_mut("google/gemini-4-argon")
            .unwrap()
            .remove("limit.images_per_request");
        cache
            .install_for_test(table_only, CatalogSource::Fusiform)
            .unwrap();
        let negotiated = resolve(None, true).provider.render_config_blob();
        assert_eq!(negotiated["media"]["compaction_limits"], json!({}));
        let limits = broca_protocol::media_limits::from_frozen_config(&negotiated).unwrap();
        assert_eq!(
            limits.count.unwrap().max,
            3_000,
            "the empty marker still uses frozen table policy"
        );
        assert_eq!(limits.request_bytes, Some(20_000_000));

        let legacy = resolve(None, false);
        assert!(legacy.provider.render_config_blob()["media"]
            .get("compaction_limits")
            .is_none());
        let renderer_version = legacy.provider.renderer_version();
        let drift = broca_core::provider_errors::render_identity_error(
            &legacy.provider,
            renderer_version,
            &negotiated,
        )
        .unwrap();
        assert_eq!(
            drift.provider_code.as_deref(),
            Some("frozen_render_config_drift")
        );
    }
}
