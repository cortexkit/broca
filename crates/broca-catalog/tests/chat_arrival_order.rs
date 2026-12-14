use broca_catalog::live::{
    resolve_catalog_episode_at_base_url, AuthMode, EpisodeRenderConfig, ResolveOptions,
};
use broca_provider::{
    build_provider_http_client, families::openai_chat_frozen_config, wire::FrozenRenderConfig,
};

#[test]
fn chat_admission_opts_in_and_a_resume_keeps_the_frozen_choice() {
    let resolve = |recorded_config| {
        resolve_catalog_episode_at_base_url(
            "test-model",
            "http://127.0.0.1:1/v1",
            None,
            &AuthMode::None,
            &ResolveOptions::default(),
            build_provider_http_client(),
            EpisodeRenderConfig {
                recorded_config,
                ..Default::default()
            },
        )
        .unwrap()
        .provider
    };
    let admitted = resolve(None);
    let frozen = admitted.render_config_blob();
    assert_eq!(frozen["arrival_order"], true);
    assert!(admitted.announces_block_order());

    let recorded: FrozenRenderConfig = serde_json::from_value(frozen).unwrap();
    let resumed = resolve(Some(&recorded));
    assert_eq!(resumed.render_config_blob(), admitted.render_config_blob());
    assert!(resumed.announces_block_order());

    let mut legacy = openai_chat_frozen_config("test-model");
    legacy.base_url = Some("http://127.0.0.1:1/v1".into());
    let legacy_resumed = resolve(Some(&legacy));
    assert!(legacy_resumed
        .render_config_blob()
        .get("arrival_order")
        .is_none());
    assert!(!legacy_resumed.announces_block_order());
}
