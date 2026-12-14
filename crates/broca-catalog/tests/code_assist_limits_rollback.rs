//! This reader is also compiled against the rollback release. It knows only the pre-existing
//! frozen provider config, not how the newer admission chose its cap.

use broca_catalog::live::{
    AuthMethod, AuthMode, EpisodeRenderConfig, FrozenRenderConfig, ResolveOptions, WireFamilyId,
};
use broca_protocol::{content::ContentBlock, request::CallOptions, Message, Role, StepContext};
use broca_provider::{families::GoogleCodeAssist, wire::WireFamily};

#[test]
fn a_recorded_antigravity_tier_replays_the_admitted_cap() {
    let Some(path) = std::env::var_os("BROCA_TEST_CODE_ASSIST_FROZEN_BUNDLE") else {
        return;
    };
    let (frozen, original): (FrozenRenderConfig, Vec<u8>) =
        serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let options = ResolveOptions {
        auth_method: Some(AuthMethod::Antigravity),
        family_override: Some(WireFamilyId::GoogleCodeAssist),
        project_id: Some("test-project"),
        ..Default::default()
    };
    let resolved = broca_catalog::live::resolve_catalog_episode_with_client(
        "google/antigravity-gemini-3.8-flash",
        None,
        &AuthMode::Secret("test-key".into()),
        &options,
        broca_provider::build_provider_http_client(),
        EpisodeRenderConfig {
            recorded_config: Some(&frozen),
            ..Default::default()
        },
    )
    .unwrap();
    let resumed: FrozenRenderConfig =
        serde_json::from_value(resolved.provider.render_config_blob()).unwrap();
    assert_eq!(resumed.max_output_tokens, 65_536);
    let mut opts = CallOptions::new(vec![Message::new(
        Role::User,
        vec![ContentBlock::Text {
            text: "Say hi.".into(),
        }],
    )]);
    opts.step_context = Some(StepContext {
        session_address: None,
        credential_id: None,
        account_ref: None,
        run_id: "run-variant-resume".into(),
        step_index: 1,
        max_output_tokens: None,
    });
    assert_eq!(
        serde_json::to_vec(&GoogleCodeAssist.shape(&resumed, &opts)).unwrap(),
        original
    );
}
