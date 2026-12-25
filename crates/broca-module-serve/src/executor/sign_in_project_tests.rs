use super::super::sign_in_project::take_project;
use super::*;
use broca_provider::families::frozen_config_for_family;
use broca_provider::wire::FrozenRenderConfig;

const MODEL: &str = "google/antigravity-gemini-fixture";

/// What a run recorded when it started: `project` is the Google Cloud project its requests name.
fn recorded(family: WireFamilyId, project: Option<&str>) -> FrozenRenderConfig {
    let mut config = frozen_config_for_family(family, "gemini-fixture");
    config.project_id = project.map(str::to_owned);
    config
}

/// The answer for a sign-in that is there now and brings `project`.
fn signed_in(project: Option<&str>) -> AuthResolution {
    AuthResolution {
        mode: AuthMode::None,
        pause: None,
        selection: None,
        method: Some(AuthMethod::Antigravity),
        project_id: project.map(str::to_owned),
        account_id: None,
        record_version: Some(1),
        in_run_refresh: None,
        credential_hosts: Default::default(),
    }
}

/// The answer while the person still has to sign in.
fn signed_out(project: Option<&str>) -> AuthResolution {
    AuthResolution {
        pause: Some(
            serde_json::from_value(serde_json::json!({
                "class":"auth_required", "provider_code":"needs_reauth", "message":"sign in"
            }))
            .unwrap(),
        ),
        ..signed_in(project)
    }
}

#[test]
fn a_config_without_a_project_takes_the_sign_ins() {
    let mut config = recorded(WireFamilyId::GoogleCodeAssist, None);
    let mut expected = config.clone();
    expected.project_id = Some("new-project".into());
    take_project(&mut config, &signed_in(Some("new-project")), MODEL).unwrap();
    assert_eq!(config, expected, "only the project changes");
}

#[test]
fn a_config_with_a_project_keeps_it() {
    for later in [Some("new-project"), None] {
        let mut config = recorded(WireFamilyId::GoogleCodeAssist, Some("first-project"));
        let before = config.clone();
        take_project(&mut config, &signed_in(later), MODEL).unwrap();
        assert_eq!(config, before, "sign-in with project {later:?}");
    }
}

#[test]
fn a_sign_in_that_is_still_missing_changes_nothing() {
    for project in [Some("new-project"), None] {
        let mut config = recorded(WireFamilyId::GoogleCodeAssist, None);
        let before = config.clone();
        take_project(&mut config, &signed_out(project), MODEL).unwrap();
        assert_eq!(config, before, "paused with project {project:?}");
    }
}

#[test]
fn a_sign_in_without_a_project_is_refused_by_name() {
    let mut config = recorded(WireFamilyId::GoogleCodeAssist, None);
    let before = config.clone();
    let refused = take_project(&mut config, &signed_in(None), MODEL).unwrap_err();
    let RunError::Config(message) = refused else {
        panic!("expected a refusal of the sign-in, got {refused:?}");
    };
    assert!(
        message.contains(MODEL) && message.contains("without a Google Cloud project"),
        "{message}"
    );
    assert_eq!(config, before);
}

#[test]
fn requests_that_name_no_project_are_left_alone() {
    for family in [WireFamilyId::Gemini, WireFamilyId::OpenAiResponsesChatgpt] {
        for project in [Some("new-project"), None] {
            let mut config = recorded(family, None);
            let before = config.clone();
            take_project(&mut config, &signed_in(project), MODEL).unwrap();
            assert_eq!(config, before, "{family:?} with project {project:?}");
        }
    }
}
