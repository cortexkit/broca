use std::path::Path;

use broca_module_serve::settings::{review, Settings};
use cortexkit_doctor::module::CheckError;
use cortexkit_doctor::{Finding, Severity};

use super::{code, finding};

const INVALID: &str = "Model Runner's settings break a rule this version checks at start-up, so it won't start. Open Settings in Alfonso Desktop, choose Model Runner, and correct the value shown.";

pub(super) fn checks(path: &Path) -> Result<Vec<Finding>, CheckError> {
    match std::fs::symlink_metadata(path) {
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(_) => return Err(CheckError),
    }
    // The service already reports bytes it cannot decode and documents its declared schema
    // refuses. Reporting those again here would give one settings problem two different owners.
    let Ok(settings) = Settings::read(path) else {
        return Ok(Vec::new());
    };
    if !settings.accepted_by_declared_schema() {
        return Ok(Vec::new());
    }
    let Some(key) = review::derived_config_refusal(&settings) else {
        return Ok(Vec::new());
    };
    let evidence = code("setting", &key).into_iter().collect();
    Ok(vec![finding(
        "settings.invalid",
        Severity::Error,
        INVALID,
        evidence,
    )])
}

#[cfg(test)]
mod tests {
    use crate::doctor::tests::Fixture;
    use crate::doctor::{has, Mode};

    #[test]
    fn derived_config_failure_is_reported_without_its_value() {
        let fixture = Fixture::new("settings-derived");
        std::fs::create_dir_all(fixture.settings().parent().unwrap()).unwrap();
        let secret = "sk-not-a-real-credential-but-never-evidence";
        std::fs::write(
            fixture.settings(),
            format!(r#"{{"providers":{{"typesafe":{{"base_url":"ftp://{secret}"}}}}}}"#),
        )
        .unwrap();
        let findings = fixture.check(Mode::Quick);
        let finding = findings
            .iter()
            .find(|finding| finding.id().as_str() == "settings.invalid")
            .expect("the schema accepts a string while the HTTP(S) reader rejects its scheme");
        assert!(finding.evidence().iter().any(|item| {
            item.name() == "setting"
                && item.value() == &cortexkit_doctor::EvidenceValue::Code("providers".into())
        }));
        let json =
            serde_json::to_string(&cortexkit_doctor::CheckOutput::new(findings).unwrap()).unwrap();
        assert!(!json.contains(secret), "{json}");
    }

    #[test]
    fn managed_settings_are_read_not_the_pre_move_module_directory_file() {
        let fixture = Fixture::new("settings-managed-path");
        let broken = r#"{"providers":{"typesafe":{"base_url":"ftp://invalid"}}}"#;
        std::fs::create_dir_all(fixture.settings().parent().unwrap()).unwrap();
        std::fs::write(fixture.settings(), broken).unwrap();
        assert!(has(&fixture.check(Mode::Quick), "settings.invalid"));

        std::fs::remove_file(fixture.settings()).unwrap();
        let old = fixture.config().join("cortexkit/broca/broca.jsonc");
        std::fs::create_dir_all(old.parent().unwrap()).unwrap();
        std::fs::write(old, broken).unwrap();
        assert!(!has(&fixture.check(Mode::Quick), "settings.invalid"));
    }

    #[test]
    fn decode_and_schema_problems_belong_to_the_service_not_this_finding() {
        let fixture = Fixture::new("settings-schema");
        std::fs::create_dir_all(fixture.settings().parent().unwrap()).unwrap();
        for text in [
            "not json",
            r#"{"session_storage":7}"#,
            r#"{"chatgpt_force_https":"yes"}"#,
        ] {
            std::fs::write(fixture.settings(), text).unwrap();
            assert!(
                !has(&fixture.check(Mode::Quick), "settings.invalid"),
                "{text}"
            );
        }
    }

    #[test]
    fn valid_or_absent_settings_do_not_report_invalid() {
        let fixture = Fixture::new("settings-valid");
        assert!(!has(&fixture.check(Mode::Quick), "settings.invalid"));
        std::fs::create_dir_all(fixture.settings().parent().unwrap()).unwrap();
        std::fs::write(fixture.settings(), "{}").unwrap();
        assert!(!has(&fixture.check(Mode::Quick), "settings.invalid"));
    }
}
