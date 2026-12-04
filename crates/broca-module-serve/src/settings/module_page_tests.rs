//! The documentation page carries one `### \`/...\`` heading per setting in broca's schema.
//!
//! The apps' settings screen links each setting to its anchor on the page, so a setting
//! without a heading there leaves a link that lands nowhere. The headings are compared with
//! the shared [`subc_config::settings_coverage`] check, against the same schema document the
//! daemon's `config.declare` call sends.

use super::schema_document;

const PAGE: &str = include_str!("../../../../docs/module/broca.md");

fn coverage(page: &str) -> subc_config::SettingsCoverage {
    subc_config::settings_coverage(&schema_document().clone(), page)
        .expect("broca's settings schema is a JSON object")
}

#[test]
fn every_setting_has_exactly_one_heading() {
    let coverage = coverage(PAGE);
    assert!(
        coverage.section_found
            && coverage.missing.is_empty()
            && coverage.unknown.is_empty()
            && coverage.duplicate.is_empty(),
        "docs/module/broca.md headings drifted from the settings schema: \
         missing {missing:?}, unknown {unknown:?}, duplicate {duplicate:?}, \
         section_found {section_found}",
        missing = coverage.missing,
        unknown = coverage.unknown,
        duplicate = coverage.duplicate,
        section_found = coverage.section_found,
    );
}

#[test]
fn a_setting_without_a_heading_is_reported() {
    let page = PAGE.replace("### `/session_storage/encryption`\n", "");
    assert_ne!(page, PAGE, "the fixture heading must be on the page");
    let coverage = coverage(&page);
    assert_eq!(coverage.missing, ["/session_storage/encryption"]);
}
