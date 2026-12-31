use std::collections::BTreeSet;
use std::path::Path;

use cortexkit_doctor::module::CheckError;
use cortexkit_doctor::{Finding, Severity};

use super::{code, count, finding};

const NOT_INITIALIZED: &str =
    "Model Runner hasn't started on this computer yet, so there's nothing to check.";
const FORMAT_REMOVED: &str = "Model Runner won't start because its data folder uses a storage format this version no longer runs. To start fresh, move that folder aside; its chats stay there.";
const RESTORE_UNFINISHED: &str =
    "The chat restore or Undo is not complete. If it has stopped, run `ck restore`.";
const MARKER_UNREADABLE: &str =
    "Model Runner cannot check a startup marker. Check the data folder before starting it again.";
const NEWER_THAN_PROGRAM: &str = "Chats on this computer were saved by a newer Model Runner, so this version can't open them. Run `ck upgrade` to install the newest release.";

pub(super) fn restore_unfinished() -> Finding {
    finding(
        "state.restore_unfinished",
        Severity::Error,
        RESTORE_UNFINISHED,
        Vec::new(),
    )
}

pub(super) fn marker_unreadable() -> Finding {
    finding(
        "state.marker_unreadable",
        Severity::Error,
        MARKER_UNREADABLE,
        Vec::new(),
    )
}

pub(super) fn checks(
    root: &Path,
    root_exists: bool,
    unsupported_format: bool,
) -> Result<Vec<Finding>, CheckError> {
    if !root_exists {
        return Ok(vec![finding(
            "state.not_initialized",
            Severity::Info,
            NOT_INITIALIZED,
            Vec::new(),
        )]);
    }

    let mut findings = Vec::new();
    if unsupported_format {
        findings.push(finding(
            "state.format_removed",
            Severity::Error,
            FORMAT_REMOVED,
            Vec::new(),
        ));
    }

    let floor =
        broca_records::floor::read_floor(&root.join(broca_records::floor::FEATURE_FLOOR_FILENAME))
            .map_err(|_| CheckError)?;
    let known: BTreeSet<_> = broca_records::floor::placement_features().collect();
    let unknown: Vec<_> = floor
        .into_iter()
        .filter(|name| !known.contains(name.as_str()))
        .collect();
    if !unknown.is_empty() {
        let mut evidence = Vec::new();
        let mut n_unlisted = 0_u64;
        // Leave one slot for n_unlisted. The document has a hard sixteen-entry evidence bound.
        for (index, name) in unknown.iter().enumerate() {
            let mapped = name.replace('/', ".");
            let listed = evidence.len() < 15
                && code(&format!("format_{}", index + 1), &mapped).is_some_and(|item| {
                    evidence.push(item);
                    true
                });
            if !listed {
                n_unlisted += 1;
            }
        }
        if n_unlisted > 0 {
            evidence.push(count("n_unlisted", n_unlisted));
        }
        findings.push(finding(
            "formats.newer_than_program",
            Severity::Error,
            NEWER_THAN_PROGRAM,
            evidence,
        ));
    }
    Ok(findings)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::doctor::tests::Fixture;
    use crate::doctor::{has, Mode};

    #[test]
    fn not_initialized_is_present_only_without_a_state_root_and_creates_nothing() {
        let fixture = Fixture::new("not-initialized");
        let findings = fixture.check(Mode::Quick);
        assert!(has(&findings, "state.not_initialized"));
        assert!(!fixture.state().exists());

        std::fs::create_dir_all(fixture.state()).unwrap();
        let findings = fixture.check(Mode::Quick);
        assert!(!has(&findings, "state.not_initialized"));
    }

    #[test]
    fn removed_format_is_present_only_with_the_marker() {
        let fixture = Fixture::new("removed-format");
        std::fs::create_dir_all(fixture.state()).unwrap();
        assert!(!has(&fixture.check(Mode::Quick), "state.format_removed"));
        std::fs::write(fixture.state().join("state-format"), b"broca-state/2\n").unwrap();
        let findings = fixture.check(Mode::Quick);
        let finding = findings
            .iter()
            .find(|finding| finding.id().as_str() == "state.format_removed")
            .unwrap();
        assert_eq!(finding.severity(), Severity::Error);
        assert_eq!(finding.summary(), FORMAT_REMOVED);
    }

    #[test]
    fn feature_floor_accepts_todays_startup_names_and_flags_an_unknown_name() {
        let fixture = Fixture::new("feature-floor");
        std::fs::create_dir_all(fixture.state()).unwrap();
        // Startup raises this state-root-only name before opening run-index.db.
        std::fs::write(
            fixture.state().join("feature-floor"),
            format!("{}\n", broca_records::floor::USAGE_FACTS_FEATURE),
        )
        .unwrap();
        assert!(!has(
            &fixture.check(Mode::Quick),
            "formats.newer_than_program"
        ));

        std::fs::write(
            fixture.state().join("feature-floor"),
            "record-fields/v99\nfuture-format/v1\n",
        )
        .unwrap();
        let findings = fixture.check(Mode::Quick);
        let finding = findings
            .iter()
            .find(|finding| finding.id().as_str() == "formats.newer_than_program")
            .unwrap();
        let codes: Vec<_> = finding
            .evidence()
            .iter()
            .filter_map(|item| match item.value() {
                cortexkit_doctor::EvidenceValue::Code(value) => Some(value.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(codes, ["future-format.v1", "record-fields.v99"]);
    }
}
