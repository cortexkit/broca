//! The damaged databases a start set aside, for as long as their files are there.

use std::path::Path;

use broca_module_serve::start_databases::{is_set_aside, REPLACED};
use cortexkit_doctor::module::CheckError;
use cortexkit_doctor::{Evidence, EvidenceValue, Finding, PathCategory, Severity};

use super::finding;

/// The finding of each of [`REPLACED`], in its order.
const LOST: [(&str, &str); 3] = [
    (
        "store.replaced_run_index",
        "Model Runner's index was damaged and made again. Your chats are all there; spending not counted yet is lost. The old file, run-index.db.damaged-*, is kept in its data folder.",
    ),
    (
        "store.replaced_system_one",
        "Model Runner's record of recent decision requests was damaged and is gone, so one sent again is paid again. The old file, system-one.db.damaged-*, is kept in its data folder.",
    ),
    (
        "store.replaced_grants",
        "Model Runner's saved permissions for model tools were damaged and are gone: it asks again, and a waiting call may cost twice. The old file, grants.db.damaged-*, is kept in its data folder.",
    ),
];

pub(super) fn checks(root: &Path, root_exists: bool) -> Result<Vec<Finding>, CheckError> {
    if !root_exists {
        return Ok(Vec::new());
    }
    let mut names = Vec::new();
    for entry in std::fs::read_dir(root).map_err(|_| CheckError)? {
        names.push(entry.map_err(|_| CheckError)?.file_name());
    }
    // The names end in a time, so the newest comes last.
    names.sort();
    let mut findings = Vec::new();
    for (database, (id, summary)) in REPLACED.iter().zip(LOST) {
        let kept: Vec<_> = names
            .iter()
            .filter(|name| is_set_aside(name, database))
            .collect();
        // The document holds at most sixteen pieces of evidence, and one file says enough.
        let Some(newest) = kept.last() else {
            continue;
        };
        let mut evidence = vec![super::count("n_files", kept.len() as u64)];
        evidence.extend(
            Evidence::new(
                "newest_file",
                EvidenceValue::Path {
                    category: PathCategory::Data,
                    path: root.join(newest).to_string_lossy().into_owned(),
                },
            )
            .ok(),
        );
        findings.push(finding(id, Severity::Warning, summary, evidence));
    }
    Ok(findings)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::doctor::tests::Fixture;
    use crate::doctor::{has, Mode};
    use broca_module_serve::start_databases::StartDatabases;

    /// The names a start gives are the ones the doctor finds, and the finding goes with the file.
    #[test]
    fn a_replaced_database_is_reported_while_its_damaged_file_is_there() {
        let fixture = Fixture::new("store-replaced");
        let state = fixture.state();
        std::fs::create_dir_all(&state).unwrap();
        for (database, (id, _)) in REPLACED.iter().zip(LOST) {
            assert!(!has(&fixture.check(Mode::Quick), id));
            let path = state.join(database);
            std::fs::write(&path, vec![0x5a; 4096]).unwrap();
            std::fs::write(state.join(format!("{database}-journal")), b"old").unwrap();
            let databases = StartDatabases::begin(std::time::Duration::ZERO);
            databases
                .open(&path, |path| {
                    rusqlite::Connection::open(path)?.execute_batch("CREATE TABLE new (id INTEGER)")
                })
                .unwrap();
            let findings = fixture.check(Mode::Quick);
            let finding = findings
                .iter()
                .find(|finding| finding.id().as_str() == id)
                .unwrap_or_else(|| panic!("{id} is missing"));
            assert!(finding.summary().contains(database));
            assert_eq!(
                finding.evidence()[0].value(),
                &EvidenceValue::Count(1),
                "the journal beside the damaged file isn't another one"
            );
            let EvidenceValue::Path { path: kept, .. } = finding.evidence()[1].value() else {
                panic!("{:?}", finding.evidence());
            };
            std::fs::remove_file(kept).unwrap();
        }
        for (_, (id, _)) in REPLACED.iter().zip(LOST) {
            assert!(!has(&fixture.check(Mode::Quick), id), "{id}");
        }
    }
}
