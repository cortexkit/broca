//! The damaged databases a start set aside, for as long as their files are there.

use std::path::Path;

use broca_module_serve::held_runtime::LATE_RESULTS_DB;
use broca_module_serve::start_databases::{is_set_aside, DECISION_DB, LATE_RESULTS_DB_LOSS};
use cortexkit_doctor::module::CheckError;
use cortexkit_doctor::{Evidence, EvidenceValue, Finding, PathCategory, Severity};

use super::finding;

const LOST: [(&str, &str, &str); 4] = [
    (
        "run-index.db",
        "store.replaced_run_index",
        "Model Runner replaced run-index.db and kept the damaged file. Spending limits may not count usage that Spending Tracker had not read.",
    ),
    (
        DECISION_DB,
        "store.replaced_system_one",
        "An earlier version of Model Runner replaced system-one.db and kept the damaged file. A repeat of a decision request from before the replacement may cost money again.",
    ),
    (
        "grants.db",
        "store.replaced_grants",
        "Model Runner replaced grants.db and kept the damaged file. Model Runner lost saved permissions for model tools and will ask again.",
    ),
    (LATE_RESULTS_DB, "store.replaced_late_results", LATE_RESULTS_DB_LOSS),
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
    for (database, id, summary) in LOST {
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
        for (database, id, _) in LOST {
            assert!(!has(&fixture.check(Mode::Quick), id));
            if database == DECISION_DB {
                // Doctor also finds a damaged decision database that an earlier start moved.
                let old = format!("{database}.damaged-20000101T000000Z");
                std::fs::write(state.join(&old), vec![0x5a; 4096]).unwrap();
                std::fs::write(state.join(format!("{old}-journal")), b"old").unwrap();
            } else {
                let path = state.join(database);
                std::fs::write(&path, vec![0x5a; 4096]).unwrap();
                std::fs::write(state.join(format!("{database}-journal")), b"old").unwrap();
                let databases = StartDatabases::begin(std::time::Duration::ZERO);
                databases
                    .open(&path, |path| {
                        rusqlite::Connection::open(path)?
                            .execute_batch("CREATE TABLE new (id INTEGER)")
                    })
                    .unwrap();
            }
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
        for (_, id, _) in LOST {
            assert!(!has(&fixture.check(Mode::Quick), id), "{id}");
        }
    }
}
