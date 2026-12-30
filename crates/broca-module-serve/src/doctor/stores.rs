use std::path::Path;

use broca_module_serve::held_runtime::LATE_RESULTS_DB;
use broca_module_serve::start_databases::{
    database_damaged_read_only, DECISION_DB, DECISION_DB_DAMAGED,
};
use cortexkit_doctor::store::{Store, READ_PRAGMAS};
use cortexkit_doctor::{Finding, Severity};
use rusqlite::{config::DbConfig, Connection, OpenFlags};

use super::{code, finding};

const CORRUPT: &str = "A Model Runner database failed its integrity check. Restore Model Runner from Backup & Restore in Alfonso Desktop.";

struct Database {
    file: &'static str,
    rebuildable: bool,
}

const STORES: &[Database] = &[
    Database {
        file: "run-index.db",
        rebuildable: false,
    },
    Database {
        file: DECISION_DB,
        rebuildable: false,
    },
    Database {
        file: "grants.db",
        rebuildable: false,
    },
    Database {
        file: LATE_RESULTS_DB,
        rebuildable: true,
    },
];

pub(super) fn decision_check(root: &Path) -> Option<Finding> {
    let path = root.join(DECISION_DB);
    let file = std::fs::symlink_metadata(&path).ok()?.file_type();
    (file.is_file() && database_damaged_read_only(&path, false)).then(decision_finding)
}

fn decision_finding() -> Finding {
    finding(
        "store.damaged_decisions",
        Severity::Error,
        DECISION_DB_DAMAGED,
        store_evidence(&[DECISION_DB]),
    )
}

pub(super) fn checks(root: &Path) -> Vec<Finding> {
    let mut findings: Vec<Finding> = Vec::new();
    let mut corrupt = Vec::new();
    let mut rebuildable_only = true;
    for store in STORES {
        let path = root.join(store.file);
        let reader = Store::new(&path);
        if store.file == DECISION_DB && decision_check(root).is_some() {
            findings.push(decision_finding());
            continue;
        }
        let damaged = reader.read(|uri| {
            if matches!(store.file, DECISION_DB | LATE_RESULTS_DB) {
                // The general Doctor URI can read a stopped database without locks. These
                // stores require a probe that also honors SQLite's rollback journal and locks.
                database_damaged_read_only(&path, true)
            } else {
                !quick_check(uri).unwrap_or(false)
            }
        });
        match damaged {
            Ok(None | Some(false)) => {}
            Ok(Some(true)) if store.file == DECISION_DB => findings.push(decision_finding()),
            Ok(Some(true)) => {
                corrupt.push(store.file);
                rebuildable_only &= store.rebuildable;
            }
            Err(not_read) => {
                let finding = not_read.finding();
                // Keep the first reason for each ID in the store order. Several stores may be
                // unsafe to read, but the check document can't repeat an ID.
                if !findings.iter().any(|seen| seen.id() == finding.id()) {
                    findings.push(finding);
                }
            }
        }
    }

    findings.sort_by(|a, b| a.id().as_str().cmp(b.id().as_str()));
    if !corrupt.is_empty() {
        findings.push(finding(
            "store.corrupt",
            if rebuildable_only {
                Severity::Warning
            } else {
                Severity::Error
            },
            CORRUPT,
            store_evidence(&corrupt),
        ));
    }
    findings
}

fn store_evidence(stores: &[&'static str]) -> Vec<cortexkit_doctor::Evidence> {
    stores
        .iter()
        .enumerate()
        .filter_map(|(index, store)| code(&format!("store_{}", index + 1), store))
        .collect()
}

fn quick_check(uri: &str) -> rusqlite::Result<bool> {
    let connection = Connection::open_with_flags(
        uri,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_URI,
    )?;
    connection.set_db_config(DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)?;
    connection.execute_batch(READ_PRAGMAS)?;
    connection.query_row("PRAGMA quick_check", [], |row| {
        Ok(row.get::<_, String>(0)? == "ok")
    })
}
