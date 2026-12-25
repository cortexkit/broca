use std::path::Path;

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
        file: "system-one.db",
        rebuildable: false,
    },
    Database {
        file: "grants.db",
        rebuildable: false,
    },
    Database {
        file: "late-results.db",
        rebuildable: true,
    },
];

pub(super) fn checks(root: &Path) -> Vec<Finding> {
    let mut findings: Vec<Finding> = Vec::new();
    let mut corrupt = Vec::new();
    let mut rebuildable_only = true;
    for store in STORES {
        match Store::new(root.join(store.file)).read(quick_check) {
            Ok(None | Some(Ok(true))) => {}
            Ok(Some(Ok(false) | Err(_))) => {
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
