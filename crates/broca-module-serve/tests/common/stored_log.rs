//! Reads a session the way a test outside the daemon can: from disk, without a writer.
//!
//! A real-daemon test runs broca with `session_storage.encryption` off, so the sessions it
//! creates are stored plain and read without the deployment key. Include this file with
//! `#[path = "common/stored_log.rs"] mod stored_log;` (or the path from the test's own folder).

#![allow(dead_code)]

use std::{future::Future, io, path::Path, time::Duration};

use broca_protocol::BindIdentity;
use broca_records::session_storage::{session_storage_class, StorageClass};
use broca_session_store::{
    backend::{BackendError, LocalBackend, SessionAddr},
    head::SessionTriple,
    keys::DeploymentKey,
    record::Record,
    session::{Session, SessionError, SessionView},
};

/// The settings a real-daemon test merges into broca's config so the sessions it creates are
/// readable here.
pub fn plain_storage() -> serde_json::Value {
    serde_json::json!({"session_storage": {"encryption": "off"}})
}

// These disk readers have no daemon connection, and some callers deliberately read live
// sessions. On Windows a refused creating send can still be removing its address directory:
// access denied or delete pending can mean the head is about to disappear, not that it is absent.
async fn read_during_discard<T, E, F: Future<Output = Result<T, E>>>(
    mut read: impl FnMut() -> F,
    io_error: impl Fn(&E) -> Option<&io::Error>,
) -> Result<T, E> {
    let mut result = read().await;
    if cfg!(windows) {
        use tokio::time::{sleep_until, Instant};

        let deadline = Instant::now() + Duration::from_millis(250);
        while result
            .as_ref()
            .err()
            .and_then(&io_error)
            .is_some_and(|error| matches!(error.raw_os_error(), Some(5 | 303)))
        {
            let now = Instant::now();
            if now >= deadline {
                break;
            }
            sleep_until(deadline.min(now + Duration::from_millis(10))).await;
            result = read().await;
        }
    }
    result
}

async fn stored_class(state_root: &Path, address: &str) -> io::Result<Option<StorageClass>> {
    read_during_discard(
        || std::future::ready(session_storage_class(state_root, address)),
        |error| Some(error),
    )
    .await
}

/// Every record of `identity`'s open log in the state root `state_root`, in log order. Empty
/// while the session doesn't exist. Records an earlier seal moved into sealed history are not
/// in the open log; the short sessions tests make are never sealed.
pub async fn stored_records(state_root: &Path, identity: &BindIdentity) -> Vec<Record> {
    stored_log_records(state_root, identity)
        .await
        .into_iter()
        .map(|(_, record)| record)
        .collect()
}

/// [`stored_records`] with each record's log sequence number.
pub async fn stored_log_records(state_root: &Path, identity: &BindIdentity) -> Vec<(u64, Record)> {
    match stored_view(state_root, identity)
        .await
        .expect("a plain session reads without a writer")
    {
        Some(view) => view.open_log_records().await.expect("the open log reads"),
        None => Vec::new(),
    }
}

/// Open the production reader for a plain fixture without masking an earlier test error if the
/// session can no longer be read.
pub async fn stored_view(
    state_root: &Path,
    identity: &BindIdentity,
) -> Result<Option<SessionView<LocalBackend>>, String> {
    let address = broca_core::session_addr(identity);
    read_during_discard(
        || open_stored_view(state_root, identity, &address),
        |error| match error {
            SessionError::Backend(BackendError::Io(error)) => Some(error),
            _ => None,
        },
    )
    .await
    .map_err(|error| format!("{error:?}"))
}

async fn open_stored_view(
    state_root: &Path,
    identity: &BindIdentity,
    address: &str,
) -> Result<Option<SessionView<LocalBackend>>, SessionError> {
    let Some(class) = session_storage_class(state_root, address).map_err(BackendError::Io)? else {
        return Ok(None);
    };
    match Session::view(
        LocalBackend::new(class.store_root(state_root)),
        SessionAddr(address.to_owned()),
        &SessionTriple {
            project_root: identity.project_root.display().to_string(),
            harness: identity.harness.clone(),
            session: identity.session.clone(),
        },
        &DeploymentKey::unloaded(1),
    )
    .await
    {
        Ok(view) => Ok(Some(view)),
        // A refused creating send removes the session it made. Its storage class is found until
        // the removal finishes, so a read in between finds no head: the session doesn't exist.
        Err(SessionError::Missing) => Ok(None),
        Err(error) => Err(error),
    }
}

/// The frozen config of each run `identity`'s session started, in the order the runs started,
/// read back from each run's start record and the plain setup parts its storage root holds.
pub async fn stored_run_configs(
    state_root: &Path,
    identity: &BindIdentity,
) -> Vec<broca_records::record::RunConfig> {
    let address = broca_core::session_addr(identity);
    let Some(class) = stored_class(state_root, &address).await.unwrap() else {
        return Vec::new();
    };
    let backend = LocalBackend::new(class.store_root(state_root));
    let loaded = broca_session_store::setup::SetupStore::new(
        &backend,
        &broca_session_store::setup::SetupKey::plain(),
    )
    .load_all()
    .await
    .expect("the root's plain setup parts load");
    let parts = broca_session_loop::parts::DeploymentParts::loaded(loaded);
    stored_records(state_root, identity)
        .await
        .iter()
        .filter_map(|record| match record {
            Record::RunStart(start) => Some(
                broca_session_loop::run::run_config_of_start(start, &parts)
                    .expect("a run's start reads back its config"),
            ),
            _ => None,
        })
        .collect()
}

/// The plan in force in `identity`'s session: the latest one that a run applied.
pub async fn stored_current_plan(
    state_root: &Path,
    identity: &BindIdentity,
) -> Option<broca_records::record::PlanManifest> {
    let address = broca_core::session_addr(identity);
    let class = stored_class(state_root, &address).await.unwrap()?;
    let backend = LocalBackend::new(class.store_root(state_root));
    let loaded = broca_session_store::setup::SetupStore::new(
        &backend,
        &broca_session_store::setup::SetupKey::plain(),
    )
    .load_all()
    .await
    .expect("the root's plain setup parts load");
    let parts = broca_session_loop::parts::DeploymentParts::loaded(loaded);
    let view = stored_view(state_root, identity)
        .await
        .expect("a plain session reads without a writer")?;
    let current = view.operations.plan.as_ref()?.current.as_ref()?;
    let manifest = broca_session_loop::run::stored_manifest(current, &parts);
    Some(broca_records::record::PlanManifest::clone(
        &manifest.expect("the plan in force reads back"),
    ))
}

/// Every spend fact the module in `state_root` wrote to its usage export, as JSON, in export
/// order. Empty before the module created its export.
pub fn stored_spend_facts(state_root: &Path) -> Vec<serde_json::Value> {
    let path = state_root.join("run-index.db");
    if !path.exists() {
        return Vec::new();
    }
    let db =
        rusqlite::Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .expect("the usage export opens read-only");
    let mut statement = db
        .prepare("SELECT segment_json FROM export_facts ORDER BY export_seq")
        .expect("the usage export has its facts table");
    statement
        .query_map([], |row| row.get::<_, String>(0))
        .expect("the usage export reads")
        .map(|row| serde_json::from_str(&row.expect("a fact row reads")).expect("a fact is JSON"))
        .collect()
}

/// Every file under the session store's roots in `state_root`, with its size: a snapshot two
/// readings of which are equal exactly when nothing was written to any session in between.
/// Two files are left out, because the program writes them on its own schedule soon after its
/// start, which on a slow machine falls after a test's first reading: the startup inventory's
/// marker that the recovery index is complete, and the first retention pass's clock, with the
/// temporary file it is renamed from.
pub fn stored_files(state_root: &Path) -> std::collections::BTreeMap<std::path::PathBuf, u64> {
    fn walk(dir: &Path, out: &mut std::collections::BTreeMap<std::path::PathBuf, u64>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let meta = match entry.metadata() {
                Ok(meta) => meta,
                // A temporary file the store renames into place (a head's next version, for
                // one) can be listed and then be gone before it is read. The file it became is
                // read under its own name.
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => panic!("read {}: {error}", path.display()),
            };
            if meta.is_dir() {
                walk(&path, out);
            } else {
                let name = entry.file_name();
                let clock = name.to_string_lossy().starts_with("retention-clock.json");
                if !clock && !path.ends_with("recovery-candidates/complete") {
                    out.insert(path, meta.len());
                }
            }
        }
    }
    let mut out = std::collections::BTreeMap::new();
    for class in broca_records::session_storage::StorageClass::ALL {
        walk(&class.store_root(state_root), &mut out);
    }
    out
}

/// What each run `identity`'s session started was admitted with (its model, input, tools,
/// frozen plan manifest, scope and the rest), in the order the runs started.
pub async fn stored_admissions(
    state_root: &Path,
    identity: &BindIdentity,
) -> Vec<broca_session_loop::run::Admission> {
    let address = broca_core::session_addr(identity);
    let Some(class) = stored_class(state_root, &address).await.unwrap() else {
        return Vec::new();
    };
    let backend = LocalBackend::new(class.store_root(state_root));
    let loaded = broca_session_store::setup::SetupStore::new(
        &backend,
        &broca_session_store::setup::SetupKey::plain(),
    )
    .load_all()
    .await
    .expect("the root's plain setup parts load");
    let parts = broca_session_loop::parts::DeploymentParts::loaded(loaded);
    stored_records(state_root, identity)
        .await
        .iter()
        .filter_map(|record| match record {
            Record::RunStart(start) => Some(
                broca_session_loop::run::admission_of_start(start, &parts)
                    .expect("a run's start reads back its admission"),
            ),
            _ => None,
        })
        .collect()
}
