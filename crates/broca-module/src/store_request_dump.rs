//! `session.request_dump` for a session kept in the session store: rebuild the request each step
//! of one run sent, and write the bodies that rebuild to the digest the step recorded.
//!
//! Each step is rebuilt as a warm-up rebuilds a recorded request
//! (`store_actor::recorded_warm::request`), from the session's records read once, and rendered by the wire family the run
//! froze, as a fork renders its base (`fork_answer::render`). Only a body whose SHA-256 equals
//! the step's last attempt's recorded digest is written as `s<step>.json`, so such a file is the
//! request the provider received. A body that rebuilds to other bytes is written as
//! `s<step>.mismatch.json`, beside the length the step sent, so what differs can be found. A request carrying media isn't rebuilt: rendering it needs the media
//! delivery only the session's actor holds while a run runs.
//!
//! The read runs over a read-only view of the session as stored (`StoreRuntime::durable_view`),
//! taking no lease; an open actor only makes its records durable first. The bodies go to
//! `request-dumps/<session address>/<run id>/` under the state root, in folders and files only
//! the owner can read. Dumps are deleted a day after they are written.

use std::path::{Path, PathBuf};

use broca_protocol::BindIdentity;
use broca_session_store::record::Record;
use broca_wire::request_dump::{RequestDumpResponse, StepDump, StepDumpOutcome};

use crate::serve::ServeError;
use crate::store_open::StoreRuntime;

/// The folder under the state root that holds every dump.
pub const DUMP_FOLDER: &str = "request-dumps";
/// Plaintext dumps can be rebuilt, so retain them for only a day.
pub const DUMP_MAX_AGE: std::time::Duration = std::time::Duration::from_secs(24 * 60 * 60);

/// Rebuild and write the requests of run `run_id` of the session `key`. `Ok(None)` when the new
/// storage doesn't keep the session.
pub async fn serve(
    registry: &crate::LineageRegistry,
    runtime: &StoreRuntime,
    key: &BindIdentity,
    run_id: &str,
) -> Result<Option<RequestDumpResponse>, ServeError> {
    let Some(class) = runtime.class_of(key)? else {
        return Ok(None);
    };
    let Some(view) = runtime
        .durable_view(registry, key, "session.request_dump")
        .await?
    else {
        return Ok(None);
    };
    let readers = runtime.class_backend(class);
    let parts = runtime.parts_for(class, view.head().cipher());
    // A step is rebuilt as the session stood then, from every record before it (see
    // `recorded_warm::request_as_of`), so the whole history is read, sealed segments included.
    // Only a backend failure is worth a retry; a damaged log reads the same again.
    let records = view
        .stored_records(&readers)
        .records_between(1, view.next_seq().saturating_sub(1))
        .await
        .map_err(|error| {
            crate::store_read::read_failed(&view.head().triple, Some(run_id), error)
        })?;
    if !starts(&records, run_id) {
        return Err(ServeError::UnknownRun(run_id.to_owned()));
    }
    let steps = attempted_steps(&records, run_id);
    if steps.is_empty() {
        return Err(ServeError::UnknownRun(run_id.to_owned()));
    }
    let folder = runtime
        .state_root()
        .join(DUMP_FOLDER)
        .join(broca_core::session_addr(key))
        .join(file_safe(run_id));
    // The state root's own folder failing to appear is the machine's state (a full disk, a
    // transient I/O failure), not the session's, so a later try may succeed.
    broca_owner_only::create_dir_all(&folder)
        .map_err(|error| {
            tracing::warn!(session = ?key, %run_id, folder = %folder.display(), ?error, "create the dump folder");
            ServeError::Transient("broca could not save a copy of this run's requests. Try again.".into())
        })?;
    let mut dumps = Vec::with_capacity(steps.len());
    for (step, recorded_sha256, recorded_len) in steps {
        dumps.push(
            dump_step(
                &view,
                &records,
                parts,
                key,
                run_id,
                step,
                recorded_sha256,
                recorded_len,
                &folder,
            )
            .await,
        );
    }
    Ok(Some(RequestDumpResponse {
        run_id: run_id.to_owned(),
        folder: folder.display().to_string(),
        steps: dumps,
    }))
}

/// Rebuild step `step` of run `run_id` from `records`, the session's whole history, as the session
/// stood when the step sent, and write it: as its body when it renders to `recorded_sha256`, else
/// as a mismatch, beside the step's `recorded_len`.
#[allow(clippy::too_many_arguments)]
async fn dump_step(
    view: &crate::store_read::StoredView<broca_session_store::backend::LocalBackend>,
    records: &[(u64, Record)],
    parts: &dyn broca_session_loop::parts::Parts,
    key: &BindIdentity,
    run_id: &str,
    step: u64,
    recorded_sha256: String,
    recorded_len: u64,
    folder: &Path,
) -> StepDump {
    let not_rebuilt = |detail: String| StepDump {
        step,
        recorded_sha256: recorded_sha256.clone(),
        outcome: StepDumpOutcome::NotRebuilt,
        bytes: None,
        detail: Some(detail),
    };
    let request = match crate::store_actor::recorded_warm::request_as_of(
        // The session itself, under its stored view: the rebuild takes the conversation from it,
        // and everything else from `records` as of the step.
        &***view, records, parts, key, run_id, step,
    )
    .await
    {
        Ok(request) => request,
        Err(error) => return not_rebuilt(error),
    };
    if request
        .opts
        .prompt
        .iter()
        .any(|message| !broca_session_store::session::message_media(message).is_empty())
    {
        return not_rebuilt("the request carries media, which an export doesn't render".into());
    }
    let body = match crate::fork_answer::render(&request.config, &request.opts) {
        Ok(body) => body,
        Err(error) => return not_rebuilt(error),
    };
    let digest = broca_core::render::request_digest_hex(&body);
    if digest != request.request_body_sha256 {
        let name = format!("s{step}.mismatch.json");
        let written = match write_private(&folder.join(&name), &body) {
            Ok(()) => format!("written as {name}"),
            Err(error) => format!("not written: {error}"),
        };
        return StepDump {
            step,
            recorded_sha256,
            outcome: StepDumpOutcome::DigestMismatch,
            bytes: Some(body.len() as u64),
            detail: Some(format!(
                "rebuilt to {digest}, {} bytes; the step sent {recorded_len} bytes; {written}",
                body.len()
            )),
        };
    }
    match write_private(&folder.join(format!("s{step}.json")), &body) {
        Ok(()) => StepDump {
            step,
            recorded_sha256,
            outcome: StepDumpOutcome::Written,
            bytes: Some(body.len() as u64),
            detail: None,
        },
        Err(error) => not_rebuilt(format!("write the body: {error}")),
    }
}

/// Whether `records` hold the start of run `run_id`.
fn starts(records: &[(u64, Record)], run_id: &str) -> bool {
    records
        .iter()
        .any(|(_, record)| matches!(record, Record::RunStart(start) if start.run_id == run_id))
}

/// Each step run `run_id` attempted, in step order, with the request digest and length its last
/// attempt recorded.
fn attempted_steps(records: &[(u64, Record)], run_id: &str) -> Vec<(u64, String, u64)> {
    let mut steps = std::collections::BTreeMap::new();
    for (_, record) in records {
        if let Record::Attempt(attempt) = record {
            if attempt.run_id == run_id {
                let recorded = (
                    hex(&attempt.request_body_sha256.0),
                    attempt.request_body_len,
                );
                steps.insert(attempt.step_id, recorded);
            }
        }
    }
    steps
        .into_iter()
        .map(|(step, (sha, len))| (step, sha, len))
        .collect()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// `name` with every character outside `[A-Za-z0-9_-]` replaced, so a run id names exactly one
/// folder inside the session's: no separator, and no `.` to make `..`.
fn file_safe(name: &str) -> PathBuf {
    PathBuf::from(
        name.chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || matches!(c, '_' | '-') {
                    c
                } else {
                    '_'
                }
            })
            .collect::<String>(),
    )
}

fn write_private(path: &Path, body: &[u8]) -> std::io::Result<()> {
    use std::io::Write as _;
    let mut file = broca_owner_only::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(path)?;
    file.write_all(body)?;
    file.sync_all()?;
    // Rewriting an existing file does not update its parent directory's modification time.
    set_directory_modified(
        path.parent().expect("dump file has a parent"),
        std::time::SystemTime::now(),
    )
}

pub(crate) fn set_directory_modified(
    path: &Path,
    time: std::time::SystemTime,
) -> std::io::Result<()> {
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt as _;
        // Windows requires backup semantics to open a directory and write-attributes access to
        // update its timestamp, even when the directory itself is not opened for writing.
        const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
        const FILE_WRITE_ATTRIBUTES: u32 = 0x0100;
        options
            .access_mode(FILE_WRITE_ATTRIBUTES)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS);
    }
    options.open(path)?.set_modified(time)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rewriting_a_dump_refreshes_its_run_directory() {
        let root =
            broca_test_support::scratch_root().join(format!("dump-rewrite-{}", std::process::id()));
        std::fs::create_dir_all(&root).unwrap();
        let file = root.join("s1.json");
        write_private(&file, b"first").unwrap();
        let old = std::time::SystemTime::now() - std::time::Duration::from_secs(25 * 60 * 60);
        set_directory_modified(&root, old).unwrap();
        write_private(&file, b"second").unwrap();
        assert!(std::fs::metadata(&root).unwrap().modified().unwrap() > old);
        std::fs::remove_dir_all(root).unwrap();
    }
}
