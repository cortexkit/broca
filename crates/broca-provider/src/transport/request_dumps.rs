//! `BROCA_DUMP_REQUEST_DIR`: rendered requests written to a folder for debugging, and the sweep
//! that keeps the folder small.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Once, OnceLock};

use super::{now_millis, spawn_blocking_on, system_time_millis, JobKind};
use crate::request_dump::is_request_dump_filename;

pub(super) static DUMP_REQUEST_DIR: OnceLock<Option<PathBuf>> = OnceLock::new();
pub(super) static DUMP_WARNING: Once = Once::new();
static DUMP_SWEEP_IN_FLIGHT: AtomicBool = AtomicBool::new(false);
static DUMP_SWEEP_WRITE_COUNT: AtomicUsize = AtomicUsize::new(0);
static DUMP_SWEEP_LAST_START_MS: AtomicU64 = AtomicU64::new(0);

const DEFAULT_DUMP_MAX_BYTES: u64 = 512 * 1024 * 1024;
const DEFAULT_DUMP_MAX_AGE_DAYS: u64 = 7;
const DUMP_SWEEP_EVERY_WRITES: usize = 32;
const DUMP_SWEEP_MIN_INTERVAL_MS: u64 = 30_000;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct DumpRetentionCaps {
    pub(super) max_bytes: u64,
    pub(super) max_age_days: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct DumpFileMeta {
    pub(super) path: PathBuf,
    pub(super) size_bytes: u64,
    pub(super) modified_ms: u64,
}

pub(super) fn dump_request_dir() -> Option<&'static PathBuf> {
    DUMP_REQUEST_DIR
        .get_or_init(|| match std::env::var_os("BROCA_DUMP_REQUEST_DIR") {
            Some(value) if !value.is_empty() => Some(PathBuf::from(value)),
            _ => None,
        })
        .as_ref()
}

pub(super) fn create_dump_dir(dir: &Path) -> std::io::Result<()> {
    broca_owner_only::create_dir_all(dir)
}

pub(super) fn write_dump_file(path: &Path, body: &[u8]) -> std::io::Result<()> {
    let mut options = broca_owner_only::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    let mut file = options.open(path)?;
    std::io::Write::write_all(&mut file, body)
}

/// Request dumps are best-effort debugging output, so retention work must stay off the
/// provider hot path. Each write pays only a few atomic ops; the expensive directory scan
/// runs in `spawn_blocking` at most once per 32 writes or 30 seconds, whichever comes first.
pub(super) fn maybe_schedule_dump_retention_sweep(dir: &Path) {
    let write_count = DUMP_SWEEP_WRITE_COUNT.fetch_add(1, Ordering::Relaxed) + 1;
    let now_ms = now_millis();
    let last_start_ms = DUMP_SWEEP_LAST_START_MS.load(Ordering::Relaxed);
    let due_by_count = write_count >= DUMP_SWEEP_EVERY_WRITES;
    let due_by_time =
        last_start_ms == 0 || now_ms.saturating_sub(last_start_ms) >= DUMP_SWEEP_MIN_INTERVAL_MS;
    if !due_by_count && !due_by_time {
        return;
    }
    if DUMP_SWEEP_IN_FLIGHT
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
        .is_err()
    {
        return;
    }
    DUMP_SWEEP_WRITE_COUNT.store(0, Ordering::Relaxed);
    DUMP_SWEEP_LAST_START_MS.store(now_ms, Ordering::Relaxed);

    let dir = dir.to_path_buf();
    let caps = dump_retention_caps();
    let sweep = move || {
        struct SweepGuard;
        impl Drop for SweepGuard {
            fn drop(&mut self) {
                DUMP_SWEEP_IN_FLIGHT.store(false, Ordering::Release);
            }
        }

        let _guard = SweepGuard;
        if let Err(error) = sweep_dump_dir(&dir, caps) {
            tracing::warn!(
                target: "transport",
                path = %dir.display(),
                error = %error,
                "could not sweep BROCA_DUMP_REQUEST_DIR",
            )
        }
    };

    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        std::mem::drop(spawn_blocking_on(&handle, JobKind::Retention, sweep));
    } else {
        std::mem::drop(broca_owner_only::thread::spawn(sweep));
    }
}

fn dump_retention_caps() -> DumpRetentionCaps {
    DumpRetentionCaps {
        max_bytes: parse_env_u64("BROCA_DUMP_MAX_BYTES").unwrap_or(DEFAULT_DUMP_MAX_BYTES),
        max_age_days: parse_env_u64("BROCA_DUMP_MAX_AGE_DAYS").unwrap_or(DEFAULT_DUMP_MAX_AGE_DAYS),
    }
}

fn parse_env_u64(name: &str) -> Option<u64> {
    std::env::var(name).ok()?.trim().parse::<u64>().ok()
}

pub(super) fn sweep_dump_dir(dir: &Path, caps: DumpRetentionCaps) -> std::io::Result<()> {
    let files = collect_dump_files(dir)?;
    for path in dump_files_to_delete(files, now_millis(), caps) {
        if let Err(error) = std::fs::remove_file(&path) {
            tracing::warn!(
                target: "transport",
                path = %path.display(),
                error = %error,
                "could not prune rendered request dump",
            )
        }
    }
    Ok(())
}

fn collect_dump_files(dir: &Path) -> std::io::Result<Vec<DumpFileMeta>> {
    let mut files = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let entry = match entry {
            Ok(entry) => entry,
            Err(error) => {
                tracing::warn!(
                    target: "transport",
                    path = %dir.display(),
                    error = %error,
                    "could not read an entry in BROCA_DUMP_REQUEST_DIR",
                );
                continue;
            }
        };
        let path = entry.path();
        if !entry
            .file_name()
            .to_str()
            .is_some_and(is_request_dump_filename)
        {
            continue;
        }
        let file_type = match entry.file_type() {
            Ok(file_type) => file_type,
            Err(error) => {
                tracing::warn!(
                    target: "transport",
                    path = %path.display(),
                    error = %error,
                    "could not read dump entry type",
                );
                continue;
            }
        };
        if !file_type.is_file() {
            continue;
        }
        let metadata = match entry.metadata() {
            Ok(metadata) => metadata,
            Err(error) => {
                tracing::warn!(
                    target: "transport",
                    path = %path.display(),
                    error = %error,
                    "could not stat rendered request dump",
                );
                continue;
            }
        };
        let modified_ms = match metadata.modified() {
            Ok(modified) => system_time_millis(modified),
            Err(error) => {
                tracing::warn!(
                    target: "transport",
                    path = %path.display(),
                    error = %error,
                    "could not read rendered request dump mtime",
                );
                continue;
            }
        };
        files.push(DumpFileMeta {
            path,
            size_bytes: metadata.len(),
            modified_ms,
        });
    }
    Ok(files)
}

pub(super) fn dump_files_to_delete(
    mut files: Vec<DumpFileMeta>,
    now_ms: u64,
    caps: DumpRetentionCaps,
) -> Vec<PathBuf> {
    files.sort_by(|a, b| {
        a.modified_ms
            .cmp(&b.modified_ms)
            .then_with(|| a.path.cmp(&b.path))
    });
    let max_age_ms = caps.max_age_days.saturating_mul(24 * 60 * 60 * 1000);
    let mut total_bytes = files
        .iter()
        .fold(0_u64, |total, file| total.saturating_add(file.size_bytes));
    let mut deletions = Vec::new();

    for file in files {
        let age_ms = now_ms.saturating_sub(file.modified_ms);
        let too_old = age_ms > max_age_ms;
        let too_large = total_bytes > caps.max_bytes;
        if too_old || too_large {
            total_bytes = total_bytes.saturating_sub(file.size_bytes);
            deletions.push(file.path);
        }
    }

    deletions
}
