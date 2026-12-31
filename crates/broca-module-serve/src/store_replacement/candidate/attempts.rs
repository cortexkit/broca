use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use broca_session_store::durable::sync_dir;

use super::super::evidence::{JOURNAL_NAME, JOURNAL_TEMP};
use super::super::paths::UNSAFE_PATH;
use super::super::place::STAGE_DIR;
use super::super::tree::create_dir;
use super::{CheckResult, DAMAGED, STOPPED};

const WORK: &str = "work-";
const CANDIDATE: &str = "candidate-";

pub(super) struct Attempt {
    pub work: PathBuf,
    pub candidate: String,
}

pub(super) fn begin(private: &Path) -> CheckResult<Attempt> {
    let abandoned = abandoned_children(private)?;
    if !abandoned.is_empty() {
        for path in abandoned {
            // remove_dir_all does not follow links inside this attempt's owned directory.
            fs::remove_dir_all(path)?;
        }
        sync_dir(private)?;
    }

    let id = fresh_id()?;
    let work = private.join(format!("{WORK}{id}"));
    create_dir(&work)?;
    sync_dir(private)?;
    Ok(Attempt {
        work,
        candidate: format!("{CANDIDATE}{id}"),
    })
}

pub(super) fn fresh_id() -> CheckResult<String> {
    // Every attempt must write its own format-version files. The process remembers what it
    // already wrote by path, so reusing a deleted path could cause it to skip those writes.
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let serial = NEXT
        .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
        .map_err(|_| STOPPED)?;
    let mut random = [0; 8];
    getrandom::fill(&mut random).map_err(|_| STOPPED)?;
    Ok(format!("{:016x}{serial:016x}", u64::from_be_bytes(random)))
}

fn abandoned_children(private: &Path) -> CheckResult<Vec<PathBuf>> {
    let mut abandoned = Vec::new();
    for item in fs::read_dir(private)? {
        let item = item?;
        let path = item.path();
        let metadata = fs::symlink_metadata(&path)?;
        let is_link = broca_owner_only::is_reparse(&metadata);
        match item.file_name().to_str() {
            Some(STAGE_DIR) if metadata.is_dir() && !is_link => (),
            Some(JOURNAL_NAME | JOURNAL_TEMP) if metadata.is_file() && !is_link => (),
            Some(name) if is_attempt_child(name) => {
                if is_link || !metadata.is_dir() {
                    return Err(UNSAFE_PATH);
                }
                abandoned.push(path);
            }
            _ => return Err(DAMAGED),
        }
    }
    Ok(abandoned)
}

fn is_attempt_child(name: &str) -> bool {
    name.strip_prefix(WORK)
        .or_else(|| name.strip_prefix(CANDIDATE))
        .is_some_and(|id| {
            id.len() == 32 && id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        })
}
