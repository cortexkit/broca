use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::Read;
use std::path::Path;

use cortexkit_restore::answer::codes;
use sha2::{Digest, Sha256};

use super::files::{is_real_dir, is_regular, metadata};
use super::{io_stopped, CheckError, CheckResult, UNSAFE_PATH};

const CHUNK_BYTES: usize = 64 * 1024;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum TreeKind {
    /// The published entry digest includes all regular files, even Finder metadata.
    Entry,
    /// The class digest and the source comparison both omit regular Finder files.
    Class,
}

pub struct DigestTree {
    pub sha256: String,
    /// Relative names with slash separators, in the same byte order as the digest.
    pub files: BTreeMap<String, String>,
}

/// Hash one checked regular file, reporting bytes within the file as they are read.
pub fn digest_file(
    path: &Path,
    mut worked: impl FnMut(u64) -> CheckResult<()>,
) -> CheckResult<String> {
    let meta = metadata(path)?.ok_or(CheckError::NotFinished)?;
    if !is_regular(&meta) {
        return Err(UNSAFE_PATH);
    }
    hash_file(path, &mut worked)
}

fn hash_file(path: &Path, worked: &mut impl FnMut(u64) -> CheckResult<()>) -> CheckResult<String> {
    let mut file = File::open(path).map_err(io_stopped)?;
    let mut buffer = [0; CHUNK_BYTES];
    let mut hash = Sha256::new();
    loop {
        let read = file.read(&mut buffer).map_err(io_stopped)?;
        if read == 0 {
            break;
        }
        hash.update(&buffer[..read]);
        worked(read as u64)?;
    }
    Ok(format!("{:x}", hash.finalize()))
}

/// Perform one pass for both the tree digest and the checked per-file list.
/// The entry format hashes `<file digest>  <relative path>\n` in byte order.
pub fn digest_tree(
    root: &Path,
    kind: TreeKind,
    mut worked: impl FnMut(u64) -> CheckResult<()>,
) -> CheckResult<DigestTree> {
    let mut files = BTreeMap::new();
    let mut stack = vec![(root.to_path_buf(), String::new())];
    while let Some((directory, prefix)) = stack.pop() {
        let meta = metadata(&directory)?.ok_or(CheckError::NotFinished)?;
        if !is_real_dir(&meta) {
            return Err(UNSAFE_PATH);
        }
        for item in fs::read_dir(&directory).map_err(io_stopped)? {
            let item = item.map_err(io_stopped)?;
            let path = item.path();
            let meta = fs::symlink_metadata(&path).map_err(io_stopped)?;
            let name = item.file_name();
            if kind == TreeKind::Class && name == ".DS_Store" && is_regular(&meta) {
                continue;
            }
            let name = name
                .to_str()
                .filter(|name| !name.contains(['\n', '\r', '\u{2028}', '\u{2029}']))
                .ok_or(CheckError::Refused(codes::FOLDER_UNREADABLE))?;
            let relative = if prefix.is_empty() {
                name.to_owned()
            } else {
                format!("{prefix}/{name}")
            };
            if is_real_dir(&meta) {
                stack.push((path, relative));
            } else if is_regular(&meta) {
                files.insert(relative, hash_file(&path, &mut worked)?);
            } else {
                return Err(UNSAFE_PATH);
            }
        }
    }
    let mut hash = Sha256::new();
    for (name, digest) in &files {
        hash.update(digest.as_bytes());
        hash.update(b"  ");
        hash.update(name.as_bytes());
        hash.update(b"\n");
    }
    Ok(DigestTree {
        sha256: format!("{:x}", hash.finalize()),
        files,
    })
}
