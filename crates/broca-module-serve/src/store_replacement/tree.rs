use std::collections::{BTreeMap, HashSet};
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::Path;

use broca_session_store::durable::{sync, sync_dir};
use cortexkit_restore::{answer::codes, check_relative_path};
use sha2::{Digest, Sha256};

use super::evidence::TreeKind;
use super::paths::UNSAFE_PATH;
use super::{CheckError, CheckResult};

const BAD_INPUT: CheckError = CheckError::Refused(codes::FOLDER_UNREADABLE);
const CHUNK_BYTES: usize = 64 * 1024;

/// Copy a checked source to a new directory. Return the digests of the bytes
/// actually copied, so a later comparison need not trust a reread of the source.
pub(super) fn copy_tree(
    source: &Path,
    target: &Path,
    kind: TreeKind,
    worked: impl FnMut(u64) -> CheckResult<()>,
) -> CheckResult<BTreeMap<String, String>> {
    copy(source, target, kind, CopyRoot::New, |_| true, worked)
}

/// Copy into a freshly created class whose directory identity is already recorded.
pub(super) fn copy_into_class(
    source: &Path,
    target: &Path,
    worked: impl FnMut(u64) -> CheckResult<()>,
) -> CheckResult<BTreeMap<String, String>> {
    copy(
        source,
        target,
        TreeKind::Class,
        CopyRoot::Empty,
        |_| true,
        worked,
    )
}

/// Copy the chosen subtrees, without merging per-address files into an existing address.
pub(super) fn copy_filtered(
    source: &Path,
    target: &Path,
    kind: TreeKind,
    create_root: bool,
    include: impl FnMut(&str) -> bool,
    worked: impl FnMut(u64) -> CheckResult<()>,
) -> CheckResult<BTreeMap<String, String>> {
    let root = if create_root {
        CopyRoot::New
    } else {
        CopyRoot::JoinGroups
    };
    copy(source, target, kind, root, include, worked)
}

#[derive(Clone, Copy)]
enum CopyRoot {
    New,
    Empty,
    JoinGroups,
}

fn copy(
    source: &Path,
    target: &Path,
    kind: TreeKind,
    root: CopyRoot,
    include: impl FnMut(&str) -> bool,
    mut worked: impl FnMut(u64) -> CheckResult<()>,
) -> CheckResult<BTreeMap<String, String>> {
    let mut files = BTreeMap::new();
    walk(source, kind, include, |path, relative, node| {
        let output = if relative.is_empty() {
            target.to_path_buf()
        } else {
            target.join(relative)
        };
        match node {
            Node::Directory if relative.is_empty() && !matches!(root, CopyRoot::New) => Ok(()),
            Node::Directory
                if matches!(root, CopyRoot::JoinGroups)
                    && !relative.contains('/')
                    && super::paths::real_dir(&output)? =>
            {
                Ok(())
            }
            Node::Directory => create_dir(&output),
            Node::EndDirectory => {
                sync_dir(&output)?;
                worked(1)
            }
            Node::File(_) => {
                let digest = copy_file(path, &output, kind, &mut worked)?;
                if kind != TreeKind::Class || path.file_name().is_none_or(|n| n != ".DS_Store") {
                    files.insert(relative.to_owned(), digest);
                }
                Ok(())
            }
        }
    })?;
    sync_dir(target.parent().ok_or(UNSAFE_PATH)?)?;
    Ok(files)
}

/// Count logical file lengths, including Finder metadata that the copy keeps.
pub(super) fn tree_bytes(root: &Path, kind: TreeKind) -> CheckResult<u64> {
    let mut bytes = 0u64;
    walk(
        root,
        kind,
        |_| true,
        |_, _, node| {
            if let Node::File(len) = node {
                bytes = bytes
                    .checked_add(len)
                    .ok_or(CheckError::Refused(codes::NO_ROOM))?;
            }
            Ok(())
        },
    )?;
    Ok(bytes)
}

enum Node {
    Directory,
    File(u64),
    EndDirectory,
}

fn walk(
    source: &Path,
    kind: TreeKind,
    mut include: impl FnMut(&str) -> bool,
    mut visit: impl FnMut(&Path, &str, Node) -> CheckResult<()>,
) -> CheckResult<()> {
    let mut stack = vec![(String::new(), false)];
    while let Some((relative, leaving)) = stack.pop() {
        if !leaving && !include(&relative) {
            continue;
        }
        let path = if relative.is_empty() {
            source.to_path_buf()
        } else {
            source.join(&relative)
        };
        if leaving {
            visit(&path, &relative, Node::EndDirectory)?;
            continue;
        }
        let meta = fs::symlink_metadata(&path).map_err(|error| source_error(error, kind))?;
        if broca_owner_only::is_reparse(&meta) || !(meta.is_dir() || meta.is_file()) {
            return Err(UNSAFE_PATH);
        }
        if !meta.is_dir() {
            if relative.is_empty() {
                return Err(UNSAFE_PATH);
            }
            visit(&path, &relative, Node::File(meta.len()))?;
            continue;
        }
        let mut children = Vec::new();
        let mut names = HashSet::new();
        for item in fs::read_dir(&path).map_err(|error| source_error(error, kind))? {
            let name = item?.file_name().into_string().map_err(|_| BAD_INPUT)?;
            let child = if relative.is_empty() {
                name.clone()
            } else {
                format!("{relative}/{name}")
            };
            if kind == TreeKind::Entry
                && (check_relative_path(&child).is_err()
                    || name.contains(['\u{2028}', '\u{2029}'])
                    || !names.insert(name.to_ascii_lowercase()))
            {
                return Err(BAD_INPUT);
            }
            children.push((child, false));
        }
        visit(&path, &relative, Node::Directory)?;
        stack.push((relative, true));
        stack.extend(children);
    }
    Ok(())
}

fn copy_file(
    source: &Path,
    target: &Path,
    kind: TreeKind,
    worked: &mut impl FnMut(u64) -> CheckResult<()>,
) -> CheckResult<String> {
    let mut input = open_regular(source, kind)?;
    let mut output = create_file(target)?;
    let mut buffer = [0; CHUNK_BYTES];
    let mut hash = Sha256::new();
    loop {
        let len = input.read(&mut buffer)?;
        if len == 0 {
            break;
        }
        output.write_all(&buffer[..len])?;
        hash.update(&buffer[..len]);
        worked(len as u64)?;
    }
    sync(&output)?;
    worked(1)?;
    Ok(format!("{:x}", hash.finalize()))
}

pub(super) fn open_regular(path: &Path, kind: TreeKind) -> CheckResult<File> {
    let map_error = |error| source_error(error, kind);
    let meta = fs::symlink_metadata(path).map_err(map_error)?;
    if !meta.is_file() || broca_owner_only::is_reparse(&meta) {
        return Err(UNSAFE_PATH);
    }
    let mut options = fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
        options.custom_flags(FILE_FLAG_OPEN_REPARSE_POINT);
    }
    let file = options.open(path).map_err(map_error)?;
    let opened = file.metadata()?;
    if !opened.is_file() || broca_owner_only::is_reparse(&opened) {
        return Err(UNSAFE_PATH);
    }
    Ok(file)
}

fn source_error(error: io::Error, kind: TreeKind) -> CheckError {
    match error.kind() {
        io::ErrorKind::NotFound if kind == TreeKind::Entry => BAD_INPUT,
        io::ErrorKind::NotADirectory => UNSAFE_PATH,
        _ => error.into(),
    }
}

pub(super) fn create_dir(path: &Path) -> CheckResult<()> {
    broca_owner_only::create_dir(path).map_err(create_error)
}

pub(super) fn create_file(path: &Path) -> CheckResult<File> {
    broca_owner_only::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .map_err(create_error)
}

fn create_error(error: io::Error) -> CheckError {
    match error.kind() {
        io::ErrorKind::AlreadyExists | io::ErrorKind::NotADirectory => UNSAFE_PATH,
        _ => error.into(),
    }
}
