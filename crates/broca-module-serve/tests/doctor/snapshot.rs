use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

#[derive(Debug, PartialEq, Eq)]
enum Contents {
    Directory,
    File(Vec<u8>),
    Link(PathBuf),
    // A held lease can deny reading the locked bytes on Windows.
    #[cfg(windows)]
    Locked,
}

#[derive(Debug, PartialEq, Eq)]
struct Entry {
    len: u64,
    modified: SystemTime,
    created: Option<SystemTime>,
    contents: Contents,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Snapshot(BTreeMap<PathBuf, Entry>);

pub(super) fn take(root: &Path) -> io::Result<Snapshot> {
    fn visit(path: &Path, entries: &mut BTreeMap<PathBuf, Entry>) -> io::Result<()> {
        let metadata = std::fs::symlink_metadata(path)?;
        let contents = if metadata.is_symlink() {
            Contents::Link(std::fs::read_link(path)?)
        } else if metadata.is_dir() {
            for entry in std::fs::read_dir(path)? {
                visit(&entry?.path(), entries)?;
            }
            Contents::Directory
        } else {
            match std::fs::read(path) {
                #[cfg(windows)]
                Err(error) if error.raw_os_error() == Some(33) => Contents::Locked,
                read => Contents::File(read?),
            }
        };
        entries.insert(
            path.to_owned(),
            Entry {
                len: metadata.len(),
                modified: metadata.modified()?,
                created: metadata.created().ok(),
                contents,
            },
        );
        Ok(())
    }

    let mut entries = BTreeMap::new();
    visit(root, &mut entries)?;
    Ok(Snapshot(entries))
}
