use super::{state, LocalBackend, Session, SessionBackend};
use crate::backend::Version;
use broca_records::floor::{FEATURE_FLOOR_FILENAME, FORMAT_FLOOR_FILENAME};
use std::path::{Path, PathBuf};

#[derive(Debug, PartialEq, Eq)]
pub(in crate::session) struct Snapshot {
    head: (Vec<u8>, Version),
    floors: [Option<Vec<u8>>; 2],
    log: Vec<u8>,
    objects: Vec<PathBuf>,
    next_seq: u64,
    fold: (Vec<u8>, Vec<u8>),
}

fn files(dir: &Path, names: &mut Vec<PathBuf>) {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return,
        Err(error) => panic!("could not list {}: {error}", dir.display()),
    };
    for entry in entries {
        let entry = entry.unwrap();
        if entry.file_type().unwrap().is_dir() {
            files(&entry.path(), names);
        } else {
            names.push(entry.path());
        }
    }
}

impl Snapshot {
    pub(in crate::session) async fn read(session: &Session<&LocalBackend>, root: &Path) -> Self {
        let mut objects = Vec::new();
        files(&root.join("objects").join(&session.addr.0), &mut objects);
        objects.sort();
        Self {
            head: session
                .backend
                .read_head(&session.addr)
                .await
                .unwrap()
                .unwrap(),
            floors: [FEATURE_FLOOR_FILENAME, FORMAT_FLOOR_FILENAME].map(
                |name| match std::fs::read(root.join(name)) {
                    Ok(bytes) => Some(bytes),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
                    Err(error) => panic!("could not read {name}: {error}"),
                },
            ),
            log: super::restore_boundary::log_bytes(session).await,
            objects,
            next_seq: session.next_seq(),
            fold: state(session),
        }
    }
}
