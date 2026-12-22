//! The feature `sealed-import/v1` stands between an archive and a build that can't read one: the
//! state root and the head both name it before any byte of an archive is stored, and a build that
//! doesn't know the name refuses both.

use std::collections::BTreeMap;
use std::path::Path;

use broca_records::floor::{read_floor, FEATURE_FLOOR_FILENAME, KNOWN_FEATURES};
use futures::executor::block_on;

use super::imports::{ids, import, receipt};
use super::{addr, deployment, load, try_create, Folder, SEALED_IMPORT_FEATURE, START};
use crate::backend::{LocalBackend, SessionBackend};
use crate::keys::Cipher;
use crate::session::moves::{Error, Export};
use crate::session::{PartError, SealedPart, Session, SessionError};

cipher_tests!(
    an_archive_writes_nothing_until_the_state_root_names_the_feature,
    a_build_without_the_name_refuses_the_archive_and_its_state_root,
);

/// Every stored file under `root` with its bytes, without the root's own list of features.
fn files(root: &Path) -> BTreeMap<String, Vec<u8>> {
    fn walk(root: &Path, dir: &Path, found: &mut BTreeMap<String, Vec<u8>>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            let name = path.strip_prefix(root).unwrap().to_string_lossy();
            if name.starts_with(FEATURE_FLOOR_FILENAME) {
                continue;
            }
            if path.is_dir() {
                walk(root, &path, found);
            } else {
                found.insert(name.into_owned(), std::fs::read(&path).unwrap());
            }
        }
    }
    let mut found = BTreeMap::new();
    walk(root, root, &mut found);
    found
}

/// The stored files of `from` in a state root of their own, which names no feature. While
/// `blocked`, that root can't be made to name one: a folder stands where its list belongs.
fn moved_by_hand(from: &Path, blocked: bool) -> Folder {
    let to = Folder::new();
    for (name, bytes) in files(from) {
        let path = to.0.join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, bytes).unwrap();
    }
    if blocked {
        std::fs::create_dir(to.0.join(FEATURE_FLOOR_FILENAME)).unwrap();
    }
    to
}

fn unblock(folder: &Folder) {
    std::fs::remove_dir(folder.0.join(FEATURE_FLOOR_FILENAME)).unwrap();
}

async fn write<B: SessionBackend>(
    session: &mut Session<B>,
    label: &str,
) -> Result<(), SessionError> {
    let import = import(label, START.first_ordinal);
    let map = ids(&[&import]);
    session
        .append_import(&import.records, import.media.clone(), map, &receipt())
        .await
        .map(|_| ())
}

fn backend_failed<T>(result: Result<T, SessionError>) -> bool {
    matches!(result, Err(SessionError::Backend(_)))
}

/// Three writes each need the name first: the archive's first head, an import's first record and
/// a seal. In a root that can't take the name, none of them stores anything a reader could meet.
fn an_archive_writes_nothing_until_the_state_root_names_the_feature(cipher: Cipher) {
    block_on(async {
        let one = moved_by_hand(&Folder::new().0, true);
        assert!(backend_failed(
            try_create(LocalBackend::new(&one.0), cipher, START).await
        ));
        assert!(files(&one.0).is_empty());
        unblock(&one);
        let session = try_create(LocalBackend::new(&one.0), cipher, START)
            .await
            .unwrap();
        assert_eq!(one.features(), [SEALED_IMPORT_FEATURE]);
        session.close().await.unwrap();

        let two = moved_by_hand(&one.0, true);
        let mut session = load(LocalBackend::new(&two.0), cipher).await.unwrap();
        let next = session.next_seq();
        assert!(backend_failed(write(&mut session, "refused").await));
        assert_eq!(session.next_seq(), next);
        drop(session);
        let mut session = load(LocalBackend::new(&two.0), cipher).await.unwrap();
        assert!(session.entries(0, 10).await.unwrap().is_empty());
        unblock(&two);
        write(&mut session, "written").await.unwrap();
        assert_eq!(two.features(), [SEALED_IMPORT_FEATURE]);
        session.close().await.unwrap();

        let three = moved_by_hand(&two.0, true);
        let mut session = load(LocalBackend::new(&three.0), cipher).await.unwrap();
        assert!(backend_failed(session.seal_import_end(1).await));
        assert!(session.head().transcript_dir.is_none());
        unblock(&three);
        session.seal_import_end(1).await.unwrap();
        assert_eq!(three.features(), [SEALED_IMPORT_FEATURE]);
        assert_eq!(session.head().features, [SEALED_IMPORT_FEATURE]);
        assert_eq!(session.entries(0, 10).await.unwrap().len(), 4);
    });
}

/// A build is told apart by the names it knows. Without this one it installs no archive, and the
/// root's list has a name that keeps the build from being placed there. With it, the archive
/// arrives whole and the receiving root names the feature too.
fn a_build_without_the_name_refuses_the_archive_and_its_state_root(cipher: Cipher) {
    block_on(async {
        let (source, staged, receiver) = (Folder::new(), Folder::new(), Folder::new());
        let deployment = deployment(cipher);
        let store = LocalBackend::new(&source.0);
        let mut session = try_create(&store, cipher, START).await.unwrap();
        write(&mut session, "archive").await.unwrap();
        session.seal_import_end(1).await.unwrap();
        let part = session.sealed_part().await.unwrap().unwrap();
        let rows = session.entries(0, 10).await.unwrap();
        let version = session.head_version();
        session.close().await.unwrap();

        let older: Vec<&str> = KNOWN_FEATURES
            .iter()
            .copied()
            .filter(|name| *name != SEALED_IMPORT_FEATURE)
            .collect();
        let floor = read_floor(&source.0.join(FEATURE_FLOOR_FILENAME)).unwrap();
        let unknown = |known: &[&str]| -> Vec<String> {
            let names = floor.iter().filter(|name| !known.contains(&name.as_str()));
            names.cloned().collect()
        };
        assert_eq!(unknown(&older), [SEALED_IMPORT_FEATURE]);
        assert!(unknown(KNOWN_FEATURES).is_empty());

        let export = Export::pinned(&store, &addr(), version, "durable", &deployment)
            .await
            .unwrap();
        export.stage(&staged.0, &addr(), &deployment).await.unwrap();
        let class = receiver.0.join("session-store-durable");
        let refused = export.activate_with_features(
            &staged.0,
            &class,
            &addr(),
            &deployment,
            &receiver.0,
            &older,
        );
        assert!(
            matches!(&refused, Err(Error::Invalid(reason)) if reason.contains(SEALED_IMPORT_FEATURE)),
            "{refused:?}"
        );
        assert!(!class.exists());
        assert!(receiver.features().is_empty());

        export
            .activate(&staged.0, &class, &addr(), &deployment, &receiver.0)
            .unwrap();
        assert!(receiver
            .features()
            .iter()
            .any(|name| name == SEALED_IMPORT_FEATURE));
        let received = LocalBackend::for_state_root(&class, &receiver.0);
        let opened = SealedPart::open(&received, &deployment, &part)
            .await
            .unwrap();
        for row in &rows {
            assert_eq!(opened.entry(row.ordinal).await.unwrap().as_ref(), Some(row));
        }

        // A reader of a sealed part goes by the same list of names, so a later feature that this
        // build doesn't know refuses the part.
        let (stored, version) = received.read_head(&addr()).await.unwrap().unwrap();
        let (mut head, key) = crate::head::open(&stored, &deployment).unwrap();
        head.features.push("sealed-import/v2".into());
        let stored = crate::head::seal(&head, &key);
        received
            .write_head(&addr(), &stored, Some(version), version + 1)
            .await
            .unwrap();
        let opened = SealedPart::open(&received, &deployment, &part).await;
        assert_eq!(opened.err(), Some(PartError::Unsupported));
    });
}
