//! The feature `sealed-import/v1` stands between an archive and a build that can't read one: the
//! state root and the head both name it before any byte of an archive is stored, and a build that
//! doesn't know the name refuses both.

use std::collections::BTreeMap;
use std::path::Path;

use broca_protocol::content::ContentBlock;
use broca_protocol::json::Json;
use broca_records::floor::{
    read_floor, FEATURE_FLOOR_FILENAME, KNOWN_FEATURES, SEALED_IMPORT_FEATURE_V2,
};
use futures::executor::block_on;

use super::imports::{ids, import, joined, receipt, Import};
use super::{addr, deployment, load, snapshot, try_create, Folder, SEALED_IMPORT_FEATURE, START};
use crate::backend::{LocalBackend, MemoryBackend, SessionBackend};
use crate::keys::Cipher;
use crate::record::{ModelFollow, Record};
use crate::session::moves::{Error, Export};
use crate::session::{PartError, SealedPart, Session, SessionError};

cipher_tests!(
    an_archive_writes_nothing_until_the_state_root_names_the_feature,
    a_build_without_the_name_refuses_the_archive_and_its_state_root,
    only_an_import_that_needs_the_second_version_names_it,
    the_second_version_is_named_before_the_first_byte_that_needs_it,
);

const BOTH: [&str; 2] = [SEALED_IMPORT_FEATURE, SEALED_IMPORT_FEATURE_V2];

#[test]
fn a_seeded_model_follow_is_refused_before_preparing_archive_objects_or_features() {
    block_on(async {
        let folder = Folder::new();
        let mut session = try_create(LocalBackend::new(&folder.0), Cipher::None, START)
            .await
            .unwrap();
        let mut import = with_reasoning("archive", START.first_ordinal, true);
        let Record::RunStart(seed) = &mut import.records[0] else {
            panic!("the import must start with its seed");
        };
        assert_eq!(seed.seeded, Some(true));
        seed.model_follow = Some(Box::new(ModelFollow { tier: None }));
        let before = files(&folder.0);
        let at = session.next_seq();
        assert_eq!(folder.features(), [SEALED_IMPORT_FEATURE]);

        let error = session
            .prepare_import(
                &import.records,
                import.media.clone(),
                ids(&[&import]),
                &receipt(),
                None,
            )
            .await
            .err();
        assert_eq!(
            folder.features(),
            [SEALED_IMPORT_FEATURE],
            "a refused import must not raise the second archive feature"
        );
        assert!(files(&folder.0) == before, "a refused preparation must not store objects, raise the format floor or publish a head");
        assert!(
            matches!(error, Some(SessionError::InvalidModelChoice(_))),
            "{error:?}"
        );
        assert_eq!(session.next_seq(), at);
        assert_eq!(session.head().features, [SEALED_IMPORT_FEATURE]);
        assert!(!session.poisoned());

        let valid = with_reasoning("archive", START.first_ordinal, true);
        write_import(&mut session, &valid, ids(&[&valid]))
            .await
            .unwrap();
        assert_eq!(folder.features(), BOTH);
        session.seal_import_end(1).await.unwrap();
        assert_eq!(
            session.entries(0, 100).await.unwrap().len(),
            valid.messages.len()
        );
        session.close().await.unwrap();
    });
}

/// An import whose last row begins with reasoning. With `left_out`, the row says that the block was
/// never in the message; otherwise that the source's requests didn't have it.
fn with_reasoning(label: &str, first: u64, left_out: bool) -> Import {
    let mut import = import(label, first);
    let at = import.records.len() - 3;
    let [Record::Input(input), Record::EntryFacts(facts)] = &mut import.records[at..at + 2] else {
        panic!("an import ends with a row and its facts");
    };
    let message = std::sync::Arc::make_mut(&mut input.message);
    let block = ContentBlock::Reasoning {
        text: "What is left_out here?".into(),
        signature: None,
    };
    message.content.insert(0, block);
    *import.messages.last_mut().unwrap() = message.clone();
    let member = if left_out { "left_out" } else { "omitted" };
    // The name alone, as a value of another member, isn't the mark.
    let display = serde_json::json!({member: [0],
        "run": {"run_id": "left_out", "episode": "1", "final": true}});
    let facts = std::sync::Arc::make_mut(facts);
    facts.imported_display = Some(Box::new(Json::from_value(&display)));
    import
}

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
    write_import(session, &import, ids(&[&import])).await
}

async fn write_import<B: SessionBackend>(
    session: &mut Session<B>,
    import: &Import,
    map: Vec<(String, u64)>,
) -> Result<(), SessionError> {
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
        head.features.push("sealed-import/v3".into());
        let stored = crate::head::seal(&head, &key);
        received
            .write_head(&addr(), &stored, Some(version), version + 1)
            .await
            .unwrap();
        let opened = SealedPart::open(&received, &deployment, &part).await;
        assert_eq!(opened.err(), Some(PartError::Unsupported));
    });
}

/// Which formats an archive needs is known when it is imported. So one without left-out blocks and
/// joined sends stays readable for a build that knows only the first version. An archive that gets
/// such a row later names the second version then, and keeps it.
fn only_an_import_that_needs_the_second_version_names_it(cipher: Cipher) {
    block_on(async {
        let first = START.first_ordinal;
        let folder = Folder::new();
        let session = try_create(LocalBackend::new(&folder.0), cipher, START).await;
        let mut session = session.unwrap();
        let sends = joined("sends", first);
        write_import(&mut session, &sends, ids(&[&sends]))
            .await
            .unwrap();
        assert_eq!(folder.features(), BOTH);
        assert_eq!(session.head().features, BOTH);
        session.close().await.unwrap();

        let folder = Folder::new();
        let store = LocalBackend::new(&folder.0);
        let mut session = try_create(&store, cipher, START).await.unwrap();
        let one = with_reasoning("one", first, false);
        write_import(&mut session, &one, ids(&[&one]))
            .await
            .unwrap();
        session.seal_import_end(1).await.unwrap();
        assert_eq!(folder.features(), [SEALED_IMPORT_FEATURE]);
        assert_eq!(session.head().features, [SEALED_IMPORT_FEATURE]);

        let two = with_reasoning("two", first + 4, true);
        write_import(&mut session, &two, ids(&[&one, &two]))
            .await
            .unwrap();
        assert_eq!(folder.features(), BOTH);
        assert_eq!(session.head().features, BOTH);
        session.close().await.unwrap();

        // Where the files stand in another state root, a later import names both there again.
        let moved = moved_by_hand(&folder.0, false);
        let mut session = load(LocalBackend::new(&moved.0), cipher).await.unwrap();
        let three = with_reasoning("three", first + 8, false);
        let map = ids(&[&one, &two, &three]);
        write_import(&mut session, &three, map).await.unwrap();
        assert_eq!(moved.features(), BOTH);
        session.seal_import_end(2).await.unwrap();
        assert_eq!(session.head().features, BOTH);
        let entries = session.entries(0, 100).await.unwrap();
        let expected = [one, two, three].into_iter().flat_map(|one| one.messages);
        let read = entries.iter().map(|entry| (*entry.message).clone());
        assert!(read.eq(expected));

        // A build that knows only the first version refuses to be placed over the root, and
        // refuses the session by the name.
        let deployment = deployment(cipher);
        let version = session.head_version();
        session.close().await.unwrap();
        let store = LocalBackend::new(&moved.0);
        let export = Export::pinned(&store, &addr(), version, "durable", &deployment)
            .await
            .unwrap();
        let (staged, receiver) = (Folder::new(), Folder::new());
        export.stage(&staged.0, &addr(), &deployment).await.unwrap();
        let older: Vec<&str> = KNOWN_FEATURES
            .iter()
            .copied()
            .filter(|name| *name != SEALED_IMPORT_FEATURE_V2)
            .collect();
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
            matches!(&refused, Err(Error::Invalid(reason))
                if reason.contains(SEALED_IMPORT_FEATURE_V2)),
            "{refused:?}"
        );
    });
}

/// A crash or a refused write anywhere in such an import leaves nothing of it in a store that
/// doesn't name the format.
fn the_second_version_is_named_before_the_first_byte_that_needs_it(cipher: Cipher) {
    block_on(async {
        // The state root first: while it can't take the name, nothing at all is written.
        let folder = Folder::new();
        let session = try_create(LocalBackend::new(&folder.0), cipher, START).await;
        session.unwrap().close().await.unwrap();
        let blocked = moved_by_hand(&folder.0, true);
        let mut session = load(LocalBackend::new(&blocked.0), cipher).await.unwrap();
        let before = files(&blocked.0);
        let one = with_reasoning("one", START.first_ordinal, true);
        let refused = write_import(&mut session, &one, ids(&[&one])).await;
        assert!(backend_failed(refused));
        assert_eq!(files(&blocked.0), before);

        // Then the head: it is the import's first write, before its picture and its id map.
        let backend = MemoryBackend::default();
        let mut session = try_create(&backend, cipher, START).await.unwrap();
        let before = snapshot(&backend).await;
        for writes in [0, 1] {
            assert_eq!(snapshot(&backend).await, before);
            backend.fail_once(writes);
            let (media, map) = (one.media.clone(), ids(&[&one]));
            let receipt = receipt();
            let prepared = session.prepare_import(&one.records, media, map, &receipt, None);
            assert!(backend_failed(prepared.await.map(drop)));
        }
        let (stored, _) = backend.read_head(&addr()).await.unwrap().unwrap();
        let (head, _) = crate::head::open(&stored, &deployment(cipher)).unwrap();
        assert_eq!(head.features, BOTH);
        assert_eq!(session.conversation.placed, START.first_ordinal - 1);
    });
}
