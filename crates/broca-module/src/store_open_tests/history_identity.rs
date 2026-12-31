use std::collections::BTreeMap;
use std::io::Write as _;
use std::path::{Path, PathBuf};

use broca_records::floor::REPLACED_HISTORY_FEATURE;
use broca_records::session_storage::StorageClass;
use broca_session_store::backend::{LocalBackend, SessionAddr, SessionBackend as _};
use broca_session_store::codec::{hex, DecodeErrorKind, Id128};
use broca_session_store::head::{self, HeadError};
use broca_session_store::keys::Cipher;
use broca_session_store::session::{Session, SessionError};
use broca_session_store::synthetic::{self, Shape};

use super::{deployment, key, module, runtime, state_root, triple};
use crate::registry::OpenError;

/// Compare files, including retained head versions, without treating lease or directory setup
/// as a change to stored session data.
fn stored_files(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    fn collect(dir: &Path, files: &mut BTreeMap<PathBuf, Vec<u8>>) {
        if !dir.exists() {
            return;
        }
        for entry in std::fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if entry.file_type().unwrap().is_dir() {
                collect(&path, files);
            } else {
                files.insert(path.clone(), std::fs::read(path).unwrap());
            }
        }
    }

    let mut files = BTreeMap::new();
    for class in StorageClass::ALL {
        let store = class.store_root(root);
        for directory in ["heads", "logs", "objects"] {
            collect(&store.join(directory), &mut files);
        }
    }
    files
}

#[tokio::test]
async fn refused_history_identity_leaves_actor_open_and_log_repair_read_only() {
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        let root = state_root(&format!("refused-history-{cipher:?}"));
        let held = key(&root, "held");
        let absent = key(&root, "absent");
        let addr = SessionAddr(broca_core::session_addr(&held));
        let class = StorageClass::Ordinary;
        let store = class.store_root(&root);
        let backend = LocalBackend::new(&store);
        let deploy = deployment().creating(cipher);
        let mut session = Session::create(&backend, addr.clone(), triple(&held), &deploy, false)
            .await
            .unwrap();
        synthetic::write(&mut session, &Shape::production(4))
            .await
            .unwrap();
        session.seal(None, 0).await.unwrap();
        let (log, _) = session.open_log();
        session.close().await.unwrap();

        // A writer that opens the log can truncate this torn tail. Refusing the head must leave
        // it, the sealed objects, and even the older head versions alone.
        let log_path = store.join("logs").join(&addr.0).join(hex(&log.0));
        std::fs::OpenOptions::new()
            .append(true)
            .open(log_path)
            .unwrap()
            .write_all(&[0xff])
            .unwrap();
        let (stored, version) = backend.read_stored_head(&addr).unwrap().unwrap();
        let (mut head, data_key) = head::open(&stored, &deploy).unwrap();
        head.history_identity = Some(Id128([0; 16]));
        head.features.push(REPLACED_HISTORY_FEATURE.into());
        backend
            .write_head(
                &addr,
                &head::seal(&head, &data_key),
                Some(version),
                version + 1,
            )
            .await
            .unwrap();

        let runtime = runtime(&root).await;
        assert_eq!(runtime.class_of(&held).unwrap(), Some(class));
        let (_, registry) = module(&root, runtime.clone());
        let before = stored_files(&root);
        for directory in ["heads", "logs", "objects"] {
            let dir = store.join(directory).join(&addr.0);
            assert!(
                before.keys().any(|path| path.starts_with(&dir)),
                "empty fixture: {dir:?}"
            );
        }

        let error = registry
            .actor_for(&held)
            .await
            .err()
            .expect("actor open must refuse");
        assert!(
            matches!(error, OpenError::Open(reason) if reason.contains("could not open this session"))
        );
        assert_eq!(stored_files(&root), before);

        let repair = runtime.repair_log(&held, class).await;
        assert!(
            matches!(repair, Err(SessionError::Head(HeadError::Decode(error)))
            if error.at == "Head" && error.kind == DecodeErrorKind::BadValue("history_identity is zero"))
        );
        assert_eq!(stored_files(&root), before);

        assert!(registry.actor_for(&absent).await.is_err());
        assert!(matches!(
            runtime.repair_log(&absent, class).await,
            Err(SessionError::Missing)
        ));
        assert_eq!(runtime.class_of(&absent).unwrap(), None);
        assert_eq!(stored_files(&root), before);
    }
}
