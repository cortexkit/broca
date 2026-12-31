use std::cell::RefCell;
use std::collections::BTreeMap;
use std::future::Ready;
use std::io;
use std::path::{Path, PathBuf};
use std::rc::Rc;

use broca_protocol::BindIdentity;

use super::{
    acquire, checkpoint_files, delivered, deployment, fs, observe, prepare_checked_place,
    prepare_return, ready, settled, snapshot, stage_for_return, Attempt, Boundary, Chat,
    CheckError, Cipher, DeploymentKey, Evidence, KeyRequirements, PreparationKeys, Rig,
    SendCheckpointPredecessor, SendCheckpointSeal, SqliteStore, TreeKind, AT, DAMAGED, EXCHANGE,
    INDEX, RETURN_PREVIOUS, RUN,
};
use crate::state_root_lock::StateRootLock;
use crate::store_replacement::paths::identity;
use crate::store_replacement::place::verify_stage;
use crate::store_replacement::transaction_tests::{
    ScopedObserver, AFTER_SEND_CHECKPOINT_PUBLICATION,
};
use crate::store_replacement::tree::copy_tree;

mod place;
mod undo;

const STOPPED: CheckError = CheckError::NotFinished;
const FIRST: SendCheckpointPredecessor<'static> = SendCheckpointPredecessor::FirstExchange;
type Sources = [Option<Directory>; 5];

struct Fixture {
    rig: Rig,
    incoming: Chat,
    key: DeploymentKey,
    /// The saved lists that a finished Restore has left, with their bytes.
    earlier_lists: BTreeMap<PathBuf, Vec<u8>>,
}

impl Fixture {
    async fn placed(original: bool) -> Self {
        let rig = Rig::new(original);
        let key = deployment(Cipher::None);
        let incoming = Chat::create(&rig.entry(), "incoming", &key, &delivered("incoming")).await;
        if original {
            Chat::create(&rig.live(), "local", &key, &delivered("local")).await;
        }
        rig.seal();
        fs::create_dir_all(&rig.state).unwrap();
        drop(SqliteStore::open(rig.state.join(INDEX)).unwrap());
        rig.place().await.unwrap();
        let earlier_lists = saved_lists(&rig);
        Self {
            rig,
            incoming,
            key,
            earlier_lists,
        }
    }

    async fn returning(original: bool) -> Self {
        let mut fixture = Self::placed(original).await;
        fixture
            .rig
            .start(&Attempt {
                keys: Some(&|| Ok(settled(fixture.key.duplicate_for_worker()))),
                ..Attempt::default()
            })
            .await
            .unwrap();
        stage_for_return(&fixture.rig).await;
        fixture.earlier_lists = saved_lists(&fixture.rig);
        assert_eq!(fixture.earlier_lists.len(), 1, "the list of the Restore");
        fixture
    }

    /// The lists saved since this fixture was built. The earlier ones have to be untouched.
    fn new_lists(&self) -> Vec<PathBuf> {
        let mut lists = saved_lists(&self.rig);
        for (path, bytes) in &self.earlier_lists {
            assert_eq!(lists.remove(path).as_ref(), Some(bytes), "{path:?}");
        }
        lists.into_keys().collect()
    }

    fn keys(&self, required: KeyRequirements) -> Ready<io::Result<PreparationKeys>> {
        assert!(required.is_empty());
        ready(Ok(settled(self.key.duplicate_for_worker())))
    }

    fn saved(&self) -> PathBuf {
        self.rig.base.join("saved-source")
    }

    fn sources(&self, other: &Path) -> Sources {
        [
            &self.rig.live(),
            other,
            &self.rig.backup,
            &self.rig.previous(),
            &self.saved(),
        ]
        .map(|path| {
            path.is_dir().then(|| Directory {
                id: identity(path).unwrap(),
                files: snapshot(path),
                empty_head: empty_head(path).is_dir(),
            })
        })
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Directory {
    id: (u64, u64),
    files: BTreeMap<String, Vec<u8>>,
    empty_head: bool,
}

#[derive(Clone, Copy, Debug)]
enum Change {
    Missing,
    Appeared,
    Bytes,
    Identity,
    Inventory,
}

impl Change {
    fn apply(self, dir: &Path, saved: &Path) {
        match self {
            Self::Missing => {
                fs::rename(dir, saved).unwrap();
                assert!(!dir.exists());
            }
            Self::Appeared => fs::create_dir(dir).unwrap(),
            Self::Bytes => change_bytes(&dir.join("local")),
            Self::Identity => {
                let id = identity(dir).unwrap();
                fs::rename(dir, saved).unwrap();
                copy_tree(saved, dir, TreeKind::Class, |_| Ok(())).unwrap();
                assert_ne!(identity(dir).unwrap(), id);
                assert_eq!(snapshot(dir), snapshot(saved));
            }
            Self::Inventory => {
                let before = snapshot(dir);
                let head = empty_head(dir);
                fs::create_dir(&head).unwrap();
                assert!(fs::read_dir(head).unwrap().next().is_none());
                assert_eq!(snapshot(dir), before);
            }
        }
    }
}

fn saved_lists(rig: &Rig) -> BTreeMap<PathBuf, Vec<u8>> {
    checkpoint_files(rig)
        .into_iter()
        .map(|path| {
            let bytes = fs::read(&path).unwrap();
            (path, bytes)
        })
        .collect()
}

fn empty_head(dir: &Path) -> PathBuf {
    let bind = BindIdentity::new("/fixture/old-project", "broca", "empty-head-added-at-gate");
    dir.join("heads").join(broca_core::session_addr(&bind))
}

fn change_bytes(file: &Path) {
    let mut bytes = fs::read(file).unwrap();
    bytes[0] ^= 1;
    fs::write(file, bytes).unwrap();
}

fn only_child(rig: &Rig, prefix: &str) -> PathBuf {
    let paths: Vec<_> = fs::read_dir(rig.private())
        .unwrap()
        .map(|entry| entry.unwrap())
        .filter(|entry| entry.file_name().to_str().unwrap().starts_with(prefix))
        .map(|entry| entry.path())
        .collect();
    assert_eq!(paths.len(), 1, "{prefix}: {paths:?}");
    paths.into_iter().next().unwrap()
}

fn forbid_publication() -> ScopedObserver {
    observe(|point, _| {
        assert_ne!(point, Boundary::Step(AFTER_SEND_CHECKPOINT_PUBLICATION));
        Ok(())
    })
}

struct Published {
    path: PathBuf,
    bytes: Vec<u8>,
    sources: Sources,
}

struct Publication {
    _observer: ScopedObserver,
    seen: Rc<RefCell<Option<Published>>>,
}

impl Publication {
    fn change_live(fixture: &Rc<Fixture>, other: &Path) -> Self {
        let seen = Rc::new(RefCell::new(None));
        let record = Rc::clone(&seen);
        let fixture = Rc::clone(fixture);
        let other = other.to_owned();
        let before = fixture.sources(&other);
        let observer = observe(move |point, _| {
            if point == Boundary::Step(AFTER_SEND_CHECKPOINT_PUBLICATION) {
                assert_eq!(fixture.sources(&other), before);
                let [path]: [PathBuf; 1] = fixture.new_lists().try_into().unwrap();
                assert_eq!(path.extension().unwrap(), "bin");
                let bytes = fs::read(&path).unwrap();
                assert!(!bytes.is_empty());
                change_bytes(&fixture.rig.live().join("local"));
                assert!(record
                    .replace(Some(Published {
                        path,
                        bytes,
                        sources: fixture.sources(&other),
                    }))
                    .is_none());
            }
            Ok(())
        });
        Self {
            _observer: observer,
            seen,
        }
    }

    fn assert_file_survived(&self, fixture: &Fixture, other: &Path) {
        let seen = self.seen.borrow();
        let published = seen.as_ref().expect("publication cut was reached");
        assert_eq!(fixture.new_lists(), std::slice::from_ref(&published.path));
        assert_eq!(fs::read(&published.path).unwrap(), published.bytes);
        assert_eq!(fixture.sources(other), published.sources);
    }
}

#[tokio::test]
async fn reopening_a_damaged_seal_or_a_missing_checkpoint_cannot_supply_a_predecessor() {
    let fixture = Fixture::placed(true).await;
    let rig = &fixture.rig;
    let (seal, entry) = {
        let lock = acquire(&rig.state).unwrap();
        let evidence = Evidence::new(&lock, RUN).unwrap();
        let journal = evidence.read_journal().unwrap().unwrap();
        let entry = verify_stage(&evidence, &journal, |_| Ok(())).unwrap().entry;
        let before = fixture.sources(&entry);
        let staged = prepare_checked_place(
            &lock,
            &evidence,
            &journal,
            AT,
            |keys| fixture.keys(keys),
            |_| Ok(()),
        )
        .await
        .unwrap()
        .stage_checkpoint(EXCHANGE, FIRST)
        .unwrap();
        assert_eq!(fixture.sources(&entry), before);
        (staged.seal().clone(), entry)
    };
    let before = fixture.sources(&entry);
    let lock = acquire(&rig.state).unwrap();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    let [path]: [PathBuf; 1] = checkpoint_files(rig).try_into().unwrap();
    let bytes = fs::read(&path).unwrap();
    evidence.reopen_send_checkpoint(&seal).unwrap();

    // Keep the exchange ID and length intact, so the damaged seal still names the real file.
    let mut encoded = serde_json::to_value(&seal).unwrap();
    let mut digest = encoded["sha256"].as_str().unwrap().to_owned();
    let replacement = if digest.starts_with('0') { "1" } else { "0" };
    digest.replace_range(..1, replacement);
    encoded["sha256"] = digest.into();
    let damaged: SendCheckpointSeal = serde_json::from_value(encoded).unwrap();
    assert_eq!(
        evidence.reopen_send_checkpoint(&damaged).err(),
        Some(DAMAGED)
    );
    assert_eq!(fs::read(&path).unwrap(), bytes);
    evidence.reopen_send_checkpoint(&seal).unwrap();

    // Reopen again after removal. A previously verified in-memory value would not test disk.
    fs::remove_file(path).unwrap();
    assert_eq!(evidence.reopen_send_checkpoint(&seal).err(), Some(STOPPED));
    assert!(checkpoint_files(rig).is_empty());
    assert_eq!(fixture.sources(&entry), before);
}
