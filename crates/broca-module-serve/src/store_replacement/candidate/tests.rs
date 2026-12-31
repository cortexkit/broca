use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::future::ready;
use std::sync::atomic::{AtomicU64, Ordering};

use broca_protocol::{request::ModelHandle, BindIdentity};
use broca_session_store::backend::{LocalBackend, SessionAddr, SessionBackend};
use broca_session_store::head::{Residence, SessionTriple};
use broca_session_store::keys::Cipher;
use broca_session_store::record::{PartKind, PartRef, Record, SetupStub};
use broca_session_store::session::moves::{freeze, release_to_archive};
use broca_session_store::session::Session;
use broca_session_store::setup::SetupStore;
use cortexkit_restore::folder::{FolderEntry, Handoff, Restored, DOCUMENT_NAME, REFUSED_NAME};
use sha2::{Digest, Sha256};

use super::super::evidence::{Receipt, TransactionBinding};
use super::super::handoff::{Placement, ENTRY, MODULE};
use super::super::place::STAGE_DIR;
use super::*;
use crate::store_replacement::tree::copy_tree;

mod checked_place_marker;
mod import_checks;
mod keys;
mod source_check;

const RUN: &str = "candidate_test";

struct Rig {
    root: PathBuf,
    state: PathBuf,
    backup: PathBuf,
    undo: PathBuf,
}

impl Rig {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let root = broca_test_support::scratch_root().join(format!(
            "replacement-candidate-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let state = root.join("state");
        let undo = root.join("undo");
        let backup = root.join("backup");
        fs::create_dir_all(backup.join("entry")).unwrap();
        fs::create_dir(&undo).unwrap();
        fs::create_dir(&state).unwrap();
        Self {
            root,
            state,
            backup,
            undo,
        }
    }

    fn lock(&self) -> StateRootLock {
        crate::state_root_lock::acquire(&self.state).unwrap()
    }

    fn live(&self) -> PathBuf {
        StorageClass::Durable.store_root(&self.state)
    }

    fn entry(&self) -> PathBuf {
        self.backup.join("entry")
    }

    fn store(&self) -> LocalBackend {
        LocalBackend::for_state_root(self.entry(), &self.backup)
    }

    async fn part(&self, key: &DeploymentKey, bytes: &[u8]) -> (PartRef, String) {
        let cipher = key.new_sessions();
        let key = key.setup_key_for(cipher).unwrap();
        let (part, _) = SetupStore::new(&self.store(), &key)
            .put(PartKind::Plan, bytes)
            .await
            .unwrap();
        let name = key.name(&part.digest);
        let file = match cipher {
            Cipher::None => format!("setup-plain/{}", name.strip_prefix("plain/").unwrap()),
            Cipher::XChaCha20Poly1305 => format!("setup/{name}"),
        };
        (part, file)
    }

    async fn chat(&self, key: &DeploymentKey, name: &str, parts: Vec<PartRef>) -> SessionAddr {
        Self::create_chat(&self.store(), key, name, parts).await
    }

    async fn create_chat(
        store: &LocalBackend,
        key: &DeploymentKey,
        name: &str,
        parts: Vec<PartRef>,
    ) -> SessionAddr {
        let bind = BindIdentity::new("/synthetic/candidate/project", "fixture", name);
        let addr = SessionAddr(broca_core::session_addr(&bind));
        let mut session = Session::create(
            store,
            addr.clone(),
            SessionTriple {
                project_root: "/synthetic/candidate/project".into(),
                harness: "fixture".into(),
                session: name.into(),
            },
            key,
            false,
        )
        .await
        .unwrap();
        if !parts.is_empty() {
            session
                .append(
                    &[Record::SetupStub(SetupStub {
                        parts,
                        model: ModelHandle::new("fixture", "model"),
                        tool_names: Vec::new(),
                        render_key: None,
                    })],
                    true,
                )
                .await
                .unwrap();
        }
        session.close().await.unwrap();
        addr
    }

    async fn freeze(&self, address: &SessionAddr, key: &DeploymentKey) {
        let store = self.store();
        let (_, version) = store.read_head(address).await.unwrap().unwrap();
        freeze(&store, address, version, "fixture-cut", key)
            .await
            .unwrap();
    }

    fn placed(&self, evidence: &Evidence<'_>, addresses: Vec<SessionAddr>) -> Journal {
        self.placed_over(evidence, addresses, Vec::new())
    }

    fn placed_over(
        &self,
        evidence: &Evidence<'_>,
        mut addresses: Vec<SessionAddr>,
        replaced: Vec<SessionAddr>,
    ) -> Journal {
        addresses.sort();
        let mut entry = FolderEntry::new(ENTRY, "entry");
        entry.digest = Some(
            digest_tree(&self.entry(), TreeKind::Entry, |_| Ok(()))
                .unwrap()
                .sha256,
        );
        let mut handoff = Handoff::new(MODULE, vec![entry])
            .with_restore_run(RUN)
            .with_undo(self.undo.to_str().unwrap());
        handoff.this_computer = !replaced.is_empty();
        let original = serde_json::to_vec(&handoff).unwrap();
        write(&self.backup.join(DOCUMENT_NAME), &original);
        let binding = TransactionBinding {
            run: RUN.into(),
            plan_sha256: "b".repeat(64),
            document_sha256: format!("{:x}", Sha256::digest(&original)),
            destination: self.state.clone(),
            resolved_destination: evidence.root().to_path_buf(),
            undo: self.undo.clone(),
            resolved_undo: self.undo.canonicalize().unwrap(),
            addresses,
            kept: Vec::new(),
            replaced,
            reserved: Vec::new(),
            original_present: self.live().is_dir(),
        };
        let placement = Placement {
            run: binding.run.clone(),
            destination: binding.destination.clone(),
            plan_sha256: binding.plan_sha256.clone(),
            document_sha256: binding.document_sha256.clone(),
        };
        let receipt = Receipt {
            binding: binding.clone(),
            storage: None,
            handoff_folder: self.backup.clone(),
            exchange: ExchangeState::NotStarted { floors: None },
            undo_state: UndoState::None,
        };
        let mut journal = Journal {
            binding,
            placement,
            original,
            phase: JournalPhase::Placing,
        };
        let undo = evidence.undo(&self.undo).unwrap();
        undo.write_receipt(&receipt).unwrap();
        undo.write_journal(&journal).unwrap();
        evidence.ensure_sentinel().unwrap();
        let stage = evidence.private_dir().join(STAGE_DIR);
        create_dir(&stage).unwrap();
        write(&stage.join(DOCUMENT_NAME), &journal.original);
        copy_tree(&self.entry(), &stage.join("entry"), TreeKind::Entry, |_| {
            Ok(())
        })
        .unwrap();
        let staged = Handoff::open(&stage, MODULE).unwrap();
        Restored::write(evidence.root(), &staged, 1000).unwrap();
        journal.phase = JournalPhase::Placed;
        undo.write_journal(&journal).unwrap();
        journal
    }
}

impl Drop for Rig {
    fn drop(&mut self) {
        broca_test_support::remove_rig_dir(&self.root);
    }
}

fn write(path: &Path, bytes: &[u8]) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, bytes).unwrap();
}

fn snapshot(root: &Path) -> BTreeMap<String, String> {
    digest_tree(root, TreeKind::Class, |_| Ok(()))
        .unwrap()
        .files
}

fn settled(key: DeploymentKey) -> io::Result<PreparationKeys> {
    Ok(PreparationKeys {
        deployment: Arc::new(key),
        status: KeyStatus::Settled,
        absent: Default::default(),
    })
}

fn plain() -> DeploymentKey {
    DeploymentKey::unloaded(None)
}

async fn run(
    lock: &StateRootLock,
    evidence: &Evidence<'_>,
    journal: &Journal,
) -> CheckResult<Candidate> {
    prepare_candidate(
        lock,
        evidence,
        journal,
        1200,
        |_| ready(settled(plain())),
        |_| Ok(()),
    )
    .await
}

#[tokio::test]
async fn only_selected_chat_data_and_proven_setup_join_the_unchanged_local_class() {
    let rig = Rig::new();
    let key = plain();
    let (part, setup_file) = rig.part(&key, b"kept setup").await;
    let (_, unused) = rig.part(&key, b"unreferenced setup").await;
    let a = rig.chat(&key, "incoming-first", vec![part]).await;
    rig.freeze(&a, &key).await;
    let b = rig.chat(&key, "incoming-second", Vec::new()).await;
    rig.freeze(&b, &key).await;
    release_to_archive(
        &rig.store(),
        &b,
        "fixture-cut",
        "00112233445566778899aabbccddeeff",
        &key,
    )
    .await
    .unwrap();

    let heads_a = format!("heads/{}", a.0);
    let heads_b = format!("heads/{}", b.0);
    let deleting = format!("{heads_a}/head.deleting");
    let cut = format!("logs/{}/sample.restore-cut-1000", a.0);
    let retained_a = format!("retained/{}", a.0);
    let retained_local = format!("retained/{}", "a1".repeat(8));
    let (_, version) = rig.store().read_stored_head(&a).unwrap().unwrap();
    let occupied = format!("{heads_a}/v/{}", version + 1);
    let recovery_a = format!("recovery-candidates/{}", a.0);
    let recovery_b = format!("recovery-candidates/{}", b.0);
    let recovery_local = format!("recovery-candidates/{}", "a1".repeat(8));
    let local_mark = format!("moved-here/{}", a.0);
    let other = "bb".repeat(8);
    for (name, bytes) in [
        (deleting.as_str(), b"".as_slice()),
        // An occupied next head version keeps the chat Moving, so its history transfers unchanged.
        (occupied.as_str(), b"occupied next head version"),
        (cut.as_str(), b"cut log end"),
        (retained_a.as_str(), b""),
        (recovery_a.as_str(), b""),
        (recovery_b.as_str(), b""),
        ("unrelated-control", b"not installed"),
        (format!("logs/{other}/open-log").as_str(), b"headless"),
        (format!("heads/{other}/v/1").as_str(), b"kept head only"),
    ] {
        write(&rig.entry().join(name), bytes);
    }
    write(&rig.live().join(&retained_local), b"");
    write(&rig.live().join(&recovery_a), b"");
    write(&rig.live().join(&recovery_local), b"");
    write(&rig.live().join(&local_mark), b"unchanged");
    write(&rig.live().join("local-only"), b"unchanged");
    let sibling = StorageClass::Ephemeral.store_root(&rig.state);
    write(&sibling.join("expiry").join(&a.0), b"local expiry mark");
    let ephemeral = snapshot(&sibling);
    let local = snapshot(&rig.live());
    let backup = snapshot(&rig.entry());
    let lock = rig.lock();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    let journal = rig.placed(&evidence, vec![a.clone(), b.clone()]);
    let candidate = run(&lock, &evidence, &journal).await.unwrap();

    let actual = snapshot(candidate.path());
    let mut expected = local.clone();
    expected.extend(
        backup
            .iter()
            .filter(|(path, _)| {
                let mut components = path.split('/');
                matches!(components.next(), Some("heads" | "logs" | "objects"))
                    && components
                        .next()
                        .is_some_and(|address| address == a.0 || address == b.0)
                    && *path != &deleting
            })
            .map(|(path, digest)| (path.clone(), digest.clone())),
    );
    expected.insert(setup_file.clone(), backup[&setup_file].clone());
    expected.insert(retained_a.clone(), backup[&retained_a].clone());
    assert_eq!(actual, expected);
    assert!(actual
        .keys()
        .any(|name| name.starts_with(&format!("{heads_b}/v/"))));
    assert!(actual.contains_key(&cut));
    assert!(actual.contains_key(&recovery_a));
    assert!(actual.contains_key(&recovery_local));
    assert!(!actual.contains_key(&recovery_b));
    assert!(!actual.contains_key(&unused));
    assert!(!actual.contains_key(&deleting));
    assert!(matches!(
        candidate.prepared().chats[&a].residence,
        Residence::Moving(_)
    ));
    assert!(matches!(
        candidate.prepared().chats[&b].residence,
        Residence::Archived(_)
    ));
    assert_eq!(snapshot(&rig.live()), local);
    assert_eq!(snapshot(&sibling), ephemeral);
    assert_eq!(snapshot(&rig.entry()), backup);
    assert!(candidate
        .check_sources(|_| Ok(()))
        .unwrap()
        .old_digest
        .is_some());
}

#[tokio::test]
async fn malformed_retained_mark_refuses_even_when_the_local_mark_exists() {
    for local in [false, true] {
        for directory in [false, true] {
            let rig = Rig::new();
            let address = rig.chat(&plain(), "retained", Vec::new()).await;
            let mark = Path::new("retained").join(&address.0);
            if local {
                copy_tree(&rig.entry(), &rig.live(), TreeKind::Entry, |_| Ok(())).unwrap();
                write(&rig.live().join(&mark), b"");
            }
            if directory {
                fs::create_dir_all(rig.entry().join(&mark)).unwrap();
            } else {
                write(&rig.entry().join(&mark), b"not an empty mark");
            }
            let lock = rig.lock();
            let evidence = Evidence::new(&lock, RUN).unwrap();
            let replaced = if local {
                vec![address.clone()]
            } else {
                Vec::new()
            };
            let journal = rig.placed_over(&evidence, vec![address], replaced);
            assert_eq!(run(&lock, &evidence, &journal).await.err(), Some(BAD_INPUT));
            assert_eq!(rig.live().join(&mark).exists(), local);
            if local {
                assert!(fs::read(rig.live().join(mark)).unwrap().is_empty());
            }
        }
    }
}
