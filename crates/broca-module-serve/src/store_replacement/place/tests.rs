use std::cell::Cell;
use std::collections::BTreeMap;
use std::fs;
use std::future::ready;
use std::sync::atomic::{AtomicUsize, Ordering};

use broca_core::SessionInventory;
use broca_protocol::BindIdentity;
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::keys::{Cipher, DeploymentKey};
use broca_session_store::session::Session;
use broca_store::SqliteStore;
use cortexkit_restore::folder::{
    FolderEntry, DOCUMENT_NAME, PROGRESS_NAME, REFUSED_NAME, RESTORED_NAME,
};
use serde_json::json;
use sha2::{Digest, Sha256};

use super::super::evidence::{
    digest_tree, ExchangeIntent, RecordedFloors, UndoDisposition, JOURNAL_TEMP, PRIVATE_PREFIX,
    RECEIPT_NAME, RECEIPT_TEMP, SENTINEL_NAME,
};
use super::super::handoff::ENTRY;
use super::*;

const RUN: &str = "place_test_1";
const ENTRY_PATH: &str = "prepared/durable";

struct Rig {
    root: PathBuf,
    state: PathBuf,
    folder: PathBuf,
    undo: PathBuf,
    reply: Value,
}

impl Rig {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let root = broca_test_support::scratch_root().join(format!(
            "replacement-place-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let folder = root.join("backup");
        let undo = root.join("undo");
        let state = root.join("new-home/state");
        fs::create_dir_all(folder.join(ENTRY_PATH)).unwrap();
        fs::create_dir(&undo).unwrap();
        fs::write(folder.join(ENTRY_PATH).join("sample"), b"chat").unwrap();
        let mut reply = json!({
            "op":"restore.run", "state":"running", "run":RUN, "confirmed_at_ms":200,
            "plan":{
                "schema":"cortexkit.restore-plan/v1", "this_computer":false,
                "here":{"machine_id":"new-computer"}, "joined":true,
                "backup":{"account_id":"owner", "device":"other", "manifest_id":"backup",
                          "commit_hash":"b".repeat(64), "made_at_ms":100},
                "modules":[{"module":MODULE, "version":env!("CARGO_PKG_VERSION"),
                            "how":"command", "entries":[ENTRY]}], "space":[]
            },
            "step":{"module":MODULE, "phase":"place", "folder":folder,"undo":undo,
                "storage":{"module_id":MODULE, "storage_namespace":"default", "isolation":{"kind":"module"},
                           "backend":{"backend":"sqlite", "path":state.join("descriptor.db")}}}
        });
        reply["plan_sha256"] = json!(sha(&serde_jcs::to_vec(&reply["plan"]).unwrap()));
        let mut rig = Self {
            root,
            state,
            folder,
            undo,
            reply,
        };
        rig.seal();
        rig
    }

    fn seal(&mut self) {
        let mut entry = FolderEntry::new(ENTRY, ENTRY_PATH);
        entry.digest = Some(
            digest_tree(&self.entry(), TreeKind::Entry, |_| Ok(()))
                .unwrap()
                .sha256,
        );
        let handoff = Handoff::new(MODULE, vec![entry])
            .with_restore_run(RUN)
            .with_undo(self.undo.to_str().unwrap());
        let bytes = serde_json::to_vec_pretty(&handoff).unwrap();
        fs::write(self.folder.join(DOCUMENT_NAME), &bytes).unwrap();
        self.reply["step"]["document_sha256"] = json!(sha(&bytes));
    }

    fn call(&self) -> Call {
        Call::parse([self.folder.to_str().unwrap(), "--run", RUN, "--json"]).unwrap()
    }

    fn entry(&self) -> PathBuf {
        self.folder.join(ENTRY_PATH)
    }

    fn private(&self) -> PathBuf {
        self.state.join(format!("{PRIVATE_PREFIX}{RUN}"))
    }

    fn stage(&self) -> PathBuf {
        self.private().join(STAGE_DIR)
    }

    fn preflight(&self) -> CheckResult<Preflight> {
        preflight(&self.call(), &decode(&self.reply), &mut |_| Ok(()))
    }

    async fn place(&self) -> CheckResult<()> {
        place_with_answers(
            &self.call(),
            400,
            |_| Ok(()),
            &mut |_| Ok(()),
            || ready(Ok(decode(&self.reply))),
        )
        .await
    }

    fn assert_not_staged(&self) {
        assert!(!self.undo.join(RECEIPT_NAME).exists());
        assert!(!self.state.join(SENTINEL_NAME).exists());
        assert!(!self.private().exists());
        assert!(!self.state.join(RESTORED_NAME).exists());
    }

    fn assert_repeat_refused(&self, error: CheckError) {
        let state = snapshot(&self.state);
        let undo = snapshot(&self.undo);
        assert_eq!(self.preflight().unwrap_err(), error);
        assert_eq!(snapshot(&self.state), state);
        assert_eq!(snapshot(&self.undo), undo);
    }
}

impl Drop for Rig {
    fn drop(&mut self) {
        broca_test_support::remove_rig_dir(&self.root);
    }
}

fn decode(value: &Value) -> RestoreRunReply {
    RestoreRunReply::decode(&serde_json::to_vec(value).unwrap()).unwrap()
}

fn sha(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn snapshot(root: &Path) -> BTreeMap<String, String> {
    digest_tree(root, TreeKind::Entry, |_| Ok(()))
        .unwrap()
        .files
}

#[tokio::test]
async fn fresh_place_commits_exactly_two_answers_and_keeps_the_bound_document() {
    let rig = Rig::new();
    let document = rig.folder.join(DOCUMENT_NAME);
    let original = fs::read(&document).unwrap();
    let local = StorageClass::Durable.store_root(&rig.state);
    fs::create_dir_all(&local).unwrap();
    fs::write(local.join("untouched"), b"old state").unwrap();
    let calls = Cell::new(0);
    place_with_answers(
        &rig.call(),
        400,
        |bytes| {
            assert_eq!(bytes, original.len() as u64 + 2 * 4 + 9);
            rig.assert_not_staged();
            fs::write(&document, b"changed outside after binding").unwrap();
            Ok(())
        },
        &mut |_| Ok(()),
        || {
            calls.set(calls.get() + 1);
            if calls.get() == 2 {
                assert_eq!(fs::read(rig.stage().join(DOCUMENT_NAME)).unwrap(), original);
                assert!(rig.undo.join(RECEIPT_NAME).is_file());
                assert!(rig.state.join(SENTINEL_NAME).is_file());
                assert!(!rig.state.join(RESTORED_NAME).exists());
            }
            ready(Ok(decode(&rig.reply)))
        },
    )
    .await
    .unwrap();
    assert_eq!(calls.get(), 2);
    assert_eq!(fs::read(local.join("untouched")).unwrap(), b"old state");
    assert_eq!(fs::read(rig.entry().join("sample")).unwrap(), b"chat");
    assert!(!rig.state.join("descriptor.db").exists());
    fs::write(document, &original).unwrap();
    fs::write(rig.undo.join(RECEIPT_TEMP), b"partial receipt").unwrap();
    fs::write(rig.private().join(JOURNAL_TEMP), b"partial journal").unwrap();
    let state = snapshot(&rig.state);
    let undo = snapshot(&rig.undo);
    calls.set(0);
    place_with_answers(
        &rig.call(),
        401,
        |_| panic!("already placed"),
        &mut |_| Ok(()),
        || {
            calls.set(calls.get() + 1);
            ready(Ok(decode(&rig.reply)))
        },
    )
    .await
    .unwrap();
    assert_eq!(calls.get(), 1);
    assert_eq!(snapshot(&rig.state), state);
    assert_eq!(snapshot(&rig.undo), undo);
}

#[tokio::test]
async fn second_answer_cannot_change_storage_or_end_the_running_step() {
    for (field, value, error) in [
        ("/step/storage/backend/path", json!("ignored"), CHANGED),
        ("/state", json!("stopped"), UNKNOWN),
        ("/step/phase", json!("start"), UNKNOWN),
    ] {
        let rig = Rig::new();
        let mut changed = rig.reply.clone();
        *changed.pointer_mut(field).unwrap() = if field.ends_with("path") {
            json!(rig.state.join("other-index.db"))
        } else {
            value
        };
        let mut answers = [decode(&rig.reply), decode(&changed)].into_iter();
        let result = place_with_answers(
            &rig.call(),
            400,
            |_| Ok(()),
            &mut |_| Ok(()),
            || ready(Ok(answers.next().expect("only two answers"))),
        )
        .await;
        assert_eq!(result, Err(error));
        assert_eq!(answers.len(), 0);
        assert!(!rig.state.join(RESTORED_NAME).exists());
        assert!(rig.state.join(SENTINEL_NAME).is_file());
        rig.assert_repeat_refused(DAMAGED);
    }
}

#[tokio::test]
async fn the_space_gate_and_progress_errors_do_not_commit_placement() {
    let rig = Rig::new();
    let calls = Cell::new(0);
    let mut answer = || {
        calls.set(calls.get() + 1);
        ready(Ok(decode(&rig.reply)))
    };
    assert_eq!(
        place_with_answers(
            &rig.call(),
            400,
            |_| Err(CheckError::Refused(codes::NO_ROOM)),
            &mut |_| panic!("nothing was copied"),
            &mut answer
        )
        .await,
        Err(CheckError::Refused(codes::NO_ROOM))
    );
    assert_eq!(calls.get(), 1);
    rig.assert_not_staged();

    let mut stopped = |_: &ProgressStatus| Err(io::Error::other("progress stopped"));
    assert_eq!(
        place_with_answers(&rig.call(), 400, |_| Ok(()), &mut stopped, &mut answer).await,
        Err(CheckError::NotFinished)
    );
    assert_eq!(calls.get(), 2);
    assert!(rig.undo.join(RECEIPT_NAME).is_file());
    assert!(!rig.state.join(RESTORED_NAME).exists());
    assert!(!rig.state.join(REFUSED_NAME).exists());
}

#[tokio::test]
async fn stage_damage_before_commit_never_requests_the_second_answer() {
    for corrupt in [DOCUMENT_NAME, "prepared/durable/sample"] {
        let rig = Rig::new();
        let checked = rig.preflight().unwrap();
        let path = rig.stage().join(corrupt);
        let mut damaged = false;
        let result = commit_place(
            checked,
            400,
            |_| Ok(()),
            &mut |n| {
                // A completed file sync follows the last copied chunk of this file.
                if n == 1 && path.is_file() && !damaged {
                    damaged = true;
                    fs::write(&path, b"damaged staged bytes").unwrap();
                }
                Ok(())
            },
            || -> std::future::Ready<CheckResult<RestoreRunReply>> { panic!("not verified") },
        )
        .await;
        assert!(damaged);
        assert_eq!(result, Err(DAMAGED));
        assert!(!rig.state.join(RESTORED_NAME).exists());
    }
}

#[test]
fn place_refuses_both_sides_of_the_first_receipt_rename_and_sync() {
    let rig = Rig::new();
    let checked = rig.preflight().unwrap();
    let place = checked.place.as_ref().unwrap();
    let evidence = Evidence::new(&checked.checked._lock, RUN).unwrap();
    let receipt = Receipt {
        binding: TransactionBinding {
            run: RUN.into(),
            plan_sha256: place.step.plan.clone(),
            document_sha256: place.step.document.clone(),
            destination: rig.state.clone(),
            resolved_destination: place.paths.destination.clone(),
            undo: rig.undo.clone(),
            resolved_undo: place.paths.undo.clone(),
            addresses: vec![],
            kept: Vec::new(),
            replaced: Vec::new(),
            reserved: Vec::new(),
            original_present: false,
        },
        handoff_folder: rig.folder.clone(),
        storage: place.step.storage.clone(),
        exchange: ExchangeState::NotStarted { floors: None },
        undo_state: UndoState::None,
    };
    let journal = Journal {
        binding: receipt.binding.clone(),
        placement: place.step.placement(),
        original: place.original.clone(),
        phase: JournalPhase::Placing,
    };
    evidence
        .undo(&rig.undo)
        .unwrap()
        .write_receipt(&receipt)
        .unwrap();
    let committed = rig.undo.join(RECEIPT_NAME);
    let temporary = rig.undo.join(RECEIPT_TEMP);
    let bytes = fs::read(&committed).unwrap();
    drop(checked);
    // An interruption just after the directory sync leaves the committed receipt but no journal.
    rig.assert_repeat_refused(DAMAGED);
    fs::remove_file(&committed).unwrap();
    for contents in [&bytes[..9], bytes.as_slice()] {
        fs::write(&temporary, contents).unwrap();
        rig.assert_repeat_refused(DAMAGED);
    }
    // An interruption just after the rename can leave the same committed name, without a sentinel.
    broca_owner_only::rename(&temporary, &committed).unwrap();
    rig.assert_repeat_refused(DAMAGED);
    assert!(!rig.private().exists());
    assert!(!rig.state.join(SENTINEL_NAME).exists());

    let lock = acquire_transaction_lock(&rig.state).unwrap();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    evidence
        .undo(&rig.undo)
        .unwrap()
        .write_journal(&journal)
        .unwrap();
    assert!(!evidence.sentinel().unwrap());
    assert!(!rig.state.join(RESTORED_NAME).exists());
    drop(lock);
    rig.assert_repeat_refused(DAMAGED);
}

#[tokio::test]
async fn a_bound_newer_stage_needs_an_update_but_an_unbound_change_is_damage() {
    use broca_records::floor::{SESSIONS_FORMAT, SESSIONS_FORMAT_NAME};

    let rig = Rig::new();
    rig.place().await.unwrap();
    let mut journal = {
        let lock = acquire_transaction_lock(&rig.state).unwrap();
        Evidence::new(&lock, RUN)
            .unwrap()
            .read_journal()
            .unwrap()
            .unwrap()
    };
    // Take the full before and after snapshots outside the lock. On Windows another handle
    // cannot read broca.lock while the transaction holds it.
    let verify = |journal: &Journal| {
        let lock = acquire_transaction_lock(&rig.state).unwrap();
        let evidence = Evidence::new(&lock, RUN).unwrap();
        verify_stage(&evidence, journal, |_| Ok(())).map(|s| s.format)
    };
    assert_eq!(verify(&journal), Ok(None));

    let path = rig.stage().join(DOCUMENT_NAME);
    let mut document = Handoff::open(rig.stage(), MODULE).unwrap();
    document.entries[0]
        .formats
        .insert(SESSIONS_FORMAT_NAME.into(), SESSIONS_FORMAT + 1);
    let saved = serde_json::to_vec_pretty(&document).unwrap();
    fs::write(&path, &saved).unwrap();
    assert_eq!(verify(&journal), Err(DAMAGED));

    // Simulate an older runner opening the exact document a newer one staged.
    journal.binding.document_sha256 = sha(&saved);
    let before = snapshot(&rig.state);
    assert_eq!(
        verify(&journal),
        Err(CheckError::Refused(codes::UPDATE_REQUIRED))
    );
    assert_eq!(snapshot(&rig.state), before);

    document.entries[0].id = "unrelated".into();
    let invalid = serde_json::to_vec_pretty(&document).unwrap();
    fs::write(path, &invalid).unwrap();
    journal.binding.document_sha256 = sha(&invalid);
    assert_eq!(verify(&journal), Err(DAMAGED));
}

#[tokio::test]
async fn place_refuses_later_exchange_and_undo_states_without_writes() {
    for undo_state in [
        UndoState::None,
        UndoState::Undoing(UndoDisposition::Leave),
        UndoState::Undone(UndoDisposition::Leave),
    ] {
        let rig = Rig::new();
        rig.place().await.unwrap();
        let lock = acquire_transaction_lock(&rig.state).unwrap();
        let evidence = Evidence::new(&lock, RUN).unwrap();
        let undo = evidence.undo(&rig.undo).unwrap();
        let mut receipt = undo.read_receipt().unwrap().unwrap();
        if undo_state == UndoState::None {
            receipt.exchange = ExchangeState::Exchanging(ExchangeIntent {
                candidate: "candidate".into(),
                candidate_digest: "a".repeat(64),
                old_digest: None,
                closed_at_place: Vec::new(),
                moved_at_place: Vec::new(),
                send_checkpoint: crate::store_replacement::evidence::SendCheckpointSeal::fixture(),
                floors: RecordedFloors::default(),
            });
            undo.write_receipt(&receipt).unwrap();
        } else {
            receipt.undo_state = UndoState::Undoing(UndoDisposition::Leave);
            undo.write_receipt(&receipt).unwrap();
            if matches!(undo_state, UndoState::Undone(_)) {
                receipt.undo_state = undo_state;
                undo.write_receipt(&receipt).unwrap();
            }
        }
        drop(lock);
        rig.assert_repeat_refused(DAMAGED);
    }
}

#[test]
fn place_refuses_foreign_markers_sentinel_private_folders_and_undo_contents() {
    let rig = Rig::new();
    fs::create_dir_all(&rig.state).unwrap();
    for name in [RESTORED_NAME, REFUSED_NAME, PROGRESS_NAME, SENTINEL_NAME] {
        let marker = rig.state.join(name);
        fs::write(&marker, b"foreign").unwrap();
        // The lock file is scaffolding; take it once so the evidence snapshot is stable.
        drop(acquire_transaction_lock(&rig.state).unwrap());
        rig.assert_repeat_refused(DAMAGED);
        fs::remove_file(marker).unwrap();
    }
    let other = rig.state.join(format!("{PRIVATE_PREFIX}other"));
    fs::create_dir(&other).unwrap();
    fs::write(other.join("unexpected"), b"not a leftover").unwrap();
    rig.assert_repeat_refused(DAMAGED);
    fs::remove_file(other.join("unexpected")).unwrap();
    assert!(rig.preflight().is_ok());
    fs::write(rig.undo.join("unexpected"), b"foreign undo file").unwrap();
    rig.assert_repeat_refused(DAMAGED);
    fs::remove_file(rig.undo.join("unexpected")).unwrap();
    fs::write(rig.undo.join(".DS_Store"), b"finder").unwrap();
    assert!(rig.preflight().is_ok());
}

#[tokio::test]
async fn reopened_place_requires_the_original_storage_descriptor_handoff_and_stage() {
    let rig = Rig::new();
    rig.place().await.unwrap();
    let state = snapshot(&rig.state);
    let undo = snapshot(&rig.undo);
    let mut changed = rig.reply.clone();
    changed["step"]["storage"]["backend"]["path"] = json!(rig.state.join("new-name.db"));
    assert_eq!(
        preflight(&rig.call(), &decode(&changed), &mut |_| Ok(())).unwrap_err(),
        CHANGED
    );

    let alternative = rig.root.join("another-handoff");
    fs::create_dir(&alternative).unwrap();
    fs::copy(
        rig.folder.join(DOCUMENT_NAME),
        alternative.join(DOCUMENT_NAME),
    )
    .unwrap();
    let new_call = Call::parse([alternative.to_str().unwrap(), "--run", RUN, "--json"]).unwrap();
    changed = rig.reply.clone();
    changed["step"]["folder"] = json!(alternative);
    assert_eq!(
        preflight(&new_call, &decode(&changed), &mut |_| Ok(())).unwrap_err(),
        CHANGED
    );
    assert_eq!(snapshot(&rig.state), state);
    assert_eq!(snapshot(&rig.undo), undo);

    assert!(rig.place().await.is_ok());
    fs::write(rig.stage().join(ENTRY_PATH).join("sample"), b"damaged").unwrap();
    rig.assert_repeat_refused(DAMAGED);
}

#[tokio::test]
async fn invalid_run_has_no_effect_and_a_check_is_not_placement_authority() {
    let rig = Rig::new();
    for run in ["bad.run".to_owned(), "x".repeat(65)] {
        let mut call = rig.call();
        call.run = Some(run);
        assert_eq!(
            place_with_answers(
                &call,
                400,
                |_| panic!("invalid run"),
                &mut |_| Ok(()),
                || -> std::future::Ready<CheckResult<RestoreRunReply>> { panic!("invalid run") }
            )
            .await,
            Err(UNKNOWN)
        );
        assert!(!rig.state.exists());
        assert!(fs::read_dir(&rig.undo).unwrap().next().is_none());
    }
    let folder = rig.folder.to_str().unwrap();
    let check = Call::parse([folder, "--check", "--run", RUN]).unwrap();
    let mut reply = rig.reply.clone();
    reply["step"]["phase"] = json!("check");
    let preview = super::super::handoff::preflight_typed(&check, &decode(&reply)).unwrap();
    assert_eq!(
        commit_place(
            preview,
            400,
            |_| panic!("no placement authority"),
            &mut |_| Ok(()),
            || -> std::future::Ready<CheckResult<RestoreRunReply>> {
                panic!("no placement authority")
            }
        )
        .await,
        Err(UNKNOWN)
    );
    rig.assert_not_staged();
}

#[tokio::test]
async fn an_existing_index_reservation_blocks_first_and_repeated_place() {
    let mut rig = Rig::new();
    let identity = BindIdentity::new("/restored-project", "broca", "reserved");
    let address = SessionAddr(broca_core::session_addr(&identity));
    let session = Session::create(
        LocalBackend::new(rig.entry()),
        address,
        broca_module::store_open::triple(&identity),
        &DeploymentKey::new(12, &[8; 32]).creating(Cipher::None),
        false,
    )
    .await
    .unwrap();
    session.close().await.unwrap();
    rig.seal();
    drop(acquire_transaction_lock(&rig.state).unwrap());
    let local = BindIdentity::new("/existing-project", "broca", "reserved");
    let index = SqliteStore::open(rig.state.join("run-index.db")).unwrap();
    index.rebuild_inventory(&rig.state).unwrap();
    index
        .resolve_session_address(&local, Some(&local.project_root), None)
        .unwrap();
    let collision = CheckError::Refused(super::super::ADDRESS_IN_USE);
    assert_eq!(rig.place().await, Err(collision));
    rig.assert_not_staged();
    drop(index);
    for name in ["run-index.db-shm", "run-index.db-wal", "run-index.db"] {
        let path = rig.state.join(name);
        if path.exists() {
            fs::remove_file(path).unwrap();
        }
    }
    let index = SqliteStore::open(rig.state.join("run-index.db")).unwrap();
    index.rebuild_inventory(&rig.state).unwrap();
    rig.place().await.unwrap();
    let lock = acquire_transaction_lock(&rig.state).unwrap();
    let marker = rig.state.join(SENTINEL_NAME);
    // Keep the fixture's original connection so the WAL and its sidecars remain available.
    index
        .resolve_session_address(&local, Some(&local.project_root), None)
        .unwrap();
    drop(lock);
    assert_eq!(rig.place().await, Err(collision));
    assert_eq!(
        fs::read(marker).unwrap(),
        format!("broca-restore-pending/v1:{RUN}").as_bytes()
    );
    drop(index);
}

#[cfg(unix)]
mod unix_paths;

mod stopped;

#[cfg(windows)]
fn junction(link: &Path, target: &Path) {
    // cmd interprets a slash in a path as the start of another switch.
    let names = [link, target].map(|path| path.components().collect::<PathBuf>());
    let output = std::process::Command::new("cmd.exe")
        .args(["/C", "mklink", "/J"])
        .args(names)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(broca_owner_only::is_reparse(
        &fs::symlink_metadata(link).unwrap()
    ));
    assert_eq!(
        fs::canonicalize(link).unwrap(),
        fs::canonicalize(target).unwrap()
    );
}

#[cfg(windows)]
#[tokio::test]
async fn windows_place_uses_the_same_destination_on_both_sides_of_creation() {
    for existing_root in [false, true] {
        let rig = Rig::new();
        let moved = rig.root.join("moved");
        broca_owner_only::create_dir(&moved).unwrap();
        let alias = if existing_root {
            fs::create_dir(rig.state.parent().unwrap()).unwrap();
            rig.state.as_path()
        } else {
            rig.state.parent().unwrap()
        };
        junction(alias, &moved);
        let actual = if existing_root {
            moved
        } else {
            moved.join("state")
        };
        rig.place().await.unwrap();
        let staged = actual
            .join(format!("{PRIVATE_PREFIX}{RUN}"))
            .join(STAGE_DIR);
        assert_eq!(
            fs::read(staged.join(ENTRY_PATH).join("sample")).unwrap(),
            b"chat"
        );
        let first = snapshot(&actual);
        rig.place().await.unwrap();
        assert_eq!(snapshot(&actual), first);
        assert!(actual.join(RESTORED_NAME).is_file());
        fs::remove_dir(alias).unwrap();
        assert!(actual.join(RESTORED_NAME).is_file());
    }
}

#[cfg(windows)]
#[test]
fn windows_place_refuses_an_alias_into_the_backup_or_undo_before_creation() {
    let rig = Rig::new();
    for target in [&rig.folder, &rig.undo] {
        let alias = rig.state.parent().unwrap();
        junction(alias, target);
        let before = snapshot(target);
        assert_eq!(rig.preflight().unwrap_err(), UNSAFE_PATH);
        assert!(!target.join("state").exists());
        assert_eq!(snapshot(target), before);
        rig.assert_not_staged();
        fs::remove_dir(alias).unwrap();
    }
}

#[test]
fn first_place_never_opens_a_wal_index_missing_sidecars() {
    let rig = Rig::new();
    drop(acquire_transaction_lock(&rig.state).unwrap());
    let path = rig.state.join("run-index.db");
    let index = SqliteStore::open(&path).unwrap();
    drop(index);
    fs::remove_file(rig.state.join("run-index.db-shm")).ok();
    fs::remove_file(rig.state.join("run-index.db-wal")).ok();
    assert_eq!(fs::read(&path).unwrap()[18], 2, "fixture is in WAL mode");
    rig.assert_repeat_refused(DAMAGED);
    assert!(!rig.state.join("run-index.db-shm").exists());
    assert!(!rig.state.join("run-index.db-wal").exists());
    rig.assert_not_staged();
}
