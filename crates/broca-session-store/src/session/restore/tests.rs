use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use broca_protocol::caller::RunFinishReason;
use broca_protocol::content::{ContentBlock, MediaRef, Message, Role};
use broca_protocol::request::ModelHandle;
use broca_records::floor::{FEATURE_FLOOR_FILENAME, ROUTING_ADMISSION_FEATURE};
use futures::executor::block_on;
use sha2::{Digest as _, Sha256};

#[path = "restore_drops_latch.rs"]
mod restore_drops_latch;

use super::{
    check, restore, restore_for_replacement, restore_with, Finding, RestoreError, RestoreMode,
    Restored,
};
use crate::backend::{
    head_file_reads, BackendError, LocalBackend, SessionAddr, SessionBackend, Version,
    HEAD_VERSION_KEEP_MS,
};
use crate::codec::{hex, Message as _};
use crate::head::{self, SessionTriple};
use crate::keys::{Cipher, DeploymentKey};
use crate::record::{Input, PartKind, PartRef, Placement, QueuedSend, Record, RunEnd, RunStart};
use crate::session::tests::billing_binding::{assert_binding, named_link};
use crate::session::tests::session_hold::Root as BillingRoot;
use crate::session::{NewInputMedia, Session, SessionError, StoredLedger};
use crate::setup::{LookupError, SetupError, SetupStore};
use broca_records::floor::BILLING_BINDING_FEATURE;

mod saved_media;

cipher_tests!(
    a_walk_that_passed_a_seal_rolls_back_to_the_version_before_it,
    a_version_inside_the_grace_keeps_its_files_and_restore_picks_it,
    a_walk_that_passed_a_new_medium_cuts_the_log_before_its_record,
    a_cut_never_reissues_a_discarded_sequence,
    a_rollback_never_reissues_a_sequence_from_the_rejected_log,
    an_interrupted_cut_keeps_its_fence_across_reopen_and_retry,
    a_walk_that_passed_a_new_setup_part_cuts_the_log_before_its_record,
    a_waiting_send_without_its_plan_costs_the_log_nothing,
    a_log_read_in_the_middle_of_a_batch_is_kept_as_a_torn_tail,
    a_complete_session_is_kept_and_nothing_is_written,
    billing_binding_restore_keeps_a_complete_open_log,
    billing_binding_survives_restore_of_a_complete_store_cut,
    a_file_every_version_names_leaves_the_session_unrecoverable_and_unchanged,
    damage_that_is_not_a_lacking_file_is_refused_and_unchanged,
    replacement_refuses_missing_setup_in_a_sealed_version,
    replacement_only_selects_a_version_older_than_the_published_head,
    replacement_keeps_healthy_history_above_newer_versions,
);

pub(super) fn triple() -> SessionTriple {
    SessionTriple {
        project_root: "/project".into(),
        harness: "broca".into(),
        session: "s".into(),
    }
}

pub(super) fn deployment(cipher: Cipher) -> DeploymentKey {
    DeploymentKey::new(1, &[5; 32]).creating(cipher)
}

pub(super) fn addr() -> SessionAddr {
    SessionAddr("0123456789abcdef".into())
}

/// A store root of its own, removed when the test ends.
pub(super) struct Root(pub(super) PathBuf);

impl Root {
    pub(super) fn new(name: &str) -> Self {
        Self(std::env::temp_dir().join(format!(
            "broca-restore-{name}-{}",
            hex(&crate::keys::random_id().0)
        )))
    }
}

impl Drop for Root {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Every file under `root`, relative to it.
fn files(root: &Path) -> Vec<PathBuf> {
    fn walk(root: &Path, dir: &Path, out: &mut Vec<PathBuf>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries {
            let path = entry.unwrap().path();
            if path.is_dir() {
                walk(root, &path, out);
            } else {
                out.push(path.strip_prefix(root).unwrap().to_path_buf());
            }
        }
    }
    let mut out = Vec::new();
    walk(root, root, &mut out);
    out.sort();
    out
}

/// Every file under `root` with its bytes, to compare a store before and after.
pub(super) fn snapshot(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    files(root)
        .into_iter()
        .map(|file| {
            let bytes = std::fs::read(root.join(&file)).unwrap();
            (file, bytes)
        })
        .collect()
}

/// A backup's walk of a live store, as Engram makes one: it lists every file first, then reads
/// each later. A file created after the listing isn't in the backup, and a file listed is stored
/// as it reads when it is read, a log grown and a head replaced since included.
struct Walk {
    from: PathBuf,
    listed: Vec<PathBuf>,
}

impl Walk {
    fn list(from: &Path) -> Self {
        Self {
            from: from.to_path_buf(),
            listed: files(from),
        }
    }

    /// The backup, read now, restored into `to`.
    fn restore_into(&self, to: &Path) {
        for file in &self.listed {
            let Ok(bytes) = std::fs::read(self.from.join(file)) else {
                continue;
            };
            let target = to.join(file);
            // Restored as into a state root broca made: owner-only folders, whose files inherit
            // that, since the store refuses a file other accounts can read.
            broca_owner_only::create_dir_all(target.parent().unwrap()).unwrap();
            std::fs::write(target, bytes).unwrap();
        }
    }
}

fn model() -> ModelHandle {
    serde_json::from_value(serde_json::json!({"provider_module_id": "p", "model_id": "m"})).unwrap()
}

pub(super) fn start(run: &str, setup: Vec<crate::record::PartRef>) -> Record {
    Record::RunStart(Box::new(RunStart {
        named_speaker: None,
        kept_notice: None,
        imported_ids: None,
        render_identity: None,
        model_follow: None,
        refuse_spend_limit: None,
        message_marks: None,
        run_id: run.into(),
        model: model(),
        setup,
        renderer_version: 1,
        submission_id: None,
        send_id: None,
        request_identity_digest: None,
        ts_ms: None,
        written_at_ms: None,
        session_class: None,
        retention_secs: None,
        title: None,
        context_limit: None,
        service_tier: None,
        route_decision_id: None,
        compaction_plan_version: None,
        auth_selection: None,
        run_choices: None,
        origin: None,
        principal: None,
        scope: None,
        hooks: None,
        keep_warm: None,
        on_restart: None,
        seeded: None,
        refusal_schedule: None,
    }))
}

fn end(run: &str) -> Record {
    Record::RunEnd(RunEnd {
        run_id: run.into(),
        reason: RunFinishReason::Completed,
        usage: None,
        ts_ms: None,
        retries_used: 0,
        interrupt_reason: None,
        error: None,
    })
}

fn input(run: &str, message: Message) -> Record {
    Record::Input(Input {
        media: Vec::new(),
        run_id: run.into(),
        placement: Placement::RunInput,
        message: std::sync::Arc::new(message),
        written_at_ms: None,
        submission_id: None,
        notice: None,
        tags_v1: None,
        receipt_seq: None,
        pruned: Vec::new(),
    })
}

fn text(text: &str) -> Message {
    Message::new(Role::User, vec![ContentBlock::Text { text: text.into() }])
}

fn image(bytes: &[u8]) -> MediaRef {
    serde_json::from_value(serde_json::json!({
        "kind": "image",
        "mime": "image/png",
        "byte_size": bytes.len(),
        "sha256": hex(&Sha256::digest(bytes)),
        "width": 1,
        "height": 1,
    }))
    .unwrap()
}

/// The state a session holds, as bytes, so two sessions can be compared.
fn state<B: crate::backend::SessionBackend>(session: &Session<B>) -> (Vec<u8>, Vec<u8>) {
    (session.conversation.encode(), session.operations.encode())
}

/// A repaired prefix keeps its conversation and operation state under a new history version.
fn repaired_state<B: SessionBackend>(session: &Session<B>) -> (Vec<u8>, Vec<u8>) {
    let mut operations = session.operations.clone();
    operations.history_version += 1;
    (session.conversation.encode(), operations.encode())
}

/// Two finished runs, the second's input carrying an image.
pub(super) async fn history(backend: &LocalBackend, cipher: Cipher) -> Session<&LocalBackend> {
    let mut session = Session::create(backend, addr(), triple(), &deployment(cipher), false)
        .await
        .unwrap();
    session
        .append(&[start("a", Vec::new())], true)
        .await
        .unwrap();
    session
        .append(&[input("a", text("ask a"))], true)
        .await
        .unwrap();
    session.append(&[end("a")], true).await.unwrap();
    session
        .append(&[start("b", Vec::new())], true)
        .await
        .unwrap();
    session
        .append_input_media(
            &[input("b", photo("ask b", b"first image"))],
            vec![image_bytes(b"first image")],
            true,
        )
        .await
        .unwrap();
    session.append(&[end("b")], true).await.unwrap();
    session
}

/// A message holding `text` and then the image `bytes`.
fn photo(text: &str, bytes: &[u8]) -> Message {
    Message::new(
        Role::User,
        vec![
            ContentBlock::Text { text: text.into() },
            ContentBlock::Media(image(bytes)),
        ],
    )
}

/// The bytes of a `photo`'s image, for the first record of a batch.
fn image_bytes(bytes: &[u8]) -> NewInputMedia {
    NewInputMedia {
        record: 0,
        message: 0,
        block: 1,
        part: None,
        bytes: bytes.to_vec(),
    }
}

/// Appends an input medium after the backup has listed files, then finishes the run.
async fn append_late_medium(session: &mut Session<&LocalBackend>) -> u64 {
    session
        .append(&[start("old", Vec::new())], true)
        .await
        .unwrap();
    let bytes = b"not in the backup";
    session
        .append_input_media(
            &[input("old", photo("old request", bytes))],
            vec![image_bytes(bytes)],
            true,
        )
        .await
        .unwrap();
    session.append(&[end("old")], true).await.unwrap()
}

/// The state of the session loaded from `root` as its next writer would load it.
fn load(root: &Path, cipher: Cipher) -> Result<(Vec<u8>, Vec<u8>), SessionError> {
    let backend = LocalBackend::new(root);
    block_on(async {
        let session = Session::load(&backend, addr(), &triple(), &deployment(cipher)).await?;
        Ok(state(&session))
    })
}

fn restore_at(root: &Path, cipher: Cipher) -> Restored {
    let backend = LocalBackend::new(root);
    block_on(restore(&backend, &addr(), &deployment(cipher), 42)).unwrap()
}

/// A walk lists the store, then a seal commits, then the walk reads what it listed: the backup
/// holds the head the seal wrote, but not the log and segments the seal created. A load of it
/// refuses by name, older versions notwithstanding. Restore rolls back to the version before the
/// seal, and the session loads that history under a fresh read identity. Without kept versions,
/// the same backup is unrecoverable.
fn a_walk_that_passed_a_seal_rolls_back_to_the_version_before_it(cipher: Cipher) {
    let live = Root::new("live");
    let backend = LocalBackend::new(&live.0);
    let (walk, expected, unsealed) = block_on(async {
        let mut session = history(&backend, cipher).await;
        let expected = repaired_state(&session);
        let unsealed = backend.read_stored_head(&addr()).unwrap().unwrap().1;
        let walk = Walk::list(&live.0);
        session.seal(None, 1_000).await.unwrap();
        (walk, expected, unsealed)
    });
    let sealed = backend.read_stored_head(&addr()).unwrap().unwrap().1;
    let copy = Root::new("copy");
    walk.restore_into(&copy.0);
    let unversioned = Root::new("unversioned");
    walk.restore_into(&unversioned.0);
    std::fs::remove_dir_all(unversioned.0.join("heads").join(&addr().0).join("v")).unwrap();

    let heads = snapshot(&copy.0.join("heads"));
    assert!(matches!(
        load(&copy.0, cipher),
        Err(SessionError::Backend(
            crate::backend::BackendError::NoSuchLog
        ))
    ));
    assert_eq!(snapshot(&copy.0.join("heads")), heads);

    assert_eq!(
        restore_at(&copy.0, cipher),
        Restored::Repaired {
            from: sealed,
            to: unsealed,
            written: Some(sealed + 1),
            cut: None,
        }
    );
    let loaded = load(&copy.0, cipher).unwrap();
    assert_eq!(loaded, expected);

    let Restored::Unrecoverable { lacking } = restore_at(&unversioned.0, cipher) else {
        panic!("a backup without kept versions has nothing to roll back to");
    };
    assert_eq!(lacking.len(), 1);
    assert_eq!(lacking[0].0, sealed);
    assert!(lacking[0].1.starts_with("log "), "{lacking:?}");
}

/// A walk lists the store, then a seal commits, then the writer collects a moment before the day
/// head versions are kept for is over, and only then does the walk read what it listed. The head
/// version before the seal is still kept, and the collection deleted none of the files it names:
/// restore rolls back to it, with a new history version.
fn a_version_inside_the_grace_keeps_its_files_and_restore_picks_it(cipher: Cipher) {
    let live = Root::new("live");
    let backend = LocalBackend::new(&live.0);
    let (walk, before, unsealed) = block_on(async {
        let mut session = history(&backend, cipher).await;
        let before = repaired_state(&session);
        let unsealed = backend.read_stored_head(&addr()).unwrap().unwrap().1;
        let walk = Walk::list(&live.0);
        session.seal(None, 1_000).await.unwrap();
        let collected = session
            .collect(1_000 + HEAD_VERSION_KEEP_MS - 1)
            .await
            .unwrap();
        assert_eq!(collected, 0);
        (walk, before, unsealed)
    });
    assert!(backend.head_versions(&addr()).unwrap().contains(&unsealed));
    let sealed = backend.read_stored_head(&addr()).unwrap().unwrap().1;
    let copy = Root::new("copy");
    walk.restore_into(&copy.0);
    assert_eq!(
        restore_at(&copy.0, cipher),
        Restored::Repaired {
            from: sealed,
            to: unsealed,
            written: Some(sealed + 1),
            cut: None,
        }
    );
    assert_eq!(load(&copy.0, cipher).unwrap(), before);
}

/// A walk lists the store, then a run stores a new medium and appends the input naming it: the
/// backup's log holds the input, but not the medium. No version can drop the input, since every
/// version names that log; restore cuts the log back to where the input's batch starts, keeps
/// the cut bytes beside it, and the session loads the retained history under a fresh version.
/// Restore that could only choose a version finds the same backup unrecoverable.
fn a_walk_that_passed_a_new_medium_cuts_the_log_before_its_record(cipher: Cipher) {
    let live = Root::new("live");
    let backend = LocalBackend::new(&live.0);
    let (walk, before, log, at, seq) = block_on(async {
        let mut session = history(&backend, cipher).await;
        session
            .append(&[start("c", Vec::new())], true)
            .await
            .unwrap();
        let before = repaired_state(&session);
        let (log, at) = session.open_log();
        let walk = Walk::list(&live.0);
        let (seq, _) = session
            .append_input_media(
                &[input("c", photo("ask c", b"second image"))],
                vec![image_bytes(b"second image")],
                true,
            )
            .await
            .unwrap();
        session.append(&[end("c")], true).await.unwrap();
        (walk, before, log, at, seq)
    });
    let version = backend.read_stored_head(&addr()).unwrap().unwrap().1;
    let copy = Root::new("copy");
    walk.restore_into(&copy.0);
    let uncut = Root::new("uncut");
    walk.restore_into(&uncut.0);
    let log_path = Path::new("logs").join(&addr().0).join(hex(&log.0));
    let copied_log = std::fs::read(copy.0.join(&log_path)).unwrap();

    let uncut_backend = LocalBackend::new(&uncut.0);
    let (Restored::Unrecoverable { lacking }, None) = block_on(restore_with(
        &uncut_backend,
        &addr(),
        &deployment(cipher),
        42,
        false,
        RestoreMode::Ordinary,
    ))
    .unwrap() else {
        panic!("only a cut drops the input naming the medium");
    };
    assert_eq!(lacking[0].0, version);
    assert!(lacking[0].1.starts_with("medium "), "{lacking:?}");

    let Restored::Repaired {
        from,
        to,
        written: Some(written),
        cut: Some(cut),
    } = restore_at(&copy.0, cipher)
    else {
        panic!("the log is cut under a new head");
    };
    assert_eq!((from, to), (version, version));
    assert_eq!(written, version + 1);
    assert_eq!(
        (cut.log, cut.record, cut.first_cut, cut.at, cut.was),
        (log, seq, seq, at, copied_log.len() as u64)
    );
    assert!(cut.lacking.starts_with("medium "), "{cut:?}");
    assert_eq!(
        cut.sidecar,
        copy.0
            .join("logs")
            .join(&addr().0)
            .join(format!("{}.restore-cut-42", hex(&log.0)))
    );
    assert_eq!(
        std::fs::read(&cut.sidecar).unwrap(),
        copied_log[at as usize..]
    );
    assert_eq!(
        std::fs::read(copy.0.join(&log_path)).unwrap(),
        copied_log[..at as usize]
    );
    let loaded = load(&copy.0, cipher).unwrap();
    assert_eq!(loaded, before);

    let replacement = Root::new("medium-cut-replacement");
    walk.restore_into(&replacement.0);
    let store = LocalBackend::new(&replacement.0);
    let key = deployment(cipher);
    let (selected, _) = store.read_stored_head(&addr()).unwrap().unwrap();
    let (selected, _) = head::open(&selected, &key).unwrap();
    let other_versions = store
        .head_versions(&addr())
        .unwrap()
        .into_iter()
        .filter(|&kept| kept != version)
        .count() as u64;
    let reads = head_file_reads();
    let (restored, evidence) =
        block_on(restore_for_replacement(&store, &addr(), &key, 42)).unwrap();
    // Read the current head, bound the repair with kept heads, publish, and check the new head.
    assert_eq!(head_file_reads() - reads, other_versions + 3);
    let Restored::Repaired { cut: Some(cut), .. } = restored else {
        panic!("a missing medium still permits a cut");
    };
    assert_eq!((cut.log, cut.record, cut.at), (log, seq, at));
    let evidence = evidence.unwrap();
    assert_eq!(evidence.head, selected);
    assert_eq!(evidence.open_log_len, copied_log.len() as u64);
    assert_eq!(cut.was, evidence.open_log_len);
    assert_eq!(load(&replacement.0, cipher).unwrap(), before);
}

// Tool dispatch keys include the log sequence. The reopened writer must start above even
// the records dropped from the backup, not merely above the records it still reads.
fn a_cut_never_reissues_a_discarded_sequence(cipher: Cipher) {
    let live = Root::new("live");
    let backend = LocalBackend::new(&live.0);
    let copy = Root::new("copy");
    let restored = LocalBackend::new(&copy.0);
    block_on(async {
        let mut session = history(&backend, cipher).await;
        let old_history_version = session.operations.history_version;
        let walk = Walk::list(&live.0);
        let discarded = append_late_medium(&mut session).await;
        walk.restore_into(&copy.0);

        assert!(matches!(
            restore(&restored, &addr(), &deployment(cipher), 42)
                .await
                .unwrap(),
            Restored::Repaired { cut: Some(_), .. }
        ));
        let mut reopened = Session::load(&restored, addr(), &triple(), &deployment(cipher))
            .await
            .unwrap();
        let first = reopened.append(&[end("old")], true).await.unwrap();
        assert!(
            first > discarded,
            "reopened writer assigned {first}, but discarded history reached {discarded}"
        );
        assert!(reopened.operations.history_version > old_history_version);
    });
}

fn a_rollback_never_reissues_a_sequence_from_the_rejected_log(cipher: Cipher) {
    let root = Root::new("rollback-fence");
    let store = LocalBackend::new(&root.0);
    let key = deployment(cipher);
    block_on(async {
        let mut session = history(&store, cipher).await;
        let older = session.position().version;
        session.seal(None, 1_000).await.unwrap();
        let newer = session.position().version;
        let missing = session.head().id_index.clone().unwrap();
        let discarded = [
            start("discarded-a", Vec::new()),
            end("discarded-a"),
            start("discarded-b", Vec::new()),
            end("discarded-b"),
        ];
        let highest = session.append(&discarded, true).await.unwrap() + discarded.len() as u64 - 1;
        assert!(highest >= session.head().next_seq);
        drop(session);
        store.delete_object(&addr(), &missing, newer).await.unwrap();

        assert_eq!(
            restore(&store, &addr(), &key, 42).await.unwrap(),
            Restored::Repaired {
                from: newer,
                to: older,
                written: Some(newer + 1),
                cut: None,
            }
        );
        let reopened = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert!(
            reopened.next_seq() - 1 > highest,
            "WriterOpened must also clear the discarded sequence"
        );
    });
}

fn an_interrupted_cut_keeps_its_fence_across_reopen_and_retry(cipher: Cipher) {
    let live = Root::new("live");
    let backend = LocalBackend::new(&live.0);
    let copy = Root::new("interrupted-cut");
    let key = deployment(cipher);
    block_on(async {
        let mut session = history(&backend, cipher).await;
        let old_incarnation = session.head().incarnation;
        let old_history_version = session.operations.history_version;
        let (log, _) = session.open_log();
        let walk = Walk::list(&live.0);
        let discarded = append_late_medium(&mut session).await;
        walk.restore_into(&copy.0);

        // Make truncation fail by occupying the path where restore saves the discarded bytes.
        let sidecar = copy
            .0
            .join("logs")
            .join(&addr().0)
            .join(format!("{}.restore-cut-42", hex(&log.0)));
        std::fs::write(&sidecar, b"preexisting sidecar").unwrap();
        let store = LocalBackend::new(&copy.0);
        let error = restore(&store, &addr(), &key, 42).await.unwrap_err();
        assert!(
            matches!(error, super::RestoreError::Backend(crate::backend::BackendError::Io(error))
            if error.kind() == std::io::ErrorKind::AlreadyExists)
        );
        drop(store);

        let store = LocalBackend::new(&copy.0);
        let full = Session::view(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        let projected = StoredLedger::project_at(&store, addr(), &triple(), &key, None, Some, &[])
            .await
            .unwrap()
            .unwrap();
        let fenced_version = full.head().history_version;
        let fenced_incarnation = full.head().incarnation;
        assert!(fenced_version > old_history_version);
        assert_ne!(fenced_incarnation, old_incarnation);
        assert_eq!(full.operations.history_version, fenced_version);
        assert_eq!(projected.operations().history_version, fenced_version);
        assert_eq!(projected.head().incarnation, fenced_incarnation);
        assert!(full.ledger_record(discarded).await.unwrap().is_some());

        let reopened = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_eq!(reopened.head().incarnation, fenced_incarnation);
        assert_eq!(reopened.operations.history_version, fenced_version);
        let opened_at = reopened.next_seq() - 1;
        assert!(opened_at > discarded);
        drop(reopened);

        assert!(matches!(
            restore(&store, &addr(), &key, 43).await.unwrap(),
            Restored::Repaired { cut: Some(_), .. }
        ));
        let mut repaired = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert!(repaired.operations.history_version > fenced_version);
        assert_eq!(
            repaired.operations.history_version,
            repaired.head().history_version
        );
        assert_ne!(repaired.head().incarnation, fenced_incarnation);
        assert!(repaired.ledger_record(discarded).await.unwrap().is_none());
        assert!(repaired.append(&[end("old")], true).await.unwrap() > opened_at);
    });
}

/// The same for a setup part: the walk listed the setup store before a run stored a new part
/// and appended its start naming it. Restore cuts the log back to the start's batch.
fn a_walk_that_passed_a_new_setup_part_cuts_the_log_before_its_record(cipher: Cipher) {
    let live = Root::new("live");
    let backend = LocalBackend::new(&live.0);
    let setup_key = deployment(cipher).setup_key_for(cipher).unwrap();
    let (walk, before, log, at, seq) = block_on(async {
        let mut session = history(&backend, cipher).await;
        let before = repaired_state(&session);
        let (log, at) = session.open_log();
        let walk = Walk::list(&live.0);
        let (part, stored) = SetupStore::new(&backend, &setup_key)
            .put(PartKind::SystemText, b"answer briefly")
            .await
            .unwrap();
        assert!(stored);
        let seq = session
            .append(&[start("c", vec![part])], true)
            .await
            .unwrap();
        session
            .append(&[input("c", text("ask c"))], true)
            .await
            .unwrap();
        (walk, before, log, at, seq)
    });
    let copy = Root::new("copy");
    walk.restore_into(&copy.0);
    let uncut = Root::new("uncut");
    walk.restore_into(&uncut.0);

    let uncut_backend = LocalBackend::new(&uncut.0);
    let (Restored::Unrecoverable { lacking }, None) = block_on(restore_with(
        &uncut_backend,
        &addr(),
        &deployment(cipher),
        42,
        false,
        RestoreMode::Ordinary,
    ))
    .unwrap() else {
        panic!("only a cut drops the start naming the part");
    };
    assert!(lacking[0].1.starts_with("setup part "), "{lacking:?}");

    let Restored::Repaired {
        written: Some(_),
        cut: Some(cut),
        ..
    } = restore_at(&copy.0, cipher)
    else {
        panic!("the log is cut under a new head");
    };
    assert_eq!(
        (cut.log, cut.record, cut.first_cut, cut.at),
        (log, seq, seq, at)
    );
    assert!(cut.lacking.starts_with("setup part "), "{cut:?}");
    let loaded = load(&copy.0, cipher).unwrap();
    assert_eq!(loaded, before);

    let replacement = Root::new("missing-current-setup");
    walk.restore_into(&replacement.0);
    assert_replacement_setup_refused(&replacement.0, cipher);

    // The setup file is present but no longer authenticates under its stored name.
    let corrupt = Root::new("corrupt-current-setup");
    Walk::list(&live.0).restore_into(&corrupt.0);
    std::fs::write(setup_file(&corrupt.0, cipher), b"corrupt setup bytes").unwrap();
    assert_replacement_setup_refused(&corrupt.0, cipher);

    let ordinary_corrupt = Root::new("ordinary-corrupt-setup");
    Walk::list(&corrupt.0).restore_into(&ordinary_corrupt.0);
    let Restored::Repaired {
        cut: Some(corrupt_cut),
        ..
    } = restore_at(&ordinary_corrupt.0, cipher)
    else {
        panic!("ordinary restore can cut away a corrupt setup part");
    };
    assert_eq!(corrupt_cut.lacking, cut.lacking);
}

fn setup_file(root: &Path, cipher: Cipher) -> PathBuf {
    let folder = root.join(match cipher {
        Cipher::XChaCha20Poly1305 => "setup",
        Cipher::None => "setup-plain",
    });
    let mut entries = std::fs::read_dir(folder).unwrap();
    let file = entries.next().unwrap().unwrap().path();
    assert!(entries.next().is_none());
    file
}

fn assert_replacement_setup_refused(root: &Path, cipher: Cipher) {
    let before = snapshot(root);
    let store = LocalBackend::new(root);
    assert!(matches!(
        block_on(restore_for_replacement(
            &store,
            &addr(),
            &deployment(cipher),
            42
        )),
        Err(RestoreError::Backend(BackendError::Corrupt(
            "a required setup part is unavailable"
        )))
    ));
    assert_eq!(snapshot(root), before);
}

#[test]
fn replacement_maps_typed_setup_corruption_without_a_lacking_diagnostic() {
    let part = PartRef {
        kind: PartKind::SystemText,
        digest: crate::setup::digest(b"setup"),
    };
    let corrupt = || LookupError::Store(SetupError::Corrupt(part.clone()));
    assert!(matches!(
        super::setup_lacking(&part, corrupt(), RestoreMode::Replacement),
        Err(super::Stop::Error(RestoreError::Backend(
            BackendError::Corrupt("a required setup part is unavailable")
        )))
    ));
    assert!(matches!(
        super::setup_lacking(&part, corrupt(), RestoreMode::Ordinary),
        Ok(Some(what)) if what == format!("setup part {}", hex(&part.digest.0))
    ));
}

#[test]
fn replacement_keeps_setup_key_unavailability_and_io_errors_typed() {
    block_on(async {
        let live = Root::new("granted-setup-key");
        let store = LocalBackend::new(&live.0);
        let cipher = Cipher::XChaCha20Poly1305;
        let key = deployment(cipher);
        let setup_key = DeploymentKey::new(2, &[6; 32]).setup_key();
        let mut session = history(&store, cipher).await;
        let (part, _) = SetupStore::new(&store, &setup_key)
            .put(PartKind::SystemText, b"setup under a different grant")
            .await
            .unwrap();
        session
            .append(&[start("c", vec![part])], true)
            .await
            .unwrap();
        session.close().await.unwrap();
        drop(store);

        let copy = Root::new("setup-key-pending");
        Walk::list(&live.0).restore_into(&copy.0);
        key.set_granted([1, 2].into());
        let before = snapshot(&copy.0);
        let store = LocalBackend::new(&copy.0);
        assert!(matches!(
            restore_for_replacement(&store, &addr(), &key, 42).await,
            Err(RestoreError::KeyUnavailable)
        ));
        assert_eq!(snapshot(&copy.0), before);

        let io_copy = Root::new("setup-io-failure");
        Walk::list(&live.0).restore_into(&io_copy.0);
        let file = setup_file(&io_copy.0, cipher);
        std::fs::remove_file(&file).unwrap();
        std::fs::create_dir(&file).unwrap();
        let expected = std::fs::read(file).unwrap_err().kind();
        assert!(key.install(DeploymentKey::new(2, &[6; 32])));
        let store = LocalBackend::new(&io_copy.0);
        assert!(matches!(
            restore_for_replacement(&store, &addr(), &key, 42).await,
            Err(RestoreError::Backend(BackendError::Io(error))) if error.kind() == expected
        ));
    });
}

fn heads(root: &Path) -> PathBuf {
    root.join("heads").join(&addr().0)
}

pub(super) fn kept_head(root: &Path, version: Version) -> PathBuf {
    heads(root).join("v").join(version.to_string())
}

fn replacement_refuses_missing_setup_in_a_sealed_version(cipher: Cipher) {
    let live = Root::new("sealed-setup");
    let backend = LocalBackend::new(&live.0);
    let key = deployment(cipher);
    let (older, intermediate, sealed) = block_on(async {
        let mut session = history(&backend, cipher).await;
        let older = backend.read_stored_head(&addr()).unwrap().unwrap().1;
        session.seal(None, 1_000).await.unwrap();
        let intermediate = backend.read_stored_head(&addr()).unwrap().unwrap().1;
        let setup_key = key.setup_key_for(cipher).unwrap();
        let (part, _) = SetupStore::new(&backend, &setup_key)
            .put(PartKind::SystemText, b"late sealed setup")
            .await
            .unwrap();
        session
            .append(
                &[start("c", vec![part]), input("c", text("ask c")), end("c")],
                true,
            )
            .await
            .unwrap();
        session.seal(None, 2_000).await.unwrap();
        session.close().await.unwrap();
        let sealed = backend.read_stored_head(&addr()).unwrap().unwrap().1;
        (older, intermediate, sealed)
    });
    drop(backend);

    for skip_sealed in [false, true] {
        let source = if skip_sealed {
            // A newer head that names a log not copied with it makes the sealed backup a
            // rollback candidate rather than the current version.
            let backend = LocalBackend::new(&live.0);
            let (bytes, _) = backend.read_stored_head(&addr()).unwrap().unwrap();
            let (mut head, key) = head::open(&bytes, &key).unwrap();
            head.open_log.as_mut().unwrap().change = crate::keys::random_id();
            block_on(backend.write_head(
                &addr(),
                &head::seal(&head, &key),
                Some(sealed),
                sealed + 1,
            ))
            .unwrap()
        } else {
            sealed
        };

        for replacement in [false, true] {
            let copy = Root::new("sealed-setup-copy");
            // Keep the new sealed objects and logs but leave out the setup file and the
            // intermediate head whose open log (as opposed to sealed history) names it.
            Walk::list(&live.0).restore_into(&copy.0);
            std::fs::remove_file(setup_file(&copy.0, cipher)).unwrap();
            std::fs::remove_file(kept_head(&copy.0, intermediate)).unwrap();
            if replacement {
                assert_replacement_setup_refused(&copy.0, cipher);
            } else {
                assert_eq!(
                    restore_at(&copy.0, cipher),
                    Restored::Repaired {
                        from: source,
                        to: older,
                        written: Some(source + 1),
                        cut: None,
                    }
                );
            }
        }
    }
}

pub(super) fn publish_kept_as_current(root: &Path, version: Version) {
    std::fs::copy(kept_head(root, version), heads(root).join("head")).unwrap();
}

fn replacement_only_selects_a_version_older_than_the_published_head(cipher: Cipher) {
    let live = Root::new("mixed-time-versions");
    let store = LocalBackend::new(&live.0);
    let key = deployment(cipher);
    let (older, selected, newer, len, absent) = block_on(async {
        let session = history(&store, cipher).await;
        let (log, len) = session.open_log();
        drop(session);
        let (bytes, older) = store.read_stored_head(&addr()).unwrap().unwrap();
        let (selected, data_key) = head::open(&bytes, &key).unwrap();
        let mut missing = selected.clone();
        let absent = crate::keys::random_id();
        missing.open_log.as_mut().unwrap().change = absent;
        let missing = head::seal(&missing, &data_key);
        for v in [4, 5] {
            let previous = if v == 4 { older } else { 4 };
            store
                .write_head(&addr(), &missing, Some(previous), v)
                .await
                .unwrap();
        }
        let mut newer = selected.clone();
        newer.history_version += 40;
        newer.next_seq += 400;
        assert_eq!(newer.open_log.as_ref().unwrap().change, log);
        store
            .write_head(&addr(), &head::seal(&newer, &data_key), Some(5), 9)
            .await
            .unwrap();
        (older, selected, newer, len, absent)
    });
    drop(store);
    let walk = Walk::list(&live.0);

    for keep_older in [true, false] {
        for replacement in [true, false] {
            let copy = Root::new("mixed-time-copy");
            walk.restore_into(&copy.0);
            publish_kept_as_current(&copy.0, 5);
            if !keep_older {
                std::fs::remove_file(kept_head(&copy.0, older)).unwrap();
            }
            if !replacement {
                assert_eq!(
                    restore_at(&copy.0, cipher),
                    Restored::Repaired {
                        from: 5,
                        to: 9,
                        written: Some(10),
                        cut: None,
                    }
                );
                continue;
            }
            let before = snapshot(&copy.0);
            let store = LocalBackend::new(&copy.0);
            let (outcome, evidence) =
                block_on(restore_for_replacement(&store, &addr(), &key, 42)).unwrap();
            if keep_older {
                assert_eq!(
                    outcome,
                    Restored::Repaired {
                        from: 5,
                        to: older,
                        written: Some(10),
                        cut: None,
                    }
                );
                let evidence = evidence.unwrap();
                assert_eq!(evidence.head, selected);
                assert_eq!(evidence.open_log_len, len);
                let (bytes, _) = store.read_stored_head(&addr()).unwrap().unwrap();
                let (repaired, _) = head::open(&bytes, &key).unwrap();
                assert_eq!(repaired.history_version, newer.history_version + 1);
                assert_eq!(repaired.next_seq, newer.next_seq);
                assert_ne!(repaired.incarnation, selected.incarnation);
            } else {
                let Restored::Unrecoverable { lacking } = outcome else {
                    panic!("without an older candidate, the set must not use a newer head");
                };
                assert_eq!(
                    lacking[..2],
                    [
                        (5, format!("log {}", hex(&absent.0))),
                        (4, format!("log {}", hex(&absent.0)))
                    ]
                );
                assert!(lacking.iter().all(|(version, _)| *version <= 5));
                assert!(evidence.is_none());
                assert_eq!(snapshot(&copy.0), before);
            }
        }
    }
}

fn replacement_keeps_healthy_history_above_newer_versions(cipher: Cipher) {
    let live = Root::new("healthy-mixed-time-versions");
    let store = LocalBackend::new(&live.0);
    let key = deployment(cipher);
    let (selected, log, torn_len) = block_on(async {
        let mut session = history(&store, cipher).await;
        let (log, before) = session.open_log();
        session
            .append(
                &[start("c", Vec::new()), input("c", text("ask c")), end("c")],
                true,
            )
            .await
            .unwrap();
        let torn_len = before + (session.open_log().1 - before) / 2;
        drop(session);

        let (bytes, version) = store.read_stored_head(&addr()).unwrap().unwrap();
        let (mut selected, data_key) = head::open(&bytes, &key).unwrap();
        selected.features.push(ROUTING_ADMISSION_FEATURE.into());
        selected.features.sort_unstable();
        store
            .require_features(&[ROUTING_ADMISSION_FEATURE])
            .unwrap();
        store
            .write_head(&addr(), &head::seal(&selected, &data_key), Some(version), 5)
            .await
            .unwrap();
        let mut later = selected.clone();
        later.next_seq += 400;
        later.history_version += 40;
        let later_bytes = head::seal(&later, &data_key);
        store
            .write_head(&addr(), &later_bytes, Some(5), 6)
            .await
            .unwrap();
        store
            .write_head(&addr(), &later_bytes, Some(6), 9)
            .await
            .unwrap();
        (selected, log, torn_len)
    });
    drop(store);
    publish_kept_as_current(&live.0, 5);
    std::fs::File::options()
        .write(true)
        .open(live.0.join("logs").join(&addr().0).join(hex(&log.0)))
        .unwrap()
        .set_len(torn_len)
        .unwrap();
    let walk = Walk::list(&live.0);

    for (newer, missing_floor) in [(true, true), (true, false), (false, true), (false, false)] {
        for replacement in [true, false] {
            let copy = Root::new("healthy-mixed-time-copy");
            walk.restore_into(&copy.0);
            let floor = copy.0.join(FEATURE_FLOOR_FILENAME);
            if missing_floor {
                std::fs::remove_file(&floor).unwrap();
            }
            let versions = [6, 9].map(|v| kept_head(&copy.0, v));
            if !newer {
                for version in &versions {
                    std::fs::remove_file(version).unwrap();
                }
            }
            let before = snapshot(&copy.0);
            let store = LocalBackend::new(&copy.0);
            let republished = newer && replacement;
            if replacement {
                let reads = head_file_reads();
                let (outcome, evidence) =
                    block_on(restore_for_replacement(&store, &addr(), &key, 42)).unwrap();
                // Republishing reads the prior head for the write and the new head for the
                // closing check. A floor-only repair should not run that second walk.
                assert_eq!(head_file_reads() - reads, if republished { 3 } else { 1 });
                if missing_floor || republished {
                    assert_eq!(
                        outcome,
                        Restored::Repaired {
                            from: 5,
                            to: 5,
                            written: republished.then_some(10),
                            cut: None,
                        }
                    );
                    let evidence = evidence.unwrap();
                    assert_eq!(evidence.head, selected);
                    assert_eq!(evidence.open_log_len, torn_len);
                } else {
                    assert_eq!(outcome, Restored::Kept { version: 5 });
                    assert!(evidence.is_none());
                }
            } else {
                let expected = if missing_floor {
                    Restored::Repaired {
                        from: 5,
                        to: 5,
                        written: None,
                        cut: None,
                    }
                } else {
                    Restored::Kept { version: 5 }
                };
                assert_eq!(restore_at(&copy.0, cipher), expected);
            }
            let (bytes, current) = store.read_stored_head(&addr()).unwrap().unwrap();
            assert_eq!(current, if republished { 10 } else { 5 });
            assert_eq!(head::open(&bytes, &key).unwrap().0, selected);
            assert!(broca_records::floor::read_floor(&floor)
                .unwrap()
                .contains(ROUTING_ADMISSION_FEATURE));
            let mut after = snapshot(&copy.0);
            if missing_floor {
                after.remove(Path::new(FEATURE_FLOOR_FILENAME));
            }
            if republished {
                after.remove(&kept_head(Path::new(""), 10));
                after.insert(
                    heads(Path::new("")).join("head"),
                    before[&heads(Path::new("")).join("head")].clone(),
                );
            }
            assert_eq!(after, before);
        }
    }

    let exhausted = Root::new("replacement-version-exhausted");
    walk.restore_into(&exhausted.0);
    std::fs::write(kept_head(&exhausted.0, Version::MAX), b"kept number only").unwrap();
    let before = snapshot(&exhausted.0);
    let store = LocalBackend::new(&exhausted.0);
    assert!(matches!(
        block_on(restore_for_replacement(&store, &addr(), &key, 42)),
        Err(RestoreError::Backend(BackendError::Corrupt(
            "the restore head version is exhausted"
        )))
    ));
    assert_eq!(snapshot(&exhausted.0), before);

    let cached = Root::new("replacement-cached-floor");
    walk.restore_into(&cached.0);
    for version in [6, 9] {
        std::fs::remove_file(kept_head(&cached.0, version)).unwrap();
    }
    let store = LocalBackend::new(&cached.0);
    store
        .require_features(&[ROUTING_ADMISSION_FEATURE])
        .unwrap();
    std::fs::remove_file(cached.0.join(FEATURE_FLOOR_FILENAME)).unwrap();
    assert!(matches!(
        block_on(restore_for_replacement(&store, &addr(), &key, 42)),
        Err(RestoreError::Backend(BackendError::Corrupt(
            "the restored chat's format protection was not installed"
        )))
    ));
}

/// A message that waits in the queue. Its receipt keeps the plan it was admitted with, which no
/// run has frozen yet.
fn queued(plan: &PartRef) -> Record {
    let manifest = serde_json::json!({"parts": [plan], "rest": null});
    Record::QueuedSend(QueuedSend {
        wait_for_account: None,
        replaces_send_id: None,
        refuse_spend_limit: None,
        submission_id: "waiting".into(),
        send_id: Some("waiting".into()),
        input: vec![text("ask when you can")],
        setup: Vec::new(),
        written_at_ms: None,
        ts_ms: None,
        request: None,
        receipt: Some(serde_json::json!({"manifest": manifest}).into()),
        delivery: None,
        media: Vec::new(),
        message_marks: None,
        named_speaker: None,
        kept_notice: None,
    })
}

async fn store_plan(backend: &LocalBackend, cipher: Cipher) -> PartRef {
    let key = deployment(cipher).setup_key_for(cipher).unwrap();
    let setup = SetupStore::new(backend, &key);
    let (plan, _) = setup.put(PartKind::Plan, b"{\"plan\":1}").await.unwrap();
    plan
}

/// The queue of the session loaded from `root`.
fn queue_at(root: &Path, cipher: Cipher) -> Vec<String> {
    let backend = LocalBackend::new(root);
    block_on(async {
        let session = Session::load(&backend, addr(), &triple(), &deployment(cipher))
            .await
            .unwrap();
        let queue = session.operations.queue.iter();
        queue.map(|send| send.submission_id.clone()).collect()
    })
}

/// The only record that names the plan of a message sent before the chat's first run is the
/// message's own. A backup without that plan loses that message at most: it is kept with
/// everything that came after the message, which stays queued until its turn comes.
fn a_waiting_send_without_its_plan_costs_the_log_nothing(cipher: Cipher) {
    let live = Root::new("live");
    let backend = LocalBackend::new(&live.0);
    let (without, with, expected) = block_on(async {
        let mut session = history(&backend, cipher).await;
        let without = Walk::list(&live.0);
        let plan = store_plan(&backend, cipher).await;
        session.append(&[queued(&plan)], true).await.unwrap();
        let later = [start("c", Vec::new()), input("c", text("ask c")), end("c")];
        session.append(&later, true).await.unwrap();
        (without, Walk::list(&live.0), state(&session))
    });
    assert!(
        with.listed.len() > without.listed.len(),
        "no plan was stored"
    );
    for walk in [without, with] {
        let copy = Root::new("copy");
        walk.restore_into(&copy.0);
        let stored = snapshot(&copy.0);
        assert!(matches!(restore_at(&copy.0, cipher), Restored::Kept { .. }));
        assert_eq!(snapshot(&copy.0), stored);
        assert_eq!(load(&copy.0, cipher).unwrap(), expected);
        assert_eq!(queue_at(&copy.0, cipher), ["waiting"]);

        let replacement = Root::new("queued-plan-replacement");
        walk.restore_into(&replacement.0);
        let stored = snapshot(&replacement.0);
        let copied = LocalBackend::new(&replacement.0);
        assert!(matches!(
            block_on(restore_for_replacement(
                &copied,
                &addr(),
                &deployment(cipher),
                42
            )),
            Ok((Restored::Kept { .. }, None))
        ));
        assert_eq!(snapshot(&replacement.0), stored);
    }
}

/// A walk reads a log while a batch is being appended, and stores it cut in the middle of that
/// batch. That is a torn tail, which loading cuts: restore keeps the session and writes nothing,
/// and the session loads back as it stood before the batch.
fn a_log_read_in_the_middle_of_a_batch_is_kept_as_a_torn_tail(cipher: Cipher) {
    let live = Root::new("live");
    let backend = LocalBackend::new(&live.0);
    let (before, log, at, end_len) = block_on(async {
        let mut session = history(&backend, cipher).await;
        let before = state(&session);
        let (log, at) = session.open_log();
        session
            .append(
                &[start("c", Vec::new()), input("c", text("ask c")), end("c")],
                true,
            )
            .await
            .unwrap();
        (before, log, at, session.open_log().1)
    });
    let version = backend.read_stored_head(&addr()).unwrap().unwrap().1;
    let copy = Root::new("copy");
    Walk::list(&live.0).restore_into(&copy.0);
    std::fs::File::options()
        .write(true)
        .open(copy.0.join("logs").join(&addr().0).join(hex(&log.0)))
        .unwrap()
        .set_len(at + (end_len - at) / 2)
        .unwrap();
    let stored = snapshot(&copy.0);
    assert_eq!(restore_at(&copy.0, cipher), Restored::Kept { version });
    assert_eq!(snapshot(&copy.0), stored);
    let loaded = load(&copy.0, cipher).unwrap();
    assert_eq!(loaded, before);
}

#[test]
fn repair_refuses_a_marked_chat_even_with_its_key() {
    let root = Root::new("closed-with-key");
    let backend = LocalBackend::new(&root.0);
    let cipher = Cipher::XChaCha20Poly1305;
    let deployment = deployment(cipher);
    block_on(async {
        history(&backend, cipher).await.close().await.unwrap();
        assert!(matches!(
            restore(&backend, &addr(), &deployment, 1_000).await,
            Ok(Restored::Kept { .. })
        ));
        backend.mark_restore_key_absent(&addr()).unwrap();
        let before = snapshot(&root.0);
        assert!(matches!(
            restore(&backend, &addr(), &deployment, 1_000).await,
            Err(RestoreError::KeyUnavailable)
        ));
        assert_eq!(snapshot(&root.0), before);
    });
}

/// A session whose head and everything it names came back whole is kept, and nothing is written.
fn a_complete_session_is_kept_and_nothing_is_written(cipher: Cipher) {
    let live = Root::new("live");
    let backend = LocalBackend::new(&live.0);
    let written = block_on(async {
        let mut session = history(&backend, cipher).await;
        session.seal(None, 1_000).await.unwrap();
        session
            .append(&[input("c", text("after the seal"))], true)
            .await
            .unwrap();
        let written = state(&session);
        session.close().await.unwrap();
        written
    });
    let version = backend.read_stored_head(&addr()).unwrap().unwrap().1;
    let copy = Root::new("copy");
    Walk::list(&live.0).restore_into(&copy.0);
    let stored = snapshot(&copy.0);
    let copied = LocalBackend::new(&copy.0);
    assert_eq!(
        block_on(check(&copied, &addr(), &deployment(cipher))).unwrap(),
        None
    );
    assert_eq!(restore_at(&copy.0, cipher), Restored::Kept { version });
    assert_eq!(snapshot(&copy.0), stored);
    let loaded = load(&copy.0, cipher).unwrap();
    assert_eq!(loaded, written);
}

fn billing_binding_restore_keeps_a_complete_open_log(cipher: Cipher) {
    let root = Root::new("complete-open-log");
    let backend = LocalBackend::new(&root.0);
    let key = deployment(cipher);
    let latch = named_link(true);
    block_on(async {
        let mut session = Session::create(&backend, addr(), triple(), &key, false)
            .await
            .unwrap();
        session
            .append(&[named_link(false), start("a", Vec::new())], true)
            .await
            .unwrap();
        session
            .append_input_media(
                &[input("a", photo("before the latch", b"medium"))],
                vec![image_bytes(b"medium")],
                true,
            )
            .await
            .unwrap();
        session
            .append(&[end("a"), latch.clone()], true)
            .await
            .unwrap();
        session.close().await.unwrap();
    });
    let (_, version) = backend.read_stored_head(&addr()).unwrap().unwrap();
    let stored = snapshot(&root.0);
    assert_eq!(restore_at(&root.0, cipher), Restored::Kept { version });
    assert_eq!(snapshot(&root.0), stored);
    block_on(async {
        let session = Session::load(&backend, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_binding(&session.operations.owner, &latch);
        assert!(session.head().names(BILLING_BINDING_FEATURE));
    });
}

fn billing_binding_survives_restore_of_a_complete_store_cut(cipher: Cipher) {
    let live = BillingRoot::new();
    let store = LocalBackend::new(&live.0);
    let key = deployment(cipher);
    let latch = named_link(true);
    block_on(async {
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        session
            .append(
                &[
                    named_link(false),
                    start("a", Vec::new()),
                    input("a", text("before the cut")),
                    end("a"),
                    latch.clone(),
                ],
                true,
            )
            .await
            .unwrap();
        session.seal(None, 100).await.unwrap();
        session.close().await.unwrap();
    });
    let (_, version) = store.read_stored_head(&addr()).unwrap().unwrap();
    let copy = BillingRoot::new();
    Walk::list(&live.0).restore_into(&copy.0);
    let stored = snapshot(&copy.0);
    assert_eq!(restore_at(&copy.0, cipher), Restored::Kept { version });
    assert_eq!(snapshot(&copy.0), stored);
    assert_eq!(copy.features(), [BILLING_BINDING_FEATURE]);
    block_on(async {
        let restored = LocalBackend::new(&copy.0);
        let reopened = Session::load(&restored, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_binding(&reopened.operations.owner, &latch);
        assert!(reopened.head().names(BILLING_BINDING_FEATURE));
        reopened.close().await.unwrap();
    });
}

/// A file every kept version names, such as a sealed segment once the versions before its seal
/// are pruned, leaves no version to choose: the session is unrecoverable, reported with what
/// each version lacks, and nothing changes.
fn a_file_every_version_names_leaves_the_session_unrecoverable_and_unchanged(cipher: Cipher) {
    let live = Root::new("live");
    let backend = LocalBackend::new(&live.0);
    let change = block_on(async {
        let mut session = history(&backend, cipher).await;
        session.seal(None, 1_000).await.unwrap().change
    });
    let sealed = backend.read_stored_head(&addr()).unwrap().unwrap().1;
    let copy = Root::new("copy");
    Walk::list(&live.0).restore_into(&copy.0);
    let versions = copy.0.join("heads").join(&addr().0).join("v");
    for version in LocalBackend::new(&copy.0).head_versions(&addr()).unwrap() {
        if version < sealed {
            std::fs::remove_file(versions.join(version.to_string())).unwrap();
        }
    }
    let segment = format!("{}/l", hex(&change.0));
    std::fs::remove_file(copy.0.join("objects").join(&addr().0).join(&segment)).unwrap();
    let stored = snapshot(&copy.0);
    assert_eq!(
        restore_at(&copy.0, cipher),
        Restored::Unrecoverable {
            lacking: vec![(sealed, format!("sealed segment {segment}"))],
        }
    );
    assert_eq!(snapshot(&copy.0), stored);
}

/// Damage that isn't a file the backup lacks, here acknowledged bytes of the open log changed,
/// isn't restore's to repair: it is refused by its reason, and nothing changes.
fn damage_that_is_not_a_lacking_file_is_refused_and_unchanged(cipher: Cipher) {
    let live = Root::new("live");
    let backend = LocalBackend::new(&live.0);
    let log = block_on(async {
        let session = history(&backend, cipher).await;
        let (log, _) = session.open_log();
        session.close().await.unwrap();
        log
    });
    let copy = Root::new("copy");
    Walk::list(&live.0).restore_into(&copy.0);
    let path = copy.0.join("logs").join(&addr().0).join(hex(&log.0));
    let mut bytes = std::fs::read(&path).unwrap();
    let middle = bytes.len() / 2;
    bytes[middle] ^= 0xff;
    std::fs::write(&path, bytes).unwrap();
    let stored = snapshot(&copy.0);
    let copied = LocalBackend::new(&copy.0);
    assert!(matches!(
        block_on(check(&copied, &addr(), &deployment(cipher))).unwrap(),
        Some(Finding::Refused(_))
    ));
    assert!(matches!(
        restore_at(&copy.0, cipher),
        Restored::Refused { .. }
    ));
    assert_eq!(snapshot(&copy.0), stored);
}
