use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use broca_protocol::caller::RunFinishReason;
use broca_protocol::content::{ContentBlock, MediaRef, Message, Role};
use broca_protocol::request::ModelHandle;
use futures::executor::block_on;
use sha2::{Digest as _, Sha256};

use super::{check, restore, restore_with, Finding, Restored};
use crate::backend::{LocalBackend, SessionAddr, SessionBackend, HEAD_VERSION_KEEP_MS};
use crate::codec::{hex, Message as _};
use crate::head::SessionTriple;
use crate::keys::{Cipher, DeploymentKey};
use crate::record::{Input, PartKind, PartRef, Placement, QueuedSend, Record, RunEnd, RunStart};
use crate::session::{NewInputMedia, Session, SessionError, StoredLedger};
use crate::setup::SetupStore;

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
    a_file_every_version_names_leaves_the_session_unrecoverable_and_unchanged,
    damage_that_is_not_a_lacking_file_is_refused_and_unchanged,
);

fn triple() -> SessionTriple {
    SessionTriple {
        project_root: "/project".into(),
        harness: "broca".into(),
        session: "s".into(),
    }
}

fn deployment(cipher: Cipher) -> DeploymentKey {
    DeploymentKey::new(1, &[5; 32]).creating(cipher)
}

fn addr() -> SessionAddr {
    SessionAddr("0123456789abcdef".into())
}

/// A store root of its own, removed when the test ends.
struct Root(PathBuf);

impl Root {
    fn new(name: &str) -> Self {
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
fn snapshot(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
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

fn start(run: &str, setup: Vec<crate::record::PartRef>) -> Record {
    Record::RunStart(Box::new(RunStart {
        named_speaker: None,
        kept_notice: None,
        imported_ids: None,
        render_identity: None,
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
async fn history(backend: &LocalBackend, cipher: Cipher) -> Session<&LocalBackend> {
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
    let Restored::Unrecoverable { lacking } = block_on(restore_with(
        &uncut_backend,
        &addr(),
        &deployment(cipher),
        42,
        false,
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
    let Restored::Unrecoverable { lacking } = block_on(restore_with(
        &uncut_backend,
        &addr(),
        &deployment(cipher),
        42,
        false,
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
}

/// A message that waits in the queue. Its receipt keeps the plan it was admitted with, which no
/// run has frozen yet.
fn queued(plan: &PartRef) -> Record {
    let manifest = serde_json::json!({"parts": [plan], "rest": null});
    Record::QueuedSend(QueuedSend {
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
